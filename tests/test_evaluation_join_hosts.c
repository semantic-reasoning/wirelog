/* Actual session JOIN producer, private sink and rollback qualification. */
#include "../wirelog/columnar/internal.h"
#include "../wirelog/columnar/join_batch.h"
#include "../wirelog/columnar/join_pipeline.h"
#include "../wirelog/exec_plan_gen.h"
#include "../wirelog/session.h"
#include "../wirelog/session_options.h"
#include "../wirelog/thread.h"
#include "../wirelog/wirelog.h"
#include <errno.h>
#include <stdarg.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#define CHECK(x) do { if (!(x)) { fprintf(stderr, "%s:%d: %s\n", \
                                      __FILE__, __LINE__, #x); abort(); \
                      } } while (0)

#include "join_batch_funding.h"

typedef struct {
    wirelog_program_t *program;
    wl_plan_t *plan;
    wl_evaluation_control_t *control;
    wl_columnar_memory_governor_ref_t *governor;
    wl_session_t *session, *raw;
    wl_columnar_eval_stack_cleanup_frame_t *frame;
    unsigned width[2], rows[2], kind, events, output_width;
    int64_t data[2][8 * 129];
    bool seen[8][8];
} fixture_t;

static fixture_t *active;
static unsigned hits[15], target;
static unsigned consumer_ordinal, stop_consumer_ordinal;
static wl_columnar_filter_stage_t stop_consumer_stage;
static bool stopped, work_stop;
static bool wait_for_mixed_ack, empty_ack, nonempty_after_empty;
static uint32_t prior_extent;
static unsigned denial_event, denial_phase;
static bool sink_allocation_fault;
static wl_columnar_memory_reservation_t peer;
static uint64_t attempt, last_generation;
static uint64_t public_retirement_work;
static bool public_finishing;

static struct {
    const wl_columnar_relation_scalar_source_t *source;
    const wl_columnar_filter_context_t *consumer;
    unsigned cut, end_actions;
    bool enabled, stopped, resumed, partial_hold;
} stream_end;

static int
finish_with_limit(wl_session_t *session, unsigned turns)
{
    for (unsigned i = 0; i < turns; ++i) {
        int rc = wl_session_step(session);
        if (rc != EAGAIN) return rc;
    }
    CHECK(false);
    return EIO;
}

static int
finish(wl_session_t *session)
{
    return finish_with_limit(session, 1000000);
}

static void
add(char *out, size_t cap, size_t *used, const char *format, ...)
{
    va_list args;
    va_start(args, format);
    int n = vsnprintf(out + *used, cap - *used, format, args);
    va_end(args);
    CHECK(n >= 0 && (size_t)n < cap - *used);
    *used += (size_t)n;
}

static void
capture(const char *name, const int64_t *row, uint32_t width, int diff,
    void *userdata)
{
    if (strcmp(name, "output")) return;
    fixture_t *f = userdata;
    CHECK(width == f->output_width && diff == 1);
    bool narrow = f->kind == 8 || f->kind == 9;
    unsigned a = (unsigned)row[narrow ? 0 : 1],
        b = (unsigned)row[narrow ? 1 : f->width[0] + 1];
    if (f->kind == 7) {
        CHECK(a > 0 && !(b % 2)); --a; b /= 2;
    }
    CHECK(a < 8 && b < 8 && a < b && !f->seen[a][b]);
    if (narrow) {
        CHECK(row[0] == a && row[1] == b);
        f->seen[a][b] = true; ++f->events; return;
    }
    int64_t key = f->kind == 11 ? wl_columnar_float_to_bits(1.0) : 1;
    CHECK(row[0] == key && row[f->width[0]] == key);
    for (unsigned c = 1; c < f->width[0]; ++c)
        CHECK(row[c] == (int64_t)(100 * (c - 1) + a + (f->kind == 7 ? 1 : 0)));
    for (unsigned c = 1; c < f->width[1]; ++c)
        CHECK(row[f->width[0] + c] ==
            (int64_t)(100 * (c - 1) + b) * (f->kind == 7 ? 2 : 1));
    f->seen[a][b] = true;
    ++f->events;
}

static void
reserve_peer(void)
{
    wl_columnar_memory_governor_t *gov =
        wl_columnar_memory_governor_ref_get(active->governor);
    uint64_t available = (UINT64_C(512) << 20)
        - wl_columnar_memory_reserved(gov);
    CHECK(available > 1 && !peer.governor);
    CHECK(wl_columnar_memory_reserve(gov, available - 1, &peer));
}

static void
prepare_checkpoint(const wl_columnar_join_batch_prepare_t *a)
{
    if (a->phase == denial_phase && !peer.governor) reserve_peer();
}

static void
checkpoint(wl_evaluation_control_t *control, unsigned event,
    uint64_t generation, uint32_t extent, uint64_t producer_work)
{
    CHECK(active && control == active->control && event < 15);
    uint64_t id = wl_evaluation_control_active_attempt_id(control);
    CHECK(id && (!attempt || attempt == id));
    attempt = id;
    wl_col_session_t *session = (wl_col_session_t *)active->session;
    CHECK(session->cleanup_active);
    if (!active->frame) active->frame = session->cleanup_active;
    CHECK(active->frame == session->cleanup_active);
    ++hits[event];
    if (event == denial_event && !peer.governor) reserve_peer();
    if (sink_allocation_fault &&
        event == WL_COLUMNAR_JOIN_PIPELINE_TEST_SINK_SCHEMA)
        wl_columnar_relation_test_constructor_fail_allocation = 1;
    if (event == WL_COLUMNAR_JOIN_PIPELINE_TEST_AFTER_ACK) {
        CHECK(generation == last_generation + 1 && extent <= 64
            && producer_work > 0);
        if (wait_for_mixed_ack) {
            CHECK(extent >= prior_extent);
            if (extent == prior_extent) empty_ack = true;
            else if (empty_ack) nonempty_after_empty = true;
            prior_extent = extent;
        }
        last_generation = generation;
    }
    if (event == WL_COLUMNAR_JOIN_PIPELINE_TEST_SINK)
        CHECK(generation && producer_work);
    if (event == WL_COLUMNAR_JOIN_PIPELINE_TEST_EXCHANGED) {
        wl_columnar_eval_serial_framed_attempt_t *ctx = NULL;
        CHECK(!wl_columnar_eval_stack_framed_context(active->frame, session,
            &ctx));
        wl_columnar_eval_plan_numeric_attempt_t *r = &ctx->child;
        bool empty_cleanup = true;
        CHECK(wl_columnar_filter_empty_end_pending_owned(active->frame, r,
            &empty_cleanup) == EBUSY && !empty_cleanup);
        const col_rel_t *input = NULL; const wl_plan_op_t *op = NULL;
        uint64_t gen = 0; bool schema = false;
        CHECK(!wl_columnar_join_pipeline_test_stream_view(r, &input, &gen,
            &schema, &op));
        CHECK(input && (schema ? !gen && !input->nrows : gen == generation));
        CHECK(wl_columnar_join_pipeline_stream_authorized(r, active->frame,
            r->join_host, WL_COLUMNAR_JOIN_STREAM_START, op, input, gen,
            schema));
        CHECK(!wl_columnar_join_pipeline_stream_authorized(r, active->frame,
            r->join_host, WL_COLUMNAR_JOIN_STREAM_START, op, input, gen + 1,
            schema));
        CHECK(!wl_columnar_join_pipeline_stream_authorized(r, active->frame,
            r->join_host, WL_COLUMNAR_JOIN_STREAM_START,
            &r->plan->ops[r->cursor],
            input, gen, schema));
        int foreign;
        CHECK(wl_columnar_eval_stack_stream_dispatch_owned(active->frame, r,
            &foreign, op, WL_COLUMNAR_JOIN_STREAM_START, true) == EINVAL);
        eval_stack_t *stack = NULL;
        CHECK(!wl_columnar_eval_stack_cleanup_stack(active->frame)
            && !wl_columnar_eval_stack_cleanup_result(active->frame));
        CHECK(wl_columnar_eval_stack_operator_stack_owned(active->frame,
            session, &stack, r) == EBUSY && !stack);
        CHECK(wl_columnar_eval_stack_numeric_unbind(active->frame, session,
            r) == EBUSY);
        CHECK(wl_columnar_eval_stack_unary_reset_owned(active->frame,
            r) == EBUSY);
        CHECK(wl_columnar_eval_stack_unary_begin_attempt_owned(active->frame,
            control, id, r) == EBUSY);
        wl_columnar_eval_plan_numeric_attempt_t copy = *r;
        CHECK(wl_columnar_eval_stack_stream_enter_owned(active->frame, &copy,
            r->join_host, input, gen, schema, false) == EBUSY);
    }
    if (event == WL_COLUMNAR_JOIN_PIPELINE_TEST_RESTORED) {
        eval_stack_t *stack =
            wl_columnar_eval_stack_cleanup_stack(active->frame);
        CHECK(stack && stack->top == 1 && stack->items[0].rel);
        if (active->kind == 5)
            CHECK(stack->items[0].owned && !stack->items[0].rel->nrows);
    }
    if (event == WL_COLUMNAR_JOIN_PIPELINE_TEST_PRODUCER_DONE
        && active->rows[0] && active->rows[1] && active->kind != 5)
        CHECK(producer_work);
    if (event == WL_COLUMNAR_JOIN_PIPELINE_TEST_CONSUMER) {
        wl_columnar_eval_serial_framed_attempt_t *ctx = NULL;
        CHECK(!wl_columnar_eval_stack_framed_context(active->frame, session,
            &ctx));
        wl_columnar_eval_plan_numeric_attempt_t *r = &ctx->child;
        CHECK(r->phase == WL_COLUMNAR_EVAL_PLAN_NUMERIC_COMPOSE_PENDING
            && r->pending_action ==
            WL_COLUMNAR_EVAL_PLAN_NUMERIC_COMPOSE_JOIN_BATCH);
        CHECK(wl_columnar_eval_stack_numeric_setup_nonstream(active->frame,
            r) == EBUSY);
        wl_columnar_eval_plan_numeric_attempt_t copy = *r;
        CHECK(wl_columnar_eval_stack_numeric_setup_nonstream(active->frame,
            &copy) == EBUSY);
        wl_columnar_filter_context_t *consumer = NULL;
        CHECK(!wl_columnar_eval_stack_filter_context_owned(active->frame,
            &consumer, &ctx->child));
        public_finishing = consumer->stage == WL_COLUMNAR_FILTER_STAGE_FINISH;
        if (consumer->stage == WL_COLUMNAR_FILTER_STAGE_BATCH
            || consumer->stage == WL_COLUMNAR_FILTER_STAGE_JOIN_BATCH)
            public_retirement_work = 192;
        else if ((consumer->stage == WL_COLUMNAR_FILTER_STAGE_SOURCE
            && consumer->source_initialized) || (consumer->stage ==
            WL_COLUMNAR_FILTER_STAGE_JOIN_RIGHT_SOURCE
            && consumer->join_right_initialized))
            public_retirement_work = 128;
        if (stream_end.enabled && consumer->stage ==
            WL_COLUMNAR_FILTER_STAGE_SOURCE && consumer->source_initialized) {
            if (!stream_end.source && consumer->source.owner_reader.owner
                && (stream_end.cut == 6
                    ? !consumer->source.nrows : consumer->source.nrows != 0))
                stream_end.source = &consumer->source;
            if (stream_end.source == &consumer->source && stream_end.stopped)
                stream_end.resumed = true;
        }
        if (stream_end.enabled && stream_end.cut == 5
            && consumer->stage == WL_COLUMNAR_FILTER_STAGE_INERT
            && !stream_end.consumer) stream_end.consumer = consumer;
        if (consumer->stage ==
            WL_COLUMNAR_FILTER_STAGE_INERT) ++consumer_ordinal;
        if (stop_consumer_stage
            && (consumer_ordinal != stop_consumer_ordinal
            || consumer->stage != stop_consumer_stage)) return;
        if (stop_consumer_stage == WL_COLUMNAR_FILTER_STAGE_SOURCE)
            CHECK(consumer->source_initialized);
        if (stop_consumer_stage == WL_COLUMNAR_FILTER_STAGE_CONTROL)
            CHECK(consumer->committed);
        if (stop_consumer_stage == WL_COLUMNAR_FILTER_STAGE_FINISH)
            CHECK(!consumer->control && !consumer->pin_owned);
    }
    if (event != target || stopped
        || (wait_for_mixed_ack && !nonempty_after_empty)) return;
    stopped = true;
    if (work_stop) CHECK(wl_evaluation_control_charge(control, UINT64_MAX)
            == WL_EVALUATION_CONTROL_WORK_LIMIT);
    else wl_evaluation_control_request_cancel(control);
}

static void
observe(fixture_t *f)
{
    active = f; attempt = last_generation = 0;
    f->frame = NULL;
    consumer_ordinal = 0;
    memset(hits, 0, sizeof(hits));
    wl_columnar_join_pipeline_test_numeric_checkpoint = checkpoint;
}

static void
init_with_filter(fixture_t *f, unsigned kind, bool timestamps,
    unsigned budget_rows, unsigned comparisons, unsigned wide_left_width)
{
    memset(f, 0, sizeof(*f));
    f->kind = kind;
    f->width[0] = kind == 1 ? wide_left_width : 2;
    f->width[1] = kind == 1 ? wide_left_width + 1 : 2;
    f->rows[0] = kind == 4 || kind == 9 ? 0 : 8;
    f->rows[1] = kind == 3 ? 0 : 8;
    f->output_width = kind == 8 || kind == 9 ? 2 : f->width[0] + f->width[1];
    char text[32768] = {0}; size_t used = 0;
    for (unsigned s = 0; s < 2; ++s) {
        add(text, sizeof(text), &used, ".decl %c(k:%s", 'a' + s,
            kind == 11 ? "float" : "int64");
        for (unsigned c = 1; c < f->width[s]; ++c)
            add(text, sizeof(text), &used, ",p%u:int64", c);
        add(text, sizeof(text), &used, ")\n");
        for (unsigned r = 0; r < 8; ++r)
            for (unsigned c = 0; c < f->width[s]; ++c)
                f->data[s][r * f->width[s] + c] = c
                    ? 100 * (c - 1) + r + (kind == 2 && !s ? 10 : 0) : 1;
    }
    if (kind == 11)
        for (unsigned s = 0; s < 2; ++s)
            for (unsigned r = 0; r < 8; ++r)
                f->data[s][r * f->width[s]] = wl_columnar_float_to_bits(1.0);
    if (kind == 10)
        for (unsigned r = 0; r < 8; ++r)
            f->data[0][r * f->width[0] + 1] = -(int64_t)(r + 1);
    add(text, sizeof(text), &used, ".decl output(");
    for (unsigned s = 0; s < 2; ++s)
        for (unsigned c = 0; c < f->width[s]; ++c)
            add(text, sizeof(text), &used, "%s%c%u:%s",
                s || c ? "," : "", 'a' + s, c,
                !c && kind == 11 ? "float" : "int64");
    add(text, sizeof(text), &used, ")\noutput(");
    for (unsigned s = 0; s < 2; ++s)
        for (unsigned c = 0; c < f->width[s]; ++c)
            if (c && kind == 7) add(text, sizeof(text), &used,
                    s ? ",b%u * 2" : ",a%u + 1", c);
            else if (c && kind == 10 && !s) add(text, sizeof(text), &used,
                    ",a%u / b1", c);
            else if (c) add(text, sizeof(text), &used, ",%c%u", 'a' + s, c);
            else add(text, sizeof(text), &used, "%sk", s ? "," : "");
    add(text, sizeof(text), &used, ") :- a(k");
    for (unsigned c = 1; c < f->width[0]; ++c)
        add(text, sizeof(text), &used, ",a%u", c);
    add(text, sizeof(text), &used, "), b(k");
    for (unsigned c = 1; c < f->width[1]; ++c)
        add(text, sizeof(text), &used, ",b%u", c);
    add(text, sizeof(text), &used, "), a1 < b1.\n");
    if (kind == 8 || kind == 9)
        strcpy(text, ".decl a(k:int64,p1:int64)\n.decl b(k:int64,p1:int64)\n"
            ".decl output(x:int64,y:int64)\noutput(x,y):-a(k,x),b(k,y),x<y.\n");
    wirelog_error_t error;
    f->program = wirelog_parse_string(text, &error);
    CHECK(f->program && !wl_plan_from_program(f->program, &f->plan));
    const wl_plan_relation_t *head = &f->plan->strata[0].relations[0];
    wl_plan_op_t *ops = (wl_plan_op_t *)head->ops;
    CHECK(head->op_count == 5 && head->ops[1].op == WL_PLAN_OP_JOIN);
    if (comparisons) {
        /* Extend the actual parsed predicate before either session exists.
         * (old predicate == true) preserves every row with depth at most2. */
        CHECK(ops[2].op == WL_PLAN_OP_FILTER);
        wl_plan_expr_buffer_t *expr = &ops[2].filter_expr;
        uint32_t old_size = expr->size;
        expr->data = realloc(expr->data, old_size + 3u * comparisons);
        CHECK(expr->data);
        for (unsigned i = 0; i < comparisons; ++i) {
            uint32_t at = old_size + 3u * i;
            expr->data[at] = WL_PLAN_EXPR_BOOL;
            expr->data[at + 1u] = 1;
            expr->data[at + 2u] = WL_PLAN_EXPR_CMP_EQ;
        }
        expr->size = old_size + 3u * comparisons;
    }
    if (kind == 5) ops[0].delta_mode = WL_DELTA_FORCE_EMPTY;
    if (kind == 6) {
        ops[0].delta_mode = WL_DELTA_FORCE_DELTA;
        ops[1].delta_mode = WL_DELTA_FORCE_FULL;
    }
    CHECK(!wl_evaluation_control_create(0, &f->control));
    wl_columnar_memory_resolution_t resolution = {
        .budget_bytes = UINT64_C(512) << 20,
            .usable_bytes = UINT64_C(512) << 20,
            .mode = WL_COLUMNAR_MEMORY_MODE_ENFORCING
    };
    f->governor = wl_columnar_memory_governor_ref_create(&resolution);
    CHECK(f->governor);
    wl_session_options_t options;
    wl_session_options_init(&options);
    options.evaluation_control = f->control;
    options.memory_governor = f->governor;
    CHECK(!wl_session_create_with_options(wl_backend_columnar(), f->plan, 1,
        &options, &f->session));
    CHECK(!wl_session_create(wl_backend_columnar(), f->plan, 1, &f->raw));
    uint64_t bytes = (f->width[0] + f->width[1]) * sizeof(int64_t)
        + (timestamps ? sizeof(col_delta_timestamp_t) : 0);
    ((wl_col_session_t *)f->session)->join_batch_bytes = budget_rows
        ? bytes * budget_rows : 1;
    ((wl_col_session_t *)f->raw)->join_batch_bytes = budget_rows
        ? bytes * budget_rows : 1;
    for (unsigned s = 0; s < 2; ++s) {
        char name[2] = {(char)('a' + s), 0};
        wl_session_t *sessions[] = {f->session, f->raw};
        for (unsigned i = 0; i < 2; ++i) {
            CHECK(!wl_session_insert(sessions[i], name, f->data[s],
                f->rows[s] ? f->rows[s] : 1, f->width[s]));
            if (!f->rows[s]) CHECK(!wl_session_remove(sessions[i], name,
                    f->data[s], 1, f->width[s]));
            if (timestamps) {
                col_rel_t *rel =
                    session_find_rel((wl_col_session_t *)sessions[i], name);
                CHECK(!col_rel_enable_timestamps(rel));
                for (unsigned r = 0; r < rel->nrows; ++r)
                    rel->timestamps[r] = (col_delta_timestamp_t){
                        .iteration = 100 + r, .stratum = s, .worker = r,
                        ._reserved = 7, .multiplicity = (int64_t)r - 4
                    };
                wl_columnar_relation_touch_storage(rel);
            }
        }
    }
    if (kind == 6) {
        wl_session_t *sessions[] = {f->session, f->raw};
        for (unsigned i = 0; i < 2; ++i) {
            col_rel_t *full = session_find_rel((wl_col_session_t *)sessions[i],
                    "a");
            col_rel_t *delta = col_rel_new_like("$d$a", full);
            CHECK(delta);
            bool denied = false;
            CHECK(!col_rel_append_rows_atomic(delta,
                f->data[0] + 2 * f->width[0],
                1, f->width[0], &denied));
            if (timestamps &&
                !delta->timestamps) CHECK(!col_rel_enable_timestamps(delta));
            CHECK(!session_add_rel((wl_col_session_t *)sessions[i], delta));
        }
    }
}

static void
init(fixture_t *f, unsigned kind, bool timestamps, unsigned budget_rows)
{
    init_with_filter(f, kind, timestamps, budget_rows, 0, 128);
}

static void
destroy(fixture_t *f)
{
    wl_columnar_join_pipeline_test_numeric_checkpoint = NULL; active = NULL;
    CHECK(!wl_session_try_destroy(&f->session));
    CHECK(!wl_session_try_destroy(&f->raw));
    wl_plan_free(f->plan); wirelog_program_free(f->program);
    CHECK(!wl_columnar_memory_reserved(wl_columnar_memory_governor_ref_get(
            f->governor)));
    wl_columnar_memory_governor_ref_release(f->governor);
    wl_evaluation_control_release(f->control);
}

static void
verify(fixture_t *f, wl_session_t *session)
{
    unsigned saved_events = f->events;
    bool saved[8][8]; memcpy(saved, f->seen, sizeof(saved));
    memset(f->seen, 0, sizeof(f->seen)); f->events = 0;
    col_rel_t *out = session_find_rel((wl_col_session_t *)session, "output");
    unsigned expected = f->kind == 6 ? 5 : (f->kind < 2 || f->kind == 7 ||
        f->kind == 8 || f->kind == 11) ? 28 : 0;
    CHECK(out && out->nrows == expected && out->ncols == f->output_width &&
        !out->timestamps);
    if (f->kind == 11) CHECK(out->column_types
            && out->column_types[0] == WIRELOG_TYPE_FLOAT
            && out->column_types[2] == WIRELOG_TYPE_FLOAT);
    int64_t row[257];
    for (unsigned r = 0; r < out->nrows; ++r) {
        for (unsigned c = 0; c < out->ncols; ++c) row[c] = out->columns[c][r];
        capture("output", row, out->ncols, 1, f);
    }
    CHECK(f->events == expected);
    for (unsigned a = 0; a < 8; ++a)
        for (unsigned b = 0; b < 8; ++b)
            CHECK(f->seen[a][b] == (expected && a < b &&
                (f->kind != 6 || a == 2)));
    f->events = saved_events; memcpy(f->seen, saved, sizeof(saved));
    for (unsigned s = 0; s < 2; ++s) {
        char name[2] = {(char)('a' + s), 0};
        col_rel_t *input = session_find_rel((wl_col_session_t *)session, name);
        CHECK(input && input->nrows == f->rows[s]);
        for (unsigned r = 0; r < input->nrows; ++r) {
            for (unsigned c = 0; c < input->ncols; ++c)
                CHECK(input->columns[c][r] == f->data[s][r * input->ncols + c]);
            if (input->timestamps) {
                col_delta_timestamp_t stamp = input->timestamps[r];
                CHECK(stamp.iteration == 100 + r && stamp.stratum == s
                    && stamp.worker == r && stamp._reserved == 7
                    && stamp.multiplicity == (int64_t)r - 4);
            }
        }
    }
}

static void
never_inserted_domains(unsigned filtered)
{
    static const char text[] =
        ".decl a(k:int64,x:int64)\n.decl b(k:int64,y:int64)\n"
        ".decl output(x:int64,y:int64)\noutput(x,y) :- a(k,x), b(k,y).\n";
    for (unsigned empty = 1; empty < 4; ++empty)
        for (unsigned batch = 0; batch < 2; ++batch){
            fixture_t f = {0};
            wirelog_error_t error;
            f.program = wirelog_parse_string(text, &error);
            CHECK(f.program && !wl_plan_from_program(f.program, &f.plan));
            if (filtered){
                /* Explicit internal-plan variant on the real session host;
                 * the base program above is compiler-generated unchanged. */
                const uint8_t predicate[] = {WL_PLAN_EXPR_VAR, 4, 0,
                                             'c', 'o', 'l', '1',
                                             WL_PLAN_EXPR_CONST_INT, 23, 0,
                                             0, 0, 0, 0, 0, 0,
                                             WL_PLAN_EXPR_CMP_EQ};
                wl_plan_op_t *join = NULL;
                for (uint32_t i = 0;
                    i < f.plan->strata[0].relations[0].op_count; ++i){
                    wl_plan_op_t *op = &((wl_plan_op_t *)
                        f.plan->strata[0].relations[0].ops)[i];
                    if (op->op == WL_PLAN_OP_JOIN) join = op;
                }
                CHECK(join && !join->right_filter_expr.data
                    && !join->right_filter_expr.size);
                join->right_filter_expr.data = malloc(sizeof(predicate));
                CHECK(join->right_filter_expr.data);
                memcpy(join->right_filter_expr.data, predicate,
                    sizeof(predicate));
                join->right_filter_expr.size = sizeof(predicate);
            }
            CHECK(!wl_evaluation_control_create(0, &f.control));
            wl_columnar_memory_resolution_t resolution = {
                .budget_bytes = 1u << 24, .usable_bytes = 1u << 24,
                    .mode = WL_COLUMNAR_MEMORY_MODE_ENFORCING
            };
            f.governor =
                wl_columnar_memory_governor_ref_create(&resolution);
            CHECK(f.governor);
            wl_session_options_t options; wl_session_options_init(&options);
            options.evaluation_control = f.control;
            options.memory_governor = f.governor;
            CHECK(!wl_session_create_with_options(wl_backend_columnar(),
                f.plan, 1, &options, &f.session));
            CHECK(!wl_session_create(wl_backend_columnar(), f.plan, 1,
                &f.raw));
            wl_session_t *sessions[] = {f.session, f.raw};
            int64_t rows[][2] = {{7, 19}, {7, 23}};
            for (unsigned i = 0; i < 2; ++i){
                ((wl_col_session_t *)sessions[i])->join_batch_bytes =
                    batch ? 64 : 0;
                for (unsigned side = 0; side < 2; ++side){
                    char name[] = {(char)('a' + side), 0};
                    if (!(empty & (1u << side))) CHECK(!wl_session_insert(
                                sessions[i], name, rows[side], 1, 2));
                    else{
                        const col_rel_t *rel = session_find_rel(
                            (wl_col_session_t *)sessions[i], name);
                        CHECK(rel && !rel->schema_ok && !rel->ncols
                            && !rel->nrows && rel->storage_owner == rel);
                    }
                }
                int result = finish(sessions[i]);
                if (result) fprintf(stderr,
                        "bare session side=%u batch=%u i=%u result=%d\n",
                        empty, batch, i, result);
                CHECK(!result);
            }
            const col_rel_t *out = session_find_rel(
                (wl_col_session_t *)f.session, "output");
            const col_rel_t *raw = session_find_rel(
                (wl_col_session_t *)f.raw, "output");
            CHECK(out && raw && !out->nrows && !raw->nrows
                && out->ncols == 2 && raw->ncols == 2 && !out->timestamps);
            for (unsigned c = 0; c < 2; ++c) CHECK(out->column_types[c]
                    == raw->column_types[c]);
            /* Terminal ACK releases the original descriptors: first insertion
             * into the same never-inserted relation and a dirty successor work. */
            for (unsigned i = 0; i < 2; ++i){
                for (unsigned side = 0; side < 2; ++side){
                    char name[] = {(char)('a' + side), 0};
                    if (empty & (1u << side)) CHECK(!wl_session_insert(
                                sessions[i], name, rows[side], 1, 2));
                }
                /* Dirty batch admission remains a separate policy unit.
                 * This witness checks descriptor release with its admitted
                 * ordinary successor after the configured fresh empty run. */
                ((wl_col_session_t *)sessions[i])->join_batch_bytes = 0;
                CHECK(!finish(sessions[i]));
                const col_rel_t *head = session_find_rel(
                    (wl_col_session_t *)sessions[i], "output");
                CHECK(head && head->nrows == 1 && head->ncols == 2
                    && head->columns[0][0] == 19 &&
                    head->columns[1][0] == 23);
            }
            destroy(&f);
        }
}

/* This first destination preserves the existing unobserved STEP admission.
* Observed/SNAPSHOT and strict/capped streaming are separate host units. */
/* Each case retains the complete controlled/raw/repeat/destruction history. */
static void
domain(unsigned kind, unsigned ts)
{
    fixture_t f; init(&f, kind, ts, 2); observe(&f);
    int rc = finish(f.session);
    if (rc) fprintf(stderr,
            "kind=%u ts=%u rc=%d exchange=%u consumer=%u restored=%u sink=%u ack=%u\n",
            kind, ts, rc, hits[11], hits[12], hits[13], hits[3],
            hits[5]);
    CHECK(!rc);
    CHECK(hits[WL_COLUMNAR_JOIN_PIPELINE_TEST_PREPARED] == 1
        && hits[WL_COLUMNAR_JOIN_PIPELINE_TEST_PRODUCER_DONE] == 1);
    unsigned pairs = kind == 6 ? 8 : kind == 3 || kind == 4 ||
        kind == 5 || kind == 9 ? 0 : 64;
    unsigned output = kind == 6 ? 5 : kind < 2 || kind == 7 ||
        kind == 8 || kind == 11 ? 28 : 0;
    CHECK(hits[WL_COLUMNAR_JOIN_PIPELINE_TEST_EXCHANGED] ==
        (pairs ? pairs / 2 : 1)
        && hits[WL_COLUMNAR_JOIN_PIPELINE_TEST_RESTORED] ==
        (pairs ? pairs / 2 : 1)
        && hits[WL_COLUMNAR_JOIN_PIPELINE_TEST_CONSUMER] > 0);
    CHECK(hits[WL_COLUMNAR_JOIN_PIPELINE_TEST_SINK] == output
        && hits[WL_COLUMNAR_JOIN_PIPELINE_TEST_AFTER_ACK] == pairs / 2);
    verify(&f, f.session);
    CHECK(!finish(f.raw)); verify(&f, f.raw);
    CHECK(!finish(f.session)); verify(&f, f.session);
    destroy(&f);
}

static struct {
    unsigned fault, initial, last, visits, events;
    bool stopped, retired, seen[13][13];
    unsigned pressure, need;
    uint32_t rows, capacity;
    uint64_t storage, view;
    int64_t **columns;
    col_delta_timestamp_t *timestamps;
    wl_columnar_memory_reservation_t peer;
} growth;

static void
growth_row(const char *name, const int64_t *row, uint32_t width, int32_t diff,
    void *data)
{
    (void)data;
    if (strcmp(name, "output")) return;
    CHECK(width == 257 && diff == 1 && row[0] == 1 && row[128] == 1);
    int64_t a = row[1], b = row[129];
    CHECK(a >= 0 && a < b && b < 13 && !growth.seen[a][b]);
    for (unsigned i = 1; i < 128; ++i) CHECK(row[i] == 100*(i-1) + a);
    for (unsigned i = 1; i < 129; ++i) CHECK(row[128+i] == 100*(i-1) + b);
    growth.seen[a][b] = true;
    ++growth.events;
}

static void
growth_checkpoint(wl_evaluation_control_t *original, const col_rel_t *output,
    uint32_t need,
    const wl_columnar_relation_capacity_retirement_t *d)
{
    CHECK(output->ncols == 257);
    if (growth.pressure == 1 && growth.retired) return;
    if (!d) {
        CHECK(!growth.visits && output->nrows);
        growth.rows = output->nrows;
        growth.capacity = output->capacity;
        growth.storage = output->storage_generation;
        growth.view = output->view_generation;
        growth.columns = output->columns;
        growth.timestamps = output->timestamps;
        if (growth.pressure) {
            CHECK(need > output->capacity &&
                need < (uint64_t)output->capacity * 2);
            growth.need = need;
            uint64_t exact = (uint64_t)output->ncols *
                (sizeof(int64_t *) + need * sizeof(int64_t));
            if (output->timestamps) exact += need * sizeof(*output->timestamps);
            wl_columnar_memory_governor_t *gov =
                wl_columnar_memory_governor_ref_get(output->memory_governor);
            uint64_t free_bytes = (UINT64_C(512) <<
                20) - wl_columnar_memory_reserved(gov);
            CHECK(free_bytes > exact && wl_columnar_memory_reserve(gov,
                free_bytes - exact + (growth.pressure == 2), &growth.peer));
        }
        if (growth.fault ==
            UINT32_MAX) wl_columnar_relation_test_fail_next_reservation_commit();
        else if (growth.fault) wl_columnar_relation_test_growth_fail_allocation
                = growth.fault;
        return;
    }
    CHECK(d->target == output && !growth.events);
    /* A failed speculative request must not taint the exact retry. The
     * first retirement turn still owns both images on successful growth. */
    CHECK(!output->memory_budget_denial_pending);
    CHECK(output->nrows == growth.rows &&
        output->view_generation == growth.view);
    if (!growth.visits && growth.fault) {
        CHECK(output->columns == growth.columns &&
            output->timestamps == growth.timestamps &&
            output->storage_generation == growth.storage &&
            output->capacity == growth.capacity);
    } else if (!growth.visits) {
        CHECK(d->columns == growth.columns &&
            d->timestamps == growth.timestamps);
        CHECK(output->storage_generation == growth.storage + 1 &&
            output->capacity > growth.capacity);
        for (uint32_t i = 0; i < output->ncols; i++)
            CHECK(!memcmp(output->columns[i], d->columns[i],
                growth.rows * sizeof(int64_t)));
    }
    if (!growth.visits) {
        if (growth.pressure) {
            CHECK(growth.pressure == 1);
            CHECK(growth.fault ? output->capacity < growth.need
                : output->capacity == growth.need);
            CHECK(wl_columnar_memory_rollback(&growth.peer));
        }
        growth.initial = d->remaining;
        uint32_t expected = !growth.fault || growth.fault == UINT32_MAX
            ? 257 : growth.fault == 1 ? 0 : growth.fault - 2;
        CHECK(growth.initial == expected);
        CHECK(d->refund == (growth.fault != 0));
    } else CHECK(d->remaining == growth.last ||
            d->remaining + 1 == growth.last);
    ++growth.visits;
    growth.last = d->remaining;
    if (!growth.pressure && !growth.fault && d->remaining == 256 &&
        !growth.stopped) {
        wl_evaluation_control_request_cancel(original);
        growth.stopped = true;
    }
    if (!d->remaining && !d->columns && !d->timestamps) growth.retired = true;
}

static void
growth_domain(unsigned fault, unsigned pressure)
{
    fixture_t f;
    init(&f, 1, true, 64);
    for (unsigned side = 0; side < 2; ++side) {
        int64_t rows[5 * 129];
        for (unsigned i = 0; i < 5; ++i)
            for (unsigned col = 0; col < f.width[side]; ++col)
                rows[i*f.width[side]+col] = col ? 100*(col-1)+8+i : 1;
        CHECK(!wl_session_insert(f.session, side ? "b" : "a", rows, 5,
            f.width[side]));
    }
    wl_session_set_delta_cb(f.session, growth_row, NULL);
    memset(&growth, 0, sizeof(growth));
    growth.fault = fault;
    growth.pressure = pressure;
    wl_columnar_memory_reservation_init(&growth.peer);
    wl_columnar_join_pipeline_test_capacity_checkpoint = growth_checkpoint;
    /* These 257-wide histories take 1,005,739 STEP turns including the
     * bounded retirement of nonstream and stream intermediates. */
    const unsigned turns = 1250000;
    int rc = finish_with_limit(f.session, turns);
    wl_columnar_join_pipeline_test_capacity_checkpoint = NULL;
    CHECK(wl_columnar_memory_denials(wl_columnar_memory_governor_ref_get(
            f.governor)) == pressure);
    if (pressure == 1 && !fault) {
        CHECK(!rc && growth.retired && growth.need && growth.events == 78);
    } else {
        int expected = pressure == 2 ? ENOSPC : fault ? ENOMEM :
            WL_EVALUATION_CONTROL_CANCELLED;
        if (rc != expected) fprintf(stderr, "growth rc=%d expected=%d\n", rc,
                expected);
        const col_rel_t *published =
            session_find_rel((wl_col_session_t *)f.session, "output");
        CHECK(!published || !published->nrows);
        CHECK(rc == expected
            && !growth.events &&
            !wl_columnar_relation_test_growth_fail_allocation);
        CHECK(wl_session_budget_denied(f.session) == (pressure == 2));
        if (pressure == 2) {
            CHECK(!growth.visits && growth.need &&
                wl_columnar_memory_rollback(&growth.peer));
        } else CHECK(growth.visits >= growth.initial && growth.retired);
        wl_evaluation_control_report_t report;
        CHECK(!wl_evaluation_control_report(f.control,
            &report) && report.result == rc
            && !report.cleanup_status);
        CHECK(!wl_evaluation_control_reset(f.control)
            && !finish_with_limit(f.session, turns));
    }
    CHECK(!wl_session_budget_denied(f.session));
    CHECK(growth.events == 78);
    CHECK(!finish(f.session) && growth.events == 78);
    destroy(&f);
}

static void
capacity_domains(void)
{
    for (unsigned ts = 0; ts < 2; ++ts)
        for (unsigned rows = 0; rows < 2; ++rows) {
            fixture_t f; init(&f, 0, ts, rows); observe(&f);
            CHECK(!finish(f.session)); verify(&f, f.session);
            CHECK(hits[WL_COLUMNAR_JOIN_PIPELINE_TEST_PREPARED] == rows);
            CHECK(hits[WL_COLUMNAR_JOIN_PIPELINE_TEST_AFTER_ACK] == rows * 64);
            destroy(&f);
        }
}

static void
domains(void)
{
    never_inserted_domains(0);
    never_inserted_domains(1);
    for (unsigned kind = 0; kind < 12; ++kind)
        for (unsigned ts = 0; ts < 2; ++ts) {
            if (kind == 10) continue; /* Separate ERANGE qualification. */
            domain(kind, ts);
        }
    capacity_domains();
}

static void
recovery(unsigned first_work, unsigned last_work)
{
    static const wl_columnar_filter_stage_t stages[] = {
        WL_COLUMNAR_FILTER_STAGE_BATCH, WL_COLUMNAR_FILTER_STAGE_SOURCE,
        WL_COLUMNAR_FILTER_STAGE_DECIDE, WL_COLUMNAR_FILTER_STAGE_CONTROL,
        WL_COLUMNAR_FILTER_STAGE_FINISH, WL_COLUMNAR_FILTER_STAGE_RESET,
        WL_COLUMNAR_FILTER_STAGE_DONE
    };
    unsigned schema_begin = 14 + 2 * (sizeof(stages) / sizeof(*stages));
    for (unsigned point = 0; point < schema_begin + 4; ++point)
        for (unsigned work = first_work; work <= last_work; ++work) {
            fixture_t f; init(&f, point >= schema_begin ? 5 : 0, true, 2);
            observe(&f);
            target = point <
                14 ? point + 1 : WL_COLUMNAR_JOIN_PIPELINE_TEST_CONSUMER;
            stop_consumer_stage = point < 14 ||
                point >= schema_begin ? 0 : stages[(point - 14) / 2];
            stop_consumer_ordinal = point < 14 ? 0 : 1 + (point - 14) % 2;
            if (point >= schema_begin) target = 11 + point - schema_begin;
            stopped = false; work_stop = work;
            if (work) CHECK(!wl_evaluation_control_configure(f.control,
                    UINT64_C(1000000000)));
            int rc = finish(f.session);
            CHECK(stopped && rc == (work ? WL_EVALUATION_CONTROL_WORK_LIMIT
                : WL_EVALUATION_CONTROL_CANCELLED));
            col_rel_t *head = session_find_rel((wl_col_session_t *)f.session,
                    "output");
            CHECK(!head || !head->nrows);
            wl_evaluation_control_report_t report;
            CHECK(!wl_evaluation_control_report(f.control, &report)
                && report.result == rc && report.attempt_id == attempt);
            target = 0;
            stop_consumer_stage = 0;
            CHECK(!wl_evaluation_control_reset(f.control));
            CHECK(!wl_evaluation_control_configure(f.control, 0));
            observe(&f);
            CHECK(!finish(f.session)); verify(&f, f.session);
            CHECK(hits[WL_COLUMNAR_JOIN_PIPELINE_TEST_AFTER_ACK] ==
                (f.kind == 5 ? 0 : 32));
            destroy(&f);
        }
    for (unsigned work = first_work; work <= last_work; ++work) {
        fixture_t f;
        init(&f, 0, true, 1);
        observe(&f);
        wl_columnar_memory_governor_t *gov =
            wl_columnar_memory_governor_ref_get(f.governor);
        wl_columnar_memory_reservation_init(&peer);
        CHECK(wl_columnar_memory_reserve(gov,
            (UINT64_C(508) << 20) - wl_columnar_memory_reserved(gov), &peer));
        wait_for_mixed_ack = true;
        empty_ack = nonempty_after_empty = stopped = false;
        prior_extent = 0;
        target = work ? WL_COLUMNAR_JOIN_PIPELINE_TEST_PRODUCER_DONE
            : WL_COLUMNAR_JOIN_PIPELINE_TEST_AFTER_ACK;
        work_stop = work;
        if (work) CHECK(!wl_evaluation_control_configure(f.control,
                UINT64_C(1000000000)));
        int rc = finish(f.session);
        CHECK(stopped && nonempty_after_empty && !f.events
            && rc ==
            (work ? WL_EVALUATION_CONTROL_WORK_LIMIT :
            WL_EVALUATION_CONTROL_CANCELLED));
        col_rel_t *head = session_find_rel((wl_col_session_t *)f.session,
                "output");
        CHECK(!head || !head->nrows);
        CHECK(wl_columnar_memory_reserved(gov) >= peer.bytes);
        wait_for_mixed_ack = false;
        target = 0;
        CHECK(!wl_evaluation_control_reset(f.control));
        CHECK(!wl_evaluation_control_configure(f.control, 0));
        observe(&f);
        CHECK(!finish(f.session));
        verify(&f, f.session);
        CHECK(hits[WL_COLUMNAR_JOIN_PIPELINE_TEST_AFTER_ACK] == 64);
        CHECK(wl_columnar_memory_rollback(&peer));
        destroy(&f);
    }
}

static void
failures(void)
{
    for (unsigned fail = 0; fail < 10; ++fail) {
        fixture_t f; init(&f, 0, true, 2); observe(&f);
        if (fail < 2 ||
            fail == 9) wl_columnar_join_test_attempt_fail_allocation = fail ==
                9 ? 2 : (int)fail;
        else wl_columnar_join_batch_test_prepare_fail_allocation = fail - 1;
        int rc = finish(f.session);
        if (rc != ENOMEM) fprintf(stderr, "failure=%u rc=%d bootstrap=%u\n",
                fail, rc, hits[9]);
        CHECK(rc == ENOMEM && !f.events);
        wl_columnar_join_test_attempt_fail_allocation = -1;
        wl_columnar_join_batch_test_prepare_fail_allocation = 0;
        CHECK(!wl_evaluation_control_reset(f.control));
        CHECK(!wl_evaluation_control_configure(f.control, 0));
        observe(&f);
        CHECK(!finish(f.session)); verify(&f, f.session);
        CHECK(!f.events);
        destroy(&f);
    }
    for (unsigned fault = 0; fault < 8; ++fault) {
        fixture_t f; init(&f, 0, true, 2); observe(&f);
        wl_columnar_memory_reservation_init(&peer);
        sink_allocation_fault = fault == 0;
        denial_event = fault == 1 ? WL_COLUMNAR_JOIN_PIPELINE_TEST_BOOTSTRAP
            : fault == 2 ? WL_COLUMNAR_JOIN_PIPELINE_TEST_KEYS
            : fault == 3 ? WL_COLUMNAR_JOIN_PIPELINE_TEST_AFTER_ACK : 0;
        static const unsigned phases[] = {1, 7, 11, 12};
        denial_phase = fault >= 4 ? phases[fault - 4] : 0;
        wl_columnar_join_batch_test_prepare_checkpoint = denial_phase
            ? prepare_checkpoint : NULL;
        int rc = finish(f.session);
        CHECK(rc == (sink_allocation_fault ? ENOMEM : ENOSPC));
        col_rel_t *head = session_find_rel((wl_col_session_t *)f.session,
                "output");
        CHECK(!head || !head->nrows);
        if (!sink_allocation_fault) {
            CHECK(peer.governor && peer.bytes
                && ((wl_col_session_t *)f.session)->memory_budget_denied);
            CHECK(wl_columnar_memory_reserved(
                    wl_columnar_memory_governor_ref_get(f.governor)) >=
                peer.bytes);
            CHECK(wl_columnar_memory_rollback(&peer));
        }
        wl_columnar_relation_test_constructor_fail_allocation = 0;
        wl_columnar_join_batch_test_prepare_checkpoint = NULL;
        sink_allocation_fault = false; denial_event = denial_phase = 0;
        CHECK(!wl_evaluation_control_reset(f.control));
        CHECK(!wl_evaluation_control_configure(f.control, 0));
        observe(&f);
        CHECK(!finish(f.session)); verify(&f, f.session);
        destroy(&f);
    }
    fixture_t expression; init(&expression, 10, true, 2); observe(&expression);
    CHECK(finish(expression.session) == ERANGE);
    CHECK(hits[WL_COLUMNAR_JOIN_PIPELINE_TEST_EXCHANGED] > 1
        && hits[WL_COLUMNAR_JOIN_PIPELINE_TEST_CONSUMER] > 0
        && hits[WL_COLUMNAR_JOIN_PIPELINE_TEST_AFTER_ACK] > 0);
    CHECK(finish(expression.raw) == ERANGE);
    col_rel_t *head = session_find_rel((wl_col_session_t *)expression.session,
            "output");
    CHECK(!head || !head->nrows);
    wl_evaluation_control_report_t report;
    CHECK(!wl_evaluation_control_report(expression.control, &report)
        && report.execution_status == ERANGE && report.result == ERANGE);
    destroy(&expression);
}

/* The actual composed consumer pays parent384+metadata256+child384.
 * Each framed/facade layer adds its existing384. */
static void
funding_composed(void)
{
    uint64_t measured = 0, setup_measured = 0;
    for (unsigned trial = 0; trial < 3; ++trial) {
        fixture_t f;
        init_with_filter(&f, 0, true, 2, trial == 2 ? 1000 : 0, 128);
        wl_col_session_t *session = (wl_col_session_t *)f.session;
        CHECK(!wl_evaluation_control_begin(f.control,
            f.session->operation_admission));
        uint64_t original = wl_evaluation_control_active_attempt_id(f.control);
        wl_columnar_eval_stack_cleanup_frame_t *frame = NULL;
        CHECK(!wl_columnar_eval_stack_cleanup_begin_attempt_controlled(session,
            &frame, f.control, original));
        wl_columnar_eval_plan_numeric_attempt_t record;
        wl_columnar_eval_plan_numeric_attempt_init(&record);
        wl_evaluation_control_t *grants[3] = {0}; int owners[3];
        for (unsigned i = 0; i < 3; ++i) {
            CHECK(!wl_evaluation_control_create(0, &grants[i]));
            CHECK(!wl_evaluation_control_attach(grants[i], &owners[i]));
        }
        unsigned turn = 0, refusals = 0, paid = 0, setup_turns = 0;
        int protocol = 0;
        bool started = false, acked = false, short_next = true;
        bool setup_started = false, setup_counted = false;
        uint64_t setup_original_start = 0;
        while (!acked) {
            CHECK(turn < 100000);
            unsigned slot = turn++ % 3;
            wl_evaluation_control_t *grant = grants[slot]; uint64_t work = 0;
            bool consumer = started &&
                record.phase == WL_COLUMNAR_EVAL_PLAN_NUMERIC_COMPOSE_JOIN_BATCH
                && !wl_columnar_join_pipeline_numeric_funding_work(&record,
                    &work) && work == 384;
            bool setup = started && record.phase ==
                WL_COLUMNAR_EVAL_PLAN_NUMERIC_COMPOSE_JOIN_BATCH
                && (!record.join_host || record.join_host_initialized_bytes
                <= wl_columnar_join_pipeline_numeric_host_size());
            bool underfund = trial && consumer && short_next;
            if (setup) ++setup_turns;
            if (setup && !setup_started) {
                CHECK(!wl_evaluation_control_test_active_consumed(f.control,
                    original, &setup_original_start));
                setup_started = true;
            }
            CHECK(!wl_evaluation_control_reset(grant));
            CHECK(!wl_evaluation_control_configure(grant,
                underfund ? 1023 : consumer ? 1536 : setup
                || (started && record.phase ==
                WL_COLUMNAR_EVAL_PLAN_NUMERIC_COMPOSE_JOIN_BATCH)
                ? WL_COLUMNAR_JOIN_PIPELINE_SETUP_MAX_WORK : 384));
            CHECK(!wl_evaluation_control_begin(grant, &owners[slot]));
            uint64_t id = wl_evaluation_control_active_attempt_id(grant);
            int rc;
            if (!started) {
                rc =
                    wl_columnar_eval_plan_numeric_composed_attempt_begin_batch_fallback
                    (
                    &record, &f.plan->strata[0].relations[0], 0, 5, frame,
                    session,
                    0, f.control, original, grant, id);
                CHECK(!rc); started = true;
            } else if (record.phase ==
                WL_COLUMNAR_EVAL_PLAN_NUMERIC_COMPOSE_PENDING) {
                rc =
                    wl_columnar_eval_plan_numeric_composed_consume_result(
                    &record,
                    protocol, grant, id);
                CHECK(!rc);
            } else if (record.phase ==
                WL_COLUMNAR_EVAL_PLAN_NUMERIC_COMPOSE_DONE) {
                eval_stack_t *stack =
                    wl_columnar_eval_stack_cleanup_stack(frame);
                CHECK(stack && stack->top == 1 && stack->items[0].owned);
                col_rel_t *out = stack->items[0].rel;
                CHECK(out && out->nrows == 28 && out->ncols == 4);
                for (unsigned r = 0; r < out->nrows; ++r) {
                    int64_t row[4];
                    for (unsigned c = 0; c < 4;
                        ++c) row[c] = out->columns[c][r];
                    capture("output", row, 4, 1, &f);
                }
                CHECK(f.events == 28);
                rc = wl_columnar_eval_plan_numeric_composed_attempt_ack(&record,
                        grant, id);
                CHECK(!rc); acked = true;
            } else {
                rc =
                    wl_columnar_eval_plan_numeric_composed_attempt_step(&record,
                        grant, id);
                if (underfund) {
                    CHECK(rc == WL_EVALUATION_CONTROL_WORK_LIMIT
                        && record.phase ==
                        WL_COLUMNAR_EVAL_PLAN_NUMERIC_COMPOSE_JOIN_BATCH);
                    CHECK(wl_evaluation_control_active_attempt_id(f.control) ==
                        original);
                    ++refusals; short_next = false;
                } else {
                    protocol = rc;
                    CHECK(!rc ||
                        record.phase ==
                        WL_COLUMNAR_EVAL_PLAN_NUMERIC_COMPOSE_PENDING);
                    if (consumer) {
                        ++paid; short_next = true;
                    }
                }
            }
            if (setup && record.join_host_initialized_bytes
                > wl_columnar_join_pipeline_numeric_host_size()
                && !setup_counted) {
                uint64_t work;
                CHECK(!wl_evaluation_control_test_active_consumed(f.control,
                    original, &work));
                work -= setup_original_start;
                if (!trial) setup_measured = work;
                else CHECK(work == setup_measured + (trial == 2 ? 2000 : 0));
                setup_counted = true;
            }
            (void)wl_evaluation_control_finish(grant, &owners[slot], 0, 0);
            wl_evaluation_control_report_t report;
            CHECK(!wl_evaluation_control_report(grant, &report));
            if (underfund) CHECK(report.consumed == 640);
            else if (consumer)
                CHECK(!report.result && report.consumed >= 1024
                    && report.consumed <= 1536);
        }
        CHECK(setup_counted && paid > 64 && refusals == (trial ? paid : 0));
        if (trial == 2) CHECK(setup_turns > 2000);
        CHECK(!wl_columnar_eval_stack_cleanup_finish(&frame));
        CHECK(!wl_evaluation_control_finish(f.control,
            f.session->operation_admission, 0, 0));
        wl_evaluation_control_report_t original_report;
        CHECK(!wl_evaluation_control_report(f.control, &original_report));
        if (!trial) measured = original_report.consumed;
        else if (trial == 1) CHECK(original_report.consumed == measured);
        else CHECK(original_report.consumed > measured);
        if (trial == 2) {
            CHECK(!finish(f.raw));
            verify(&f, f.raw);
        }
        for (unsigned i = 0; i < 3; ++i) {
            CHECK(!wl_evaluation_control_detach(grants[i], &owners[i]));
            wl_evaluation_control_release(grants[i]);
        }
        destroy(&f);
    }
}

typedef struct {
    fixture_t fixture;
    wl_columnar_eval_plan_numeric_attempt_t record;
    wl_columnar_eval_stack_cleanup_frame_t *frame;
    wl_evaluation_control_t *grant;
    uint64_t grant_id, consumed, original;
    int grant_owner, protocol;
} setup_fixture_t;

static void
setup_grant_begin(setup_fixture_t *s, uint64_t limit)
{
    CHECK(!wl_evaluation_control_reset(s->grant));
    CHECK(!wl_evaluation_control_configure(s->grant, limit));
    CHECK(!wl_evaluation_control_begin(s->grant, &s->grant_owner));
    s->grant_id = wl_evaluation_control_active_attempt_id(s->grant);
}

static void
setup_grant_end(setup_fixture_t *s)
{
    (void)wl_evaluation_control_finish(s->grant, &s->grant_owner, 0, 0);
    wl_evaluation_control_report_t report;
    CHECK(!wl_evaluation_control_report(s->grant, &report));
    s->consumed = report.consumed;
}

static unsigned host_clear_sequences, host_clear_real_sequences;
static bool host_clear_last_pending;
static int setup_turn_raw(setup_fixture_t *, uint64_t);

static int
host_clear_grant(setup_fixture_t *s, uint64_t limit, uint64_t *consumed,
    bool *done)
{
    int owner;
    wl_evaluation_control_t *funding = NULL;
    CHECK(!wl_evaluation_control_create(limit, &funding));
    CHECK(!wl_evaluation_control_attach(funding, &owner));
    CHECK(!wl_evaluation_control_begin(funding, &owner));
    int rc = wl_columnar_join_pipeline_test_retirement_clear(&s->record,
            funding, wl_evaluation_control_active_attempt_id(funding), done);
    CHECK(wl_evaluation_control_finish(funding, &owner, rc, 0) == rc);
    wl_evaluation_control_report_t report;
    CHECK(!wl_evaluation_control_report(funding, &report));
    *consumed = report.consumed;
    CHECK(!wl_evaluation_control_detach(funding, &owner));
    wl_evaluation_control_release(funding);
    return rc;
}

/* A drained host retirement zeroes its scalar receipt one CHUNK per 256
 * action, from the end. Every chunk but the last is driven here through
 * the host's own retirement step: one short of 256 at the first and middle
 * chunk changes nothing, and 256 clears exactly one chunk. The last chunk
 * is left to the host's cleanup, so the caller's turns are those of the
 * former one-action clear. */
static void
host_clear_until_last(setup_fixture_t *s)
{
    const size_t chunk = WL_COLUMNAR_RELATION_SCALAR_CLEAR_CHUNK;
    const size_t size = sizeof(wl_columnar_relation_scalar_retirement_t);
    const unsigned steps = (unsigned)((size + chunk - 1u) / chunk);
    unsigned char before[sizeof(wl_columnar_relation_scalar_retirement_t)];
    unsigned char after[sizeof(before)];
    bool drained = false;
    unsigned index = 0;
    if (!s->record.join_host
        || wl_columnar_join_pipeline_test_retirement_view(&s->record,
        &drained, &index, before, sizeof(before))) return;
    if (host_clear_last_pending) {
        /* Only the host's own cleanup turn may finish the last chunk. */
        CHECK(drained ? index == steps - 1u : !index);
        host_clear_last_pending = drained;
        return;
    }
    CHECK(!index);
    if (!drained) return;
    for (; index + 1u < steps; ++index) {
        const size_t end = size - (size_t)index * chunk;
        const size_t begin = end - chunk;
        uint64_t consumed = 0;
        bool done = true, now = false;
        unsigned at = 0;
        if (index == 0u || index == steps / 2u) {
            CHECK(host_clear_grant(s, 255, &consumed, &done)
                == WL_EVALUATION_CONTROL_WORK_LIMIT && !consumed && !done);
            CHECK(!wl_columnar_join_pipeline_test_retirement_view(&s->record,
                &now, &at, after, sizeof(after)) && now && at == index
                && !memcmp(before, after, sizeof(before)));
        }
        done = true;
        CHECK(!host_clear_grant(s, 256, &consumed, &done) && consumed == 256
            && !done);
        CHECK(!wl_columnar_join_pipeline_test_retirement_view(&s->record,
            &now, &at, after, sizeof(after)) && now && at == index + 1u
            && !memcmp(before, after, begin));
        for (size_t i = begin; i != size; ++i) CHECK(!after[i]);
        memcpy(before, after, sizeof(before));
    }
    ++host_clear_sequences;
    host_clear_last_pending = true;
}

/* The first drained host retirement is instead cleared only through real
 * setup turns: each chunk is one composed step paying HOST_WORK, the 256
 * numeric step admission, the host's current phase fee and the 256 chunk.
 * One short of that at the first, middle and last chunk spends everything but
 * the chunk and leaves the receipt and index, and the drained state ends only
 * with the last chunk. */
static void
host_clear_real(setup_fixture_t *s)
{
    const size_t chunk = WL_COLUMNAR_RELATION_SCALAR_CLEAR_CHUNK;
    const size_t size = sizeof(wl_columnar_relation_scalar_retirement_t);
    const unsigned steps = (unsigned)((size + chunk - 1u) / chunk);
    unsigned char before[sizeof(wl_columnar_relation_scalar_retirement_t)];
    unsigned char after[sizeof(before)];
    bool drained = false, now = false;
    unsigned index = 0, at = 0;
    for (unsigned turns = 0;; ++turns) {
        CHECK(turns < 100000);
        CHECK(!wl_columnar_join_pipeline_test_retirement_view(&s->record,
            &drained, &at, before, sizeof(before)));
        if (!drained) break;
        CHECK(at == index);
        if (s->record.phase == WL_COLUMNAR_EVAL_PLAN_NUMERIC_COMPOSE_PENDING) {
            CHECK(!setup_turn_raw(s, 384));
            continue;
        }
        uint64_t work = 0;
        CHECK(!wl_columnar_join_pipeline_numeric_funding_work(&s->record,
            &work));
        /* Composed HOST_WORK, the 256 numeric step admission, the phase
         * fee and the 256 chunk. */
        const uint64_t exact = WL_COLUMNAR_EVAL_PLAN_NUMERIC_HOST_WORK
            + 256u + work + 256u;
        const size_t end = size - (size_t)index * chunk;
        const size_t begin = end > chunk ? end - chunk : 0;
        if (index == 0u || index == steps / 2u || index + 1u == steps) {
            CHECK(setup_turn_raw(s, exact - 1u)
                == WL_EVALUATION_CONTROL_WORK_LIMIT
                && s->consumed == exact - 256u);
            CHECK(!wl_columnar_join_pipeline_test_retirement_view(&s->record,
                &now, &at, after, sizeof(after)) && now && at == index
                && !memcmp(before, after, sizeof(before)));
            CHECK(s->record.phase
                == WL_COLUMNAR_EVAL_PLAN_NUMERIC_COMPOSE_PENDING
                && !setup_turn_raw(s, 384));
        }
        CHECK(!setup_turn_raw(s, exact) && s->consumed == exact);
        CHECK(!wl_columnar_join_pipeline_test_retirement_view(&s->record,
            &now, &at, after, sizeof(after)));
        if (index + 1u < steps) CHECK(now && at == index + 1u
                && !memcmp(before, after, begin));
        else CHECK(!now && !at);
        for (size_t i = begin; i != size; ++i) CHECK(!after[i]);
        ++index;
    }
    CHECK(index == steps);
    ++host_clear_real_sequences;
}

static int
setup_turn(setup_fixture_t *s, uint64_t limit)
{
    bool drained = false;
    unsigned index = 0;
    unsigned char receipt[sizeof(wl_columnar_relation_scalar_retirement_t)];
    if (!host_clear_real_sequences && !host_clear_last_pending
        && s->record.join_host
        && !wl_columnar_join_pipeline_test_retirement_view(&s->record,
        &drained, &index, receipt, sizeof(receipt)) && drained && !index)
        host_clear_real(s);
    host_clear_until_last(s);
    return setup_turn_raw(s, limit);
}

static int
setup_turn_raw(setup_fixture_t *s, uint64_t limit)
{
    setup_grant_begin(s, limit);
    bool pending = s->record.phase ==
        WL_COLUMNAR_EVAL_PLAN_NUMERIC_COMPOSE_PENDING;
    int rc = pending
        ? wl_columnar_eval_plan_numeric_composed_consume_result(&s->record,
            s->protocol, s->grant, s->grant_id)
        : wl_columnar_eval_plan_numeric_composed_attempt_step(&s->record,
            s->grant, s->grant_id);
    if (!pending) s->protocol = rc;
    setup_grant_end(s);
    return rc;
}

static void
setup_consume(setup_fixture_t *s)
{
    CHECK(s->record.phase == WL_COLUMNAR_EVAL_PLAN_NUMERIC_COMPOSE_PENDING);
    CHECK(!setup_turn(s, 384) && s->consumed == 384);
    CHECK(s->record.phase == WL_COLUMNAR_EVAL_PLAN_NUMERIC_COMPOSE_JOIN_BATCH);
}

static uint64_t
setup_original_work(setup_fixture_t *s)
{
    uint64_t work;
    CHECK(!wl_evaluation_control_test_active_consumed(s->fixture.control,
        s->original, &work));
    return work;
}

static void
setup_begin_limit(setup_fixture_t *s, uint64_t limit)
{
    memset(s, 0, sizeof(*s));
    init(&s->fixture, 0, true, 2);
    CHECK(!wl_evaluation_control_configure(s->fixture.control, limit));
    CHECK(!wl_evaluation_control_begin(s->fixture.control,
        s->fixture.session->operation_admission));
    s->original = wl_evaluation_control_active_attempt_id(s->fixture.control);
    wl_col_session_t *session = (wl_col_session_t *)s->fixture.session;
    CHECK(!wl_columnar_eval_stack_cleanup_begin_attempt_controlled(session,
        &s->frame, s->fixture.control, s->original));
    wl_columnar_eval_plan_numeric_attempt_init(&s->record);
    CHECK(!wl_evaluation_control_create(0, &s->grant));
    CHECK(!wl_evaluation_control_attach(s->grant, &s->grant_owner));
    setup_grant_begin(s, 0);
    CHECK(!wl_columnar_eval_plan_numeric_composed_attempt_begin_batch_fallback(
            &s->record, &s->fixture.plan->strata[0].relations[0], 0, 5,
            s->frame, session, 0, s->fixture.control, s->original,
            s->grant, s->grant_id));
    setup_grant_end(s);
    for (unsigned turns = 0; s->record.phase !=
        WL_COLUMNAR_EVAL_PLAN_NUMERIC_COMPOSE_JOIN_BATCH; ++turns) {
        CHECK(turns < 1000 && !setup_turn(s, 0));
    }
    CHECK(!s->record.join_host && !s->record.private_bindings
        && s->record.controlled_materialized_batch_fallback);
}

static void
setup_begin(setup_fixture_t *s)
{
    setup_begin_limit(s, 0);
}

static void
setup_close_result(setup_fixture_t *s, int result)
{
    for (unsigned turns = 0; s->record.phase !=
        WL_COLUMNAR_EVAL_PLAN_NUMERIC_COMPOSE_DONE; ++turns) {
        CHECK(turns < 100000 && !setup_turn(s, 0));
    }
    CHECK(s->record.semantic_result == result && !s->record.join_host
        && !s->record.join_host_governor && !s->record.join_host_admitted);
    eval_stack_t *stack = wl_columnar_eval_stack_cleanup_stack(s->frame);
    CHECK(stack);
    if (!result) {
        CHECK(stack->top == 1 && stack->items[0].owned);
        col_rel_t *out = stack->items[0].rel;
        CHECK(out && out->nrows == 28 && out->ncols == 4);
        for (unsigned r = 0; r < out->nrows; ++r) {
            int64_t row[4];
            for (unsigned c = 0; c < 4; ++c) row[c] = out->columns[c][r];
            capture("output", row, 4, 1, &s->fixture);
        }
        CHECK(s->fixture.events == 28);
    }
    setup_grant_begin(s, 384);
    CHECK(!wl_columnar_eval_plan_numeric_composed_attempt_ack(&s->record,
        s->grant, s->grant_id));
    setup_grant_end(s);
    CHECK(!wl_columnar_eval_stack_cleanup_finish(&s->frame));
    int finish_result = wl_evaluation_control_active_attempt_id(
        s->fixture.control) == s->original ? result : 0;
    CHECK(wl_evaluation_control_finish(s->fixture.control,
        s->fixture.session->operation_admission, finish_result, 0)
        == finish_result);
    CHECK(!wl_evaluation_control_detach(s->grant, &s->grant_owner));
    wl_evaluation_control_release(s->grant);
    destroy(&s->fixture);
}

static void
funding_setup(void)
{
    static const uint64_t limits[] = {383, 575, 703, 959, 1087, 1279, 1280};
    static const uint64_t paid[] = {0, 384, 576, 704, 960, 1088, 1280};
    for (unsigned i = 0; i < sizeof(limits) / sizeof(limits[0]); ++i) {
        setup_fixture_t s; setup_begin(&s);
        wl_columnar_memory_governor_t *gov =
            wl_columnar_memory_governor_ref_get(s.fixture.governor);
        uint64_t reserved = wl_columnar_memory_reserved(gov);
        uint64_t original = setup_original_work(&s);
        int rc = setup_turn(&s, limits[i]);
        CHECK(rc == (i == 6 ? 0 : WL_EVALUATION_CONTROL_WORK_LIMIT)
            && s.consumed == paid[i] && !s.record.semantic_result);
        CHECK((s.record.join_host_governor != NULL) == (i >= 3)
            && s.record.join_host_admitted == (i >= 4)
            && (s.record.join_host != NULL) == (i >= 5)
            && s.record.join_host_committed == (i == 6));
        size_t bytes = wl_columnar_join_pipeline_numeric_host_size();
        CHECK(wl_columnar_memory_reserved(gov) == reserved
            + (i >= 4 ? bytes : 0));
        if (i < 2) CHECK(setup_original_work(&s) == original);
        void *allocated = s.record.join_host;
        if (s.record.phase == WL_COLUMNAR_EVAL_PLAN_NUMERIC_COMPOSE_PENDING)
            setup_consume(&s);
        if (i != 6) {
            CHECK(!setup_turn(&s, WL_COLUMNAR_JOIN_PIPELINE_SETUP_MAX_WORK));
            setup_consume(&s);
        }
        CHECK(s.record.join_host && s.record.join_host_committed
            && !s.record.join_host_initialized_bytes);
        if (allocated) CHECK(s.record.join_host == allocated);
        CHECK(wl_columnar_memory_reserved(gov) == reserved + bytes);
        unsigned phases = 0, classified = 0, headers = 0;
        while (s.record.join_host_initialized_bytes <= bytes) {
            CHECK(++phases < 100);
            uint64_t before = s.record.join_host_initialized_bytes;
            bool zero = before < bytes;
            original = setup_original_work(&s);
            CHECK(setup_turn(&s, zero ? 511 : 575)
                == WL_EVALUATION_CONTROL_WORK_LIMIT);
            CHECK(s.consumed == 384 || (!zero && s.consumed == 512));
            CHECK(s.record.join_host_initialized_bytes == before
                && setup_original_work(&s) == original
                && !s.record.semantic_result);
            setup_consume(&s);
            CHECK(!setup_turn(&s, zero ? 512 : 576)
                && s.consumed == (zero ? 512 : 576));
            uint64_t delta = setup_original_work(&s) - original;
            if (zero) {
                uint64_t slice = bytes - before;
                if (slice > 256) slice = 256;
                CHECK(delta == slice
                    && s.record.join_host_initialized_bytes == before + slice);
            } else {
                CHECK(delta == 16 || delta <= 1);
                if (delta == 16) ++headers;
                if (delta == 1) ++classified;
            }
            setup_consume(&s);
        }
        CHECK(headers == 1 && classified >= 3 &&
            s.record.join_host_initialized_bytes
            == bytes + 1u);
        setup_close_result(&s, 0);
    }
}

static setup_fixture_t *setup_turnover_fixture;
static unsigned setup_turnover_phase, setup_turnover_hits;
static bool setup_turnover_funding;
static uint64_t setup_turnover_successor, setup_turnover_paid;

static void
setup_governor_checkpoint(wl_evaluation_control_t *control,
    wl_columnar_memory_reservation_t *token, unsigned phase)
{
    setup_fixture_t *s = setup_turnover_fixture;
    if (!s || token != &s->record.join_host_credit
        || phase != setup_turnover_phase || setup_turnover_hits) return;
    CHECK(control == s->fixture.control && s->record.join_host_busy);
    ++setup_turnover_hits;
    /* Both checked module entries reject reentry before partial-host access. */
    CHECK(wl_columnar_join_pipeline_numeric_setup_step(&s->record,
        s->grant, s->grant_id) == EBUSY);
    CHECK(wl_columnar_join_pipeline_numeric_step(&s->record,
        s->grant, s->grant_id) == EBUSY);
    CHECK(wl_columnar_join_pipeline_numeric_step_funded(&s->record,
        s->grant, s->grant_id) == EBUSY);
    wl_evaluation_control_t *changed = setup_turnover_funding
        ? s->grant : control;
    const void *owner = setup_turnover_funding ? (const void *)&s->grant_owner
        : s->fixture.session->operation_admission;
    CHECK(!wl_evaluation_control_finish(changed, owner, 0, 0));
    wl_evaluation_control_report_t report;
    CHECK(!wl_evaluation_control_report(changed, &report));
    setup_turnover_paid = report.consumed;
    CHECK(!wl_evaluation_control_reset(changed)
        && !wl_evaluation_control_begin(changed, owner));
    setup_turnover_successor = wl_evaluation_control_active_attempt_id(changed);
}

static void
funding_setup_turnover(void)
{
    static const unsigned seams[] = {WL_COLUMNAR_MEMORY_GOVERNOR_ADMITTED,
                                     WL_COLUMNAR_MEMORY_GOVERNOR_COMMITTING,
                                     WL_COLUMNAR_MEMORY_GOVERNOR_COMMIT_CUTOFF};
    for (unsigned funding = 0; funding < 2; ++funding)
        for (unsigned seam = 0; seam < sizeof(seams) / sizeof(seams[0]);
            ++seam) {
            setup_fixture_t s; setup_begin(&s);
            setup_turnover_fixture = &s;
            setup_turnover_phase = seams[seam];
            setup_turnover_hits = 0; setup_turnover_funding = funding != 0;
            wl_columnar_memory_governor_test_checkpoint =
                setup_governor_checkpoint;
            int rc = setup_turn(&s, WL_COLUMNAR_JOIN_PIPELINE_SETUP_MAX_WORK);
            wl_columnar_memory_governor_test_checkpoint = NULL;
            setup_turnover_fixture = NULL;
            CHECK(setup_turnover_hits == 1 && !s.record.join_host_busy);
            /* setup_turn finished the replacement funding grant itself. */
            if (funding) {
                wl_evaluation_control_report_t successor;
                CHECK(!wl_evaluation_control_report(s.grant, &successor)
                    && successor.attempt_id == setup_turnover_successor
                    && !successor.consumed && !successor.result);
                CHECK(rc == EINVAL && !s.record.join_host_terminal
                    && !s.record.semantic_result
                    && s.record.join_host_admitted
                    && s.record.join_host_committed == (seam != 0)
                    && setup_turnover_paid == (seam ? 1280 : 960));
                setup_consume(&s);
                setup_close_result(&s, 0);
            } else {
                uint64_t successor_work;
                CHECK(!wl_evaluation_control_test_active_consumed(
                        s.fixture.control, setup_turnover_successor,
                        &successor_work));
                CHECK(!rc && !successor_work && s.record.join_host_terminal
                    && s.record.child_status.semantic_result == EINVAL
                    && !s.record.join_host_committed);
                setup_consume(&s);
                setup_close_result(&s, EINVAL);
            }
        }
}

static void
metadata_ready(setup_fixture_t *s)
{
    size_t bytes = wl_columnar_join_pipeline_numeric_host_size();
    for (unsigned turns = 0; !s->record.join_host
        || s->record.join_host_initialized_bytes <= bytes; ++turns) {
        CHECK(turns < 1000 && !setup_turn(s, 0));
    }
    setup_consume(s);
}

static void
metadata_refusal(setup_fixture_t *s, uint64_t limit, uint64_t paid,
    int expected)
{
    wl_columnar_eval_plan_numeric_attempt_t record = s->record;
    eval_stack_t *stack = wl_columnar_eval_stack_cleanup_stack(s->frame);
    eval_stack_t before = {0};
    if (stack) before = *stack;
    size_t bytes = wl_columnar_join_pipeline_numeric_host_size();
    unsigned char *host = malloc(bytes);
    CHECK(host);
    /* Byte snapshots are only compared, never operated as ownership tokens. */
    memcpy(host, s->record.join_host, bytes);
    uint64_t original = setup_original_work(s);
    CHECK(setup_turn(s, limit) == expected
        && s->consumed == paid
        && !memcmp(&record, &s->record, sizeof(record))
        && wl_columnar_eval_stack_cleanup_stack(s->frame) == stack
        && (!stack || !memcmp(&before, stack, sizeof(before)))
        && !memcmp(host, s->record.join_host, bytes)
        && setup_original_work(s) == original);
    free(host);
}

static setup_fixture_t *metadata_fixture;
static unsigned metadata_starts, metadata_steps, metadata_acks;
static bool metadata_cancel;

static void
metadata_checkpoint(wl_evaluation_control_t *control, unsigned event,
    uint64_t generation, uint32_t extent, uint64_t producer_work)
{
    (void)generation; (void)extent; (void)producer_work;
    setup_fixture_t *s = metadata_fixture;
    CHECK(s && control == s->fixture.control);
    if (event != WL_COLUMNAR_JOIN_PIPELINE_TEST_CONSUMER) return;
    wl_columnar_filter_context_t *context = NULL;
    CHECK(!wl_columnar_eval_stack_filter_context_owned(s->frame, &context,
        &s->record));
    if (context->stage == WL_COLUMNAR_FILTER_STAGE_INERT) ++metadata_starts;
    else if (context->stage == WL_COLUMNAR_FILTER_STAGE_DONE) ++metadata_acks;
    else ++metadata_steps;
    uint64_t original = setup_original_work(s);
    int owner;
    wl_evaluation_control_t *grant = NULL;
    CHECK(!wl_evaluation_control_create(256, &grant)
        && !wl_evaluation_control_attach(grant, &owner)
        && !wl_evaluation_control_begin(grant, &owner));
    uint64_t id = wl_evaluation_control_active_attempt_id(grant);
    wl_col_session_t *session = (wl_col_session_t *)s->fixture.session;
    wl_columnar_eval_stack_cleanup_frame_t *nested = NULL;
    wl_columnar_eval_cleanup_receipt_key_t key, sentinel;
    memset(&key, 0xa5, sizeof(key));
    sentinel = key;
    uint64_t next_id = session->cleanup_receipt_next_id;
    uint64_t next_epoch = session->cleanup_receipt_next_plan_epoch;
    uint64_t generation_before = session->cleanup_receipt_session_generation;
    uint64_t reserved = session->cleanup_reserved_bytes;
    uint32_t active_count = session->cleanup_active_count;
    wl_columnar_eval_cleanup_receipt_t receipts[
        sizeof(session->cleanup_receipts) /
        sizeof(session->cleanup_receipts[0])];
    memcpy(receipts, session->cleanup_receipts, sizeof(receipts));
    CHECK(wl_columnar_eval_stack_cleanup_begin(session, &nested) == EBUSY);
    CHECK(wl_columnar_eval_stack_cleanup_begin_attempt_controlled(session,
        &nested, grant, id) == EBUSY);
    CHECK(wl_columnar_eval_stack_cleanup_begin_attempt_controlled(session,
        &nested, NULL, 0) == EBUSY);
    CHECK(wl_columnar_eval_stack_cleanup_begin_receipted_attempt_controlled(
            session, &nested, grant, id, 1, &key) == EBUSY);
    CHECK(!nested && !memcmp(&key, &sentinel, sizeof(key))
        && session->cleanup_active == s->frame
        && session->cleanup_active_count == active_count
        && session->cleanup_reserved_bytes == reserved
        && session->cleanup_receipt_next_id == next_id
        && session->cleanup_receipt_next_plan_epoch == next_epoch
        && session->cleanup_receipt_session_generation == generation_before
        && !memcmp(receipts, session->cleanup_receipts, sizeof(receipts)));
    uint64_t grant_work;
    CHECK(!wl_evaluation_control_test_active_consumed(grant, id, &grant_work)
        && !grant_work);
    CHECK(wl_columnar_eval_stack_cleanup_begin(NULL, &nested) == EINVAL);
    CHECK(wl_columnar_eval_stack_cleanup_begin_receipted_attempt_controlled(
            session, &nested, grant, id, 0, &key) == EINVAL);
    CHECK(!memcmp(&key, &sentinel, sizeof(key)));
    wl_columnar_eval_stack_cleanup_frame_t *existing = s->frame;
    CHECK(wl_columnar_eval_stack_cleanup_begin(session, NULL) == EINVAL);
    CHECK(wl_columnar_eval_stack_cleanup_begin(session, &existing) == EINVAL);
    CHECK(wl_columnar_eval_stack_cleanup_begin_attempt_controlled(session,
        NULL, grant, id) == EINVAL);
    CHECK(wl_columnar_eval_stack_cleanup_begin_attempt_controlled(session,
        &existing, grant, id) == EINVAL);
    CHECK(wl_columnar_eval_stack_cleanup_begin_receipted_attempt_controlled(
            session, &existing, grant, id, 1, &key) == EINVAL);
    CHECK(wl_columnar_eval_stack_cleanup_begin_receipted_attempt_controlled(
            session, &nested, grant, id, 1, NULL) == EINVAL);
    CHECK(existing == s->frame && !nested
        && !memcmp(&key, &sentinel, sizeof(key)));
    CHECK(wl_columnar_eval_plan_numeric_composed_attempt_step(&s->record,
        grant, id) == EBUSY);
    CHECK(wl_columnar_join_pipeline_numeric_step(&s->record, grant, id)
        == EBUSY);
    /* The new checked entry accepts JOIN_BATCH, never its pending receipt. */
    CHECK(wl_columnar_join_pipeline_numeric_step_funded(&s->record, grant, id)
        == EINVAL && setup_original_work(s) == original);
    CHECK(!wl_evaluation_control_finish(grant, &owner, 0, 0));
    wl_evaluation_control_report_t report;
    CHECK(!wl_evaluation_control_report(grant, &report)
        && report.consumed == 256);
    CHECK(!wl_evaluation_control_detach(grant, &owner));
    wl_evaluation_control_release(grant);
    if (metadata_cancel) wl_evaluation_control_request_cancel(control);
}

static void
metadata_nested_retry(setup_fixture_t *s)
{
    /* A parked stream permits nesting between consumer dispatches. */
    wl_columnar_eval_stack_cleanup_frame_t *nested = NULL;
    CHECK(!wl_columnar_eval_stack_cleanup_begin(
            (wl_col_session_t *)s->fixture.session, &nested));
    CHECK(!wl_columnar_eval_stack_cleanup_finish(&nested));
    wl_columnar_eval_cleanup_receipt_key_t key;
    wl_col_session_t *session = (wl_col_session_t *)s->fixture.session;
    CHECK(!wl_columnar_eval_stack_cleanup_begin_receipted_attempt_controlled(
            session, &nested, s->fixture.control, s->original, 1, &key));
    CHECK(!wl_columnar_eval_stack_cleanup_receipt_prepare(nested, &key, 0,
        false));
    wl_columnar_eval_cleanup_outcome_t outcome;
    CHECK(!wl_columnar_eval_stack_cleanup_finish_receipted(&nested, &key,
        &outcome) && !nested
        && outcome == WL_COLUMNAR_EVAL_CLEANUP_OUTCOME_FREED);
    CHECK(!wl_columnar_eval_stack_cleanup_receipt_ack(session, &key));
}

static const wl_columnar_relation_scalar_source_t *ending_sink;
static bool sink_footer_stopped;

static void
stop_sink_footer(const wl_columnar_relation_scalar_source_t *source,
    wl_evaluation_control_t *funding, uint64_t id, unsigned event)
{
    if (source != ending_sink || event != 1 || source->end_cursor != 3)
        return;
    CHECK(!sink_footer_stopped &&
        id == wl_evaluation_control_active_attempt_id(funding));
    sink_footer_stopped = true;
    wl_evaluation_control_request_cancel(funding);
}

static wl_columnar_relation_mutation_single_t *refused_sink_writer;

static int
fail_sink_writer(wl_columnar_relation_mutation_single_t *writer, unsigned slot)
{
    CHECK(writer == refused_sink_writer && slot == 1);
    refused_sink_writer = NULL;
    return EIO;
}

static void
sink_release_failure(void)
{
    setup_fixture_t s;
    setup_begin(&s);
    for (unsigned turn = 0;; ++turn) {
        CHECK(turn < 100000);
        const wl_columnar_relation_scalar_source_t *source = NULL;
        const wl_columnar_relation_private_batch_drain_t *writer = NULL;
        if (s.record.phase == WL_COLUMNAR_EVAL_PLAN_NUMERIC_COMPOSE_JOIN_BATCH
            && s.record.join_host)
            wl_columnar_join_pipeline_test_end_view(&s.record, &source,
                &writer);
        if (writer &&
            writer->phase == WL_COLUMNAR_RELATION_PRIVATE_BATCH_OWNER) {
            refused_sink_writer = &writer->batch->raw.single;
            wl_columnar_relation_test_single_release = fail_sink_writer;
            CHECK(!setup_turn_raw(&s, 0));
            wl_columnar_relation_test_single_release = NULL;
            CHECK(!refused_sink_writer && writer->release_error == EIO &&
                writer->phase == WL_COLUMNAR_RELATION_PRIVATE_BATCH_OWNER &&
                writer->batch->raw.single.set.owners_acquired);
            break;
        }
        CHECK(!setup_turn_raw(&s, 0));
    }
    setup_close_result(&s, EIO);
}

static void
funding_sink_end(void)
{
    setup_fixture_t s;
    setup_begin(&s);
    bool writer_short = false;
    bool source_short = false;
    for (unsigned turn = 0; !sink_footer_stopped; ++turn) {
        CHECK(turn < 100000);
        const wl_columnar_relation_scalar_source_t *source = NULL;
        const wl_columnar_relation_private_batch_drain_t *writer = NULL;
        if (s.record.phase == WL_COLUMNAR_EVAL_PLAN_NUMERIC_COMPOSE_JOIN_BATCH
            && s.record.join_host)
            wl_columnar_join_pipeline_test_end_view(&s.record, &source,
                &writer);
        if (!writer_short && writer &&
            writer->phase == WL_COLUMNAR_RELATION_PRIVATE_BATCH_OWNER) {
            uint64_t fee;
            CHECK(!wl_columnar_join_pipeline_numeric_funding_work(&s.record,
                &fee));
            uint64_t before = WL_COLUMNAR_EVAL_PLAN_NUMERIC_HOST_WORK + 256u +
                fee;
            CHECK(setup_turn_raw(&s,
                before + 191) == WL_EVALUATION_CONTROL_WORK_LIMIT
                && s.consumed == before &&
                writer->phase == WL_COLUMNAR_RELATION_PRIVATE_BATCH_OWNER);
            setup_consume(&s);
            CHECK(!setup_turn_raw(&s,
                before + 192) && s.consumed == before + 192
                && writer->phase ==
                WL_COLUMNAR_RELATION_PRIVATE_BATCH_DESCRIPTOR);
            writer_short = true;
        } else if (source &&
            source->phase == WL_COLUMNAR_RELATION_SCALAR_SOURCE_ENDING
            && source->end_cursor == 2) {
            uint64_t fee;
            CHECK(!wl_columnar_join_pipeline_numeric_funding_work(&s.record,
                &fee));
            uint64_t before = WL_COLUMNAR_EVAL_PLAN_NUMERIC_HOST_WORK + 256u +
                fee;
            for (unsigned i = 0; i < 2; ++i) {
                CHECK(setup_turn_raw(&s,
                    before + 127) == WL_EVALUATION_CONTROL_WORK_LIMIT
                    && s.consumed == before && source->end_cursor == 2);
                setup_consume(&s);
            }
            source_short = true;
            ending_sink = source;
            wl_columnar_relation_test_scalar_end_checkpoint = stop_sink_footer;
            CHECK(setup_turn_raw(&s,
                before + 128) == WL_EVALUATION_CONTROL_CANCELLED
                && s.consumed == before + 128 && source->end_cursor == 3
                && !source->columns && !source->first_result);
            wl_columnar_relation_test_scalar_end_checkpoint = NULL;
            ending_sink = NULL;
            setup_consume(&s);
            CHECK(!setup_turn_raw(&s, before + 128) && source->end_cursor == 4);
        } else CHECK(!setup_turn_raw(&s, 0));
    }
    CHECK(writer_short && source_short);
    setup_close_result(&s, 0);
    sink_footer_stopped = false;
    sink_release_failure();
}

static unsigned dispatch_observations, dispatch_cancel_at;

static void
cancel_dispatch(wl_evaluation_control_t *grant, uint64_t id)
{
    CHECK(metadata_fixture && grant == metadata_fixture->grant
        && grant != metadata_fixture->fixture.control
        && id == metadata_fixture->grant_id
        && wl_evaluation_control_active_attempt_id(grant) == id);
    if (++dispatch_observations == dispatch_cancel_at)
        wl_evaluation_control_request_cancel(grant);
}

static void
funding_metadata(void)
{
    setup_fixture_t s; setup_begin(&s); metadata_ready(&s);
    metadata_fixture = &s;
    wl_columnar_join_pipeline_test_dispatch_observe = cancel_dispatch;
    for (dispatch_cancel_at = 1; dispatch_cancel_at <= 3;
        ++dispatch_cancel_at) {
        dispatch_observations = 0;
        metadata_refusal(&s, 0, 640, WL_EVALUATION_CONTROL_CANCELLED);
        CHECK(dispatch_observations == dispatch_cancel_at);
    }
    wl_columnar_join_pipeline_test_dispatch_observe = NULL;
    metadata_fixture = NULL;
    metadata_refusal(&s, 383, 0, WL_EVALUATION_CONTROL_WORK_LIMIT);
    metadata_refusal(&s, 639, 384, WL_EVALUATION_CONTROL_WORK_LIMIT);
    metadata_refusal(&s, 640, 640, WL_EVALUATION_CONTROL_WORK_LIMIT);
    uint64_t original = setup_original_work(&s);
    CHECK(!setup_turn(&s, 641) && s.consumed == 641
        && setup_original_work(&s) > original);
    setup_consume(&s);
    metadata_fixture = &s;
    metadata_starts = metadata_steps = metadata_acks = 0;
    wl_columnar_join_pipeline_test_numeric_checkpoint = metadata_checkpoint;
    unsigned consumers = 0;
    bool parked_nested = false;
    for (unsigned turns = 0; s.record.phase !=
        WL_COLUMNAR_EVAL_PLAN_NUMERIC_COMPOSE_DONE; ++turns) {
        CHECK(turns < 100000);
        uint64_t work = 0;
        bool consumer = s.record.phase ==
            WL_COLUMNAR_EVAL_PLAN_NUMERIC_COMPOSE_JOIN_BATCH
            && !wl_columnar_join_pipeline_numeric_funding_work(&s.record,
                &work) && work == 384;
        if (!consumer) {
            CHECK(!setup_turn(&s, 0)); continue;
        }
        const col_rel_t *input;
        uint64_t generation;
        bool schema;
        const wl_plan_op_t *op;
        if (!parked_nested && !wl_columnar_join_pipeline_test_stream_view(
                &s.record, &input, &generation, &schema, &op)) {
            metadata_nested_retry(&s);
            parked_nested = true;
        }
        metadata_refusal(&s, 383, 0, WL_EVALUATION_CONTROL_WORK_LIMIT);
        metadata_refusal(&s, 639, 384, WL_EVALUATION_CONTROL_WORK_LIMIT);
        /* Exactly640 paid metadata precedes the isolated383/384 child fee. */
        metadata_refusal(&s, 1023, 640, WL_EVALUATION_CONTROL_WORK_LIMIT);
        int rc = setup_turn(&s, 1024);
        CHECK(s.consumed == 1024);
        setup_consume(&s);
        if (rc) {
            CHECK(rc == WL_EVALUATION_CONTROL_WORK_LIMIT);
            CHECK(!setup_turn(&s, 1536) && s.consumed > 1024
                && s.consumed <= 1536);
            setup_consume(&s);
        }
        ++consumers;
    }
    wl_columnar_join_pipeline_test_numeric_checkpoint = NULL;
    metadata_fixture = NULL;
    CHECK(parked_nested && consumers > 64 && metadata_starts > 1 &&
        metadata_steps
        && metadata_acks == metadata_starts);
    setup_close_result(&s, 0);
}

static void
funding_metadata_cancel(void)
{
    setup_fixture_t s; setup_begin(&s); metadata_ready(&s);
    metadata_fixture = &s;
    metadata_starts = metadata_steps = metadata_acks = 0;
    metadata_cancel = true;
    wl_columnar_join_pipeline_test_numeric_checkpoint = metadata_checkpoint;
    setup_close_result(&s, WL_EVALUATION_CONTROL_CANCELLED);
    wl_columnar_join_pipeline_test_numeric_checkpoint = NULL;
    metadata_fixture = NULL;
    metadata_cancel = false;
    CHECK(metadata_starts == 1 && metadata_steps
        && metadata_acks == metadata_starts);
}

typedef struct {
    setup_fixture_t *fixture;
    unsigned op, mode, steps, acks;
    bool found, ended;
    uint64_t prefix, successor;
} start_boundary_case_t;

static start_boundary_case_t *start_boundary_case;

static void
start_boundary_checkpoint(wl_evaluation_control_t *control, unsigned event,
    uint64_t generation, uint32_t extent, uint64_t producer_work)
{
    (void)generation; (void)extent; (void)producer_work;
    start_boundary_case_t *test = start_boundary_case;
    CHECK(test && control == test->fixture->fixture.control);
    if (event != WL_COLUMNAR_JOIN_PIPELINE_TEST_CONSUMER || test->ended)
        return;
    setup_fixture_t *s = test->fixture;
    wl_columnar_filter_context_t *ctx = NULL;
    CHECK(!wl_columnar_eval_stack_filter_context_owned(s->frame, &ctx,
        &s->record));
    if (!test->found) {
        const col_rel_t *input;
        const wl_plan_op_t *op;
        uint64_t gen;
        bool schema;
        if (wl_columnar_join_pipeline_test_stream_view(&s->record, &input,
            &gen, &schema, &op) || op->op != test->op || schema
            || !input->nrows) return;
        CHECK(ctx->stage == WL_COLUMNAR_FILTER_STAGE_INERT);
        test->found = true;
        test->prefix = setup_original_work(s);
        if (test->mode == 2) wl_evaluation_control_request_cancel(control);
        if (test->mode == 3) {
            CHECK(!wl_evaluation_control_finish(control,
                s->fixture.session->operation_admission, 0, 0));
            CHECK(!wl_evaluation_control_reset(control));
            CHECK(!wl_evaluation_control_begin(control,
                s->fixture.session->operation_admission));
            test->successor = wl_evaluation_control_active_attempt_id(control);
            CHECK(test->successor != s->original);
        }
        return;
    }
    if (ctx->stage == WL_COLUMNAR_FILTER_STAGE_DONE) {
        ++test->acks;
        test->ended = true;
    } else ++test->steps;
    if (test->mode) {
        /* Only initialized ownership flags are read after first refusal. */
        CHECK(!ctx->program && !ctx->output && !ctx->private_output
            && !ctx->governor && !ctx->heap && !ctx->admitted
            && !ctx->ref_held && !ctx->unary_started
            && !ctx->source_initialized && !ctx->source_bare
            && !ctx->batch_initialized && !ctx->table.initialized);
        if (ctx->stage == WL_COLUMNAR_FILTER_STAGE_FINISH
            || ctx->stage == WL_COLUMNAR_FILTER_STAGE_RESET
            || ctx->stage == WL_COLUMNAR_FILTER_STAGE_DONE)
            CHECK(!ctx->control && !ctx->pin_owned);
        else CHECK(ctx->control == control && ctx->pin_owned);
    }
}

static uint64_t
start_boundary_run(unsigned op, unsigned mode, uint64_t limit,
    uint64_t prefix, uint64_t paid)
{
    setup_fixture_t s; setup_begin_limit(&s, limit); metadata_ready(&s);
    col_rel_t *inputs[2];
    col_relation_snapshot_t snapshots[2];
    for (unsigned i = 0; i < 2; ++i) {
        inputs[i] = session_find_rel((wl_col_session_t *)s.fixture.session,
                i ? "b" : "a");
        CHECK(inputs[i]);
        snapshots[i] = wl_columnar_relation_snapshot(inputs[i]);
    }
    start_boundary_case_t test = {.fixture = &s, .op = op, .mode = mode};
    start_boundary_case = &test;
    wl_columnar_join_pipeline_test_numeric_checkpoint =
        start_boundary_checkpoint;
    for (unsigned turns = 0; s.record.phase !=
        WL_COLUMNAR_EVAL_PLAN_NUMERIC_COMPOSE_DONE; ++turns)
        CHECK(turns < 100000 && !setup_turn(&s, 0));
    wl_columnar_join_pipeline_test_numeric_checkpoint = NULL;
    start_boundary_case = NULL;
    CHECK(test.found && test.ended && test.acks == 1);
    if (mode) {
        CHECK(test.prefix == prefix && test.steps == 10
            && !session_find_rel((wl_col_session_t *)s.fixture.session,
            "output"));
        if (mode == 3) {
            uint64_t work;
            CHECK(!wl_evaluation_control_test_active_consumed(s.fixture.control,
                test.successor, &work) && !work);
        } else CHECK(setup_original_work(&s) == prefix + paid);
    }
    for (unsigned i = 0; i < 2; ++i)
        CHECK(wl_columnar_relation_snapshot_equal(snapshots[i],
            wl_columnar_relation_snapshot(inputs[i])));
    int result = mode == 1 ? WL_EVALUATION_CONTROL_WORK_LIMIT
        : mode == 2 ? WL_EVALUATION_CONTROL_CANCELLED : mode == 3 ? EINVAL : 0;
    setup_close_result(&s, result);
    return test.prefix;
}

static void
funding_start_boundaries(void)
{
    const unsigned ops[] = {WL_PLAN_OP_FILTER, WL_PLAN_OP_MAP};
    for (unsigned i = 0; i < 2; ++i) {
        uint64_t prefix = start_boundary_run(ops[i], 0, 0, 0, 0);
        CHECK(prefix);
        start_boundary_run(ops[i], 1, prefix + 223, prefix, 0);
        for (unsigned k = 0; k <= 10; ++k)
            for (unsigned short_next = 0; short_next < 2; ++short_next) {
                uint64_t paid = 224 + 192 * k;
                start_boundary_run(ops[i], 1,
                    prefix + paid + (short_next ? 191 : 0), prefix, paid);
            }
        start_boundary_run(ops[i], 2, 0, prefix, 0);
        start_boundary_run(ops[i], 3, 0, prefix, 0);
    }
}

/* #2370: the consumer-stack proof inside a live streamed START dispatch.
 * Each probe runs at the host's CONSUMER checkpoint, after the dispatch has
 * begun and before the consumer's own START. The accepting call returns the
 * frame stack; a different op, owner or thread is refused. */
typedef struct {
    setup_fixture_t *fixture;
    unsigned op;
    bool checked;
    const wl_plan_op_t *start_op;
    int foreign;
} start_stack_case_t;

static start_stack_case_t *start_stack_case;

static void *
start_stack_foreign_thread(void *argument)
{
    start_stack_case_t *test = argument;
    setup_fixture_t *s = test->fixture;
    eval_stack_t *stack = NULL;
    test->foreign = wl_columnar_eval_stack_consumer_stack_owned(s->frame,
            (wl_col_session_t *)s->fixture.session, &stack, &s->record,
            test->start_op);
    return NULL;
}

static void
start_stack_checkpoint(wl_evaluation_control_t *control, unsigned event,
    uint64_t generation, uint32_t extent, uint64_t producer_work)
{
    (void)generation; (void)extent; (void)producer_work;
    start_stack_case_t *test = start_stack_case;
    CHECK(test && control == test->fixture->fixture.control);
    if (event != WL_COLUMNAR_JOIN_PIPELINE_TEST_CONSUMER || test->checked)
        return;
    setup_fixture_t *s = test->fixture;
    const col_rel_t *input;
    const wl_plan_op_t *op;
    uint64_t gen;
    bool schema;
    if (wl_columnar_join_pipeline_test_stream_view(&s->record, &input, &gen,
        &schema, &op) || op->op != test->op || schema || !input->nrows)
        return;
    wl_col_session_t *session = (wl_col_session_t *)s->fixture.session;
    eval_stack_t *stack = NULL;
    CHECK(!wl_columnar_eval_stack_consumer_stack_owned(s->frame, session,
        &stack, &s->record, op) && stack);
    const wl_plan_op_t *other = &s->record.plan->ops[s->record.cursor];
    CHECK(other != op);
    stack = NULL;
    CHECK(wl_columnar_eval_stack_consumer_stack_owned(s->frame, session,
        &stack, &s->record, other) == EBUSY && !stack);
    CHECK(wl_columnar_eval_stack_consumer_stack_owned(s->frame, session,
        &stack, NULL, op) == EBUSY && !stack);
    wl_columnar_eval_plan_numeric_attempt_t copy = s->record;
    CHECK(wl_columnar_eval_stack_consumer_stack_owned(s->frame, session,
        &stack, &copy, op) == EBUSY && !stack);
    test->start_op = op;
    test->foreign = -1;
    wl_thread_t thread;
    CHECK(!wl_thread_create(&thread, start_stack_foreign_thread, test)
        && !wl_thread_join(&thread));
    CHECK(test->foreign == EINVAL);
    test->checked = true;
}

static void
funding_start_stack_proof(void)
{
    const unsigned ops[] = {WL_PLAN_OP_FILTER, WL_PLAN_OP_MAP};
    for (unsigned i = 0; i < 2; ++i) {
        setup_fixture_t s; setup_begin(&s); metadata_ready(&s);
        start_stack_case_t test = {.fixture = &s, .op = ops[i]};
        start_stack_case = &test;
        wl_columnar_join_pipeline_test_numeric_checkpoint =
            start_stack_checkpoint;
        for (unsigned turns = 0; s.record.phase !=
            WL_COLUMNAR_EVAL_PLAN_NUMERIC_COMPOSE_DONE; ++turns)
            CHECK(turns < 100000 && !setup_turn(&s, 0));
        wl_columnar_join_pipeline_test_numeric_checkpoint = NULL;
        start_stack_case = NULL;
        CHECK(test.checked);
        setup_close_result(&s, 0);
    }
}

static void *
metadata_foreign_thread(void *argument)
{
    setup_fixture_t *s = argument;
    int owner;
    wl_evaluation_control_t *grant = NULL;
    CHECK(!wl_evaluation_control_create(0, &grant)
        && !wl_evaluation_control_attach(grant, &owner)
        && !wl_evaluation_control_begin(grant, &owner));
    CHECK(wl_columnar_eval_plan_numeric_composed_attempt_step(&s->record,
        grant, wl_evaluation_control_active_attempt_id(grant)) == EINVAL);
    CHECK(!wl_evaluation_control_finish(grant, &owner, 0, 0));
    wl_evaluation_control_report_t report;
    CHECK(!wl_evaluation_control_report(grant, &report) && !report.consumed);
    CHECK(!wl_evaluation_control_detach(grant, &owner));
    wl_evaluation_control_release(grant);
    return NULL;
}

static void
funding_metadata_authority(void)
{
    setup_fixture_t s; setup_begin(&s); metadata_ready(&s);
    uint64_t original = setup_original_work(&s);
    wl_columnar_eval_plan_numeric_attempt_t record = s.record, copy = s.record;
    setup_grant_begin(&s, 0);
    CHECK(wl_columnar_join_pipeline_numeric_step_funded(&copy, s.grant,
        s.grant_id) == EINVAL);
    CHECK(wl_columnar_join_pipeline_numeric_step_funded(&s.record,
        s.fixture.control, s.original) == EINVAL);
    CHECK(wl_columnar_eval_plan_numeric_composed_attempt_step(&s.record,
        s.fixture.control, s.original) == EINVAL);
    CHECK(wl_columnar_eval_plan_numeric_composed_attempt_step(&s.record,
        s.grant, s.grant_id + 1u) == EINVAL);
    setup_grant_end(&s); CHECK(!s.consumed);
    setup_grant_begin(&s, 0);
    uint64_t stale = s.grant_id;
    CHECK(!wl_evaluation_control_finish(s.grant, &s.grant_owner, 0, 0)
        && !wl_evaluation_control_reset(s.grant)
        && !wl_evaluation_control_begin(s.grant, &s.grant_owner));
    CHECK(wl_columnar_join_pipeline_numeric_step_funded(&s.record, s.grant,
        stale) == EINVAL);
    CHECK(wl_columnar_eval_plan_numeric_composed_attempt_step(&s.record,
        s.grant, stale) == EINVAL);
    setup_grant_end(&s); CHECK(!s.consumed);
    wl_columnar_eval_stack_cleanup_frame_t *nested = NULL;
    CHECK(!wl_columnar_eval_stack_cleanup_begin(
            (wl_col_session_t *)s.fixture.session, &nested));
    CHECK(setup_turn(&s, 0) == EBUSY && !s.consumed);
    CHECK(!wl_columnar_eval_stack_cleanup_finish(&nested));
    wl_thread_t thread;
    CHECK(!wl_thread_create(&thread, metadata_foreign_thread, &s)
        && !wl_thread_join(&thread));
    CHECK(!memcmp(&record, &s.record, sizeof(record))
        && setup_original_work(&s) == original);
    setup_close_result(&s, 0);
    for (unsigned stop = 0; stop < 3; ++stop) {
        setup_begin_limit(&s, UINT64_C(1000000000)); metadata_ready(&s);
        int result = stop == 0 ? WL_EVALUATION_CONTROL_CANCELLED
            : stop == 1 ? WL_EVALUATION_CONTROL_WORK_LIMIT : EINVAL;
        uint64_t successor = 0;
        if (stop == 0) wl_evaluation_control_request_cancel(s.fixture.control);
        else if (stop == 1) CHECK(wl_evaluation_control_charge(
                    s.fixture.control, UINT64_MAX) == result);
        else {
            const void *owner = s.fixture.session->operation_admission;
            CHECK(!wl_evaluation_control_finish(s.fixture.control, owner, 0, 0)
                && !wl_evaluation_control_reset(s.fixture.control)
                && !wl_evaluation_control_begin(s.fixture.control, owner));
            successor =
                wl_evaluation_control_active_attempt_id(s.fixture.control);
        }
        CHECK(!setup_turn(&s, 641) && s.consumed == 641);
        if (successor) {
            uint64_t work;
            CHECK(!wl_evaluation_control_test_active_consumed(s.fixture.control,
                successor, &work) && !work);
        }
        setup_close_result(&s, result);
    }
}

static uint64_t selected_limit;
static uint64_t selected_original, selected_original_work;
static unsigned selected_hits, public_refusals, public_paid;
static unsigned public_source_short, public_source_paid;
static unsigned public_batch_short, public_batch_paid;
static bool short_public;
static uint64_t source_retry_limit, selected_capacity;

static uint64_t
public_grant_limit(const wl_col_session_t *session,
    wl_columnar_eval_serial_framed_host_action_t action, uint64_t proposed)
{
    selected_limit = 0;
    public_retirement_work = 0;
    public_finishing = false;
    selected_capacity = proposed;
    CHECK(active && session == (wl_col_session_t *)active->session);
    if (stopped || action != WL_COLUMNAR_EVAL_SERIAL_FRAMED_ADVANCE
        || !session->cleanup_active) return proposed;
    if (test_batch_maintenance(session)) return proposed;
    wl_columnar_eval_serial_framed_attempt_t *ctx = NULL;
    CHECK(!wl_columnar_eval_stack_framed_context(session->cleanup_active,
        (wl_col_session_t *)session, &ctx));
    if (ctx->phase != WL_COLUMNAR_EVAL_SERIAL_FRAMED_CHILD
        || ctx->child.phase != WL_COLUMNAR_EVAL_PLAN_NUMERIC_COMPOSE_JOIN_BATCH)
        return proposed; /* Includes every real pending receipt consume. */
    uint64_t work = 0;
    CHECK(!wl_columnar_join_pipeline_numeric_funding_work(&ctx->child, &work));
    if (work != 384) return proposed;
    CHECK(wl_columnar_session_controlled_batch_authorized(session,
        active->control, ctx->attempt_id, ctx->operation_identity,
        ctx->plan, ctx->private_bindings));
    selected_original = ctx->attempt_id;
    CHECK(!wl_evaluation_control_test_active_consumed(active->control,
        selected_original, &selected_original_work));
    selected_hits = hits[WL_COLUMNAR_JOIN_PIPELINE_TEST_CONSUMER];
    selected_limit = source_retry_limit ? source_retry_limit
        : short_public ? 1791 : 1792;
    return selected_limit;
}

static void
public_grant_finished(const wl_col_session_t *session,
    wl_columnar_eval_serial_framed_host_action_t action,
    wl_evaluation_control_t *grant, int protocol)
{
    if (!selected_limit) return;
    CHECK(active && session == (wl_col_session_t *)active->session
        && action == WL_COLUMNAR_EVAL_SERIAL_FRAMED_ADVANCE);
    wl_evaluation_control_report_t report;
    CHECK(!wl_evaluation_control_active_attempt_id(grant)
        && !wl_evaluation_control_report(grant, &report)
        && report.limit == selected_limit && !report.execution_status);
    CHECK(wl_evaluation_control_active_attempt_id(active->control) ==
        selected_original);
    if (selected_limit == 1791) {
        CHECK(protocol == WL_EVALUATION_CONTROL_WORK_LIMIT
            && report.result == protocol && report.consumed == 1408
            && hits[WL_COLUMNAR_JOIN_PIPELINE_TEST_CONSUMER] == selected_hits);
        uint64_t original_work;
        CHECK(!wl_evaluation_control_test_active_consumed(active->control,
            selected_original, &original_work)
            && original_work == selected_original_work);
        ++public_refusals;
    } else if (protocol == WL_EVALUATION_CONTROL_WORK_LIMIT) {
        CHECK(report.result == protocol && report.consumed == 1792
            && hits[WL_COLUMNAR_JOIN_PIPELINE_TEST_CONSUMER] ==
            selected_hits + 1);
        uint64_t original_work;
        CHECK(!wl_evaluation_control_test_active_consumed(active->control,
            selected_original, &original_work)
            && original_work == selected_original_work);
        if (public_finishing) {
            CHECK(selected_limit == 1792 && selected_capacity > 1792);
            source_retry_limit = selected_capacity;
            return;
        }
        CHECK(public_retirement_work == 128 || public_retirement_work == 192);
        uint64_t exact = 1792 + public_retirement_work;
        CHECK(selected_limit == 1792 || selected_limit == exact - 1);
        if (selected_limit == exact - 1) {
            if (public_retirement_work == 128) ++public_source_short;
            else ++public_batch_short;
        }
        source_retry_limit = selected_limit == 1792 ? exact - 1 : exact;
        return;
    } else {
        CHECK(!protocol && !report.result
            && (public_finishing ? report.consumed >= 1792
            && report.consumed <= selected_limit
            : report.consumed == selected_limit)
            && hits[WL_COLUMNAR_JOIN_PIPELINE_TEST_CONSUMER] ==
            selected_hits + 1);
        if (selected_limit == 1920) ++public_source_paid;
        if (selected_limit == 1984) ++public_batch_paid;
        source_retry_limit = 0;
        ++public_paid;
    }
    short_public = !short_public;
}

/* Real classifier, facade/root dispatch, and exact previous receipt delivery.
 * Finished reports prove full facade1792, including640 of checked metadata
 * before the isolated child383/384 refusal/success;
 * no active consumed sample or standalone root capability is fabricated. */
static void
funding_public(void)
{
    uint64_t measured = 0;
    for (unsigned mode = 0; mode < 3; ++mode) {
        fixture_t f; init(&f, 0, true, 2); observe(&f);
        target = mode == 2 ? WL_COLUMNAR_JOIN_PIPELINE_TEST_CONSUMER : 0;
        stopped = false; work_stop = false;
        public_refusals = public_paid = 0; short_public = true;
        source_retry_limit = 0;
        public_source_short = public_source_paid = 0;
        public_batch_short = public_batch_paid = 0;
        if (mode) {
            wl_columnar_session_test_framed_grant_limit = public_grant_limit;
            wl_columnar_session_test_framed_grant_finished =
                public_grant_finished;
        }
        int rc = finish(f.session);
        wl_columnar_session_test_framed_grant_limit = NULL;
        wl_columnar_session_test_framed_grant_finished = NULL;
        wl_evaluation_control_report_t report;
        CHECK(!wl_evaluation_control_report(f.control, &report));
        if (mode == 2) {
            CHECK(stopped && rc == WL_EVALUATION_CONTROL_CANCELLED
                && public_refusals && public_paid);
            col_rel_t *head = session_find_rel((wl_col_session_t *)f.session,
                    "output");
            CHECK(!head || !head->nrows);
            target = 0;
            CHECK(!wl_evaluation_control_reset(f.control));
            CHECK(!wl_evaluation_control_configure(f.control, 0));
            observe(&f);
            CHECK(!finish(f.session));
        } else {
            CHECK(!rc && !report.result);
            if (!mode) measured = report.consumed;
            else CHECK(public_refusals == public_paid && public_paid > 64
                    && public_source_short
                    && public_source_short == public_source_paid
                    && public_batch_short
                    && public_batch_short == public_batch_paid
                    && report.consumed == measured);
        }
        verify(&f, f.session);
        destroy(&f);
    }
}

static void
stream_end_checkpoint(const wl_columnar_relation_scalar_source_t *source,
    wl_evaluation_control_t *grant, uint64_t id, unsigned stage)
{
    if (source != stream_end.source) return;
    CHECK(id == wl_evaluation_control_active_attempt_id(grant)
        && grant != active->control && source->first_result_saved
        && source->first_result == (stream_end.partial_hold
            ? WL_EVALUATION_CONTROL_CANCELLED : 0));
    if (!stage) ++stream_end.end_actions;
    if (stream_end.stopped) return;
    if (stream_end.partial_hold && !stage && !source->end_cursor) {
        CHECK(source->descriptor_reader.owner && !source->owner_reader.owner
            && !source->nrows);
        stream_end.stopped = true;
        wl_evaluation_control_request_cancel(grant);
        return;
    }
    if ((!stream_end.cut && !stage)
        || ((stream_end.cut == 1 || stream_end.cut == 3) && stage
        && source->end_cursor == 1)
        || ((stream_end.cut == 4 || stream_end.cut == 6) && stage
        && source->end_cursor == 2)
        || (stream_end.cut == 2 && stage
        && source->phase == WL_COLUMNAR_RELATION_SCALAR_SOURCE_DRAINED)){
        if (stream_end.cut == 4 || stream_end.cut == 6)
            CHECK(!source->descriptor_reader.owner &&
                !source->owner_reader.owner
                && !hits[WL_COLUMNAR_JOIN_PIPELINE_TEST_AFTER_ACK]);
        stream_end.stopped = true;
        wl_evaluation_control_request_cancel(grant);
        if (stream_end.cut == 3)
            wl_evaluation_control_request_cancel(active->control);
    }
}

static void
stream_source_hold(wl_evaluation_control_t *control,
    wl_columnar_source_access_gate_t *gate, bool acquired)
{
    const wl_columnar_filter_context_t *consumer = stream_end.consumer;
    if (!consumer || !acquired || stream_end.source ||
        control != active->control
        || consumer->source.descriptor_reader.owner != gate)
        return;
    CHECK(!consumer->source.owner_reader.owner);
    stream_end.source = &consumer->source;
    stream_end.partial_hold = true;
    wl_evaluation_control_request_cancel(control);
}

static void
funding_stream_end(void)
{
    for (unsigned cut = 0; cut < 7; ++cut) {
        fixture_t f;
        init(&f, cut == 6 ? 5 : 0, true, 2);
        observe(&f);
        memset(&stream_end, 0, sizeof(stream_end));
        stream_end.enabled = true;
        stream_end.cut = cut;
        wl_columnar_relation_test_scalar_end_checkpoint = stream_end_checkpoint;
        if (cut == 5)
            wl_columnar_relation_test_after_reader_cas = stream_source_hold;
        int rc = finish(f.session);
        wl_columnar_relation_test_scalar_end_checkpoint = NULL;
        wl_columnar_relation_test_after_reader_cas = NULL;
        CHECK(stream_end.stopped && stream_end.resumed &&
            stream_end.end_actions);
        stream_end.enabled = false;
        if (cut == 3 || cut == 5) {
            CHECK(rc == WL_EVALUATION_CONTROL_CANCELLED && !f.events
                && !hits[WL_COLUMNAR_JOIN_PIPELINE_TEST_AFTER_ACK]);
            CHECK(!wl_evaluation_control_reset(f.control));
            observe(&f);
            rc = finish(f.session);
        }
        CHECK(!rc && hits[WL_COLUMNAR_JOIN_PIPELINE_TEST_AFTER_ACK] ==
            (cut == 6 ? 0u : 32u));
        verify(&f, f.session);
        destroy(&f);
    }
}

static struct {
    const wl_columnar_filter_context_t *ctx;
    wl_evaluation_control_t *grant;
    unsigned owners, descriptors;
    bool stop_grant, faulted;
} stream_batch_end;

static void
stream_batch_funding(const wl_columnar_filter_context_t *ctx,
    wl_evaluation_control_t *grant, uint64_t id)
{
    if (!stream_batch_end.ctx && ctx->stage == WL_COLUMNAR_FILTER_STAGE_BATCH
        && ctx->source.nrows && ctx->batch_initialized
        && ctx->batch_drain.phase == WL_COLUMNAR_RELATION_PRIVATE_BATCH_OWNER)
        stream_batch_end.ctx = ctx;
    if (stream_batch_end.ctx != ctx) return;
    CHECK(id == wl_evaluation_control_active_attempt_id(grant)
        && grant != active->control);
    stream_batch_end.grant = grant;
}

static int
stream_batch_release(wl_columnar_relation_mutation_single_t *single,
    unsigned slot)
{
    const wl_columnar_filter_context_t *ctx = stream_batch_end.ctx;
    if (!ctx || single != &ctx->batch.raw.single ||
        stream_batch_end.descriptors)
        return 0;
    CHECK(ctx->stage == WL_COLUMNAR_FILTER_STAGE_BATCH && ctx->source.nrows
        && ctx->source_initialized && ctx->batch_initialized);
    if (slot == 1) {
        CHECK(single->set.owners_acquired == 1
            && single->set.descriptors_acquired == 1
            && ctx->batch_drain.phase ==
            WL_COLUMNAR_RELATION_PRIVATE_BATCH_OWNER);
        ++stream_batch_end.owners;
        if (!stream_batch_end.faulted) {
            stream_batch_end.faulted = true;
            if (!stream_batch_end.stop_grant) return EBUSY;
            wl_evaluation_control_request_cancel(stream_batch_end.grant);
        }
    } else {
        CHECK(!slot && !single->set.owners_acquired
            && single->set.descriptors_acquired == 1
            && ctx->batch_drain.phase ==
            WL_COLUMNAR_RELATION_PRIVATE_BATCH_DESCRIPTOR);
        ++stream_batch_end.descriptors;
    }
    return 0;
}

static void
funding_stream_batch_end(void)
{
    for (unsigned mode = 0; mode < 2; ++mode) {
        fixture_t f;
        init(&f, 0, true, 2);
        observe(&f);
        memset(&stream_batch_end, 0, sizeof(stream_batch_end));
        stream_batch_end.stop_grant = mode != 0;
        wl_columnar_filter_test_batch_end_funding = stream_batch_funding;
        wl_columnar_relation_test_single_release = stream_batch_release;
        CHECK(!finish(f.session));
        wl_columnar_filter_test_batch_end_funding = NULL;
        wl_columnar_relation_test_single_release = NULL;
        CHECK(stream_batch_end.faulted && stream_batch_end.descriptors == 1
            && stream_batch_end.owners == (mode ? 1u : 2u)
            && hits[WL_COLUMNAR_JOIN_PIPELINE_TEST_AFTER_ACK] == 32);
        verify(&f, f.session);
        destroy(&f);
    }
}

extern void (*wl_columnar_eval_stack_test_unary_finish)(
    const wl_columnar_relation_scalar_retirement_t *,
    wl_evaluation_control_t *, bool);
static bool stream_finish_after, stream_finish_stopped;
static unsigned stream_finish_transfers, stream_finish_replayed;
static const wl_columnar_relation_scalar_retirement_t *stream_finish_selected;

static void
stream_finish_checkpoint(const wl_columnar_relation_scalar_retirement_t *r,
    wl_evaluation_control_t *grant, bool after)
{
    if (!r->ready || !r->storage.relation) return;
    if (!stream_finish_selected) stream_finish_selected = r;
    CHECK(stream_finish_selected == r && grant != active->control
        && wl_evaluation_control_active_attempt_id(grant));
    if (!after && stream_finish_stopped && r->committed)
        ++stream_finish_replayed;
    if (after && r->committed && r->phase == 4) ++stream_finish_transfers;
    if (!stream_finish_stopped && after == stream_finish_after
        && r->committed == after && (!after || r->phase == 4)) {
        stream_finish_stopped = true;
        wl_evaluation_control_request_cancel(grant);
    }
}

static void
funding_stream_finish(void)
{
    for (unsigned mode = 0; mode < 2; ++mode) {
        fixture_t f;
        init(&f, 7, true, 2);
        observe(&f);
        stream_finish_after = mode != 0;
        stream_finish_stopped = false;
        stream_finish_transfers = stream_finish_replayed = 0;
        stream_finish_selected = NULL;
        wl_columnar_eval_stack_test_unary_finish = stream_finish_checkpoint;
        CHECK(!finish(f.session));
        wl_columnar_eval_stack_test_unary_finish = NULL;
        CHECK(stream_finish_stopped && stream_finish_replayed
            && stream_finish_transfers
            && hits[WL_COLUMNAR_JOIN_PIPELINE_TEST_AFTER_ACK] == 32);
        verify(&f, f.session);
        destroy(&f);
    }
}

static bool consumer_row_cancelled, consumer_row_refused;
static unsigned consumer_row_cleanup;

static void
consumer_row_checkpoint(wl_columnar_relation_row_debt_t *d,
    wl_evaluation_control_t *grant, unsigned action)
{
    const wl_columnar_eval_plan_numeric_attempt_t *r = d->numeric_owner;
    if (!r || d->context->join_operation ||
        r->plan->ops[r->cursor].op != WL_PLAN_OP_JOIN) return;
    CHECK(d->target->ncols > 16 && d->original_control == active->control
        && d->context->source_initialized && d->context->batch_initialized);
    if (action == WL_COLUMNAR_FILTER_ROW_DEBT_TEST_RETIRE
        && d->row_published && !consumer_row_cancelled) {
        CHECK(grant == active->control && d->capture.allocated);
        consumer_row_cancelled = true;
        wl_evaluation_control_request_cancel(grant);
    }
    if (action == WL_COLUMNAR_FILTER_ROW_DEBT_TEST_CLEANUP) {
        CHECK(consumer_row_cancelled && grant != active->control);
        ++consumer_row_cleanup;
        if (!consumer_row_refused) {
            consumer_row_refused = true;
            wl_evaluation_control_request_cancel(grant);
        }
    }
}

static void
funding_stream_row(void)
{
    fixture_t f;
    init_with_filter(&f, 1, true, 2, 0, 17);
    observe(&f);
    consumer_row_cancelled = consumer_row_refused = false;
    consumer_row_cleanup = 0;
    wl_columnar_filter_row_debt_test_checkpoint = consumer_row_checkpoint;
    CHECK(finish(f.session) == WL_EVALUATION_CONTROL_CANCELLED);
    wl_columnar_filter_row_debt_test_checkpoint = NULL;
    CHECK(consumer_row_cancelled && consumer_row_refused
        && consumer_row_cleanup > 1 && !f.events);
    CHECK(!wl_evaluation_control_reset(f.control));
    observe(&f);
    CHECK(!finish(f.session));
    verify(&f, f.session);
    CHECK(hits[WL_COLUMNAR_JOIN_PIPELINE_TEST_AFTER_ACK] == 32);
    destroy(&f);
}

extern void (*wl_columnar_join_pipeline_test_sink_row)(
    const wl_columnar_relation_row_debt_t *, wl_evaluation_control_t *, bool);
static bool sink_row_cancelled, sink_row_refused;
static unsigned sink_row_retirement;

static void
sink_row_checkpoint(const wl_columnar_relation_row_debt_t *d,
    wl_evaluation_control_t *grant, bool retiring)
{
    CHECK(d->target && d->target->ncols > 16 && !d->growth_published
        && d->original_control == active->control);
    if (!retiring) {
        CHECK(grant == active->control && d->row_published
            && d->capture.allocated && d->capture.credit_held);
        CHECK(!sink_row_cancelled);
        sink_row_cancelled = true;
        wl_evaluation_control_request_cancel(grant);
    } else {
        CHECK(sink_row_cancelled && grant != active->control);
        ++sink_row_retirement;
        if (!sink_row_refused) {
            sink_row_refused = true;
            wl_evaluation_control_request_cancel(grant);
        }
    }
}

static void
funding_sink_row(void)
{
    fixture_t f;
    init_with_filter(&f, 1, true, 2, 0, 17);
    observe(&f);
    sink_row_cancelled = sink_row_refused = false;
    sink_row_retirement = 0;
    wl_columnar_join_pipeline_test_sink_row = sink_row_checkpoint;
    CHECK(finish(f.session) == WL_EVALUATION_CONTROL_CANCELLED);
    wl_columnar_join_pipeline_test_sink_row = NULL;
    CHECK(sink_row_cancelled && sink_row_refused && sink_row_retirement > 1
        && !hits[WL_COLUMNAR_JOIN_PIPELINE_TEST_AFTER_ACK] && !f.events);
    CHECK(!wl_evaluation_control_reset(f.control));
    observe(&f);
    CHECK(!finish(f.session));
    verify(&f, f.session);
    CHECK(hits[WL_COLUMNAR_JOIN_PIPELINE_TEST_AFTER_ACK] == 32);
    destroy(&f);
}

static unsigned ack_boundary_case, ack_before, ack_after;
static bool ack_boundary_selected, ack_boundary_finished, ack_cancelled;
static bool ack_report_rechecked, ack_outer_consumed, ack_inner_consumed;
static uint64_t ack_original_work;
static const uint64_t ack_limits[] = {1650, 1651, 1877, 1878, 1992, 1993, 2496};
static const uint64_t ack_consumed[] = {1409, 1651, 1651, 1878, 1878, 1993,
                                        1651};
static wl_evaluation_control_report_t ack_finished_report;

static int
ack_expected_protocol(void)
{
    return ack_boundary_case == 5 ? 0 : ack_boundary_case == 6
        ? WL_EVALUATION_CONTROL_CANCELLED : WL_EVALUATION_CONTROL_WORK_LIMIT;
}

static void
ack_boundary_checkpoint(wl_evaluation_control_t *control, unsigned event,
    uint64_t generation, uint32_t extent, uint64_t producer_work)
{
    checkpoint(control, event, generation, extent, producer_work);
    if (ack_boundary_case != 6 || !ack_boundary_selected || ack_cancelled ||
        event != WL_COLUMNAR_JOIN_PIPELINE_TEST_BEFORE_ACK) return;
    wl_col_session_t *session = (wl_col_session_t *)active->session;
    wl_columnar_eval_serial_framed_attempt_t *ctx = NULL;
    CHECK(!wl_columnar_eval_stack_framed_context(session->cleanup_active,
        session, &ctx));
    CHECK(ctx->pending_funding && ctx->pending_funding != control &&
        wl_evaluation_control_active_attempt_id(ctx->pending_funding) ==
        ctx->pending_funding_id);
    /* Interrupt the actual live host grant through its ordinary cancellation
     * API. No grant fields, reports, protocol state or phases are seeded. */
    wl_evaluation_control_request_cancel(ctx->pending_funding);
    ack_cancelled = true;
}

static uint64_t
ack_boundary_limit(const wl_col_session_t *session,
    wl_columnar_eval_serial_framed_host_action_t action, uint64_t proposed)
{
    if (action != WL_COLUMNAR_EVAL_SERIAL_FRAMED_ADVANCE ||
        !session->cleanup_active) return proposed;
    if (test_batch_maintenance(session)) return proposed;
    wl_columnar_eval_serial_framed_attempt_t *ctx = NULL;
    CHECK(active && session == (wl_col_session_t *)active->session);
    CHECK(!wl_columnar_eval_stack_framed_context(session->cleanup_active,
        (wl_col_session_t *)session, &ctx));
    if (ack_boundary_selected) {
        if (!ack_boundary_finished) return proposed;
        if (!ack_outer_consumed &&
            ctx->phase == WL_COLUMNAR_EVAL_SERIAL_FRAMED_PENDING) {
            wl_evaluation_control_report_t report;
            CHECK(ctx->pending_funding &&
                !wl_evaluation_control_report(ctx->pending_funding, &report) &&
                report.attempt_id == ack_finished_report.attempt_id &&
                report.consumed == ack_finished_report.consumed &&
                report.result == ack_finished_report.result);
            ack_report_rechecked = true;
        }
        if (!ack_outer_consumed &&
            ctx->phase == WL_COLUMNAR_EVAL_SERIAL_FRAMED_CHILD &&
            ctx->child.phase == WL_COLUMNAR_EVAL_PLAN_NUMERIC_COMPOSE_PENDING) {
            CHECK(!ctx->pending_funding &&
                ctx->inner_protocol == ack_expected_protocol() &&
                !ctx->child.protocol_result && !ctx->child.semantic_result);
            ack_outer_consumed = true;
        }
        if (ack_outer_consumed && !ack_inner_consumed &&
            ctx->child.phase ==
            WL_COLUMNAR_EVAL_PLAN_NUMERIC_COMPOSE_JOIN_BATCH) {
            CHECK(ctx->child.protocol_result == ack_expected_protocol() &&
                !ctx->child.semantic_result);
            ack_inner_consumed = true;
        }
        return proposed;
    }
    if (ctx->phase != WL_COLUMNAR_EVAL_SERIAL_FRAMED_CHILD ||
        ctx->child.phase != WL_COLUMNAR_EVAL_PLAN_NUMERIC_COMPOSE_JOIN_BATCH)
        return proposed;
    uint64_t work;
    CHECK(!wl_columnar_join_pipeline_numeric_funding_work(&ctx->child, &work));
    if (work != 585) return proposed;
    CHECK(proposed == 2496 && ctx->controlled_materialized_batch_fallback);
    CHECK(!wl_evaluation_control_test_active_consumed(active->control,
        ctx->attempt_id, &ack_original_work));
    ack_before = hits[WL_COLUMNAR_JOIN_PIPELINE_TEST_BEFORE_ACK];
    ack_after = hits[WL_COLUMNAR_JOIN_PIPELINE_TEST_AFTER_ACK];
    ack_boundary_selected = true;
    return ack_limits[ack_boundary_case];
}

static void
ack_boundary_report(const wl_col_session_t *session,
    wl_columnar_eval_serial_framed_host_action_t action,
    wl_evaluation_control_t *grant, int protocol)
{
    if (!ack_boundary_selected || ack_boundary_finished) return;
    CHECK(active && session == (wl_col_session_t *)active->session &&
        action == WL_COLUMNAR_EVAL_SERIAL_FRAMED_ADVANCE);
    wl_evaluation_control_report_t report;
    CHECK(!wl_evaluation_control_active_attempt_id(grant) &&
        !wl_evaluation_control_report(grant, &report));
    CHECK(report.limit == ack_limits[ack_boundary_case] &&
        report.consumed == ack_consumed[ack_boundary_case] &&
        !report.execution_status && !report.cleanup_status);
    CHECK(protocol == ack_expected_protocol() && report.result == protocol);
    wl_columnar_eval_serial_framed_attempt_t *ctx = NULL;
    CHECK(!wl_columnar_eval_stack_framed_context(session->cleanup_active,
        (wl_col_session_t *)session, &ctx));
    CHECK(ctx->phase == WL_COLUMNAR_EVAL_SERIAL_FRAMED_PENDING &&
        ctx->pending_action == WL_COLUMNAR_EVAL_SERIAL_FRAMED_CHILD &&
        ctx->pending_funding == grant &&
        ctx->pending_funding_id == report.attempt_id &&
        ctx->child.phase == WL_COLUMNAR_EVAL_PLAN_NUMERIC_COMPOSE_PENDING &&
        !ctx->child.protocol_result && !ctx->child.semantic_result);
    uint64_t original;
    CHECK(!wl_evaluation_control_test_active_consumed(active->control,
        ctx->attempt_id, &original) && original == ack_original_work + 1);
    CHECK(hits[WL_COLUMNAR_JOIN_PIPELINE_TEST_BEFORE_ACK] ==
        ack_before + (ack_boundary_case != 0) &&
        hits[WL_COLUMNAR_JOIN_PIPELINE_TEST_AFTER_ACK] ==
        ack_after + (ack_boundary_case == 5));
    col_rel_t *head = session_find_rel((wl_col_session_t *)session, "output");
    CHECK(!head || !head->nrows);
    ack_finished_report = report;
    ack_boundary_finished = true;
}

static void
funding_ack_boundaries(void)
{
    /* Each one-shot production grant reaches a real ACK stage. The next
     * normal grant consumes the genuine outer and inner pending results;
     * the source report remains intact until its actual outer consumption. */
    for (ack_boundary_case = 0; ack_boundary_case < 7; ++ack_boundary_case) {
        fixture_t f; init(&f, 0, true, 2); observe(&f);
        target = 0; stopped = false; work_stop = false;
        ack_boundary_selected = ack_boundary_finished = false;
        ack_cancelled = ack_report_rechecked = false;
        ack_outer_consumed = ack_inner_consumed = false;
        wl_columnar_join_pipeline_test_numeric_checkpoint =
            ack_boundary_checkpoint;
        wl_columnar_session_test_framed_grant_limit = ack_boundary_limit;
        wl_columnar_session_test_framed_grant_finished = ack_boundary_report;
        int rc = finish(f.session);
        wl_columnar_session_test_framed_grant_limit = NULL;
        wl_columnar_session_test_framed_grant_finished = NULL;
        CHECK(!rc && ack_boundary_selected && ack_boundary_finished &&
            ack_report_rechecked && ack_outer_consumed && ack_inner_consumed &&
            ack_cancelled == (ack_boundary_case == 6));
        CHECK(hits[WL_COLUMNAR_JOIN_PIPELINE_TEST_AFTER_ACK] > 1);
        CHECK(!finish(f.raw));
        verify(&f, f.session); verify(&f, f.raw);
        destroy(&f);
    }
}

static void
funding(void)
{
    funding_setup(); funding_setup_turnover();
    funding_metadata(); funding_metadata_cancel(); funding_metadata_authority();
    funding_start_boundaries(); funding_start_stack_proof();
    funding_composed(); funding_public(); funding_ack_boundaries();
    printf("join host scalar receipt %u B, %u real-turn and %u hook-driven "
        "drained clears\n",
        (unsigned)sizeof(wl_columnar_relation_scalar_retirement_t),
        host_clear_real_sequences, host_clear_sequences);
    CHECK(host_clear_real_sequences == 1u && host_clear_sequences != 0u);
}

int
main(int argc, char **argv)
{
    if (argc == 1) {
        domains(); recovery(0, 1); failures(); funding();
        return 0;
    }
    if (argc != 2) return 2;
    if (!strcmp(argv[1], "domains")) domains();
    else if (!strcmp(argv[1], "domains-empty-plain")) never_inserted_domains(0);
    else if (!strcmp(argv[1],
        "domains-empty-filtered")) never_inserted_domains(1);
    else if (!strcmp(argv[1], "domains-wide-plain")) domain(1, 0);
    else if (!strcmp(argv[1], "domains-wide-timestamped")) domain(1, 1);
    else if (!strcmp(argv[1], "growth-exact-oom")) growth_domain(4, 1);
    else if (!strcmp(argv[1], "growth-exact")) growth_domain(0, 1);
    else if (!strcmp(argv[1], "growth-denied")) growth_domain(0, 2);
    else if (!strcmp(argv[1], "growth-stop")) growth_domain(0, 0);
    else if (!strcmp(argv[1], "growth-partial")) growth_domain(4, 0);
    else if (!strcmp(argv[1], "growth-precommit")) growth_domain(UINT32_MAX, 0);
    else if (!strcmp(argv[1], "growth-table")) growth_domain(1, 0);
    else if (!strcmp(argv[1], "domains-capacity")) capacity_domains();
    else if (!strcmp(argv[1], "recovery")) recovery(0, 1);
    else if (!strcmp(argv[1], "recovery-cancel")) recovery(0, 0);
    else if (!strcmp(argv[1], "recovery-work")) recovery(1, 1);
    else if (!strcmp(argv[1], "failures")) failures();
    else if (!strcmp(argv[1], "funding")) funding();
    else if (!strcmp(argv[1], "sink-end")) funding_sink_end();
    else if (!strcmp(argv[1], "stream-end")) funding_stream_end();
    else if (!strcmp(argv[1], "stream-batch-end")) funding_stream_batch_end();
    else if (!strcmp(argv[1], "stream-finish")) funding_stream_finish();
    else if (!strcmp(argv[1], "stream-row")) funding_stream_row();
    else if (!strcmp(argv[1], "sink-row")) funding_sink_row();
    else {
        static const struct { const char *name; unsigned kind; } cases[] = {
            {"domains-kind0", 0}, {"domains-kind2", 2},
            {"domains-kind3", 3}, {"domains-kind4", 4},
            {"domains-kind5", 5}, {"domains-kind6", 6},
            {"domains-kind7", 7}, {"domains-kind8", 8},
            {"domains-kind9", 9}, {"domains-kind11", 11}
        };
        for (unsigned i = 0; i < sizeof(cases) / sizeof(cases[0]); ++i)
            if (!strcmp(argv[1], cases[i].name)) {
                for (unsigned ts = 0; ts < 2; ++ts) domain(cases[i].kind, ts);
                return 0;
            }
        return 2;
    }
    return 0;
}
