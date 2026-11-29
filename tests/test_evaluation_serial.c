#include "evaluation_guard_fixture.h"
#include "controlled_step_observation.h"
#include "observer_resource_baseline.h"
#include "../wirelog/session.h"
#include "../wirelog/session_options.h"
#include "../wirelog/thread.h"
/* #1821 real backend fresh-head result bridge and retained ownership. */
#include "../wirelog/columnar/internal.h"
#include "../wirelog/columnar/join_pipeline.h"
#include "../wirelog/exec_plan_gen.h"
#include "../wirelog/intern.h"
#include "../wirelog/wirelog.h"
#include <errno.h>
#include <inttypes.h>
#include <math.h>
#include <signal.h>
#include <stdarg.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#if !defined(_WIN32)
#include <sys/types.h>
#include <sys/wait.h>
#include <unistd.h>
#endif

#ifdef _WIN32
static int
wl_test_unsetenv_(const char *name)
{
    return _putenv_s(name, "");
}

#define unsetenv wl_test_unsetenv_
#endif

extern void (*wl_columnar_session_test_observed_preflight_checkpoint)(
    wl_evaluation_control_t *, unsigned, uint64_t);
extern bool wl_columnar_eval_delta_test_fail_observer_stream_release_once;
extern bool wl_columnar_eval_delta_test_fail_prepare_current_alloc;
extern uint32_t wl_columnar_eval_delta_test_stream_validation_rows;
extern size_t wl_columnar_session_test_observer_precharged_events;
extern bool wl_columnar_session_test_fail_frontier_map_allocation;
extern void (*wl_columnar_session_test_staging_prepared)(
    wl_evaluation_control_t *);
extern void (*wl_columnar_session_test_before_successor_registration)(
    col_rel_t *);
extern void (*wl_columnar_session_test_successor_registry_charge)(
    wl_evaluation_control_t *, unsigned, uint32_t);
extern void (*wl_columnar_eval_delta_test_observer_boundary)(
    wl_col_session_t *, unsigned);
extern void (*wl_columnar_eval_serial_test_framed_checkpoint)(
    wl_columnar_eval_serial_framed_attempt_t *);

#define CHECK(x) do { if (!(x)) { \
                          fprintf(stderr, "%s:%d: %s\n", __FILE__, __LINE__, \
                              #x); abort(); \
                      } } while (0)

static void (*serial_memory_checkpoint)(wl_columnar_memory_reservation_t *,
    unsigned);

void
wl_columnar_memory_test_hook(wl_columnar_memory_reservation_t *token,
    unsigned phase)
{
    if (serial_memory_checkpoint) serial_memory_checkpoint(token, phase);
}

typedef struct {
    wl_evaluation_control_t *control;
    uint64_t id;
    int owner, finish_status;
} grant_t;

typedef struct {
    wl_evaluation_control_t *cancel_control;
    bool cancel_on_first;
    uint32_t count;
    char relations[16][32];
    uint32_t widths[16];
    int64_t rows[16][8];
} snapshot_capture_t;

static void
capture_snapshot_tuple(const char *relation, const int64_t *row,
    uint32_t ncols, void *user_data)
{
    snapshot_capture_t *capture = user_data;
    CHECK(capture && capture->count < 16 && relation && strlen(relation) < 32
        && ncols <= 8 && (row || ncols == 0));
    uint32_t at = capture->count++;
    strcpy(capture->relations[at], relation);
    capture->widths[at] = ncols;
    if (ncols)
        memcpy(capture->rows[at], row, (size_t)ncols * sizeof(*row));
    if (capture->cancel_on_first && at == 0)
        wl_evaluation_control_request_cancel(capture->cancel_control);
}

static void
check_snapshot_equal(const snapshot_capture_t *left,
    const snapshot_capture_t *right)
{
    CHECK(left->count == right->count);
    for (uint32_t i = 0; i < left->count; ++i) {
        CHECK(!strcmp(left->relations[i], right->relations[i]));
        CHECK(left->widths[i] == right->widths[i]);
        CHECK(!memcmp(left->rows[i], right->rows[i],
            (size_t)left->widths[i] * sizeof(left->rows[i][0])));
    }
}

typedef struct {
    wl_col_session_t session;
    wl_columnar_eval_stack_cleanup_frame_t *frame;
    wl_columnar_eval_serial_framed_attempt_t *ctx;
    wl_columnar_eval_cleanup_receipt_key_t receipt_key;
    wl_evaluation_control_t *operation;
    uint64_t id, operation_identity;
    int owner, protocol;
    grant_t grants[2];
    unsigned next, calls, witnesses;
    col_rel_t *inputs[3];
} fixture_t;

static wl_evaluation_control_t *
control_new(uint64_t limit, const void *owner)
{
    wl_evaluation_control_t *control = NULL;
    CHECK(!wl_evaluation_control_create(limit, &control));
    CHECK(!wl_evaluation_control_attach(control, owner));
    return control;
}

static bool foundation_key_equal(const wl_columnar_eval_cleanup_receipt_key_t *,
    const wl_columnar_eval_cleanup_receipt_key_t *);

/* Drive the real selected initializer with a fresh finite support generation
 * for every packet, then its real FINISH/report and one-use prepaid ACK. */
static int
test_prepared_construct_staged(wl_columnar_eval_stack_unary_prepared_t *p,
    wl_columnar_eval_stack_cleanup_frame_t *frame,
    const wl_columnar_eval_plan_numeric_attempt_t *owner, bool join)
{
    bool selected = false;
    int rc = join ? wl_columnar_eval_stack_unary_prepared_join_begin(p, frame,
            owner, &selected) : wl_columnar_eval_stack_unary_prepared_begin(p,
            frame, owner, &selected);
    if (!selected) return rc;
    int cause = rc;
    for (unsigned turn = 0; ; ++turn) {
        CHECK(turn < 1000);
        int support_owner = 0;
        wl_evaluation_control_t *support = control_new(256, &support_owner);
        CHECK(!wl_evaluation_control_begin(support, &support_owner));
        uint64_t id = wl_evaluation_control_active_attempt_id(support);
        bool published = false;
        rc = wl_columnar_eval_stack_unary_prepared_init_step_owned(frame,
                owner, support, id, &published);
        if (rc && !cause) cause = rc;
        CHECK(wl_columnar_eval_stack_unary_prepared_init_action_ack_owned(
                frame, owner, support, id) == EBUSY);
        CHECK(!wl_columnar_eval_stack_cleanup_stack(frame));
        CHECK(!wl_columnar_eval_stack_cleanup_result(frame));
        (void)wl_evaluation_control_finish(support, &support_owner, 0, 0);
        wl_evaluation_control_report_t report;
        CHECK(!wl_evaluation_control_report(support, &report)
            && report.attempt_id == id && report.consumed == 256);
        CHECK(wl_columnar_eval_stack_unary_prepared_init_action_ack_owned(
                frame, owner, support, id + 1) == EBUSY);
        CHECK(!wl_columnar_eval_stack_unary_prepared_init_action_ack_owned(
                frame, owner, support, id));
        CHECK(wl_columnar_eval_stack_unary_prepared_init_action_ack_owned(
                frame, owner, support, id) == EBUSY);
        CHECK(!wl_evaluation_control_detach(support, &support_owner));
        wl_evaluation_control_release(support);
        if (published) return cause;
        if (!wl_columnar_eval_stack_auto_initializer_pending(frame))
            return cause ? cause : EINVAL;
    }
}

static int
test_prepared_begin_staged(wl_columnar_eval_stack_unary_prepared_t *p,
    wl_columnar_eval_stack_cleanup_frame_t *frame,
    const wl_columnar_eval_plan_numeric_attempt_t *owner)
{
    return test_prepared_construct_staged(p, frame, owner, false);
}

static grant_t *
grant_begin(fixture_t *f, uint64_t limit)
{
    grant_t *grant = &f->grants[f->next];
    f->next ^= 1;
    CHECK(!f->ctx || f->ctx->pending_funding != grant->control);
    CHECK(!wl_evaluation_control_reset(grant->control));
    CHECK(!wl_evaluation_control_configure(grant->control, limit));
    CHECK(!wl_evaluation_control_begin(grant->control, &grant->owner));
    grant->id = wl_evaluation_control_active_attempt_id(grant->control);
    return grant;
}

/* This is the actual action suffix: finish the grant and return to the
 * external driver. The child's protocol is consumed on a later host turn.
 * Both grant objects/owner keys survive the return and completed-report read. */
static int
host_step(fixture_t *f, grant_t *grant, bool consume)
{
    int rc = consume ? wl_columnar_eval_serial_framed_consume_result(f->ctx,
            f->protocol, grant->control, grant->id)
        : wl_columnar_eval_serial_framed_attempt_step(f->ctx,
            grant->control, grant->id);
    grant->finish_status = wl_evaluation_control_finish(grant->control,
            &grant->owner, 0, 0);
    return rc;
}

static void
turn(fixture_t *f)
{
    bool consume = f->ctx->phase == WL_COLUMNAR_EVAL_SERIAL_FRAMED_PENDING;
    grant_t *grant = grant_begin(f, 0);
    ++f->calls;
    CHECK(f->calls == f->witnesses + 1);
    int rc = host_step(f, grant, consume);
    CHECK(!grant->finish_status);
    if (!consume) f->protocol = rc;
    else CHECK(!rc);
    ++f->witnesses; /* External observer runs after the actual host return. */
    CHECK(f->calls == f->witnesses);
}

static void
until(fixture_t *f, wl_columnar_eval_serial_framed_phase_t phase)
{
    unsigned turns = 0;
    while (f->ctx->phase != phase) {
        CHECK(f->ctx->phase != WL_COLUMNAR_EVAL_SERIAL_FRAMED_DONE);
        CHECK(++turns < 200000);
        turn(f);
    }
}

static void
run(fixture_t *f)
{
    unsigned turns = 0;
    while (f->ctx->phase != WL_COLUMNAR_EVAL_SERIAL_FRAMED_READY &&
        f->ctx->phase != WL_COLUMNAR_EVAL_SERIAL_FRAMED_DONE) {
        CHECK(++turns < 200000);
        turn(f);
    }
}

static col_rel_t *
source_new(const char *name, uint32_t width, uint32_t rows, bool floating,
    int offset)
{
    col_rel_t *rel = NULL;
    CHECK(!col_rel_alloc(&rel, name));
    char **names = calloc(width ? width : 1, sizeof(*names));
    wirelog_column_type_t *types = calloc(width ? width : 1, sizeof(*types));
    int64_t *row = calloc(width ? width : 1, sizeof(*row));
    CHECK(names && types && row);
    for (uint32_t c = 0; c < width; ++c) {
        names[c] = malloc(32); CHECK(names[c]);
        snprintf(names[c], 32, "col%u", c);
        types[c] = floating ? WIRELOG_TYPE_FLOAT : WIRELOG_TYPE_INT64;
    }
    CHECK(!col_rel_set_schema(rel, width, (const char *const *)names));
    if (width) CHECK(!col_rel_set_column_types(rel, types, width));
    for (uint32_t r = 0; r < rows; ++r) {
        int value = (int)rows - 1 - (int)r + offset;
        for (uint32_t c = 0; c < width; ++c)
            row[c] = floating ? wl_columnar_float_to_bits(value + c + 0.5)
                : value + c;
        CHECK(!col_rel_append_row(rel, row));
    }
    for (uint32_t c = 0; c < width; ++c) free(names[c]);
    free(names); free(types); free(row);
    return rel;
}

static void
fixture_init(fixture_t *f, uint32_t width, uint32_t rows, bool floating,
    bool governed, uint64_t limit)
{
    memset(f, 0, sizeof(*f));
    wl_mem_ledger_init(&f->session.mem_ledger, 0);
    f->operation = control_new(limit, &f->owner);
    CHECK(!wl_evaluation_control_begin(f->operation, &f->owner));
    f->id = wl_evaluation_control_active_attempt_id(f->operation);
    f->operation_identity = f->id + 1000;
    for (unsigned i = 0; i < 2; ++i)
        f->grants[i].control = control_new(0, &f->grants[i].owner);
    f->inputs[0] = source_new("a", width, rows, floating, 0);
    f->inputs[1] = source_new("b", width, rows, floating, 2);
    f->inputs[2] = source_new("c", width, rows, floating, -1);
    f->session.rels = f->inputs; f->session.nrels = 3;
    f->session.rel_cap = 3;
    if (governed) {
        wl_columnar_memory_resolution_t resolution = {
            .budget_bytes = 1u << 24, .usable_bytes = 1u << 24,
                .mode = WL_COLUMNAR_MEMORY_MODE_ENFORCING,
                .source = WL_COLUMNAR_MEMORY_SOURCE_ENV,
                .status = WL_COLUMNAR_MEMORY_OK
        };
        f->session.memory_governor =
            wl_columnar_memory_governor_ref_create(&resolution);
        CHECK(f->session.memory_governor);
    }
    CHECK(!wl_columnar_eval_stack_cleanup_begin_receipted_attempt_controlled(
            &f->session, &f->frame, NULL, f->id, f->operation_identity,
            &f->receipt_key));
    CHECK(!wl_columnar_eval_stack_framed_context(f->frame, &f->session,
        &f->ctx));
}

static int
host_begin(fixture_t *f, const wl_plan_relation_t *plan, grant_t *grant)
{
    int rc = wl_columnar_eval_serial_framed_attempt_begin(f->frame,
            &f->session, plan, f->operation, f->id, f->operation_identity,
            false, grant->control, grant->id);
    grant->finish_status = wl_evaluation_control_finish(grant->control,
            &grant->owner, 0, 0);
    return rc;
}

static void
begin(fixture_t *f, const wl_plan_relation_t *plan)
{
    grant_t *grant = grant_begin(f, 0);
    CHECK(!host_begin(f, plan, grant));
    CHECK(!grant->finish_status && f->ctx->identity == f->ctx);
}

static int
host_discard(fixture_t *f, grant_t *grant)
{
    int rc = wl_columnar_eval_serial_framed_attempt_discard(f->ctx,
            grant->control, grant->id);
    grant->finish_status = wl_evaluation_control_finish(grant->control,
            &grant->owner, 0, 0);
    return rc;
}

static void
discard(fixture_t *f)
{
    grant_t *grant = grant_begin(f, 0);
    CHECK(!host_discard(f, grant)); CHECK(!grant->finish_status);
}

static int
host_close(fixture_t *f, grant_t *grant, int *result, bool *committed)
{
    int rc = wl_columnar_eval_serial_framed_attempt_close(f->ctx, result,
            committed, grant->control, grant->id);
    grant->finish_status = wl_evaluation_control_finish(grant->control,
            &grant->owner, 0, 0);
    return rc;
}

static int
close_frame(fixture_t *f)
{
    CHECK(f->ctx->phase == WL_COLUMNAR_EVAL_SERIAL_FRAMED_DONE);
    CHECK(wl_columnar_eval_stack_cleanup_finish(&f->frame) == EBUSY);
    grant_t *grant = grant_begin(f, 0);
    int result = EINVAL; bool committed = true;
    CHECK(!host_close(f, grant, &result, &committed));
    CHECK(!grant->finish_status && !committed);
    wl_columnar_eval_cleanup_receipt_t receipt;
    CHECK(!wl_columnar_eval_stack_cleanup_receipt_read(&f->session,
        &f->receipt_key, &receipt));
    CHECK(receipt.state == WL_COLUMNAR_EVAL_CLEANUP_RECEIPT_FREED
        && receipt.result == result && receipt.committed == committed);
    CHECK(!wl_columnar_eval_stack_cleanup_receipt_ack(&f->session,
        &f->receipt_key));
    f->ctx = NULL; f->frame = NULL;
    CHECK(!f->session.cleanup_active && !f->session.cleanup_active_count
        && !f->session.cleanup_reserved_bytes && !f->session.cleanup_pending);
    return result;
}

static void
fixture_destroy(fixture_t *f)
{
    CHECK(!f->frame && !f->ctx);
    if (wl_evaluation_control_active_attempt_id(f->operation))
        (void)wl_evaluation_control_finish(f->operation, &f->owner, 0, 0);
    CHECK(!wl_evaluation_control_detach(f->operation, &f->owner));
    wl_evaluation_control_release(f->operation);
    for (unsigned i = 0; i < 2; ++i) {
        CHECK(!wl_evaluation_control_active_attempt_id(f->grants[i].control));
        CHECK(!wl_evaluation_control_detach(f->grants[i].control,
            &f->grants[i].owner));
        wl_evaluation_control_release(f->grants[i].control);
    }
    for (unsigned i = 0; i < 3; ++i) col_rel_destroy(f->inputs[i]);
    if (f->session.memory_governor) {
        wl_columnar_memory_governor_t *g = wl_columnar_memory_governor_ref_get(
            f->session.memory_governor);
        CHECK(!atomic_load_explicit(&g->reserved_bytes, memory_order_acquire));
        wl_columnar_memory_governor_ref_release(f->session.memory_governor);
    }
}

static void
compare_raw(fixture_t *f, const wl_plan_relation_t *plan)
{
    wl_col_session_t raw = {0}; wl_mem_ledger_init(&raw.mem_ledger, 0);
    col_rel_t *inputs[3] = {NULL};
    for (unsigned i = 0; i < 3; ++i)
        CHECK(!col_rel_deep_copy(f->inputs[i], &inputs[i], NULL));
    raw.rels = inputs; raw.nrels = 3; raw.rel_cap = 3;
    eval_stack_t stack = {0};
    CHECK(!col_eval_relation_plan(plan, &stack, &raw));
    CHECK(stack.top == 1 && f->ctx->candidate);
    const col_rel_t *a = f->ctx->candidate, *b = stack.items[0].rel;
    CHECK(!strcmp(a->name, plan->name) && a->ncols == b->ncols
        && a->nrows == b->nrows && !a->timestamps && !b->timestamps
        && a->has_graph_column == b->has_graph_column
        && a->graph_col_idx == b->graph_col_idx
        && a->declared_ncols == b->declared_ncols);
    for (uint32_t c = 0; c < a->ncols; ++c) {
        CHECK(!strcmp(a->col_names[c], b->col_names[c]));
        CHECK(a->column_types && b->column_types &&
            a->column_types[c] == b->column_types[c]);
        for (uint32_t r = 0; r < a->nrows; ++r)
            CHECK(a->columns[c][r] == b->columns[c][r]);
    }
    CHECK(a->sorted_nrows == a->nrows &&
        a->run_count == (a->nrows != 0));
    if (a->nrows) CHECK(a->run_ends[0] == a->nrows);
    CHECK(!eval_stack_drain(&stack));
    for (uint32_t i = 0; i < raw.arr_count; ++i) {
        CHECK(!raw.arr_entries[i].pin_count);
        free(raw.arr_entries[i].rel_name); free(raw.arr_entries[i].key_cols);
        arr_free_contents(&raw.arr_entries[i].arr);
        col_arr_detach_memory_governor(&raw.arr_entries[i].arr);
    }
    free(raw.arr_entries); session_rel_free_hash(&raw);
    for (unsigned i = 0; i < 3; ++i) col_rel_destroy(inputs[i]);
}

static void
test_shapes(void)
{
    const unsigned widths[] = {0, 1, 17, 129};
    for (unsigned w = 0; w < 4; ++w)
        for (unsigned empty = 0; empty < 2; ++empty)
            for (unsigned floating = 0; floating < 2; ++floating)
                for (unsigned governed = 0; governed < 2; ++governed) {
                    fixture_t f;
                    fixture_init(&f, widths[w], empty ? 0 : 4, floating,
                        governed, 0);
                    wl_plan_op_t ops[] = {
                        {.op = WL_PLAN_OP_VARIABLE, .relation_name = "a",
                         .delta_mode = WL_DELTA_FORCE_FULL},
                        {.op = WL_PLAN_OP_VARIABLE, .relation_name = "b",
                         .delta_mode = WL_DELTA_FORCE_FULL},
                        {.op = WL_PLAN_OP_CONCAT},
                        {.op = WL_PLAN_OP_CONSOLIDATE}
                    };
                    wl_plan_relation_t plan = {.name = "output", .ops = ops,
                                               .op_count = 4};
                    begin(&f, &plan); run(&f);
                    CHECK(f.ctx->phase == WL_COLUMNAR_EVAL_SERIAL_FRAMED_READY
                        && !f.ctx->primary_result && f.ctx->child_bound
                        && f.ctx->child.phase ==
                        WL_COLUMNAR_EVAL_PLAN_NUMERIC_COMPOSE_DONE);
                    CHECK(!f.ctx->source_initialized &&
                        !f.ctx->batch_initialized
                        && !f.ctx->input.rel && !f.ctx->scratch.allocated
                        && !f.ctx->scratch.admitted &&
                        !f.ctx->scratch.ref_held);
                    CHECK(f.session.nrels == 3 && f.session.rels == f.inputs);
                    col_rel_t *out = f.ctx->candidate;
                    uint32_t expected_rows = empty ? 0 : widths[w] ? 6 : 1;
                    CHECK(out->nrows == expected_rows);
                    for (uint32_t r = 0; r < expected_rows; ++r)
                        for (uint32_t c = 0; c < widths[w]; ++c)
                            CHECK(out->columns[c][r] == (floating ?
                                wl_columnar_float_to_bits(r + c + 0.5) :
                                (int64_t)r + c));
                    compare_raw(&f, &plan);
                    discard(&f); run(&f); CHECK(!close_frame(&f));
                    fixture_destroy(&f);
                }
}

/* A exercises the explicitly preserved, complete pre-rewrite body. C tests
 * must instead use the actual stratum relations consumed by production. */
static void
test_generated_union(void)
{
    wirelog_error_t error;
    wirelog_program_t *program = wirelog_parse_string(
        ".decl a(x:int64)\n.decl b(x:int64)\n.decl c(x:int64)\n"
        ".decl output(x:int64)\noutput(x):-a(x).\n"
        "output(x):-b(x).\noutput(x):-c(x).\n", &error);
    wl_plan_t *plan = NULL;
    CHECK(program && !wl_plan_from_program(program, &plan));
    const wl_plan_relation_t *body = NULL;
    for (uint32_t s = 0; s < plan->stratum_count; ++s)
        for (uint32_t r = 0; r < plan->strata[s].relation_count; ++r)
            if (!strcmp(plan->strata[s].relations[r].name, "output")) {
                CHECK(plan->strata[s].bodies);
                static wl_plan_relation_t preserved;
                preserved = plan->strata[s].relations[r];
                preserved.ops = plan->strata[s].bodies[r].ops;
                preserved.op_count = plan->strata[s].bodies[r].op_count;
                body = &preserved;
            }
    CHECK(body && body->ops[body->op_count-1].op == WL_PLAN_OP_CONSOLIDATE);
    for (unsigned mask = 0; mask < 8; ++mask) {
        fixture_t f; fixture_init(&f, 1, 4, false, true, 0);
        for (unsigned i = 0; i < 3; ++i)
            if (mask & (1u << i)) f.inputs[i]->nrows = 0;
        begin(&f, body); run(&f);
        CHECK(f.ctx->phase == WL_COLUMNAR_EVAL_SERIAL_FRAMED_READY);
        compare_raw(&f, body);
        discard(&f); run(&f); CHECK(!close_frame(&f)); fixture_destroy(&f);
    }
    wl_plan_free(plan); wirelog_program_free(program);
}

static void
abort_scan_fresh_frame(fixture_t *f)
{
    CHECK(!f->ctx->identity && !f->ctx->pin_owned && !f->ctx->phase);
    CHECK(!wl_columnar_eval_stack_cleanup_receipt_cancel_begin(f->frame,
        &f->receipt_key));
    CHECK(!wl_columnar_eval_stack_cleanup_finish(&f->frame));
    f->ctx = NULL;
}

static void
test_generated_abort_scan_captures(void)
{
    const unsigned branches[] = {3, 17, 65};
    for (unsigned b = 0; b < 3; ++b) {
        unsigned n = branches[b]; char text[16384]; size_t used = 0;
        int written;
        for (unsigned i = 0; i < n; ++i) {
            written = snprintf(text + used, sizeof(text) - used,
                    ".decl scan%u(x:int64)\n", i);
            CHECK(written > 0 && (size_t)written < sizeof(text) - used);
            used += (size_t)written;
        }
        written = snprintf(text + used, sizeof(text) - used,
                ".decl output(x:int64)\n");
        CHECK(written > 0 && (size_t)written < sizeof(text) - used);
        used += (size_t)written;
        for (unsigned i = 0; i < n; ++i) {
            written = snprintf(text + used, sizeof(text) - used,
                    "output(x):-scan%u(x).\n", i);
            CHECK(written > 0 && (size_t)written < sizeof(text) - used);
            used += (size_t)written;
        }
        CHECK(used < sizeof(text));
        wirelog_error_t error;
        wirelog_program_t *program = wirelog_parse_string(text, &error);
        wl_plan_t *compiled = NULL;
        CHECK(program && !wl_plan_from_program(program, &compiled));
        wl_plan_relation_t body = {0};
        for (uint32_t si = 0; si < compiled->stratum_count; ++si)
            for (uint32_t ri = 0; ri < compiled->strata[si].relation_count;
                ++ri)
                if (!strcmp(compiled->strata[si].relations[ri].name,
                    "output")) {
                    CHECK(compiled->strata[si].bodies);
                    body = compiled->strata[si].relations[ri];
                    body.ops = compiled->strata[si].bodies[ri].ops;
                    body.op_count = compiled->strata[si].bodies[ri].op_count;
                }
        CHECK(body.ops && body.ops[body.op_count - 1].op
            == WL_PLAN_OP_CONSOLIDATE);
        unsigned variables = 0, concats = 0, depth = 0, maximum = 0;
        for (uint32_t i = 0; i < body.op_count; ++i) {
            if (body.ops[i].op == WL_PLAN_OP_VARIABLE) {
                ++variables; ++depth;
                if (depth > maximum) maximum = depth;
            } else if (body.ops[i].op == WL_PLAN_OP_CONCAT) {
                ++concats; CHECK(depth >= 2); --depth;
            }
        }
        CHECK(variables == n && concats + 1 == n && maximum == 2);
        uint64_t scan_work = 33u + 64u * body.op_count + 17u;
        const uint64_t limits[] = {32, 32, 33u + 63u, scan_work - 1u};
        const uint64_t paid[] = {0, 0, 33, scan_work - 17u};
        for (unsigned trial = 0; trial < 4; ++trial) {
            fixture_t f; fixture_init(&f, 1, 1, false, false, limits[trial]);
            grant_t *grant = grant_begin(&f, trial ? 384 : 383);
            CHECK(host_begin(&f, &body, grant)
                == WL_EVALUATION_CONTROL_WORK_LIMIT);
            CHECK(grant->finish_status == (trial ? 0
                : WL_EVALUATION_CONTROL_WORK_LIMIT));
            wl_evaluation_control_report_t child;
            CHECK(!wl_evaluation_control_report(grant->control, &child)
                && child.consumed == (trial ? 384u : 0u));
            abort_scan_fresh_frame(&f);
            CHECK(wl_evaluation_control_finish(f.operation, &f.owner, 0, 0)
                == (trial ? WL_EVALUATION_CONTROL_WORK_LIMIT : 0));
            wl_evaluation_control_report_t original;
            CHECK(!wl_evaluation_control_report(f.operation, &original)
                && original.consumed == paid[trial]);
            fixture_destroy(&f);
        }
        /* A real framed begin can consume exactly the complete scan followed
         * by the independent392*192 bootstrap and256 activation. */
        fixture_t exact;
        fixture_init(&exact, 1, 1, false, false,
            scan_work + 392u * 192u + 256u);
        begin(&exact, &body);
        CHECK(exact.ctx->abort_supported && exact.ctx->pin_owned);
        run(&exact);
        CHECK(exact.ctx->phase == WL_COLUMNAR_EVAL_SERIAL_FRAMED_DONE);
        CHECK(close_frame(&exact) == WL_EVALUATION_CONTROL_WORK_LIMIT);
        CHECK(wl_evaluation_control_finish(exact.operation, &exact.owner,
            0, 0) == WL_EVALUATION_CONTROL_WORK_LIMIT);
        wl_evaluation_control_report_t original;
        CHECK(!wl_evaluation_control_report(exact.operation, &original)
            && original.consumed == scan_work + 392u * 192u + 256u);
        fixture_destroy(&exact);

        fixture_t f; fixture_init(&f, 1, 1, false, true, 0);
        col_rel_t **registry = calloc(n, sizeof(*registry)); CHECK(registry);
        wl_session_t *raw = NULL;
        CHECK(!wl_session_create(wl_backend_columnar(), compiled, 1, &raw));
        for (unsigned i = 0; i < n; ++i) {
            char name[32]; snprintf(name, sizeof(name), "scan%u", i);
            registry[i] = source_new(name, 1, 1, false, (int)i);
            int64_t value = i;
            CHECK(!wl_session_insert(raw, name, &value, 1, 1));
        }
        CHECK(!wl_session_step(raw));
        const col_rel_t *reference = session_find_rel((wl_col_session_t *)raw,
                "output");
        CHECK(reference && reference->nrows == n);
        f.session.rels = registry; f.session.nrels = f.session.rel_cap = n;
        uint64_t saved_id = f.id;
        for (unsigned capture = 0; capture < 2; ++capture) {
            begin(&f, &body); run(&f);
            CHECK(f.id == saved_id && f.ctx->abort_supported
                && f.ctx->phase == WL_COLUMNAR_EVAL_SERIAL_FRAMED_READY
                && f.ctx->candidate && f.ctx->candidate->nrows == n);
            for (unsigned row = 0; row < n; ++row)
                CHECK(f.ctx->candidate->columns[0][row] == (int64_t)row
                    && reference->columns[0][row] == (int64_t)row);
            discard(&f); run(&f); CHECK(!close_frame(&f));
            if (!capture) {
                CHECK(
                    !
                    wl_columnar_eval_stack_cleanup_begin_receipted_attempt_controlled
                        (&f.session, &f.frame, NULL, f.id, f.operation_identity,
                    &f.receipt_key));
                CHECK(!wl_columnar_eval_stack_framed_context(f.frame,
                    &f.session, &f.ctx));
            }
        }
        session_rel_free_hash(&f.session);
        f.session.rels = f.inputs; f.session.nrels = f.session.rel_cap = 3;
        for (unsigned i = 0; i < n; ++i) col_rel_destroy(registry[i]);
        free(registry); fixture_destroy(&f); wl_session_destroy(raw);
        wl_plan_free(compiled); wirelog_program_free(program);
    }
}

static void
test_abort_scan_framed_error_order(void)
{
    /* A malformed grammar is a negative classifier input, not a generated
     * permission or a runtime phase. Fixed preflight and funding come first. */
    wl_plan_op_t ops[] = {{.op = WL_PLAN_OP_FILTER},
                          {.op = WL_PLAN_OP_CONSOLIDATE}};
    wl_plan_relation_t body = {.name = "output", .ops = ops, .op_count = 2};
    bool supported = true;
    CHECK(wl_columnar_eval_plan_numeric_composed_abort_supported(&body, 0, 2,
        &supported) == EINVAL && !supported);
    fixture_t f; fixture_init(&f, 1, 1, false, false, 0);
    grant_t *grant = grant_begin(&f, 383);
    CHECK(host_begin(&f, &body, grant) == WL_EVALUATION_CONTROL_WORK_LIMIT);
    CHECK(!f.ctx->identity && !f.ctx->pin_owned && !f.ctx->phase);
    grant = grant_begin(&f, 384);
    CHECK(host_begin(&f, &body, grant) == EINVAL && !grant->finish_status);
    abort_scan_fresh_frame(&f);
    CHECK(!wl_evaluation_control_finish(f.operation, &f.owner, 0, 0));
    wl_evaluation_control_report_t report;
    CHECK(!wl_evaluation_control_report(f.operation, &report)
        && report.consumed == 33u + 64u);
    fixture_destroy(&f);
}

static void
test_refusal_and_identity(void)
{
    fixture_t f; fixture_init(&f, 1, 3, false, false, 0);
    wl_plan_op_t ops[] = {
        {.op = WL_PLAN_OP_VARIABLE, .relation_name = "a",
         .delta_mode = WL_DELTA_FORCE_FULL},
        {.op = WL_PLAN_OP_CONSOLIDATE}
    };
    wl_plan_relation_t plan = {.name = "output", .ops = ops, .op_count = 2};
    grant_t *grant = grant_begin(&f, 383);
    CHECK(host_begin(&f, &plan, grant) == WL_EVALUATION_CONTROL_WORK_LIMIT);
    CHECK(!f.ctx->identity && !f.ctx->pin_owned);
    begin(&f, &plan);
    wl_columnar_eval_serial_framed_attempt_t copied = *f.ctx;
    grant = grant_begin(&f, 0);
    CHECK(wl_columnar_eval_serial_framed_attempt_step(&copied,
        grant->control, grant->id) == EINVAL);
    CHECK(!wl_evaluation_control_finish(grant->control, &grant->owner, 0, 0));
    wl_columnar_eval_plan_numeric_attempt_t foreign;
    wl_columnar_eval_plan_numeric_attempt_init(&foreign);
    CHECK(wl_columnar_eval_stack_numeric_source_claim(f.frame, &f.session,
        &foreign) == EBUSY);
    CHECK(wl_columnar_eval_stack_cleanup_finish(&f.frame) == EBUSY);
    CHECK(wl_columnar_eval_stack_framed_normalize(f.ctx) == EBUSY);
    until(&f, WL_COLUMNAR_EVAL_SERIAL_FRAMED_CHILD_BEGIN);
    /* Parent HOST384 succeeds, nested C HOST384 refuses. A genuine child
     * has not been bound; a later matching completed grant retries begin. */
    grant = grant_begin(&f, 384);
    int rc = host_step(&f, grant, false);
    CHECK(rc == WL_EVALUATION_CONTROL_WORK_LIMIT && grant->finish_status == rc
        && f.ctx->phase == WL_COLUMNAR_EVAL_SERIAL_FRAMED_PENDING
        && !f.ctx->child.identity);
    f.protocol = rc; turn(&f);
    CHECK(f.ctx->phase == WL_COLUMNAR_EVAL_SERIAL_FRAMED_CHILD_BEGIN
        && !f.ctx->child_bound && !f.ctx->primary_result);
    run(&f); CHECK(f.ctx->phase == WL_COLUMNAR_EVAL_SERIAL_FRAMED_READY);
    discard(&f);
    until(&f, WL_COLUMNAR_EVAL_SERIAL_FRAMED_SPARE_PROOF);
    CHECK(!f.ctx->child_bound && !f.ctx->child.identity);
    CHECK(wl_columnar_eval_stack_numeric_source_claim(f.frame, &f.session,
        &foreign) == EBUSY);
    run(&f); CHECK(!close_frame(&f)); fixture_destroy(&f);
}

static void
test_failures(void)
{
    wl_plan_op_t ops[] = {
        {.op = WL_PLAN_OP_VARIABLE, .relation_name = "a",
         .delta_mode = WL_DELTA_FORCE_FULL},
        {.op = WL_PLAN_OP_CONSOLIDATE}
    };
    wl_plan_relation_t plan = {.name = "output", .ops = ops, .op_count = 2};
    for (unsigned fault = 0; fault < 4; ++fault) {
        wl_columnar_memory_reservation_t peer;
        wl_columnar_memory_reservation_init(&peer);
        fixture_t f; fixture_init(&f, 1, 4, false, true, 0);
        begin(&f, &plan);
        until(&f, WL_COLUMNAR_EVAL_SERIAL_FRAMED_NEW);
        if (fault == 0) wl_evaluation_control_request_cancel(f.operation);
        if (fault == 1)
            wl_columnar_relation_test_constructor_fail_allocation = 1;
        if (fault == 2)
            wl_columnar_eval_serial_test_framed_fail_allocation = 0;
        if (fault == 3) {
            wl_columnar_memory_governor_t *g =
                wl_columnar_memory_governor_ref_get(f.session.memory_governor);
            uint64_t available = atomic_load_explicit(&g->usable_bytes,
                    memory_order_acquire) - wl_columnar_memory_reserved(g);
            CHECK(wl_columnar_memory_reserve_checked(g, available, &peer) ==
                WL_COLUMNAR_MEMORY_ADMISSION_OK);
        }
        run(&f);
        wl_columnar_relation_test_constructor_fail_allocation = 0;
        wl_columnar_eval_serial_test_framed_fail_allocation = -1;
        CHECK(f.ctx->phase == WL_COLUMNAR_EVAL_SERIAL_FRAMED_DONE);
        CHECK(f.ctx->primary_result == (fault == 0 ?
            WL_EVALUATION_CONTROL_CANCELLED : fault == 3 ? ENOSPC : ENOMEM));
        CHECK(f.session.memory_budget_denied == (fault == 3));
        CHECK(close_frame(&f) == (fault == 0 ? WL_EVALUATION_CONTROL_CANCELLED
            : fault == 3 ? ENOSPC : ENOMEM));
        if (fault == 3) CHECK(wl_columnar_memory_rollback(&peer));
        fixture_destroy(&f);
    }
}

static void
test_retained_and_consume_refusal(void)
{
    wl_plan_op_t ops[] = {
        {.op = WL_PLAN_OP_VARIABLE, .relation_name = "a",
         .delta_mode = WL_DELTA_FORCE_FULL},
        {.op = WL_PLAN_OP_CONSOLIDATE}
    };
    wl_plan_relation_t plan = {.name = "output", .ops = ops, .op_count = 2};
    for (unsigned stage = 0; stage < 2; ++stage) {
        fixture_t f; fixture_init(&f, 1, 4, false, true, 0);
        begin(&f, &plan);
        unsigned turns = 0;
        /* Stop after A has consumed Cstep's direct return, but before the
         * next Cconsume: the original C_PENDING result remains authentic. */
        while (!(f.ctx->phase == WL_COLUMNAR_EVAL_SERIAL_FRAMED_CHILD &&
            f.ctx->child.phase == WL_COLUMNAR_EVAL_PLAN_NUMERIC_COMPOSE_PENDING
            && (stage == 0 ? f.ctx->child.pending_action ==
            WL_COLUMNAR_EVAL_PLAN_NUMERIC_COMPOSE_SOURCE_INIT :
            f.ctx->child.pending_action ==
            WL_COLUMNAR_EVAL_PLAN_NUMERIC_COMPOSE_UNARY_CHILD))) {
            CHECK(++turns < 200000); turn(&f);
        }
        int saved = f.ctx->inner_protocol;
        CHECK(!saved);
        grant_t *grant = grant_begin(&f, 384);
        int rc = host_step(&f, grant, false);
        CHECK(rc == WL_EVALUATION_CONTROL_WORK_LIMIT &&
            grant->finish_status == rc && f.ctx->pending_inner_consume);
        f.protocol = rc; turn(&f);
        CHECK(f.ctx->inner_protocol == saved && !f.ctx->primary_result &&
            f.ctx->child.phase ==
            WL_COLUMNAR_EVAL_PLAN_NUMERIC_COMPOSE_PENDING);
        run(&f); CHECK(f.ctx->phase == WL_COLUMNAR_EVAL_SERIAL_FRAMED_READY);
        discard(&f); run(&f); CHECK(!close_frame(&f)); fixture_destroy(&f);
    }
    for (unsigned retained = 0; retained < 2; ++retained) {
        fixture_t f; fixture_init(&f, 1, 4, false, true, 0);
        begin(&f, &plan);
        until(&f, WL_COLUMNAR_EVAL_SERIAL_FRAMED_ENTRY_DRAIN);
        col_rel_t *original = f.ctx->input.rel;
        CHECK(original && f.ctx->candidate && f.ctx->materialized);
        wl_columnar_source_access_reader_t reader = {0};
        if (!retained) CHECK(!col_rel_source_reader_acquire(original, &reader));
        if (!retained) {
            turn(&f);
            CHECK(f.ctx->phase == WL_COLUMNAR_EVAL_SERIAL_FRAMED_ENTRY_DRAIN
                && f.ctx->cleanup_result == EBUSY && !f.ctx->cursor
                && f.ctx->input.rel == original && f.ctx->candidate);
            CHECK(!col_rel_source_reader_release(&reader));
        }
        run(&f); CHECK(f.ctx->phase == WL_COLUMNAR_EVAL_SERIAL_FRAMED_READY);
        if (retained) CHECK(!col_rel_source_reader_acquire(f.ctx->candidate,
                &reader));
        discard(&f);
        if (retained) {
            turn(&f);
            CHECK(f.ctx->phase == WL_COLUMNAR_EVAL_SERIAL_FRAMED_CANDIDATE_ABORT
                && f.ctx->cleanup_result == EBUSY && f.ctx->candidate_owned
                && f.ctx->candidate && f.ctx->child_bound);
            CHECK(!col_rel_source_reader_release(&reader));
        }
        run(&f); CHECK(!close_frame(&f)); fixture_destroy(&f);
    }
}

/* A real peer denies the next row growth after initial buffers are owned. */
static void
test_growth_quota_and_retry(void)
{
    fixture_t f;
    fixture_init(&f, 1, COL_REL_INIT_CAP + 1, false, true, 0);
    f.inputs[0]->has_graph_column = true;
    f.inputs[0]->graph_col_idx = 0; f.inputs[0]->declared_ncols = 1;
    wl_plan_op_t ops[] = {
        {.op = WL_PLAN_OP_VARIABLE, .relation_name = "a",
         .delta_mode = WL_DELTA_FORCE_FULL},
        {.op = WL_PLAN_OP_CONSOLIDATE}
    };
    wl_plan_relation_t plan = {.name = "output", .ops = ops, .op_count = 2};
    begin(&f, &plan);
    unsigned turns = 0;
    while (!(f.ctx->phase == WL_COLUMNAR_EVAL_SERIAL_FRAMED_GATHER
        && f.ctx->candidate && f.ctx->row == f.ctx->candidate->capacity)) {
        CHECK(++turns < 200000); turn(&f);
    }
    CHECK(f.ctx->row == COL_REL_INIT_CAP &&
        f.ctx->candidate->nrows == COL_REL_INIT_CAP);
    wl_columnar_memory_governor_t *g =
        wl_columnar_memory_governor_ref_get(f.session.memory_governor);
    wl_columnar_memory_reservation_t peer;
    wl_columnar_memory_reservation_init(&peer);
    uint64_t available = atomic_load_explicit(&g->usable_bytes,
            memory_order_acquire) - wl_columnar_memory_reserved(g);
    CHECK(wl_columnar_memory_reserve_checked(g, available, &peer) ==
        WL_COLUMNAR_MEMORY_ADMISSION_OK);
    until(&f, WL_COLUMNAR_EVAL_SERIAL_FRAMED_BATCH_END);
    CHECK(f.ctx->primary_result == ENOSPC && f.session.memory_budget_denied
        && f.ctx->candidate && f.ctx->candidate_owned
        && f.ctx->candidate->nrows == COL_REL_INIT_CAP
        && f.ctx->candidate->memory_budget_denial_pending);
    run(&f); CHECK(close_frame(&f) == ENOSPC);
    CHECK(f.session.nrels == 3 && f.session.rels == f.inputs);
    CHECK(wl_columnar_memory_rollback(&peer));
    CHECK(!wl_columnar_memory_reserved(g));
    CHECK(wl_evaluation_control_finish(f.operation, &f.owner, ENOSPC,
        0) == ENOSPC);
    CHECK(!wl_evaluation_control_reset(f.operation));
    CHECK(!wl_evaluation_control_begin(f.operation, &f.owner));
    f.id = wl_evaluation_control_active_attempt_id(f.operation);
    f.session.memory_budget_denied = false;
    CHECK(f.inputs[0]->nrows == COL_REL_INIT_CAP + 1 &&
        f.inputs[0]->columns[0][0] == COL_REL_INIT_CAP &&
        f.inputs[0]->columns[0][COL_REL_INIT_CAP] == 0);
    CHECK(!wl_columnar_eval_stack_cleanup_begin_receipted_attempt_controlled(
            &f.session, &f.frame, NULL, f.id, f.operation_identity,
            &f.receipt_key));
    CHECK(!wl_columnar_eval_stack_framed_context(f.frame, &f.session, &f.ctx));
    begin(&f, &plan); run(&f);
    CHECK(f.ctx->phase == WL_COLUMNAR_EVAL_SERIAL_FRAMED_READY);
    col_rel_t *output = f.ctx->candidate;
    CHECK(output->nrows == COL_REL_INIT_CAP + 1 && output->has_graph_column
        && !output->graph_col_idx && output->declared_ncols == 1);
    for (uint32_t r = 0; r < output->nrows; ++r)
        CHECK(output->columns[0][r] == r);
    compare_raw(&f, &plan);
    discard(&f); run(&f); CHECK(!close_frame(&f)); fixture_destroy(&f);
}

static void
test_bootstrap_limits(void)
{
    const uint64_t scan_work = 33u + 64u * 2u + 17u;
    const uint64_t limits[] = {scan_work + 191, scan_work + 192,
                               scan_work + 75263, scan_work + 75264,
                               scan_work + 75519,
                               scan_work + 75520};
    const uint64_t consumed[] = {scan_work, scan_work + 192,
                                 scan_work + 75072, scan_work + 75264,
                                 scan_work + 75264,
                                 scan_work + 75520};
    wl_plan_op_t ops[] = {
        {.op = WL_PLAN_OP_VARIABLE, .relation_name = "a",
         .delta_mode = WL_DELTA_FORCE_FULL},
        {.op = WL_PLAN_OP_CONSOLIDATE}
    };
    wl_plan_relation_t plan = {.name = "output", .ops = ops, .op_count = 2};
    for (unsigned i = 0; i < 6; ++i) {
        fixture_t f; fixture_init(&f, 1, 2, false, true, limits[i]);
        grant_t *grant = grant_begin(&f, 0);
        int rc = host_begin(&f, &plan, grant);
        CHECK(rc == (i == 5 ? 0 : WL_EVALUATION_CONTROL_WORK_LIMIT));
        CHECK(!grant->finish_status);
        if (i == 5) {
            run(&f); CHECK(f.ctx->phase == WL_COLUMNAR_EVAL_SERIAL_FRAMED_DONE);
            CHECK(close_frame(&f) == WL_EVALUATION_CONTROL_WORK_LIMIT);
        } else {
            CHECK(!f.ctx->identity && !f.ctx->pin_owned);
            CHECK(!wl_columnar_eval_stack_cleanup_receipt_cancel_begin(
                    f.frame, &f.receipt_key));
            CHECK(!wl_columnar_eval_stack_cleanup_finish(&f.frame));
            f.ctx = NULL;
        }
        CHECK(wl_evaluation_control_finish(f.operation, &f.owner, 0, 0) ==
            WL_EVALUATION_CONTROL_WORK_LIMIT);
        wl_evaluation_control_report_t report;
        CHECK(!wl_evaluation_control_report(f.operation, &report));
        CHECK(report.consumed == consumed[i]);
        fixture_destroy(&f);
    }
}

static void
test_cleanup_receipt_attempt_identity(void)
{
    wl_plan_op_t ops[] = {
        {.op = WL_PLAN_OP_VARIABLE, .relation_name = "a",
         .delta_mode = WL_DELTA_FORCE_FULL},
        {.op = WL_PLAN_OP_CONSOLIDATE}
    };
    wl_plan_relation_t plan = {.name = "output", .ops = ops, .op_count = 2};
    fixture_t f;
    fixture_init(&f, 1, 2, false, false, 0);
    grant_t *grant = grant_begin(&f, 0);
    CHECK(wl_columnar_eval_serial_framed_attempt_begin(f.frame, &f.session,
        &plan, f.operation, f.id + 1, f.operation_identity, false,
        grant->control,
        grant->id) == EINVAL);
    CHECK(wl_columnar_eval_serial_framed_attempt_begin(f.frame, &f.session,
        &plan, f.operation, f.id, f.operation_identity + 1, false,
        grant->control, grant->id) == EINVAL);
    grant->finish_status = wl_evaluation_control_finish(grant->control,
            &grant->owner, 0, 0);
    CHECK(!grant->finish_status && f.frame && !f.ctx->identity);
    CHECK(!wl_columnar_eval_stack_cleanup_receipt_cancel_begin(f.frame,
        &f.receipt_key));
    CHECK(!wl_columnar_eval_stack_cleanup_finish(&f.frame));
    f.ctx = NULL;
    fixture_destroy(&f);
}

/* Publication fixtures own real heap arrays and actual RESERVED credits.
 * Preparation happens before parent begin; no live registry/token is copied. */
static uint64_t
registry_prepare(fixture_t *f, unsigned count, bool hole, bool built,
    bool zero_tokens)
{
    CHECK(!f->ctx->identity && count && count <= 3);
    if (!zero_tokens) {
        wl_columnar_memory_reservation_init(&f->session.rels_reservation);
        wl_columnar_memory_reservation_init(&f->session.rel_hash_reservation);
    } else if (f->session.memory_governor) {
        wl_columnar_memory_reservation_init(&f->session.rels_reservation);
    }
    f->session.rels = calloc(count, sizeof(*f->session.rels));
    CHECK(f->session.rels);
    f->session.nrels = count; f->session.rel_cap = count;
    for (unsigned i = 0; i < count; ++i)
        if (!(hole && i == 1)) f->session.rels[i] = f->inputs[i];
    if (f->session.memory_governor) {
        CHECK(wl_columnar_memory_reserve_checked(
                wl_columnar_memory_governor_ref_get(f->session.memory_governor),
                count * sizeof(*f->session.rels), &f->session.rels_reservation)
            == WL_COLUMNAR_MEMORY_ADMISSION_OK);
    }
    if (built) CHECK(!session_rel_build_hash(&f->session));
    if (!f->session.memory_governor) return 0;
    uint64_t reserved = wl_columnar_memory_reserved(
        wl_columnar_memory_governor_ref_get(f->session.memory_governor));
    CHECK(reserved >= f->session.cleanup_reserved_bytes);
    return reserved - f->session.cleanup_reserved_bytes;
}

static void
registry_destroy(fixture_t *f)
{
    for (uint32_t i = 0; i < f->session.nrels; ++i) {
        col_rel_t *rel = f->session.rels[i];
        if (rel && rel != f->inputs[0] && rel != f->inputs[1]
            && rel != f->inputs[2]) CHECK(!col_rel_destroy_checked(rel));
    }
    free((void *)f->session.rels); f->session.rels = NULL;
    if (atomic_load_explicit(&f->session.rels_reservation.state,
        memory_order_acquire) == WL_COLUMNAR_MEMORY_RESERVATION_RESERVED)
        CHECK(wl_columnar_memory_rollback(&f->session.rels_reservation));
    session_rel_free_hash(&f->session);
    f->session.nrels = f->session.rel_cap = 0;
}

static int
host_publish(fixture_t *f, grant_t *grant)
{
    int rc = wl_columnar_eval_serial_framed_attempt_publish(f->ctx,
            grant->control, grant->id);
    grant->finish_status = wl_evaluation_control_finish(grant->control,
            &grant->owner, 0, 0);
    return rc;
}

static void
publish(fixture_t *f)
{
    grant_t *grant = grant_begin(f, 0);
    CHECK(!host_publish(f, grant) && !grant->finish_status);
}

static int
close_published(fixture_t *f, bool expected_committed)
{
    CHECK(f->ctx->phase == WL_COLUMNAR_EVAL_SERIAL_FRAMED_DONE);
    grant_t *grant = grant_begin(f, 0);
    int result = EINVAL; bool committed = !expected_committed;
    CHECK(!host_close(f, grant, &result, &committed));
    CHECK(!grant->finish_status && committed == expected_committed);
    f->frame = NULL; f->ctx = NULL;
    CHECK(!f->session.cleanup_active && !f->session.cleanup_pending
        && !f->session.cleanup_active_count &&
        !f->session.cleanup_reserved_bytes);
    return result;
}

static void
until_image(fixture_t *f, wl_columnar_session_hash_registry_phase_t phase)
{
    unsigned turns = 0;
    while (!(f->ctx->phase == WL_COLUMNAR_EVAL_SERIAL_FRAMED_IMAGE
        && f->ctx->publication.phase == phase)) {
        CHECK(++turns < 200000 &&
            f->ctx->phase != WL_COLUMNAR_EVAL_SERIAL_FRAMED_DONE);
        turn(f);
    }
}

static void
test_publication_shapes(void)
{
    const unsigned widths[] = {0, 1, 17, 129};
    wl_plan_op_t ops[] = {
        {.op = WL_PLAN_OP_VARIABLE, .relation_name = "a",
         .delta_mode = WL_DELTA_FORCE_FULL},
        {.op = WL_PLAN_OP_CONSOLIDATE}
    };
    wl_plan_relation_t plan = {.name = "output", .ops = ops, .op_count = 2};
    for (unsigned w = 0; w < 4; ++w)
        for (unsigned flags = 0; flags < 32; ++flags) {
            bool governed = flags & 1, built = flags & 2, hole = flags & 4;
            if (governed && (flags & 16)) continue;
            fixture_t f; fixture_init(&f, widths[w], flags & 8 ? 0 : 4,
                false, governed, 0);
            registry_prepare(&f, hole ? 3 : 1, hole, built,
                !governed && !(flags & 16));
            col_rel_t **old = f.session.rels;
            uint32_t old_count = f.session.nrels;
            begin(&f, &plan); run(&f); compare_raw(&f, &plan);
            col_rel_t *candidate = f.ctx->candidate;
            CHECK(candidate && !session_rel_hash_lookup(&f.session, "output"));
            publish(&f);
            until(&f, WL_COLUMNAR_EVAL_SERIAL_FRAMED_GATE_RELEASE);
            CHECK(f.ctx->committed && !f.ctx->candidate_owned &&
                !f.ctx->candidate);
            CHECK(session_rel_hash_lookup(&f.session, "output") == candidate);
            CHECK(f.session.nrels == old_count + !hole);
            CHECK(f.session.rels[hole ? 1 : old_count] == candidate);
            CHECK(f.ctx->child.identity == &f.ctx->child
                && f.ctx->child.source_registry == old
                && f.ctx->publication.image.expected_rels == old);
            CHECK(session_rel_hash_lookup(&f.session, "a") == f.inputs[0]);
            if (hole) CHECK(session_rel_hash_lookup(&f.session,
                    "c") == f.inputs[2]);
            until(&f, WL_COLUMNAR_EVAL_SERIAL_FRAMED_SPARE_PROOF);
            CHECK(!f.ctx->child.identity && !f.ctx->child_bound
                && f.ctx->publication.image.expected_rels == old);
            turn(&f); /* Post-ACK redirect; old storage remains until its own turn. */
            CHECK(f.ctx->phase == WL_COLUMNAR_EVAL_SERIAL_FRAMED_IMAGE
                && f.ctx->publication.image.expected_rels == old);
            grant_t *poor = grant_begin(&f, 383);
            CHECK(host_step(&f, poor,
                false) == WL_EVALUATION_CONTROL_WORK_LIMIT);
            CHECK(poor->finish_status == WL_EVALUATION_CONTROL_WORK_LIMIT
                && f.ctx->publication.image.expected_rels == old);
            run(&f);
            CHECK(f.ctx->publication.drained &&
                !f.ctx->publication.image.expected_rels);
            CHECK(session_rel_hash_lookup(&f.session, "output") == candidate);
            CHECK(!close_published(&f, true));
            if (!governed) {
                CHECK(f.session.rels_reservation.identity == ((flags & 16)
                    ? &f.session.rels_reservation : NULL));
                CHECK(f.session.rel_hash_reservation.identity == ((flags & 16)
                    ? &f.session.rel_hash_reservation : NULL));
            }
            registry_destroy(&f); fixture_destroy(&f);
        }
    /* Exact raw collision chains and a name that requires many byte turns. */
    fixture_t f; fixture_init(&f, 1, 4, true, true, 0);
    free(f.inputs[1]->name); f.inputs[1]->name = strdup("q");
    free(f.inputs[2]->name); f.inputs[2]->name = strdup("Q");
    CHECK(f.inputs[1]->name && f.inputs[2]->name);
    registry_prepare(&f, 3, false, true, false);
    char name[300]; memset(name, 'x', sizeof(name)-1); name[sizeof(name)-1] = 0;
    plan.name = name; begin(&f, &plan); run(&f); compare_raw(&f, &plan);
    col_rel_t *candidate = f.ctx->candidate;
    publish(&f); run(&f); CHECK(!close_published(&f, true));
    CHECK(session_rel_hash_lookup(&f.session, name) == candidate
        && session_rel_hash_lookup(&f.session, "a") == f.inputs[0]
        && session_rel_hash_lookup(&f.session, "q") == f.inputs[1]
        && session_rel_hash_lookup(&f.session, "Q") == f.inputs[2]);
    registry_destroy(&f); fixture_destroy(&f);
}

typedef struct {
    const void *identity;
    wl_columnar_memory_governor_t *governor;
    uint64_t bytes, replacement, owner, state;
    uint8_t transition;
} registry_token_snapshot_t;

static registry_token_snapshot_t
registry_token_snapshot(const wl_columnar_memory_reservation_t *token)
{
    return (registry_token_snapshot_t){token->identity, token->governor,
                                       token->bytes, token->replacement_bytes,
                                       atomic_load_explicit(&token->owner_bits,
                                           memory_order_acquire),
                                       atomic_load_explicit(&token->state,
                                           memory_order_acquire),
                                       token->transition_kind};
}

static void
registry_token_matches(const wl_columnar_memory_reservation_t *token,
    registry_token_snapshot_t saved)
{
    registry_token_snapshot_t now = registry_token_snapshot(token);
    CHECK(now.identity == saved.identity && now.governor == saved.governor
        && now.bytes == saved.bytes && now.replacement == saved.replacement
        && now.owner == saved.owner && now.state == saved.state
        && now.transition == saved.transition);
}

static fixture_t *registry_fault_fixture;
static unsigned registry_stop_move, registry_reserve_phase;
static bool registry_turnover, registry_reverse_refusal, registry_late_admit;
static bool registry_reserve_final_tail;
static wl_columnar_session_hash_registry_phase_t registry_stop_phase;

static void
registry_stop_original(wl_evaluation_control_t *control)
{
    if (registry_turnover) {
        fixture_t *f = registry_fault_fixture;
        CHECK(control == f->operation);
        CHECK(!wl_evaluation_control_finish(control, &f->owner, 0, 0));
        CHECK(!wl_evaluation_control_reset(control));
        CHECK(!wl_evaluation_control_begin(control, &f->owner));
        CHECK(wl_evaluation_control_active_attempt_id(control) != f->id);
    } else wl_evaluation_control_request_cancel(control);
}

static void
registry_checkpoint(wl_columnar_eval_serial_framed_attempt_t *ctx)
{
    if (!registry_fault_fixture || ctx != registry_fault_fixture->ctx) return;
    bool move = registry_stop_move && ctx->publication.phase ==
        WL_COLUMNAR_SESSION_HASH_REGISTRY_MOVE &&
        ctx->publication.move == registry_stop_move;
    bool admit = registry_late_admit && ctx->publication.phase ==
        WL_COLUMNAR_SESSION_HASH_REGISTRY_ALLOC_R &&
        ctx->publication.credit_rels;
    bool allocation = registry_stop_phase &&
        ctx->publication.phase == registry_stop_phase;
    if (!move && !admit && !allocation) return;
    registry_stop_move = 0; registry_late_admit = false;
    registry_stop_phase = WL_COLUMNAR_SESSION_HASH_REGISTRY_INERT;
    registry_stop_original(ctx->control);
}

static int
registry_refuse_reverse(wl_columnar_eval_serial_framed_attempt_t *ctx,
    unsigned index, bool reverse)
{
    (void)ctx; (void)index;
    if (reverse && registry_reverse_refusal) {
        registry_reverse_refusal = false; return EBUSY;
    }
    return 0;
}

static void
registry_reserve_checkpoint(wl_evaluation_control_t *control,
    wl_columnar_memory_reservation_t *token, unsigned phase)
{
    if (registry_fault_fixture && phase == registry_reserve_phase
        && token ==
        &registry_fault_fixture->ctx->publication.image.rels_reservation){
        registry_reserve_phase = 0;
        registry_stop_original(control);
    }
}

static void
registry_reserve_work_checkpoint(wl_evaluation_control_t *control,
    uint64_t work)
{
    (void)work;
    if (registry_fault_fixture && registry_reserve_final_tail
        && atomic_load_explicit(
            &registry_fault_fixture->ctx->publication.image.rels_reservation.
            state,
            memory_order_acquire) == WL_COLUMNAR_MEMORY_RESERVATION_RESERVED) {
        registry_reserve_final_tail = false;
        registry_stop_original(control);
    }
}

static void
registry_clear_hooks(void)
{
    registry_fault_fixture = NULL;
    wl_columnar_eval_serial_test_framed_checkpoint = NULL;
    wl_columnar_session_hash_test_registry_move = NULL;
    wl_columnar_memory_governor_test_checkpoint = NULL;
    wl_columnar_memory_governor_test_work_checkpoint = NULL;
    registry_reserve_final_tail = false;
    registry_stop_phase = WL_COLUMNAR_SESSION_HASH_REGISTRY_INERT;
    registry_stop_move = registry_reserve_phase = 0;
    registry_turnover = registry_reverse_refusal = registry_late_admit = false;
}

static void
test_publication_reverse(void)
{
    wl_plan_op_t ops[] = {
        {.op = WL_PLAN_OP_VARIABLE, .relation_name = "a",
         .delta_mode = WL_DELTA_FORCE_FULL},
        {.op = WL_PLAN_OP_CONSOLIDATE}
    };
    wl_plan_relation_t plan = {.name = "output", .ops = ops, .op_count = 2};
    for (unsigned move = 1; move <= 4; ++move)
        for (unsigned turnover = 0; turnover < 2; ++turnover) {
            fixture_t f; fixture_init(&f, 1, 4, false, true, 0);
            uint64_t baseline = registry_prepare(&f, 3, false, true, false);
            col_rel_t **old = f.session.rels;
            uint32_t *head = f.session.rel_hash_head,
                *next = f.session.rel_hash_next;
            registry_token_snapshot_t r =
                registry_token_snapshot(&f.session.rels_reservation);
            registry_token_snapshot_t h =
                registry_token_snapshot(&f.session.rel_hash_reservation);
            begin(&f, &plan); run(&f);
            registry_fault_fixture = &f; registry_stop_move = move;
            registry_turnover = turnover; registry_reverse_refusal = true;
            wl_columnar_eval_serial_test_framed_checkpoint =
                registry_checkpoint;
            wl_columnar_session_hash_test_registry_move =
                registry_refuse_reverse;
            publish(&f);
            until_image(&f, WL_COLUMNAR_SESSION_HASH_REGISTRY_REVERSE);
            int expected = turnover ? EINVAL : WL_EVALUATION_CONTROL_CANCELLED;
            CHECK(f.ctx->primary_result == expected);
            unsigned turns = 0;
            while (!f.ctx->cleanup_result) {
                CHECK(++turns < 10); turn(&f);
            }
            CHECK(f.ctx->cleanup_result == EBUSY && f.ctx->publication.identity
                && f.ctx->publication.image.rels &&
                f.ctx->primary_result == expected);
            registry_clear_hooks(); run(&f);
            CHECK(close_published(&f, false) == expected);
            CHECK(f.session.rels == old && f.session.rel_hash_head == head
                && f.session.rel_hash_next == next && f.session.nrels == 3);
            registry_token_matches(&f.session.rels_reservation, r);
            registry_token_matches(&f.session.rel_hash_reservation, h);
            CHECK(!session_rel_hash_lookup(&f.session, "output"));
            CHECK(wl_columnar_memory_reserved(
                    wl_columnar_memory_governor_ref_get(
                        f.session.memory_governor)) == baseline);
            if (turnover) {
                CHECK(!wl_evaluation_control_finish(f.operation, &f.owner, 0,
                    0));
                wl_evaluation_control_report_t report;
                CHECK(!wl_evaluation_control_report(f.operation,
                    &report) && !report.consumed);
            }
            registry_destroy(&f); fixture_destroy(&f);
        }
}

static void
test_publication_failures(void)
{
    wl_plan_op_t ops[] = {
        {.op = WL_PLAN_OP_VARIABLE, .relation_name = "a",
         .delta_mode = WL_DELTA_FORCE_FULL},
        {.op = WL_PLAN_OP_CONSOLIDATE}
    };
    wl_plan_relation_t plan = {.name = "output", .ops = ops, .op_count = 2};
    /* Discover the reached allocation sites until the first complete attempt. */
    for (int ordinal = 0; ; ++ordinal) {
        fixture_t f; fixture_init(&f, 1, 4, false, true, 0);
        uint64_t baseline = registry_prepare(&f, 1, false, false, false);
        begin(&f, &plan); run(&f);
        wl_columnar_session_hash_test_registry_allocation = ordinal;
        publish(&f); run(&f);
        wl_columnar_session_hash_test_registry_allocation = -1;
        bool committed = f.ctx->committed;
        CHECK(close_published(&f, committed) == (committed ? 0 : ENOMEM));
        if (!committed) CHECK(wl_columnar_memory_reserved(
                    wl_columnar_memory_governor_ref_get(
                        f.session.memory_governor)) == baseline);
        registry_destroy(&f); fixture_destroy(&f);
        if (committed) {
            CHECK(ordinal == 4); break;
        }
    }
    const wl_columnar_session_hash_registry_phase_t phases[] = {
        WL_COLUMNAR_SESSION_HASH_REGISTRY_ADMIT_R,
        WL_COLUMNAR_SESSION_HASH_REGISTRY_ADMIT_E,
        WL_COLUMNAR_SESSION_HASH_REGISTRY_ADMIT_H
    };
    for (unsigned i = 0; i < 3; ++i) {
        fixture_t f; fixture_init(&f, 1, 4, false, true, 0);
        uint64_t baseline = registry_prepare(&f, 1, false, false, false);
        begin(&f, &plan); run(&f); publish(&f); until_image(&f, phases[i]);
        wl_columnar_memory_governor_t *g =
            wl_columnar_memory_governor_ref_get(f.session.memory_governor);
        uint64_t available = atomic_load_explicit(&g->usable_bytes,
                memory_order_acquire) - wl_columnar_memory_reserved(g);
        wl_columnar_memory_reservation_t peer;
        wl_columnar_memory_reservation_init(&peer);
        CHECK(wl_columnar_memory_reserve_checked(g, available, &peer)
            == WL_COLUMNAR_MEMORY_ADMISSION_OK);
        run(&f); CHECK(close_published(&f, false) == ENOSPC);
        CHECK(f.session.memory_budget_denied &&
            wl_columnar_memory_rollback(&peer));
        CHECK(wl_columnar_memory_reserved(g) == baseline);
        registry_destroy(&f); fixture_destroy(&f);
    }
    const unsigned hooks[] = {WL_COLUMNAR_MEMORY_GOVERNOR_CLAIMED,
                              WL_COLUMNAR_MEMORY_GOVERNOR_ADMITTED,
                              WL_COLUMNAR_MEMORY_GOVERNOR_RESERVED};
    for (unsigned i = 0; i < 5; ++i)
        for (unsigned turnover = 0; turnover < 2; ++turnover) {
            fixture_t f; fixture_init(&f, 1, 4, false, true, 0);
            uint64_t baseline = registry_prepare(&f, 1, false, false, false);
            begin(&f, &plan); run(&f); publish(&f);
            until_image(&f, WL_COLUMNAR_SESSION_HASH_REGISTRY_ADMIT_R);
            registry_fault_fixture = &f; registry_turnover = turnover;
            if (i < 3) {
                registry_reserve_phase = hooks[i];
                wl_columnar_memory_governor_test_checkpoint =
                    registry_reserve_checkpoint;
            } else if (i == 3) {
                registry_reserve_final_tail = true;
                wl_columnar_memory_governor_test_work_checkpoint =
                    registry_reserve_work_checkpoint;
            } else {
                registry_late_admit = true;
                wl_columnar_eval_serial_test_framed_checkpoint =
                    registry_checkpoint;
            }
            turn(&f);
            CHECK(f.ctx->publication.phase ==
                WL_COLUMNAR_SESSION_HASH_REGISTRY_REVERSE);
            CHECK(f.ctx->publication.credit_rels == (i == 4));
            registry_clear_hooks(); run(&f);
            CHECK(close_published(&f,
                false) ==
                (turnover ? EINVAL : WL_EVALUATION_CONTROL_CANCELLED));
            CHECK(wl_columnar_memory_reserved(
                    wl_columnar_memory_governor_ref_get(
                        f.session.memory_governor)) == baseline);
            if (turnover) {
                CHECK(!wl_evaluation_control_finish(f.operation, &f.owner, 0,
                    0));
                wl_evaluation_control_report_t report;
                CHECK(!wl_evaluation_control_report(f.operation,
                    &report) && !report.consumed);
            }
            registry_destroy(&f); fixture_destroy(&f);
        }
    const wl_columnar_session_hash_registry_phase_t after_allocations[] = {
        WL_COLUMNAR_SESSION_HASH_REGISTRY_ADMIT_E,
        WL_COLUMNAR_SESSION_HASH_REGISTRY_ADMIT_H,
        WL_COLUMNAR_SESSION_HASH_REGISTRY_ALLOC_NEXT,
        WL_COLUMNAR_SESSION_HASH_REGISTRY_ZERO_R
    };
    for (unsigned i = 0; i < 4; ++i) {
        fixture_t f; fixture_init(&f, 1, 4, false, true, 0);
        uint64_t baseline = registry_prepare(&f, 1, false, false, false);
        begin(&f, &plan); run(&f);
        registry_fault_fixture = &f; registry_stop_phase = after_allocations[i];
        wl_columnar_eval_serial_test_framed_checkpoint = registry_checkpoint;
        publish(&f); until_image(&f, WL_COLUMNAR_SESSION_HASH_REGISTRY_REVERSE);
        CHECK(f.ctx->publication.image.rels);
        if (i > 0) CHECK(f.ctx->publication.image.expected_rel_contents);
        if (i > 1) CHECK(f.ctx->publication.image.hash_head);
        if (i > 2) CHECK(f.ctx->publication.image.hash_next);
        registry_clear_hooks(); run(&f);
        CHECK(close_published(&f, false) == WL_EVALUATION_CONTROL_CANCELLED);
        CHECK(wl_columnar_memory_reserved(wl_columnar_memory_governor_ref_get(
                f.session.memory_governor)) == baseline);
        registry_destroy(&f); fixture_destroy(&f);
    }
    /* Original all-zero destinations remain unsupported with new governor credit. */
    {
        fixture_t f; fixture_init(&f, 1, 4, false, true, 0);
        registry_prepare(&f, 1, false, false, true);
        registry_token_snapshot_t saved =
            registry_token_snapshot(&f.session.rel_hash_reservation);
        CHECK(!saved.identity);
        begin(&f, &plan); run(&f); publish(&f);
        CHECK(!f.ctx->publication.identity && f.ctx->primary_result == ENOTSUP);
        run(&f); CHECK(close_published(&f, false) == ENOTSUP);
        registry_token_matches(&f.session.rel_hash_reservation, saved);
        registry_destroy(&f); fixture_destroy(&f);
    }
    /* The genuine A result can have an empty private name; publication
     * enforces the raw registry's stricter nonempty head-name contract. */
    plan.name = "";
    for (unsigned governed = 0; governed < 2; ++governed) {
        fixture_t f; fixture_init(&f, 1, 4, false, governed, 0);
        registry_prepare(&f, 1, false, true, !governed);
        registry_token_snapshot_t r =
            registry_token_snapshot(&f.session.rels_reservation);
        registry_token_snapshot_t h =
            registry_token_snapshot(&f.session.rel_hash_reservation);
        col_rel_t **old = f.session.rels;
        begin(&f, &plan); run(&f);
        CHECK(f.ctx->phase == WL_COLUMNAR_EVAL_SERIAL_FRAMED_READY
            && f.ctx->candidate && !f.ctx->candidate->name[0]);
        publish(&f);
        CHECK(!f.ctx->publication.identity && !f.ctx->publication.image.rels
            && !f.ctx->publication.image.rels_reservation.identity
            && !f.ctx->publication.image.hash_reservation.identity
            && f.ctx->primary_result == EINVAL);
        registry_token_matches(&f.session.rels_reservation, r);
        registry_token_matches(&f.session.rel_hash_reservation, h);
        run(&f); CHECK(close_published(&f, false) == EINVAL);
        CHECK(f.session.rels == old && f.session.nrels == 1);
        registry_token_matches(&f.session.rels_reservation, r);
        registry_token_matches(&f.session.rel_hash_reservation, h);
        registry_destroy(&f); fixture_destroy(&f);
    }
    plan.name = "output";
    for (unsigned governed = 0; governed < 2; ++governed) {
        fixture_t f; fixture_init(&f, 1, 4, false, governed, 0);
        registry_prepare(&f, 1, false, true, false);
        /* A real released token, without fabricated state or live-token copy. */
        wl_columnar_memory_governor_ref_t *temporary = NULL;
        if (governed) {
            session_rel_free_hash(&f.session);
            CHECK(atomic_load_explicit(&f.session.rel_hash_reservation.state,
                memory_order_seq_cst)
                == WL_COLUMNAR_MEMORY_RESERVATION_EMPTY);
            CHECK(wl_columnar_memory_reserve_checked(
                    wl_columnar_memory_governor_ref_get(
                        f.session.memory_governor),
                    1, &f.session.rel_hash_reservation)
                == WL_COLUMNAR_MEMORY_ADMISSION_OK);
            CHECK(wl_columnar_memory_rollback(&f.session.rel_hash_reservation));
        }else {
            wl_columnar_memory_resolution_t resolution = {
                .budget_bytes = 1024, .usable_bytes = 1024,
                .mode = WL_COLUMNAR_MEMORY_MODE_ENFORCING,
                .source = WL_COLUMNAR_MEMORY_SOURCE_ENV,
                .status = WL_COLUMNAR_MEMORY_OK
            };
            temporary = wl_columnar_memory_governor_ref_create(&resolution);
            CHECK(temporary && wl_columnar_memory_reserve_checked(
                    wl_columnar_memory_governor_ref_get(temporary), 1,
                    &f.session.rel_hash_reservation) ==
                WL_COLUMNAR_MEMORY_ADMISSION_OK);
            CHECK(wl_columnar_memory_rollback(&f.session.rel_hash_reservation));
        }
        registry_token_snapshot_t saved =
            registry_token_snapshot(&f.session.rel_hash_reservation);
        col_rel_t **old = f.session.rels;
        begin(&f, &plan); run(&f); publish(&f);
        CHECK(!f.ctx->publication.identity && f.ctx->primary_result == ENOTSUP);
        registry_token_matches(&f.session.rel_hash_reservation, saved);
        run(&f); CHECK(close_published(&f, false) == ENOTSUP);
        CHECK(f.session.rels == old);
        registry_token_matches(&f.session.rel_hash_reservation, saved);
        registry_destroy(&f); fixture_destroy(&f);
        if (temporary) wl_columnar_memory_governor_ref_release(temporary);
    }
}

/* Actual created session and actual generated relation plan. No preserved
 * body substitution, fabricated READY state, or test-only backend bypass. */
typedef struct {
    wirelog_program_t *program;
    wl_plan_t *plan;
    wl_col_session_t *session;
    const wl_plan_relation_t *relation;
    const wl_plan_stratum_t *stratum;
    wl_evaluation_control_t *operation;
    wl_columnar_memory_governor_ref_t *governor;
    uint64_t id, operation_identity;
    grant_t grants[3];
    wl_columnar_eval_serial_framed_host_request_t previous;
    wl_columnar_eval_serial_framed_host_reply_t reply;
    int protocol;
    unsigned next, calls, witnesses;
    bool initializer_turn;
    wl_columnar_eval_stack_prepared_init_action_outcome_t initializer_outcome;
} entry_fixture_t;

typedef struct {
    const char *name;
    const int64_t *rows;
    uint32_t count, width;
} entry_input_t;

static void
entry_init_inputs(entry_fixture_t *f, const char *source,
    const entry_input_t *inputs, uint32_t input_count, uint64_t limit)
{
    memset(f, 0, sizeof(*f));
    wirelog_error_t error;
    f->program = wirelog_parse_string(source, &error); CHECK(f->program);
    CHECK(!wl_plan_from_program(f->program, &f->plan));
    for (uint32_t s = 0; s < f->plan->stratum_count; ++s)
        for (uint32_t r = 0; r < f->plan->strata[s].relation_count; ++r)
            if (!strcmp(f->plan->strata[s].relations[r].name, "output")) {
                f->stratum = &f->plan->strata[s];
                f->relation = &f->stratum->relations[r];
            }
    CHECK(f->relation && !f->stratum->is_recursive);
    CHECK(!wl_evaluation_control_create(limit, &f->operation));
    wl_columnar_memory_resolution_t resolution = {
        .budget_bytes = UINT64_C(512) << 20,
            .usable_bytes = UINT64_C(512) << 20,
            .mode = WL_COLUMNAR_MEMORY_MODE_ENFORCING,
            .source = WL_COLUMNAR_MEMORY_SOURCE_ENV,
            .status = WL_COLUMNAR_MEMORY_OK
    };
    wl_columnar_memory_governor_ref_t *governor =
        wl_columnar_memory_governor_ref_create(&resolution); CHECK(governor);
    wl_session_options_t options; wl_session_options_init(&options);
    options.evaluation_control = f->operation;
    options.memory_governor = governor;
    wl_session_t *base = NULL;
    CHECK(!wl_session_create_with_options(wl_backend_columnar(), f->plan, 1,
        &options, &base));
    f->governor = governor;
    f->session = (wl_col_session_t *)base;
    /* The session reads WIRELOG_JOIN_BATCH_BYTES and _STRICT at creation,
     * and the framed bootstrap refuses the knob (e3580a61); these fixtures
     * exercise the entry itself.  test_entry_refuses_join_batch_knob pins
     * the refusal. */
    f->session->join_batch_bytes = 0;
    f->session->join_batch_strict = false;
    CHECK(!session_find_rel(f->session, "output"));
    for (uint32_t i = 0; i < input_count; ++i) {
        CHECK(inputs[i].name && (inputs[i].rows || !inputs[i].count));
        if (inputs[i].count)
            CHECK(!wl_session_insert(base, inputs[i].name, inputs[i].rows,
                inputs[i].count, inputs[i].width));
    }
    /* Non-owner bookkeeping probes make a misplaced heads clear or frontier
     * reset observable. No engine phase, READY state or token is fabricated. */
    f->session->eval_stratum_heads_final = true;
    if (!f->session->progress.entries)
        CHECK(!wl_frontier_progress_init(&f->session->progress, 1,
            f->plan->stratum_count));
    wl_frontier_progress_record(&f->session->progress, 0, 0,
        f->session->outer_epoch, 7);
    CHECK(!wl_evaluation_control_begin(f->operation,
        base->operation_admission));
    f->id = wl_evaluation_control_active_attempt_id(f->operation);
    f->operation_identity = f->id + 1000;
    for (unsigned i = 0; i < 3; ++i)
        f->grants[i].control = control_new(0, &f->grants[i].owner);
}

static void
entry_init(entry_fixture_t *f, const char *source, const int64_t *rows,
    uint32_t count, uint32_t width, uint64_t limit)
{
    const entry_input_t input = {"input", rows, count, width};
    entry_init_inputs(f, source, &input, 1, limit);
}

static wl_columnar_eval_serial_framed_attempt_t *
entry_context(entry_fixture_t *f)
{
    if (!f->session->cleanup_active) return NULL;
    if (wl_columnar_eval_stack_frame_mutation_blocked(
            f->session->cleanup_active))
        return NULL;
    wl_columnar_eval_serial_framed_attempt_t *ctx = NULL;
    CHECK(!wl_columnar_eval_stack_framed_context(f->session->cleanup_active,
        f->session, &ctx));
    CHECK(ctx->identity == ctx);
    return ctx;
}

static grant_t *
entry_grant(entry_fixture_t *f, uint64_t limit)
{
    wl_columnar_eval_serial_framed_attempt_t *ctx = entry_context(f);
    for (unsigned i = 0; i < 3; ++i) {
        grant_t *grant = &f->grants[f->next]; f->next = (f->next + 1) % 3;
        if ((ctx && ctx->pending_funding == grant->control)
            || (f->previous.previous_valid &&
            f->previous.previous_funding == grant->control)) continue;
        CHECK(!wl_evaluation_control_reset(grant->control));
        CHECK(!wl_evaluation_control_configure(grant->control, limit));
        CHECK(!wl_evaluation_control_begin(grant->control, &grant->owner));
        grant->id = wl_evaluation_control_active_attempt_id(grant->control);
        return grant;
    }
    CHECK(false); return NULL;
}

/* This is the actual host suffix used for the source certificate. All protocol
 * storage, queue dispatch and diagnostics are outside this function's return. */
static int
entry_host(entry_fixture_t *f,
    const wl_columnar_eval_serial_framed_host_request_t *request,
    grant_t *grant)
{
    int rc;
    if (f->initializer_turn && wl_columnar_eval_stack_auto_initializer_pending(
            f->session->cleanup_active))
        rc = wl_columnar_eval_stack_auto_initializer_action_owned(f->session,
                f->session->cleanup_active, request, grant->control, grant->id,
                &f->initializer_outcome);
    else rc = wl_columnar_eval_serial_framed_relation(f->relation, f->session,
                false, request);
    (void)wl_evaluation_control_finish(grant->control,
        &grant->owner, 0, 0);
    return rc;
}

static int
entry_witness_job(entry_fixture_t *f,
    const wl_columnar_eval_serial_framed_host_request_t *request,
    grant_t *grant)
{
    (void)request; (void)grant;
    CHECK(f->calls == f->witnesses + 1);
    ++f->witnesses;
    return 0;
}

static int
entry_turn_action(entry_fixture_t *f,
    wl_columnar_eval_serial_framed_host_action_t action, uint64_t limit)
{
    wl_columnar_eval_stack_cleanup_frame_t *initializer_frame =
        f->session->cleanup_active;
    f->initializer_turn = action != WL_COLUMNAR_EVAL_SERIAL_FRAMED_STATUS
        && wl_columnar_eval_stack_auto_initializer_pending(initializer_frame);
    f->initializer_outcome =
        (wl_columnar_eval_stack_prepared_init_action_outcome_t){0};
    wl_columnar_eval_stack_prepared_init_view_t initializer_view;
    if (f->initializer_turn)
        CHECK(!wl_columnar_eval_stack_auto_initializer_inspect(
                initializer_frame,
                f->session, &initializer_view));
    wl_columnar_eval_serial_framed_attempt_t *ctx = entry_context(f);
    bool consume = action != WL_COLUMNAR_EVAL_SERIAL_FRAMED_STATUS
        && ((ctx && ctx->phase ==
        WL_COLUMNAR_EVAL_SERIAL_FRAMED_PENDING)
        || (!ctx && f->previous.previous_valid
        && f->previous.previous_kind ==
        WL_COLUMNAR_EVAL_SERIAL_FRAMED_REPLY_BOOTSTRAP_RECEIPT));
    /* Manual host provides a genuine finite packet grant for initialization;
     * ordinary legacy turns retain their existing caller-selected limits. */
    grant_t *grant = entry_grant(f,
            f->initializer_turn && !limit ? 256 : limit);
    wl_columnar_eval_serial_framed_host_request_t request = f->previous;
    request.funding = grant->control; request.funding_id = grant->id;
    request.operation = f->operation; request.operation_id = f->id;
    request.operation_identity = f->operation_identity;
    request.action = action;
    request.reply = &f->reply;
    if (f->initializer_turn) request.receipt_key = initializer_view.key;
    /* entry_host itself is the queued action callback. Protocol storage and
     * the next job's dispatch occur in this external driver AFTER that actual
     * callback returns; no enclosing action-job wrapper extends its suffix. */
    struct {
        int (*run)(entry_fixture_t *,
            const wl_columnar_eval_serial_framed_host_request_t *, grant_t *);
        const wl_columnar_eval_serial_framed_host_request_t *request;
        grant_t *grant;
    } queue[] = {{entry_host, &request, grant},
                 {entry_witness_job, NULL, NULL}};
    ++f->calls;
    for (unsigned i = 0; i < 2; ++i) {
        int protocol = queue[i].run(f, queue[i].request, queue[i].grant);
        if (!i) f->protocol = protocol;
        else CHECK(!protocol);
    }
    CHECK(f->calls == f->witnesses);
    wl_evaluation_control_report_t report;
    CHECK(!wl_evaluation_control_report(grant->control, &report)
        && report.attempt_id == grant->id && !report.cleanup_status
        && (!report.execution_status || report.execution_status == EOVERFLOW)
        && !wl_evaluation_control_active_attempt_id(grant->control));
    if (f->initializer_turn) {
        if (f->initializer_outcome.performed) {
            CHECK(f->initializer_outcome.needs_ack && report.consumed == 256);
            CHECK(!wl_columnar_eval_stack_auto_initializer_action_ack_owned(
                    f->session, initializer_frame, &request, grant->control,
                    grant->id));
            if (f->initializer_outcome.launch_consumed)
                f->previous.previous_valid = false;
        }
        /* PREPARED_MORE preserves the initial launch across every staged
         * action and its matching completed grant/report ACK. */
        CHECK(f->reply.kind ==
            WL_COLUMNAR_EVAL_SERIAL_FRAMED_REPLY_PREPARED_MORE);
        return f->protocol;
    }
    if (action != WL_COLUMNAR_EVAL_SERIAL_FRAMED_STATUS
        && f->reply.kind != WL_COLUMNAR_EVAL_SERIAL_FRAMED_REPLY_PREPARED_MORE
        && f->reply.kind != WL_COLUMNAR_EVAL_SERIAL_FRAMED_REPLY_REJECTED
        && (!consume || !f->protocol)) {
        f->previous.previous_valid = !consume
            && (f->reply.kind == WL_COLUMNAR_EVAL_SERIAL_FRAMED_REPLY_MORE
            || f->reply.kind ==
            WL_COLUMNAR_EVAL_SERIAL_FRAMED_REPLY_BOOTSTRAP_RECEIPT);
        f->previous.previous_kind = f->reply.kind;
        f->previous.previous_protocol = f->protocol;
        f->previous.previous_funding = grant->control;
        f->previous.previous_funding_id = grant->id;
    }
    return f->protocol;
}

static int
entry_turn(entry_fixture_t *f, bool status, uint64_t limit)
{
    return entry_turn_action(f, status
        ? WL_COLUMNAR_EVAL_SERIAL_FRAMED_STATUS
        : WL_COLUMNAR_EVAL_SERIAL_FRAMED_ADVANCE, limit);
}

static int
entry_receipt_turn_limit(entry_fixture_t *f,
    wl_columnar_eval_serial_framed_host_action_t action,
    const wl_columnar_eval_cleanup_receipt_key_t *key, uint64_t limit,
    uint64_t *consumed)
{
    grant_t *grant = entry_grant(f, limit);
    wl_columnar_eval_serial_framed_host_request_t request = {0};
    request.funding = grant->control;
    request.funding_id = grant->id;
    request.operation = f->operation;
    request.operation_id = f->id;
    request.operation_identity = f->operation_identity;
    request.action = action;
    request.receipt_key = *key;
    request.reply = &f->reply;
    int rc = entry_host(f, &request, grant);
    if (consumed) {
        wl_evaluation_control_report_t report;
        CHECK(!wl_evaluation_control_report(grant->control, &report)
            && report.attempt_id == grant->id);
        *consumed = report.consumed;
    }
    return rc;
}

static int
entry_receipt_turn(entry_fixture_t *f,
    wl_columnar_eval_serial_framed_host_action_t action,
    const wl_columnar_eval_cleanup_receipt_key_t *key)
{
    return entry_receipt_turn_limit(f, action, key, 0, NULL);
}

static void
entry_complete(entry_fixture_t *f)
{
    unsigned turns = 0;
    while (f->reply.kind != WL_COLUMNAR_EVAL_SERIAL_FRAMED_REPLY_TERMINAL) {
        CHECK(++turns < 200000);
        int protocol = entry_turn(f, false, 0);
        if (f->reply.kind == WL_COLUMNAR_EVAL_SERIAL_FRAMED_REPLY_PREPARED_MORE)
            continue;
        if (protocol) {
            /* A child error is consumed through its genuine pending receipt;
             * it is not the final semantic outcome of this relation. */
            wl_columnar_eval_serial_framed_attempt_t *ctx = entry_context(f);
            CHECK(f->previous.previous_valid
                && f->previous.previous_protocol == protocol
                && f->previous.previous_kind == f->reply.kind
                && ((ctx && ctx->phase ==
                WL_COLUMNAR_EVAL_SERIAL_FRAMED_PENDING
                && ctx->pending_funding == f->previous.previous_funding
                && ctx->pending_funding_id == f->previous.previous_funding_id)
                || (!ctx && f->reply.kind ==
                WL_COLUMNAR_EVAL_SERIAL_FRAMED_REPLY_BOOTSTRAP_RECEIPT)));
        }
    }
    CHECK(!f->session->cleanup_active && !f->session->cleanup_pending
        && !f->session->cleanup_reserved_bytes);
    if (f->reply.cleanup_receipt_key.receipt_id) {
        wl_columnar_eval_cleanup_receipt_t receipt;
        CHECK(!wl_columnar_eval_stack_cleanup_receipt_read(f->session,
            &f->reply.cleanup_receipt_key, &receipt));
        CHECK(receipt.state == WL_COLUMNAR_EVAL_CLEANUP_RECEIPT_FREED);
        CHECK(!wl_columnar_eval_stack_cleanup_receipt_ack(f->session,
            &f->reply.cleanup_receipt_key));
    }
}

static void
entry_finish_original(entry_fixture_t *f)
{
    int result = f->reply.execution_result;
    bool stopped = result == WL_EVALUATION_CONTROL_CANCELLED
        || result == WL_EVALUATION_CONTROL_WORK_LIMIT;
    /* A zero execution status cannot manufacture an engine stop at finish. */
    CHECK(wl_evaluation_control_finish(f->operation,
        f->session->base.operation_admission, stopped ? 0 : result, 0)
        == result);
    wl_evaluation_control_report_t report;
    CHECK(!wl_evaluation_control_report(f->operation, &report)
        && report.attempt_id == f->id && report.result == result
        && !report.cleanup_status
        && report.execution_status == (stopped ? 0 : result)
        && report.stop_reason ==
        (stopped ? result : WL_EVALUATION_CONTROL_NONE));
}

static void
entry_destroy(entry_fixture_t *f)
{
    CHECK(!f->session->cleanup_active && !f->session->cleanup_pending);
    if (wl_evaluation_control_active_attempt_id(f->operation) == f->id)
        entry_finish_original(f);
    for (unsigned i = 0; i < 3; ++i) {
        CHECK(!wl_evaluation_control_active_attempt_id(f->grants[i].control));
        CHECK(!wl_evaluation_control_detach(f->grants[i].control,
            &f->grants[i].owner));
        wl_evaluation_control_release(f->grants[i].control);
    }
    CHECK(f->session->memory_governor);
    wl_session_destroy(&f->session->base);
    wl_evaluation_control_release(f->operation);
    wl_plan_free(f->plan); wirelog_program_free(f->program);
    if (f->governor) {
        CHECK(!wl_columnar_memory_reserved(
                wl_columnar_memory_governor_ref_get(f->governor)));
        wl_columnar_memory_governor_ref_release(f->governor);
    }
}

static void
entry_compare_inputs(entry_fixture_t *f, const char *source,
    const entry_input_t *inputs, uint32_t input_count)
{
    wirelog_error_t error;
    wirelog_program_t *program = wirelog_parse_string(source, &error);
    CHECK(program);
    wl_plan_t *plan = NULL; CHECK(!wl_plan_from_program(program, &plan));
    wl_session_t *base = NULL;
    CHECK(!wl_session_create(wl_backend_columnar(), plan, 1, &base));
    for (uint32_t i = 0; i < input_count; ++i)
        if (inputs[i].count)
            CHECK(!wl_session_insert(base, inputs[i].name, inputs[i].rows,
                inputs[i].count, inputs[i].width));
    const wl_plan_relation_t *rp = NULL;
    for (uint32_t s = 0; s < plan->stratum_count; ++s)
        for (uint32_t r = 0; r < plan->strata[s].relation_count; ++r)
            if (!strcmp(plan->strata[s].relations[r].name, "output"))
                rp = &plan->strata[s].relations[r];
    CHECK(rp);
    CHECK(!wl_columnar_eval_serial_framed_relation(rp,
        (wl_col_session_t *)base, false, NULL));
    const col_rel_t *a = session_rel_hash_lookup(f->session, "output");
    const col_rel_t *b = session_find_rel((wl_col_session_t *)base, "output");
    CHECK(a && b && !strcmp(a->name, "output") && a->nrows == b->nrows
        && a->ncols == b->ncols && !a->timestamps && !b->timestamps
        && a->declared_ncols == b->declared_ncols
        && a->has_graph_column == b->has_graph_column
        && a->graph_col_idx == b->graph_col_idx);
    CHECK(a->sorted_nrows == a->nrows && a->run_count == (a->nrows != 0));
    for (uint32_t c = 0; c < a->ncols; ++c) {
        CHECK(!strcmp(a->col_names[c], b->col_names[c]));
        CHECK(a->column_types && b->column_types
            && a->column_types[c] == b->column_types[c]);
        for (uint32_t r = 0; r < a->nrows; ++r)
            CHECK(a->columns[c][r] == b->columns[c][r]);
    }
    wl_session_destroy(base); wl_plan_free(plan); wirelog_program_free(program);
}

static void
entry_compare(entry_fixture_t *f, const char *source, const int64_t *rows,
    uint32_t count, uint32_t width)
{
    const entry_input_t input = {"input", rows, count, width};
    entry_compare_inputs(f, source, &input, 1);
}

static bool
program_append(char *buffer, size_t capacity, size_t *used,
    const char *format, ...)
{
    if (*used >= capacity) return false;
    size_t remaining = capacity - *used;
    va_list args;
    va_start(args, format);
    int written = vsnprintf(buffer + *used, remaining, format, args);
    va_end(args);
    if (written < 0 || (size_t)written >= remaining) return false;
    *used += (size_t)written;
    return true;
}

static void
test_program_append_bounds(void)
{
    struct { char before; char text[4]; char after; } buffer = {'L', {0}, 'R'};
    size_t used = 0;
    CHECK(program_append(buffer.text, sizeof(buffer.text), &used, "%s", "")
        && !used && !buffer.text[0]);
    CHECK(program_append(buffer.text, sizeof(buffer.text), &used, "%s", "abc")
        && used == 3 && !strcmp(buffer.text, "abc"));
    CHECK(!program_append(buffer.text, sizeof(buffer.text), &used, "%s", "x")
        && used == 3);
    used = 0;
    CHECK(!program_append(buffer.text, sizeof(buffer.text), &used, "%s", "abcd")
        && !used && buffer.before == 'L' && buffer.after == 'R');
    used = sizeof(buffer.text);
    CHECK(!program_append(buffer.text, sizeof(buffer.text), &used, "%s", "x")
        && used == sizeof(buffer.text));
    used = 0;
    CHECK(!program_append(buffer.text, 0, &used, "%s", "x") && !used);
    used = SIZE_MAX;
    CHECK(!program_append(buffer.text, sizeof(buffer.text), &used, "%s", "x")
        && used == SIZE_MAX && buffer.before == 'L' && buffer.after == 'R');
}

static char *
entry_program(unsigned width, bool floating)
{
    char *source = calloc(1, 32768); CHECK(source);
    size_t offset = 0;
    for (unsigned declaration = 0; declaration < 2; ++declaration) {
        CHECK(program_append(source, 32768, &offset, ".decl %s(",
            declaration ? "output" : "input"));
        for (unsigned c = 0; c < width; ++c)
            CHECK(program_append(source, 32768, &offset, "%sc%u:%s",
                c ? "," : "", c,
                floating ? "float" : "int64"));
        CHECK(program_append(source, 32768, &offset, ")\n"));
    }
    CHECK(program_append(source, 32768, &offset, "output("));
    for (unsigned c = 0; c < width; ++c)
        CHECK(program_append(source, 32768, &offset, "%sx%u", c ? "," : "", c));
    CHECK(program_append(source, 32768, &offset, ") :- input("));
    for (unsigned c = 0; c < width; ++c)
        CHECK(program_append(source, 32768, &offset, "%sx%u", c ? "," : "", c));
    CHECK(program_append(source, 32768, &offset, ").\n"));
    CHECK(offset < 32768); return source;
}

static void
entry_parent_observation(entry_fixture_t *f, uint64_t out[64])
{
    wl_columnar_eval_serial_framed_attempt_t *ctx = entry_context(f);
    if (!ctx) return;
    unsigned n = 0;
#define OBSERVE(x) (out[n++] = (uint64_t)(x))
#define ADDRESS(x) OBSERVE((uintptr_t)(x))
    ADDRESS(ctx); OBSERVE(ctx->phase); OBSERVE(ctx->pending_action);
    ADDRESS(ctx->pending_funding); OBSERVE(ctx->pending_funding_id);
    ADDRESS(ctx->child.identity); OBSERVE(ctx->child.phase);
    OBSERVE(ctx->child.cursor); OBSERVE(ctx->child.completed);
    ADDRESS(ctx->candidate); OBSERVE(ctx->candidate_owned);
    OBSERVE(ctx->row); OBSERVE(ctx->cursor); OBSERVE(ctx->name_byte);
    OBSERVE(ctx->primary_result); OBSERVE(ctx->cleanup_result);
    OBSERVE(ctx->committed); OBSERVE(ctx->child_bound);
    OBSERVE(ctx->gate_owned);
    OBSERVE(ctx->source_initialized); OBSERVE(ctx->batch_initialized);
    ADDRESS(ctx->input.rel); OBSERVE(ctx->input.owned);
    ADDRESS(ctx->publication.identity); OBSERVE(ctx->publication.phase);
    OBSERVE(ctx->publication.committed); OBSERVE(ctx->publication.drained);
    OBSERVE(ctx->publication.cursor); OBSERVE(ctx->publication.move);
    ADDRESS(ctx->publication.image.rels);
    ADDRESS(ctx->publication.image.expected_rel_contents);
    ADDRESS(ctx->publication.image.hash_head);
    ADDRESS(ctx->publication.image.hash_next);
    ADDRESS(ctx->publication.reverse_source);
    ADDRESS(ctx->publication.reverse_destination);
    for (unsigned i = 0; i < 4; ++i) OBSERVE(ctx->publication.journal[i]);
#undef ADDRESS
#undef OBSERVE
    CHECK(n <= 64);
}

static void
entry_outer_guards(entry_fixture_t *f)
{
    uint64_t before = wl_test_evaluation_guard_state(f->session);
    uint64_t parent_before[64] = {0}, parent_after[64] = {0};
    entry_parent_observation(f, parent_before);
    CHECK(!f->session->controlled_step);
    CHECK(wl_session_step(&f->session->base) == EBUSY);
    CHECK(!f->session->controlled_step);
    int null_snapshot = f->session->cleanup_active ||
        f->session->cleanup_pending
        ? EBUSY : EINVAL;
    CHECK(wl_session_snapshot(&f->session->base, NULL, NULL) == null_snapshot);
    CHECK(f->session->base.backend->session_step(&f->session->base) == EBUSY);
    CHECK(f->session->base.backend->session_snapshot(&f->session->base,
        NULL, NULL) == null_snapshot);
    CHECK(col_eval_stratum(f->stratum, f->session, 0) == ENOTSUP);
    CHECK(col_eval_stratum_tdd(f->stratum, f->session, 0) == ENOTSUP);
    CHECK(col_eval_stratum_multiworker(f->stratum, f->session, 0,
        f->session, 1) == ENOTSUP);
    CHECK(wl_columnar_eval_serial_framed_relation(f->relation, f->session,
        false, NULL) == ENOTSUP);
    CHECK(wl_test_evaluation_guard_state(f->session) == before);
    entry_parent_observation(f, parent_after);
    CHECK(!memcmp(parent_before, parent_after, sizeof(parent_before)));
}

extern int wl_columnar_session_test_prepared_finish_status(
    const wl_col_session_t *, bool *, int *, unsigned *);

/* New financial bootstrap invocations precede the actual Original BEGIN.
 * Preserve tests' Native entry point rather than assuming the first host call. */
static int
controlled_session_until_attempt(wl_session_t *session,
    wl_evaluation_control_t *control)
{
    unsigned financial_turns = 0;
    uint64_t financial_original = 0, financial_consumed = 0;
    int financial_cause = 0, prior_report_status = ENOENT;
    wl_evaluation_control_report_t prior_report;
    for (unsigned call = 0; call < 10000; ++call) {
        int rc = wl_session_step(session);
        uint64_t active = wl_evaluation_control_active_attempt_id(control);
        if (rc != EAGAIN) {
            if (financial_turns) {
                wl_evaluation_control_report_t report;
                CHECK(rc == financial_cause && !active
                    && !wl_evaluation_control_report(control, &report)
                    && report.attempt_id == financial_original
                    && report.result == financial_cause);
            }
            return rc;
        }
        if (active) {
            bool financial_pending;
            int saved_cause;
            unsigned phase;
            CHECK(!wl_columnar_session_test_prepared_finish_status(
                    (wl_col_session_t *)session, &financial_pending,
                    &saved_cause, &phase));
            if (financial_pending) {
                /* The Original is still owned until five real parent
                 * finance action/TAKE pairs and CLOSED handoff finish it. */
                CHECK(++financial_turns <= 2 * 5 + 2);
                if (financial_turns == 1) {
                    financial_original = active; financial_cause = saved_cause;
                    CHECK(!wl_evaluation_control_test_active_consumed(control,
                        active, &financial_consumed));
                    prior_report_status = wl_evaluation_control_report(control,
                            &prior_report);
                    CHECK(!prior_report_status ||
                        prior_report_status == ENOENT);
                }
                uint64_t used;
                wl_evaluation_control_report_t current_report;
                CHECK(active == financial_original &&
                    saved_cause == financial_cause
                    && !wl_evaluation_control_test_active_consumed(control,
                    active, &used)
                    && used == financial_consumed);
                int current_status = wl_evaluation_control_report(control,
                        &current_report);
                CHECK(current_status == prior_report_status
                    && (current_status || !memcmp(&prior_report,
                    &current_report,
                    sizeof(prior_report))));
                continue;
            }
            /* Preserve the ordinary Native pending-attempt stop exactly. */
            return rc;
        }
    }
    CHECK(false);
    return EIO;
}

static void
test_controlled_session_step_resume(void)
{
    static const char source[] =
        ".decl input(x:int64)\n"
        ".decl output(x:int64)\n"
        "output(x) :- input(x).\n";
    const int64_t rows[] = {7, 3, 11};
    wirelog_error_t error;
    wirelog_program_t *program = wirelog_parse_string(source, &error);
    CHECK(program);
    wl_plan_t *plan = NULL;
    CHECK(!wl_plan_from_program(program, &plan));
    wl_evaluation_control_t *control = NULL;
    CHECK(!wl_evaluation_control_create(1, &control));
    wl_session_options_t options;
    wl_session_options_init(&options);
    options.evaluation_control = control;
    wl_session_t *session = NULL;
    CHECK(!wl_session_create_with_options(wl_backend_columnar(), plan, 1,
        &options, &session));
    CHECK(!wl_session_insert(session, "input", rows, 3, 1));

    CHECK(controlled_session_until_attempt(session, control)
        == WL_EVALUATION_CONTROL_WORK_LIMIT);
    CHECK(!wl_evaluation_control_active_attempt_id(control));
    wl_evaluation_control_report_t report;
    CHECK(!wl_evaluation_control_report(control, &report));
    CHECK(report.result == WL_EVALUATION_CONTROL_WORK_LIMIT
        && report.stop_reason == WL_EVALUATION_CONTROL_WORK_LIMIT
        && !session_find_rel((wl_col_session_t *)session, "output"));
    CHECK(!wl_evaluation_control_reset(control));
    CHECK(!wl_evaluation_control_configure(control, 0));

    wl_columnar_session_test_fail_framed_funding_before_stop = 1;
    CHECK(controlled_session_until_attempt(session, control) == EAGAIN);
    uint64_t first_id = wl_evaluation_control_active_attempt_id(control);
    CHECK(first_id != 0);
    CHECK(wl_session_insert(session, "input", rows, 1, 1) == EBUSY);
    CHECK(wl_session_snapshot(session, NULL, NULL) == EBUSY);
    CHECK(wl_evaluation_control_reset(control) == EBUSY);
    CHECK(wl_evaluation_control_configure(control, 100) == EBUSY);

    int resumed_rc = wl_session_step(session);
    if (resumed_rc == EAGAIN) {
        bool financial_pending;
        int saved_result;
        unsigned financial_phase;
        CHECK(!wl_columnar_session_test_prepared_finish_status(
                (wl_col_session_t *)session, &financial_pending, &saved_result,
                &financial_phase) && financial_pending && saved_result == 0);
        resumed_rc = controlled_session_until_attempt(session, control);
    }
    CHECK(!resumed_rc);
    CHECK(!wl_evaluation_control_active_attempt_id(control));
    CHECK(!wl_evaluation_control_report(control, &report));
    CHECK(report.attempt_id == first_id && report.result == 0);
    const col_rel_t *output = session_find_rel((wl_col_session_t *)session,
            "output");
    CHECK(output && output->nrows == 3);
    CHECK(output->columns[0][0] == 3 && output->columns[0][1] == 7
        && output->columns[0][2] == 11);

    /* Completed controlled STEP is a stable no-op on later calls. */
    int step_rc = EAGAIN;
    for (unsigned turn = 0; turn < 1000 && step_rc == EAGAIN; ++turn)
        step_rc = wl_session_step(session);
    CHECK(!step_rc);
    CHECK(!wl_evaluation_control_report(control, &report));
    CHECK(report.attempt_id == first_id + 1 && report.result == 0
        && report.consumed == 0);
    output = session_find_rel((wl_col_session_t *)session, "output");
    CHECK(output && output->nrows == 3);

    CHECK(!wl_session_try_destroy(&session) && !session);
    wl_evaluation_control_release(control);
    wl_plan_free(plan);
    wirelog_program_free(program);
}

static void
check_recursive_manifest_op_defaults(const wl_plan_op_t *op)
{
    CHECK(op->filter_expr.data == NULL && op->filter_expr.size == 0);
    CHECK(op->agg_expr.data == NULL && op->agg_expr.size == 0);
    CHECK(op->agg_fn == WIRELOG_AGG_COUNT);
    CHECK(op->group_by_indices == NULL && op->group_by_count == 0
        && op->aggregate_index == 0);
    CHECK(op->right_filter_expr.data == NULL
        && op->right_filter_expr.size == 0);
    CHECK(op->agg_operand_type == WL_PLAN_AGG_OPERAND_UNKNOWN
        && op->agg_result_type == WL_PLAN_AGG_OPERAND_UNKNOWN);
    CHECK(op->delta_mode == WL_DELTA_AUTO && !op->materialized);

    if (op->op != WL_PLAN_OP_VARIABLE)
        CHECK(op->relation_name == NULL);
    if (op->op != WL_PLAN_OP_JOIN)
        CHECK(op->right_relation == NULL && op->left_keys == NULL
            && op->right_keys == NULL && op->key_count == 0);
    if (op->op != WL_PLAN_OP_MAP && op->op != WL_PLAN_OP_JOIN)
        CHECK(op->project_indices == NULL && op->project_count == 0);
    if (op->op != WL_PLAN_OP_MAP)
        CHECK(op->map_exprs == NULL && op->map_expr_count == 0);
    if (op->op != WL_PLAN_OP_EXCHANGE)
        CHECK(op->opaque_data == NULL);
}

static void
test_recursive_reachability_plan_manifest(void)
{
    static const char source[] =
        ".decl edge(x:int64, y:int64)\n"
        ".decl path(x:int64, y:int64)\n"
        "path(x,y) :- edge(x,y).\n"
        "path(x,z) :- path(x,y), edge(y,z).\n";
    wirelog_error_t error;
    wirelog_program_t *program = wirelog_parse_string(source, &error);
    CHECK(program);
    wl_plan_t *plan = NULL;
    CHECK(!wl_plan_from_program(program, &plan));
    CHECK(plan->edb_count == 1 && plan->stratum_count == 1);
    CHECK(!strcmp(plan->edb_relations[0], "edge")
        && plan->edb_declared_width[0] == 2
        && plan->edb_column_type_counts[0] == 2
        && plan->edb_column_types[0][0] == WIRELOG_TYPE_INT64
        && plan->edb_column_types[0][1] == WIRELOG_TYPE_INT64
        && !plan->edb_has_graph_column[0]
        && plan->edb_graph_col_index[0] == 0);

    const wl_plan_stratum_t *stratum = &plan->strata[0];
    CHECK(stratum->stratum_id == 0 && stratum->is_recursive
        && stratum->is_monotone && !stratum->has_aggregate
        && stratum->relation_count == 1 && stratum->rule_refs
        && stratum->bodies);
    const wl_plan_relation_t *relation = &stratum->relations[0];
    CHECK(!strcmp(relation->name, "path")
        && !strcmp(relation->delta_name, "$d$path")
        && relation->op_count == 7 && !relation->recursive_agg.has_spec
        && relation->recursive_agg.fn == WIRELOG_AGG_COUNT
        && relation->recursive_agg.operand_type
        == WL_PLAN_AGG_OPERAND_UNKNOWN
        && relation->recursive_agg.group_by_count == 0
        && relation->recursive_agg.aggregate_index == 0);
    CHECK(stratum->rule_refs[0].count == 2
        && !strcmp(stratum->rule_refs[0].names[0], "edge")
        && !strcmp(stratum->rule_refs[0].names[1], "path"));

    static const wl_plan_op_type_t body_ops[] = {
        WL_PLAN_OP_VARIABLE, WL_PLAN_OP_MAP, WL_PLAN_OP_VARIABLE,
        WL_PLAN_OP_JOIN, WL_PLAN_OP_MAP, WL_PLAN_OP_CONCAT,
        WL_PLAN_OP_CONSOLIDATE
    };
    const wl_plan_body_t *body = &stratum->bodies[0];
    CHECK(body->op_count == sizeof(body_ops) / sizeof(body_ops[0]));
    for (uint32_t i = 0; i < body->op_count; i++) {
        CHECK(body->ops[i].op == body_ops[i]);
        check_recursive_manifest_op_defaults(&body->ops[i]);
    }
    CHECK(!strcmp(body->ops[0].relation_name, "edge")
        && !strcmp(body->ops[2].relation_name, "path")
        && !strcmp(body->ops[3].right_relation, "edge")
        && body->ops[3].key_count == 1
        && !strcmp(body->ops[3].left_keys[0], "col1")
        && !strcmp(body->ops[3].right_keys[0], "col0"));
    static const uint8_t body_map_col0[] = {
        WL_PLAN_EXPR_VAR, 4, 0, 'c', 'o', 'l', '0'
    };
    static const uint8_t body_map_col1[] = {
        WL_PLAN_EXPR_VAR, 4, 0, 'c', 'o', 'l', '1'
    };
    static const uint8_t body_map_col3[] = {
        WL_PLAN_EXPR_VAR, 4, 0, 'c', 'o', 'l', '3'
    };
    CHECK(body->ops[1].project_count == 2
        && body->ops[1].project_indices[0] == 0
        && body->ops[1].project_indices[1] == 1
        && body->ops[1].map_expr_count == 2
        && body->ops[1].map_exprs[0].size == sizeof(body_map_col0)
        && !memcmp(body->ops[1].map_exprs[0].data, body_map_col0,
        sizeof(body_map_col0))
        && body->ops[1].map_exprs[1].size == sizeof(body_map_col1)
        && !memcmp(body->ops[1].map_exprs[1].data, body_map_col1,
        sizeof(body_map_col1)));
    CHECK(body->ops[3].project_indices == NULL
        && body->ops[3].project_count == 0);
    CHECK(body->ops[4].project_count == 2
        && body->ops[4].project_indices[0] == 0
        && body->ops[4].project_indices[1] == 3
        && body->ops[4].map_expr_count == 2
        && body->ops[4].map_exprs[0].size == sizeof(body_map_col0)
        && !memcmp(body->ops[4].map_exprs[0].data, body_map_col0,
        sizeof(body_map_col0))
        && body->ops[4].map_exprs[1].size == sizeof(body_map_col3)
        && !memcmp(body->ops[4].map_exprs[1].data, body_map_col3,
        sizeof(body_map_col3)));

    static const wl_plan_op_type_t lowered_ops[] = {
        WL_PLAN_OP_VARIABLE, WL_PLAN_OP_MAP, WL_PLAN_OP_VARIABLE,
        WL_PLAN_OP_JOIN, WL_PLAN_OP_CONCAT, WL_PLAN_OP_CONSOLIDATE,
        WL_PLAN_OP_EXCHANGE
    };
    for (uint32_t i = 0; i < relation->op_count; i++) {
        CHECK(relation->ops[i].op == lowered_ops[i]);
        check_recursive_manifest_op_defaults(&relation->ops[i]);
    }
    CHECK(wl_columnar_eval_plan_numeric_recursive_path_supported(relation));
    const wl_plan_op_t *ops = relation->ops;
    CHECK(!strcmp(ops[0].relation_name, "edge")
        && !strcmp(ops[2].relation_name, "path")
        && ops[0].delta_mode == WL_DELTA_AUTO
        && ops[2].delta_mode == WL_DELTA_AUTO);
    CHECK(ops[1].project_count == 2 && ops[1].project_indices[0] == 0
        && ops[1].project_indices[1] == 1 && ops[1].map_expr_count == 2);
    static const uint8_t map_col0[] = {
        WL_PLAN_EXPR_VAR, 4, 0, 'c', 'o', 'l', '0'
    };
    static const uint8_t map_col1[] = {
        WL_PLAN_EXPR_VAR, 4, 0, 'c', 'o', 'l', '1'
    };
    CHECK(ops[1].map_exprs[0].size == sizeof(map_col0)
        && !memcmp(ops[1].map_exprs[0].data, map_col0, sizeof(map_col0))
        && ops[1].map_exprs[1].size == sizeof(map_col1)
        && !memcmp(ops[1].map_exprs[1].data, map_col1, sizeof(map_col1)));
    CHECK(!strcmp(ops[3].right_relation, "edge")
        && ops[3].key_count == 1
        && !strcmp(ops[3].left_keys[0], "col1")
        && !strcmp(ops[3].right_keys[0], "col0")
        && ops[3].project_count == 2
        && ops[3].project_indices[0] == 0
        && ops[3].project_indices[1] == 3);
    CHECK(ops[1].relation_name == NULL && ops[1].right_relation == NULL
        && ops[1].left_keys == NULL && ops[1].right_keys == NULL
        && ops[1].key_count == 0 && !ops[1].materialized);
    CHECK(ops[3].relation_name == NULL && ops[3].map_exprs == NULL
        && ops[3].map_expr_count == 0 && !ops[3].materialized);
    CHECK(ops[4].relation_name == NULL && ops[4].right_relation == NULL
        && ops[4].project_indices == NULL && ops[4].map_exprs == NULL
        && ops[4].opaque_data == NULL);
    CHECK(ops[5].relation_name == NULL && ops[5].right_relation == NULL
        && ops[5].project_indices == NULL && ops[5].map_exprs == NULL
        && ops[5].opaque_data == NULL);
    CHECK(ops[6].relation_name == NULL && ops[6].right_relation == NULL
        && ops[6].left_keys == NULL && ops[6].right_keys == NULL
        && ops[6].key_count == 0 && ops[6].project_indices == NULL
        && ops[6].project_count == 0 && ops[6].map_exprs == NULL
        && ops[6].map_expr_count == 0);
    const wl_plan_op_exchange_t *exchange = ops[6].opaque_data;
    CHECK(exchange && exchange->num_workers == 0
        && exchange->key_col_count == 1 && exchange->key_col_idxs[0] == 1
        && !exchange->edb_rel_name && exchange->edb_key_col_count == 1
        && exchange->edb_key_col_idxs[0] == 0);
    wl_plan_free(plan);
    wirelog_program_free(program);
}

static void
test_recursive_two_join_plan_manifest(void)
{
    static const char source[] =
        ".decl edge(x:int64, y:int64)\n"
        ".decl path(x:int64, y:int64)\n"
        "path(x,y) :- edge(x,y).\n"
        "path(x,w) :- path(x,y), edge(y,z), edge(z,w).\n";
    wirelog_error_t error;
    wirelog_program_t *program = wirelog_parse_string(source, &error);
    CHECK(program);
    wl_plan_t *plan = NULL;
    CHECK(!wl_plan_from_program(program, &plan));
    CHECK(plan->stratum_count == 1 && plan->strata[0].is_recursive
        && plan->edb_count == 1 && !strcmp(plan->edb_relations[0], "edge"));
    const wl_plan_stratum_t *stratum = &plan->strata[0];
    CHECK(stratum->relation_count == 1);
    const wl_plan_relation_t *relation = &stratum->relations[0];
    CHECK(!strcmp(relation->name, "path")
        && !strcmp(relation->delta_name, "$d$path")
        && relation->op_count == 8);
    static const wl_plan_op_type_t expected_ops[] = {
        WL_PLAN_OP_VARIABLE, WL_PLAN_OP_MAP, WL_PLAN_OP_VARIABLE,
        WL_PLAN_OP_JOIN, WL_PLAN_OP_JOIN, WL_PLAN_OP_CONCAT,
        WL_PLAN_OP_CONSOLIDATE, WL_PLAN_OP_EXCHANGE
    };
    for (uint32_t i = 0; i < relation->op_count; ++i) {
        CHECK(relation->ops[i].op == expected_ops[i]);
        check_recursive_manifest_op_defaults(&relation->ops[i]);
    }
    CHECK(wl_columnar_eval_plan_numeric_recursive_path_supported(relation));
    const wl_plan_op_t *ops = relation->ops;
    CHECK(!strcmp(ops[0].relation_name, "edge")
        && !strcmp(ops[2].relation_name, "path")
        && !strcmp(ops[3].right_relation, "edge")
        && !strcmp(ops[4].right_relation, "edge"));
    CHECK(ops[1].project_count == 2 && ops[1].project_indices
        && ops[1].project_indices[0] == 0
        && ops[1].project_indices[1] == 1
        && ops[1].map_expr_count == 2 && ops[1].map_exprs);
    static const uint8_t map_col0[] = {
        WL_PLAN_EXPR_VAR, 4, 0, 'c', 'o', 'l', '0'
    };
    static const uint8_t map_col1[] = {
        WL_PLAN_EXPR_VAR, 4, 0, 'c', 'o', 'l', '1'
    };
    CHECK(ops[1].map_exprs[0].size == sizeof(map_col0)
        && !memcmp(ops[1].map_exprs[0].data, map_col0, sizeof(map_col0))
        && ops[1].map_exprs[1].size == sizeof(map_col1)
        && !memcmp(ops[1].map_exprs[1].data, map_col1, sizeof(map_col1)));
    for (uint32_t i = 3; i <= 4; ++i) {
        CHECK(ops[i].key_count == 1 && ops[i].left_keys
            && ops[i].right_keys
            && !strcmp(ops[i].right_keys[0], "col0"));
    }
    CHECK(!strcmp(ops[3].left_keys[0], "col1")
        && ops[3].project_count == 0 && !ops[3].project_indices
        && !strcmp(ops[4].left_keys[0], "col3")
        && ops[4].project_count == 2 && ops[4].project_indices
        && ops[4].project_indices[0] == 0
        && ops[4].project_indices[1] == 5);
    const wl_plan_op_exchange_t *exchange = ops[7].opaque_data;
    CHECK(exchange && exchange->num_workers == 0
        && exchange->key_col_count == 1 && exchange->key_col_idxs
        && exchange->key_col_idxs[0] == 1 && !exchange->edb_rel_name
        && exchange->edb_key_col_count == 0
        && !exchange->edb_key_col_idxs);
    wl_plan_free(plan);
    wirelog_program_free(program);
}

static unsigned controlled_recursive_stop_phase;
static bool controlled_recursive_stop_fired;
static bool controlled_recursive_stop_enabled;
static bool controlled_recursive_stop_unpublished;
static bool controlled_recursive_convergence_unpublished;
static int controlled_recursive_edge_write_status;
static wl_col_session_t *controlled_recursive_session_under_test;
static bool controlled_recursive_boundary_enabled;
static bool controlled_recursive_precommit_seen;
static bool controlled_recursive_precommit_old_path_preserved;
static bool controlled_recursive_precommit_snapshot_preserved;
static bool controlled_recursive_postcommit_seen;
static bool controlled_recursive_postcommit_published_once;
static int controlled_recursive_postcommit_edge_write_status;
static const col_rel_t *controlled_recursive_old_path;
static const col_rel_t *controlled_recursive_committed_path;
static uint64_t controlled_recursive_old_path_identity;
static col_relation_snapshot_t controlled_recursive_edge_snapshot;
static uint64_t controlled_recursive_boundary_attempt_id;

static void
controlled_recursive_stop_checkpoint(wl_evaluation_control_t *control,
    unsigned phase, uint32_t iteration)
{
    if (phase == WL_COLUMNAR_SESSION_TEST_RECURSIVE_CONVERGENCE
        && controlled_recursive_session_under_test)
        controlled_recursive_convergence_unpublished
            = !session_find_rel(controlled_recursive_session_under_test,
                "path");
    if (controlled_recursive_boundary_enabled
        && controlled_recursive_session_under_test
        && phase == WL_COLUMNAR_SESSION_TEST_RECURSIVE_BEFORE_COMMIT) {
        const col_rel_t *edge = session_find_rel(
            controlled_recursive_session_under_test, "edge");
        controlled_recursive_precommit_seen = true;
        controlled_recursive_precommit_old_path_preserved
            = session_find_rel(controlled_recursive_session_under_test,
                "path") == controlled_recursive_old_path;
        controlled_recursive_precommit_snapshot_preserved = edge
            && wl_columnar_relation_snapshot_equal(
            controlled_recursive_edge_snapshot,
            wl_columnar_relation_snapshot(edge));
        controlled_recursive_boundary_attempt_id
            = wl_evaluation_control_active_attempt_id(control);
        static const int64_t mutation[] = { 5, 6 };
        controlled_recursive_edge_write_status = edge
            ? col_rel_append_row((col_rel_t *)edge, mutation) : EINVAL;
        return;
    }
    if (controlled_recursive_boundary_enabled
        && controlled_recursive_session_under_test
        && phase == WL_COLUMNAR_SESSION_TEST_RECURSIVE_AFTER_COMMIT) {
        const col_rel_t *edge = session_find_rel(
            controlled_recursive_session_under_test, "edge");
        controlled_recursive_committed_path = session_find_rel(
            controlled_recursive_session_under_test, "path");
        controlled_recursive_postcommit_seen = true;
        controlled_recursive_postcommit_published_once
            = controlled_recursive_committed_path
            && controlled_recursive_committed_path
            ->relation_identity != controlled_recursive_old_path_identity
            && controlled_recursive_committed_path->nrows == 10;
        controlled_recursive_boundary_attempt_id
            = wl_evaluation_control_active_attempt_id(control);
        static const int64_t mutation[] = { 5, 6 };
        controlled_recursive_postcommit_edge_write_status = edge
            ? col_rel_append_row((col_rel_t *)edge, mutation) : EINVAL;
        snapshot_capture_t snapshot = {0};
        CHECK(wl_session_snapshot((wl_session_t *)
            controlled_recursive_session_under_test,
            capture_snapshot_tuple, &snapshot) == EBUSY);
        return;
    }
    if (!controlled_recursive_stop_enabled)
        return;
    if (controlled_recursive_stop_fired
        || phase != controlled_recursive_stop_phase)
        return;
    if ((phase == WL_COLUMNAR_SESSION_TEST_RECURSIVE_ALLOCATION_PRECHARGE
        || phase == WL_COLUMNAR_SESSION_TEST_RECURSIVE_ALLOCATION_ADMITTED)
        && iteration < 2)
        return;
    controlled_recursive_stop_fired = true;
    controlled_recursive_stop_unpublished
        = controlled_recursive_session_under_test
        && !session_find_rel(controlled_recursive_session_under_test, "path");
    if (phase == WL_COLUMNAR_SESSION_TEST_RECURSIVE_AFTER_BODY
        && controlled_recursive_session_under_test) {
        static const int64_t mutation[] = { 4, 5 };
        const col_rel_t *edge = session_find_rel(
            controlled_recursive_session_under_test, "edge");
        controlled_recursive_edge_write_status = edge
            ? col_rel_append_row((col_rel_t *)edge, mutation) : EINVAL;
    }
    if (phase == WL_COLUMNAR_SESSION_TEST_RECURSIVE_AFTER_BODY
        || phase == WL_COLUMNAR_SESSION_TEST_RECURSIVE_ALLOCATION_ADMITTED)
        wl_evaluation_control_request_cancel(control);
    else
        (void)wl_evaluation_control_charge(control, UINT64_MAX);
}

static wl_session_t *
controlled_recursive_session(const int64_t *edges, uint32_t edge_count,
    wl_plan_t **plan_out, wirelog_program_t **program_out,
    wl_evaluation_control_t **control_out)
{
    static const char source[] =
        ".decl edge(x:int64, y:int64)\n"
        ".decl path(x:int64, y:int64)\n"
        "path(x,y) :- edge(x,y).\n"
        "path(x,z) :- path(x,y), edge(y,z).\n";
    wirelog_error_t error;
    wirelog_program_t *program = wirelog_parse_string(source, &error);
    CHECK(program);
    wl_plan_t *plan = NULL;
    CHECK(!wl_plan_from_program(program, &plan));
    wl_evaluation_control_t *control = NULL;
    CHECK(!wl_evaluation_control_create(0, &control));
    wl_session_options_t options;
    wl_session_options_init(&options);
    options.evaluation_control = control;
    wl_session_t *session = NULL;
    CHECK(!wl_session_create_with_options(wl_backend_columnar(), plan, 1,
        &options, &session));
    /* These source-fixed tariffs certify the legacy full-sort route. The
     * prefix-discovery route has separate boundary and STEP qualification. */
    ((wl_col_session_t *)session)->diff_enabled = false;
    CHECK(!wl_session_insert(session, "edge", edges, edge_count, 2));
    *plan_out = plan;
    *program_out = program;
    *control_out = control;
    return session;
}

static wl_session_t *
controlled_recursive_two_join_session(const int64_t *edges,
    uint32_t edge_count, wl_plan_t **plan_out,
    wirelog_program_t **program_out, wl_evaluation_control_t **control_out)
{
    static const char source[] =
        ".decl edge(x:int64, y:int64)\n"
        ".decl path(x:int64, y:int64)\n"
        "path(x,y) :- edge(x,y).\n"
        "path(x,w) :- path(x,y), edge(y,z), edge(z,w).\n";
    wirelog_error_t error;
    wirelog_program_t *program = wirelog_parse_string(source, &error);
    CHECK(program);
    wl_plan_t *plan = NULL;
    CHECK(!wl_plan_from_program(program, &plan));
    wl_evaluation_control_t *control = NULL;
    CHECK(!wl_evaluation_control_create(0, &control));
    wl_session_options_t options;
    wl_session_options_init(&options);
    options.evaluation_control = control;
    wl_session_t *session = NULL;
    CHECK(!wl_session_create_with_options(wl_backend_columnar(), plan, 1,
        &options, &session));
    /* These source-fixed tariffs certify the legacy full-sort route. The
     * prefix-discovery route has separate boundary and STEP qualification. */
    ((wl_col_session_t *)session)->diff_enabled = false;
    CHECK(!wl_session_insert(session, "edge", edges, edge_count, 2));
    *plan_out = plan;
    *program_out = program;
    *control_out = control;
    return session;
}

typedef void (*controlled_recursive_main_hook_t)(wl_col_session_t *,
    wl_evaluation_control_t *, uint64_t, unsigned, unsigned, unsigned, int);
extern controlled_recursive_main_hook_t
    wl_columnar_session_test_main_action_advanced;
typedef struct controlled_recursive_work_probe {
    const wl_col_session_t *session;
    uint64_t native_calls;
    controlled_recursive_main_hook_t previous_hook;
    struct controlled_recursive_work_probe *previous;
} controlled_recursive_work_probe_t;
static controlled_recursive_work_probe_t *controlled_recursive_work_probe;

static void
controlled_recursive_main_work(wl_col_session_t *session,
    wl_evaluation_control_t *funding, uint64_t id, unsigned recipient,
    unsigned before, unsigned after, int result)
{
    controlled_recursive_main_hook_t previous = NULL;
    for (controlled_recursive_work_probe_t *p = controlled_recursive_work_probe;
        p; p = p->previous){
        if (p->session == session) ++p->native_calls;
        if (p->previous_hook != controlled_recursive_main_work)
            previous = p->previous_hook;
    }
    if (previous) previous(session, funding, id, recipient, before, after,
            result);
}

static void
test_controlled_recursive_post_finish_metadata(void)
{
    /* Pure guard inputs; never passed to an engine consumer or FINISH. */
    const int pending =
        WL_BACKEND_CONTROLLED_OBSERVATION_COMPLETED_OWNER_PENDING;
    wl_backend_controlled_completion_t c = {
        .ticket = 3, .operation_identity = 5, .completed_attempt_id = 7,
        .domain = WL_BACKEND_CONTROLLED_COMPLETION_POST_FINISH_TX,
        .kind = WL_BACKEND_CONTROLLED_COMPLETION_STEP,
        .state = WL_CONTROLLED_STEP_PENDING, .selected = true
    };
    wl_session_test_completed_pin_t pin = {
        .selected = true, .ticket = 3, .operation_identity = 5,
        .completed_attempt_id = 7
    };
    wl_evaluation_control_report_t report = {.attempt_id = 7, .limit = 19,
                                             .consumed = 11};
    wl_test_completed_step_t old = {
        .ticket = 3, .operation_identity = 5, .old_id = 7,
        .domain = c.domain, .kind = c.kind, .report = report, .selected = true
    };
    CHECK(wl_test_completed_step_matches(&old, true, 0, 7, pending, &c, &pin,
        &report));
    CHECK(!wl_test_completed_step_matches(&old, false, 0, 7, pending, &c,
        &pin, &report));
    CHECK(!wl_test_completed_step_matches(&old, true, 8, 7, pending, &c,
        &pin, &report));
    CHECK(!wl_test_completed_step_matches(&old, true, 0, 0, pending, &c,
        &pin, &report));
    CHECK(!wl_test_completed_step_matches(&old, true, 0, 7, 0, &c, &pin,
        &report));
    CHECK(!wl_test_completed_step_matches(&old, true, 0, 7,
        WL_BACKEND_CONTROLLED_OBSERVATION_COMPLETION_READY, &c, &pin, &report));
    for (unsigned bad = 0; bad < 10; ++bad) {
        wl_backend_controlled_completion_t wrong = c;
        switch (bad) {
        case 0: wrong.selected = false; break;
        case 1: wrong.domain = WL_BACKEND_CONTROLLED_COMPLETION_RESET; break;
        case 2: wrong.kind = WL_BACKEND_CONTROLLED_COMPLETION_SNAPSHOT; break;
        case 3: wrong.kind = 0; break;
        case 4: wrong.state = WL_CONTROLLED_STEP_COMPLETE; break;
        case 5: wrong.ticket = 0; break;
        case 6: wrong.ticket = 4; break;
        case 7: wrong.operation_identity = 0; break;
        case 8: wrong.completed_attempt_id = 8; break;
        case 9: wrong.result = EINVAL; break;
        }
        CHECK(!wl_test_completed_step_matches(&old, true, 0, 7, pending,
            &wrong, &pin, &report));
    }
    for (unsigned bad = 0; bad < 6; ++bad) {
        wl_session_test_completed_pin_t wrong = pin;
        switch (bad) {
        case 0: wrong.selected = false; break;
        case 1: wrong.active_operations = 1; break;
        case 2: wrong.ticket = 4; break;
        case 3: wrong.operation_identity = 6; break;
        case 4: wrong.completed_attempt_id = 8; break;
        case 5: wrong.result = EINVAL; break;
        }
        CHECK(!wl_test_completed_step_matches(&old, true, 0, 7, pending, &c,
            &wrong, &report));
    }
    for (unsigned bad = 0; bad < 7; ++bad) {
        wl_evaluation_control_report_t wrong = report;
        switch (bad) {
        case 0: ++wrong.attempt_id; break;
        case 1: ++wrong.limit; break;
        case 2: ++wrong.consumed; break;
        case 3: wrong.stop_reason = WL_EVALUATION_CONTROL_CANCELLED; break;
        case 4: wrong.execution_status = EINVAL; break;
        case 5: wrong.cleanup_status = EINVAL; break;
        case 6: wrong.result = EINVAL; break;
        }
        CHECK(!wl_test_completed_step_matches(&old, true, 0, 7, pending, &c,
            &pin, &wrong));
        CHECK(!wl_test_completed_step_unchanged(&old, true, 0, &wrong));
    }
    /* An unchanged old report cannot hide an active successor at final rc0. */
    CHECK(!wl_test_completed_step_unchanged(&old, true, 8, &report)
        && !wl_test_completed_step_unchanged(&old, true, 7, &report)
        && !wl_test_completed_step_unchanged(&old, false, 0, &report));
    /* Coherent later tuples still cannot replace the saved historical one. */
    for (unsigned bad = 0; bad < 4; ++bad) {
        wl_backend_controlled_completion_t later = c;
        wl_session_test_completed_pin_t later_pin = pin;
        wl_evaluation_control_report_t later_report = report;
        uint64_t later_id = 7;
        switch (bad) {
        case 0: ++later.ticket; ++later_pin.ticket; break;
        case 1: ++later.operation_identity; ++later_pin.operation_identity;
            break;
        case 2:
            ++later.completed_attempt_id; ++later_pin.completed_attempt_id;
            ++later_report.attempt_id; ++later_id; break;
        case 3:
            later.result = EINVAL; later_pin.result = EINVAL;
            later_report.result = EINVAL; break;
        }
        CHECK(!wl_test_completed_step_matches(&old, true, 0, later_id,
            pending,
            &later, &later_pin, &later_report));
    }
    wl_test_completed_step_t empty = {0};
    CHECK(wl_test_completed_step_matches(&empty, true, 0, 7, pending, &c,
        &pin, &report));
    c.invocation_accepted = true;
    CHECK(wl_test_completed_step_matches(&old, true, 0, 7, pending, &c, &pin,
        &report));
}

/* Bound to Source31's real BEFORE/AFTER FINAL observations, never a
 * replacement for the shared POST_FINISH_TX owner/pin matcher. */
typedef void (*controlled_observer_phase_hook_t)(const wl_col_session_t *,
    unsigned, bool, wl_evaluation_control_source_final_result_t);
extern controlled_observer_phase_hook_t
    wl_columnar_session_test_observer_error_phase;

typedef struct controlled_observer_metadata_probe {
    wl_session_t *session;
    wl_evaluation_control_t *control;
    uint64_t allocation, before_id;
    const void *step;
    wl_evaluation_control_report_t report;
    unsigned finish_tag;
    bool success, before, finished, selected;
    controlled_observer_phase_hook_t previous_hook;
    struct controlled_observer_metadata_probe *previous;
} controlled_observer_metadata_probe_t;

static controlled_observer_metadata_probe_t *controlled_observer_metadata_probe;

static void
controlled_observer_metadata_phase(const wl_col_session_t *session,
    unsigned tag, bool after,
    wl_evaluation_control_source_final_result_t result)
{
    controlled_observer_metadata_probe_t *p =
        controlled_observer_metadata_probe;
    CHECK(p);
    if (p->previous_hook == controlled_observer_metadata_phase) {
        CHECK(p->previous);
        controlled_observer_metadata_probe = p->previous;
        p->previous_hook(session, tag, after, result);
        controlled_observer_metadata_probe = p;
    } else if (p->previous_hook) p->previous_hook(session, tag, after, result);
    if (&session->base != p->session || tag != p->finish_tag) return;
    CHECK(p->session->evaluation_control == p->control
        && wl_evaluation_control_identity(p->control) == p->allocation);
    if (!after) {
        CHECK(!p->before && !p->finished);
        p->before = true;
        p->before_id = wl_evaluation_control_active_attempt_id(p->control);
        CHECK(p->before_id && session->controlled_step);
        if (!p->step) p->step = session->controlled_step;
        CHECK(p->step == session->controlled_step);
        return;
    }
    CHECK(p->before && p->step == session->controlled_step);
    p->before = false;
    if (!result.phase_started || !result.action_called
        || !result.phase_finished || result.action_result
        || wl_evaluation_control_active_attempt_id(p->control)) return;
    CHECK(!wl_evaluation_control_report(p->control, &p->report)
        && p->report.attempt_id == p->before_id
        && p->report.execution_status == (p->success ? 0 : EIO)
        && p->report.result == (p->success ? 0 : EIO)
        && !p->report.cleanup_status);
    if (p->success) CHECK(p->report.stop_reason == WL_EVALUATION_CONTROL_NONE);
    p->finished = true;
}

static bool
controlled_observer_metadata_unchanged(wl_session_t *session,
    wl_evaluation_control_t *control)
{
    controlled_observer_metadata_probe_t *p =
        controlled_observer_metadata_probe;
    wl_evaluation_control_report_t report;
    return p && p->session == session && p->control == control
           && session->evaluation_control == control && p->step
           && p->step == ((wl_col_session_t *)session)->controlled_step
           && wl_evaluation_control_identity(control) == p->allocation
           && !wl_evaluation_control_active_attempt_id(control)
           && !wl_evaluation_control_report(control, &report)
           && wl_test_completed_step_report_equal(&p->report, &report);
}

static bool
controlled_observer_metadata_observe(wl_session_t *session,
    wl_evaluation_control_t *control, uint64_t id)
{
    controlled_observer_metadata_probe_t *p =
        controlled_observer_metadata_probe;
    if (!p || !p->finished || !id || id != p->before_id
        || p->report.attempt_id != id
        || !controlled_observer_metadata_unchanged(session, control)
        || session->backend->session_controlled_step_state(session)
        != WL_CONTROLLED_STEP_NATIVE_ERROR_CLEANUP_PENDING) return false;
    p->selected = true;
    return true;
}

static int
controlled_recursive_run(wl_session_t *session,
    wl_evaluation_control_t *control)
{
    controlled_recursive_work_probe_t probe = {
        .session = (wl_col_session_t *)session,
        .previous_hook = wl_columnar_session_test_main_action_advanced,
        .previous = controlled_recursive_work_probe
    };
    controlled_recursive_work_probe = &probe;
    wl_columnar_session_test_main_action_advanced =
        controlled_recursive_main_work;
    wl_test_completed_step_t ended = {0};
    int rc = wl_session_step(session);
    uint64_t id = wl_evaluation_control_active_attempt_id(control);
    unsigned native_turns = 0, financial_turns = 0;
    uint64_t financial_id = 0, financial_identity = 0;
    while (rc == EAGAIN) {
        uint64_t view[16];
        CHECK(!wl_columnar_session_test_main_view(
                (wl_col_session_t *)session, view));
        uint64_t native_before = probe.native_calls;
        rc = wl_session_step(session);
        uint64_t current = wl_evaluation_control_active_attempt_id(control);
        if (ended.selected) {
            wl_evaluation_control_report_t report;
            CHECK(!wl_evaluation_control_report(control, &report)
                && wl_test_completed_step_unchanged(&ended,
                session->evaluation_control == control, current, &report));
        }
        if (controlled_observer_metadata_probe
            && controlled_observer_metadata_probe->selected)
            CHECK(!ended.selected
                && controlled_observer_metadata_unchanged(session, control));
        if (id && rc == EAGAIN)
            CHECK(current == id || (!current
                && (wl_test_completed_step_observe(session, control,
                current, id, &ended)
                || (!ended.selected
                && controlled_observer_metadata_observe(session, control,
                id)))));
        if (!id) id = current; /* Only an actual positive BEGIN can latch. */
        bool finance_only = probe.native_calls == native_before
            && view[0] && (view[1] == 1 || view[1] == 3 || view[1] == 4);
        if (finance_only) {
            CHECK(view[5] && view[6] && view[7] && view[9] && !view[4]);
            if (view[6] != financial_id || view[7] != financial_identity) {
                if (view[7] == financial_identity)
                    CHECK(view[6] > financial_id);
                financial_id = view[6]; financial_identity = view[7];
                financial_turns = 0;
            }
            /* Real REBEGIN/FINISH/REPORT issue+take and READY handoff are
             * distinct from Native execution. Bound each genuine grant;
             * a Native action observed by the real hook is never discounted. */
            CHECK(++financial_turns <= 2 * 3 + 2);
        } else {
            /* Preserve the original evaluation/Native turn bound. */
            if (++native_turns >= 10000) break;
        }
    }
    if (ended.selected) {
        wl_evaluation_control_report_t report;
        CHECK(!wl_evaluation_control_report(control, &report)
            && wl_test_completed_step_unchanged(&ended,
            session->evaluation_control == control,
            wl_evaluation_control_active_attempt_id(control), &report));
    }
    if (controlled_observer_metadata_probe
        && controlled_observer_metadata_probe->selected)
        CHECK(!ended.selected
            && controlled_observer_metadata_unchanged(session, control));
    wl_columnar_session_test_main_action_advanced = probe.previous_hook;
    controlled_recursive_work_probe = probe.previous;
    return rc;
}

static int
controlled_observer_metadata_run(wl_session_t *session,
    wl_evaluation_control_t *control, bool success)
{
    controlled_observer_metadata_probe_t probe = {
        .session = session, .control = control,
        .allocation = wl_evaluation_control_identity(control),
        /* Current Source31 tags: RESOURCES_DONE2 and RETRY_ACTIVE6.
         * Only a real positive-to-inactive FINISH can publish the witness. */
        .finish_tag = success ? 6u : 2u, .success = success,
        .previous_hook = wl_columnar_session_test_observer_error_phase,
        .previous = controlled_observer_metadata_probe
    };
    CHECK(probe.allocation && session->evaluation_control == control);
    controlled_observer_metadata_probe = &probe;
    wl_columnar_session_test_observer_error_phase =
        controlled_observer_metadata_phase;
    int rc = controlled_recursive_run(session, control);
    CHECK(probe.finished && probe.selected && !probe.before
        && controlled_observer_metadata_unchanged(session, control));
    wl_columnar_session_test_observer_error_phase = probe.previous_hook;
    controlled_observer_metadata_probe = probe.previous;
    return rc;
}

/* Explicit literal-fixture hang detection; these are not production caps. */
typedef struct {
    const wl_evaluation_control_t *control;
    uint64_t generation, total;
    unsigned ceiling, body, pending_body, interval, peak;
    bool invalid;
} controlled_recursive_watchdog_t;

static bool
controlled_recursive_watchdog_supported(unsigned ceiling, bool fresh,
    bool active)
{
    return fresh && !active && ceiling && ceiling <= 6;
}

static bool
controlled_recursive_watchdog_generation(controlled_recursive_watchdog_t *p,
    uint64_t id)
{
    if (!id) return false;
    if (p->generation && p->generation != id) {
        p->invalid = true; return false;
    }
    p->generation = id;
    return true;
}

static bool
controlled_recursive_watchdog_body(controlled_recursive_watchdog_t *p,
    const wl_evaluation_control_t *control, uint64_t id, unsigned phase,
    unsigned iteration)
{
    if (control != p->control
        || phase != WL_COLUMNAR_SESSION_TEST_RECURSIVE_AFTER_BODY)
        return false;
    if (!controlled_recursive_watchdog_generation(p, id)) return false;
    if (iteration > p->ceiling) {
        p->invalid = true; return false;
    }
    if (iteration != p->pending_body + 1) return false;
    p->pending_body = iteration;
    return true;
}

/* A boundary call pays its entire old interval before progress can reset it. */
static bool
controlled_recursive_watchdog_charge(controlled_recursive_watchdog_t *p,
    uint64_t native_delta, bool finance_only)
{
    uint64_t units = native_delta ? native_delta : finance_only ? 0 : 1;
    uint64_t whole = UINT64_C(10000) * (p->ceiling + 1u);
    if (p->invalid || p->interval > 10000 || p->total > whole
        || units > 10000u - p->interval || units > whole - p->total) {
        p->invalid = true; return false;
    }
    p->interval += (unsigned)units; p->total += units;
    if (p->interval > p->peak) p->peak = p->interval;
    if (p->pending_body > p->body) {
        p->body = p->pending_body; p->interval = 0;
    }
    return p->interval < 10000 && p->total < whole;
}

typedef struct controlled_recursive_round_probe {
    controlled_recursive_watchdog_t policy;
    const wl_session_t *session;
    void (*previous_hook)(wl_evaluation_control_t *, unsigned, uint32_t);
    struct controlled_recursive_round_probe *previous;
} controlled_recursive_round_probe_t;
static controlled_recursive_round_probe_t *controlled_recursive_round_probe;
static bool controlled_recursive_watchdog_report;

static void
controlled_recursive_round_progress(wl_evaluation_control_t *control,
    unsigned phase, uint32_t iteration)
{
    void (*previous)(wl_evaluation_control_t *, unsigned, uint32_t) = NULL;
    for (controlled_recursive_round_probe_t *p =
        controlled_recursive_round_probe;
        p; p = p->previous) {
        if (control == p->policy.control && p->session
            && p->session->evaluation_control == control)
            (void)controlled_recursive_watchdog_body(&p->policy, control,
                wl_evaluation_control_active_attempt_id(control), phase,
                iteration);
        if (p->previous_hook != controlled_recursive_round_progress)
            previous = p->previous_hook;
    }
    if (previous) previous(control, phase, iteration);
}

static int
controlled_recursive_run_fresh(wl_session_t *session,
    wl_evaluation_control_t *control, unsigned body_ceiling)
{
    wl_evaluation_control_report_t report;
    wl_controlled_step_state_t state =
        session->backend->session_controlled_step_state(session);
    bool fresh = !wl_evaluation_control_report(control, &report)
        && (!report.attempt_id ? state == WL_CONTROLLED_STEP_IDLE :
        !report.result && (state == WL_CONTROLLED_STEP_COMPLETE
        || state == WL_CONTROLLED_STEP_DIRTY));
    if (!controlled_recursive_watchdog_supported(body_ceiling, fresh,
        wl_evaluation_control_active_attempt_id(control) != 0))
        return controlled_recursive_run(session, control);
    controlled_recursive_round_probe_t rounds = {
        .policy = {.control = control, .ceiling = body_ceiling},
        .session = session,
        .previous_hook = wl_columnar_session_test_recursive_step_checkpoint,
        .previous = controlled_recursive_round_probe
    };
    controlled_recursive_work_probe_t work = {
        .session = (wl_col_session_t *)session,
        .previous_hook = wl_columnar_session_test_main_action_advanced,
        .previous = controlled_recursive_work_probe
    };
    controlled_recursive_round_probe = &rounds;
    controlled_recursive_work_probe = &work;
    wl_columnar_session_test_recursive_step_checkpoint =
        controlled_recursive_round_progress;
    wl_columnar_session_test_main_action_advanced =
        controlled_recursive_main_work;
    unsigned financial_turns = 0;
    uint64_t financial_id = 0, financial_identity = 0;
    int rc;
    do {
        uint64_t view[16];
        CHECK(!wl_columnar_session_test_main_view((wl_col_session_t *)session,
            view));
        uint64_t before = work.native_calls;
        rc = wl_session_step(session);
        uint64_t native_delta = work.native_calls - before;
        bool finance_turn = !native_delta && view[0]
            && (view[1] == 1 || view[1] == 3 || view[1] == 4);
        /* READY may acknowledge finance and continue the ordinary caller
         * in this same call. Count that caller work conservatively. */
        bool finance_only = finance_turn && view[1] != 4;
        if (finance_turn) {
            CHECK(view[5] && view[6] && view[7] && view[9] && !view[4]);
            if (view[6] != financial_id || view[7] != financial_identity) {
                if (view[7] ==
                    financial_identity) CHECK(view[6] > financial_id);
                financial_id = view[6]; financial_identity = view[7];
                financial_turns = 0;
            }
            CHECK(++financial_turns <= 2 * 3 + 2);
        }
        uint64_t current = wl_evaluation_control_active_attempt_id(control);
        if (current) (void)controlled_recursive_watchdog_generation(
                &rounds.policy, current);
        if (!controlled_recursive_watchdog_charge(&rounds.policy, native_delta,
            finance_only)) {
            if (rounds.policy.invalid) rc = EAGAIN;
            break;
        }
    } while (rc == EAGAIN);
    wl_columnar_session_test_recursive_step_checkpoint = rounds.previous_hook;
    wl_columnar_session_test_main_action_advanced = work.previous_hook;
    controlled_recursive_round_probe = rounds.previous;
    controlled_recursive_work_probe = work.previous;
    if (controlled_recursive_watchdog_report)
        fprintf(stderr,
            "recursive watchdog ceiling=%u bodies=%u peak=%u total=%" PRIu64
            " rc=%d\n",
            rounds.policy.ceiling, rounds.policy.body, rounds.policy.peak,
            rounds.policy.total, rc);
    return rc;
}

static void
test_controlled_recursive_watchdog_policy(void)
{
    /* Opaque unit-policy identities; no fake controller or engine receipt. */
    const wl_evaluation_control_t *a =
        (const void *)&controlled_recursive_round_probe;
    const wl_evaluation_control_t *b =
        (const void *)&controlled_recursive_work_probe;
    CHECK(!controlled_recursive_watchdog_supported(0, true, false)
        && !controlled_recursive_watchdog_supported(7, true, false)
        && !controlled_recursive_watchdog_supported(4, false, false)
        && !controlled_recursive_watchdog_supported(4, true, true)
        && controlled_recursive_watchdog_supported(4, true, false));
    controlled_recursive_watchdog_t p = {.control = a, .generation = 7,
                                         .ceiling = 2,
                                         .interval = 9999, .total = 9999};
    CHECK(!controlled_recursive_watchdog_body(&p, b, 7,
        WL_COLUMNAR_SESSION_TEST_RECURSIVE_AFTER_BODY, 1));
    CHECK(!controlled_recursive_watchdog_body(&p, a, 7,
        WL_COLUMNAR_SESSION_TEST_RECURSIVE_AFTER_MERGE, 1));
    CHECK(!controlled_recursive_watchdog_body(&p, a, 7,
        WL_COLUMNAR_SESSION_TEST_RECURSIVE_AFTER_BODY, 2));
    CHECK(!controlled_recursive_watchdog_charge(&p, 0, false)
        && p.interval == 10000 && p.body == 0);
    p = (controlled_recursive_watchdog_t){.control = a, .ceiling = 1};
    CHECK(!controlled_recursive_watchdog_body(&p, a, 0,
        WL_COLUMNAR_SESSION_TEST_RECURSIVE_AFTER_BODY, 1));
    CHECK(controlled_recursive_watchdog_charge(&p, 2, false)
        && p.interval == 2 && p.total == 2);
    p.interval = 9999; p.total = 9999;
    CHECK(controlled_recursive_watchdog_body(&p, a, 7,
        WL_COLUMNAR_SESSION_TEST_RECURSIVE_AFTER_BODY, 1));
    CHECK(controlled_recursive_watchdog_charge(&p, 1, false)
        && p.body == 1 && !p.interval && p.total == 10000 && p.peak == 10000);
    CHECK(!controlled_recursive_watchdog_body(&p, a, 7,
        WL_COLUMNAR_SESSION_TEST_RECURSIVE_AFTER_BODY, 1));
    CHECK(!controlled_recursive_watchdog_body(&p, a, 7,
        WL_COLUMNAR_SESSION_TEST_RECURSIVE_AFTER_BODY, 0));
    CHECK(controlled_recursive_watchdog_charge(&p, 9999, false));
    CHECK(!controlled_recursive_watchdog_charge(&p, 1, false)
        && p.total == 20000 && p.interval == 10000);
    CHECK(!controlled_recursive_watchdog_charge(&p, 1, false) && p.invalid);
    p = (controlled_recursive_watchdog_t){.control = a, .generation = 7,
                                          .ceiling = 1,
                                          .interval = 9999, .total = 9999};
    CHECK(controlled_recursive_watchdog_body(&p, a, 7,
        WL_COLUMNAR_SESSION_TEST_RECURSIVE_AFTER_BODY, 1));
    CHECK(!controlled_recursive_watchdog_charge(&p, 2, true)
        && p.invalid && !p.body && p.interval == 9999);
    p = (controlled_recursive_watchdog_t){.control = a, .generation = 7,
                                          .ceiling = 1};
    CHECK(!controlled_recursive_watchdog_body(&p, a, 8,
        WL_COLUMNAR_SESSION_TEST_RECURSIVE_AFTER_BODY, 1)
        && p.invalid && p.generation == 7 && !p.pending_body);
    p = (controlled_recursive_watchdog_t){.control = a, .generation = 7,
                                          .ceiling = 1};
    CHECK(!controlled_recursive_watchdog_body(&p, a, 7,
        WL_COLUMNAR_SESSION_TEST_RECURSIVE_AFTER_BODY, 2) && p.invalid);
    p = (controlled_recursive_watchdog_t){.control = a, .generation = 7,
                                          .ceiling = 1,
                                          .total = 19999};
    CHECK(controlled_recursive_watchdog_body(&p, a, 7,
        WL_COLUMNAR_SESSION_TEST_RECURSIVE_AFTER_BODY, 1));
    CHECK(!controlled_recursive_watchdog_charge(&p, 1,
        false) && p.total == 20000);
}

static void
check_two_join_path(const col_rel_t *path, uint32_t expected_rows)
{
    static const int64_t expected_initial[][2] = {
        {1, 2}, {1, 4}, {2, 3}, {2, 5}, {3, 4}, {4, 5}
    };
    static const int64_t expected_successor[][2] = {
        {1, 2}, {1, 4}, {1, 6}, {2, 3}, {2, 5},
        {3, 4}, {3, 6}, {4, 5}, {5, 6}
    };
    const int64_t (*expected)[2] = expected_rows == 6
        ? expected_initial : expected_successor;
    CHECK(expected_rows == 6 || expected_rows == 9);
    CHECK(path && path->nrows == expected_rows && path->ncols == 2
        && path->schema_ok && path->col_names
        && !strcmp(path->col_names[0], "x")
        && !strcmp(path->col_names[1], "y")
        && path->sorted_nrows == path->nrows);
    for (uint32_t i = 0; i < expected_rows; ++i)
        CHECK(path->columns[0][i] == expected[i][0]
            && path->columns[1][i] == expected[i][1]);
}

static uint64_t
recursive_capture_scan_work(const wl_plan_t *plan, const char *name)
{
    for (uint32_t si = 0; si < plan->stratum_count; ++si)
        for (uint32_t ri = 0; ri < plan->strata[si].relation_count; ++ri) {
            const wl_plan_relation_t *body = &plan->strata[si].relations[ri];
            if (!strcmp(body->name, name)) {
                CHECK(body->op_count && body->ops[body->op_count - 1].op
                    == WL_PLAN_OP_EXCHANGE);
                return 33u + 64u * (body->op_count - 1u) + 17u;
            }
        }
    CHECK(false); return 0;
}

static void
test_controlled_recursive_two_join_step(void)
{
    const int64_t edges[] = {1, 2, 2, 3, 3, 4, 4, 5};
    /* Three body frames: four seed edges, two length-three paths, then
     * empty convergence. Each frame costs 224 per 16-byte zeroing chunk.
     * Each round constructs MAP, two JOINs, CONCAT, CONSOLIDATE, and the
     * detached result: 18 descriptors, zeroed at 224 per eight-byte chunk.
     * Frames and descriptors embed ABI-dependent thread IDs (e.g. Windows).
     * Keep all other work pinned independently of observed consumption. */
    /* Native publication replaces checked commit: (3776+128*d) minus
     * (448+128*d) =3328 for each of two JOINs in three body frames. */
    wl_plan_t *plan = NULL;
    wirelog_program_t *program = NULL;
    wl_evaluation_control_t *control = NULL;
    wl_session_t *session = controlled_recursive_two_join_session(edges, 4,
            &plan, &program, &control);
    /* Each round begins MAP/CONCAT/CONSOLIDATE/detached writers. Both JOINs
     * skip BEGIN in the empty-frontier seed round, then begin in each of
     * the two later rounds:4+6+6=16. Width2 never uses wide capture and
     * these outputs fit initial capacity, so no renewal is added. */
    /* Every round constructs CONCAT, CONSOLIDATE and the detached framed
     * result through scalar-source newlike siblings (merge.c, filter.c and
     * eval_serial.c FRAMED_NEW). Each now pays physical graph guard256.
     * CONSOLIDATE also pays its new authentic input-info256. MAP and ordinary
     * JOIN constructors use different recipes. */
    const uint64_t expected_work = UINT64_C(1271246) + UINT64_C(3) * 4 * 256
        + UINT64_C(6) * 3328
        + UINT64_C(16) * (853 - 498)
        + 3u * recursive_capture_scan_work(plan, "path")
        + UINT64_C(3) * 224
        * ((wl_columnar_eval_stack_test_allocation_size() + 15) / 16)
        + UINT64_C(18) * 224 * ((sizeof(col_rel_t) + 7) / 8)
        /* Final empty-delta retirement moves 28 managed phases and two
         * three-poll token handoffs to MAIN. Scalar retirement revisits
         * the Original caller once for each body and the final frontier. */
        - UINT64_C(28) - UINT64_C(2) * 3 + UINT64_C(3) + 1;
    CHECK(!wl_evaluation_control_configure(control, expected_work));
    CHECK(!controlled_recursive_run_fresh(session, control, 3));
    const col_rel_t *path = session_find_rel((wl_col_session_t *)session,
            "path");
    check_two_join_path(path, 6);
    wl_evaluation_control_report_t report;
    CHECK(!wl_evaluation_control_report(control, &report)
        && report.result == 0 && report.consumed == expected_work);

    wl_session_destroy(session);
    wl_evaluation_control_release(control);
    wl_plan_free(plan);
    wirelog_program_free(program);
    session = controlled_recursive_two_join_session(edges, 4, &plan,
            &program, &control);
    CHECK(!wl_evaluation_control_configure(control, expected_work - 1));
    CHECK(controlled_recursive_run_fresh(session, control, 3)
        == WL_EVALUATION_CONTROL_WORK_LIMIT);
    CHECK(!session_find_rel((wl_col_session_t *)session, "path"));
    CHECK(!wl_evaluation_control_report(control, &report)
        && report.result == WL_EVALUATION_CONTROL_WORK_LIMIT
        && report.consumed == expected_work - 1);
    CHECK(!wl_evaluation_control_reset(control));
    CHECK(!wl_evaluation_control_configure(control, 0));
    CHECK(!controlled_recursive_run(session, control));
    check_two_join_path(session_find_rel((wl_col_session_t *)session, "path"),
        6);
    CHECK(!wl_evaluation_control_report(control, &report)
        && report.result == 0 && report.consumed == expected_work);
    wl_session_destroy(session);
    wl_evaluation_control_release(control);
    wl_plan_free(plan);
    wirelog_program_free(program);
}

static unsigned controlled_two_join_start_count;
static bool controlled_two_join_second_started;
static bool controlled_two_join_stopped;
static bool controlled_two_join_old_path_preserved;
static const col_rel_t *controlled_two_join_old_path;
static wl_col_session_t *controlled_two_join_session_under_test;

static void
controlled_two_join_stop_checkpoint(wl_evaluation_control_t *control,
    unsigned phase, uint64_t progress)
{
    (void)progress;
    if (phase == 1 && ++controlled_two_join_start_count == 2)
        controlled_two_join_second_started = true;
    if (phase == 17 && controlled_two_join_second_started
        && !controlled_two_join_stopped) {
        controlled_two_join_stopped = true;
        controlled_two_join_old_path_preserved
            = controlled_two_join_session_under_test
            && session_find_rel(controlled_two_join_session_under_test,
                "path") == controlled_two_join_old_path
            && controlled_two_join_old_path
            && controlled_two_join_old_path->nrows == 6;
        wl_evaluation_control_request_cancel(control);
    }
}

static void
test_controlled_recursive_two_join_successor_stop(void)
{
    const int64_t edges[] = {1, 2, 2, 3, 3, 4, 4, 5};
    const int64_t next_edge[] = {5, 6};
    wl_plan_t *plan = NULL;
    wirelog_program_t *program = NULL;
    wl_evaluation_control_t *control = NULL;
    wl_session_t *session = controlled_recursive_two_join_session(edges, 4,
            &plan, &program, &control);
    CHECK(!controlled_recursive_run(session, control));
    wl_col_session_t *columnar = (wl_col_session_t *)session;
    const col_rel_t *old_path = session_find_rel(columnar, "path");
    check_two_join_path(old_path, 6);
    CHECK(!wl_session_insert(session, "edge", next_edge, 1, 2));
    CHECK(session_find_rel(columnar, "path") == old_path
        && old_path->nrows == 6);

    controlled_two_join_start_count = 0;
    controlled_two_join_second_started = false;
    controlled_two_join_stopped = false;
    controlled_two_join_old_path_preserved = false;
    controlled_two_join_old_path = old_path;
    controlled_two_join_session_under_test = columnar;
    wl_columnar_join_test_attempt_checkpoint =
        controlled_two_join_stop_checkpoint;
    int rc = controlled_recursive_run(session, control);
    wl_columnar_join_test_attempt_checkpoint = NULL;
    controlled_two_join_session_under_test = NULL;
    CHECK(rc == WL_EVALUATION_CONTROL_CANCELLED
        && controlled_two_join_second_started
        && controlled_two_join_stopped
        && controlled_two_join_old_path_preserved);
    CHECK(session_find_rel(columnar, "path") == old_path
        && old_path->nrows == 6);
    wl_evaluation_control_report_t report;
    CHECK(!wl_evaluation_control_report(control, &report)
        && report.result == WL_EVALUATION_CONTROL_CANCELLED
        && report.consumed > 0);

    CHECK(!wl_evaluation_control_reset(control));
    CHECK(!wl_evaluation_control_configure(control, 0));
    CHECK(!controlled_recursive_run(session, control));
    check_two_join_path(session_find_rel(columnar, "path"), 9);
    wl_session_destroy(session);
    wl_evaluation_control_release(control);
    wl_plan_free(plan);
    wirelog_program_free(program);
}

static void
test_controlled_recursive_step_publication_and_stops(void)
{
    const int64_t edges[] = {1, 2, 2, 3, 3, 4};
    wl_plan_t *plan = NULL;
    wirelog_program_t *program = NULL;
    wl_evaluation_control_t *control = NULL;
    wl_session_t *session = controlled_recursive_session(edges, 3, &plan,
            &program, &control);
    wl_col_session_t *columnar = (wl_col_session_t *)session;
    CHECK(!session_find_rel(columnar, "path"));
    controlled_recursive_stop_phase =
        WL_COLUMNAR_SESSION_TEST_RECURSIVE_CONVERGENCE;
    controlled_recursive_stop_enabled = false;
    controlled_recursive_stop_fired = false;
    controlled_recursive_convergence_unpublished = false;
    controlled_recursive_session_under_test = columnar;
    wl_columnar_session_test_recursive_step_checkpoint =
        controlled_recursive_stop_checkpoint;
    CHECK(!controlled_recursive_run_fresh(session, control, 4));
    wl_columnar_session_test_recursive_step_checkpoint = NULL;
    controlled_recursive_session_under_test = NULL;
    CHECK(controlled_recursive_convergence_unpublished);
    const col_rel_t *path = session_find_rel(columnar, "path");
    wl_evaluation_control_report_t successful_report;
    CHECK(!wl_evaluation_control_report(control, &successful_report));
    /* Pinned single-worker cost for this graph under the documented row,
     * transition, four-lane allocation, and managed-lane precharge tariffs.
     * Limits below use this source-fixed oracle; the unlimited run checks
     * repeatability only. Four body frames cover seed, length-two,
     * length-three, and empty-convergence rounds. Frame zeroing costs
     * 224 per 16-byte chunk. Each round constructs MAP, JOIN, CONCAT,
     * CONSOLIDATE, and the detached result: 20 descriptors, zeroed at 224
     * per eight-byte chunk. Both sizes include ABI-dependent thread IDs. */
    /* Four common writers per round plus JOIN on the three nonempty
     * frontiers:4+5+5+5=19 actual BEGINs, each now853 rather than498. */
    /* Three newlike guards plus authentic CONSOL input-info: four256 per round. */
    const uint64_t expected_work = UINT64_C(1391081) + UINT64_C(4) * 4 * 256
        + UINT64_C(4) * 3328
        + UINT64_C(19) * (853 - 498)
        + 4u * recursive_capture_scan_work(plan, "path")
        + UINT64_C(4) * 224
        * ((wl_columnar_eval_stack_test_allocation_size() + 15) / 16)
        + UINT64_C(20) * 224 * ((sizeof(col_rel_t) + 7) / 8)
        /* MAIN replaces 28 final-empty managed phase polls and two
         * three-poll token handoffs. Final READY adds one caller revisit
         * for each of four body results and the final frontier. */
        - UINT64_C(28) - UINT64_C(2) * 3 + UINT64_C(4) + 1;
    CHECK(successful_report.consumed == expected_work);
    CHECK(path && path->nrows == 6 && path->ncols == 2
        && path->capacity == 6
        && path->schema_ok && path->col_names
        && !strcmp(path->col_names[0], "x")
        && !strcmp(path->col_names[1], "y")
        && path->sorted_nrows == path->nrows);
    const int64_t expected[][2] = {
        {1, 2}, {1, 3}, {1, 4}, {2, 3}, {2, 4}, {3, 4}
    };
    for (uint32_t i = 0; i < 6; ++i) {
        CHECK(path->columns[0][i] == expected[i][0]
            && path->columns[1][i] == expected[i][1]);
    }
    uint64_t completed_attempt_id = successful_report.attempt_id;
    CHECK(!wl_session_step(session));
    CHECK(!wl_evaluation_control_report(control, &successful_report)
        && successful_report.attempt_id == completed_attempt_id
        && successful_report.consumed == expected_work);
    const int64_t later_edge[] = { 4, 5 };
    const col_rel_t *edge_const = session_find_rel(columnar, "edge");
    CHECK(edge_const && !col_rel_append_row((col_rel_t *)edge_const,
        later_edge));
    snapshot_capture_t stale_capture = {0};
    CHECK(wl_session_snapshot(session, capture_snapshot_tuple,
        &stale_capture) == EBUSY);
    CHECK(wl_session_step(session) == EINVAL);
    CHECK(wl_session_insert(session, "edge", later_edge, 1, 2) == EBUSY);
    CHECK(!wl_evaluation_control_report(control, &successful_report)
        && successful_report.attempt_id == completed_attempt_id
        && successful_report.consumed == expected_work);
    wl_session_destroy(session);
    wl_evaluation_control_release(control);
    wl_plan_free(plan);
    wirelog_program_free(program);

    session = controlled_recursive_session(edges, 3, &plan, &program,
            &control);
    columnar = (wl_col_session_t *)session;
    CHECK(!wl_evaluation_control_configure(control, expected_work));
    CHECK(!controlled_recursive_run_fresh(session, control, 4));
    wl_evaluation_control_report_t boundary_report;
    CHECK(!wl_evaluation_control_report(control, &boundary_report)
        && boundary_report.limit == expected_work
        && boundary_report.consumed == expected_work
        && boundary_report.result == 0
        && session_find_rel(columnar, "path"));
    /* The successful controlled step remains parked until the caller
     * acknowledges completion with its next step call. */
    CHECK(!wl_session_step(session));
    wl_session_destroy(session);
    wl_evaluation_control_release(control);
    wl_plan_free(plan);
    wirelog_program_free(program);

    session = controlled_recursive_session(edges, 3, &plan, &program,
            &control);
    columnar = (wl_col_session_t *)session;
    CHECK(!wl_evaluation_control_configure(control, expected_work - 1u));
    int short_rc = controlled_recursive_run_fresh(session, control, 4);
    CHECK(short_rc == WL_EVALUATION_CONTROL_WORK_LIMIT
        && !session_find_rel(columnar, "path")
        && !columnar->cleanup_active && !columnar->cleanup_pending);
    CHECK(!wl_evaluation_control_report(control, &boundary_report)
        && boundary_report.limit == expected_work - 1u
        && boundary_report.consumed == expected_work - 1u
        && boundary_report.result == short_rc);
    CHECK(!wl_evaluation_control_reset(control));
    CHECK(!wl_evaluation_control_configure(control, 0));
    CHECK(!controlled_recursive_run(session, control));
    CHECK(session_find_rel(columnar, "path"));
    wl_session_destroy(session);
    wl_evaluation_control_release(control);
    wl_plan_free(plan);
    wirelog_program_free(program);

    for (unsigned stop_case = 0; stop_case < 5; ++stop_case) {
        session = controlled_recursive_session(edges, 3, &plan, &program,
                &control);
        columnar = (wl_col_session_t *)session;
        if (stop_case != 0)
            CHECK(!wl_evaluation_control_configure(control, UINT64_C(1000000)));
        controlled_recursive_stop_phase = stop_case == 0
            ? WL_COLUMNAR_SESSION_TEST_RECURSIVE_AFTER_BODY
            : stop_case == 1
            ? WL_COLUMNAR_SESSION_TEST_RECURSIVE_DURING_MERGE
            : stop_case == 2
            ? WL_COLUMNAR_SESSION_TEST_RECURSIVE_ALLOCATION_PRECHARGE
            : stop_case == 3
            ? WL_COLUMNAR_SESSION_TEST_RECURSIVE_ALLOCATION_ADMITTED
            : WL_COLUMNAR_SESSION_TEST_RECURSIVE_SCHEMA_ADOPTED;
        controlled_recursive_stop_fired = false;
        controlled_recursive_stop_enabled = true;
        controlled_recursive_stop_unpublished = false;
        controlled_recursive_edge_write_status = 0;
        controlled_recursive_session_under_test = columnar;
        wl_columnar_session_test_recursive_step_checkpoint =
            controlled_recursive_stop_checkpoint;
        int rc = controlled_recursive_run_fresh(session, control, 4);
        wl_columnar_session_test_recursive_step_checkpoint = NULL;
        controlled_recursive_session_under_test = NULL;
        CHECK(controlled_recursive_stop_fired
            && controlled_recursive_stop_unpublished
            && rc == ((stop_case == 0 || stop_case == 3)
                ? WL_EVALUATION_CONTROL_CANCELLED
                : WL_EVALUATION_CONTROL_WORK_LIMIT));
        if (stop_case == 0)
            CHECK(controlled_recursive_edge_write_status == EBUSY);
        CHECK(!session_find_rel(columnar, "path")
            && !columnar->cleanup_active && !columnar->cleanup_pending);
        const col_rel_t *edge = session_find_rel(columnar, "edge");
        CHECK(edge && edge->nrows == 3);
        wl_evaluation_control_report_t report;
        CHECK(!wl_evaluation_control_report(control, &report)
            && report.result == rc && report.consumed > 0);
        CHECK(!wl_evaluation_control_reset(control));
        CHECK(!wl_evaluation_control_configure(control, 0));
        CHECK(!controlled_recursive_run(session, control));
        path = session_find_rel(columnar, "path");
        CHECK(path && path->nrows == 6 && path->ncols == 2
            && path->capacity == 6
            && path->schema_ok && path->col_names
            && !strcmp(path->col_names[0], "x")
            && !strcmp(path->col_names[1], "y")
            && path->sorted_nrows == path->nrows);
        const int64_t expected[][2] = {
            {1, 2}, {1, 3}, {1, 4}, {2, 3}, {2, 4}, {3, 4}
        };
        for (uint32_t i = 0; i < 6; ++i) {
            CHECK(path->columns[0][i] == expected[i][0]
                && path->columns[1][i] == expected[i][1]);
        }
        wl_session_destroy(session);
        wl_evaluation_control_release(control);
        wl_plan_free(plan);
        wirelog_program_free(program);
    }
}

static void
test_controlled_recursive_step_after_public_edge_append(void)
{
    const int64_t edges[] = { 1, 2, 2, 3, 3, 4 };
    const int64_t later_edge[] = { 4, 5 };
    wl_plan_t *plan = NULL;
    wirelog_program_t *program = NULL;
    wl_evaluation_control_t *control = NULL;
    wl_session_t *session = controlled_recursive_session(edges, 3, &plan,
            &program, &control);
    wl_col_session_t *columnar = (wl_col_session_t *)session;
    CHECK(!controlled_recursive_run_fresh(session, control, 4));
    const col_rel_t *path = session_find_rel(columnar, "path");
    CHECK(path && path->nrows == 6);
    CHECK(!wl_session_insert(session, "edge", later_edge, 1, 2));
    CHECK(session_find_rel(columnar, "path") == path
        && path->nrows == 6);
    controlled_recursive_old_path = path;
    controlled_recursive_old_path_identity = path->relation_identity;
    controlled_recursive_edge_snapshot = wl_columnar_relation_snapshot(
        session_find_rel(columnar, "edge"));
    controlled_recursive_boundary_enabled = true;
    controlled_recursive_precommit_seen = false;
    controlled_recursive_precommit_old_path_preserved = false;
    controlled_recursive_precommit_snapshot_preserved = false;
    controlled_recursive_postcommit_seen = false;
    controlled_recursive_postcommit_published_once = false;
    controlled_recursive_edge_write_status = 0;
    controlled_recursive_postcommit_edge_write_status = 0;
    controlled_recursive_boundary_attempt_id = 0;
    controlled_recursive_session_under_test = columnar;
    wl_columnar_session_test_recursive_step_checkpoint =
        controlled_recursive_stop_checkpoint;
    int successor_rc = controlled_recursive_run_fresh(session, control, 5);
    wl_columnar_session_test_recursive_step_checkpoint = NULL;
    controlled_recursive_session_under_test = NULL;
    controlled_recursive_boundary_enabled = false;
    CHECK(!successor_rc);
    CHECK(controlled_recursive_precommit_seen
        && controlled_recursive_precommit_old_path_preserved
        && controlled_recursive_precommit_snapshot_preserved
        && controlled_recursive_edge_write_status == EBUSY);
    CHECK(controlled_recursive_postcommit_seen
        && controlled_recursive_postcommit_published_once
        && controlled_recursive_postcommit_edge_write_status == EBUSY
        && controlled_recursive_boundary_attempt_id != 0);
    path = session_find_rel(columnar, "path");
    CHECK(path && path->nrows == 10
        && path == controlled_recursive_committed_path);
    wl_evaluation_control_report_t successor_report;
    CHECK(!wl_evaluation_control_report(control, &successor_report)
        && successor_report.attempt_id
        == controlled_recursive_boundary_attempt_id
        && successor_report.result == 0);
    /* Four edges require five body rounds (including empty convergence),
     * with five operator descriptors per round, using the tariffs above. */
    /* Four common writers in all five rounds; JOIN skips only seed:
     * 4+5+5+5+5=24 BEGINs, with no wide capture or renewed capacity. */
    /* Three newlike guards and CONSOL input-info256 in each of five rounds. */
    const uint64_t successor_work = UINT64_C(1859706) + UINT64_C(5) * 4 * 256
        + UINT64_C(5) * 3328
        + UINT64_C(24) * (853 - 498)
        + 5u * recursive_capture_scan_work(plan, "path")
        + UINT64_C(5) * 224
        * ((wl_columnar_eval_stack_test_allocation_size() + 15) / 16)
        + UINT64_C(25) * 224 * ((sizeof(col_rel_t) + 7) / 8)
        /* MAIN removes the final empty delta's 28 phase polls and two
         * three-call token handoffs; five bodies and final frontier each
         * revisit their Original caller for final READY consumption. */
        - UINT64_C(28) - UINT64_C(2) * 3 + UINT64_C(5) + 1;
    CHECK(successor_report.consumed == successor_work);
    const int64_t expected[][2] = {
        { 1, 2 }, { 1, 3 }, { 1, 4 }, { 1, 5 },
        { 2, 3 }, { 2, 4 }, { 2, 5 },
        { 3, 4 }, { 3, 5 }, { 4, 5 }
    };
    for (uint32_t i = 0; path && i < 10; i++)
        CHECK(path->columns[0][i] == expected[i][0]
            && path->columns[1][i] == expected[i][1]);
    const int64_t next_edge[] = { 5, 6 };
    CHECK(!wl_session_insert(session, "edge", next_edge, 1, 2));
    CHECK(!controlled_recursive_run_fresh(session, control, 6));
    path = session_find_rel(columnar, "path");
    CHECK(path && path->nrows == 15);
    const int64_t third_expected[][2] = {
        { 1, 2 }, { 1, 3 }, { 1, 4 }, { 1, 5 }, { 1, 6 },
        { 2, 3 }, { 2, 4 }, { 2, 5 }, { 2, 6 },
        { 3, 4 }, { 3, 5 }, { 3, 6 },
        { 4, 5 }, { 4, 6 }, { 5, 6 }
    };
    for (uint32_t i = 0; path && i < 15; i++)
        CHECK(path->columns[0][i] == third_expected[i][0]
            && path->columns[1][i] == third_expected[i][1]);
    wl_session_destroy(session);
    wl_evaluation_control_release(control);
    wl_plan_free(plan);
    wirelog_program_free(program);
}

static void
test_controlled_recursive_successor_work_boundaries(void)
{
    static const int64_t edges[] = { 1, 2, 2, 3, 3, 4 };
    static const int64_t later_edge[] = { 4, 5 };
    /* Same four-edge recomputation: five frames,25 descriptors and24 BEGINs. */
    wl_plan_t *plan = NULL;
    wirelog_program_t *program = NULL;
    wl_evaluation_control_t *control = NULL;
    wl_session_t *session = controlled_recursive_session(edges, 3, &plan,
            &program, &control);
    /* Three newlike guards and CONSOL input-info256 in each of five rounds. */
    const uint64_t successor_work = UINT64_C(1859706) + UINT64_C(5) * 4 * 256
        + UINT64_C(5) * 3328
        + UINT64_C(24) * (853 - 498)
        + 5u * recursive_capture_scan_work(plan, "path")
        + UINT64_C(5) * 224
        * ((wl_columnar_eval_stack_test_allocation_size() + 15) / 16)
        + UINT64_C(25) * 224 * ((sizeof(col_rel_t) + 7) / 8)
        /* MAIN removes the final empty delta's 28 phase polls and two
         * three-call token handoffs; five bodies and final frontier each
         * revisit their Original caller for final READY consumption. */
        - UINT64_C(28) - UINT64_C(2) * 3 + UINT64_C(5) + 1;
    wl_col_session_t *columnar = (wl_col_session_t *)session;
    CHECK(!controlled_recursive_run_fresh(session, control, 4));
    CHECK(!wl_session_insert(session, "edge", later_edge, 1, 2));
    CHECK(!wl_evaluation_control_configure(control, successor_work));
    CHECK(!controlled_recursive_run_fresh(session, control, 5));
    wl_evaluation_control_report_t report;
    CHECK(!wl_evaluation_control_report(control, &report)
        && report.limit == successor_work
        && report.consumed == successor_work && report.result == 0);
    const col_rel_t *path = session_find_rel(columnar, "path");
    CHECK(path && path->nrows == 10);
    wl_session_destroy(session);
    wl_evaluation_control_release(control);
    wl_plan_free(plan);
    wirelog_program_free(program);

    session = controlled_recursive_session(edges, 3, &plan, &program,
            &control);
    columnar = (wl_col_session_t *)session;
    CHECK(!controlled_recursive_run_fresh(session, control, 4));
    const col_rel_t *old_path = session_find_rel(columnar, "path");
    CHECK(old_path && old_path->nrows == 6);
    const uint64_t old_path_identity = old_path->relation_identity;
    CHECK(!wl_session_insert(session, "edge", later_edge, 1, 2));
    CHECK(!wl_evaluation_control_configure(control, successor_work - 1u));
    int rc = controlled_recursive_run_fresh(session, control, 5);
    CHECK(rc == WL_EVALUATION_CONTROL_WORK_LIMIT
        && session_find_rel(columnar, "path") == old_path
        && old_path->nrows == 6
        && !columnar->cleanup_active && !columnar->cleanup_pending);
    CHECK(!wl_evaluation_control_report(control, &report)
        && report.limit == successor_work - 1u
        && report.consumed == successor_work - 1u
        && report.result == rc);
    CHECK(!wl_evaluation_control_reset(control));
    CHECK(!wl_evaluation_control_configure(control, 0));
    CHECK(!controlled_recursive_run(session, control));
    path = session_find_rel(columnar, "path");
    CHECK(path && path->relation_identity != old_path_identity
        && path->nrows == 10);
    static const int64_t expected[][2] = {
        { 1, 2 }, { 1, 3 }, { 1, 4 }, { 1, 5 },
        { 2, 3 }, { 2, 4 }, { 2, 5 },
        { 3, 4 }, { 3, 5 }, { 4, 5 }
    };
    for (uint32_t i = 0; i < 10; i++)
        CHECK(path->columns[0][i] == expected[i][0]
            && path->columns[1][i] == expected[i][1]);
    wl_session_destroy(session);
    wl_evaluation_control_release(control);
    wl_plan_free(plan);
    wirelog_program_free(program);
}

static void
test_controlled_recursive_successor_stop_preserves_published_path(void)
{
    const int64_t edges[] = { 1, 2, 2, 3, 3, 4 };
    const int64_t later_edge[] = { 4, 5 };
    wl_plan_t *plan = NULL;
    wirelog_program_t *program = NULL;
    wl_evaluation_control_t *control = NULL;
    wl_session_t *session = controlled_recursive_session(edges, 3, &plan,
            &program, &control);
    wl_col_session_t *columnar = (wl_col_session_t *)session;
    CHECK(!controlled_recursive_run(session, control));
    const col_rel_t *old_path = session_find_rel(columnar, "path");
    CHECK(old_path && old_path->nrows == 6);
    CHECK(!wl_session_insert(session, "edge", later_edge, 1, 2));

    controlled_recursive_stop_phase =
        WL_COLUMNAR_SESSION_TEST_RECURSIVE_AFTER_BODY;
    controlled_recursive_stop_fired = false;
    controlled_recursive_stop_enabled = true;
    controlled_recursive_stop_unpublished = true;
    controlled_recursive_session_under_test = columnar;
    wl_columnar_session_test_recursive_step_checkpoint =
        controlled_recursive_stop_checkpoint;
    int rc = controlled_recursive_run(session, control);
    wl_columnar_session_test_recursive_step_checkpoint = NULL;
    controlled_recursive_session_under_test = NULL;
    controlled_recursive_stop_enabled = false;
    CHECK(controlled_recursive_stop_fired &&
        !controlled_recursive_stop_unpublished
        && rc == WL_EVALUATION_CONTROL_CANCELLED);
    CHECK(session_find_rel(columnar, "path") == old_path
        && old_path->nrows == 6 && !columnar->cleanup_active
        && !columnar->cleanup_pending);
    snapshot_capture_t stale_capture = {0};
    int snapshot_rc = wl_session_snapshot(session, capture_snapshot_tuple,
            &stale_capture);
    CHECK(snapshot_rc == ENOTSUP && stale_capture.count == 0);
    wl_evaluation_control_report_t report;
    CHECK(!wl_evaluation_control_report(control, &report)
        && report.result == rc);

    CHECK(!wl_evaluation_control_reset(control));
    CHECK(!wl_evaluation_control_configure(control, 0));
    CHECK(!controlled_recursive_run(session, control));
    const col_rel_t *path = session_find_rel(columnar, "path");
    CHECK(path && path->nrows == 10);
    wl_session_destroy(session);
    wl_evaluation_control_release(control);
    wl_plan_free(plan);
    wirelog_program_free(program);
}

static void
test_controlled_recursive_snapshot_rejects_prelease_mutation(void)
{
    const int64_t edges[] = { 1, 2, 2, 3, 3, 4 };
    const int64_t changed_edge[] = { 4, 5 };
    wl_plan_t *plan = NULL;
    wirelog_program_t *program = NULL;
    wl_evaluation_control_t *control = NULL;
    wl_session_t *session = controlled_recursive_session(edges, 3, &plan,
            &program, &control);
    wl_col_session_t *columnar = (wl_col_session_t *)session;
    for (unsigned call = 0;
        !wl_evaluation_control_active_attempt_id(control); ++call) {
        CHECK(call < 10000 && wl_session_step(session) == EAGAIN);
    }
    const col_rel_t *edge = session_find_rel(columnar, "edge");
    CHECK(edge && !col_rel_append_row((col_rel_t *)edge, changed_edge));
    int rc = controlled_recursive_run(session, control);
    CHECK(rc == EBUSY && !session_find_rel(columnar, "path")
        && !columnar->cleanup_active && !columnar->cleanup_pending);
    edge = session_find_rel(columnar, "edge");
    CHECK(edge && edge->nrows == 4);
    wl_evaluation_control_report_t report;
    CHECK(!wl_evaluation_control_report(control, &report)
        && report.result == EBUSY);
    wl_session_destroy(session);
    wl_evaluation_control_release(control);
    wl_plan_free(plan);
    wirelog_program_free(program);
}

static void
test_controlled_recursive_step_requires_edge_before_attempt(void)
{
    static const char source[] =
        ".decl edge(x:int64, y:int64)\n"
        ".decl path(x:int64, y:int64)\n"
        "path(x,y) :- edge(x,y).\n"
        "path(x,z) :- path(x,y), edge(y,z).\n";
    wirelog_error_t error;
    wirelog_program_t *program = wirelog_parse_string(source, &error);
    CHECK(program);
    wl_plan_t *plan = NULL;
    CHECK(!wl_plan_from_program(program, &plan));
    wl_evaluation_control_t *control = NULL;
    CHECK(!wl_evaluation_control_create(0, &control));
    wl_session_options_t options;
    wl_session_options_init(&options);
    options.evaluation_control = control;
    wl_session_t *session = NULL;
    CHECK(!wl_session_create_with_options(wl_backend_columnar(), plan, 1,
        &options, &session));
    CHECK(controlled_recursive_run(session, control) == ENOTSUP);
    wl_evaluation_control_report_t report;
    CHECK(wl_evaluation_control_report(control, &report) == ENOENT);
    wl_session_destroy(session);
    wl_evaluation_control_release(control);
    wl_plan_free(plan);
    wirelog_program_free(program);
}

static void
test_controlled_recursive_step_general_join_chain(void)
{
    static const char source[] =
        ".decl edge(x:int64, y:int64)\n"
        ".decl walk(x:int64, y:int64)\n"
        "walk(x,y) :- edge(x,y).\n"
        "walk(x,v) :- walk(x,y), edge(y,z), edge(z,w), edge(w,v).\n";
    const int64_t edges[] = { 1, 2, 2, 3, 3, 4, 4, 5 };
    wirelog_error_t error;
    wirelog_program_t *program = wirelog_parse_string(source, &error);
    CHECK(program);
    wl_plan_t *plan = NULL;
    CHECK(!wl_plan_from_program(program, &plan));
    wl_evaluation_control_t *control = NULL;
    CHECK(!wl_evaluation_control_create(0, &control));
    wl_session_options_t options;
    wl_session_options_init(&options);
    options.evaluation_control = control;
    wl_session_t *session = NULL;
    CHECK(!wl_session_create_with_options(wl_backend_columnar(), plan, 1,
        &options, &session));
    CHECK(!wl_session_insert(session, "edge", edges, 4, 2));
    int rc = controlled_recursive_run(session, control);
    wl_col_session_t *columnar = (wl_col_session_t *)session;
    CHECK(!rc);
    col_rel_t *walk = session_find_rel(columnar, "walk");
    CHECK(walk && walk->nrows == 5);
    wl_evaluation_control_report_t report;
    CHECK(!wl_evaluation_control_report(control,
        &report) && report.consumed > 0);
    const col_rel_t *edge = session_find_rel(columnar, "edge");
    CHECK(edge && edge->nrows == 4);
    wl_session_destroy(session);
    wl_evaluation_control_release(control);
    wl_plan_free(plan);
    wirelog_program_free(program);
}

typedef struct {
    wl_evaluation_control_t *control;
    int64_t rows[8];
    int32_t diffs[8];
    uint32_t count;
    bool cancel_on_first;
} controlled_observer_capture_t;

static void
controlled_observer_capture(const char *relation, const int64_t *row,
    uint32_t ncols, int diff, void *data)
{
    controlled_observer_capture_t *capture = data;
    CHECK(capture && relation && !strcmp(relation, "output") && row
        && ncols == 1 && (diff == 1 || diff == -1)
        && capture->count < 8);
    capture->rows[capture->count] = row[0];
    capture->diffs[capture->count++] = diff;
    if (capture->cancel_on_first && capture->count == 1)
        wl_evaluation_control_request_cancel(capture->control);
}

static void
controlled_observer_snapshot_capture(const char *relation,
    const int64_t *row, uint32_t ncols, void *data)
{
    (void)relation;
    (void)row;
    (void)ncols;
    (void)data;
}

static unsigned controlled_observer_framed_lookup_hits;
static wl_columnar_source_access_reader_t
    controlled_observer_registration_reader;
static uint32_t controlled_registry_scan_indices[2][8];
static unsigned controlled_registry_scan_counts[2];
static unsigned controlled_registry_stop_count;
static wl_evaluation_control_t *controlled_observer_boundary_control;
static unsigned controlled_observer_boundary_hits;

static void
controlled_observer_cancel_after_evaluation(wl_col_session_t *sess,
    unsigned boundary)
{
    (void)sess;
    if (boundary == 1) {
        controlled_observer_boundary_hits++;
        wl_columnar_eval_delta_test_observer_boundary = NULL;
        wl_evaluation_control_request_cancel(
            controlled_observer_boundary_control);
    }
}

typedef struct {
    wl_session_t *session;
    unsigned *replacement_count;
    unsigned count;
} controlled_observer_replacement_t;

static void
controlled_observer_replacement_capture(const char *relation,
    const int64_t *row, uint32_t ncols, int diff, void *data)
{
    unsigned *count = data;
    CHECK(relation && !strcmp(relation, "output") && row && ncols == 1
        && diff == 1);
    ++*count;
}

static void
controlled_observer_replace_callback(const char *relation,
    const int64_t *row, uint32_t ncols, int diff, void *data)
{
    controlled_observer_replacement_t *state = data;
    CHECK(relation && !strcmp(relation, "output") && row && ncols == 1
        && diff == 1);
    if (++state->count == 1)
        wl_session_set_delta_cb(state->session,
            controlled_observer_replacement_capture,
            state->replacement_count);
}

typedef struct {
    wl_session_t *session;
    unsigned count;
} controlled_observer_clear_t;

static void
controlled_observer_clear_callback(const char *relation,
    const int64_t *row, uint32_t ncols, int diff, void *data)
{
    controlled_observer_clear_t *state = data;
    CHECK(relation && !strcmp(relation, "output") && row && ncols == 1
        && diff == 1);
    ++state->count;
    wl_session_set_delta_cb(state->session, NULL, NULL);
}

static void
controlled_observer_count_rule_start(
    wl_columnar_eval_serial_framed_attempt_t *attempt)
{
    if (attempt->phase == WL_COLUMNAR_EVAL_SERIAL_FRAMED_LOOKUP)
        controlled_observer_framed_lookup_hits++;
}

static void
controlled_observer_hold_output_for_registration(col_rel_t *output)
{
    CHECK(output && !controlled_observer_registration_reader.owner);
    CHECK(!col_rel_source_reader_acquire(output,
        &controlled_observer_registration_reader));
    wl_columnar_session_test_before_successor_registration = NULL;
}

static void
controlled_observer_stop_registry_scan(wl_evaluation_control_t *control,
    unsigned stage, uint32_t index)
{
    CHECK(stage == 1 || stage == 2);
    unsigned stage_index = stage - 1;
    CHECK(controlled_registry_scan_counts[stage_index] < 8);
    controlled_registry_scan_indices[stage_index]
    [controlled_registry_scan_counts[stage_index]++] = index;
    if ((controlled_registry_stop_count == 0 && stage == 1 && index == 0)
        || (controlled_registry_stop_count == 1 && stage == 2 && index == 0)) {
        controlled_registry_stop_count++;
        CHECK(wl_evaluation_control_charge(control, UINT64_MAX)
            == WL_EVALUATION_CONTROL_WORK_LIMIT);
    }
}

typedef struct {
    uint32_t count;
    int64_t first;
} controlled_observer_order_capture_t;

static void
controlled_observer_order_capture(const char *relation, const int64_t *row,
    uint32_t ncols, int diff, void *data)
{
    controlled_observer_order_capture_t *capture = data;
    CHECK(capture && relation && !strcmp(relation, "output") && row
        && ncols == 1 && diff == 1);
    CHECK(row[0] == capture->first + capture->count);
    capture->count++;
}

extern void (*wl_columnar_session_test_observed_transaction_checkpoint)(
    wl_evaluation_control_t *, unsigned, uint32_t,
    const wl_columnar_eval_private_bindings_t *);
static bool observed_multi_authenticated;
static unsigned observed_multi_stop_phase;
static uint32_t observed_multi_stop_index;
static bool observed_multi_stop_work, observed_multi_stop_in_child;
typedef struct observed_multi_stop_context {
    wl_session_t *session;
    wl_evaluation_control_t *original;
    uint64_t original_identity;
    struct observed_multi_stop_context *previous;
} observed_multi_stop_context_t;
static observed_multi_stop_context_t *observed_multi_stop_context;
static wl_evaluation_control_t *observed_multi_semantic_stop_target(
    wl_evaluation_control_t *, unsigned);

static void
observed_multi_stop(wl_evaluation_control_t *control, unsigned phase,
    uint32_t index, const wl_columnar_eval_private_bindings_t *bindings)
{
    if (bindings && !observed_multi_authenticated) {
        const char *name = NULL;
        col_rel_t *relation = NULL;
        CHECK(!wl_columnar_eval_private_binding_get(bindings, 0, &name,
            &relation));
        CHECK(name && relation);
        wl_columnar_eval_private_bindings_t forged = *bindings;
        forged.identity = (uintptr_t)&forged;
        CHECK(wl_columnar_eval_private_binding_get(&forged, 0, &name,
            &relation) == EINVAL);
        wl_columnar_eval_private_bindings_t *live =
            (wl_columnar_eval_private_bindings_t *)bindings;
        live->generation++;
        CHECK(wl_columnar_eval_private_binding_get(bindings, 0, &name,
            &relation) == EINVAL);
        live->generation--;
        CHECK(!wl_columnar_eval_private_binding_get(bindings, 0, &name,
            &relation));
        observed_multi_authenticated = true;
    }
    if (phase == observed_multi_stop_phase &&
        index == observed_multi_stop_index
        && (!observed_multi_stop_in_child || bindings)){
        control = observed_multi_semantic_stop_target(control, phase);
        wl_columnar_session_test_observed_transaction_checkpoint = NULL;
        if (observed_multi_stop_work)
            CHECK(wl_evaluation_control_charge(control, UINT64_MAX)
                == WL_EVALUATION_CONTROL_WORK_LIMIT);
        else
            wl_evaluation_control_request_cancel(control);
    }
}

typedef struct {
    char name[384];
    int64_t row[257];
    uint32_t width;
    int diff;
} observed_multi_event_t;
typedef struct {
    observed_multi_event_t events[128];
    unsigned count;
    wl_evaluation_control_t *cancel_control;
} observed_multi_capture_t;

static void
observed_multi_capture(const char *name, const int64_t *row, uint32_t width,
    int diff, void *data)
{
    observed_multi_capture_t *capture = data;
    CHECK(capture->count < 128 && width <= 257 && strlen(name) < 384);
    observed_multi_event_t *event = &capture->events[capture->count++];
    memset(event, 0, sizeof(*event));
    strcpy(event->name, name);
    memcpy(event->row, row, width * sizeof(*row));
    event->width = width; event->diff = diff;
    if (capture->count == 1 && capture->cancel_control)
        wl_evaluation_control_request_cancel(capture->cancel_control);
}

static int
observed_multi_order(const void *a, const void *b)
{
    const observed_multi_event_t *left = a, *right = b;
    int rc = strcmp(left->name, right->name);
    if (rc) return rc;
    if (left->width != right->width) return left->width < right->width ? -1 : 1;
    for (uint32_t i = 0; i < left->width; ++i)
        if (left->row[i] != right->row[i]) return left->row[i] <
                   right->row[i] ? -1 : 1;
    return (left->diff > right->diff) - (left->diff < right->diff);
}

static int
observed_multi_step(wl_session_t *session)
{
    for (unsigned i = 0; i < 1000000; ++i) {
        int rc = wl_session_step(session);
        if (rc != EAGAIN) return rc;
    }
    CHECK(false);
    return EINVAL;
}

static const char recursive_transaction_source[] =
    ".decl links(x:int64,y:int64)\n.decl seeds(x:int64,y:int64)\n"
    ".decl extra(x:int64,y:int64)\n.decl reach(x:int64,y:int64)\n"
    ".decl back(x:int64,y:int64)\n.decl result(x:int64,y:int64)\n"
    "reach(x,y) :- seeds(x,y).\nreach(x,y) :- extra(x,y).\n"
    "reach(x,z) :- back(x,y), links(y,z), x != z.\n"
    "back(x,y) :- reach(x,y).\nresult(x,y) :- back(x,y).\n";

static void
test_controlled_recursive_transaction(void)
{
    for (unsigned trial = 0; trial < 4; ++trial) {
        bool empty = trial == 1;
        wirelog_error_t error;
        wirelog_program_t *program =
            wirelog_parse_string(recursive_transaction_source, &error);
        CHECK(program);
        wl_plan_t *plan = NULL;
        CHECK(!wl_plan_from_program(program, &plan));
        wl_evaluation_control_t *control = NULL;
        CHECK(!wl_evaluation_control_create(0, &control));
        wl_session_options_t options;
        wl_session_options_init(&options); options.evaluation_control = control;
        wl_columnar_memory_resolution_t resolution = {
            .budget_bytes = WL_COLUMNAR_MEMORY_MIN_BUDGET,
            .usable_bytes = WL_COLUMNAR_MEMORY_MIN_BUDGET,
            .mode = WL_COLUMNAR_MEMORY_MODE_ENFORCING
        };
        wl_columnar_memory_governor_ref_t *governor =
            wl_columnar_memory_governor_ref_create(&resolution);
        CHECK(governor); options.memory_governor = governor;
        wl_session_t *session = NULL, *reference = NULL;
        CHECK(!wl_session_create_with_options(wl_backend_columnar(), plan, 1,
            &options, &session));
        CHECK(!wl_session_create(wl_backend_columnar(), plan, 1, &reference));
        int64_t links[] = {1, 2, 2, 3, 3, 4, 4, 2, 2, 3};
        int64_t seed[] = {0, 1};
        CHECK(!wl_session_insert(session, "links", links, 5, 2));
        CHECK(!wl_session_insert(reference, "links", links, 5, 2));
        if (!empty) {
            CHECK(!wl_session_insert(session, "seeds", seed, 1, 2));
            CHECK(!wl_session_insert(reference, "seeds", seed, 1, 2));
        }
        observed_multi_capture_t *actual = calloc(1, sizeof(*actual));
        observed_multi_capture_t *expected = calloc(1, sizeof(*expected));
        CHECK(actual && expected);
        wl_session_set_delta_cb(session, observed_multi_capture, actual);
        wl_session_set_delta_cb(reference, observed_multi_capture, expected);
        if (trial >= 2) {
            CHECK(!wl_evaluation_control_configure(control,
                UINT64_C(1000000000)));
            observed_multi_stop_phase = trial == 2 ? 19 : 21;
            observed_multi_stop_index = 0;
            observed_multi_stop_work = trial == 3;
            wl_columnar_session_test_observed_transaction_checkpoint =
                observed_multi_stop;
        }
        int rc = observed_multi_step(session);
        if (trial >= 2) {
            CHECK(!wl_columnar_session_test_observed_transaction_checkpoint);
            CHECK(rc ==
                (trial ==
                2 ? WL_EVALUATION_CONTROL_CANCELLED :
                WL_EVALUATION_CONTROL_WORK_LIMIT));
            CHECK(!actual->count &&
                !session_find_rel((wl_col_session_t *)session, "reach"));
            observed_multi_stop_work = false;
            CHECK(!wl_evaluation_control_reset(control));
            CHECK(!wl_evaluation_control_configure(control, 0));
            rc = observed_multi_step(session);
        }
        if (rc) fprintf(stderr, "recursive transaction rc=%d empty=%u\n", rc,
                empty);
        CHECK(!rc && !wl_session_step(reference));
        CHECK(actual->count == expected->count);
        CHECK(actual->count == (empty ? 0 : 12));
        qsort(actual->events, actual->count, sizeof(actual->events[0]),
            observed_multi_order);
        qsort(expected->events, expected->count, sizeof(expected->events[0]),
            observed_multi_order);
        CHECK(!memcmp(actual->events, expected->events,
            actual->count * sizeof(actual->events[0])));
        const char *heads[] = {"reach", "back", "result"};
        for (unsigned h = 0; h < 3; ++h) {
            col_rel_t *a = session_find_rel((wl_col_session_t *)session,
                    heads[h]);
            col_rel_t *b = session_find_rel((wl_col_session_t *)reference,
                    heads[h]);
            CHECK(a && a->ncols == 2 && a->nrows == (b ? b->nrows : 0));
            for (uint32_t r = 0; r < a->nrows; ++r)
                for (uint32_t c = 0; c < 2;
                    ++c) CHECK(a->columns[c][r] == b->columns[c][r]);
        }
        wl_session_destroy(session); wl_session_destroy(reference);
        wl_evaluation_control_release(control); wl_plan_free(plan);
        wirelog_program_free(program);
        CHECK(!wl_columnar_memory_reserved(wl_columnar_memory_governor_ref_get(
                governor)));
        wl_columnar_memory_governor_ref_release(governor);
        free(actual); free(expected);
    }
}

static unsigned frontier_round, frontier_full, frontier_reads, frontier_smaller,
    frontier_empty, frontier_parent_phase, frontier_stop_phase,
    frontier_work_hits;
static bool frontier_stopped, frontier_stop_work, frontier_internal_stop;
static unsigned frontier_selected_op, frontier_first_branch,
    frontier_late_reads,
    frontier_back_reads, frontier_mirror_reads, frontier_audit_hits;

extern int wl_columnar_session_test_retirement_view(const wl_col_session_t *,
    uint64_t[16]);
extern void (*wl_columnar_session_test_retirement_checkpoint)(
    wl_evaluation_control_t *, unsigned, unsigned, uint32_t, const col_rel_t *);

static wl_evaluation_control_t *
observed_multi_semantic_stop_target(wl_evaluation_control_t *funding,
    unsigned phase)
{
    const observed_multi_stop_context_t *c = observed_multi_stop_context;
    if (!c || (phase != 22 && phase != 23)) return funding;
    uint64_t main[16], progress[16], consumed = UINT64_MAX;
    CHECK(c->session && c->original
        && c->session->evaluation_control == c->original
        && funding != c->original && c->original_identity
        && wl_evaluation_control_identity(c->original) == c->original_identity
        && !wl_columnar_session_test_main_view(
            (wl_col_session_t *)c->session, main)
        && !wl_columnar_session_test_retirement_view(
            (wl_col_session_t *)c->session, progress));
    /* These exact source22/23 callsites identify role2/action1 and a
     * positive Tx round. The MAIN view does not expose those fields. */
    CHECK(main[0] && main[1] == 3 && main[2] == 2 && main[3] && main[4]
        && main[8] && !main[15] && main[9] == (uintptr_t)funding
        && main[6] &&
        main[6] == wl_evaluation_control_active_attempt_id(funding)
        && main[7] == wl_evaluation_control_identity(funding)
        && !wl_evaluation_control_test_active_consumed(funding, main[6],
        &consumed) && !consumed);
    CHECK(progress[3] == 21 && progress[1]
        && progress[1] == wl_evaluation_control_active_attempt_id(c->original)
        && progress[6] == main[6] && !(progress[10] & 1u)
        && progress[13] == (phase == 22 ? 6u : 13u));
    /* At23 the relation header has already been freed. Read only the
     * external progress metadata above, never the retired target. */
    return c->original;
}

typedef struct {
    uint64_t ordinal, relation_identity;
    uintptr_t target_bits;
    uint32_t index;
    unsigned header_frees, physical_completions, final_acks;
    bool active, physical_seen;
} frontier_retirement_occurrence_t;

typedef struct frontier_stop_context {
    uint64_t original_identity;
    wl_session_t *session;
    wl_evaluation_control_t *original;
    uint64_t original_id, main_identity, stopped_id, target_ordinal,
        next_ordinal;
    uint64_t clear_id;
    unsigned stopped_reports;
    bool financial, tracking, recovered, target_done;
    frontier_retirement_occurrence_t current, finished;
    wl_evaluation_control_report_t original_before, stopped_report;
    void (*previous_observed)(wl_evaluation_control_t *, unsigned, uint32_t,
        const wl_columnar_eval_private_bindings_t *);
    void (*previous_constructor)(wl_evaluation_control_t *, unsigned);
    void (*previous_row)(wl_evaluation_control_t *, uint64_t);
    void (*previous_retirement)(wl_evaluation_control_t *, unsigned, unsigned,
        uint32_t, const col_rel_t *);
    controlled_recursive_main_hook_t previous_advanced;
    void (*previous_report)(const wl_col_session_t *, unsigned, unsigned,
        wl_evaluation_control_report_t, int);
    struct frontier_stop_context *previous;
} frontier_stop_context_t;
static frontier_stop_context_t *frontier_stop_context;

static void
frontier_retirement_checkpoint(wl_evaluation_control_t *funding, unsigned role,
    unsigned action, uint32_t index, const col_rel_t *target)
{
    frontier_stop_context_t *c = frontier_stop_context;
    if (c && c->tracking && role == 2) {
        uint64_t main[16];
        CHECK(!wl_columnar_session_test_main_view(
                (wl_col_session_t *)c->session,
                main));
        CHECK(main[0] && main[2] == 2 && main[3] && main[4] && main[8]
            && main[9] == (uintptr_t)funding
            && main[6] == wl_evaluation_control_active_attempt_id(funding)
            && main[7] == wl_evaluation_control_identity(funding));
        if (!c->main_identity) c->main_identity = main[7];
        CHECK(c->main_identity == main[7]);
        uint64_t id = wl_evaluation_control_active_attempt_id(c->original);
        if (!c->original_id) {
            CHECK(id); c->original_id = id;
        }
        CHECK(id == c->original_id
            || (!c->financial && frontier_stopped && !id));
        if (action == 1) {
            /* This sole target read precedes initialization and physical free.
             * The monotonic occurrence distinguishes reused progress storage. */
            CHECK(target && target->relation_identity);
            if (!c->current.active) {
                c->current = (frontier_retirement_occurrence_t){
                    .ordinal = ++c->next_ordinal,
                    .relation_identity = target->relation_identity,
                    .target_bits = (uintptr_t)target, .index = index,
                    .active = true
                };
            } else CHECK(c->current.target_bits == (uintptr_t)target
                    && c->current.relation_identity == target->relation_identity
                    && c->current.index == index);
        } else if (action == 6) {
            CHECK(c->current.active && c->current.index == index && !target);
            c->clear_id = main[6];
        }
    }
    if (c && c->previous_retirement
        && c->previous_retirement != frontier_retirement_checkpoint)
        c->previous_retirement(funding, role, action, index, target);
}

static void
frontier_main_advanced(wl_col_session_t *session,
    wl_evaluation_control_t *funding, uint64_t id, unsigned recipient,
    unsigned before, unsigned after, int result)
{
    frontier_stop_context_t *c = frontier_stop_context;
    if (c && c->tracking && &session->base == c->session
        && recipient == WL_COLUMNAR_SESSION_MAIN_SCALAR
        && c->current.active) {
        uint64_t progress[16];
        CHECK(!wl_columnar_session_test_retirement_view(session, progress));
        CHECK(wl_evaluation_control_identity(funding) == c->main_identity);
        /* Scalar11 is the actual header free and persists phase13 before
         * return. No retired-target dereference is needed at or after it. */
        if (before == 11 && after == 13)
            CHECK(++c->current.header_frees == 1);
        if ((progress[10] & 1u) && !c->current.physical_seen) {
            c->current.physical_seen = true;
            CHECK(++c->current.physical_completions == 1);
        }
        if (c->financial && c->target_ordinal == c->current.ordinal
            && c->stopped_reports && id > c->stopped_id)
            c->recovered = true;
    }
    if (c && c->previous_advanced &&
        c->previous_advanced != frontier_main_advanced)
        c->previous_advanced(session, funding, id, recipient, before, after,
            result);
}

static void
frontier_main_report(const wl_col_session_t *session, unsigned recipient,
    unsigned action, wl_evaluation_control_report_t report, int result)
{
    frontier_stop_context_t *c = frontier_stop_context;
    if (c && c->tracking && &session->base == c->session
        && recipient == WL_COLUMNAR_SESSION_MAIN_SCALAR
        && action == 1 && c->current.active) {
        uint64_t main[16], progress[16];
        CHECK(!wl_columnar_session_test_main_view(session, main)
            && !wl_columnar_session_test_retirement_view(session, progress));
        CHECK(main[7] == c->main_identity && main[6] == report.attempt_id
            && !main[10] && !main[11]);
        if (c->financial && c->target_ordinal == c->current.ordinal
            && report.attempt_id == c->stopped_id) {
            int stop = frontier_stop_work ? WL_EVALUATION_CONTROL_WORK_LIMIT :
                WL_EVALUATION_CONTROL_CANCELLED;
            CHECK(++c->stopped_reports == 1 && report.limit == 256
                && !report.consumed && report.stop_reason == stop
                && !report.execution_status && !report.cleanup_status
                && report.result == stop && result == stop);
            c->stopped_report = report;
            wl_evaluation_control_report_t original;
            CHECK(wl_evaluation_control_active_attempt_id(c->original)
                == c->original_id
                && !wl_evaluation_control_report(c->original, &original)
                && wl_test_completed_step_report_equal(&original,
                &c->original_before));
        }
        /* This hook is AFTER actual FINISH/report/Source TAKE. A successful
         * sparse invalidation action, not each clear chunk, is the final ACK. */
        if (c->clear_id == report.attempt_id && !result) {
            CHECK(!report.result && report.limit == 256 &&
                report.consumed == 256
                && c->current.physical_seen && !(progress[10] & 1u)
                && c->current.header_frees == 1
                && c->current.physical_completions == 1
                && ++c->current.final_acks == 1);
            if (c->target_ordinal == c->current.ordinal) {
                CHECK(!c->target_done);
                c->finished = c->current; c->target_done = true;
            }
            c->current.active = false; c->clear_id = 0;
        }
    }
    if (c && c->previous_report && c->previous_report != frontier_main_report)
        c->previous_report(session, recipient, action, report, result);
}

static void
frontier_request_stop(wl_evaluation_control_t *control)
{
    frontier_stop_context_t *c = frontier_stop_context;
    if (c && (frontier_stop_phase == 22 || frontier_stop_phase == 23)) {
        uint64_t main[16], progress[16], consumed = UINT64_MAX;
        /* Only these two actual source callsites identify role2/action1
         * and a positive Tx round; the16-word MAIN view supplies no such fields. */
        CHECK(c->tracking && c->session->evaluation_control == c->original
            && c->original_identity
            && wl_evaluation_control_identity(c->original) ==
            c->original_identity
            && control != c->original
            && !wl_columnar_session_test_main_view(
                (wl_col_session_t *)c->session, main)
            && !wl_columnar_session_test_retirement_view(
                (wl_col_session_t *)c->session, progress));
        CHECK(main[0] && main[1] == 3 && main[2] == 2 && main[3] && main[4]
            && main[8] && main[9] == (uintptr_t)control
            && main[7] == c->main_identity
            && main[6] == wl_evaluation_control_active_attempt_id(control)
            && main[7] == wl_evaluation_control_identity(control)
            && c->current.active && c->current.ordinal
            && progress[3] == 21 && progress[8] == c->current.index
            && frontier_round > 0
            && c->original_id
            && wl_evaluation_control_active_attempt_id(c->original) ==
            c->original_id
            && !wl_evaluation_control_test_active_consumed(control, main[6],
            &consumed)
            && !consumed);
        CHECK(c->current.header_frees == (frontier_stop_phase == 23 ? 1u : 0u));
        c->target_ordinal = c->current.ordinal; c->stopped_id = main[6];
        if (!c->financial) control = c->original;
    }
    frontier_stopped = true;
    if (frontier_stop_work)
        CHECK(wl_evaluation_control_charge(control, UINT64_MAX)
            == WL_EVALUATION_CONTROL_WORK_LIMIT);
    else wl_evaluation_control_request_cancel(control);
}

/* Probe only live transaction records; copied stale fields are never followed. */
static void
frontier_map_authority(const wl_columnar_eval_private_bindings_t *bindings)
{
    CHECK(bindings && wl_columnar_session_observed_bindings_authorized(
            bindings->session, bindings));
    const wl_plan_relation_t *plan = bindings->plan;
    col_rel_t *out = (col_rel_t *)(uintptr_t)1;
    wl_columnar_eval_private_bindings_t stale = *bindings;
    stale.generation++;
    CHECK(wl_columnar_session_delta_source(bindings->session, &stale,
        plan->ops, &out) == EINVAL && !out);
    wl_columnar_eval_private_bindings_t *live =
        (wl_columnar_eval_private_bindings_t *)bindings;
    uint64_t generation = live->generation;
    live->generation++;
    CHECK(wl_columnar_session_delta_source(bindings->session, bindings,
        plan->ops, &out) == EINVAL && !out);
    live->generation = generation;
    uint64_t attempt = live->attempt_id;
    live->attempt_id++;
    CHECK(wl_columnar_session_delta_source(bindings->session, bindings,
        plan->ops, &out) == EINVAL && !out);
    live->attempt_id = attempt;
    const wl_plan_op_t *misaligned = (const wl_plan_op_t *)
        ((const unsigned char *)plan->ops + 1);
    CHECK(wl_columnar_session_delta_source(bindings->session, bindings,
        misaligned, &out) == EINVAL && !out);
    CHECK(wl_columnar_session_delta_source(bindings->session, bindings,
        plan->ops + plan->op_count, &out) == EINVAL && !out);
    wl_plan_op_t copied = plan->ops[0];
    CHECK(wl_columnar_session_delta_source(bindings->session, bindings,
        &copied, &out) == EINVAL && !out);
    const wl_plan_t *public_plan = bindings->session->plan;
    for (uint32_t si = 0; si < public_plan->stratum_count; ++si)
        for (uint32_t ri = 0; ri < public_plan->strata[si].relation_count;
            ++ri){
            const wl_plan_relation_t *other =
                &public_plan->strata[si].relations[ri];
            if (strcmp(other->name, plan->name) && other->ops)
                CHECK(wl_columnar_session_delta_source(bindings->session,
                    bindings, other->ops, &out) == EINVAL && !out);
        }
    const wl_plan_op_t *tail = &plan->ops[plan->op_count - 3];
    CHECK(tail->op == WL_PLAN_OP_VARIABLE && !strcmp(tail->relation_name,
        plan->name));
    CHECK(!wl_columnar_session_delta_source(bindings->session, bindings, tail,
        &out) && !out);
    CHECK(wl_columnar_session_observed_bindings_authorized(bindings->session,
        bindings));
}

static void
frontier_checkpoint(wl_evaluation_control_t *control, unsigned phase,
    uint32_t progress, const wl_columnar_eval_private_bindings_t *bindings)
{
    if (frontier_stop_context && frontier_stop_context->previous_observed
        && frontier_stop_context->previous_observed != frontier_checkpoint)
        frontier_stop_context->previous_observed(control, phase, progress,
            bindings);
    frontier_parent_phase = phase;
    bool later_branch = false;
    if (phase == 37) {
        if (frontier_round != progress) frontier_first_branch = UINT_MAX;
        frontier_round = progress;
    }
    if (phase == 39) {
        frontier_selected_op = progress;
        if (!strcmp(bindings->plan->name, "reach")) {
            if (frontier_first_branch ==
                UINT_MAX) frontier_first_branch = progress;
            else if (frontier_first_branch != progress) {
                later_branch = true; frontier_late_reads++;
            }
        }
    }
    if (phase == 38) frontier_full = progress;
    if (phase == 36) {
        frontier_map_authority(bindings);
        const wl_plan_op_t *selected =
            &bindings->plan->ops[frontier_selected_op];
        const char *source_name = selected->op == WL_PLAN_OP_VARIABLE
            ? selected->relation_name : selected->right_relation;
        if (!strcmp(bindings->plan->name, "reach")) {
            if (!strcmp(source_name, "back")) frontier_back_reads++;
            if (!strcmp(source_name, "mirror")) frontier_mirror_reads++;
        }
        frontier_reads++;
        if (frontier_round && progress < frontier_full) frontier_smaller++;
        if (frontier_round && !progress && frontier_full) frontier_empty++;
    }
    if (frontier_stopped || phase != frontier_stop_phase ||
        frontier_internal_stop)
        return;
    if ((phase == 36 || phase == 21) && frontier_round < 2) return;
    if (phase == 39 && (!later_branch || frontier_round < 2)) return;
    if (phase == 40 && ++frontier_audit_hits < 2) return;
    if (phase == 8 && progress != 2) return; /* downstream consumer */
    frontier_request_stop(control);
}

static void
frontier_constructor_checkpoint(wl_evaluation_control_t *control, unsigned part)
{
    if (frontier_stop_context && frontier_stop_context->previous_constructor
        && frontier_stop_context->previous_constructor !=
        frontier_constructor_checkpoint)
        frontier_stop_context->previous_constructor(control, part);
    if (!frontier_stopped && frontier_internal_stop && frontier_stop_phase == 32
        && frontier_parent_phase == 32) frontier_request_stop(control);
}

static void
frontier_row_checkpoint(wl_evaluation_control_t *control, uint64_t work)
{
    if (frontier_stop_context && frontier_stop_context->previous_row
        && frontier_stop_context->previous_row != frontier_row_checkpoint)
        frontier_stop_context->previous_row(control, work);
    if (!frontier_stopped && frontier_internal_stop && frontier_stop_phase == 35
        && frontier_parent_phase == 35 && ++frontier_work_hits == 3)
        frontier_request_stop(control);
}

static char *
frontier_source(unsigned shape)
{
    if (shape == 4) {
        char *text = calloc(1, 8192); CHECK(text);
        size_t used = 0; char tuple[256] = {0}; size_t n = 0;
        for (unsigned c = 0; c < 17; ++c)
            n += (size_t)snprintf(tuple + n, sizeof(tuple) - n, "%sx%u",
                    c ? "," : "", c);
        const char *names[] = {"seeds", "extra", "reach", "back", "result"};
        for (unsigned i = 0; i < 5; ++i) {
            used += (size_t)snprintf(text + used, 8192 - used, ".decl %s(",
                    names[i]);
            for (unsigned c = 0; c < 17; ++c)
                used += (size_t)snprintf(text + used, 8192 - used,
                        "%sx%u:int64", c ? "," : "", c);
            used += (size_t)snprintf(text + used, 8192 - used, ")\n");
        }
        snprintf(text + used, 8192 - used,
            "reach(%s) :- seeds(%s).\nreach(%s) :- extra(%s).\n"
            "reach(%s) :- back(%s).\nback(%s) :- reach(%s).\n"
            "result(%s) :- back(%s).\n", tuple, tuple, tuple, tuple,
            tuple, tuple, tuple, tuple, tuple, tuple);
        return text;
    }
    const char *rule = shape == 1
        ? "reach(x,z) :- links(x,y), back(y,z), x != z.\n"
        : shape == 2 ? "reach(x,z) :- reach(x,y), links(y,z), x != z.\n"
        : shape == 5 ? "reach(x,z) :- back(x,y), reach(y,z), x != z.\n"
        : "reach(x,z) :- back(x,y), links(y,z), x != z.\n";
    char *text = calloc(1, 4096); CHECK(text);
    snprintf(text, 4096,
        ".decl links(x:int64,y:int64)\n.decl seeds(x:int64,y:int64)\n"
        ".decl extra(x:int64,y:int64)\n.decl reach(x:int64,y:int64)\n"
        "%s.decl result(x:int64,y:int64)\n"
        "reach(x,y) :- seeds(x,y).\nreach(x,y) :- extra(x,y).\n%s%s%s",
        shape == 2 ? "" : ".decl back(x:int64,y:int64)\n", rule,
        shape == 3 ? "reach(x,z) :- links(x,y), back(y,z), x != z.\n" : "",
        shape == 2 ? "result(x,y) :- reach(x,y).\n"
            : "back(x,y) :- reach(x,y).\nresult(x,y) :- back(x,y).\n");
    return text;
}

static void
frontier_check_parity(wl_session_t *session, wl_session_t *reference,
    observed_multi_capture_t *actual, observed_multi_capture_t *expected,
    bool single)
{
    CHECK(actual->count == expected->count);
    qsort(actual->events, actual->count, sizeof(actual->events[0]),
        observed_multi_order);
    qsort(expected->events, expected->count, sizeof(expected->events[0]),
        observed_multi_order);
    CHECK(!memcmp(actual->events, expected->events,
        actual->count * sizeof(actual->events[0])));
    const char *names[] = {"reach", "back", "result"};
    for (unsigned i = 0; i < 3; ++i) {
        if (single && i == 1) continue;
        const col_rel_t *a = session_find_rel((wl_col_session_t *)session,
                names[i]);
        const col_rel_t *b = session_find_rel((wl_col_session_t *)reference,
                names[i]);
        CHECK(a && b && a->ncols == b->ncols && a->nrows == b->nrows);
        for (uint32_t r = 0; r < a->nrows; ++r)
            for (uint32_t c = 0; c < a->ncols; ++c)
                CHECK(a->columns[c][r] == b->columns[c][r]);
    }
}

static void
test_controlled_recursive_frontiers(void)
{
    for (unsigned shape = 0; shape < 6; ++shape) {
        for (unsigned observed = 0; observed < 2; ++observed) {
            char *source = frontier_source(shape);
            wirelog_error_t error;
            wirelog_program_t *program = wirelog_parse_string(source, &error);
            free(source); CHECK(program);
            wl_plan_t *plan = NULL;
            CHECK(!wl_plan_from_program(program, &plan));
            wl_plan_t *owned_plan = plan, unrewritten;
            wl_plan_stratum_t *strata = NULL;
            /* The default nonlinear rewrite is still an explicit refusal.
             * Exercise the existing unrewritten full-round fallback using a
             * borrowed view of compiler-recorded bodies, without changing
             * ownership or claiming the optimized K_FUSION route. */
            if (shape == 5) {
                unrewritten = *plan;
                strata = malloc(plan->stratum_count * sizeof(*strata));
                CHECK(strata);
                memcpy(strata, plan->strata,
                    plan->stratum_count * sizeof(*strata));
                for (uint32_t si = 0; si < plan->stratum_count; ++si) {
                    if (!strata[si].is_recursive) continue;
                    wl_plan_relation_t *rels =
                        malloc(strata[si].relation_count * sizeof(*rels));
                    CHECK(rels);
                    memcpy(rels, strata[si].relations,
                        strata[si].relation_count * sizeof(*rels));
                    strata[si].relations = rels;
                    for (uint32_t r = 0; r < strata[si].relation_count; ++r) {
                        rels[r].ops = strata[si].bodies[r].ops;
                        rels[r].op_count = strata[si].bodies[r].op_count;
                    }
                }
                unrewritten.strata = strata; plan = &unrewritten;
            }
            wl_evaluation_control_t *control = NULL;
            CHECK(!wl_evaluation_control_create(0, &control));
            wl_columnar_memory_resolution_t resolution = {
                .budget_bytes = WL_COLUMNAR_MEMORY_MIN_BUDGET,
                .usable_bytes = WL_COLUMNAR_MEMORY_MIN_BUDGET,
                .mode = WL_COLUMNAR_MEMORY_MODE_ENFORCING
            };
            wl_columnar_memory_governor_ref_t *governor =
                wl_columnar_memory_governor_ref_create(&resolution);
            CHECK(governor);
            wl_session_options_t options; wl_session_options_init(&options);
            options.evaluation_control = control;
            options.memory_governor = governor;
            wl_session_t *session = NULL, *reference = NULL;
            CHECK(!wl_session_create_with_options(wl_backend_columnar(), plan,
                1, &options, &session));
            CHECK(!wl_session_create(wl_backend_columnar(), plan, 1,
                &reference));
            ((wl_col_session_t *)reference)->diff_enabled = false;
            observed_multi_capture_t *actual = calloc(1, sizeof(*actual)),
                *expected = calloc(1, sizeof(*expected));
            CHECK(actual && expected);
            if (observed) {
                wl_session_set_delta_cb(session, observed_multi_capture,
                    actual);
                wl_session_set_delta_cb(reference, observed_multi_capture,
                    expected);
            }
            int64_t seeds[34] = {1, 2, 2, 3}, extra[17] = {-1, 2};
            uint32_t width = shape == 4 ? 17 : 2;
            if (shape == 4) for (unsigned c = 0; c < 17; ++c) {
                    seeds[c] = (int64_t)c; seeds[c + 17] = 100 + (int64_t)c;
                    extra[c] = 100 + (int64_t)c;
                }
            const int64_t links[] = {1, 2, 2, 3, 3, 1, 3, 4, 2, 3};
            if (shape != 4) {
                CHECK(!wl_session_insert(session, "links", links, 5, 2));
                CHECK(!wl_session_insert(reference, "links", links, 5, 2));
            }
            CHECK(!wl_session_insert(session, "seeds", seeds, 2, width));
            CHECK(!wl_session_insert(reference, "seeds", seeds, 2, width));
            CHECK(!wl_session_insert(session, "extra", extra, 1, width));
            CHECK(!wl_session_insert(reference, "extra", extra, 1, width));
            for (unsigned cycle = 0; cycle < 3; ++cycle) {
                int64_t added[17] = {4, 5};
                if (shape == 1) added[1] = 1;
                if (shape == 4) for (unsigned c = 0; c < 17;
                        ++c) added[c] = 200 + (int64_t)c;
                const char *input = shape == 4 ? "seeds" : "links";
                if (cycle == 1) {
                    CHECK(!wl_session_insert(session, input, added, 1, width));
                    CHECK(!wl_session_insert(reference, input, added, 1,
                        width));
                } else if (cycle == 2) {
                    CHECK(!wl_session_remove(session, input, added, 1, width));
                    CHECK(!wl_session_remove(reference, input, added, 1,
                        width));
                }
                actual->count = expected->count = 0;
                frontier_round = frontier_full = frontier_reads =
                    frontier_smaller = frontier_empty = 0;
                frontier_stop_phase = UINT_MAX;
                frontier_stopped = frontier_internal_stop = false;
                wl_columnar_session_test_observed_transaction_checkpoint =
                    frontier_checkpoint;
                int rc = observed_multi_step(session);
                wl_columnar_session_test_observed_transaction_checkpoint = NULL;
                if (rc) fprintf(stderr,
                        "frontier shape=%u observed=%u cycle=%u rc=%d\n", shape,
                        observed, cycle, rc);
                CHECK(!rc && !wl_session_step(reference));
                CHECK(shape == 5 ? !frontier_reads : frontier_reads != 0);
                if (shape != 5) {
                    CHECK(frontier_smaller);
                    if (shape != 2) CHECK(frontier_empty);
                }
                frontier_check_parity(session, reference, actual, expected,
                    shape == 2);
                unsigned delivered = actual->count;
                CHECK(!observed_multi_step(session) &&
                    actual->count == delivered);
            }
            CHECK(!wl_session_try_destroy(&session));
            wl_session_destroy(reference);
            wl_evaluation_control_release(control);
            if (strata) {
                for (uint32_t si = 0; si < owned_plan->stratum_count; ++si)
                    if (strata[si].is_recursive) free(
                            (void *)strata[si].relations);
                free(strata);
            }
            wl_plan_free(owned_plan); wirelog_program_free(program);
            CHECK(!wl_columnar_memory_reserved(
                    wl_columnar_memory_governor_ref_get(governor)));
            wl_columnar_memory_governor_ref_release(governor); free(actual);
            free(expected);
        }
    }
}

static void
frontier_stop_cases(bool financial)
{
    const unsigned phases[] = {42, 41, 40, 29, 30, 31, 32, 33, 34, 35, 36, 39,
                               21, 22, 23, 8, 14};
    for (unsigned point = 0; point < sizeof(phases)/sizeof(phases[0]);
        ++point){
        if (financial && phases[point] != 22 && phases[point] != 23) continue;
        for (unsigned outcome = 0; outcome < 2; ++outcome) {
            wirelog_error_t error;
            char *source = frontier_source(3);
            wirelog_program_t *program = wirelog_parse_string(source, &error);
            free(source);
            CHECK(program);
            wl_plan_t *plan = NULL;
            CHECK(!wl_plan_from_program(program, &plan));
            wl_evaluation_control_t *control = NULL;
            CHECK(!wl_evaluation_control_create(0, &control));
            wl_columnar_memory_resolution_t resolution = {
                .budget_bytes = WL_COLUMNAR_MEMORY_MIN_BUDGET,
                .usable_bytes = WL_COLUMNAR_MEMORY_MIN_BUDGET,
                .mode = WL_COLUMNAR_MEMORY_MODE_ENFORCING
            };
            wl_columnar_memory_governor_ref_t *governor =
                wl_columnar_memory_governor_ref_create(&resolution);
            CHECK(governor);
            wl_session_options_t options; wl_session_options_init(&options);
            options.evaluation_control = control;
            options.memory_governor = governor;
            wl_session_t *session = NULL, *reference = NULL;
            CHECK(!wl_session_create_with_options(wl_backend_columnar(), plan,
                1, &options, &session));
            CHECK(!wl_session_create(wl_backend_columnar(), plan, 1,
                &reference));
            const int64_t edges[] = {1, 2, 2, 3, 3, 4}, seed[] = {0, 1},
                added[] = {4, 5};
            CHECK(!wl_session_insert(session, "links", edges, 3, 2));
            CHECK(!wl_session_insert(reference, "links", edges, 3, 2));
            CHECK(!wl_session_insert(session, "seeds", seed, 1, 2));
            CHECK(!wl_session_insert(reference, "seeds", seed, 1, 2));
            observed_multi_capture_t *actual = calloc(1, sizeof(*actual)),
                *expected = calloc(1, sizeof(*expected));
            CHECK(actual && expected);
            wl_session_set_delta_cb(session, observed_multi_capture, actual);
            wl_session_set_delta_cb(reference, observed_multi_capture,
                expected);
            CHECK(!observed_multi_step(session) && !wl_session_step(reference));
            const char *names[] = {"reach", "back", "result"};
            col_rel_t *old[3]; col_relation_snapshot_t snapshots[3];
            for (unsigned h = 0; h < 3; ++h) {
                old[h] = session_find_rel((wl_col_session_t *)session,
                        names[h]);
                snapshots[h] = wl_columnar_relation_snapshot(old[h]);
            }
            CHECK(!wl_session_insert(session, "links", added, 1, 2));
            CHECK(!wl_session_insert(reference, "links", added, 1, 2));
            actual->count = expected->count = 0;
            CHECK(!wl_evaluation_control_configure(control,
                UINT64_C(1000000000)));
            frontier_stop_phase = phases[point];
            frontier_stop_work = outcome != 0;
            frontier_stopped = false; frontier_round = frontier_work_hits = 0;
            frontier_first_branch = UINT_MAX; frontier_audit_hits = 0;
            frontier_internal_stop = phases[point] == 32 || phases[point] == 35;
            frontier_stop_context_t context = {
                .session = session, .original = control, .financial = financial,
                .original_identity = wl_evaluation_control_identity(control),
                .tracking = phases[point] == 22 || phases[point] == 23,
                .previous_observed =
                    wl_columnar_session_test_observed_transaction_checkpoint,
                .previous_constructor =
                    wl_columnar_relation_test_constructor_committed,
                .previous_row = wl_columnar_relation_test_work_checkpoint,
                .previous_retirement =
                    wl_columnar_session_test_retirement_checkpoint,
                .previous_advanced =
                    wl_columnar_session_test_main_action_advanced,
                .previous_report = wl_columnar_session_test_main_action_report,
                .previous = frontier_stop_context
            };
            CHECK(!wl_evaluation_control_report(control,
                &context.original_before));
            frontier_stop_context = &context;
            if (context.tracking) {
                wl_columnar_session_test_retirement_checkpoint =
                    frontier_retirement_checkpoint;
                wl_columnar_session_test_main_action_advanced =
                    frontier_main_advanced;
                wl_columnar_session_test_main_action_report =
                    frontier_main_report;
            }
            wl_columnar_session_test_observed_transaction_checkpoint =
                frontier_checkpoint;
            wl_columnar_relation_test_constructor_committed =
                frontier_constructor_checkpoint;
            wl_columnar_relation_test_work_checkpoint = frontier_row_checkpoint;
            int rc = observed_multi_step(session);
            wl_columnar_session_test_observed_transaction_checkpoint =
                context.previous_observed;
            wl_columnar_relation_test_constructor_committed =
                context.previous_constructor;
            wl_columnar_relation_test_work_checkpoint = context.previous_row;
            wl_columnar_session_test_retirement_checkpoint =
                context.previous_retirement;
            wl_columnar_session_test_main_action_advanced =
                context.previous_advanced;
            wl_columnar_session_test_main_action_report =
                context.previous_report;
            frontier_stop_context = context.previous;
            if (!frontier_stopped) fprintf(stderr,
                    "missed frontier stop phase=%u outcome=%u rc=%d\n",
                    phases[point], outcome, rc);
            CHECK(frontier_stopped);
            if (financial) {
                CHECK(!rc && context.stopped_reports == 1 && context.recovered
                    && context.target_done && context.finished.header_frees == 1
                    && context.finished.physical_completions == 1
                    && context.finished.final_acks == 1);
                wl_evaluation_control_report_t report;
                CHECK(!wl_evaluation_control_report(control, &report)
                    && report.attempt_id == context.original_id
                    && report.limit == UINT64_C(1000000000)
                    && report.stop_reason == WL_EVALUATION_CONTROL_NONE
                    && !report.execution_status && !report.cleanup_status
                    && !report.result &&
                    !wl_evaluation_control_active_attempt_id(control));
                CHECK(!((wl_col_session_t *)session)->cleanup_active
                    && !((wl_col_session_t *)session)->cleanup_pending
                    && !session->source_financial_head
                    && session->backend->session_controlled_step_state(session)
                    == WL_CONTROLLED_STEP_COMPLETE
                    && !wl_session_step(reference));
                frontier_check_parity(session, reference, actual, expected,
                    false);
                fprintf(stderr,
                    "frontier MAIN phase=%u work=%u allocation=%" PRIu64
                    " stopped_id=%" PRIu64 " consumed=%" PRIu64 " result=%d"
                    " occurrence=%" PRIu64 " free=%u physical=%u final_ack=%u\n",
                    phases[point], outcome, context.main_identity,
                    context.stopped_id,
                    context.stopped_report.consumed,
                    context.stopped_report.result,
                    context.finished.ordinal, context.finished.header_frees,
                    context.finished.physical_completions,
                    context.finished.final_acks);
            } else {
                CHECK(rc ==
                    (outcome ? WL_EVALUATION_CONTROL_WORK_LIMIT :
                    WL_EVALUATION_CONTROL_CANCELLED));
                CHECK(!actual->count &&
                    ((wl_col_session_t *)session)->pending_input_change);
                for (unsigned h = 0; h < 3; ++h) {
                    CHECK(session_find_rel((wl_col_session_t *)session,
                        names[h]) == old[h]);
                    CHECK(wl_columnar_relation_snapshot_equal(snapshots[h],
                        wl_columnar_relation_snapshot(old[h])));
                }
                CHECK(!wl_evaluation_control_reset(control));
                CHECK(!wl_evaluation_control_configure(control, 0));
                int retried = observed_multi_step(session);
                if (retried) fprintf(stderr,
                        "frontier retry phase=%u outcome=%u rc=%d\n",
                        phases[point], outcome, retried);
                CHECK(!retried && !wl_session_step(reference));
                frontier_check_parity(session, reference, actual, expected,
                    false);
            }
            CHECK(!wl_session_try_destroy(&session));
            wl_session_destroy(reference);
            wl_evaluation_control_release(control); wl_plan_free(plan);
            wirelog_program_free(program);
            CHECK(!wl_columnar_memory_reserved(
                    wl_columnar_memory_governor_ref_get(governor)));
            wl_columnar_memory_governor_ref_release(governor); free(actual);
            free(expected);
        }
    }
}

static void
test_controlled_recursive_frontier_stops(void)
{
    frontier_stop_cases(false);
}

/* The managed-merge acknowledgement MAIN recipient. Every MERGE_ACK action
 * runs under one MAIN grant and charges its whole action fee. */
enum {
    MERGE_ACK_MAIN_RECIPIENT = WL_COLUMNAR_SESSION_MAIN_MERGE_ACK,
    MERGE_ACK_MAIN_FEE = WL_COLUMNAR_MANAGED_MERGE_ACK_ACTION_WORK,
    /* MAIN action argument: 0 begins an acknowledgement, 1 steps it. */
    MERGE_ACK_MAIN_BEGIN = 0,
    MERGE_ACK_MAIN_STEP = 1,
    MERGE_ACK_MAIN_MAX = 4096
};

/* Action kinds of the healthy history's effective actions, by position. */
static unsigned char merge_ack_healthy_actions[MERGE_ACK_MAIN_MAX];

typedef struct {
    const wl_col_session_t *session;
    bool inject;
    unsigned effective, refused, cancelled, grants;
    unsigned targets[3], refusals[3], cancel_at;
    bool refusing, cancelling, cancel_done;
    bool refuse_after_stop;
    unsigned after_stop_refused, after_stop_effective;
    /* Pre-action cancels on the open MAIN grant, before the first charge:
     * at healthy positions in a normal history, or on the first grant after
     * the abort stop. */
    bool precancel, precancel_after_stop, precancelling;
    unsigned precancel_targets[2], precancel_action;
    bool precancel_done[2], record_healthy;
    unsigned precancelled, begun_cancels, after_stop_precancelled;
    controlled_recursive_main_hook_t previous_advanced;
    void (*previous_begun)(wl_col_session_t *, wl_evaluation_control_t *,
        uint64_t, unsigned, unsigned, bool);
    /* Effective actions per acknowledged merge, from the layout. Every
     * effective BEGIN must follow exactly that many effective actions of
     * the previous merge. */
    unsigned per_merge, begins, last_begin;
    bool count_after_stop, after_stop_began;
} merge_ack_main_probe_t;

static merge_ack_main_probe_t merge_ack_main_probe;

/* Effective MERGE_ACK actions that acknowledge one managed merge: BEGIN, one
 * action per retirement, one per retirement token, then the destructive
 * clear. The clear initializes each token atomic in its own action and
 * zeroes every gap before, between and after them one clear chunk per
 * action. Offsets are taken from an actual object. */
static unsigned
merge_ack_actions_per_merge(void)
{
    static wl_columnar_managed_candidate_merge_t m;
    const unsigned retirements = (unsigned)(sizeof(m.retirements)
        / sizeof(m.retirements[0]));
    const unsigned tokens = (unsigned)(sizeof(m.retirements[0].tokens)
        / sizeof(m.retirements[0].tokens[0]));
    const size_t chunk = WL_COLUMNAR_MANAGED_MERGE_ACK_CLEAR_CHUNK;
    const unsigned char *base = (const unsigned char *)&m;
    unsigned clear = 0;
    size_t cursor = 0;
    for (unsigned r = 0; r < retirements; ++r)
        for (unsigned t = 0; t < tokens; ++t) {
            const wl_columnar_memory_reservation_t *k =
                &m.retirements[r].tokens[t];
            const unsigned char *atomics[2] = {
                (const unsigned char *)&k->owner_bits,
                (const unsigned char *)&k->state
            };
            for (unsigned a = 0; a < 2u; ++a) {
                const size_t at = (size_t)(atomics[a] - base);
                CHECK(at >= cursor);
                clear += (unsigned)((at - cursor + chunk - 1u) / chunk) + 1u;
                cursor = at + sizeof(k->state);
            }
        }
    CHECK(cursor <= sizeof(m));
    clear += (unsigned)((sizeof(m) - cursor + chunk - 1u) / chunk);
    const unsigned per_merge = 1u + retirements + retirements * tokens
        + clear;
    CHECK(per_merge > 1u + retirements + retirements * tokens
        + 2u * retirements * tokens);
    return per_merge;
}

/* Refusal targets are positions in the healthy action sequence, so each
 * refused grant is retried by the same action. The middle target is refused
 * twice in a row. */
static uint64_t
merge_ack_main_limit(const wl_col_session_t *session, unsigned recipient,
    unsigned action, uint64_t capacity)
{
    merge_ack_main_probe_t *p = &merge_ack_main_probe;
    (void)action;
    if (session != p->session || recipient != MERGE_ACK_MAIN_RECIPIENT)
        return capacity;
    CHECK(capacity == WL_COLUMNAR_SESSION_MAIN_GRANT_WORK && !p->refusing
        && !p->cancelling && !p->precancelling);
    ++p->grants;
    if (p->refuse_after_stop && controlled_recursive_stop_fired
        && !p->after_stop_refused) {
        ++p->after_stop_refused;
        p->refusing = true;
        return MERGE_ACK_MAIN_FEE - 1u;
    }
    if (p->precancel_after_stop && controlled_recursive_stop_fired
        && !p->after_stop_precancelled) {
        ++p->after_stop_precancelled;
        p->precancelling = true; p->precancel_action = action;
        return capacity;
    }
    if (p->precancel) {
        for (unsigned t = 0; t < 2; ++t)
            if (p->effective == p->precancel_targets[t]
                && !p->precancel_done[t]) {
                /* The first target is a BEGIN, the second a STEP. */
                CHECK(action == (t ? MERGE_ACK_MAIN_STEP
                    : MERGE_ACK_MAIN_BEGIN));
                p->precancel_done[t] = true;
                p->precancelling = true; p->precancel_action = action;
            }
        return capacity;
    }
    if (p->inject) {
        for (unsigned t = 0; t < 3; ++t)
            if (p->effective == p->targets[t]
                && p->refusals[t] < (t == 1 ? 2u : 1u)) {
                ++p->refusals[t];
                p->refusing = true;
                return MERGE_ACK_MAIN_FEE - 1u;
            }
        p->cancelling = !p->cancel_done && p->effective == p->cancel_at;
    }
    return capacity;
}

/* After the action and before its report, a stop latched on the MAIN grant
 * cancels it without undoing the work the action already did. */
static void
merge_ack_main_advanced(wl_col_session_t *session,
    wl_evaluation_control_t *funding, uint64_t id, unsigned recipient,
    unsigned before, unsigned after, int result)
{
    merge_ack_main_probe_t *p = &merge_ack_main_probe;
    if (session == p->session && recipient == MERGE_ACK_MAIN_RECIPIENT
        && p->precancelling)
        CHECK(result == WL_EVALUATION_CONTROL_CANCELLED);
    if (session == p->session && recipient == MERGE_ACK_MAIN_RECIPIENT
        && p->cancelling && !result) {
        wl_evaluation_control_request_cancel(funding);
        CHECK(wl_evaluation_control_charge_attempt(funding, id, 0)
            == WL_EVALUATION_CONTROL_CANCELLED);
    }
    if (p->previous_advanced)
        p->previous_advanced(session, funding, id, recipient, before, after,
            result);
}

/* The cancel latches on the open MAIN grant before the action runs, so the
 * action's first charge observes it. */
static void
merge_ack_main_begun(wl_col_session_t *session,
    wl_evaluation_control_t *funding, uint64_t id, unsigned recipient,
    unsigned action, bool rebegun)
{
    merge_ack_main_probe_t *p = &merge_ack_main_probe;
    if (session == p->session && recipient == MERGE_ACK_MAIN_RECIPIENT
        && p->precancelling) {
        CHECK(rebegun);
        wl_evaluation_control_request_cancel(funding);
        ++p->begun_cancels;
    }
    if (p->previous_begun)
        p->previous_begun(session, funding, id, recipient, action, rebegun);
}

static void
merge_ack_main_report(const wl_col_session_t *session, unsigned recipient,
    unsigned action, wl_evaluation_control_report_t report, int result)
{
    merge_ack_main_probe_t *p = &merge_ack_main_probe;
    if (session != p->session || recipient != MERGE_ACK_MAIN_RECIPIENT) return;
    if (p->precancelling) {
        /* Cancelled before its first charge: nothing is spent, the stop is
         * a cancellation and the whole grant is left. */
        CHECK(result == WL_EVALUATION_CONTROL_CANCELLED && !report.consumed
            && report.stop_reason == WL_EVALUATION_CONTROL_CANCELLED
            && report.limit == WL_COLUMNAR_SESSION_MAIN_GRANT_WORK
            && action == p->precancel_action);
        p->precancelling = false; ++p->precancelled;
        return;
    }
    if (p->refusing) {
        /* One short of the fee: nothing is spent and the action is retried. */
        CHECK(result == WL_EVALUATION_CONTROL_WORK_LIMIT && !report.consumed);
        p->refusing = false; ++p->refused;
        return;
    }
    CHECK(report.consumed == MERGE_ACK_MAIN_FEE);
    if (p->cancelling) {
        p->cancelling = false; p->cancel_done = true; ++p->cancelled;
    } else {
        CHECK(!result);
    }
    if (p->record_healthy) {
        CHECK(p->effective < MERGE_ACK_MAIN_MAX);
        merge_ack_healthy_actions[p->effective] = (unsigned char)action;
    }
    if (action == MERGE_ACK_MAIN_BEGIN) {
        if (p->begins) CHECK(p->effective - p->last_begin == p->per_merge);
        ++p->begins; p->last_begin = p->effective;
    }
    if (p->count_after_stop && controlled_recursive_stop_fired) {
        /* Abort cleanup acknowledges the DONE merge from its BEGIN. */
        if (!p->after_stop_effective) CHECK(action == MERGE_ACK_MAIN_BEGIN);
        if (action == MERGE_ACK_MAIN_BEGIN) p->after_stop_began = true;
        ++p->after_stop_effective;
    }
    ++p->effective;
}

enum {
    MERGE_ACK_HISTORY_HEALTHY,
    MERGE_ACK_HISTORY_REFUSE,
    MERGE_ACK_HISTORY_PRECANCEL
};

/* Settled state of a MERGE_ACK history, compared across histories. */
typedef struct {
    unsigned effective, begins;
    wl_mem_ledger_snapshot_t ledger;
    wl_evaluation_control_report_t original;
} merge_ack_outcome_t;

static bool
merge_ack_outcome_settled_equal(const merge_ack_outcome_t *a,
    const merge_ack_outcome_t *b)
{
    return a->ledger.current_bytes == b->ledger.current_bytes
           && !memcmp(a->ledger.subsys_bytes, b->ledger.subsys_bytes,
               sizeof(a->ledger.subsys_bytes))
           && a->original.consumed == b->original.consumed
           && a->original.limit == b->original.limit
           && a->original.stop_reason == b->original.stop_reason
           && a->original.execution_status == b->original.execution_status
           && a->original.cleanup_status == b->original.cleanup_status
           && a->original.result == b->original.result;
}

static void
merge_ack_main_history(unsigned mode, unsigned healthy,
    merge_ack_outcome_t *out)
{
    const int64_t edges[] = { 1, 2, 2, 3, 3, 4 };
    const int64_t later_edge[] = { 4, 5 };
    wl_plan_t *plan = NULL;
    wirelog_program_t *program = NULL;
    wl_evaluation_control_t *control = NULL;
    wl_session_t *session = controlled_recursive_session(edges, 3, &plan,
            &program, &control);
    wl_col_session_t *columnar = (wl_col_session_t *)session;
    merge_ack_main_probe_t *p = &merge_ack_main_probe;
    memset(p, 0, sizeof(*p));
    p->session = columnar;
    p->per_merge = merge_ack_actions_per_merge();
    p->inject = mode == MERGE_ACK_HISTORY_REFUSE;
    p->precancel = mode == MERGE_ACK_HISTORY_PRECANCEL;
    p->record_healthy = mode == MERGE_ACK_HISTORY_HEALTHY;
    if (p->inject) {
        p->targets[0] = 0; p->targets[1] = healthy / 2u;
        p->targets[2] = healthy - 1u; p->cancel_at = healthy / 3u;
    }
    if (p->precancel) {
        /* The first acknowledgement BEGIN, and the first STEP from the
         * middle of the healthy history on. */
        CHECK(healthy <= MERGE_ACK_MAIN_MAX
            && merge_ack_healthy_actions[0] == MERGE_ACK_MAIN_BEGIN);
        p->precancel_targets[0] = 0; p->precancel_targets[1] = UINT_MAX;
        for (unsigned i = healthy / 2u; i < healthy; ++i)
            if (merge_ack_healthy_actions[i] == MERGE_ACK_MAIN_STEP) {
                p->precancel_targets[1] = i; break;
            }
        CHECK(p->precancel_targets[1] != UINT_MAX);
    }
    p->previous_advanced = wl_columnar_session_test_main_action_advanced;
    wl_columnar_session_test_main_limit = merge_ack_main_limit;
    wl_columnar_session_test_main_action_report = merge_ack_main_report;
    wl_columnar_session_test_main_action_advanced = merge_ack_main_advanced;
    p->previous_begun = wl_columnar_session_test_main_action_begun;
    wl_columnar_session_test_main_action_begun = merge_ack_main_begun;
    CHECK(!controlled_recursive_run(session, control));
    const col_rel_t *path = session_find_rel(columnar, "path");
    CHECK(path && path->nrows == 6);
    CHECK(!wl_session_insert(session, "edge", later_edge, 1, 2));
    CHECK(!wl_evaluation_control_reset(control));
    CHECK(!wl_evaluation_control_configure(control, 0));
    CHECK(!controlled_recursive_run(session, control));
    path = session_find_rel(columnar, "path");
    CHECK(path && path->nrows == 10 && !columnar->cleanup_active
        && !columnar->cleanup_pending);
    wl_columnar_session_test_main_limit = NULL;
    wl_columnar_session_test_main_action_report = NULL;
    wl_columnar_session_test_main_action_advanced = p->previous_advanced;
    wl_columnar_session_test_main_action_begun = p->previous_begun;
    CHECK(!p->refusing && !p->cancelling && !p->precancelling);
    if (p->inject) {
        CHECK(p->refusals[0] == 1u && p->refusals[1] == 2u
            && p->refusals[2] == 1u && p->refused == 4u
            && p->cancel_done && p->cancelled == 1u && !p->precancelled
            && p->grants == p->effective + p->refused);
    } else if (p->precancel) {
        CHECK(p->precancel_done[0] && p->precancel_done[1]
            && p->precancelled == 2u && p->begun_cancels == 2u
            && !p->refused && !p->cancelled
            && p->grants == p->effective + p->precancelled);
    } else {
        CHECK(!p->refused && !p->cancelled && !p->precancelled
            && p->grants == p->effective);
    }
    /* Every acknowledged merge took exactly its layout's actions. */
    CHECK(p->begins && p->effective - p->last_begin == p->per_merge
        && p->effective == p->begins * p->per_merge);
    memset(out, 0, sizeof(*out));
    out->effective = p->effective; out->begins = p->begins;
    wl_mem_ledger_snapshot(&columnar->mem_ledger, &out->ledger);
    CHECK(!wl_evaluation_control_report(control, &out->original));
    p->session = NULL;
    wl_session_destroy(session);
    wl_evaluation_control_release(control);
    wl_plan_free(plan);
    wirelog_program_free(program);
}

/* Actual recursive sessions acknowledge every managed merge through MAIN.
 * A refused or cancelled MERGE_ACK grant is neither replayed nor lost: the
 * injected run performs exactly the healthy run's effective actions and
 * publishes the same path. So does a run whose first BEGIN and a STEP from
 * the middle of the history on are cancelled on their open grant before
 * their first charge. Every acknowledged merge takes exactly the actions its
 * layout implies, and the ledger and original control settle as in the
 * healthy history. */
static void
test_controlled_recursive_merge_ack_main_stops(void)
{
    merge_ack_outcome_t healthy, refused, cancelled;
    merge_ack_main_history(MERGE_ACK_HISTORY_HEALTHY, 0, &healthy);
    printf("recursive MERGE_ACK: %u MAIN actions per healthy history, "
        "%u merges of %u actions\n", healthy.effective, healthy.begins,
        merge_ack_actions_per_merge());
    CHECK(healthy.effective >= 3u);
    merge_ack_main_history(MERGE_ACK_HISTORY_REFUSE, healthy.effective,
        &refused);
    merge_ack_main_history(MERGE_ACK_HISTORY_PRECANCEL, healthy.effective,
        &cancelled);
    /* Refusals and cancels neither replay nor drop an action, and leave the
     * ledger and the original control as the healthy history does. */
    CHECK(refused.effective == healthy.effective
        && refused.begins == healthy.begins
        && cancelled.effective == healthy.effective
        && cancelled.begins == healthy.begins);
    CHECK(merge_ack_outcome_settled_equal(&refused, &healthy)
        && merge_ack_outcome_settled_equal(&cancelled, &healthy));
}

/* A stop of the original control after a merge sends the recursive step to
 * its abort cleanup, which acknowledges the merge through MAIN as well. A
 * first MERGE_ACK grant there that is refused, or cancelled before its first
 * charge, is retried, the stopped epoch keeps the published path, and a
 * healthy retry completes it. */
enum {
    MERGE_ACK_ABORT_HEALTHY,
    MERGE_ACK_ABORT_REFUSE,
    MERGE_ACK_ABORT_PRECANCEL
};

static void
merge_ack_abort_history(unsigned mode, merge_ack_outcome_t *out)
{
    const bool precancel = mode == MERGE_ACK_ABORT_PRECANCEL;
    const int64_t edges[] = { 1, 2, 2, 3, 3, 4 };
    const int64_t later_edge[] = { 4, 5 };
    wl_plan_t *plan = NULL;
    wirelog_program_t *program = NULL;
    wl_evaluation_control_t *control = NULL;
    wl_session_t *session = controlled_recursive_session(edges, 3, &plan,
            &program, &control);
    wl_col_session_t *columnar = (wl_col_session_t *)session;
    CHECK(!controlled_recursive_run(session, control));
    const col_rel_t *old_path = session_find_rel(columnar, "path");
    CHECK(old_path && old_path->nrows == 6);
    CHECK(!wl_session_insert(session, "edge", later_edge, 1, 2));

    /* A finite original limit makes the checkpoint's exhaustion a WORK stop,
     * as in the other recursive stop cases. */
    CHECK(!wl_evaluation_control_configure(control, UINT64_C(1000000)));
    merge_ack_main_probe_t *p = &merge_ack_main_probe;
    memset(p, 0, sizeof(*p));
    p->session = columnar;
    p->refuse_after_stop = mode == MERGE_ACK_ABORT_REFUSE;
    p->precancel_after_stop = precancel;
    p->count_after_stop = true;
    p->per_merge = merge_ack_actions_per_merge();
    p->previous_advanced = wl_columnar_session_test_main_action_advanced;
    wl_columnar_session_test_main_limit = merge_ack_main_limit;
    wl_columnar_session_test_main_action_report = merge_ack_main_report;
    wl_columnar_session_test_main_action_advanced = merge_ack_main_advanced;
    p->previous_begun = wl_columnar_session_test_main_action_begun;
    wl_columnar_session_test_main_action_begun = merge_ack_main_begun;
    controlled_recursive_stop_phase =
        WL_COLUMNAR_SESSION_TEST_RECURSIVE_AFTER_MERGE;
    controlled_recursive_stop_fired = false;
    controlled_recursive_stop_enabled = true;
    controlled_recursive_session_under_test = columnar;
    wl_columnar_session_test_recursive_step_checkpoint =
        controlled_recursive_stop_checkpoint;
    int rc = controlled_recursive_run(session, control);
    wl_columnar_session_test_recursive_step_checkpoint = NULL;
    controlled_recursive_session_under_test = NULL;
    controlled_recursive_stop_enabled = false;
    wl_columnar_session_test_main_limit = NULL;
    wl_columnar_session_test_main_action_report = NULL;
    wl_columnar_session_test_main_action_advanced = p->previous_advanced;
    wl_columnar_session_test_main_action_begun = p->previous_begun;
    /* The checkpoint exhausts the original control's work. */
    CHECK(controlled_recursive_stop_fired
        && rc == WL_EVALUATION_CONTROL_WORK_LIMIT);
    /* After the stop, abort cleanup acknowledges exactly one merge. */
    CHECK(p->after_stop_refused == (mode == MERGE_ACK_ABORT_REFUSE ? 1u : 0u)
        && p->after_stop_precancelled == (precancel ? 1u : 0u)
        && p->begun_cancels == p->after_stop_precancelled
        && p->precancelled == p->after_stop_precancelled
        && (!precancel || p->precancel_action == MERGE_ACK_MAIN_BEGIN)
        && p->after_stop_began && p->after_stop_effective == p->per_merge
        && !p->refusing && !p->cancelling && !p->precancelling);
    wl_evaluation_control_report_t report;
    CHECK(!wl_evaluation_control_report(control, &report)
        && report.result == rc);
    memset(out, 0, sizeof(*out));
    out->effective = p->effective; out->begins = p->begins;
    out->original = report;
    wl_mem_ledger_snapshot(&columnar->mem_ledger, &out->ledger);
    CHECK(session_find_rel(columnar, "path") == old_path
        && old_path->nrows == 6 && !columnar->cleanup_active
        && !columnar->cleanup_pending);
    p->session = NULL;

    CHECK(!wl_evaluation_control_reset(control));
    CHECK(!wl_evaluation_control_configure(control, 0));
    CHECK(!controlled_recursive_run(session, control));
    const col_rel_t *path = session_find_rel(columnar, "path");
    CHECK(path && path->nrows == 10);
    wl_session_destroy(session);
    wl_evaluation_control_release(control);
    wl_plan_free(plan);
    wirelog_program_free(program);
}

static void
test_controlled_recursive_merge_ack_abort_refusal(void)
{
    merge_ack_outcome_t healthy, refused, cancelled;
    merge_ack_abort_history(MERGE_ACK_ABORT_HEALTHY, &healthy);
    merge_ack_abort_history(MERGE_ACK_ABORT_REFUSE, &refused);
    merge_ack_abort_history(MERGE_ACK_ABORT_PRECANCEL, &cancelled);
    /* The stopped epoch spends the same effective actions and settles the
     * ledger and the stopped original control as the abort without MAIN
     * stops does. */
    CHECK(refused.effective == healthy.effective
        && cancelled.effective == healthy.effective
        && refused.begins == healthy.begins
        && cancelled.begins == healthy.begins);
    CHECK(merge_ack_outcome_settled_equal(&refused, &healthy)
        && merge_ack_outcome_settled_equal(&cancelled, &healthy));
}

static void
test_controlled_recursive_frontier_main_stops(void)
{
    frontier_stop_cases(true);
}

static void
recursive_snapshot_count(const char *name, const int64_t *row, uint32_t width,
    void *data)
{
    CHECK(name && row && width);
    ++*(unsigned *)data;
}

static int
union_pair_order(const void *left, const void *right)
{
    const int64_t *a = left, *b = right;
    if (a[0] != b[0]) return a[0] < b[0] ? -1 : 1;
    return (a[1] > b[1]) - (a[1] < b[1]);
}

static void
union_compare_heads(wl_session_t *left, wl_session_t *right)
{
    const char *names[] = {"reach", "back", "mirror", "result"};
    for (unsigned h = 0; h < 4; ++h) {
        const col_rel_t *a = session_find_rel((wl_col_session_t *)left,
                names[h]);
        const col_rel_t *b = session_find_rel((wl_col_session_t *)right,
                names[h]);
        CHECK(a && b && a->ncols == 2 && b->ncols == 2 &&
            a->nrows == b->nrows && a->nrows <= 128);
        int64_t av[128][2], bv[128][2];
        for (uint32_t r = 0; r < a->nrows; ++r)
            for (uint32_t c = 0; c < 2; ++c) {
                av[r][c] = a->columns[c][r]; bv[r][c] = b->columns[c][r];
            }
        qsort(av, a->nrows, sizeof(av[0]), union_pair_order);
        qsort(bv, b->nrows, sizeof(bv[0]), union_pair_order);
        CHECK(!memcmp(av, bv, a->nrows * sizeof(av[0])));
    }
}

static void
test_controlled_recursive_union_heads(void)
{
    const char *source = ".decl seed(x:int64,y:int64)\n"
        ".decl edge(x:int64,y:int64)\n.decl reverse(x:int64,y:int64)\n"
        ".decl reach(x:int64,y:int64)\n.decl back(x:int64,y:int64)\n"
        ".decl mirror(x:int64,y:int64)\n.decl result(x:int64,y:int64)\n"
        "reach(x,y) :- seed(x,y).\n"
        "reach(x,z) :- back(x,y), edge(y,z).\n"
        "reach(x,z) :- reverse(x,y), mirror(y,z).\n"
        "back(y,x) :- reach(x,y).\nmirror(x,y) :- reach(x,y), x > 5.\n"
        "result(x,y) :- reach(x,y).\n";
    for (unsigned observed = 0; observed < 2; ++observed) {
        wirelog_error_t error;
        wirelog_program_t *program = wirelog_parse_string(source, &error);
        CHECK(program);
        wl_plan_t *plan = NULL; CHECK(!wl_plan_from_program(program, &plan));
        for (uint32_t si = 0; si < plan->stratum_count; ++si)
            for (uint32_t ri = 0; ri < plan->strata[si].relation_count; ++ri) {
                const wl_plan_relation_t *r = &plan->strata[si].relations[ri];
                for (uint32_t op = 0; op < r->op_count; ++op)
                    CHECK(r->ops[op].op != WL_PLAN_OP_K_FUSION);
            }
        wl_evaluation_control_t *control = NULL;
        CHECK(!wl_evaluation_control_create(0, &control));
        wl_columnar_memory_resolution_t resolution = {
            .budget_bytes = WL_COLUMNAR_MEMORY_MIN_BUDGET,
            .usable_bytes = WL_COLUMNAR_MEMORY_MIN_BUDGET,
            .mode = WL_COLUMNAR_MEMORY_MODE_ENFORCING
        };
        wl_columnar_memory_governor_ref_t *governor =
            wl_columnar_memory_governor_ref_create(&resolution);
        CHECK(governor);
        wl_session_options_t options; wl_session_options_init(&options);
        options.evaluation_control = control;
        options.memory_governor = governor;
        wl_session_t *session = NULL, *reference = NULL, *parallel = NULL;
        CHECK(!wl_session_create_with_options(wl_backend_columnar(), plan, 1,
            &options, &session));
        CHECK(!wl_session_create(wl_backend_columnar(), plan, 1, &reference));
        CHECK(!wl_session_create(wl_backend_columnar(), plan, 2, &parallel));
        CHECK(((wl_col_session_t *)parallel)->num_workers == 2);
        observed_multi_capture_t *actual = calloc(1, sizeof(*actual)),
            *expected = calloc(1, sizeof(*expected));
        CHECK(actual && expected);
        if (observed) {
            wl_session_set_delta_cb(session, observed_multi_capture, actual);
            wl_session_set_delta_cb(reference, observed_multi_capture,
                expected);
        }
        wl_session_t *sessions[] = {session, reference, parallel};
        const int64_t seed[] = {1, 2, 10, 20}, edges[] = {1, 3, 2, 4, 10, 30},
            reverse[] = {99, 10, 77, 3};
        for (unsigned i = 0; i < 3; ++i) {
            CHECK(!wl_session_insert(sessions[i], "seed", seed, 2, 2));
            CHECK(!wl_session_insert(sessions[i], "edge", edges, 3, 2));
            CHECK(!wl_session_insert(sessions[i], "reverse", reverse, 2, 2));
        }
        const uint32_t counts[] = {6, 7, 8, 7, 6};
        for (unsigned cycle = 0; cycle < 5; ++cycle) {
            const int64_t edge[] = {3, 5}, reversed[] = {88, 20};
            for (unsigned i = 0; i < 3; ++i) {
                if (cycle == 1) CHECK(!wl_session_insert(sessions[i], "edge",
                        edge, 1, 2));
                if (cycle == 2) CHECK(!wl_session_insert(sessions[i], "reverse",
                        reversed, 1, 2));
                if (cycle == 3) CHECK(!wl_session_remove(sessions[i], "edge",
                        edge, 1, 2));
                if (cycle == 4) CHECK(!wl_session_remove(sessions[i], "reverse",
                        reversed, 1, 2));
            }
            actual->count = expected->count = 0;
            frontier_round = frontier_full = frontier_reads = frontier_smaller =
                frontier_empty = 0;
            frontier_back_reads = frontier_mirror_reads = frontier_late_reads =
                0;
            frontier_first_branch = UINT_MAX; frontier_stop_phase = UINT_MAX;
            frontier_stopped = frontier_internal_stop = false;
            wl_columnar_session_test_observed_transaction_checkpoint =
                frontier_checkpoint;
            CHECK(!observed_multi_step(session));
            wl_columnar_session_test_observed_transaction_checkpoint = NULL;
            CHECK(!wl_session_step(reference));
            if (!cycle) {
                unsigned tuples = 0;
                CHECK(!wl_session_snapshot(parallel, recursive_snapshot_count,
                    &tuples) && tuples);
                const wl_col_session_t *ps = (const wl_col_session_t *)parallel;
                CHECK(ps->tdd_last_fallback_reason ==
                    WL_COLUMNAR_INTERNAL_TDD_FALLBACK_NO_EXCHANGE);
            } else CHECK(!wl_session_step(parallel));
            CHECK(frontier_back_reads && frontier_mirror_reads &&
                frontier_late_reads);
            CHECK(frontier_smaller && frontier_empty);
            const col_rel_t *r = session_find_rel((wl_col_session_t *)session,
                    "reach");
            CHECK(r && r->nrows == counts[cycle]);
            bool left = false, right = false;
            for (uint32_t row = 0; row < r->nrows; ++row) {
                left |= r->columns[0][row] == 20 && r->columns[1][row] == 30;
                right |= r->columns[0][row] == 99 && r->columns[1][row] == 20;
            }
            CHECK(left && right);
            union_compare_heads(session, reference);
            union_compare_heads(session, parallel);
            CHECK(actual->count == expected->count);
            qsort(actual->events, actual->count, sizeof(actual->events[0]),
                observed_multi_order);
            qsort(expected->events, expected->count,
                sizeof(expected->events[0]), observed_multi_order);
            CHECK(!memcmp(actual->events, expected->events,
                actual->count * sizeof(actual->events[0])));
            unsigned delivered = actual->count;
            CHECK(!observed_multi_step(session) && actual->count == delivered);
        }
        CHECK(!wl_session_try_destroy(&session)); wl_session_destroy(reference);
        wl_session_destroy(parallel);
        wl_evaluation_control_release(control); wl_plan_free(plan);
        wirelog_program_free(program);
        CHECK(!wl_columnar_memory_reserved(wl_columnar_memory_governor_ref_get(
                governor)));
        wl_columnar_memory_governor_ref_release(governor); free(actual);
        free(expected);
    }
}

static void
test_recursive_union_workers(void)
{
    const char *source = ".decl seed(x:int64,y:int64)\n"
        ".decl edge(x:int64,y:int64)\n.decl other(x:int64,y:int64)\n"
        ".decl reach(x:int64,y:int64)\n.decl back(x:int64,y:int64)\n"
        ".decl mirror(x:int64,y:int64)\n.decl result(x:int64,y:int64)\n"
        "reach(x,y) :- seed(x,y).\n"
        "reach(x,z) :- reach(x,y), edge(y,z).\n"
        "reach(x,z) :- reach(x,y), other(y,z).\n"
        "back(x,y) :- reach(x,y).\nmirror(x,y) :- reach(x,y).\n"
        "result(x,y) :- reach(x,y).\n";
    wirelog_error_t error;
    wirelog_program_t *program = wirelog_parse_string(source, &error);
    CHECK(program);
    wl_plan_t *plan = NULL; CHECK(!wl_plan_from_program(program, &plan));
    unsigned exchanges = 0;
    for (uint32_t si = 0; si < plan->stratum_count; ++si)
        for (uint32_t ri = 0; ri < plan->strata[si].relation_count; ++ri) {
            const wl_plan_relation_t *r = &plan->strata[si].relations[ri];
            for (uint32_t op = 0; op < r->op_count; ++op) {
                CHECK(r->ops[op].op != WL_PLAN_OP_K_FUSION);
                exchanges += r->ops[op].op == WL_PLAN_OP_EXCHANGE;
            }
        }
    CHECK(exchanges);
    wl_session_t *serial = NULL, *parallel = NULL;
    CHECK(!wl_session_create(wl_backend_columnar(), plan, 1, &serial));
    CHECK(!wl_session_create(wl_backend_columnar(), plan, 2, &parallel));
    const int64_t seed[] = {1, 2}, other[] = {3, 4, 5, 6};
    int64_t (*edge)[2] = malloc(8192 * sizeof(*edge));
    CHECK(edge);
    for (unsigned r = 0; r < 8192; ++r) {
        edge[r][0] = 100 + r; edge[r][1] = 20000 + r;
    }
    edge[0][0] = 2; edge[0][1] = 3;
    edge[1][0] = 4; edge[1][1] = 5;
    wl_session_t *sessions[] = {serial, parallel};
    for (unsigned i = 0; i < 2; ++i) {
        CHECK(!wl_session_insert(sessions[i], "seed", seed, 1, 2));
        CHECK(!wl_session_insert(sessions[i], "edge", &edge[0][0], 8192, 2));
        CHECK(!wl_session_insert(sessions[i], "other", other, 2, 2));
    }
    CHECK(!wl_session_step(serial));
    unsigned tuples = 0;
    CHECK(!wl_session_snapshot(parallel, recursive_snapshot_count, &tuples));
    CHECK(tuples && ((wl_col_session_t *)parallel)->tdd_executed_strata);
    union_compare_heads(serial, parallel);
    CHECK(session_find_rel((wl_col_session_t *)parallel, "reach")->nrows == 5);
    wl_session_destroy(serial); wl_session_destroy(parallel); free(edge);
    wl_plan_free(plan); wirelog_program_free(program);
}

typedef struct {
    wl_session_t *session;
    observed_multi_capture_t *capture;
    bool clear;
} recursive_callback_change_t;

static void
recursive_callback_change(const char *relation, const int64_t *row,
    uint32_t width, int diff, void *data)
{
    recursive_callback_change_t *change = data;
    observed_multi_capture(relation, row, width, diff, change->capture);
    wl_session_set_delta_cb(change->session,
        change->clear ? NULL : observed_multi_capture, change->capture);
}

static void
test_controlled_recursive_transaction_successors(void)
{
    for (unsigned mode = 0; mode < 4; ++mode) {
        wirelog_error_t error;
        wirelog_program_t *program =
            wirelog_parse_string(recursive_transaction_source, &error);
        CHECK(program);
        wl_plan_t *plan = NULL;
        CHECK(!wl_plan_from_program(program, &plan));
        wl_evaluation_control_t *control = NULL;
        CHECK(!wl_evaluation_control_create(0, &control));
        wl_session_options_t options;
        wl_session_options_init(&options); options.evaluation_control = control;
        wl_columnar_memory_resolution_t resolution = {
            .budget_bytes = WL_COLUMNAR_MEMORY_MIN_BUDGET,
            .usable_bytes = WL_COLUMNAR_MEMORY_MIN_BUDGET,
            .mode = WL_COLUMNAR_MEMORY_MODE_ENFORCING
        };
        wl_columnar_memory_governor_ref_t *governor =
            wl_columnar_memory_governor_ref_create(&resolution);
        CHECK(governor); options.memory_governor = governor;
        wl_session_t *session = NULL, *reference = NULL;
        CHECK(!wl_session_create_with_options(wl_backend_columnar(), plan, 1,
            &options, &session));
        CHECK(!wl_session_create(wl_backend_columnar(), plan, 1, &reference));
        int64_t links[] = {1, 2, 2, 3, 3, 1};
        CHECK(!wl_session_insert(session, "links", links, 3, 2));
        CHECK(!wl_session_insert(reference, "links", links, 3, 2));
        observed_multi_capture_t *actual = calloc(1, sizeof(*actual));
        observed_multi_capture_t *expected = calloc(1, sizeof(*expected));
        CHECK(actual && expected);
        recursive_callback_change_t actual_change = {session, actual,
                                                     mode == 2};
        recursive_callback_change_t expected_change = {reference, expected,
                                                       mode == 2};
        if (mode >= 2) {
            wl_session_set_delta_cb(session, recursive_callback_change,
                &actual_change);
            wl_session_set_delta_cb(reference, recursive_callback_change,
                &expected_change);
        } else if (mode) {
            wl_session_set_delta_cb(session, observed_multi_capture, actual);
            wl_session_set_delta_cb(reference, observed_multi_capture,
                expected);
        }
        uint64_t baseline = 0;
        for (unsigned cycle = 0; cycle < 12; ++cycle) {
            actual->count = expected->count = 0;
            const char *input = cycle % 2 ? "extra" : "seeds";
            int64_t seed[] = {0, cycle % 2 ? 2 : 1};
            if (cycle % 4 < 2) {
                CHECK(!wl_session_insert(session, input, seed, 1, 2));
                CHECK(!wl_session_insert(reference, input, seed, 1, 2));
            } else {
                CHECK(!wl_session_remove(session, input, seed, 1, 2));
                CHECK(!wl_session_remove(reference, input, seed, 1, 2));
            }
            if (mode == 1 && cycle == 7) actual->cancel_control = control;
            int rc = observed_multi_step(session);
            if (rc) fprintf(stderr,
                    "recursive successor rc=%d mode=%u cycle=%u\n", rc, mode,
                    cycle);
            CHECK(!rc && !wl_session_step(reference));
            if (mode == 1 && cycle == 7) {
                unsigned snapshots = 0;
                CHECK(wl_session_snapshot(session, recursive_snapshot_count,
                    &snapshots)
                    == WL_EVALUATION_CONTROL_CANCELLED);
                CHECK(!snapshots && !wl_evaluation_control_reset(control));
                actual->cancel_control = NULL;
            }
            if (!cycle) {
                unsigned snapshots = 0;
                CHECK(!wl_session_snapshot(session, recursive_snapshot_count,
                    &snapshots));
                CHECK(snapshots == 9);
            }
            if (actual->count != expected->count) fprintf(stderr,
                    "events mode=%u cycle=%u actual=%u expected=%u\n", mode,
                    cycle,
                    actual->count, expected->count);
            CHECK(actual->count == expected->count);
            qsort(actual->events, actual->count, sizeof(actual->events[0]),
                observed_multi_order);
            qsort(expected->events, expected->count,
                sizeof(expected->events[0]), observed_multi_order);
            CHECK(!memcmp(actual->events, expected->events,
                actual->count * sizeof(actual->events[0])));
            const char *heads[] = {"reach", "back", "result"};
            for (unsigned h = 0; h < 3; ++h) {
                col_rel_t *a = session_find_rel((wl_col_session_t *)session,
                        heads[h]);
                col_rel_t *b = session_find_rel((wl_col_session_t *)reference,
                        heads[h]);
                CHECK(a && a->ncols == 2 &&
                    a->nrows == (cycle % 4 == 3 ? 0 : 3));
                CHECK(a->nrows == (b ? b->nrows : 0));
                for (uint32_t r = 0; r < a->nrows; ++r)
                    for (uint32_t c = 0; c < 2;
                        ++c) CHECK(a->columns[c][r] == b->columns[c][r]);
            }
            CHECK(((wl_col_session_t *)session)->nrels == 6);
            unsigned delivered = actual->count;
            CHECK(!observed_multi_step(session) && actual->count == delivered);
            if (cycle % 4 == 3 && mode != 2) {
                uint64_t reserved =
                    wl_columnar_memory_reserved(
                    wl_columnar_memory_governor_ref_get(governor));
                if (cycle == 3) baseline = reserved;
                else CHECK(reserved == baseline);
            }
        }
        wl_session_destroy(session); wl_session_destroy(reference);
        wl_evaluation_control_release(control); wl_plan_free(plan);
        wirelog_program_free(program);
        CHECK(!wl_columnar_memory_reserved(wl_columnar_memory_governor_ref_get(
                governor)));
        wl_columnar_memory_governor_ref_release(governor);
        free(actual); free(expected);
    }
}

static void
test_controlled_recursive_transaction_stops(void)
{
    const unsigned phases[] = {0, 18, 24, 19, 22, 23, 13, 14};
    const uint32_t indices[] = {0, 0, 2, 0, 0, 0, 4, 6};
    for (unsigned point = 0; point < 8; ++point) {
        for (unsigned outcome = 0; outcome < 3; ++outcome) {
            wirelog_error_t error;
            wirelog_program_t *program =
                wirelog_parse_string(recursive_transaction_source, &error);
            CHECK(program);
            wl_plan_t *plan = NULL;
            CHECK(!wl_plan_from_program(program, &plan));
            wl_evaluation_control_t *control = NULL;
            CHECK(!wl_evaluation_control_create(0, &control));
            wl_session_options_t options;
            wl_session_options_init(&options);
            options.evaluation_control = control;
            wl_columnar_memory_resolution_t resolution = {
                .budget_bytes = WL_COLUMNAR_MEMORY_MIN_BUDGET,
                .usable_bytes = WL_COLUMNAR_MEMORY_MIN_BUDGET,
                .mode = WL_COLUMNAR_MEMORY_MODE_ENFORCING
            };
            wl_columnar_memory_governor_ref_t *governor =
                wl_columnar_memory_governor_ref_create(&resolution);
            CHECK(governor); options.memory_governor = governor;
            wl_session_t *session = NULL, *reference = NULL;
            CHECK(!wl_session_create_with_options(wl_backend_columnar(), plan,
                1, &options, &session));
            CHECK(!wl_session_create(wl_backend_columnar(), plan, 1,
                &reference));
            const int64_t edge[] = {1, 2}, seed[] = {0, 1}, extra[] = {2, 3};
            CHECK(!wl_session_insert(session, "links", edge, 1, 2));
            CHECK(!wl_session_insert(reference, "links", edge, 1, 2));
            CHECK(!wl_session_insert(session, "seeds", seed, 1, 2));
            CHECK(!wl_session_insert(reference, "seeds", seed, 1, 2));
            observed_multi_capture_t *actual = calloc(1, sizeof(*actual));
            observed_multi_capture_t *expected = calloc(1, sizeof(*expected));
            CHECK(actual && expected);
            wl_session_set_delta_cb(session, observed_multi_capture, actual);
            wl_session_set_delta_cb(reference, observed_multi_capture,
                expected);
            CHECK(!observed_multi_step(session) && !wl_session_step(reference));
            col_rel_t *old[3]; col_relation_snapshot_t snapshots[3];
            const char *names[] = {"reach", "back", "result"};
            for (unsigned h = 0; h < 3; ++h) {
                old[h] = session_find_rel((wl_col_session_t *)session,
                        names[h]);
                CHECK(old[h] && old[h]->nrows == 2);
                snapshots[h] = wl_columnar_relation_snapshot(old[h]);
            }
            actual->count = expected->count = 0;
            CHECK(!wl_session_insert(session, "links", extra, 1, 2));
            CHECK(!wl_session_insert(reference, "links", extra, 1, 2));
            CHECK(!wl_evaluation_control_configure(control,
                UINT64_C(1000000000)));
            observed_multi_stop_phase = phases[point];
            observed_multi_stop_index = indices[point];
            observed_multi_stop_work = outcome != 1;
            observed_multi_stop_context_t stop_context = {
                .session = session, .original = control,
                .original_identity = wl_evaluation_control_identity(control),
                .previous = observed_multi_stop_context
            };
            observed_multi_stop_context = &stop_context;
            wl_columnar_session_test_observed_transaction_checkpoint =
                observed_multi_stop;
            int rc = observed_multi_step(session);
            observed_multi_stop_context = stop_context.previous;
            if (wl_columnar_session_test_observed_transaction_checkpoint)
                fprintf(stderr,
                    "missed recursive stop phase=%u outcome=%u rc=%d\n",
                    phases[point], outcome, rc);
            CHECK(!wl_columnar_session_test_observed_transaction_checkpoint);
            CHECK(rc ==
                (outcome ==
                1 ? WL_EVALUATION_CONTROL_CANCELLED :
                WL_EVALUATION_CONTROL_WORK_LIMIT));
            observed_multi_stop_work = false;
            CHECK(!actual->count);
            for (unsigned h = 0; h < 3; ++h) {
                CHECK(session_find_rel((wl_col_session_t *)session,
                    names[h]) == old[h]);
                CHECK(wl_columnar_relation_snapshot_equal(snapshots[h],
                    wl_columnar_relation_snapshot(old[h])));
            }
            wl_evaluation_control_report_t stopped, resumed;
            CHECK(!wl_evaluation_control_report(control, &stopped));
            CHECK(!wl_evaluation_control_reset(control));
            CHECK(!wl_evaluation_control_configure(control, 0));
            if (outcome == 2) {
                CHECK(wl_session_try_destroy(&session) == EBUSY && session);
                wl_evaluation_control_request_cancel(control);
                CHECK(observed_multi_step(session) ==
                    WL_EVALUATION_CONTROL_CANCELLED);
                CHECK(!actual->count);
            } else {
                CHECK(!observed_multi_step(session) &&
                    !wl_session_step(reference));
                CHECK(!wl_evaluation_control_report(control, &resumed));
                CHECK(resumed.attempt_id > stopped.attempt_id &&
                    !resumed.limit);
                CHECK(actual->count == 3 && actual->count == expected->count);
                qsort(actual->events, actual->count, sizeof(actual->events[0]),
                    observed_multi_order);
                qsort(expected->events, expected->count,
                    sizeof(expected->events[0]), observed_multi_order);
                CHECK(!memcmp(actual->events, expected->events,
                    actual->count * sizeof(actual->events[0])));
                CHECK(!observed_multi_step(session) && actual->count == 3);
            }
            unsigned turns = 0;
            while (session) {
                rc = wl_session_try_destroy(&session);
                CHECK(!rc || rc == EBUSY);
                CHECK(++turns < 10000);
            }
            wl_session_destroy(reference);
            wl_evaluation_control_release(control);
            wl_plan_free(plan); wirelog_program_free(program);
            CHECK(!wl_columnar_memory_reserved(
                    wl_columnar_memory_governor_ref_get(governor)));
            wl_columnar_memory_governor_ref_release(governor);
            free(actual); free(expected);
        }
    }
}

static void
test_controlled_recursive_transaction_shapes(void)
{
    static const char *const sources[] = {
        ".decl seed(x:int64)\n.decl a(x:int64)\n.decl b(x:int64)\n"
        ".decl output(x:int64)\na(x) :- seed(x).\na(x) :- b(x).\n"
        "b(x) :- a(x).\noutput(x) :- b(x).\n",
        ".decl seed(x:int64,y:int64,z:int64)\n.decl a(x:int64,y:int64,z:int64)\n"
        ".decl b(x:int64,y:int64,z:int64)\na(x,y,z) :- seed(x,y,z).\n"
        "a(x,y,z) :- b(x,y,z), x != z.\nb(x,y,z) :- a(x,y,z).\n",
        ".decl seed(x:int64)\n.decl edges(x:int64,y:int64)\n"
        ".decl a(x:int64)\n.decl b(x:int64)\n.decl c(x:int64)\n"
        ".decl d(x:int64)\n.decl output(x:int64)\n"
        "a(x) :- seed(x).\na(y) :- b(x), edges(x,y).\nb(x) :- a(x).\n"
        "c(x) :- a(x).\nc(y) :- d(x), edges(x,y).\nd(x) :- c(x).\n"
        "output(x) :- d(x).\n"
    };
    const uint32_t widths[] = {1, 3, 1}, totals[] = {6, 4, 15};
    for (unsigned shape = 0; shape < 3; ++shape) {
        uint64_t exact = 0;
        for (unsigned trial = 0; trial < 3; ++trial) {
            wirelog_error_t error;
            wirelog_program_t *program = wirelog_parse_string(sources[shape],
                    &error);
            CHECK(program);
            wl_plan_t *plan = NULL;
            CHECK(!wl_plan_from_program(program, &plan));
            if (shape == 2) {
                unsigned recursive_strata = 0;
                for (uint32_t si = 0; si < plan->stratum_count; ++si)
                    recursive_strata += plan->strata[si].is_recursive;
                CHECK(recursive_strata == 2);
            }
            wl_evaluation_control_t *control = NULL;
            uint64_t limit = !trial ? 0 : trial == 1 ? exact : exact - 1;
            CHECK(!wl_evaluation_control_create(limit, &control));
            wl_session_options_t options;
            wl_session_options_init(&options);
            options.evaluation_control = control;
            wl_session_t *session = NULL, *reference = NULL;
            CHECK(!wl_session_create_with_options(wl_backend_columnar(), plan,
                1, &options, &session));
            CHECK(!wl_session_create(wl_backend_columnar(), plan, 1,
                &reference));
            const int64_t seed[] = {1, 2, 3, 4, 5, 6}, edges[] = {1, 2, 2, 3};
            uint32_t rows = shape == 2 ? 1 : 2;
            CHECK(!wl_session_insert(session, "seed", seed, rows,
                widths[shape]));
            CHECK(!wl_session_insert(reference, "seed", seed, rows,
                widths[shape]));
            if (shape == 2) {
                CHECK(!wl_session_insert(session, "edges", edges, 2, 2));
                CHECK(!wl_session_insert(reference, "edges", edges, 2, 2));
            }
            observed_multi_capture_t *actual = calloc(1, sizeof(*actual));
            observed_multi_capture_t *expected = calloc(1, sizeof(*expected));
            CHECK(actual && expected);
            wl_session_set_delta_cb(session, observed_multi_capture, actual);
            wl_session_set_delta_cb(reference, observed_multi_capture,
                expected);
            int rc = observed_multi_step(session);
            wl_evaluation_control_report_t report;
            CHECK(!wl_evaluation_control_report(control, &report));
            if (!trial) {
                CHECK(!rc); exact = report.consumed; CHECK(exact > 1);
            }else if (trial == 1) CHECK(!rc && report.consumed == exact);
            else {
                CHECK(rc == WL_EVALUATION_CONTROL_WORK_LIMIT && !actual->count);
                CHECK(report.consumed <= limit);
                for (uint32_t si = 0; si < plan->stratum_count; ++si)
                    for (uint32_t ri = 0; ri < plan->strata[si].relation_count;
                        ++ri)
                        CHECK(!session_find_rel((wl_col_session_t *)session,
                            plan->strata[si].relations[ri].name));
                CHECK(!wl_evaluation_control_reset(control));
                CHECK(!wl_evaluation_control_configure(control, 0));
                CHECK(!observed_multi_step(session));
            }
            CHECK(!wl_session_step(reference));
            CHECK(actual->count == totals[shape] &&
                actual->count == expected->count);
            qsort(actual->events, actual->count, sizeof(actual->events[0]),
                observed_multi_order);
            qsort(expected->events, expected->count,
                sizeof(expected->events[0]), observed_multi_order);
            CHECK(!memcmp(actual->events, expected->events,
                actual->count * sizeof(actual->events[0])));
            wl_session_destroy(session); wl_session_destroy(reference);
            wl_evaluation_control_release(control); wl_plan_free(plan);
            wirelog_program_free(program);
            free(actual); free(expected);
        }
    }
}

static void
test_controlled_recursive_transaction_refusals(void)
{
    static const char *const sources[] = {
        ".decl seed(x:int32)\n.decl a(x:int32)\n"
        "a(x) :- seed(x).\na(x) :- a(x).\n",
        ".decl seed()\n.decl a()\na() :- seed().\na() :- a().\n",
        ".decl seed(x:int64)\n.decl a(x:int64)\n"
        "a(x) :- seed(x).\na(x+1) :- a(x).\n",
        ".decl seed(x:int64)\n.decl a(x:int64)\n"
        "a(7).\na(x) :- seed(x).\na(x) :- a(x).\n"
    };
    for (unsigned shape = 0; shape < 4; ++shape) {
        wirelog_error_t error;
        wirelog_program_t *program = wirelog_parse_string(sources[shape],
                &error);
        CHECK(program);
        wl_plan_t *plan = NULL;
        CHECK(!wl_plan_from_program(program, &plan));
        wl_evaluation_control_t *control = NULL;
        CHECK(!wl_evaluation_control_create(100000, &control));
        wl_session_options_t options;
        wl_session_options_init(&options); options.evaluation_control = control;
        wl_session_t *session = NULL;
        CHECK(!wl_session_create_with_options(wl_backend_columnar(), plan, 1,
            &options, &session));
        const int64_t row[] = {1};
        CHECK(!wl_session_insert(session, "seed", row, 1, shape == 1 ? 0 : 1));
        observed_multi_capture_t *capture = calloc(1, sizeof(*capture));
        CHECK(capture);
        wl_session_set_delta_cb(session, observed_multi_capture, capture);
        col_rel_t *seed = session_find_rel((wl_col_session_t *)session, "seed");
        col_relation_snapshot_t before = wl_columnar_relation_snapshot(seed);
        int rc = observed_multi_step(session);
        CHECK(rc == ENOTSUP || (shape == 3 && rc == EINVAL));
        CHECK(!capture->count && wl_columnar_relation_snapshot_equal(before,
            wl_columnar_relation_snapshot(seed)));
        col_rel_t *a = session_find_rel((wl_col_session_t *)session, "a");
        CHECK(!a || (shape == 3 && !a->nrows));
        wl_session_destroy(session); wl_evaluation_control_release(control);
        wl_plan_free(plan); wirelog_program_free(program); free(capture);
    }
}

/* The compiler-bound default route and an explicitly unoptimized body view
 * compute the same independently specified nonlinear closure. */
static void
test_controlled_recursive_transaction_nonlinear_view(void)
{
    static const char source[] =
        ".decl links(x:int64,y:int64)\n.decl reach(x:int64,y:int64)\n"
        "reach(x,y) :- links(x,y).\nreach(x,z) :- reach(x,y), reach(y,z).\n";
    wirelog_error_t error;
    wirelog_program_t *program = wirelog_parse_string(source, &error);
    CHECK(program);
    wl_plan_t *owner = NULL, *raw_plan = NULL;
    CHECK(!wl_plan_from_program(program, &owner));
    CHECK(!wl_plan_from_program(program, &raw_plan));
    CHECK(owner->stratum_count == 1 && owner->strata[0].relation_count == 1);
    bool fusion = false;
    for (uint32_t i = 0; i < owner->strata[0].relations[0].op_count; ++i)
        fusion |= owner->strata[0].relations[0].ops[i].op ==
            WL_PLAN_OP_K_FUSION;
    CHECK(fusion);
    wl_evaluation_control_t *control = NULL;
    CHECK(!wl_evaluation_control_create(0, &control));
    wl_session_options_t options;
    wl_session_options_init(&options); options.evaluation_control = control;
    wl_session_t *session = NULL;
    CHECK(!wl_session_create_with_options(wl_backend_columnar(), owner, 1,
        &options, &session));
    const int64_t edges[] = {1, 2, 2, 3, 3, 4, 4, 5, 5, 2, 2, 3};
    CHECK(!wl_session_insert(session, "links", edges, 6, 2));
    CHECK(!observed_multi_step(session));
    const col_rel_t *closure = session_find_rel((wl_col_session_t *)session,
            "reach");
    CHECK(closure && closure->nrows == 20 && closure->ncols == 2);
    uint32_t literal_pairs = 0;
    for (uint32_t row = 0; row < closure->nrows; ++row) {
        int64_t x = col_rel_get(closure, row, 0),
            y = col_rel_get(closure, row, 1);
        CHECK(x >= 1 && x <= 5 && y >= 2 && y <= 5);
        uint32_t bit = UINT32_C(1) <<
            ((uint32_t)(x - 1) * 4 + (uint32_t)(y - 2));
        CHECK(!(literal_pairs & bit)); literal_pairs |= bit;
    }
    CHECK(literal_pairs == (UINT32_C(1) << 20) - 1);
    wl_session_destroy(session);
    CHECK(!wl_evaluation_control_reset(control));
    CHECK(!wl_evaluation_control_configure(control, UINT64_C(1000000000)));

    wl_plan_t view = *owner;
    wl_plan_stratum_t stratum = owner->strata[0];
    wl_plan_relation_t relation = stratum.relations[0];
    relation.ops = stratum.bodies[0].ops;
    relation.op_count = stratum.bodies[0].op_count;
    stratum.relations = &relation; view.strata = &stratum;
    CHECK(!wl_session_create_with_options(wl_backend_columnar(), &view, 1,
        &options, &session));
    wl_session_t *reference = NULL;
    CHECK(!wl_session_create(wl_backend_columnar(), raw_plan, 1, &reference));
    CHECK(!wl_session_insert(session, "links", edges, 6, 2));
    CHECK(!wl_session_insert(reference, "links", edges, 6, 2));
    observed_multi_capture_t *actual = calloc(1, sizeof(*actual));
    observed_multi_capture_t *expected = calloc(1, sizeof(*expected));
    CHECK(actual && expected);
    wl_session_set_delta_cb(session, observed_multi_capture, actual);
    wl_session_set_delta_cb(reference, observed_multi_capture, expected);
    observed_multi_stop_phase = 24; observed_multi_stop_index = 2;
    observed_multi_stop_work = true;
    wl_columnar_session_test_observed_transaction_checkpoint =
        observed_multi_stop;
    CHECK(observed_multi_step(session) == WL_EVALUATION_CONTROL_WORK_LIMIT);
    CHECK(!wl_columnar_session_test_observed_transaction_checkpoint &&
        !actual->count);
    CHECK(!session_find_rel((wl_col_session_t *)session, "reach"));
    observed_multi_stop_work = false;
    CHECK(!wl_evaluation_control_reset(control));
    CHECK(!wl_evaluation_control_configure(control, 0));
    CHECK(!observed_multi_step(session) && !wl_session_step(reference));
    CHECK(actual->count == 20 && actual->count == expected->count);
    qsort(actual->events, actual->count, sizeof(actual->events[0]),
        observed_multi_order);
    qsort(expected->events, expected->count, sizeof(expected->events[0]),
        observed_multi_order);
    CHECK(!memcmp(actual->events, expected->events,
        actual->count * sizeof(actual->events[0])));
    wl_session_destroy(session); wl_session_destroy(reference);
    wl_evaluation_control_release(control);
    /* Only the original plans own the body operations and names. */
    wl_plan_free(owner); wl_plan_free(raw_plan); wirelog_program_free(program);
    free(actual); free(expected);
}

static void
test_controlled_observed_multi(void)
{
    const char *source =
        ".decl a(x:int64,y:int64)\n.decl b(x:int64,y:int64)\n"
        ".decl first(x:int64,y:int64)\n.decl second(x:int64,y:int64)\n"
        ".decl third(x:int64,y:int64)\n.decl joined(x:int64,y:int64)\n"
        "first(x,y) :- a(x,y).\nsecond(x,y) :- b(x,y).\n"
        "third(x,y) :- first(x,y).\njoined(x,y) :- first(x,y), b(x,y).\n";
    wirelog_error_t error;
    wirelog_program_t *program = wirelog_parse_string(source, &error);
    CHECK(program);
    wl_plan_t *plan = NULL;
    CHECK(!wl_plan_from_program(program, &plan));
    wl_evaluation_control_t *control = NULL;
    CHECK(!wl_evaluation_control_create(0, &control));
    wl_session_options_t options;
    wl_session_options_init(&options); options.evaluation_control = control;
    wl_columnar_memory_resolution_t resolution = {
        .budget_bytes = WL_COLUMNAR_MEMORY_MIN_BUDGET,
        .usable_bytes = WL_COLUMNAR_MEMORY_MIN_BUDGET,
        .mode = WL_COLUMNAR_MEMORY_MODE_ENFORCING
    };
    wl_columnar_memory_governor_ref_t *governor =
        wl_columnar_memory_governor_ref_create(&resolution);
    CHECK(governor); options.memory_governor = governor;
    wl_session_t *session = NULL, *reference = NULL;
    CHECK(!wl_session_create_with_options(wl_backend_columnar(), plan, 1,
        &options, &session));
    CHECK(!wl_session_create(wl_backend_columnar(), plan, 1, &reference));
    observed_multi_capture_t *actual = calloc(1, sizeof(*actual));
    observed_multi_capture_t *expected = calloc(1, sizeof(*expected));
    CHECK(actual && expected);
    uint64_t resource_baseline = 0;
    const int64_t anchor[2] = {99, 17};
    CHECK(!wl_session_insert(session, "a", anchor, 1, 2));
    CHECK(!wl_session_insert(reference, "a", anchor, 1, 2));
    wl_session_set_delta_cb(session, observed_multi_capture, actual);
    wl_session_set_delta_cb(reference, observed_multi_capture, expected);
    for (unsigned cycle = 0; cycle < 24; ++cycle) {
        const char *input = cycle % 4 < 2 ? "a" : "b";
        int64_t row[2] = { cycle % 4 < 2 ? (int64_t)(cycle / 4) : 99, 17 };
        bool insert = !(cycle % 2);
        if (insert) {
            CHECK(!wl_session_insert(session, input, row, 1, 2));
            CHECK(!wl_session_insert(reference, input, row, 1, 2));
        } else {
            CHECK(!wl_session_remove(session, input, row, 1, 2));
            CHECK(!wl_session_remove(reference, input, row, 1, 2));
        }
        actual->count = expected->count = 0;
        actual->cancel_control = cycle == 7 ? control : NULL;
        if (cycle == 0 || cycle == 3) {
            observed_multi_stop_phase = cycle ? 13 : 8;
            observed_multi_stop_index = cycle ? 4 : 1;
            wl_columnar_session_test_observed_transaction_checkpoint =
                observed_multi_stop;
            col_rel_t *old = session_find_rel((wl_col_session_t *)session,
                    "second");
            CHECK(observed_multi_step(session) ==
                WL_EVALUATION_CONTROL_CANCELLED);
            CHECK(!wl_columnar_session_test_observed_transaction_checkpoint &&
                !actual->count);
            CHECK(session_find_rel((wl_col_session_t *)session,
                "second") == old);
            CHECK(!wl_evaluation_control_active_attempt_id(control));
            CHECK(!wl_evaluation_control_reset(control));
        }
        int rc = observed_multi_step(session);
        if (rc) fprintf(stderr, "multi cycle %u rc %d\n", cycle, rc);
        CHECK(!rc);
        CHECK(!wl_session_step(reference));
        CHECK(actual->count == expected->count);
        qsort(actual->events, actual->count, sizeof(actual->events[0]),
            observed_multi_order);
        qsort(expected->events, expected->count, sizeof(expected->events[0]),
            observed_multi_order);
        CHECK(!memcmp(actual->events, expected->events,
            actual->count * sizeof(actual->events[0])));
        CHECK(((wl_col_session_t *)session)->nrels == 6);
        if (cycle == 7) {
            CHECK(wl_session_snapshot(session,
                controlled_observer_snapshot_capture, NULL)
                == WL_EVALUATION_CONTROL_CANCELLED);
            CHECK(!wl_evaluation_control_reset(control));
        }
        if (cycle % 4 == 3) {
            uint64_t reserved =
                wl_columnar_memory_reserved(wl_columnar_memory_governor_ref_get(
                        governor));
            /* Persistent indexes warm after both EDBs become nonempty;
             * the next registry image admits capacity for existing entries. */
            if (cycle == 11) resource_baseline = reserved;
            else if (cycle > 11) CHECK(reserved == resource_baseline);
        }
        unsigned delivered = actual->count;
        CHECK(!observed_multi_step(session) && actual->count == delivered);
        const char *heads[] = {"first", "second", "third", "joined"};
        for (unsigned h = 0; h < 4; ++h) {
            col_rel_t *a = session_find_rel((wl_col_session_t *)session,
                    heads[h]);
            col_rel_t *b = session_find_rel((wl_col_session_t *)reference,
                    heads[h]);
            CHECK(a && a->nrows == (b ? b->nrows : 0)
                && (!a->nrows || a->ncols == b->ncols));
            for (uint32_t r = 0; r < a->nrows; ++r)
                for (uint32_t c = 0; c < a->ncols;
                    ++c) CHECK(a->columns[c][r] == b->columns[c][r]);
        }
    }
    CHECK(observed_multi_authenticated);
    wl_session_destroy(session); wl_session_destroy(reference);
    wl_evaluation_control_release(control); wl_plan_free(plan);
    wirelog_program_free(program);
    CHECK(!wl_columnar_memory_reserved(wl_columnar_memory_governor_ref_get(
            governor)));
    wl_columnar_memory_governor_ref_release(governor);
    free(actual); free(expected);
}

static unsigned append_dispatches;
static uint32_t append_selected_rows;
static unsigned append_selected_op, append_left_reads, append_right_reads;
static void
append_dispatch_checkpoint(wl_evaluation_control_t *control, unsigned phase,
    uint32_t progress, const wl_columnar_eval_private_bindings_t *bindings)
{
    (void)control;
    if (phase == 44) append_selected_op = progress;
    if (phase != 28) return;
    CHECK(bindings && wl_columnar_session_observed_bindings_authorized(
            bindings->session, bindings));
    frontier_map_authority(bindings);
    const wl_plan_op_t *selected = &bindings->plan->ops[append_selected_op];
    if (selected->op == WL_PLAN_OP_VARIABLE) {
        CHECK(!strcmp(selected->relation_name,
            bindings->session->last_inserted_relation));
        append_left_reads++;
    } else {
        CHECK(selected->op == WL_PLAN_OP_JOIN);
        CHECK(!strcmp(selected->right_relation,
            bindings->session->last_inserted_relation));
        append_right_reads++;
    }
    append_dispatches++;
    append_selected_rows += progress;
}

static unsigned persistent_builds, persistent_reuses;
static uint64_t persistent_indexed, persistent_probes;
static void
persistent_arrangement_checkpoint(wl_evaluation_control_t *control,
    unsigned phase, uint64_t progress)
{
    (void)control; (void)progress;
    if (phase == 13) ++persistent_reuses;
    if (phase == 14) ++persistent_builds;
}
static void
persistent_join_checkpoint(wl_evaluation_control_t *control,
    unsigned phase, uint64_t progress)
{
    (void)control; (void)progress;
    if (phase == 47) ++persistent_indexed;
    if (phase == 48) ++persistent_probes;
}

static void
test_controlled_persistent_join(void)
{
    const char *source =
        ".decl left(x:int64)\n.decl right(x:int64,y:int64)\n"
        ".decl first(x:int64,y:int64)\n.decl mirror(x:int64,y:int64)\n"
        ".decl second(x:int64,y:int64)\n"
        "first(x,y) :- left(x), right(x,y).\n"
        "mirror(x,y) :- left(x), right(x,y).\n"
        "second(x,y) :- left(y), right(x,y).\n";
    wirelog_error_t error;
    wirelog_program_t *program = wirelog_parse_string(source, &error);
    CHECK(program);
    wl_plan_t *plan = NULL;
    CHECK(!wl_plan_from_program(program, &plan));
    wl_evaluation_control_t *control = NULL;
    CHECK(!wl_evaluation_control_create(0, &control));
    wl_session_options_t options;
    wl_session_options_init(&options); options.evaluation_control = control;
    wl_columnar_memory_resolution_t resolution = {
        .budget_bytes = WL_COLUMNAR_MEMORY_MIN_BUDGET,
        .usable_bytes = WL_COLUMNAR_MEMORY_MIN_BUDGET,
        .mode = WL_COLUMNAR_MEMORY_MODE_ENFORCING
    };
    wl_columnar_memory_governor_ref_t *governor =
        wl_columnar_memory_governor_ref_create(&resolution);
    CHECK(governor); options.memory_governor = governor;
    wl_session_t *session = NULL, *reference = NULL;
    CHECK(!wl_session_create_with_options(wl_backend_columnar(), plan, 1,
        &options, &session));
    CHECK(!wl_session_create(wl_backend_columnar(), plan, 1, &reference));
    ((wl_col_session_t *)reference)->diff_enabled = false;
    observed_multi_capture_t *actual = calloc(1, sizeof(*actual));
    observed_multi_capture_t *expected = calloc(1, sizeof(*expected));
    CHECK(actual && expected);
    wl_session_set_delta_cb(session, observed_multi_capture, actual);
    wl_session_set_delta_cb(reference, observed_multi_capture, expected);
    const int64_t left[] = {1, 2}, right[] = {1, 1, 2, 2, 1, 2, 4, 4};
    CHECK(!wl_session_insert(session, "left", left, 2, 1));
    CHECK(!wl_session_insert(reference, "left", left, 2, 1));
    CHECK(!wl_session_insert(session, "right", right, 4, 2));
    CHECK(!wl_session_insert(reference, "right", right, 4, 2));
    col_diff_arrangement_t *previous[2] = {NULL, NULL};
    wl_col_session_t *cs = (wl_col_session_t *)session;
    for (unsigned cycle = 0; cycle < 4; ++cycle) {
        const int64_t added_left[] = {4}, added_right[] = {4, 2};
        if (cycle == 1) {
            CHECK(!wl_session_insert(session, "left", added_left, 1, 1));
            CHECK(!wl_session_insert(reference, "left", added_left, 1, 1));
        } else if (cycle == 2) {
            CHECK(!wl_session_insert(session, "right", added_right, 1, 2));
            CHECK(!wl_session_insert(reference, "right", added_right, 1, 2));
        } else if (cycle == 3) {
            CHECK(!wl_session_remove(session, "right", added_right, 1, 2));
            CHECK(!wl_session_remove(reference, "right", added_right, 1, 2));
        }
        actual->count = expected->count = 0;
        persistent_builds = persistent_reuses = 0;
        persistent_indexed = persistent_probes = 0;
        wl_columnar_arrangement_test_diff_checkpoint =
            persistent_arrangement_checkpoint;
        wl_columnar_join_test_attempt_checkpoint = persistent_join_checkpoint;
        append_dispatches = append_selected_rows = 0;
        wl_columnar_session_test_observed_transaction_checkpoint =
            append_dispatch_checkpoint;
        CHECK(!observed_multi_step(session));
        wl_columnar_session_test_observed_transaction_checkpoint = NULL;
        wl_columnar_arrangement_test_diff_checkpoint = NULL;
        wl_columnar_join_test_attempt_checkpoint = NULL;
        CHECK(!wl_session_step(reference));
        CHECK(cs->diff_arr_count == 2);
        CHECK(append_dispatches == ((cycle == 1 || cycle == 2) ? 3u : 0u));
        CHECK(append_selected_rows == append_dispatches);
        CHECK(cycle == 2 ? !persistent_probes : persistent_probes != 0);
        if (cycle == 1) {
            CHECK(!persistent_builds && !persistent_indexed &&
                persistent_reuses == 3);
            for (unsigned i = 0; i < 2; ++i)
                CHECK(cs->diff_arr_entries[i].diff_arr == previous[i]);
        } else if (cycle == 2) {
            /* Delta-right probes use a private ephemeral index, leaving the
             * published full-source arrangements untouched until needed. */
            CHECK(!persistent_builds && !persistent_reuses &&
                !persistent_indexed);
            for (unsigned i = 0; i < 2; ++i)
                CHECK(cs->diff_arr_entries[i].diff_arr == previous[i]);
        } else {
            CHECK(persistent_builds == 2 && persistent_reuses == 1);
            CHECK(persistent_indexed == 8);
            for (unsigned i = 0; i < 2; ++i)
                CHECK(cs->diff_arr_entries[i].diff_arr != previous[i]);
        }
        for (unsigned i = 0; i < 2;
            ++i) previous[i] = cs->diff_arr_entries[i].diff_arr;
        CHECK(actual->count == expected->count);
        qsort(actual->events, actual->count, sizeof(actual->events[0]),
            observed_multi_order);
        qsort(expected->events, expected->count, sizeof(expected->events[0]),
            observed_multi_order);
        CHECK(!memcmp(actual->events, expected->events,
            actual->count * sizeof(actual->events[0])));
    }
    /* Exercise raw token/metadata consumers after controlled publication. */
    const col_rel_t *r = session_find_rel(cs, "right");
    uint32_t keys[] = {0, 1};
    int status = 0;
    col_diff_arrangement_t *unrelated = col_session_get_diff_arrangement(cs,
            "right", r, keys, 2, &status);
    CHECK(unrelated && !status && cs->diff_arr_count == 3);
    col_diff_arrangement_pin_t pin = {0};
    CHECK(!col_session_pin_diff_arrangement(cs, "right", r, keys, 1, &pin));
    col_diff_arrangement_pin_release(&pin);
    const int64_t extra[] = {9};
    CHECK(!wl_session_insert(session, "left", extra, 1, 1));
    actual->count = 0;
    CHECK(!observed_multi_step(session));
    CHECK(cs->diff_arr_count == 3 &&
        cs->diff_arr_entries[2].diff_arr == unrelated);
    CHECK(!wl_session_try_destroy(&session));
    wl_session_destroy(reference); wl_evaluation_control_release(control);
    wl_plan_free(plan); wirelog_program_free(program);
    CHECK(!wl_columnar_memory_reserved(wl_columnar_memory_governor_ref_get(
            governor)));
    wl_columnar_memory_governor_ref_release(governor);
    free(actual); free(expected);
}

static unsigned append_stop_phase, append_stop_head, append_audit_hits;
static bool append_stop_work, append_stopped;
static void
append_stop_checkpoint(wl_evaluation_control_t *control, unsigned phase,
    uint32_t progress, const wl_columnar_eval_private_bindings_t *bindings)
{
    append_dispatch_checkpoint(control, phase, progress, bindings);
    if (append_stopped || phase != append_stop_phase
        || (phase == 8 && progress != append_stop_head)) return;
    if (phase == 43 && ++append_audit_hits < 2) return;
    if (phase == 44 && (strcmp(bindings->plan->name, "a") ||
        bindings->plan->ops[progress].op != WL_PLAN_OP_JOIN)) return;
    append_stopped = true;
    if (append_stop_work)
        CHECK(wl_evaluation_control_charge(control, UINT64_MAX)
            == WL_EVALUATION_CONTROL_WORK_LIMIT);
    else wl_evaluation_control_request_cancel(control);
}

static void
test_controlled_append_successors(void)
{
    const unsigned phases[] = {25, 26, 27, 28, 8, 13, 14, 15};
    const unsigned union_phases[] = {42, 41, 43, 25, 26, 27, 44, 28, 8, 13, 14,
                                     15};
    for (unsigned shape = 0; shape < 6; ++shape) {
        for (unsigned trial = 0; trial < (shape == 3 ? 25u : shape ? 1u : 17u);
            ++trial){
            const char *source = shape >= 3
                ? ".decl l(x:int64)\n.decl r(x:int64,y:int64)\n"
                ".decl a(x:int64,y:int64)\n.decl b(x:int64,y:int64)\n"
                "a(x,y) :- l(x), r(x,y), y > 0.\n"
                "a(x,y) :- r(x,y), l(y), x < 9.\n"
                "a(x,y) :- r(x,y), x = 9.\n"
                "b(x,y) :- l(x), r(x,y).\n"
                : shape == 1
                ? ".decl l(x:int64)\n.decl r(x:int64,y:int64)\n"
                ".decl a(x:int64,y:int64)\n.decl b(x:int64,y:int64)\n"
                "a(x,y) :- l(x), r(x,y), l(y).\n"
                "b(x,y) :- l(x), r(x,y).\n"
                : shape == 2
                ? ".decl l(x:int64)\n.decl r(x:int64,y:int64)\n"
                ".decl a(x:int64,y:int64)\n.decl b(x:int64,y:int64)\n"
                "a(x,y) :- l(x), r(x,y).\nb(x,y) :- a(x,y).\n"
                : ".decl l(x:int64)\n.decl r(x:int64,y:int64)\n"
                ".decl a(x:int64,y:int64)\n.decl b(x:int64,y:int64)\n"
                "a(x,y) :- l(x), r(x,y), y > 0.\n"
                "a(x,y) :- r(x,y), x = 9.\n"
                "b(x,y) :- l(x), r(x,y).\n";
            wirelog_error_t error;
            wirelog_program_t *program = wirelog_parse_string(source, &error);
            CHECK(program);
            wl_plan_t *plan = NULL;
            CHECK(!wl_plan_from_program(program, &plan));
            wl_evaluation_control_t *control = NULL;
            CHECK(!wl_evaluation_control_create(0, &control));
            wl_session_options_t options;
            wl_session_options_init(&options);
            options.evaluation_control = control;
            wl_columnar_memory_resolution_t resolution = {
                .budget_bytes = WL_COLUMNAR_MEMORY_MIN_BUDGET,
                .usable_bytes = WL_COLUMNAR_MEMORY_MIN_BUDGET,
                .mode = WL_COLUMNAR_MEMORY_MODE_ENFORCING
            };
            wl_columnar_memory_governor_ref_t *governor =
                wl_columnar_memory_governor_ref_create(&resolution);
            CHECK(governor); options.memory_governor = governor;
            wl_session_t *session = NULL, *reference = NULL;
            CHECK(!wl_session_create_with_options(wl_backend_columnar(), plan,
                1, &options, &session));
            CHECK(!wl_session_create(wl_backend_columnar(), plan, 1,
                &reference));
            ((wl_col_session_t *)reference)->diff_enabled = false;
            if (shape == 4) ((wl_col_session_t *)session)->diff_enabled = false;
            observed_multi_capture_t *actual = calloc(1, sizeof(*actual));
            observed_multi_capture_t *expected = calloc(1, sizeof(*expected));
            CHECK(actual && expected);
            wl_session_set_delta_cb(session, observed_multi_capture, actual);
            wl_session_set_delta_cb(reference, observed_multi_capture,
                expected);
            const int64_t l[] = {1}, r[] = {1, 1, 2, 2, 3, 3, 9, 9};
            CHECK(!wl_session_insert(session, "l", l, 1, 1));
            CHECK(!wl_session_insert(reference, "l", l, 1, 1));
            CHECK(!wl_session_insert(session, "r", r, 4, 2));
            CHECK(!wl_session_insert(reference, "r", r, 4, 2));
            CHECK(!observed_multi_step(session) && !wl_session_step(reference));
            for (unsigned cycle = 0; cycle < (trial ? 1u : 6u); ++cycle) {
                actual->count = expected->count = 0;
                col_rel_t *old = session_find_rel((wl_col_session_t *)session,
                        "a");
                const int64_t extra[] = {2, 3};
                if (shape == 5 && (cycle == 2 || cycle == 3)) {
                    wl_session_set_delta_cb(session,
                        cycle == 2 ? NULL : observed_multi_capture,
                        cycle == 2 ? NULL : actual);
                    wl_session_set_delta_cb(reference,
                        cycle == 2 ? NULL : observed_multi_capture,
                        cycle == 2 ? NULL : expected);
                }
                if (cycle == 5) {
                    CHECK(!wl_session_insert(session, "l", extra, 0, 1));
                    CHECK(!wl_session_insert(reference, "l", extra, 0, 1));
                } else if (cycle == 4) {
                    CHECK(!wl_session_remove(session, "l", extra, 1, 1));
                    CHECK(!wl_session_remove(reference, "l", extra, 1, 1));
                } else {
                    CHECK(!wl_session_insert(session, "l", extra, 1, 1));
                    CHECK(!wl_session_insert(reference, "l", extra, 1, 1));
                    if (cycle == 0) {
                        CHECK(!wl_session_insert(session, "l", extra + 1, 1,
                            1));
                        CHECK(!wl_session_insert(reference, "l", extra + 1, 1,
                            1));
                    } else if (cycle == 2) {
                        const int64_t miss = 88;
                        CHECK(!wl_session_insert(session, "l", &miss, 1, 1));
                        CHECK(!wl_session_insert(reference, "l", &miss, 1, 1));
                    } else if (cycle == 3) {
                        CHECK(!wl_session_insert(session, "r", extra, 1, 2));
                        CHECK(!wl_session_insert(reference, "r", extra, 1, 2));
                    }
                }
                append_dispatches = append_selected_rows = 0;
                append_left_reads = append_right_reads = 0;
                append_stopped = false; append_stop_phase = UINT_MAX;
                append_audit_hits = 0;
                if (trial) {
                    append_stop_phase = (shape ==
                        3 ? union_phases : phases)[(trial - 1) / 2];
                    append_stop_head = 1;
                    append_stop_work = (trial - 1) % 2 != 0;
                    CHECK(!wl_evaluation_control_configure(control,
                        UINT64_C(1000000000)));
                }
                wl_columnar_session_test_observed_transaction_checkpoint =
                    append_stop_checkpoint;
                int rc = observed_multi_step(session);
                wl_columnar_session_test_observed_transaction_checkpoint = NULL;
                if (trial) {
                    CHECK(append_stopped);
                    if (append_stop_phase == 15) {
                        CHECK(rc == (append_stop_work
                            ? WL_EVALUATION_CONTROL_WORK_LIMIT : 0));
                        CHECK(session_find_rel((wl_col_session_t *)session,
                            "a") != old);
                        CHECK(
                            !((wl_col_session_t *)session)->pending_input_change);
                    }else {
                        CHECK(rc ==
                            (append_stop_work ? WL_EVALUATION_CONTROL_WORK_LIMIT
                            : WL_EVALUATION_CONTROL_CANCELLED));
                        CHECK(!actual->count);
                        CHECK(session_find_rel((wl_col_session_t *)session,
                            "a") == old);
                        CHECK(
                            ((wl_col_session_t *)session)->pending_input_change);
                    }
                    CHECK(!wl_evaluation_control_reset(control));
                    CHECK(!wl_evaluation_control_configure(control, 0));
                    CHECK(!observed_multi_step(session));
                } else {
                    CHECK(!rc);
                    /* Clearing the callback now succeeds at a completed boundary.
                     * Its ordinary insert requests bounded full recomputation. */
                    bool full = shape == 5 && cycle == 2;
                    CHECK(append_dispatches == (!full && cycle < 3
                        ? !shape ? 2u : (shape == 3 ||
                        shape == 5) ? 3u : 0u : 0u));
                    if (!full && (shape == 3 || shape == 5) && cycle < 3)
                        CHECK(append_left_reads == 2 &&
                            append_right_reads == 1);
                    CHECK(append_selected_rows == append_dispatches
                        * (cycle == 0 || cycle == 2 ? 2u : 1u));
                }
                CHECK(!wl_session_step(reference));
                CHECK(actual->count == expected->count);
                qsort(actual->events, actual->count, sizeof(actual->events[0]),
                    observed_multi_order);
                qsort(expected->events, expected->count,
                    sizeof(expected->events[0]), observed_multi_order);
                CHECK(!memcmp(actual->events, expected->events,
                    actual->count * sizeof(actual->events[0])));
                unsigned delivered = actual->count;
                CHECK(!observed_multi_step(session) &&
                    actual->count == delivered);
                for (unsigned h = 0; h < 2; ++h) {
                    col_rel_t *a = session_find_rel((wl_col_session_t *)session,
                            h ? "b" : "a");
                    col_rel_t *b =
                        session_find_rel((wl_col_session_t *)reference,
                            h ? "b" : "a");
                    CHECK(a && b && a->nrows == b->nrows &&
                        a->ncols == b->ncols);
                    for (uint32_t row = 0; row < a->nrows; ++row)
                        for (uint32_t c = 0; c < a->ncols; ++c)
                            CHECK(a->columns[c][row] == b->columns[c][row]);
                }
            }
            CHECK(!wl_session_try_destroy(&session));
            wl_session_destroy(reference);
            wl_evaluation_control_release(control);
            wl_plan_free(plan); wirelog_program_free(program);
            CHECK(!wl_columnar_memory_reserved(
                    wl_columnar_memory_governor_ref_get(governor)));
            wl_columnar_memory_governor_ref_release(governor);
            free(actual); free(expected);
        }
    }
}

static wl_columnar_memory_governor_t *frontier_map_governor;
static wl_columnar_memory_reservation_t frontier_map_pressure;
static bool frontier_map_fault_fired;
static unsigned frontier_map_fault;

static void
frontier_map_fault_checkpoint(wl_evaluation_control_t *control, unsigned phase,
    uint32_t progress, const wl_columnar_eval_private_bindings_t *bindings)
{
    (void)control; (void)progress; (void)bindings;
    if (frontier_map_fault_fired) return;
    if (!frontier_map_fault && phase == 1) {
        uint64_t remaining = frontier_map_governor->budget_bytes
            - wl_columnar_memory_reserved(frontier_map_governor);
        CHECK(wl_columnar_memory_reserve_checked(frontier_map_governor,
            remaining,
            &frontier_map_pressure) == WL_COLUMNAR_MEMORY_ADMISSION_OK);
        frontier_map_fault_fired = true;
    } else if (frontier_map_fault && phase == 42) {
        wl_columnar_session_test_fail_frontier_map_allocation = true;
        frontier_map_fault_fired = true;
    }
}

static void
test_controlled_frontier_map_failures(void)
{
    /* No JOIN indexes can be reclaimed to hide metadata admission denial. */
    for (unsigned recursive = 0; recursive < 2; ++recursive)
        for (unsigned fault = 0; fault < 2; ++fault) {
            char source[512];
            snprintf(source, sizeof(source),
                ".decl l(x:int64)\n.decl a(x:int64)\n.decl b(x:int64)\n"
                "a(x) :- l(x).\na(x) :- l(x), x > 0.\n%s",
                recursive ? "a(x) :- b(x).\nb(x) :- a(x).\n"
                : "b(x) :- l(x).\n");
            wirelog_error_t error;
            wirelog_program_t *program = wirelog_parse_string(source, &error);
            CHECK(program);
            wl_plan_t *plan = NULL;
            CHECK(!wl_plan_from_program(program, &plan));
            wl_evaluation_control_t *control = NULL;
            CHECK(!wl_evaluation_control_create(0, &control));
            wl_columnar_memory_resolution_t resolution = {
                .budget_bytes = WL_COLUMNAR_MEMORY_MIN_BUDGET,
                .usable_bytes = WL_COLUMNAR_MEMORY_MIN_BUDGET,
                .mode = WL_COLUMNAR_MEMORY_MODE_ENFORCING
            };
            wl_columnar_memory_governor_ref_t *governor =
                wl_columnar_memory_governor_ref_create(&resolution);
            CHECK(governor);
            wl_session_options_t options; wl_session_options_init(&options);
            options.evaluation_control = control;
            options.memory_governor = governor;
            wl_session_t *session = NULL, *reference = NULL;
            CHECK(!wl_session_create_with_options(wl_backend_columnar(), plan,
                1,
                &options, &session));
            CHECK(!wl_session_create(wl_backend_columnar(), plan, 1,
                &reference));
            ((wl_col_session_t *)reference)->diff_enabled = false;
            observed_multi_capture_t *actual = calloc(1, sizeof(*actual));
            observed_multi_capture_t *expected = calloc(1, sizeof(*expected));
            CHECK(actual && expected);
            wl_session_set_delta_cb(session, observed_multi_capture, actual);
            wl_session_set_delta_cb(reference, observed_multi_capture,
                expected);
            const int64_t first = 1, extra = 2;
            CHECK(!wl_session_insert(session, "l", &first, 1, 1));
            CHECK(!wl_session_insert(reference, "l", &first, 1, 1));
            CHECK(!observed_multi_step(session) && !wl_session_step(reference));
            const char *names[] = {"a", "b"};
            col_rel_t *old[2]; col_relation_snapshot_t snapshots[2];
            for (unsigned h = 0; h < 2; ++h) {
                old[h] = session_find_rel((wl_col_session_t *)session,
                        names[h]);
                CHECK(old[h]);
                snapshots[h] = wl_columnar_relation_snapshot(old[h]);
            }
            actual->count = expected->count = 0;
            CHECK(!wl_session_insert(session, "l", &extra, 1, 1));
            CHECK(!wl_session_insert(reference, "l", &extra, 1, 1));
            frontier_map_governor =
                wl_columnar_memory_governor_ref_get(governor);
            frontier_map_fault = fault; frontier_map_fault_fired = false;
            wl_columnar_memory_reservation_init(&frontier_map_pressure);
            wl_columnar_session_test_observed_transaction_checkpoint =
                frontier_map_fault_checkpoint;
            int rc = EAGAIN; unsigned turns = 0;
            while (rc == EAGAIN && !frontier_map_fault_fired) {
                rc = wl_session_step(session); CHECK(++turns < 100000);
            }
            CHECK(frontier_map_fault_fired);
            /* Release competing credit before advancing any retained cleanup. */
            if (!fault) CHECK(wl_columnar_memory_rollback(
                        &frontier_map_pressure));
            if (rc == EAGAIN) rc = observed_multi_step(session);
            wl_columnar_session_test_observed_transaction_checkpoint = NULL;
            CHECK(rc == (fault ? ENOMEM : ENOSPC));
            CHECK(!wl_columnar_session_test_fail_frontier_map_allocation);
            CHECK(!actual->count &&
                ((wl_col_session_t *)session)->pending_input_change);
            for (unsigned h = 0; h < 2; ++h) {
                CHECK(session_find_rel((wl_col_session_t *)session,
                    names[h]) == old[h]);
                CHECK(wl_columnar_relation_snapshot_equal(snapshots[h],
                    wl_columnar_relation_snapshot(old[h])));
            }
            CHECK(!wl_evaluation_control_reset(control));
            CHECK(!wl_evaluation_control_configure(control, 0));
            CHECK(!observed_multi_step(session) && !wl_session_step(reference));
            CHECK(actual->count == expected->count);
            qsort(actual->events, actual->count, sizeof(actual->events[0]),
                observed_multi_order);
            qsort(expected->events, expected->count,
                sizeof(expected->events[0]), observed_multi_order);
            CHECK(!memcmp(actual->events, expected->events,
                actual->count * sizeof(actual->events[0])));
            for (unsigned h = 0; h < 2; ++h) {
                col_rel_t *a = session_find_rel((wl_col_session_t *)session,
                        names[h]);
                col_rel_t *b = session_find_rel((wl_col_session_t *)reference,
                        names[h]);
                CHECK(a && b && a->ncols == 1 && b->ncols == 1 &&
                    a->nrows == 2 && b->nrows == 2);
                for (uint32_t row = 0; row < 2;
                    ++row) CHECK(a->columns[0][row] == b->columns[0][row]);
            }
            unsigned delivered = actual->count;
            CHECK(!observed_multi_step(session) && actual->count == delivered);
            CHECK(!wl_session_try_destroy(&session));
            wl_session_destroy(reference);
            wl_evaluation_control_release(control); wl_plan_free(plan);
            wirelog_program_free(program);
            CHECK(!wl_columnar_memory_reserved(frontier_map_governor));
            wl_columnar_memory_governor_ref_release(governor); free(actual);
            free(expected);
        }
}

/* The MAIN_DIFF recipient. A DIFF action pays the differential fee, or one
 * of the ledger publication fees: DESCRIBE is PREPARE, COMMIT charges
 * INITIAL + APPLY + RELEASE and then ROUND. */
enum {
    DIFF_MAIN_RECIPIENT = WL_COLUMNAR_SESSION_MAIN_DIFF,
    DIFF_MAIN_PAY = WL_COLUMNAR_ARRANGEMENT_DIFF_PAY_WORK,
    DIFF_MAIN_DESCRIBE = WL_COLUMNAR_MEM_LEDGER_PUBLICATION_PREPARE_WORK,
    DIFF_MAIN_COMMIT_FIRST = WL_COLUMNAR_MEM_LEDGER_PUBLICATION_INITIAL_WORK
        + WL_COLUMNAR_MEM_LEDGER_PUBLICATION_APPLY_WORK
        + WL_COLUMNAR_MEM_LEDGER_PUBLICATION_RELEASE_WORK,
    DIFF_MAIN_COMMIT = DIFF_MAIN_COMMIT_FIRST
        + WL_COLUMNAR_MEM_LEDGER_PUBLICATION_ROUND_WORK,
    DIFF_MAIN_MAX = 4096
};

typedef struct {
    const wl_col_session_t *session;
    bool inject;
    unsigned count, refused, inserted, cancelled;
    uint64_t consumed[DIFF_MAIN_MAX];
    /* Injection plan in healthy-sequence positions. */
    unsigned pay_first, describe_first, commit_first, commit_second;
    unsigned pay_cancel, last;
    bool done_pay_first, done_describe, done_commit_first, done_commit_second;
    bool done_last, done_cancel;
    uint64_t refusing; /* expected consumption of the refused grant + 1 */
    bool cancelling, refusing_commit;
    /* Pre-action cancel mode: the same first PAY, first DESCRIBE, first
     * COMMIT and last PAY are cancelled on their open MAIN grant before
     * their first charge instead of refused. */
    bool precancel, precancelling, precancelling_commit;
    unsigned precancelled, begun_cancels;
    controlled_recursive_main_hook_t previous_advanced;
    /* Settled state after the retirement, compared across histories. */
    wl_mem_ledger_snapshot_t ledger;
    wl_evaluation_control_report_t original;
} diff_main_probe_t;

static diff_main_probe_t *diff_main_probe;

static bool
diff_main_fee(uint64_t fee)
{
    return fee == DIFF_MAIN_PAY || fee == DIFF_MAIN_DESCRIBE
           || fee == DIFF_MAIN_COMMIT;
}

static uint64_t
diff_main_limit(const wl_col_session_t *session, unsigned recipient,
    unsigned action, uint64_t capacity)
{
    diff_main_probe_t *p = diff_main_probe;
    (void)action;
    if (!p || session != p->session || recipient != DIFF_MAIN_RECIPIENT)
        return capacity;
    CHECK(capacity == WL_COLUMNAR_SESSION_MAIN_GRANT_WORK && !p->refusing
        && !p->cancelling && !p->precancelling);
    if (!p->inject || p->count < p->inserted) return capacity;
    const unsigned h = p->count - p->inserted;
    if (p->precancel) {
        bool *done = h == p->pay_first ? &p->done_pay_first
            : h == p->describe_first ? &p->done_describe
            : h == p->commit_first ? &p->done_commit_first
            : h == p->last ? &p->done_last : NULL;
        if (done && !*done) {
            *done = true; p->precancelling = true;
            p->precancelling_commit = h == p->commit_first;
        }
        return capacity;
    }
    if (h == p->pay_first && !p->done_pay_first) {
        p->done_pay_first = true; p->refusing = 1;
        return DIFF_MAIN_PAY - 1u;
    }
    if (h == p->describe_first && !p->done_describe) {
        p->done_describe = true; p->refusing = 1;
        return DIFF_MAIN_DESCRIBE - 1u;
    }
    if (h == p->commit_first && !p->done_commit_first) {
        /* Refused at its first charge: nothing is spent. */
        p->done_commit_first = true; p->refusing = 1;
        p->refusing_commit = true;
        return DIFF_MAIN_COMMIT_FIRST - 1u;
    }
    if (h == p->commit_second && !p->done_commit_second) {
        /* Refused at its ROUND charge after the first charge. */
        p->done_commit_second = true; p->refusing = DIFF_MAIN_COMMIT_FIRST + 1u;
        p->refusing_commit = true;
        return DIFF_MAIN_COMMIT - 1u;
    }
    if (h == p->last && !p->done_last) {
        p->done_last = true; p->refusing = 1;
        return DIFF_MAIN_PAY - 1u;
    }
    if (h == p->pay_cancel && !p->done_cancel) {
        p->done_cancel = true; p->cancelling = true;
    }
    return capacity;
}

static void
diff_main_advanced(wl_col_session_t *session, wl_evaluation_control_t *funding,
    uint64_t id, unsigned recipient, unsigned before, unsigned after,
    int result)
{
    diff_main_probe_t *p = diff_main_probe;
    if (p && session == p->session && recipient == DIFF_MAIN_RECIPIENT
        && p->precancelling) {
        /* The action stopped at its first charge; a cancelled payment or
         * description did not advance the cleanup. */
        CHECK(result == WL_EVALUATION_CONTROL_CANCELLED);
        CHECK(p->precancelling_commit || before == after);
    }
    if (p && session == p->session && recipient == DIFF_MAIN_RECIPIENT
        && p->cancelling) {
        /* A drain step that progressed returns 0 or EAGAIN; the stop latches
         * on the MAIN grant after its effect. */
        CHECK(!result || result == EAGAIN);
        wl_evaluation_control_request_cancel(funding);
        CHECK(wl_evaluation_control_charge_attempt(funding, id, 0)
            == WL_EVALUATION_CONTROL_CANCELLED);
    }
    if (p && p->previous_advanced)
        p->previous_advanced(session, funding, id, recipient, before, after,
            result);
}

/* The cancel latches on the open MAIN grant before the action runs, so its
 * first charge (a 0-work poll included) observes it. */
static void
diff_main_begun(wl_col_session_t *session, wl_evaluation_control_t *funding,
    uint64_t id, unsigned recipient, unsigned action, bool rebegun)
{
    diff_main_probe_t *p = diff_main_probe;
    (void)id; (void)action;
    if (!p || session != p->session || recipient != DIFF_MAIN_RECIPIENT
        || !p->precancelling) return;
    CHECK(rebegun);
    wl_evaluation_control_request_cancel(funding);
    ++p->begun_cancels;
}

static void
diff_main_report(const wl_col_session_t *session, unsigned recipient,
    unsigned action, wl_evaluation_control_report_t report, int result)
{
    diff_main_probe_t *p = diff_main_probe;
    (void)action;
    if (!p || session != p->session || recipient != DIFF_MAIN_RECIPIENT)
        return;
    if (p->precancelling) {
        /* Cancelled before its first charge: nothing is spent, the stop is
         * a cancellation, and the grant stayed whole (a refusal would show
         * the one-short limit and a WORK stop). */
        CHECK(result == WL_EVALUATION_CONTROL_CANCELLED && !report.consumed
            && report.stop_reason == WL_EVALUATION_CONTROL_CANCELLED
            && report.limit == WL_COLUMNAR_SESSION_MAIN_GRANT_WORK);
        if (p->precancelling_commit) {
            /* COMMIT consumes its description before its first charge. */
            p->inserted += 2u;
            p->precancelling_commit = false;
        }
        p->precancelling = false; ++p->precancelled;
        return;
    }
    if (p->refusing) {
        CHECK(result == WL_EVALUATION_CONTROL_WORK_LIMIT
            && report.consumed == p->refusing - 1u);
        if (p->refusing_commit) {
            /* COMMIT consumes its description before charging, so either
             * refusal is followed by an acknowledgement and a fresh
             * description before the retried commit. */
            p->inserted += 2u;
            p->refusing_commit = false;
        }
        p->refusing = 0; ++p->refused;
        return;
    }
    CHECK(p->count < DIFF_MAIN_MAX && diff_main_fee(report.consumed));
    if (p->cancelling) {
        p->cancelling = false; ++p->cancelled;
    }
    p->consumed[p->count++] = report.consumed;
}

static void
diff_main_history(diff_main_probe_t *p, const diff_main_probe_t *healthy)
{
    const char *source = ".decl l(x:int64)\n.decl r(x:int64,y:int64)\n"
        ".decl a(x:int64,y:int64)\n.decl b(x:int64,y:int64)\n"
        "a(x,y) :- l(x), r(x,y).\nb(x,y) :- l(x), r(x,y).\n";
    wirelog_error_t error;
    wirelog_program_t *program = wirelog_parse_string(source, &error);
    CHECK(program);
    wl_plan_t *plan = NULL;
    CHECK(!wl_plan_from_program(program, &plan));
    wl_evaluation_control_t *control = NULL;
    CHECK(!wl_evaluation_control_create(0, &control));
    wl_session_options_t options;
    wl_session_options_init(&options);
    options.evaluation_control = control;
    wl_columnar_memory_resolution_t resolution = {
        .budget_bytes = WL_COLUMNAR_MEMORY_MIN_BUDGET,
        .usable_bytes = WL_COLUMNAR_MEMORY_MIN_BUDGET,
        .mode = WL_COLUMNAR_MEMORY_MODE_ENFORCING
    };
    wl_columnar_memory_governor_ref_t *governor =
        wl_columnar_memory_governor_ref_create(&resolution);
    CHECK(governor); options.memory_governor = governor;
    wl_session_t *session = NULL, *reference = NULL;
    CHECK(!wl_session_create_with_options(wl_backend_columnar(), plan, 1,
        &options, &session));
    CHECK(!wl_session_create(wl_backend_columnar(), plan, 1, &reference));
    ((wl_col_session_t *)reference)->diff_enabled = false;
    const int64_t left[] = {1, 2}, right[] = {1, 1, 2, 2};
    CHECK(!wl_session_insert(session, "l", left, 2, 1));
    CHECK(!wl_session_insert(reference, "l", left, 2, 1));
    CHECK(!wl_session_insert(session, "r", right, 2, 2));
    CHECK(!wl_session_insert(reference, "r", right, 2, 2));
    observed_multi_capture_t *actual = calloc(1, sizeof(*actual));
    observed_multi_capture_t *expected = calloc(1, sizeof(*expected));
    CHECK(actual && expected);
    wl_session_set_delta_cb(session, observed_multi_capture, actual);
    wl_session_set_delta_cb(reference, observed_multi_capture, expected);
    CHECK(!observed_multi_step(session) && !wl_session_step(reference));
    actual->count = expected->count = 0;
    /* Two changed EDBs rebuild the arrangement and retire the old one. */
    const int64_t extra[] = {1, 3};
    CHECK(!wl_session_insert(session, "r", extra, 1, 2));
    CHECK(!wl_session_insert(reference, "r", extra, 1, 2));
    CHECK(!wl_session_insert(session, "l", left, 1, 1));
    CHECK(!wl_session_insert(reference, "l", left, 1, 1));

    p->session = (wl_col_session_t *)session;
    if (p->inject) {
        /* The healthy retirement opens and closes with payments; the
         * description precedes each commit and the cancelled payment lies
         * between the two refused commits, so every target fires once. */
        CHECK(healthy->consumed[0] == DIFF_MAIN_PAY
            && healthy->consumed[healthy->count - 1u] == DIFF_MAIN_PAY);
        p->pay_first = 0; p->last = healthy->count - 1u;
        p->describe_first = p->commit_first = p->commit_second = UINT_MAX;
        for (unsigned i = 0; i < healthy->count; ++i) {
            if (healthy->consumed[i] == DIFF_MAIN_DESCRIBE
                && p->describe_first == UINT_MAX) p->describe_first = i;
            if (healthy->consumed[i] == DIFF_MAIN_COMMIT) {
                if (p->commit_first == UINT_MAX) p->commit_first = i;
                else if (p->commit_second == UINT_MAX) p->commit_second = i;
            }
        }
        CHECK(p->describe_first != UINT_MAX && p->commit_second != UINT_MAX);
        p->pay_cancel = UINT_MAX;
        for (unsigned i = p->commit_first + 1u; i < p->commit_second; ++i)
            if (healthy->consumed[i] == DIFF_MAIN_PAY) {
                p->pay_cancel = i; break;
            }
        CHECK(p->pay_cancel != UINT_MAX);
    }
    p->previous_advanced = wl_columnar_session_test_main_action_advanced;
    diff_main_probe = p;
    wl_columnar_session_test_main_limit = diff_main_limit;
    wl_columnar_session_test_main_action_report = diff_main_report;
    wl_columnar_session_test_main_action_advanced = diff_main_advanced;
    wl_columnar_session_test_main_action_begun = diff_main_begun;
    int rc = observed_multi_step(session);
    wl_columnar_session_test_main_action_begun = NULL;
    wl_columnar_session_test_main_limit = NULL;
    wl_columnar_session_test_main_action_report = NULL;
    wl_columnar_session_test_main_action_advanced = p->previous_advanced;
    diff_main_probe = NULL;
    CHECK(!rc && !wl_session_step(reference) && !p->refusing
        && !p->cancelling && !p->precancelling);

    wl_col_session_t *cs = (wl_col_session_t *)session;
    CHECK(!cs->diff_txn_count && actual->count == expected->count);
    wl_mem_ledger_snapshot(&cs->mem_ledger, &p->ledger);
    CHECK(!wl_evaluation_control_report(control, &p->original));
    qsort(actual->events, actual->count, sizeof(actual->events[0]),
        observed_multi_order);
    qsort(expected->events, expected->count, sizeof(expected->events[0]),
        observed_multi_order);
    CHECK(!memcmp(actual->events, expected->events,
        actual->count * sizeof(actual->events[0])));
    CHECK(!wl_session_try_destroy(&session));
    wl_session_destroy(reference);
    wl_evaluation_control_release(control);
    wl_plan_free(plan); wirelog_program_free(program);
    CHECK(!wl_columnar_memory_reserved(
            wl_columnar_memory_governor_ref_get(governor)));
    wl_columnar_memory_governor_ref_release(governor);
    free(actual); free(expected);
    p->session = NULL;
}

/* An actual observed transaction retires its old differential arrangement
 * through MAIN_DIFF. One short of a payment or description refuses it with
 * nothing spent. A COMMIT refused at its first charge spends nothing, and at
 * its ROUND charge keeps the first charge; either way its description was
 * consumed, so an acknowledgement and a fresh description precede the retry.
 * A cancel after a payment keeps its effect. The injected history performs
 * exactly the healthy sequence with those two actions before each refused
 * commit, and delivers the reference session's events. A third history
 * cancels the first payment, description and commit and the last payment on
 * their open MAIN grant before their first charge: each stops CANCELLED with
 * nothing spent and the whole grant left, and the cancelled commit again
 * needs a fresh acknowledgement and description. */
static void
test_controlled_persistent_diff_main_stops(void)
{
    diff_main_probe_t *healthy = calloc(1, sizeof(*healthy));
    diff_main_probe_t *injected = calloc(1, sizeof(*injected));
    CHECK(healthy && injected);
    diff_main_history(healthy, NULL);
    printf("observed MAIN_DIFF: %u actions per healthy retirement\n",
        healthy->count);
    CHECK(healthy->count >= 3u && !healthy->refused && !healthy->cancelled);
    injected->inject = true;
    diff_main_history(injected, healthy);
    CHECK(injected->refused == 5u && injected->cancelled == 1u
        && injected->inserted == 4u
        && injected->count == healthy->count + 4u);
    unsigned j = 0;
    for (unsigned i = 0; i < healthy->count; ++i) {
        if (i == injected->commit_first || i == injected->commit_second) {
            CHECK(injected->consumed[j] == DIFF_MAIN_PAY
                && injected->consumed[j + 1u] == DIFF_MAIN_DESCRIBE);
            j += 2u;
        }
        CHECK(injected->consumed[j++] == healthy->consumed[i]);
    }
    CHECK(j == injected->count);
    /* MAIN refusals, cancels and the repeated acknowledgement and
     * description leave the ledger settled exactly as the healthy history
     * does, and never touch the original control's work or result. */
    CHECK(injected->ledger.current_bytes == healthy->ledger.current_bytes
        && !memcmp(injected->ledger.subsys_bytes, healthy->ledger.subsys_bytes,
        sizeof(healthy->ledger.subsys_bytes)));
    CHECK(injected->original.consumed == healthy->original.consumed
        && injected->original.limit == healthy->original.limit
        && injected->original.stop_reason == healthy->original.stop_reason
        && injected->original.execution_status
        == healthy->original.execution_status
        && injected->original.cleanup_status
        == healthy->original.cleanup_status
        && injected->original.result == healthy->original.result);

    /* Cancelling the same positions before their first charge spends
     * nothing. A cancelled COMMIT has consumed its description exactly as a
     * refused one, and the settled state again equals the healthy one. */
    diff_main_probe_t *cancelled = calloc(1, sizeof(*cancelled));
    CHECK(cancelled);
    cancelled->inject = cancelled->precancel = true;
    diff_main_history(cancelled, healthy);
    CHECK(cancelled->precancelled == 4u && cancelled->begun_cancels == 4u
        && !cancelled->refused && !cancelled->cancelled
        && cancelled->inserted == 2u
        && cancelled->count == healthy->count + 2u);
    j = 0;
    for (unsigned i = 0; i < healthy->count; ++i) {
        if (i == cancelled->commit_first) {
            CHECK(cancelled->consumed[j] == DIFF_MAIN_PAY
                && cancelled->consumed[j + 1u] == DIFF_MAIN_DESCRIBE);
            j += 2u;
        }
        CHECK(cancelled->consumed[j++] == healthy->consumed[i]);
    }
    CHECK(j == cancelled->count);
    CHECK(cancelled->ledger.current_bytes == healthy->ledger.current_bytes
        && !memcmp(cancelled->ledger.subsys_bytes,
        healthy->ledger.subsys_bytes, sizeof(healthy->ledger.subsys_bytes)));
    CHECK(cancelled->original.consumed == healthy->original.consumed
        && cancelled->original.limit == healthy->original.limit
        && cancelled->original.stop_reason == healthy->original.stop_reason
        && cancelled->original.execution_status
        == healthy->original.execution_status
        && cancelled->original.cleanup_status
        == healthy->original.cleanup_status
        && cancelled->original.result == healthy->original.result);
    free(healthy); free(injected); free(cancelled);
}

/* Observer MAIN recipients. Each observer action pays the observer MAIN
 * fee. */
enum {
    OBSERVER_MAIN_REGISTER = WL_COLUMNAR_SESSION_MAIN_OBSERVER_REGISTER,
    OBSERVER_MAIN_OBSERVE = WL_COLUMNAR_SESSION_MAIN_OBSERVER,
    OBSERVER_MAIN_FINISH = WL_COLUMNAR_SESSION_MAIN_OBSERVER_FINISH,
    OBSERVER_MAIN_RELEASE = WL_COLUMNAR_SESSION_MAIN_OBSERVER_RELEASE,
    OBSERVER_MAIN_FEE = WL_COLUMNAR_SESSION_OBSERVER_MAIN_WORK,
    OBSERVER_MAIN_MAX = 4096,
    /* Observer reason recorded when the transaction committed and its step
     * published (session.c observer FINISH selection). */
    OBSERVER_MAIN_COMMITTED_REASON = 3
};

typedef struct {
    const wl_col_session_t *session;
    bool inject;
    unsigned count, refused, cancelled, committed_finishes;
    unsigned recipient[OBSERVER_MAIN_MAX], action[OBSERVER_MAIN_MAX];
    unsigned targets[8], cancel_at;
    bool done[8], cancel_done, refusing, cancelling;
    /* Pre-action cancel mode: the same eight targets are cancelled on their
     * open MAIN grant before their first charge instead of refused. */
    bool precancel, precancelling;
    unsigned precancelled, begun_cancels;
    const unsigned *healthy_recipient, *healthy_action;
    uint64_t begun_view[16];
    controlled_recursive_main_hook_t previous_advanced;
    void (*previous_begun)(wl_col_session_t *, wl_evaluation_control_t *,
        uint64_t, unsigned, unsigned, bool);
    wl_mem_ledger_snapshot_t ledger;
    wl_evaluation_control_report_t original;
    /* Observer resources before the committed epoch and after its final
     * release, and the governor's reservation after that release. */
    observer_resource_baseline_t before, after;
    uint64_t governor_reserved;
} observer_main_probe_t;

static observer_main_probe_t *observer_main_probe;

static bool
observer_main_recipient(unsigned recipient)
{
    return recipient == OBSERVER_MAIN_REGISTER
           || recipient == OBSERVER_MAIN_OBSERVE
           || recipient == OBSERVER_MAIN_FINISH
           || recipient == OBSERVER_MAIN_RELEASE;
}

static uint64_t
observer_main_limit(const wl_col_session_t *session, unsigned recipient,
    unsigned action, uint64_t capacity)
{
    observer_main_probe_t *p = observer_main_probe;
    (void)action;
    if (!p || session != p->session || !observer_main_recipient(recipient))
        return capacity;
    CHECK(capacity == WL_COLUMNAR_SESSION_MAIN_GRANT_WORK && !p->refusing
        && !p->cancelling && !p->precancelling);
    if (!p->inject && !p->precancel) return capacity;
    for (unsigned t = 0; t < 8; ++t)
        if (p->count == p->targets[t] && !p->done[t]) {
            p->done[t] = true;
            if (p->precancel) {
                /* The cancelled grant is the healthy action at this
                 * position. */
                CHECK(recipient == p->healthy_recipient[p->count]
                    && action == p->healthy_action[p->count]);
                p->precancelling = true; return capacity;
            }
            p->refusing = true;
            return OBSERVER_MAIN_FEE - 1u;
        }
    if (p->count == p->cancel_at && !p->cancel_done) {
        p->cancel_done = true; p->cancelling = true;
    }
    return capacity;
}

static void
observer_main_advanced(wl_col_session_t *session,
    wl_evaluation_control_t *funding, uint64_t id, unsigned recipient,
    unsigned before, unsigned after, int result)
{
    observer_main_probe_t *p = observer_main_probe;
    if (p && session == p->session && observer_main_recipient(recipient)
        && p->precancelling) {
        /* Stopped at its first charge: the resource phase (moved by BEGIN,
         * OBSERVE and STEP) and the observer MAIN state (moved by REGISTER,
         * FINISH, ACK and RELEASE) are as they were when the grant opened. */
        uint64_t view[16];
        CHECK(result == WL_EVALUATION_CONTROL_CANCELLED && before == after);
        /* The first ten view words are the observer's own progress
         * (identity through resource_done); the rest describe the MAIN
         * action and its recorded result, which every action updates. */
        CHECK(!wl_columnar_session_test_observer_main_view(session, view)
            && !memcmp(view, p->begun_view, 10u * sizeof(view[0])));
    }
    if (p && session == p->session && observer_main_recipient(recipient)
        && p->cancelling) {
        CHECK(!result || result == EAGAIN);
        wl_evaluation_control_request_cancel(funding);
        CHECK(wl_evaluation_control_charge_attempt(funding, id, 0)
            == WL_EVALUATION_CONTROL_CANCELLED);
    }
    if (p && p->previous_advanced)
        p->previous_advanced(session, funding, id, recipient, before, after,
            result);
}

/* The cancel latches on the open MAIN grant before the action runs, so its
 * first charge, a 0-work poll included, observes it. */
static void
observer_main_begun(wl_col_session_t *session,
    wl_evaluation_control_t *funding, uint64_t id, unsigned recipient,
    unsigned action, bool rebegun)
{
    observer_main_probe_t *p = observer_main_probe;
    if (p && session == p->session && observer_main_recipient(recipient)
        && p->precancelling) {
        CHECK(rebegun);
        CHECK(!wl_columnar_session_test_observer_main_view(session,
            p->begun_view));
        wl_evaluation_control_request_cancel(funding);
        ++p->begun_cancels;
    }
    if (p && p->previous_begun)
        p->previous_begun(session, funding, id, recipient, action, rebegun);
}

static void
observer_main_report(const wl_col_session_t *session, unsigned recipient,
    unsigned action, wl_evaluation_control_report_t report, int result)
{
    observer_main_probe_t *p = observer_main_probe;
    if (!p || session != p->session || !observer_main_recipient(recipient))
        return;
    if (p->precancelling) {
        /* Cancelled before its first charge: nothing is spent, the stop is
         * a cancellation and the whole grant is left. */
        CHECK(result == WL_EVALUATION_CONTROL_CANCELLED && !report.consumed
            && report.stop_reason == WL_EVALUATION_CONTROL_CANCELLED
            && report.limit == WL_COLUMNAR_SESSION_MAIN_GRANT_WORK);
        p->precancelling = false; ++p->precancelled;
        return;
    }
    if (p->refusing) {
        CHECK(result == WL_EVALUATION_CONTROL_WORK_LIMIT && !report.consumed);
        p->refusing = false; ++p->refused;
        return;
    }
    /* A resource STEP pays its quote: the default resource step work on the
     * phases this history reaches, none of which charges itself (those quote
     * 1). Every other observer action pays the observer MAIN fee; the two
     * names are numerically equal today. */
    const bool resource_step = recipient == OBSERVER_MAIN_OBSERVE
        && action == WL_COLUMNAR_EVAL_DELTA_RESOURCE_CALL_STEP;
    CHECK(report.consumed == (resource_step
        ? (uint64_t)WL_COLUMNAR_EVAL_DELTA_RESOURCE_STEP_WORK
        : (uint64_t)OBSERVER_MAIN_FEE) && p->count < OBSERVER_MAIN_MAX);
    if (p->cancelling) {
        p->cancelling = false; ++p->cancelled;
    }
    if (recipient == OBSERVER_MAIN_FINISH) {
        uint64_t view[16];
        CHECK(!wl_columnar_session_test_observer_main_view(session, view)
            && view[0] && view[6] == OBSERVER_MAIN_COMMITTED_REASON);
        ++p->committed_finishes;
    }
    p->recipient[p->count] = recipient;
    p->action[p->count++] = action;
}

static void
observer_main_history(observer_main_probe_t *p,
    const observer_main_probe_t *healthy)
{
    const char *source = ".decl l(x:int64)\n.decl r(x:int64,y:int64)\n"
        ".decl a(x:int64,y:int64)\n.decl b(x:int64,y:int64)\n"
        "a(x,y) :- l(x), r(x,y).\nb(x,y) :- l(x), r(x,y).\n";
    wirelog_error_t error;
    wirelog_program_t *program = wirelog_parse_string(source, &error);
    CHECK(program);
    wl_plan_t *plan = NULL;
    CHECK(!wl_plan_from_program(program, &plan));
    wl_evaluation_control_t *control = NULL;
    CHECK(!wl_evaluation_control_create(0, &control));
    wl_session_options_t options;
    wl_session_options_init(&options);
    options.evaluation_control = control;
    wl_columnar_memory_resolution_t resolution = {
        .budget_bytes = WL_COLUMNAR_MEMORY_MIN_BUDGET,
        .usable_bytes = WL_COLUMNAR_MEMORY_MIN_BUDGET,
        .mode = WL_COLUMNAR_MEMORY_MODE_ENFORCING
    };
    wl_columnar_memory_governor_ref_t *governor =
        wl_columnar_memory_governor_ref_create(&resolution);
    CHECK(governor); options.memory_governor = governor;
    wl_session_t *session = NULL, *reference = NULL;
    CHECK(!wl_session_create_with_options(wl_backend_columnar(), plan, 1,
        &options, &session));
    CHECK(!wl_session_create(wl_backend_columnar(), plan, 1, &reference));
    ((wl_col_session_t *)reference)->diff_enabled = false;
    const int64_t left[] = {1, 2}, right[] = {1, 1, 2, 2};
    CHECK(!wl_session_insert(session, "l", left, 2, 1));
    CHECK(!wl_session_insert(reference, "l", left, 2, 1));
    CHECK(!wl_session_insert(session, "r", right, 2, 2));
    CHECK(!wl_session_insert(reference, "r", right, 2, 2));
    observed_multi_capture_t *actual = calloc(1, sizeof(*actual));
    observed_multi_capture_t *expected = calloc(1, sizeof(*expected));
    CHECK(actual && expected);
    wl_session_set_delta_cb(session, observed_multi_capture, actual);
    wl_session_set_delta_cb(reference, observed_multi_capture, expected);
    CHECK(!observed_multi_step(session) && !wl_session_step(reference));
    actual->count = expected->count = 0;
    CHECK(!observer_resource_baseline((const wl_col_session_t *)session,
        &p->before));
    /* The second epoch commits and publishes, so its observer is the
     * committed one: REGISTER, the resource BEGIN, OBSERVE and STEP calls,
     * FINISH, ACK and RELEASE. */
    const int64_t extra[] = {1, 3};
    CHECK(!wl_session_insert(session, "r", extra, 1, 2));
    CHECK(!wl_session_insert(reference, "r", extra, 1, 2));

    p->session = (wl_col_session_t *)session;
    if (p->inject || p->precancel) {
        /* REGISTER and RELEASE have their own recipients and FINISH has
         * recipient 15; BEGIN, OBSERVE, STEP and ACK share recipient 14 and
         * are told apart by their resource call. */
        const unsigned none = UINT_MAX;
        unsigned reg = none, begin = none, step = none, finish = none;
        unsigned ack = none, release = none, observe[3] = {none, none, none};
        unsigned observes = 0;
        for (unsigned i = 0; i < healthy->count; ++i) {
            unsigned r = healthy->recipient[i], a = healthy->action[i];
            if (r == OBSERVER_MAIN_REGISTER && reg == none) reg = i;
            if (r == OBSERVER_MAIN_RELEASE && release == none) release = i;
            if (r == OBSERVER_MAIN_FINISH && finish == none) finish = i;
            if (r != OBSERVER_MAIN_OBSERVE) continue;
            if (a == WL_COLUMNAR_EVAL_DELTA_RESOURCE_CALL_BEGIN
                && begin == none) begin = i;
            if (a == WL_COLUMNAR_EVAL_DELTA_RESOURCE_CALL_STEP && step == none)
                step = i;
            if (a == WL_COLUMNAR_EVAL_DELTA_RESOURCE_CALL_ACK && ack == none)
                ack = i;
            if (a == WL_COLUMNAR_EVAL_DELTA_RESOURCE_CALL_OBSERVE) {
                if (observes < 2) observe[observes] = i;
                ++observes;
            }
        }
        CHECK(observes >= 4u);
        /* The middle OBSERVE, counted among all OBSERVE calls. */
        for (unsigned i = 0, k = 0; i < healthy->count; ++i)
            if (healthy->recipient[i] == OBSERVER_MAIN_OBSERVE
                && healthy->action[i] ==
                WL_COLUMNAR_EVAL_DELTA_RESOURCE_CALL_OBSERVE
                && k++ == observes / 2u) observe[2] = i;
        CHECK(reg != none && begin != none && step != none && finish != none
            && ack != none && release != none && observe[2] != observe[1]);
        p->targets[0] = reg; p->targets[1] = begin;
        p->targets[2] = observe[0]; p->targets[3] = observe[2];
        p->targets[4] = step; p->targets[5] = finish;
        p->targets[6] = ack; p->targets[7] = release;
        /* The second OBSERVE is cancelled after its effect. */
        p->cancel_at = p->inject ? observe[1] : UINT_MAX;
    }
    p->previous_advanced = wl_columnar_session_test_main_action_advanced;
    p->previous_begun = wl_columnar_session_test_main_action_begun;
    observer_main_probe = p;
    wl_columnar_session_test_main_limit = observer_main_limit;
    wl_columnar_session_test_main_action_report = observer_main_report;
    wl_columnar_session_test_main_action_advanced = observer_main_advanced;
    wl_columnar_session_test_main_action_begun = observer_main_begun;
    int rc = observed_multi_step(session);
    wl_columnar_session_test_main_limit = NULL;
    wl_columnar_session_test_main_action_report = NULL;
    wl_columnar_session_test_main_action_advanced = p->previous_advanced;
    wl_columnar_session_test_main_action_begun = p->previous_begun;
    observer_main_probe = NULL;
    CHECK(!rc && !wl_session_step(reference) && !p->refusing
        && !p->cancelling && !p->precancelling);

    wl_col_session_t *cs = (wl_col_session_t *)session;
    CHECK(!cs->diff_txn_count && actual->count == expected->count);
    wl_mem_ledger_snapshot(&cs->mem_ledger, &p->ledger);
    CHECK(!wl_evaluation_control_report(control, &p->original));
    qsort(actual->events, actual->count, sizeof(actual->events[0]),
        observed_multi_order);
    qsort(expected->events, expected->count, sizeof(expected->events[0]),
        observed_multi_order);
    CHECK(!memcmp(actual->events, expected->events,
        actual->count * sizeof(actual->events[0])));
    /* Nothing is delivered again once the committed epoch is acknowledged. */
    unsigned delivered = actual->count;
    CHECK(!observed_multi_step(session) && actual->count == delivered);
    /* After the final release the observer resources are back where they
     * were before the epoch. The acknowledgement at DONE zeroes the reserved
     * bytes and the retirement state, and no observer, build or prepare
     * object remains. */
    CHECK(!observer_resource_baseline(cs, &p->after));
    CHECK(!memcmp(&p->after, &p->before, sizeof(p->after)));
    CHECK(!p->after.observer && !p->after.build && !p->after.prepare
        && !p->after.reserved_bytes && !p->after.retirement_gc
        && p->after.retirement == WL_COLUMNAR_EVAL_DELTA_OBSERVER_RETIRE_NONE);
    p->governor_reserved = wl_columnar_memory_reserved(
        wl_columnar_memory_governor_ref_get(governor));
    CHECK(!wl_session_try_destroy(&session));
    wl_session_destroy(reference);
    wl_evaluation_control_release(control);
    wl_plan_free(plan); wirelog_program_free(program);
    CHECK(!wl_columnar_memory_reserved(
            wl_columnar_memory_governor_ref_get(governor)));
    wl_columnar_memory_governor_ref_release(governor);
    free(actual); free(expected);
    p->session = NULL;
}

/* A committed observed epoch runs its observer through MAIN REGISTER, the
 * resource BEGIN, OBSERVE, STEP, FINISH and ACK calls, and RELEASE. One short
 * of the 128 fee at REGISTER, BEGIN, the first and a middle OBSERVE, STEP,
 * FINISH, ACK and RELEASE spends nothing, and a cancel after an OBSERVE keeps
 * its effect. The injected history performs exactly the healthy sequence of
 * recipients and calls, delivers the reference events once, and settles the
 * ledger and the original control as the healthy one does. So does a history
 * that cancels the same eight actions on their open grant before their first
 * charge. */
static void
test_controlled_committed_observer_main_stops(void)
{
    observer_main_probe_t *healthy = calloc(1, sizeof(*healthy));
    observer_main_probe_t *injected = calloc(1, sizeof(*injected));
    CHECK(healthy && injected);
    observer_main_history(healthy, NULL);
    printf("committed observer: %u MAIN actions per healthy epoch\n",
        healthy->count);
    CHECK(!healthy->refused && !healthy->cancelled
        && healthy->committed_finishes != 0u);
    printf("committed observer: %llu B reserved after the final release\n",
        (unsigned long long)healthy->governor_reserved);
    injected->inject = true;
    observer_main_history(injected, healthy);
    CHECK(injected->refused == 8u && injected->cancelled == 1u
        && injected->count == healthy->count
        && !memcmp(injected->recipient, healthy->recipient,
        healthy->count * sizeof(healthy->recipient[0]))
        && !memcmp(injected->action, healthy->action,
        healthy->count * sizeof(healthy->action[0])));
    CHECK(injected->ledger.current_bytes == healthy->ledger.current_bytes
        && !memcmp(injected->ledger.subsys_bytes, healthy->ledger.subsys_bytes,
        sizeof(healthy->ledger.subsys_bytes)));
    CHECK(injected->original.consumed == healthy->original.consumed
        && injected->original.limit == healthy->original.limit
        && injected->original.stop_reason == healthy->original.stop_reason
        && injected->original.execution_status
        == healthy->original.execution_status
        && injected->original.cleanup_status
        == healthy->original.cleanup_status
        && injected->original.result == healthy->original.result);

    observer_main_probe_t *cancelled = calloc(1, sizeof(*cancelled));
    CHECK(cancelled);
    cancelled->precancel = true;
    cancelled->healthy_recipient = healthy->recipient;
    cancelled->healthy_action = healthy->action;
    observer_main_history(cancelled, healthy);
    CHECK(cancelled->precancelled == 8u && cancelled->begun_cancels == 8u
        && !cancelled->refused && !cancelled->cancelled
        && cancelled->committed_finishes == healthy->committed_finishes
        && cancelled->count == healthy->count
        && !memcmp(cancelled->recipient, healthy->recipient,
        healthy->count * sizeof(healthy->recipient[0]))
        && !memcmp(cancelled->action, healthy->action,
        healthy->count * sizeof(healthy->action[0])));
    CHECK(cancelled->ledger.current_bytes == healthy->ledger.current_bytes
        && !memcmp(cancelled->ledger.subsys_bytes,
        healthy->ledger.subsys_bytes, sizeof(healthy->ledger.subsys_bytes)));
    CHECK(cancelled->original.consumed == healthy->original.consumed
        && cancelled->original.limit == healthy->original.limit
        && cancelled->original.stop_reason == healthy->original.stop_reason
        && cancelled->original.execution_status
        == healthy->original.execution_status
        && cancelled->original.cleanup_status
        == healthy->original.cleanup_status
        && cancelled->original.result == healthy->original.result);
    /* Refusals and cancels leave the observer resources and the governor's
     * reservation after the final release exactly as the healthy epoch. */
    CHECK(!memcmp(&injected->after, &healthy->after, sizeof(healthy->after))
        && !memcmp(&cancelled->after, &healthy->after,
        sizeof(healthy->after))
        && injected->governor_reserved == healthy->governor_reserved
        && cancelled->governor_reserved == healthy->governor_reserved);
    free(healthy); free(injected); free(cancelled);
}

static unsigned persistent_stop_phase, persistent_stop_hits;
static bool persistent_stop_work, persistent_stopped;
static void
persistent_stop(wl_evaluation_control_t *control, unsigned phase,
    uint64_t progress)
{
    (void)progress;
    if (phase != persistent_stop_phase || persistent_stopped) return;
    if (++persistent_stop_hits < 2 && phase != 6 && phase != 10 &&
        phase != 14) return;
    persistent_stopped = true;
    if (persistent_stop_work)
        CHECK(wl_evaluation_control_charge(control, UINT64_MAX)
            == WL_EVALUATION_CONTROL_WORK_LIMIT);
    else wl_evaluation_control_request_cancel(control);
}

static void
test_controlled_persistent_stops(void)
{
    const unsigned phases[] = {0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14,
                               15, 47, 48};
    const char *source = ".decl l(x:int64)\n.decl r(x:int64,y:int64)\n"
        ".decl a(x:int64,y:int64)\n.decl b(x:int64,y:int64)\n"
        "a(x,y) :- l(x), r(x,y).\nb(x,y) :- l(x), r(x,y).\n";
    for (unsigned point = 0; point < sizeof(phases)/sizeof(phases[0]);
        ++point){
        for (unsigned mode = 0; mode < 2; ++mode) {
            wirelog_error_t error;
            wirelog_program_t *program = wirelog_parse_string(source, &error);
            CHECK(program);
            wl_plan_t *plan = NULL;
            CHECK(!wl_plan_from_program(program, &plan));
            wl_evaluation_control_t *control = NULL;
            CHECK(!wl_evaluation_control_create(0, &control));
            wl_session_options_t options;
            wl_session_options_init(&options);
            options.evaluation_control = control;
            wl_columnar_memory_resolution_t resolution = {
                .budget_bytes = WL_COLUMNAR_MEMORY_MIN_BUDGET,
                .usable_bytes = WL_COLUMNAR_MEMORY_MIN_BUDGET,
                .mode = WL_COLUMNAR_MEMORY_MODE_ENFORCING
            };
            wl_columnar_memory_governor_ref_t *governor =
                wl_columnar_memory_governor_ref_create(&resolution);
            CHECK(governor); options.memory_governor = governor;
            wl_session_t *session = NULL, *reference = NULL;
            CHECK(!wl_session_create_with_options(wl_backend_columnar(), plan,
                1,
                &options, &session));
            CHECK(!wl_session_create(wl_backend_columnar(), plan, 1,
                &reference));
            ((wl_col_session_t *)reference)->diff_enabled = false;
            const int64_t left[] = {1, 2}, right[] = {1, 1, 2, 2};
            CHECK(!wl_session_insert(session, "l", left, 2, 1));
            CHECK(!wl_session_insert(reference, "l", left, 2, 1));
            CHECK(!wl_session_insert(session, "r", right, 2, 2));
            CHECK(!wl_session_insert(reference, "r", right, 2, 2));
            observed_multi_capture_t *actual = calloc(1, sizeof(*actual));
            observed_multi_capture_t *expected = calloc(1, sizeof(*expected));
            CHECK(actual && expected);
            wl_session_set_delta_cb(session, observed_multi_capture, actual);
            wl_session_set_delta_cb(reference, observed_multi_capture,
                expected);
            CHECK(!observed_multi_step(session) && !wl_session_step(reference));
            wl_col_session_t *cs = (wl_col_session_t *)session;
            CHECK(cs->diff_arr_count == 1);
            col_diff_arr_entry_t *registry = cs->diff_arr_entries;
            col_diff_arrangement_t *arr = registry[0].diff_arr;
            uint64_t generation = registry[0].generation;
            col_rel_t *heads[] = {session_find_rel(cs, "a"),
                                  session_find_rel(cs, "b")};
            col_relation_snapshot_t snapshots[] = {
                wl_columnar_relation_snapshot(heads[0]),
                wl_columnar_relation_snapshot(heads[1])
            };
            actual->count = expected->count = 0;
            const int64_t extra[] = {1, 3};
            bool reuse = phases[point] == 12 || phases[point] == 13;
            CHECK(!wl_session_insert(session, reuse ? "l" : "r", extra, 1,
                reuse ? 1 : 2));
            CHECK(!wl_session_insert(reference, reuse ? "l" : "r", extra, 1,
                reuse ? 1 : 2));
            if (!reuse) {
                /* Exercise full-source rebuild stops independently of the
                 * append-only delta-right route. Two changed EDBs fall back. */
                CHECK(!wl_session_insert(session, "l", left, 1, 1));
                CHECK(!wl_session_insert(reference, "l", left, 1, 1));
            }
            CHECK(!wl_evaluation_control_configure(control,
                UINT64_C(1000000000)));
            generation = registry[0].generation;
            persistent_stop_phase = phases[point]; persistent_stop_hits = 0;
            persistent_stop_work = mode != 0; persistent_stopped = false;
            wl_columnar_arrangement_test_diff_checkpoint = persistent_stop;
            wl_columnar_join_test_attempt_checkpoint = persistent_stop;
            int rc = observed_multi_step(session);
            wl_columnar_arrangement_test_diff_checkpoint = NULL;
            wl_columnar_join_test_attempt_checkpoint = NULL;
            if (!persistent_stopped) fprintf(stderr,
                    "missed persistent phase %u rc %d\n", phases[point], rc);
            CHECK(persistent_stopped);
            CHECK(rc ==
                (mode ? WL_EVALUATION_CONTROL_WORK_LIMIT :
                WL_EVALUATION_CONTROL_CANCELLED));
            CHECK(!actual->count && cs->diff_arr_entries == registry);
            CHECK(registry[0].diff_arr == arr &&
                registry[0].generation == generation);
            for (unsigned i = 0; i < 2; ++i) {
                CHECK(session_find_rel(cs, i ? "b" : "a") == heads[i]);
                CHECK(wl_columnar_relation_snapshot_equal(snapshots[i],
                    wl_columnar_relation_snapshot(heads[i])));
            }
            CHECK(!wl_evaluation_control_reset(control));
            CHECK(!wl_evaluation_control_configure(control, 0));
            rc = observed_multi_step(session);
            if (rc) fprintf(stderr, "persistent retry phase %u mode %u rc %d\n",
                    phases[point], mode, rc);
            CHECK(!rc && !wl_session_step(reference));
            CHECK(!cs->diff_txn_count && actual->count == expected->count);
            qsort(actual->events, actual->count, sizeof(actual->events[0]),
                observed_multi_order);
            qsort(expected->events, expected->count,
                sizeof(expected->events[0]), observed_multi_order);
            CHECK(!memcmp(actual->events, expected->events,
                actual->count*sizeof(actual->events[0])));
            CHECK(!wl_session_try_destroy(&session));
            wl_session_destroy(reference);
            wl_evaluation_control_release(control);
            wl_plan_free(plan); wirelog_program_free(program);
            CHECK(!wl_columnar_memory_reserved(
                    wl_columnar_memory_governor_ref_get(governor)));
            wl_columnar_memory_governor_ref_release(governor);
            free(actual); free(expected);
        }
    }
}

static wl_columnar_memory_governor_t *persistent_fault_governor;
static wl_columnar_memory_reservation_t persistent_pressure;
static wl_evaluation_control_t *persistent_public_control;
static unsigned persistent_fault_mode, persistent_fault_hits;
static bool persistent_fault_fired;
static void
persistent_fault(wl_evaluation_control_t *control, unsigned phase,
    uint64_t progress)
{
    (void)progress;
    if (persistent_fault_fired) return;
    if ((persistent_fault_mode == 2 && phase == 7)
        || (persistent_fault_mode == 8 && phase == 0)
        || (persistent_fault_mode == 9 && phase == 2)) {
        uint64_t remaining = persistent_fault_governor->budget_bytes
            - wl_columnar_memory_reserved(persistent_fault_governor);
        CHECK(wl_columnar_memory_reserve_checked(persistent_fault_governor,
            remaining,
            &persistent_pressure) == WL_COLUMNAR_MEMORY_ADMISSION_OK);
        persistent_fault_fired = true;
    } else if ((persistent_fault_mode == 5 || persistent_fault_mode == 6)
        && phase == 15 &&
        ++persistent_fault_hits == (persistent_fault_mode == 5 ? 5u : 7u)){
        persistent_fault_fired = true;
        CHECK(wl_evaluation_control_charge(control,
            UINT64_MAX) == WL_EVALUATION_CONTROL_WORK_LIMIT);
    } else if (persistent_fault_mode == 10 && phase == 8 && progress == 1) {
        persistent_fault_fired = true;
        wl_evaluation_control_request_cancel(control);
    } else if (persistent_fault_mode == 7 && phase == 17) {
        persistent_fault_fired = true;
        wl_evaluation_control_request_cancel(persistent_public_control);
    }
}

static void
test_controlled_persistent_refusals(void)
{
    const char *source = ".decl l(x:int64)\n.decl r(x:int64,y:int64)\n"
        ".decl a(x:int64,y:int64)\n.decl b(x:int64,y:int64)\n"
        "a(x,y) :- l(x), r(x,y).\nb(x,y) :- l(x), r(x,y).\n";
    for (unsigned mode = 0; mode < 11; ++mode) {
        wirelog_error_t error;
        wirelog_program_t *program = wirelog_parse_string(source, &error);
        CHECK(program);
        wl_plan_t *plan = NULL;
        CHECK(!wl_plan_from_program(program, &plan));
        wl_evaluation_control_t *control = NULL;
        CHECK(!wl_evaluation_control_create(0, &control));
        wl_session_options_t options;
        wl_session_options_init(&options); options.evaluation_control = control;
        wl_columnar_memory_resolution_t resolution = {
            .budget_bytes = WL_COLUMNAR_MEMORY_MIN_BUDGET,
            .usable_bytes = WL_COLUMNAR_MEMORY_MIN_BUDGET,
            .mode = WL_COLUMNAR_MEMORY_MODE_ENFORCING
        };
        wl_columnar_memory_governor_ref_t *governor =
            wl_columnar_memory_governor_ref_create(&resolution);
        CHECK(governor); options.memory_governor = governor;
        wl_session_t *session = NULL, *reference = NULL;
        CHECK(!wl_session_create_with_options(wl_backend_columnar(), plan, 1,
            &options, &session));
        CHECK(!wl_session_create(wl_backend_columnar(), plan, 1, &reference));
        ((wl_col_session_t *)reference)->diff_enabled = false;
        const int64_t left[] = {1, 2}, right[] = {1, 1, 2, 2}, extra[] = {1, 3};
        CHECK(!wl_session_insert(session, "l", left, 2, 1));
        CHECK(!wl_session_insert(reference, "l", left, 2, 1));
        CHECK(!wl_session_insert(session, "r", right, 2, 2));
        CHECK(!wl_session_insert(reference, "r", right, 2, 2));
        observed_multi_capture_t *actual = calloc(1, sizeof(*actual)),
            *expected = calloc(1, sizeof(*expected));
        CHECK(actual && expected);
        wl_session_set_delta_cb(session, observed_multi_capture, actual);
        wl_session_set_delta_cb(reference, observed_multi_capture, expected);
        CHECK(!observed_multi_step(session) && !wl_session_step(reference));
        wl_col_session_t *cs = (wl_col_session_t *)session;
        bool denial = mode == 2 || mode == 8 || mode == 9;
        bool change_right = denial || mode >= 5;
        CHECK(!wl_session_insert(session, change_right ? "r" : "l", extra, 1,
            change_right ? 2 : 1));
        CHECK(!wl_session_insert(reference, change_right ? "r" : "l", extra, 1,
            change_right ? 2 : 1));
        if (change_right) {
            CHECK(!wl_session_insert(session, "l", left, 1, 1));
            CHECK(!wl_session_insert(reference, "l", left, 1, 1));
        }
        col_diff_arr_entry_t *registry = cs->diff_arr_entries;
        col_diff_arrangement_t *arr = registry[0].diff_arr;
        col_rel_t *head = session_find_rel(cs, "a");
        col_diff_arrangement_pin_t pin = {0}; uint32_t key = 0;
        if (mode == 0) CHECK(!col_session_pin_diff_arrangement(cs, "r",
                session_find_rel(cs, "r"), &key, 1, &pin));
        if (mode == 1) arr->ht_next[0] = arr->current_nrows + 1;
        if (mode == 3) registry[0].transaction_pending = true;
        if (mode == 4) registry[0].invalidation_deferred = true;
        actual->count = expected->count = 0;
        persistent_fault_mode = mode; persistent_fault_hits = 0;
        persistent_fault_fired = false;
        persistent_fault_governor =
            wl_columnar_memory_governor_ref_get(governor);
        persistent_public_control = control;
        wl_columnar_memory_reservation_init(&persistent_pressure);
        CHECK(!wl_evaluation_control_configure(control, UINT64_C(1000000000)));
        wl_columnar_arrangement_test_diff_checkpoint = persistent_fault;
        int rc = EAGAIN;
        if (denial || mode == 10) {
            unsigned turns = 0;
            while (rc == EAGAIN && !persistent_fault_fired) {
                rc = wl_session_step(session);
                CHECK(++turns < 100000);
            }
            /* Admission fails synchronously after the selected checkpoint.
             * Release peer pressure before advancing retained cleanup. */
            CHECK(persistent_fault_fired);
            if (denial) CHECK(wl_columnar_memory_rollback(
                        &persistent_pressure));
        }
        if (mode == 10) {
            CHECK(!actual->count && cs->diff_arr_entries == registry);
            CHECK(wl_session_try_destroy(&session) == EBUSY && session);
            wl_columnar_arrangement_test_diff_checkpoint = NULL;
            CHECK(observed_multi_step(session) ==
                WL_EVALUATION_CONTROL_CANCELLED);
            CHECK(!actual->count && !cs->diff_txn_count);
            CHECK(!wl_session_try_destroy(&session));
            goto persistent_refusal_done;
        }
        if (rc == EAGAIN) rc = observed_multi_step(session);
        wl_columnar_arrangement_test_diff_checkpoint = NULL;
        int wanted = mode == 3 || mode == 4 ? ENOTSUP
            : denial ? ENOSPC : mode == 5 ||
            mode == 6 ? WL_EVALUATION_CONTROL_WORK_LIMIT : 0;
        if (rc != wanted) fprintf(stderr,
                "persistent fault mode %u expected %d got %d\n", mode, wanted,
                rc);
        CHECK(rc == wanted);
        if (denial || mode >= 5) CHECK(persistent_fault_fired);
        if (wanted) {
            CHECK(!actual->count && cs->diff_arr_entries == registry &&
                registry[0].diff_arr == arr);
            CHECK(session_find_rel(cs, "a") == head && !cs->diff_txn_count);
        }
        if (mode == 0) {
            CHECK(pin.active && pin.entry == registry && pin.arr == arr
                && cs->diff_arr_entries == registry &&
                registry[0].pin_count == 1
                && registry[0].diff_arr == arr);
            wl_columnar_source_access_writer_t writer = {0};
            CHECK(col_rel_source_writer_acquire(session_find_rel(cs, "r"),
                &writer) == EBUSY);
            col_diff_arrangement_pin_release(&pin);
            CHECK(!pin.active && registry[0].pin_count == 0);
        }
        if (mode == 3) registry[0].transaction_pending = false;
        if (mode == 4) registry[0].invalidation_deferred = false;
        CHECK(!wl_evaluation_control_reset(control));
        CHECK(!wl_evaluation_control_configure(control, 0));
        if (wanted) CHECK(!observed_multi_step(session));
        CHECK(!wl_session_step(reference));
        CHECK(actual->count == expected->count);
        qsort(actual->events, actual->count, sizeof(actual->events[0]),
            observed_multi_order);
        qsort(expected->events, expected->count, sizeof(expected->events[0]),
            observed_multi_order);
        CHECK(!memcmp(actual->events, expected->events,
            actual->count*sizeof(actual->events[0])));
        if (mode == 1) CHECK(cs->diff_arr_entries[0].diff_arr != arr);
        unsigned delivered = actual->count;
        CHECK(!observed_multi_step(session) && actual->count == delivered);
        CHECK(!wl_session_try_destroy(&session));
persistent_refusal_done:
        wl_session_destroy(reference); wl_evaluation_control_release(control);
        wl_plan_free(plan); wirelog_program_free(program);
        CHECK(!wl_columnar_memory_reserved(persistent_fault_governor));
        wl_columnar_memory_governor_ref_release(governor);
        persistent_fault_governor = NULL; persistent_public_control = NULL;
        free(actual); free(expected);
    }
}

static unsigned incremental_step_phase, incremental_step_hits;
static bool incremental_step_work, incremental_step_stopped;
static unsigned incremental_step_suffix_mask;

static void
incremental_step_checkpoint(wl_evaluation_control_t *control, unsigned phase,
    uint64_t progress)
{
    if (phase == 204 && progress < 8)
        incremental_step_suffix_mask |= 1u << progress;
    if (phase != incremental_step_phase) return;
    ++incremental_step_hits;
    if (incremental_step_stopped) return;
    incremental_step_stopped = true;
    if (incremental_step_work)
        CHECK(wl_evaluation_control_charge(control, UINT64_MAX) ==
            WL_EVALUATION_CONTROL_WORK_LIMIT);
    else wl_evaluation_control_request_cancel(control);
}

static void
test_controlled_incremental_consolidate_step(void)
{
    const char *source =
        ".decl input(x:int64,y:int64)\n"
        ".decl plain(x:int64,y:int64)\n"
        ".decl swapped(x:int64,y:int64)\n"
        "plain(x,y) :- input(x,y).\n"
        "swapped(y,x) :- input(x,y).\n";
    const int64_t rows[] = {1, 9, 2, 8, 3, 7, 3, 6, 0, 5, -1, 4, 5, 3, 2, 2, 4,
                            1};
    const unsigned phases[] = {208, 204, 209, 207};
    for (unsigned point = 0; point < 4; ++point)
        for (unsigned mode = 0; mode < 2; ++mode) {
            wirelog_error_t error;
            wirelog_program_t *program = wirelog_parse_string(source, &error);
            CHECK(program);
            wl_plan_t *plan = NULL;
            CHECK(!wl_plan_from_program(program, &plan));
            wl_evaluation_control_t *control = NULL;
            CHECK(!wl_evaluation_control_create(1000000000, &control));
            wl_session_options_t options;
            wl_session_options_init(&options);
            options.evaluation_control = control;
            wl_columnar_memory_resolution_t resolution = {
                .budget_bytes = WL_COLUMNAR_MEMORY_MIN_BUDGET,
                .usable_bytes = WL_COLUMNAR_MEMORY_MIN_BUDGET,
                .mode = WL_COLUMNAR_MEMORY_MODE_ENFORCING
            };
            wl_columnar_memory_governor_ref_t *governor =
                wl_columnar_memory_governor_ref_create(&resolution);
            CHECK(governor); options.memory_governor = governor;
            wl_session_t *session = NULL, *reference = NULL;
            CHECK(!wl_session_create_with_options(wl_backend_columnar(), plan,
                1,
                &options, &session));
            CHECK(((wl_col_session_t *)session)->diff_enabled);
            CHECK(!wl_session_create(wl_backend_columnar(), plan, 1,
                &reference));
            ((wl_col_session_t *)reference)->diff_enabled = false;
            observed_multi_capture_t *actual = calloc(1, sizeof(*actual));
            observed_multi_capture_t *expected = calloc(1, sizeof(*expected));
            CHECK(actual && expected);
            wl_session_set_delta_cb(session, observed_multi_capture, actual);
            wl_session_set_delta_cb(reference, observed_multi_capture,
                expected);
            CHECK(!wl_session_insert(session, "input", rows, 9, 2));
            CHECK(!wl_session_insert(reference, "input", rows, 9, 2));
            incremental_step_phase = phases[point];
            incremental_step_work = mode != 0;
            incremental_step_stopped = false; incremental_step_hits = 0;
            incremental_step_suffix_mask = 0;
            wl_columnar_filter_test_attempt_checkpoint =
                incremental_step_checkpoint;
            CHECK(observed_multi_step(session) == (mode
                ? WL_EVALUATION_CONTROL_WORK_LIMIT :
                WL_EVALUATION_CONTROL_CANCELLED));
            wl_columnar_filter_test_attempt_checkpoint = NULL;
            CHECK(incremental_step_stopped && incremental_step_hits);
            CHECK(!actual->count);
            CHECK(!session_find_rel((wl_col_session_t *)session, "plain"));
            CHECK(!session_find_rel((wl_col_session_t *)session, "swapped"));
            CHECK(!wl_evaluation_control_reset(control));
            CHECK(!wl_evaluation_control_configure(control, 0));
            incremental_step_phase = 0; incremental_step_suffix_mask = 0;
            wl_columnar_filter_test_attempt_checkpoint =
                incremental_step_checkpoint;
            CHECK(!observed_multi_step(session));
            wl_columnar_filter_test_attempt_checkpoint = NULL;
            CHECK(!wl_session_step(reference));
            /* Both generated identity and permuted MAPs reach the optimized
             * child. Cancellation retries start from scratch; work-limit
             * resume may have already completed part of suffix sorting. */
            if (!mode) CHECK((incremental_step_suffix_mask & (1u << 1))
                    && (incremental_step_suffix_mask & (1u << 3)));
            const char *heads[] = {"plain", "swapped"};
            for (unsigned h = 0; h < 2; ++h) {
                col_rel_t *a = session_find_rel((wl_col_session_t *)session,
                        heads[h]);
                col_rel_t *b = session_find_rel((wl_col_session_t *)reference,
                        heads[h]);
                CHECK(a && b && a->nrows == b->nrows && a->ncols == b->ncols);
                for (uint32_t row = 0; row < a->nrows; ++row)
                    for (uint32_t col = 0; col < a->ncols; ++col)
                        CHECK(a->columns[col][row] == b->columns[col][row]);
            }
            CHECK(actual->count == expected->count);
            qsort(actual->events, actual->count, sizeof(actual->events[0]),
                observed_multi_order);
            qsort(expected->events, expected->count,
                sizeof(expected->events[0]), observed_multi_order);
            CHECK(!memcmp(actual->events, expected->events,
                actual->count * sizeof(actual->events[0])));
            unsigned delivered = actual->count;
            CHECK(!observed_multi_step(session) && actual->count == delivered);
            uint64_t baseline = 0;
            const int64_t extra[] = {7, 0};
            for (unsigned cycle = 0; cycle < 4; ++cycle) {
                CHECK(!wl_evaluation_control_reset(control));
                CHECK(!wl_evaluation_control_configure(control, 1000000000));
                actual->count = expected->count = 0;
                if (!(cycle % 2)) {
                    CHECK(!wl_session_insert(session, "input", extra, 1, 2));
                    CHECK(!wl_session_insert(reference, "input", extra, 1, 2));
                } else {
                    CHECK(!wl_session_remove(session, "input", extra, 1, 2));
                    CHECK(!wl_session_remove(reference, "input", extra, 1, 2));
                }
                col_rel_t *old = session_find_rel((wl_col_session_t *)session,
                        "plain");
                incremental_step_phase = phases[point];
                incremental_step_stopped = false;
                wl_columnar_filter_test_attempt_checkpoint =
                    incremental_step_checkpoint;
                CHECK(observed_multi_step(session) == (mode
                    ? WL_EVALUATION_CONTROL_WORK_LIMIT :
                    WL_EVALUATION_CONTROL_CANCELLED));
                wl_columnar_filter_test_attempt_checkpoint = NULL;
                CHECK(incremental_step_stopped && !actual->count);
                CHECK(session_find_rel((wl_col_session_t *)session,
                    "plain") == old);
                CHECK(!wl_evaluation_control_reset(control));
                CHECK(!wl_evaluation_control_configure(control, 0));
                CHECK(!observed_multi_step(session));
                CHECK(!wl_session_step(reference));
                CHECK(actual->count == expected->count);
                qsort(actual->events, actual->count, sizeof(actual->events[0]),
                    observed_multi_order);
                qsort(expected->events, expected->count,
                    sizeof(expected->events[0]), observed_multi_order);
                CHECK(!memcmp(actual->events, expected->events,
                    actual->count * sizeof(actual->events[0])));
                uint64_t reserved =
                    wl_columnar_memory_reserved(
                    wl_columnar_memory_governor_ref_get(governor));
                if (cycle == 1) baseline = reserved;
                if (cycle == 3) CHECK(reserved == baseline);
            }
            CHECK(!wl_session_try_destroy(&session));
            wl_session_destroy(reference);
            wl_evaluation_control_release(control);
            wl_plan_free(plan); wirelog_program_free(program);
            CHECK(!wl_columnar_memory_reserved(
                    wl_columnar_memory_governor_ref_get(governor)));
            wl_columnar_memory_governor_ref_release(governor);
            free(actual); free(expected);
        }
}

static char *
observed_wide_program(unsigned width, bool floating, const char *head)
{
    char *source = calloc(1, 65536);
    CHECK(source);
    size_t offset = 0;
    const char *names[] = {"input", head, "mirror", "other", "independent"};
    for (unsigned d = 0; d < 5; ++d) {
        CHECK(program_append(source, 65536, &offset, ".decl %s(",
            names[d]));
        for (unsigned c = 0; c < width; ++c)
            CHECK(program_append(source, 65536, &offset, "%sc%u:%s",
                c ? "," : "", c, floating ? "float" : "int64"));
        CHECK(program_append(source, 65536, &offset, ")\n"));
    }
    for (unsigned rule = 0; rule < 3; ++rule) {
        unsigned d = rule == 2 ? 4 : rule + 1;
        CHECK(program_append(source, 65536, &offset, "%s(", names[d]));
        for (unsigned c = 0; c < width; ++c)
            CHECK(program_append(source, 65536, &offset, "%sx%u",
                c ? "," : "", c));
        CHECK(program_append(source, 65536, &offset, ") :- %s(",
            names[d - 1]));
        for (unsigned c = 0; c < width; ++c)
            CHECK(program_append(source, 65536, &offset, "%sx%u",
                c ? "," : "", c));
        CHECK(program_append(source, 65536, &offset, ").\n"));
    }
    CHECK(offset < 65536);
    return source;
}

static void
test_controlled_observed_wide_public(void)
{
    const unsigned widths[] = {0, 2, 257};
    for (unsigned fixture = 0; fixture < 3; ++fixture) {
        unsigned width = widths[fixture];
        char head[321]; memset(head, 'h', sizeof(head) - 1); head[320] = '\0';
        char *source = observed_wide_program(width, fixture != 0, head);
        wirelog_error_t error;
        wirelog_program_t *program = wirelog_parse_string(source, &error);
        CHECK(program);
        wl_plan_t *plan = NULL;
        CHECK(!wl_plan_from_program(program, &plan));
        wl_evaluation_control_t *control = NULL;
        CHECK(!wl_evaluation_control_create(0, &control));
        wl_session_options_t options;
        wl_session_options_init(&options); options.evaluation_control = control;
        wl_session_t *session = NULL, *reference = NULL;
        CHECK(!wl_session_create_with_options(wl_backend_columnar(), plan, 1,
            &options, &session));
        CHECK(!wl_session_create(wl_backend_columnar(), plan, 1, &reference));
        observed_multi_capture_t *actual = calloc(1, sizeof(*actual));
        observed_multi_capture_t *expected = calloc(1, sizeof(*expected));
        CHECK(actual && expected);
        wl_session_set_delta_cb(session, observed_multi_capture, actual);
        wl_session_set_delta_cb(reference, observed_multi_capture, expected);
        CHECK(!observed_multi_step(session));
        CHECK(!wl_session_step(reference));
        CHECK(!actual->count && !expected->count);
        int64_t rows[257];
        for (unsigned cycle = 0; cycle < 4; ++cycle) {
            const char *input = cycle < 2 ? "input" : "other";
            for (unsigned c = 0; c < width; ++c)
                rows[c] = wl_columnar_float_to_bits((double)(cycle / 2 + c) +
                        0.5);
            if (!(cycle % 2)) {
                CHECK(!wl_session_insert(session, input, rows, 1, width));
                CHECK(!wl_session_insert(reference, input, rows, 1, width));
            } else {
                CHECK(!wl_session_remove(session, input, rows, 1, width));
                CHECK(!wl_session_remove(reference, input, rows, 1, width));
            }
            actual->count = expected->count = 0;
            int rc = observed_multi_step(session);
            if (rc) fprintf(stderr, "wide fixture %u cycle %u rc %d\n", fixture,
                    cycle, rc);
            CHECK(!rc);
            CHECK(!wl_session_step(reference));
            CHECK(actual->count == expected->count);
            qsort(actual->events, actual->count, sizeof(actual->events[0]),
                observed_multi_order);
            qsort(expected->events, expected->count,
                sizeof(expected->events[0]), observed_multi_order);
            CHECK(!memcmp(actual->events, expected->events,
                actual->count * sizeof(actual->events[0])));
            const char *heads[] = {head, "mirror", "independent"};
            for (unsigned h = 0; h < 3; ++h) {
                col_rel_t *a = session_find_rel((wl_col_session_t *)session,
                        heads[h]);
                col_rel_t *b = session_find_rel((wl_col_session_t *)reference,
                        heads[h]);
                CHECK(a && a->ncols == width && a->nrows == (b ? b->nrows : 0));
                for (uint32_t r = 0; r < a->nrows; ++r)
                    for (uint32_t c = 0; c < width;
                        ++c) CHECK(a->columns[c][r] == b->columns[c][r]);
            }
        }
        wl_session_destroy(session); wl_session_destroy(reference);
        wl_evaluation_control_release(control); wl_plan_free(plan);
        wirelog_program_free(program);
        free(actual); free(expected); free(source);
    }
}

static void
test_controlled_observed_transaction_budget(void)
{
    uint64_t exact = 0;
    const uint64_t teardown_limits[] = {64, 128, 4096, 12000};
    for (unsigned trial = 0; trial < 9; ++trial) {
        bool teardown = trial >= 3 && trial < 7;
        uint64_t limit = trial == 7 ? 4096 : trial == 8 ? UINT64_C(1000000000)
            : teardown ? teardown_limits[trial - 3]
            : trial == 0 ? 0 : trial == 1 ? exact : exact - 1;
        char *source = observed_wide_program(2, true, "output");
        wirelog_error_t error;
        wirelog_program_t *program = wirelog_parse_string(source, &error);
        CHECK(program);
        wl_plan_t *plan = NULL;
        CHECK(!wl_plan_from_program(program, &plan));
        wl_evaluation_control_t *control = NULL;
        CHECK(!wl_evaluation_control_create(limit, &control));
        wl_columnar_memory_resolution_t resolution = {
            .budget_bytes = WL_COLUMNAR_MEMORY_MIN_BUDGET,
            .usable_bytes = WL_COLUMNAR_MEMORY_MIN_BUDGET,
            .mode = WL_COLUMNAR_MEMORY_MODE_ENFORCING
        };
        wl_columnar_memory_governor_ref_t *governor =
            wl_columnar_memory_governor_ref_create(&resolution);
        CHECK(governor);
        wl_session_options_t options;
        wl_session_options_init(&options);
        options.evaluation_control = control;
        options.memory_governor = governor;
        wl_session_t *session = NULL, *reference = NULL;
        CHECK(!wl_session_create_with_options(wl_backend_columnar(), plan, 1,
            &options, &session));
        const int64_t row[] = { INT64_C(0x3ff0000000000000),
                                INT64_C(0x4000000000000000) };
        CHECK(!wl_session_insert(session, "input", row, 1, 2));
        CHECK(!wl_session_create(wl_backend_columnar(), plan, 1, &reference));
        CHECK(!wl_session_insert(reference, "input", row, 1, 2));
        observed_multi_capture_t *capture = calloc(1, sizeof(*capture));
        observed_multi_capture_t *expected = calloc(1, sizeof(*expected));
        CHECK(capture && expected);
        wl_session_set_delta_cb(session, observed_multi_capture, capture);
        wl_session_set_delta_cb(reference, observed_multi_capture, expected);
        if (trial == 8) {
            observed_multi_stop_phase = 8;
            observed_multi_stop_index = 1;
            observed_multi_stop_work = observed_multi_stop_in_child = true;
            wl_columnar_session_test_observed_transaction_checkpoint =
                observed_multi_stop;
        }
        int rc = observed_multi_step(session);
        if (trial == 8) {
            CHECK(!wl_columnar_session_test_observed_transaction_checkpoint);
            observed_multi_stop_work = observed_multi_stop_in_child = false;
        }
        wl_evaluation_control_report_t report;
        CHECK(!wl_evaluation_control_report(control, &report));
        if (trial == 0) {
            CHECK(!rc && capture->count == 2);
            exact = report.consumed;
            CHECK(exact > teardown_limits[3]);
        } else if (trial == 1) {
            CHECK(!rc && report.consumed == exact && capture->count == 2);
        } else {
            CHECK(rc == WL_EVALUATION_CONTROL_WORK_LIMIT && !capture->count);
            CHECK(!session_find_rel((wl_col_session_t *)session, "output"));
            CHECK(!session_find_rel((wl_col_session_t *)session, "mirror"));
            if (!teardown) {
                CHECK(!wl_evaluation_control_reset(control));
                CHECK(!wl_evaluation_control_configure(control, 0));
                CHECK(!observed_multi_step(session) && capture->count == 2);
                wl_evaluation_control_report_t resumed;
                CHECK(!wl_evaluation_control_report(control, &resumed));
                CHECK(resumed.attempt_id > report.attempt_id && !resumed.limit);
            }
        }
        if (teardown) {
            CHECK(wl_session_try_destroy(&session) == EBUSY && session);
            CHECK(!wl_evaluation_control_reset(control));
            CHECK(!wl_evaluation_control_configure(control, 0));
            wl_evaluation_control_request_cancel(control);
            CHECK(observed_multi_step(session) ==
                WL_EVALUATION_CONTROL_CANCELLED);
            CHECK(!capture->count);
        }
        if (!teardown) {
            CHECK(!wl_session_step(reference));
            CHECK(capture->count == expected->count);
            qsort(capture->events, capture->count, sizeof(capture->events[0]),
                observed_multi_order);
            qsort(expected->events, expected->count,
                sizeof(expected->events[0]), observed_multi_order);
            CHECK(!memcmp(capture->events, expected->events,
                capture->count * sizeof(capture->events[0])));
            unsigned delivered = capture->count;
            CHECK(!observed_multi_step(session) && capture->count == delivered);
        }
        wl_session_destroy(reference);
        unsigned attempts = 0;
        while (session) {
            rc = wl_session_try_destroy(&session);
            CHECK(!rc || rc == EBUSY);
            CHECK(++attempts < 10000);
        }
        wl_evaluation_control_release(control); wl_plan_free(plan);
        wirelog_program_free(program);
        CHECK(!wl_columnar_memory_reserved(wl_columnar_memory_governor_ref_get(
                governor)));
        wl_columnar_memory_governor_ref_release(governor);
        free(expected); free(capture); free(source);
    }
}

static void
test_controlled_observed_missing_private_head(void)
{
    char *source = observed_wide_program(2, true, "output");
    wirelog_error_t error;
    wirelog_program_t *program = wirelog_parse_string(source, &error);
    CHECK(program);
    wl_plan_t *plan = NULL;
    CHECK(!wl_plan_from_program(program, &plan));
    wl_evaluation_control_t *control = NULL;
    CHECK(!wl_evaluation_control_create(0, &control));
    wl_session_options_t options;
    wl_session_options_init(&options); options.evaluation_control = control;
    wl_session_t *session = NULL;
    CHECK(!wl_session_create_with_options(wl_backend_columnar(), plan, 1,
        &options, &session));
    const int64_t row[] = { INT64_C(0x3ff0000000000000),
                            INT64_C(0x4000000000000000) };
    CHECK(!wl_session_insert(session, "input", row, 1, 2));
    col_rel_t *old = source_new("output", 2, 1, true, 11);
    CHECK(!session_add_rel((wl_col_session_t *)session, old));
    col_relation_snapshot_t before = wl_columnar_relation_snapshot(old);
    observed_multi_capture_t *capture = calloc(1, sizeof(*capture));
    CHECK(capture);
    wl_session_set_delta_cb(session, observed_multi_capture, capture);
    const wl_plan_relation_t *first = NULL;
    for (uint32_t si = 0; si < plan->stratum_count; ++si)
        for (uint32_t ri = 0; ri < plan->strata[si].relation_count; ++ri)
            if (!strcmp(plan->strata[si].relations[ri].name, "output"))
                first = &plan->strata[si].relations[ri];
    CHECK(first && first->ops[0].op == WL_PLAN_OP_VARIABLE);
    wl_plan_op_t *op = (wl_plan_op_t *)&first->ops[0];
    const char *input_name = op->relation_name;
    /* A required private head is deliberately not computed yet. Its older
     * public descriptor must never satisfy the private dependency lookup. */
    op->relation_name = first->name;
    int missing_rc = observed_multi_step(session);
    CHECK(missing_rc == ENOENT);
    CHECK(!capture->count && session_find_rel((wl_col_session_t *)session,
        "output") == old);
    CHECK(wl_columnar_relation_snapshot_equal(before,
        wl_columnar_relation_snapshot(old)));
    CHECK(!session_find_rel((wl_col_session_t *)session, "mirror"));
    op->relation_name = input_name;
    CHECK(!wl_evaluation_control_reset(control));
    CHECK(!observed_multi_step(session));
    CHECK(capture->count == 3); /* old output removed, both new heads inserted */
    wl_session_destroy(session);
    wl_evaluation_control_release(control); wl_plan_free(plan);
    wirelog_program_free(program);
    free(source); free(capture);
}

/* Value-only history: no saved address is dereferenced after the hook. The
 * third slot records an actual overflow event and fails, never deduplicates. */
typedef struct {
    uintptr_t context, frame, session, plan, control;
    uint64_t attempt_id, operation_identity;
    wl_columnar_eval_cleanup_receipt_key_t key;
    uint32_t last_registry_slot, last_name_byte;
    bool indexed;
} observer_metadata_body_t;

/* Diagnostic tags bound to frozen Source31v4 (3dea5279), not phase setters.
 * These cases exercise real CANCEL only; they make no WORK/224-bound claim. */
enum {
    OBS_META_LOCAL_RESET = 4,
    OBS_META_RETRY_RESET = 8,
    OBS_META_TAGS = 10,
    OBS_META_NO_FAULT = 10
};

typedef struct {
    wl_session_t *session;
    wl_evaluation_control_t *control;
    uint64_t allocation, original_id, retry_id, before_id, first_original_id;
    unsigned target, event, before[OBS_META_TAGS], after[OBS_META_TAGS];
    unsigned performed[OBS_META_TAGS];
    bool inside, armed, injected, fault_return, original_ended, retry_ended;
    wl_evaluation_control_report_t original, retry, fault_bank;
    observer_metadata_body_t bodies[3];
    unsigned body_entries;
} observer_metadata_validation_t;

static observer_metadata_validation_t *observer_metadata_validation;

static observer_metadata_validation_t *observer_metadata_body_probe;

static bool
observer_metadata_body_key_equal(
    const wl_columnar_eval_cleanup_receipt_key_t *a,
    const wl_columnar_eval_cleanup_receipt_key_t *b)
{
    return a->session_generation == b->session_generation
           && a->receipt_id == b->receipt_id && a->plan_epoch == b->plan_epoch
           && a->operation_attempt_id == b->operation_attempt_id
           && a->operation_id == b->operation_id;
}

static void
observer_metadata_body_checkpoint(wl_columnar_eval_serial_framed_attempt_t *ctx)
{
    /* Preserve every historical raw checkpoint observation unchanged. */
    controlled_observer_count_rule_start(ctx);
    observer_metadata_validation_t *p = observer_metadata_body_probe;
    CHECK(p);
    if (ctx->session != (wl_col_session_t *)p->session
        || ctx->phase != WL_COLUMNAR_EVAL_SERIAL_FRAMED_LOOKUP) return;
    CHECK(ctx->identity == ctx && ctx->frame && ctx->plan && ctx->plan->name
        && ctx->plan->ops && ctx->plan->op_count && ctx->pin_owned
        && ctx->thread_valid && ctx->control == p->control
        && wl_evaluation_control_identity(ctx->control) == p->allocation
        && ctx->attempt_id && ctx->operation_identity
        && wl_evaluation_control_active_attempt_id(ctx->control) ==
        ctx->attempt_id);
#if defined(WL_HAVE_C11_THREADS)
    CHECK(thrd_equal(ctx->owner_thread, thrd_current()));
#elif defined(_WIN32) || defined(_WIN64)
    CHECK(ctx->owner_thread == GetCurrentThreadId());
#else
    CHECK(pthread_equal(ctx->owner_thread, pthread_self()));
#endif
    CHECK(ctx->session->nrels && ctx->session->rels
        && ctx->session->rels[0] && ctx->session->rels[0]->name
        && !strcmp(ctx->session->rels[0]->name, "input")
        && !strcmp(ctx->plan->name, "output")
        && strcmp(ctx->session->rels[0]->name, ctx->plan->name));
    bool indexed = ctx->capture_only && ctx->private_bindings
        && ctx->private_bindings->dynamic_entries
        && !ctx->controlled_materialized_batch_fallback;
    const wl_columnar_eval_cleanup_receipt_key_t *key =
        &ctx->cleanup_receipt_key;
    bool has_key = key->session_generation || key->receipt_id || key->plan_epoch
        || key->operation_attempt_id || key->operation_id;
    if (indexed || has_key)
        CHECK(key->session_generation && key->receipt_id && key->plan_epoch
            && key->operation_attempt_id == ctx->attempt_id
            && key->operation_id == ctx->operation_identity);
    if (!ctx->registry_slot && !ctx->name_byte) {
        CHECK(p->body_entries < 3);
        observer_metadata_body_t *body = &p->bodies[p->body_entries++];
        *body = (observer_metadata_body_t){
            .context = (uintptr_t)ctx, .frame = (uintptr_t)ctx->frame,
            .session = (uintptr_t)ctx->session, .plan = (uintptr_t)ctx->plan,
            .control = (uintptr_t)ctx->control, .attempt_id = ctx->attempt_id,
            .operation_identity = ctx->operation_identity, .key = *key,
            .last_registry_slot = ctx->registry_slot,
            .last_name_byte = ctx->name_byte,
            .indexed = indexed
        };
        /* Count every real entry, even reused addresses or an actual rewind. */
        CHECK(p->body_entries <= 2);
        CHECK(ctx->operation_identity == p->bodies[0].operation_identity);
        return;
    }
    CHECK(p->body_entries && p->body_entries <= 2);
    observer_metadata_body_t *body = &p->bodies[p->body_entries-1];
    CHECK(body->context == (uintptr_t)ctx &&
        body->frame == (uintptr_t)ctx->frame
        && body->session == (uintptr_t)ctx->session
        && body->plan == (uintptr_t)ctx->plan &&
        body->control == (uintptr_t)ctx->control
        && body->attempt_id == ctx->attempt_id
        && body->operation_identity == ctx->operation_identity
        && body->indexed == indexed &&
        observer_metadata_body_key_equal(&body->key, key));
    CHECK(ctx->registry_slot > body->last_registry_slot
        || (ctx->registry_slot == body->last_registry_slot
        && ctx->name_byte > body->last_name_byte));
    body->last_registry_slot = ctx->registry_slot;
    body->last_name_byte = ctx->name_byte;
}

static void
observer_metadata_validation_phase(
    const wl_col_session_t *session, unsigned tag, bool after,
    wl_evaluation_control_source_final_result_t result)
{
    observer_metadata_validation_t *p = observer_metadata_validation;
    CHECK(p && &session->base == p->session && tag < OBS_META_TAGS);
    CHECK(p->session->evaluation_control == p->control &&
        wl_evaluation_control_identity(p->control) == p->allocation);
    uint64_t current = wl_evaluation_control_active_attempt_id(p->control);
    if (!after) {
        CHECK(!p->inside);
        if (current && !p->retry_id) {
            if (!p->first_original_id)
                p->first_original_id = current;
            CHECK(current == p->first_original_id);
        }
        p->inside = true;
        p->before_id = current;
        p->before[tag]++;
        if (tag == p->target && !p->armed) {
            CHECK(!wl_evaluation_control_test_source_final_cancel_at);
            p->armed = true;
            wl_evaluation_control_test_source_final_cancel_at = p->event;
        }
        return;
    }
    CHECK(p->inside);
    p->inside = false;
    p->after[tag]++;
    if (result.action_called && result.phase_finished && !result.action_result)
        p->performed[tag]++;
    if (tag == p->target && p->armed && !p->injected) {
        CHECK(!wl_evaluation_control_test_source_final_cancel_at);
        CHECK(result.financial_result == WL_EVALUATION_CONTROL_CANCELLED &&
            result.phase_started && result.phase_finished);
        CHECK(result.action_called ==
            (p->event == WL_EVALUATION_CONTROL_TEST_SOURCE_FINAL_AFTER_ACTION));
        if (result.action_called)
            CHECK(!result.action_result);
        CHECK(!wl_session_test_source_early_report(p->session, &p->fault_bank));
        CHECK(p->fault_bank.attempt_id && p->fault_bank.limit == 768 &&
            p->fault_bank.consumed == (result.action_called ? 432u : 0u) &&
            p->fault_bank.stop_reason == WL_EVALUATION_CONTROL_CANCELLED &&
            !p->fault_bank.execution_status && !p->fault_bank.cleanup_status &&
            p->fault_bank.result == WL_EVALUATION_CONTROL_CANCELLED);
        p->injected = p->fault_return = true;
    }
    if (tag == 2 && p->before_id && !current && result.action_called &&
        result.phase_finished && !result.action_result) {
        CHECK(!p->original_ended);
        CHECK(!wl_evaluation_control_report(p->control, &p->original));
        CHECK(!p->original.limit && p->original.attempt_id == p->before_id &&
            p->before_id == p->first_original_id &&
            p->original.execution_status == EIO && p->original.result == EIO &&
            !p->original.cleanup_status);
        p->original_id = p->before_id;
        p->original_ended = true;
    }
    /* CLOSE may discard ENDED_RETRY under the same diagnostic tag5; it
     * never supplies a retry BEGIN. Bind the actual OPERATION scope too. */
    if (tag == 5 && wl_session_source_operation_scope_owned(&session->base) &&
        result.action_called && result.phase_finished &&
        !result.action_result) {
        CHECK(!p->before_id && current > p->original_id && !p->retry_id);
        p->retry_id = current;
    }
    if (tag == 6 && p->before_id && !current && result.action_called &&
        result.phase_finished && !result.action_result) {
        CHECK(p->before_id == p->retry_id && !p->retry_ended);
        CHECK(!wl_evaluation_control_report(p->control, &p->retry));
        CHECK(!p->retry.limit && p->retry.attempt_id == p->retry_id &&
            !p->retry.result &&
            !p->retry.execution_status && !p->retry.cleanup_status &&
            p->retry.stop_reason == WL_EVALUATION_CONTROL_NONE);
        p->retry_ended = true;
    }
}

/* Public results are inspected before any host reset or continuation.  The
 * 10000-call fixture watchdog is unchanged; CANCEL is never generic EAGAIN. */
static int
observer_metadata_validation_run(observer_metadata_validation_t *p)
{
    for (unsigned turn = 0; turn < 10000; ++turn) {
        CHECK(!p->fault_return && !p->inside);
        int rc = wl_session_step(p->session);
        CHECK(p->body_entries <= 1);
        uint64_t current = wl_evaluation_control_active_attempt_id(p->control);
        wl_controlled_step_state_t state =
            p->session->backend->session_controlled_step_state(p->session);
        wl_evaluation_control_report_t report;
        int report_rc = wl_evaluation_control_report(p->control, &report);
        if (p->retry_ended || p->original_ended) {
            CHECK(!report_rc);
            /* R remains the last completed report even while S is active.
             * Only the genuine FINISH hook may replace this witness with S. */
            CHECK(wl_test_completed_step_report_equal(
                    &report, p->retry_ended ? &p->retry : &p->original));
        } else {
            /* Fresh control has no completed Original; ENOENT supplies no
             * readable report and is never used as an admission witness. */
            CHECK(report_rc == ENOENT);
        }
        if (current && !p->retry_id) {
            if (!p->first_original_id)
                p->first_original_id = current;
            CHECK(current == p->first_original_id);
        }
        if (p->retry_id && current)
            CHECK(current == p->retry_id);

        if (p->fault_return) {
            bool pre =
                p->event == WL_EVALUATION_CONTROL_TEST_SOURCE_FINAL_AFTER_BEGIN;
            CHECK(!current);
            if (p->target == OBS_META_LOCAL_RESET) {
                CHECK(rc == (pre ? EAGAIN : EIO));
                CHECK(state ==
                    (pre ? WL_CONTROLLED_STEP_NATIVE_ERROR_CLEANUP_PENDING
                            : WL_CONTROLLED_STEP_RETRYABLE));
                CHECK(p->original_ended && !p->retry_id);
            } else {
                CHECK(p->target == OBS_META_RETRY_RESET && p->retry_ended &&
                    rc == WL_EVALUATION_CONTROL_CANCELLED);
                CHECK(state ==
                    (pre ? WL_CONTROLLED_STEP_NATIVE_ERROR_CLEANUP_PENDING
                            : WL_CONTROLLED_STEP_COMPLETE));
            }
            /* A public checkpoint can publish a later genuine bank report.
             * Observe that current report, not a fabricated copy of the hook's. */
            wl_evaluation_control_report_t bank, reset;
            if (state == WL_CONTROLLED_STEP_NATIVE_ERROR_CLEANUP_PENDING) {
                CHECK(!wl_session_test_source_pending_report(p->session,
                    &bank));
                CHECK(!wl_session_test_source_pending_reset_cancel(p->session,
                    &reset));
                CHECK(wl_test_completed_step_report_equal(&bank, &reset));
            } else {
                CHECK(
                    !wl_session_test_source_unstarted_reset_cancel(p->session,
                    &reset));
            }
            CHECK(reset.attempt_id && reset.limit == 768 &&
                reset.result == WL_EVALUATION_CONTROL_CANCELLED &&
                reset.stop_reason == WL_EVALUATION_CONTROL_CANCELLED &&
                !reset.execution_status && !reset.cleanup_status);
            p->fault_return = false;
            if (pre)
                continue; /* The exact public refusal was asserted above. */
            return rc;
        }
        if (rc == EAGAIN) {
            if (!current && (p->original_ended || p->retry_ended))
                CHECK(state == WL_CONTROLLED_STEP_NATIVE_ERROR_CLEANUP_PENDING);
            continue;
        }
        return rc;
    }
    CHECK(false);
    return EAGAIN;
}

typedef struct {
    wirelog_program_t *program;
    wl_plan_t *plan;
    wl_evaluation_control_t *control;
    wl_columnar_memory_governor_ref_t *governor;
    wl_session_t *session;
    controlled_observer_capture_t capture;
    observer_metadata_validation_t probe;
} observer_metadata_fixture_t;

static void
observer_metadata_fixture_create(observer_metadata_fixture_t *f,
    unsigned target, unsigned event)
{
    static const char source[] =
        ".decl input(x:int64)\n"
        ".decl output(x:int64)\noutput(x) :- input(x).\n";
    const int64_t rows[] = {7, 3, 7, 11};
    wirelog_error_t error;
    f->program = wirelog_parse_string(source, &error);
    CHECK(f->program);
    CHECK(!wl_plan_from_program(f->program, &f->plan));
    CHECK(!wl_evaluation_control_create(0, &f->control));
    wl_columnar_memory_resolution_t resolution = {
        .budget_bytes = WL_COLUMNAR_MEMORY_MIN_BUDGET,
        .usable_bytes = WL_COLUMNAR_MEMORY_MIN_BUDGET,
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
    CHECK(!wl_session_insert(f->session, "input", rows, 4, 1));
    f->capture.control = f->control;
    f->capture.cancel_on_first = true;
    wl_session_set_delta_cb(f->session, controlled_observer_capture,
        &f->capture);
    CHECK(!observer_metadata_validation && !observer_metadata_body_probe &&
        !wl_columnar_session_test_observer_error_phase &&
        !wl_columnar_eval_serial_test_framed_checkpoint);
    f->probe.session = f->session;
    f->probe.control = f->control;
    f->probe.allocation = wl_evaluation_control_identity(f->control);
    f->probe.target = target;
    f->probe.event = event;
    observer_metadata_validation = &f->probe;
    observer_metadata_body_probe = &f->probe;
    wl_columnar_session_test_observer_error_phase =
        observer_metadata_validation_phase;
    controlled_observer_framed_lookup_hits = 0;
    wl_columnar_eval_serial_test_framed_checkpoint =
        observer_metadata_body_checkpoint;
    wl_columnar_eval_delta_test_fail_observer_stream_release_once = true;
}

static void
observer_metadata_error_ready(observer_metadata_fixture_t *f)
{
    CHECK(observer_metadata_validation_run(&f->probe) == EIO);
    CHECK(f->probe.original_ended && f->probe.performed[4] == 1 &&
        !wl_evaluation_control_active_attempt_id(f->control));
    CHECK(!wl_columnar_eval_delta_test_fail_observer_stream_release_once);
    CHECK(f->session->backend->session_controlled_step_state(f->session) ==
        WL_CONTROLLED_STEP_RETRYABLE);
    CHECK(f->capture.count == 3 && controlled_observer_framed_lookup_hits == 1);
    CHECK(f->probe.body_entries == 1
        && f->probe.bodies[0].attempt_id == f->probe.original_id);
    for (unsigned i = 0; i < 3; ++i) {
        const int64_t expected[] = {3, 7, 11};
        CHECK(f->capture.rows[i] == expected[i] && f->capture.diffs[i] == 1);
    }
    CHECK(wl_session_snapshot(f->session, controlled_observer_snapshot_capture,
        NULL) == EBUSY);
    CHECK(f->probe.performed[0] == 1 && f->probe.performed[1] == 1 &&
        f->probe.performed[2] == 2 && f->probe.performed[3] == 1);
}

static void
observer_metadata_retry(observer_metadata_fixture_t *f)
{
    CHECK(!wl_evaluation_control_reset(f->control));
    int rc = observer_metadata_validation_run(&f->probe);
    bool ack_post =
        f->probe.target == OBS_META_RETRY_RESET &&
        f->probe.event == WL_EVALUATION_CONTROL_TEST_SOURCE_FINAL_AFTER_ACTION;
    CHECK(rc == (ack_post ? WL_EVALUATION_CONTROL_CANCELLED : 0));
    CHECK(f->probe.retry_ended && f->probe.retry_id > f->probe.original_id &&
        f->probe.performed[5] == 1 && f->probe.performed[6] == 1 &&
        f->probe.performed[7] == 1 && f->probe.performed[8] == 1);
    CHECK(f->session->backend->session_controlled_step_state(f->session) ==
        WL_CONTROLLED_STEP_COMPLETE);
    for (unsigned quiet = 0; quiet < 2; ++quiet) {
        CHECK(!observer_metadata_validation_run(&f->probe));
        wl_evaluation_control_report_t report;
        CHECK(!wl_evaluation_control_report(f->control, &report));
        CHECK(wl_test_completed_step_report_equal(&report, &f->probe.retry));
    }
    CHECK(f->capture.count == 3 && controlled_observer_framed_lookup_hits == 1);
    CHECK(f->probe.body_entries == 1
        && f->probe.bodies[0].attempt_id == f->probe.original_id);
}

/* MAIN actions that a prepared CLOSE runs on its reused grant (the begun
 * hook reports rebegun false for exactly those). Effective observer REGISTER
 * and RELEASE actions each pay exactly the observer MAIN fee. When expected is
 * set, the Original report is checked against it inside every such action. */
typedef struct {
    const wl_col_session_t *session;
    wl_evaluation_control_t *control;
    const wl_evaluation_control_report_t *expected;
    unsigned close_grants, registers, releases, recipient;
    uint64_t begun_consumed;
    bool in_action;
    observer_resource_baseline_t at_release;
} observer_close_probe_t;

static observer_close_probe_t *observer_close_probe;

static bool
observer_close_fee_recipient(unsigned recipient)
{
    return recipient == WL_COLUMNAR_SESSION_MAIN_OBSERVER_REGISTER
           || recipient == WL_COLUMNAR_SESSION_MAIN_OBSERVER_RELEASE;
}

static void
observer_close_report_check(const observer_close_probe_t *p)
{
    if (!p->expected) return;
    wl_evaluation_control_report_t report;
    CHECK(!wl_evaluation_control_report(p->control, &report)
        && wl_test_completed_step_report_equal(&report, p->expected));
}

static void
observer_close_begun(wl_col_session_t *session,
    wl_evaluation_control_t *funding, uint64_t id, unsigned recipient,
    unsigned action, bool rebegun)
{
    (void)action;
    observer_close_probe_t *p = observer_close_probe;
    if (!p || session != p->session || rebegun) return;
    CHECK(!p->in_action);
    ++p->close_grants;
    observer_close_report_check(p);
    if (!observer_close_fee_recipient(recipient)) return;
    if (recipient == WL_COLUMNAR_SESSION_MAIN_OBSERVER_RELEASE) {
        /* The released observer is the one CLOSE registered for itself. */
        uint64_t view[16];
        CHECK(!wl_columnar_session_test_observer_main_view(session, view)
            && view[6] == 7u);
    }
    CHECK(!wl_evaluation_control_test_active_consumed(funding, id,
        &p->begun_consumed));
    p->recipient = recipient;
    p->in_action = true;
}

static void
observer_close_advanced(wl_col_session_t *session,
    wl_evaluation_control_t *funding, uint64_t id, unsigned recipient,
    unsigned before, unsigned after, int result)
{
    (void)before; (void)after;
    observer_close_probe_t *p = observer_close_probe;
    if (!p || session != p->session || !p->in_action) return;
    CHECK(recipient == p->recipient);
    p->in_action = false;
    observer_close_report_check(p);
    if (result) return; /* A stopped action is retried; only effects count. */
    uint64_t consumed = 0;
    CHECK(!wl_evaluation_control_test_active_consumed(funding, id, &consumed)
        && consumed - p->begun_consumed
        == (uint64_t)WL_COLUMNAR_SESSION_OBSERVER_MAIN_WORK);
    if (recipient == WL_COLUMNAR_SESSION_MAIN_OBSERVER_REGISTER) {
        ++p->registers;
        return;
    }
    ++p->releases;
    /* RELEASE requires the resource identity gone, which only the resource
     * ACK clears, and ACK refuses while a build or prepare object is held. */
    CHECK(!observer_resource_baseline(session, &p->at_release));
    CHECK(!p->at_release.build && !p->at_release.prepare);
}

static void
observer_close_probe_install(observer_close_probe_t *p)
{
    CHECK(!observer_close_probe && !wl_columnar_session_test_main_action_begun
        && !wl_columnar_session_test_main_action_advanced);
    observer_close_probe = p;
    wl_columnar_session_test_main_action_begun = observer_close_begun;
    wl_columnar_session_test_main_action_advanced = observer_close_advanced;
}

static void
observer_close_probe_remove(const observer_close_probe_t *p)
{
    CHECK(observer_close_probe == p && !p->in_action);
    wl_columnar_session_test_main_action_begun = NULL;
    wl_columnar_session_test_main_action_advanced = NULL;
    observer_close_probe = NULL;
}

/* completed: the owner reached COMPLETE, so no retained retry remains for a
 * prepared CLOSE and CLOSE runs no MAIN action on its own grant. */
static void
observer_metadata_fixture_close(observer_metadata_fixture_t *f,
    const wl_evaluation_control_report_t *expected,
    unsigned events, unsigned rules, unsigned bodies, bool completed)
{
    observer_close_probe_t probe = {
        .session = (const wl_col_session_t *)f->session,
        .control = f->control, .expected = expected
    };
    observer_close_probe_install(&probe);
    for (unsigned turn = 0; f->session && turn < 10000; ++turn) {
        int rc = wl_session_try_destroy(&f->session);
        CHECK(!rc || rc == EBUSY || rc == EAGAIN);
        wl_evaluation_control_report_t report;
        CHECK(!wl_evaluation_control_report(f->control, &report));
        CHECK(wl_test_completed_step_report_equal(&report, expected));
        CHECK(f->capture.count == events &&
            controlled_observer_framed_lookup_hits == rules);
        CHECK(f->probe.body_entries == bodies);
    }
    CHECK(!f->session && !f->probe.inside && f->probe.body_entries == bodies
        && controlled_observer_framed_lookup_hits == rules);
    observer_close_probe_remove(&probe);
    if (completed)
        CHECK(!probe.close_grants && !probe.registers && !probe.releases);
    wl_columnar_session_test_observer_error_phase = NULL;
    wl_columnar_eval_serial_test_framed_checkpoint = NULL;
    observer_metadata_validation = NULL;
    observer_metadata_body_probe = NULL;
    wl_evaluation_control_release(f->control);
    wl_plan_free(f->plan);
    wirelog_program_free(f->program);
    CHECK(!wl_columnar_memory_reserved(
            wl_columnar_memory_governor_ref_get(f->governor)));
    wl_columnar_memory_governor_ref_release(f->governor);
}

static void
observer_metadata_new_capture(const char *relation,
    const int64_t *row, uint32_t ncols,
    int diff, void *data)
{
    controlled_observer_capture(relation, row, ncols, diff, data);
}

typedef struct {
    int64_t rows[4];
    unsigned count;
} observer_metadata_snapshot_t;

static void
observer_metadata_snapshot_capture(const char *relation,
    const int64_t *row,
    uint32_t ncols, void *data)
{
    observer_metadata_snapshot_t *s = data;
    CHECK(!strcmp(relation, "output") && ncols == 1 && row && s->count < 4);
    s->rows[s->count++] = row[0];
}

static void
test_observer_error_metadata(void)
{
    /* One baseline/future-consumer fixture and four real financial histories. */
    for (unsigned trial = 0; trial < 5; ++trial) {
        unsigned tag = trial == 0 ? OBS_META_NO_FAULT : trial <= 2 ? 4u : 8u;
        unsigned event = trial && !(trial % 2)
                         ? WL_EVALUATION_CONTROL_TEST_SOURCE_FINAL_AFTER_ACTION
                         : WL_EVALUATION_CONTROL_TEST_SOURCE_FINAL_AFTER_BEGIN;
        observer_metadata_fixture_t f = {0};
        observer_metadata_fixture_create(&f, tag, event);
        observer_metadata_error_ready(&f);
        observer_metadata_retry(&f);
        if (trial) {
            CHECK(f.probe.armed && f.probe.injected);
            unsigned repeats =
                event ==
                WL_EVALUATION_CONTROL_TEST_SOURCE_FINAL_AFTER_BEGIN ? 2u
                                                                       : 1u;
            CHECK(f.probe.before[tag] == repeats &&
                f.probe.after[tag] == repeats);
        } else {
            controlled_observer_capture_t newer = {.control = f.control};
            wl_session_set_delta_cb(f.session, observer_metadata_new_capture,
                &newer);
            CHECK(!observer_metadata_validation_run(&f.probe));
            wl_evaluation_control_report_t report;
            CHECK(!wl_evaluation_control_report(f.control, &report) &&
                wl_test_completed_step_report_equal(&report, &f.probe.retry));
            CHECK(!newer.count && f.capture.count == 3 &&
                controlled_observer_framed_lookup_hits == 1);
            CHECK(f.probe.body_entries == 1);
            const int64_t extra = 13;
            CHECK(!wl_session_insert(f.session, "input", &extra, 1, 1));
            CHECK(f.session->backend->session_controlled_step_state(
                    f.session) ==
                WL_CONTROLLED_STEP_DIRTY);
            CHECK(!wl_evaluation_control_report(f.control, &report) &&
                wl_test_completed_step_report_equal(&report, &f.probe.retry));
            /* Future consumers have their own real generations; the earlier
             * error/retry probe must not claim their ids as its own. */
            wl_columnar_session_test_observer_error_phase = NULL;
            observer_metadata_validation = NULL;
            CHECK(!controlled_recursive_run(f.session, f.control));
            CHECK(newer.count == 1 && newer.rows[0] == 13 &&
                newer.diffs[0] == 1 &&
                f.capture.count == 3);
            unsigned successor_raw_lookups =
                controlled_observer_framed_lookup_hits;
            CHECK(f.probe.body_entries == 2);
            CHECK(!wl_evaluation_control_report(f.control,
                &report) && !report.result
                && report.attempt_id > f.probe.retry_id);
            uint64_t successor_id = report.attempt_id;
            CHECK(f.probe.bodies[1].attempt_id == successor_id
                && f.probe.bodies[0].attempt_id == f.probe.original_id);
            const col_rel_t *output =
                session_find_rel((wl_col_session_t *)f.session, "output");
            CHECK(output && output->nrows == 4);
            observer_metadata_snapshot_t snapshot = {0};
            CHECK(!wl_session_snapshot(f.session,
                observer_metadata_snapshot_capture,
                &snapshot));
            const int64_t expected[] = {3, 7, 11, 13};
            CHECK(snapshot.count == 4);
            for (unsigned i = 0; i < 4; ++i)
                CHECK(snapshot.rows[i] == expected[i] &&
                    output->columns[0][i] == expected[i]);
            CHECK(!wl_evaluation_control_report(f.control, &report) &&
                report.attempt_id > successor_id && !report.result);
            CHECK(f.probe.body_entries == 2
                && controlled_observer_framed_lookup_hits ==
                successor_raw_lookups);
            CHECK(!controlled_recursive_run(f.session, f.control));
            CHECK(newer.count == 1 && f.capture.count == 3);
            CHECK(!wl_evaluation_control_report(f.control, &report) &&
                !report.result);
            CHECK(controlled_observer_framed_lookup_hits ==
                successor_raw_lookups
                && f.probe.body_entries == 2);
            observer_metadata_fixture_close(&f, &report, 3,
                successor_raw_lookups, 2, true);
            /* The actual installed callback remains live throughout CLOSE. */
            CHECK(newer.count == 1 && newer.rows[0] == 13
                && newer.diffs[0] == 1);
        }
        if (trial)
            observer_metadata_fixture_close(&f, &f.probe.retry, 3, 1, 1,
                true);
    }
    /* CLOSE a real error-ready owner without ever BEGINning its retry. */
    observer_metadata_fixture_t f = {0};
    observer_metadata_fixture_create(&f, OBS_META_NO_FAULT, 0);
    observer_metadata_error_ready(&f);
    observer_metadata_fixture_close(&f, &f.probe.original, 3, 1, 1, false);
    CHECK(!f.probe.retry_id);
}

static void
test_controlled_observed_step(void)
{
    static const char source[] =
        ".decl input(x:int64)\n"
        ".decl output(x:int64)\n"
        "output(x) :- input(x).\n";
    const int64_t rows[] = {7, 3, 7, 11};
    wirelog_error_t error;
    wirelog_program_t *program = wirelog_parse_string(source, &error);
    CHECK(program);
    wl_plan_t *plan = NULL;
    CHECK(!wl_plan_from_program(program, &plan));
    wl_evaluation_control_t *control = NULL;
    CHECK(!wl_evaluation_control_create(6, &control));
    wl_session_options_t options;
    wl_session_options_init(&options);
    options.evaluation_control = control;
    wl_session_t *session = NULL;
    CHECK(!wl_session_create_with_options(wl_backend_columnar(), plan, 1,
        &options, &session));
    CHECK(!wl_session_insert(session, "input", rows, 4, 1));
    CHECK(!session_find_rel((wl_col_session_t *)session, "output"));
    controlled_observer_capture_t capture = {
        .control = control, .cancel_on_first = true
    };
    wl_session_set_delta_cb(session, controlled_observer_capture, &capture);
    controlled_observer_framed_lookup_hits = 0;
    wl_columnar_eval_serial_test_framed_checkpoint =
        controlled_observer_count_rule_start;

    CHECK(controlled_recursive_run(session,
        control) == WL_EVALUATION_CONTROL_WORK_LIMIT);
    CHECK(!session_find_rel((wl_col_session_t *)session, "output")
        && capture.count == 0);
    wl_evaluation_control_report_t report;
    CHECK(!wl_evaluation_control_report(control, &report)
        && report.result == WL_EVALUATION_CONTROL_WORK_LIMIT);
    CHECK(!wl_evaluation_control_reset(control));
    CHECK(!wl_evaluation_control_configure(control, 0));

    /* Cancellation during stream setup discards its reader lease. The
     * committed output survives, and a retry must not rerun the framed rule. */
    controlled_observer_boundary_control = control;
    controlled_observer_boundary_hits = 0;
    wl_columnar_eval_delta_test_observer_boundary =
        controlled_observer_cancel_after_evaluation;
    int observed_rc = controlled_recursive_run(session, control);
    CHECK(observed_rc == WL_EVALUATION_CONTROL_CANCELLED);
    wl_columnar_eval_delta_test_observer_boundary = NULL;
    CHECK(controlled_observer_boundary_hits == 1);
    CHECK(!wl_evaluation_control_active_attempt_id(control));
    const col_rel_t *output = session_find_rel((wl_col_session_t *)session,
            "output");
    CHECK(output && output->nrows == 3 && capture.count == 0);
    CHECK(controlled_observer_framed_lookup_hits == 1);
    CHECK(!wl_evaluation_control_report(control, &report)
        && report.result == WL_EVALUATION_CONTROL_CANCELLED);
    CHECK(wl_session_snapshot(session, controlled_observer_snapshot_capture,
        NULL) == EBUSY);

    CHECK(!wl_evaluation_control_reset(control));
    CHECK(!wl_evaluation_control_configure(control, 0));
    wl_columnar_eval_delta_test_fail_observer_stream_release_once = true;
    int retry_rc = controlled_observer_metadata_run(session, control, false);
    CHECK(retry_rc == EIO);
    CHECK(capture.count == 3);
    CHECK(wl_session_snapshot(session,
        controlled_observer_snapshot_capture, NULL) == EBUSY);
    CHECK(!wl_evaluation_control_reset(control));
    CHECK(!controlled_observer_metadata_run(session, control, true));
    CHECK(capture.count == 3 && controlled_observer_framed_lookup_hits == 1);
    CHECK(!wl_evaluation_control_report(control, &report)
        && report.result == 0
        && report.stop_reason == WL_EVALUATION_CONTROL_NONE);
    CHECK(capture.rows[0] == 3 && capture.rows[1] == 7
        && capture.rows[2] == 11);
    CHECK(capture.diffs[0] == 1 && capture.diffs[1] == 1
        && capture.diffs[2] == 1);
    CHECK(controlled_observer_framed_lookup_hits == 1);
    wl_columnar_eval_serial_test_framed_checkpoint = NULL;

    /* A completed observed STEP admits a supported one-row EDB mutation.
     * The successor captures the prior head, recomputes, and publishes the
     * signed set difference exactly once. */
    int64_t added_row = 13;
    CHECK(!wl_session_insert(session, "input", &added_row, 1, 1));
    CHECK(session->backend->session_controlled_step_state(session)
        == WL_CONTROLLED_STEP_DIRTY);
    CHECK(!wl_evaluation_control_reset(control));
    CHECK(!controlled_recursive_run(session, control));
    CHECK(capture.count == 4 && capture.rows[3] == 13
        && capture.diffs[3] == 1);
    output = session_find_rel((wl_col_session_t *)session, "output");
    CHECK(output && output->nrows == 4 && output->columns[0][0] == 3
        && output->columns[0][1] == 7 && output->columns[0][2] == 11
        && output->columns[0][3] == 13);
    CHECK(!wl_session_snapshot(session,
        controlled_observer_snapshot_capture, NULL));

    int64_t removed_row = 3;
    CHECK(!wl_session_remove(session, "input", &removed_row, 1, 1));
    CHECK(!wl_evaluation_control_reset(control));
    CHECK(!controlled_recursive_run(session, control));
    CHECK(capture.count == 5 && capture.rows[4] == 3
        && capture.diffs[4] == -1);
    output = session_find_rel((wl_col_session_t *)session, "output");
    CHECK(output && output->nrows == 3 && output->columns[0][0] == 7
        && output->columns[0][1] == 11 && output->columns[0][2] == 13);
    CHECK(!wl_session_snapshot(session,
        controlled_observer_snapshot_capture, NULL));

    /* Cancellation requested by user code is after the final cutoff. It does
     * not truncate delivery or change this attempt's successful result. */
    CHECK(!wl_evaluation_control_reset(control));
    CHECK(!controlled_recursive_run(session, control));
    CHECK(capture.count == 5);
    CHECK(!wl_evaluation_control_report(control, &report)
        && report.result == 0 && report.consumed == 0);

    /* Destruction after publication drains the retained stream lease without
     * replaying the callback batch or the framed rule. */
    wl_evaluation_control_t *destroy_control = NULL;
    CHECK(!wl_evaluation_control_create(0, &destroy_control));
    wl_session_options_init(&options);
    options.evaluation_control = destroy_control;
    wl_session_t *destroy_session = NULL;
    CHECK(!wl_session_create_with_options(wl_backend_columnar(), plan, 1,
        &options, &destroy_session));
    CHECK(!wl_session_insert(destroy_session, "input", rows, 4, 1));
    controlled_observer_capture_t destroy_capture = {
        .control = destroy_control, .cancel_on_first = true
    };
    wl_session_set_delta_cb(destroy_session, controlled_observer_capture,
        &destroy_capture);
    controlled_observer_framed_lookup_hits = 0;
    wl_columnar_eval_serial_test_framed_checkpoint =
        controlled_observer_count_rule_start;
    wl_columnar_eval_delta_test_fail_observer_stream_release_once = true;
    CHECK(controlled_observer_metadata_run(destroy_session, destroy_control,
        false) == EIO);
    CHECK(destroy_capture.count == 3
        && controlled_observer_framed_lookup_hits == 1);
    CHECK(wl_session_snapshot(destroy_session,
        controlled_observer_snapshot_capture, NULL) == EBUSY);
    wl_session_destroy(destroy_session);
    CHECK(destroy_capture.count == 3
        && controlled_observer_framed_lookup_hits == 1);
    wl_columnar_eval_serial_test_framed_checkpoint = NULL;
    wl_evaluation_control_release(destroy_control);

    /* A fresh run with one unit less than the measured complete budget stops
     * before publication. Its committed rule is retained and retry emits the
     * canonical batch once. */
    wl_evaluation_control_t *measure_control = NULL;
    CHECK(!wl_evaluation_control_create(0, &measure_control));
    wl_session_options_init(&options);
    options.evaluation_control = measure_control;
    wl_session_t *measure = NULL;
    CHECK(!wl_session_create_with_options(wl_backend_columnar(), plan, 1,
        &options, &measure));
    CHECK(!wl_session_insert(measure, "input", rows, 4, 1));
    controlled_observer_capture_t measure_capture = {
        .control = measure_control
    };
    wl_session_set_delta_cb(measure, controlled_observer_capture,
        &measure_capture);
    CHECK(!observed_multi_step(measure));
    CHECK(!wl_evaluation_control_report(measure_control, &report));
    uint64_t complete_budget = report.consumed;
    CHECK(complete_budget > 6 && measure_capture.count == 3);
    wl_session_destroy(measure);
    wl_evaluation_control_release(measure_control);
    CHECK(complete_budget > 6);

    /* A bounded attempt stops partway through the charged sortedness scan.
     * The lease and cursor remain live; retry completes without re-evaluation. */
    wl_evaluation_control_t *validation_control = NULL;
    CHECK(!wl_evaluation_control_create(complete_budget - 6,
        &validation_control));
    wl_session_options_init(&options);
    options.evaluation_control = validation_control;
    wl_session_t *validation_session = NULL;
    CHECK(!wl_session_create_with_options(wl_backend_columnar(), plan, 1,
        &options, &validation_session));
    CHECK(!wl_session_insert(validation_session, "input", rows, 4, 1));
    controlled_observer_capture_t validation_capture = {
        .control = validation_control
    };
    wl_session_set_delta_cb(validation_session, controlled_observer_capture,
        &validation_capture);
    controlled_observer_framed_lookup_hits = 0;
    wl_columnar_eval_serial_test_framed_checkpoint =
        controlled_observer_count_rule_start;
    wl_columnar_session_test_observer_precharged_events = 0;
    CHECK(observed_multi_step(validation_session)
        == WL_EVALUATION_CONTROL_WORK_LIMIT);
    CHECK(wl_columnar_eval_delta_test_stream_validation_rows > 0
        && wl_columnar_eval_delta_test_stream_validation_rows < 3);
    CHECK(wl_columnar_session_test_observer_precharged_events == 0);
    CHECK(validation_capture.count == 0
        && controlled_observer_framed_lookup_hits == 1);
    CHECK(wl_session_snapshot(validation_session,
        controlled_observer_snapshot_capture, NULL) == EBUSY);
    CHECK(!wl_evaluation_control_reset(validation_control));
    CHECK(!observed_multi_step(validation_session));
    CHECK(validation_capture.count == 3
        && controlled_observer_framed_lookup_hits == 1);
    wl_session_destroy(validation_session);
    wl_evaluation_control_release(validation_control);
    wl_columnar_eval_serial_test_framed_checkpoint = NULL;

    wl_evaluation_control_t *limited_control = NULL;
    CHECK(!wl_evaluation_control_create(complete_budget - 1,
        &limited_control));
    wl_session_options_init(&options);
    options.evaluation_control = limited_control;
    wl_session_t *limited = NULL;
    CHECK(!wl_session_create_with_options(wl_backend_columnar(), plan, 1,
        &options, &limited));
    CHECK(!wl_session_insert(limited, "input", rows, 4, 1));
    controlled_observer_capture_t limited_capture = {
        .control = limited_control
    };
    wl_session_set_delta_cb(limited, controlled_observer_capture,
        &limited_capture);
    wl_columnar_session_test_observer_precharged_events = 0;
    CHECK(observed_multi_step(limited) == WL_EVALUATION_CONTROL_WORK_LIMIT);
    CHECK(!wl_evaluation_control_report(limited_control, &report)
        && report.result == WL_EVALUATION_CONTROL_WORK_LIMIT);
    const col_rel_t *limited_output = session_find_rel(
        (wl_col_session_t *)limited, "output");
    CHECK(limited_output && limited_output->nrows == 3
        && limited_capture.count == 0);
    CHECK(wl_columnar_eval_delta_test_stream_validation_rows == 3
        && wl_columnar_session_test_observer_precharged_events > 0);
    CHECK(wl_session_snapshot(limited,
        controlled_observer_snapshot_capture, NULL) == EBUSY);
    CHECK(!wl_evaluation_control_reset(limited_control));
    CHECK(!observed_multi_step(limited));
    CHECK(limited_capture.count == 3);
    wl_session_destroy(limited);
    wl_evaluation_control_release(limited_control);

    /* A stopped prepublication stream retains admission and its output
     * reader. Cancel and acknowledge it before checked destruction. */
    wl_evaluation_control_t *destroy_limited_control = NULL;
    CHECK(!wl_evaluation_control_create(complete_budget - 1,
        &destroy_limited_control));
    wl_session_options_init(&options);
    options.evaluation_control = destroy_limited_control;
    wl_session_t *destroy_limited = NULL;
    CHECK(!wl_session_create_with_options(wl_backend_columnar(), plan, 1,
        &options, &destroy_limited));
    CHECK(!wl_session_insert(destroy_limited, "input", rows, 4, 1));
    controlled_observer_capture_t destroy_limited_capture = {
        .control = destroy_limited_control
    };
    wl_session_set_delta_cb(destroy_limited, controlled_observer_capture,
        &destroy_limited_capture);
    controlled_observer_framed_lookup_hits = 0;
    wl_columnar_eval_serial_test_framed_checkpoint =
        controlled_observer_count_rule_start;
    CHECK(observed_multi_step(destroy_limited)
        == WL_EVALUATION_CONTROL_WORK_LIMIT);
    col_rel_t *destroy_limited_output = session_find_rel(
        (wl_col_session_t *)destroy_limited, "output");
    CHECK(destroy_limited_output && destroy_limited_output->nrows == 3
        && destroy_limited_capture.count == 0);
    wl_columnar_source_access_writer_t output_writer = { 0 };
    CHECK(col_rel_source_writer_acquire(destroy_limited_output,
        &output_writer) == EBUSY);
    CHECK(controlled_observer_framed_lookup_hits == 1);
    CHECK(wl_session_try_destroy(&destroy_limited) == EBUSY
        && destroy_limited);
    CHECK(!wl_evaluation_control_reset(destroy_limited_control));
    CHECK(!wl_evaluation_control_configure(destroy_limited_control, 0));
    wl_evaluation_control_request_cancel(destroy_limited_control);
    CHECK(observed_multi_step(destroy_limited) ==
        WL_EVALUATION_CONTROL_CANCELLED);
    CHECK(!wl_session_try_destroy(&destroy_limited) && !destroy_limited);
    CHECK(destroy_limited_capture.count == 0
        && controlled_observer_framed_lookup_hits == 1);
    CHECK(!wl_evaluation_control_active_attempt_id(destroy_limited_control));
    wl_columnar_eval_serial_test_framed_checkpoint = NULL;
    wl_evaluation_control_release(destroy_limited_control);

    /* Empty input still has a declared unary schema. It produces no events,
     * while the virtual baseline remains invisible until normal commit. */
    wl_evaluation_control_t *empty_control = NULL;
    CHECK(!wl_evaluation_control_create(0, &empty_control));
    wl_session_options_init(&options);
    options.evaluation_control = empty_control;
    wl_session_t *empty_session = NULL;
    CHECK(!wl_session_create_with_options(wl_backend_columnar(), plan, 1,
        &options, &empty_session));
    CHECK(!wl_session_insert(empty_session, "input", rows, 0, 1));
    controlled_observer_capture_t empty_capture = { .control = empty_control };
    wl_session_set_delta_cb(empty_session, controlled_observer_capture,
        &empty_capture);
    int empty_rc = observed_multi_step(empty_session);
    CHECK(!empty_rc);
    CHECK(empty_capture.count == 0);
    const col_rel_t *empty_output = session_find_rel(
        (wl_col_session_t *)empty_session, "output");
    CHECK(empty_output && empty_output->nrows == 0);
    wl_session_destroy(empty_session);
    wl_evaluation_control_release(empty_control);

    /* Callback replacement affects remaining events; clearing cancels only
     * subsequent notifications from the current batch. */
    for (unsigned mode = 0; mode < 2; ++mode) {
        wl_evaluation_control_t *callback_control = NULL;
        CHECK(!wl_evaluation_control_create(0, &callback_control));
        wl_session_options_init(&options);
        options.evaluation_control = callback_control;
        wl_session_t *callback_session = NULL;
        CHECK(!wl_session_create_with_options(wl_backend_columnar(), plan, 1,
            &options, &callback_session));
        CHECK(!wl_session_insert(callback_session, "input", rows, 4, 1));
        unsigned replacement_count = 0;
        controlled_observer_replacement_t replacement = {
            .session = callback_session,
            .replacement_count = &replacement_count
        };
        controlled_observer_clear_t clear = { .session = callback_session };
        if (mode == 0)
            wl_session_set_delta_cb(callback_session,
                controlled_observer_replace_callback, &replacement);
        else
            wl_session_set_delta_cb(callback_session,
                controlled_observer_clear_callback, &clear);
        CHECK(!observed_multi_step(callback_session));
        CHECK(mode == 0 ? replacement.count == 1
            && replacement_count == 2 : clear.count == 1);
        wl_session_destroy(callback_session);
        wl_evaluation_control_release(callback_control);
    }

    /* One unit below a measured successor budget retains the old model and
     * resumes the private attempt without rerunning its framed rule. */
    wl_evaluation_control_t *successor_measure_control = NULL;
    CHECK(!wl_evaluation_control_create(0, &successor_measure_control));
    wl_session_options_init(&options);
    options.evaluation_control = successor_measure_control;
    wl_session_t *successor_measure = NULL;
    CHECK(!wl_session_create_with_options(wl_backend_columnar(), plan, 1,
        &options, &successor_measure));
    CHECK(!wl_session_insert(successor_measure, "input", rows, 4, 1));
    controlled_observer_capture_t successor_measure_capture = {
        .control = successor_measure_control
    };
    wl_session_set_delta_cb(successor_measure, controlled_observer_capture,
        &successor_measure_capture);
    CHECK(!observed_multi_step(successor_measure));
    int64_t successor_row = 13;
    CHECK(!wl_session_insert(successor_measure, "input", &successor_row,
        1, 1));
    CHECK(!wl_evaluation_control_reset(successor_measure_control));
    CHECK(!observed_multi_step(successor_measure));
    CHECK(!wl_evaluation_control_report(successor_measure_control, &report));
    uint64_t successor_budget = report.consumed;
    CHECK(successor_budget > 1 && successor_measure_capture.count == 4);
    CHECK(!wl_session_snapshot(successor_measure,
        controlled_observer_snapshot_capture, NULL));
    int64_t failed_prepare_row = 17;
    CHECK(!wl_session_insert(successor_measure, "input",
        &failed_prepare_row, 1, 1));
    CHECK(!wl_evaluation_control_reset(successor_measure_control));
    wl_columnar_eval_delta_test_fail_prepare_current_alloc = true;
    CHECK(controlled_recursive_run(successor_measure,
        successor_measure_control) == ENOMEM);
    CHECK(successor_measure_capture.count == 4);
    output = session_find_rel((wl_col_session_t *)successor_measure,
            "output");
    CHECK(output && output->nrows == 4 && output->columns[0][3] == 13);
    CHECK(!wl_evaluation_control_reset(successor_measure_control));
    CHECK(!observed_multi_step(successor_measure));
    CHECK(successor_measure_capture.count == 5
        && successor_measure_capture.rows[4] == 17
        && successor_measure_capture.diffs[4] == 1);
    int64_t contended_row = 19;
    CHECK(!wl_session_insert(successor_measure, "input", &contended_row,
        1, 1));
    controlled_observer_framed_lookup_hits = 0;
    wl_columnar_eval_serial_test_framed_checkpoint =
        controlled_observer_count_rule_start;
    wl_columnar_session_test_before_successor_registration =
        controlled_observer_hold_output_for_registration;
    CHECK(!wl_evaluation_control_reset(successor_measure_control));
    CHECK(controlled_recursive_run(successor_measure,
        successor_measure_control) == EBUSY);
    CHECK(controlled_observer_registration_reader.owner
        && successor_measure_capture.count == 5);
    output = session_find_rel((wl_col_session_t *)successor_measure,
            "output");
    CHECK(output && output->nrows == 5 && output->columns[0][4] == 17);
    unsigned contended_lookup_hits = controlled_observer_framed_lookup_hits;
    CHECK(!col_rel_source_reader_release(
            &controlled_observer_registration_reader));
    CHECK(!wl_evaluation_control_reset(successor_measure_control));
    CHECK(!observed_multi_step(successor_measure));
    CHECK(successor_measure_capture.count == 6
        && successor_measure_capture.rows[5] == 19
        && successor_measure_capture.diffs[5] == 1
        && controlled_observer_framed_lookup_hits == contended_lookup_hits);
    wl_columnar_eval_serial_test_framed_checkpoint = NULL;

    int64_t registry_scan_row = 21;
    CHECK(!wl_session_insert(successor_measure, "input", &registry_scan_row,
        1, 1));
    memset(controlled_registry_scan_indices, 0,
        sizeof(controlled_registry_scan_indices));
    memset(controlled_registry_scan_counts, 0,
        sizeof(controlled_registry_scan_counts));
    controlled_registry_stop_count = 0;
    controlled_observer_framed_lookup_hits = 0;
    wl_columnar_eval_serial_test_framed_checkpoint =
        controlled_observer_count_rule_start;
    wl_columnar_session_test_successor_registry_charge =
        controlled_observer_stop_registry_scan;
    CHECK(!wl_evaluation_control_reset(successor_measure_control));
    CHECK(!wl_evaluation_control_configure(successor_measure_control,
        UINT64_MAX - 1));
    CHECK(controlled_recursive_run(successor_measure, successor_measure_control)
        == WL_EVALUATION_CONTROL_WORK_LIMIT);
    CHECK(controlled_registry_stop_count == 1
        && controlled_registry_scan_counts[0] == 1
        && controlled_registry_scan_indices[0][0] == 0
        && successor_measure_capture.count == 6);
    unsigned registry_scan_lookup_hits = controlled_observer_framed_lookup_hits;
    output = session_find_rel((wl_col_session_t *)successor_measure,
            "output");
    CHECK(output && output->nrows == 6 && output->columns[0][5] == 19);
    CHECK(!wl_evaluation_control_reset(successor_measure_control));
    CHECK(!wl_evaluation_control_configure(successor_measure_control,
        UINT64_MAX - 1));
    CHECK(controlled_recursive_run(successor_measure, successor_measure_control)
        == WL_EVALUATION_CONTROL_WORK_LIMIT);
    CHECK(controlled_registry_stop_count == 2
        && controlled_registry_scan_counts[0] >= 3
        && controlled_registry_scan_indices[0][1] == 1
        && controlled_registry_scan_indices[1][0] == 0
        && successor_measure_capture.count == 6
        && controlled_observer_framed_lookup_hits
        == registry_scan_lookup_hits);
    CHECK(!wl_evaluation_control_reset(successor_measure_control));
    CHECK(!wl_evaluation_control_configure(successor_measure_control, 0));
    CHECK(!observed_multi_step(successor_measure));
    CHECK(controlled_registry_scan_counts[1] == 3
        && controlled_registry_scan_indices[1][1] == 1
        && successor_measure_capture.count == 7
        && successor_measure_capture.rows[6] == 21
        && successor_measure_capture.diffs[6] == 1
        && controlled_observer_framed_lookup_hits
        == registry_scan_lookup_hits);
    wl_columnar_session_test_successor_registry_charge = NULL;
    wl_columnar_eval_serial_test_framed_checkpoint = NULL;
    wl_session_destroy(successor_measure);
    wl_evaluation_control_release(successor_measure_control);

    wl_evaluation_control_t *successor_limited_control = NULL;
    CHECK(!wl_evaluation_control_create(0, &successor_limited_control));
    wl_session_options_init(&options);
    options.evaluation_control = successor_limited_control;
    wl_session_t *successor_limited = NULL;
    CHECK(!wl_session_create_with_options(wl_backend_columnar(), plan, 1,
        &options, &successor_limited));
    CHECK(!wl_session_insert(successor_limited, "input", rows, 4, 1));
    controlled_observer_capture_t successor_limited_capture = {
        .control = successor_limited_control
    };
    wl_session_set_delta_cb(successor_limited, controlled_observer_capture,
        &successor_limited_capture);
    CHECK(!observed_multi_step(successor_limited));
    CHECK(!wl_session_insert(successor_limited, "input", &successor_row,
        1, 1));
    CHECK(!wl_evaluation_control_reset(successor_limited_control));
    CHECK(!wl_evaluation_control_configure(successor_limited_control,
        successor_budget - 1));
    controlled_observer_framed_lookup_hits = 0;
    wl_columnar_eval_serial_test_framed_checkpoint =
        controlled_observer_count_rule_start;
    CHECK(controlled_recursive_run(successor_limited, successor_limited_control)
        == WL_EVALUATION_CONTROL_WORK_LIMIT);
    CHECK(successor_limited_capture.count == 3
        && controlled_observer_framed_lookup_hits != 0);
    const col_rel_t *limited_head = session_find_rel(
        (wl_col_session_t *)successor_limited, "output");
    CHECK(limited_head && limited_head->nrows == 3
        && limited_head->columns[0][0] == 3
        && limited_head->columns[0][1] == 7
        && limited_head->columns[0][2] == 11);
    unsigned limited_lookup_hits = controlled_observer_framed_lookup_hits;
    CHECK(wl_session_snapshot(successor_limited,
        controlled_observer_snapshot_capture, NULL) == EBUSY);
    CHECK(!wl_evaluation_control_reset(successor_limited_control));
    CHECK(!wl_evaluation_control_configure(successor_limited_control, 0));
    wl_evaluation_control_request_cancel(successor_limited_control);
    int successor_cancel_rc = observed_multi_step(successor_limited);
    CHECK(successor_cancel_rc == WL_EVALUATION_CONTROL_CANCELLED);
    CHECK(successor_limited_capture.count == 3);
    limited_head = session_find_rel((wl_col_session_t *)successor_limited,
            "output");
    CHECK(limited_head && limited_head->nrows == 3
        && limited_head->columns[0][0] == 3
        && limited_head->columns[0][1] == 7
        && limited_head->columns[0][2] == 11);
    CHECK(!wl_evaluation_control_reset(successor_limited_control));
    CHECK(!observed_multi_step(successor_limited));
    CHECK(successor_limited_capture.count == 4
        && successor_limited_capture.rows[3] == 13
        && successor_limited_capture.diffs[3] == 1
        && controlled_observer_framed_lookup_hits == limited_lookup_hits);
    wl_columnar_eval_serial_test_framed_checkpoint = NULL;
    wl_session_destroy(successor_limited);
    wl_evaluation_control_release(successor_limited_control);

    wl_session_destroy(session);
    wl_evaluation_control_release(control);
    wl_plan_free(plan);
    wirelog_program_free(program);
}

static const char controlled_observed_filter_source[] =
    ".decl input(x:int64)\n"
    ".decl output(x:int64)\n"
    "output(x) :- input(x), x > 0.\n";

static wl_plan_t *
controlled_observed_filter_plan(wirelog_program_t **program)
{
    wirelog_error_t error;
    *program = wirelog_parse_string(controlled_observed_filter_source, &error);
    CHECK(*program);
    wl_plan_t *plan = NULL;
    CHECK(!wl_plan_from_program(*program, &plan));
    CHECK(plan->stratum_count == 1 && plan->strata[0].relation_count == 1);
    const wl_plan_relation_t *r = &plan->strata[0].relations[0];
    CHECK(r->op_count == 4 && r->ops[0].op == WL_PLAN_OP_VARIABLE
        && r->ops[1].op == WL_PLAN_OP_FILTER
        && r->ops[1].filter_expr.data && r->ops[1].filter_expr.size
        && r->ops[2].op == WL_PLAN_OP_MAP
        && r->ops[3].op == WL_PLAN_OP_CONSOLIDATE);
    return plan;
}

static bool
controlled_observed_filter_has(const col_rel_t *r, int64_t value)
{
    for (uint32_t i = 0; i < r->nrows; ++i)
        if (r->columns[0][i] == value) return true;
    return false;
}

static void
controlled_observed_filter_compare(wl_session_t *controlled,
    wl_session_t *reference)
{
    const col_rel_t *actual = session_find_rel((wl_col_session_t *)controlled,
            "output");
    const col_rel_t *expected = session_find_rel((wl_col_session_t *)reference,
            "output");
    CHECK(actual && expected && actual->ncols == 1 && expected->ncols == 1
        && actual->nrows == expected->nrows);
    for (uint32_t i = 0; i < actual->nrows; ++i) {
        CHECK(controlled_observed_filter_has(expected, actual->columns[0][i]));
        CHECK(!i || actual->columns[0][i - 1] < actual->columns[0][i]);
    }
}

static wl_evaluation_control_t *controlled_filter_cutoff_control;
static unsigned controlled_filter_cutoff_hits;

static void
controlled_filter_cutoff_cancel(wl_evaluation_control_t *control,
    unsigned phase, uint32_t index,
    const wl_columnar_eval_private_bindings_t *bindings)
{
    (void)index;
    (void)bindings;
    /* General transaction CUTOFF: before its charge and publication. */
    if (control != controlled_filter_cutoff_control || phase != 14) return;
    CHECK(!controlled_filter_cutoff_hits
        && wl_evaluation_control_active_attempt_id(control));
    ++controlled_filter_cutoff_hits;
    wl_columnar_session_test_observed_transaction_checkpoint = NULL;
    wl_evaluation_control_request_cancel(control);
}

static void
test_controlled_observed_filter_successors(void)
{
    const int64_t changes[] = {-9, -9, 3, 3, 12, 8};
    const bool inserts[] = {true, false, true, false, true, false};
    for (unsigned i = 0; i < 6; ++i) {
        wirelog_program_t *program = NULL;
        wl_plan_t *plan = controlled_observed_filter_plan(&program);
        wl_evaluation_control_t *control = NULL;
        CHECK(!wl_evaluation_control_create(0, &control));
        wl_session_options_t options;
        wl_session_options_init(&options);
        options.evaluation_control = control;
        wl_columnar_memory_resolution_t resolution = {
            .budget_bytes = WL_COLUMNAR_MEMORY_MIN_BUDGET,
            .usable_bytes = WL_COLUMNAR_MEMORY_MIN_BUDGET,
            .mode = WL_COLUMNAR_MEMORY_MODE_ENFORCING
        };
        wl_columnar_memory_governor_ref_t *governor =
            wl_columnar_memory_governor_ref_create(&resolution);
        CHECK(governor);
        options.memory_governor = governor;
        wl_session_t *session = NULL, *reference = NULL;
        CHECK(!wl_session_create_with_options(wl_backend_columnar(), plan, 1,
            &options, &session));
        wl_session_options_init(&options);
        CHECK(!wl_session_create_with_options(wl_backend_columnar(), plan, 1,
            &options, &reference));
        const int64_t rows[] = {-9, 0, 3, 3, 8};
        CHECK(!wl_session_insert(session, "input", rows, 5, 1));
        CHECK(!wl_session_insert(reference, "input", rows, 5, 1));
        controlled_observer_capture_t capture = {.control = control};
        wl_session_set_delta_cb(session, controlled_observer_capture, &capture);
        CHECK(!controlled_recursive_run(session, control));
        CHECK(!wl_session_step(reference));
        CHECK(capture.count == 2 && capture.rows[0] == 3 && capture.rows[1] == 8
            && capture.diffs[0] == 1 && capture.diffs[1] == 1);
        controlled_observed_filter_compare(session, reference);
        const col_rel_t *old = session_find_rel((wl_col_session_t *)session,
                "output");
        uint64_t identity = old->relation_identity;
        bool before = controlled_observed_filter_has(old, changes[i]);
        uint32_t events = capture.count;
        int (*mutate)(wl_session_t *, const char *, const int64_t *,
            uint32_t, uint32_t) = inserts[i] ? wl_session_insert
            : wl_session_remove;
        CHECK(!mutate(session, "input", &changes[i], 1, 1));
        CHECK(!mutate(reference, "input", &changes[i], 1, 1));
        CHECK(session_find_rel((wl_col_session_t *)session, "output") == old
            && old->relation_identity == identity && capture.count == events);
        CHECK(session->backend->session_controlled_step_state(session)
            == WL_CONTROLLED_STEP_DIRTY);
        CHECK(!wl_evaluation_control_reset(control));
        CHECK(!controlled_recursive_run(session, control));
        CHECK(!wl_session_step(reference));
        controlled_observed_filter_compare(session, reference);
        bool after = controlled_observed_filter_has(session_find_rel(
                    (wl_col_session_t *)reference, "output"), changes[i]);
        CHECK(capture.count == events + (before != after));
        if (before != after)
            CHECK(capture.rows[events] == changes[i]
                && capture.diffs[events] == (after ? 1 : -1));
        CHECK(!observed_multi_step(session) && capture.count == events
            + (before != after));
        CHECK(((wl_col_session_t *)session)->nrels == 2);
        CHECK(!session_find_rel((wl_col_session_t *)session, "$r$input"));
        uint64_t cycle_baseline = 0;
        for (unsigned cycle = 0; cycle < 24; ++cycle) {
            int64_t later = cycle % 4 < 2 ? 17 : -17;
            bool insert = cycle % 2 == 0;
            capture.count = 0;
            capture.cancel_on_first = cycle == 5;
            mutate = insert ? wl_session_insert : wl_session_remove;
            CHECK(!mutate(session, "input", &later, 1, 1));
            CHECK(!mutate(reference, "input", &later, 1, 1));
            CHECK(!wl_evaluation_control_reset(control));
            if (cycle == 1) {
                const col_rel_t *before_head = session_find_rel(
                    (wl_col_session_t *)session, "output");
                col_relation_snapshot_t before_image =
                    wl_columnar_relation_snapshot(before_head);
                controlled_filter_cutoff_control = control;
                controlled_filter_cutoff_hits = 0;
                wl_columnar_session_test_observed_transaction_checkpoint =
                    controlled_filter_cutoff_cancel;
                CHECK(controlled_recursive_run(session,
                    control) == WL_EVALUATION_CONTROL_CANCELLED);
                controlled_filter_cutoff_control = NULL;
                CHECK(!wl_columnar_session_test_observed_transaction_checkpoint
                    && controlled_filter_cutoff_hits == 1 && !capture.count);
                CHECK(session_find_rel((wl_col_session_t *)session, "output")
                    == before_head && wl_columnar_relation_snapshot_equal(
                        before_image,
                        wl_columnar_relation_snapshot(before_head)));
                CHECK(controlled_observed_filter_has(session_find_rel(
                        (wl_col_session_t *)session, "output"), 17));
                CHECK(!wl_evaluation_control_reset(control));
            }
            CHECK(!controlled_recursive_run(session, control));
            CHECK(!wl_session_step(reference));
            controlled_observed_filter_compare(session, reference);
            CHECK(capture.count == (later > 0 ? 1u : 0u));
            if (capture.count) CHECK(capture.rows[0] == later
                    && capture.diffs[0] == (insert ? 1 : -1));
            CHECK(((wl_col_session_t *)session)->nrels == 2);
            CHECK(!session_find_rel((wl_col_session_t *)session, "$r$input"));
            if (cycle == 5) {
                CHECK(wl_session_snapshot(session,
                    controlled_observer_snapshot_capture, NULL) ==
                    WL_EVALUATION_CONTROL_CANCELLED);
                CHECK(capture.count == 1);
                CHECK(!wl_evaluation_control_reset(control));
            }
            CHECK(!observed_multi_step(session));
            if (cycle % 4 == 3) {
                uint64_t current = wl_columnar_memory_reserved(
                    wl_columnar_memory_governor_ref_get(governor));
                if (cycle == 3) cycle_baseline = current;
                else CHECK(current == cycle_baseline);
            }
            CHECK(capture.count == (later > 0 ? 1u : 0u));
        }
        wl_session_destroy(reference);
        wl_session_destroy(session);
        wl_evaluation_control_release(control);
        wl_plan_free(plan);
        wirelog_program_free(program);
        /* The program's intern table also retains the supplied governor. */
        CHECK(!wl_columnar_memory_reserved(wl_columnar_memory_governor_ref_get(
                governor)));
        wl_columnar_memory_governor_ref_release(governor);
    }
}

static wl_evaluation_control_t *controlled_observed_filter_control;
static uint64_t controlled_observed_filter_visits;
static bool controlled_observed_filter_cancel;
static wl_col_session_t *controlled_observed_filter_session;
static const col_rel_t *controlled_filter_retry_head;
static col_relation_snapshot_t controlled_filter_retry_image;
static controlled_observer_capture_t *controlled_filter_retry_capture;
static const void *controlled_filter_retry_observer;
static uint64_t controlled_filter_retry_attempt,
    controlled_filter_retry_generation;
static bool controlled_filter_retry_baseline, controlled_filter_retry_events,
    controlled_filter_retry_cutoff;

static void
controlled_filter_observer_closed(const wl_col_session_t *session)
{
    CHECK(!session->delta_observer && !session->delta_observer_build
        && !session->delta_observer_prepare
        && !session->delta_observer_reserved_bytes &&
        !session->delta_publish_active);
}

static void
controlled_filter_retry_public_unchanged(void)
{
    const col_rel_t *head = session_find_rel(controlled_observed_filter_session,
            "output");
    CHECK(head == controlled_filter_retry_head &&
        !controlled_filter_retry_capture->count);
    if (head) CHECK(wl_columnar_relation_snapshot_equal(
                controlled_filter_retry_image,
                wl_columnar_relation_snapshot(head)));
}

static void
controlled_filter_retry_checkpoint(wl_evaluation_control_t *control,
    unsigned phase, uint32_t index,
    const wl_columnar_eval_private_bindings_t *bindings)
{
    (void)index;
    CHECK(control == controlled_observed_filter_control);
    uint64_t id = wl_evaluation_control_active_attempt_id(control);
    CHECK(id);
    if (!controlled_filter_retry_attempt) controlled_filter_retry_attempt = id;
    CHECK(id == controlled_filter_retry_attempt);
    if (phase <= 14) controlled_filter_retry_public_unchanged();
    if (phase == 8 && bindings) {
        CHECK(bindings->session == controlled_observed_filter_session
            && bindings->control == control && bindings->attempt_id == id
            && bindings->generation &&
            wl_columnar_session_observed_bindings_authorized(
                controlled_observed_filter_session, bindings));
        controlled_filter_retry_generation = bindings->generation;
    }
    if (phase == 9) {
        CHECK(controlled_filter_retry_generation);
        controlled_filter_retry_baseline = true;
    }
    if (phase >= 10 && phase <= 14) {
        CHECK(controlled_filter_retry_baseline
            && controlled_observed_filter_session->delta_observer);
        if (!controlled_filter_retry_observer)
            controlled_filter_retry_observer =
                controlled_observed_filter_session->delta_observer;
        CHECK(controlled_observed_filter_session->delta_observer
            == controlled_filter_retry_observer);
        controlled_filter_retry_events = true;
        if (phase == 14) controlled_filter_retry_cutoff = true;
    }
}

static void
controlled_observed_filter_checkpoint(wl_evaluation_control_t *control,
    unsigned phase, uint64_t progress)
{
    if (control != controlled_observed_filter_control || phase != 13) return;
    if (controlled_observed_filter_session) {
        CHECK(wl_evaluation_control_active_attempt_id(control));
        controlled_filter_retry_public_unchanged();
    }
    CHECK(progress == controlled_observed_filter_visits);
    controlled_observed_filter_visits++;
    if (controlled_observed_filter_cancel && progress == 127)
        wl_evaluation_control_request_cancel(control);
}

static void
test_controlled_observed_filter_stops(void)
{
    enum { ROWS = 512 };
    int64_t rows[ROWS];
    for (unsigned i = 0; i < ROWS; ++i) rows[i] = -(int64_t)i - 1;
    /* All initial rows are rejected. A successor inserts one qualifying row
     * after that rejected prefix, so stopping the scan cannot emit it. */
    for (unsigned successor = 0; successor < 2; ++successor) {
        uint64_t calibrated_limit = 0;
        for (unsigned trial = 0; trial < 4; ++trial) {
            bool limited = (trial & 1) != 0;
            bool destroy_stopped = trial >= 2;
            wirelog_program_t *program = NULL;
            wl_plan_t *plan = controlled_observed_filter_plan(&program);
            wl_evaluation_control_t *control = NULL;
            CHECK(!wl_evaluation_control_create(0, &control));
            wl_session_options_t options;
            wl_session_options_init(&options);
            options.evaluation_control = control;
            wl_session_t *session = NULL;
            CHECK(!wl_session_create_with_options(wl_backend_columnar(), plan,
                1, &options, &session));
            CHECK(!wl_session_insert(session, "input", rows, ROWS, 1));
            controlled_observer_capture_t capture = {.control = control};
            wl_session_set_delta_cb(session, controlled_observer_capture,
                &capture);
            const col_rel_t *old = NULL;
            uint64_t old_identity = 0;
            if (successor) {
                CHECK(!controlled_recursive_run(session, control));
                old = session_find_rel((wl_col_session_t *)session, "output");
                CHECK(old && !old->nrows && !capture.count);
                old_identity = old->relation_identity;
                col_relation_snapshot_t old_image =
                    wl_columnar_relation_snapshot(old);
                /* A real removal selects full-input evaluation. Reinsert the
                 * last rejected row before9 to preserve the prefix and order. */
                int64_t rejected = rows[ROWS - 1];
                CHECK(!wl_session_remove(session, "input", &rejected, 1, 1));
                CHECK(session_find_rel((wl_col_session_t *)session,
                    "output") == old
                    && wl_columnar_relation_snapshot_equal(old_image,
                    wl_columnar_relation_snapshot(old)) && !capture.count);
                CHECK(!wl_session_insert(session, "input", &rejected, 1, 1));
                CHECK(session_find_rel((wl_col_session_t *)session,
                    "output") == old
                    && wl_columnar_relation_snapshot_equal(old_image,
                    wl_columnar_relation_snapshot(old)) && !capture.count);
                int64_t value = 9;
                CHECK(!wl_session_insert(session, "input", &value, 1, 1));
                CHECK(session_find_rel((wl_col_session_t *)session,
                    "output") == old
                    && wl_columnar_relation_snapshot_equal(old_image,
                    wl_columnar_relation_snapshot(old)) && !capture.count);
                CHECK(!wl_evaluation_control_reset(control));
            }
            CHECK(!wl_evaluation_control_configure(control,
                limited ? calibrated_limit : 0));
            controlled_observed_filter_control = control;
            controlled_observed_filter_visits = 0;
            controlled_observed_filter_cancel = !limited;
            wl_columnar_filter_test_attempt_checkpoint =
                controlled_observed_filter_checkpoint;
            int rc = controlled_recursive_run(session, control);
            wl_columnar_filter_test_attempt_checkpoint = NULL;
            controlled_observed_filter_control = NULL;
            CHECK(rc == (limited ? WL_EVALUATION_CONTROL_WORK_LIMIT
                    : WL_EVALUATION_CONTROL_CANCELLED));
            CHECK(!capture.count && controlled_observed_filter_visits > 0
                && controlled_observed_filter_visits < ROWS);
            if (!limited) CHECK(controlled_observed_filter_visits == 128);
            const col_rel_t *head =
                session_find_rel((wl_col_session_t *)session,
                    "output");
            CHECK(head == old);
            if (head) CHECK(head->relation_identity == old_identity
                    && head->nrows == 0);
            wl_evaluation_control_report_t report;
            CHECK(!wl_evaluation_control_report(control, &report)
                && report.result == rc && !report.cleanup_status);
            /* Empirical allowance for reaching the rejected scan, not an
             * independent exact-cost oracle: cancellation includes cleanup. */
            if (!limited) calibrated_limit = report.consumed;
            CHECK(calibrated_limit > 0);
            controlled_filter_observer_closed((wl_col_session_t *)session);
            if (destroy_stopped) {
                controlled_observed_filter_control = control;
                controlled_observed_filter_cancel = false;
                wl_columnar_filter_test_attempt_checkpoint =
                    controlled_observed_filter_checkpoint;
                if (limited) {
                    CHECK(wl_session_try_destroy(&session) == EBUSY && session);
                    CHECK(!wl_evaluation_control_reset(control));
                    CHECK(!wl_evaluation_control_configure(control, 0));
                    wl_evaluation_control_request_cancel(control);
                    CHECK(controlled_recursive_run(session, control)
                        == WL_EVALUATION_CONTROL_CANCELLED);
                }
                uint64_t visits = controlled_observed_filter_visits;
                CHECK(!wl_session_try_destroy(&session) && !session);
                CHECK(!capture.count && controlled_observed_filter_visits
                    == visits);
                wl_columnar_filter_test_attempt_checkpoint = NULL;
                controlled_observed_filter_control = NULL;
                wl_evaluation_control_release(control);
                wl_plan_free(plan);
                wirelog_program_free(program);
                continue;
            }
            CHECK(!wl_evaluation_control_reset(control));
            CHECK(!wl_evaluation_control_configure(control, 0));
            controlled_observed_filter_session = (wl_col_session_t *)session;
            controlled_filter_observer_closed(
                controlled_observed_filter_session);
            controlled_filter_retry_head = head;
            if (head) controlled_filter_retry_image =
                    wl_columnar_relation_snapshot(head);
            controlled_filter_retry_capture = &capture;
            controlled_filter_retry_observer = NULL;
            controlled_filter_retry_attempt =
                controlled_filter_retry_generation = 0;
            controlled_filter_retry_baseline = controlled_filter_retry_events =
                controlled_filter_retry_cutoff = false;
            wl_columnar_session_test_observed_transaction_checkpoint =
                controlled_filter_retry_checkpoint;
            controlled_observed_filter_control = control;
            controlled_observed_filter_cancel = false;
            controlled_observed_filter_visits = 0;
            wl_columnar_filter_test_attempt_checkpoint =
                controlled_observed_filter_checkpoint;
            CHECK(!controlled_recursive_run(session, control));
            CHECK(controlled_observed_filter_visits == ROWS + successor);
            CHECK(controlled_filter_retry_attempt != report.attempt_id
                && controlled_filter_retry_generation &&
                controlled_filter_retry_baseline
                && controlled_filter_retry_events &&
                controlled_filter_retry_cutoff);
            controlled_filter_observer_closed(
                controlled_observed_filter_session);
            wl_columnar_filter_test_attempt_checkpoint = NULL;
            wl_columnar_session_test_observed_transaction_checkpoint = NULL;
            controlled_observed_filter_control = NULL;
            controlled_filter_retry_head = NULL;
            controlled_filter_retry_capture = NULL;
            controlled_filter_retry_observer = NULL;
            controlled_observed_filter_session = NULL;
            head = session_find_rel((wl_col_session_t *)session, "output");
            CHECK(head && head->nrows == successor &&
                capture.count == successor);
            if (successor) CHECK(capture.rows[0] == 9 && capture.diffs[0] == 1);
            CHECK(!observed_multi_step(session) && capture.count == successor);
            col_rel_t *input = session_find_rel((wl_col_session_t *)session,
                    "input");
            wl_columnar_source_access_writer_t writer = {0};
            CHECK(!col_rel_source_writer_acquire(input, &writer));
            CHECK(!wl_columnar_source_access_writer_release(&writer));
            wl_session_destroy(session);
            wl_evaluation_control_release(control);
            wl_plan_free(plan);
            wirelog_program_free(program);
        }
    }
}

typedef struct {
    unsigned mask, count;
} controlled_projected_snapshot_t;

static void
controlled_projected_snapshot(const char *name, const int64_t *row,
    uint32_t width, void *data)
{
    controlled_projected_snapshot_t *snapshot = data;
    CHECK(!strcmp(name, "output") && width == 1 && row
        && (row[0] == 2 || row[0] == 4));
    unsigned bit = 1u << (unsigned)row[0];
    CHECK(!(snapshot->mask & bit));
    snapshot->mask |= bit;
    ++snapshot->count;
}

static void
controlled_projected_positive(wl_session_t *session, wl_plan_t *plan,
    wl_evaluation_control_t *control, controlled_observer_capture_t *capture)
{
    const wl_plan_relation_t *r = &plan->strata[0].relations[0];
    CHECK(plan->stratum_count == 1 && plan->strata[0].relation_count == 1
        && r->op_count == 4 && r->ops[0].op == WL_PLAN_OP_VARIABLE
        && r->ops[1].op == WL_PLAN_OP_FILTER && r->ops[1].filter_expr.size
        && r->ops[2].op == WL_PLAN_OP_MAP && r->ops[2].map_expr_count == 1
        && r->ops[3].op == WL_PLAN_OP_CONSOLIDATE);
    /* Walk exact instruction boundaries: VAR col0, CONST_INT1, ADD. */
    const wl_plan_expr_buffer_t *expr = &r->ops[2].map_exprs[0];
    CHECK(expr->size == 17 && expr->data[0] == WL_PLAN_EXPR_VAR
        && expr->data[1] == 4 && !expr->data[2]
        && !memcmp(expr->data + 3, "col0", 4)
        && expr->data[7] == WL_PLAN_EXPR_CONST_INT && expr->data[8] == 1);
    for (unsigned i = 9; i < 16; ++i) CHECK(!expr->data[i]);
    CHECK(expr->data[16] == WL_PLAN_EXPR_ARITH_ADD);
    wl_session_t *reference = NULL;
    CHECK(!wl_session_create(wl_backend_columnar(), plan, 1, &reference));
    int64_t initial = 1;
    CHECK(!wl_session_insert(reference, "input", &initial, 1, 1));
    const int64_t changes[] = {3, -1, 1, 3, -1};
    const bool inserts[] = {true, true, false, false, false};
    const unsigned masks[] = {4, 20, 20, 16, 0, 0};
    const unsigned counts[] = {1, 2, 2, 1, 0, 0};
    const unsigned events[] = {1, 2, 2, 3, 4, 4};
    const int64_t event_rows[] = {2, 4, 2, 4};
    const int event_diffs[] = {1, 1, -1, -1};
    for (unsigned phase = 0; phase < 6; ++phase) {
        if (phase) {
            const col_rel_t *old = session_find_rel((wl_col_session_t *)session,
                    "output");
            col_relation_snapshot_t image = wl_columnar_relation_snapshot(old);
            unsigned before_events = capture->count;
            int (*mutate)(wl_session_t *, const char *, const int64_t *,
                uint32_t,
                uint32_t) = inserts[phase -
                    1] ? wl_session_insert : wl_session_remove;
            CHECK(!mutate(session, "input", &changes[phase - 1], 1, 1));
            CHECK(!mutate(reference, "input", &changes[phase - 1], 1, 1));
            CHECK(session_find_rel((wl_col_session_t *)session, "output") == old
                && wl_columnar_relation_snapshot_equal(image,
                wl_columnar_relation_snapshot(old)) &&
                capture->count == before_events);
            CHECK(!wl_evaluation_control_reset(control));
        }
        CHECK(!observed_multi_step(session) && !wl_session_step(reference));
        controlled_observed_filter_compare(session, reference);
        const col_rel_t *out = session_find_rel((wl_col_session_t *)session,
                "output");
        CHECK(out && out->ncols == 1 && out->nrows == counts[phase]
            && out->column_types && out->column_types[0] == WIRELOG_TYPE_INT64);
        unsigned mask = 0;
        for (uint32_t row = 0; row < out->nrows; ++row) {
            CHECK(out->columns[0][row] == 2 || out->columns[0][row] == 4);
            mask |= 1u << (unsigned)out->columns[0][row];
        }
        CHECK(mask == masks[phase] && capture->count == events[phase]);
        for (unsigned event = 0; event < capture->count; ++event)
            CHECK(capture->rows[event] == event_rows[event]
                && capture->diffs[event] == event_diffs[event]);
        wl_evaluation_control_report_t report;
        CHECK(!wl_evaluation_control_report(control, &report)
            && !report.result && !report.cleanup_status && report.consumed
            && !wl_evaluation_control_active_attempt_id(control));
        controlled_filter_observer_closed((wl_col_session_t *)session);
        CHECK(!((wl_col_session_t *)session)->cleanup_active
            && !((wl_col_session_t *)session)->cleanup_pending
            && !((wl_col_session_t *)session)->cleanup_reserved_bytes);
        controlled_projected_snapshot_t snapshot = {0};
        CHECK(!wl_session_snapshot(session, controlled_projected_snapshot,
            &snapshot)
            && snapshot.mask == masks[phase] &&
            snapshot.count == counts[phase]);
        CHECK(!observed_multi_step(session) && capture->count == events[phase]);
        controlled_observed_filter_compare(session, reference);
    }
    wl_session_destroy(reference);
}

static void
test_controlled_observed_preflight_rejections(void)
{
    static const char projected[] =
        ".decl input(x:int64)\n"
        ".decl output(x:int64)\n"
        "output(x+1) :- input(x), x > 0.\n";
    static const char wrong_type[] =
        ".decl input(x:float)\n"
        ".decl output(x:float)\n"
        "output(x) :- input(x).\n";
    static const char valid[] =
        ".decl input(x:int64)\n"
        ".decl output(x:int64)\n"
        "output(x) :- input(x).\n";
    const char *sources[] = { projected, wrong_type, valid, valid };
    for (unsigned i = 0; i < 4; ++i) {
        wirelog_error_t error;
        wirelog_program_t *program = wirelog_parse_string(sources[i], &error);
        CHECK(program);
        wl_plan_t *plan = NULL;
        CHECK(!wl_plan_from_program(program, &plan));
        wl_evaluation_control_t *control = NULL;
        CHECK(!wl_evaluation_control_create(0, &control));
        wl_session_options_t options;
        wl_session_options_init(&options);
        options.evaluation_control = control;
        wl_session_t *session = NULL;
        CHECK(!wl_session_create_with_options(wl_backend_columnar(), plan, 1,
            &options, &session));
        if (i != 1) {
            const int64_t input[] = { 1 };
            CHECK(!wl_session_insert(session, "input", input, 1, 1));
        }
        col_rel_t *registered_empty = NULL;
        if (i == 2) {
            CHECK(!col_rel_alloc(&registered_empty, "output"));
            CHECK(!col_rel_set_schema(registered_empty, 1, NULL));
            CHECK(!session_add_rel((wl_col_session_t *)session,
                registered_empty));
        }
        if (i == 3)
            CHECK(!wl_columnar_eval_delta_observer_begin(
                    (wl_col_session_t *)session, UINT64_MAX));
        controlled_observer_capture_t capture = { .control = control };
        wl_session_set_delta_cb(session, controlled_observer_capture,
            &capture);
        if (i == 1) {
            CHECK(!observed_multi_step(session));
            CHECK(capture.count == 0);
            wl_session_destroy(session);
            wl_evaluation_control_release(control);
            wl_plan_free(plan);
            wirelog_program_free(program);
            continue;
        }
        if (i == 0) {
            controlled_projected_positive(session, plan, control, &capture);
            wl_session_destroy(session);
            wl_evaluation_control_release(control);
            wl_plan_free(plan);
            wirelog_program_free(program);
            continue;
        }
        CHECK(observed_multi_step(session) == ENOTSUP);
        CHECK(!wl_evaluation_control_active_attempt_id(control));
        wl_evaluation_control_report_t report;
        if (i == 2)
            CHECK(!wl_evaluation_control_report(control, &report)
                && report.result == ENOTSUP && report.consumed > 0);
        else
            CHECK(wl_evaluation_control_report(control, &report) == ENOENT);
        if (registered_empty) {
            CHECK(session_find_rel((wl_col_session_t *)session, "output")
                == registered_empty && registered_empty->nrows == 0);
        }
        if (i == 3) {
            wl_columnar_eval_delta_observer_set_active(
                (wl_col_session_t *)session, false);
            CHECK(!wl_columnar_eval_delta_observer_discard(
                    (wl_col_session_t *)session));
        }
        wl_session_destroy(session);
        wl_evaluation_control_release(control);
        wl_plan_free(plan);
        wirelog_program_free(program);
    }

}

static uint64_t observed_admission_max_byte;
static unsigned observed_admission_events;

static void
observed_admission_checkpoint(wl_evaluation_control_t *control,
    unsigned phase, uint64_t byte)
{
    if (phase != 2) return;
    if (byte > observed_admission_max_byte) observed_admission_max_byte = byte;
    if (byte == 64) wl_evaluation_control_request_cancel(control);
}

static void
observed_admission_capture(const char *name, const int64_t *row,
    uint32_t width, int diff, void *data)
{
    (void)data;
    CHECK(name && row && width == 1 && diff == 1);
    observed_admission_events++;
}

static void
test_controlled_observed_admission_work(void)
{
    char prefix[97], source[16384], input_name[128], name[128];
    memset(prefix, 'a', sizeof(prefix) - 1);
    prefix[sizeof(prefix) - 1] = 0;
    int n = snprintf(input_name, sizeof(input_name), "%s_input", prefix);
    CHECK(n > 0 && (size_t)n < sizeof(input_name));
    size_t used = 0;
    for (unsigned i = 0; i < 32; ++i) {
        n = snprintf(source + used, sizeof(source) - used,
                ".decl %s_%u(x:int64)\n", prefix, i);
        CHECK(n > 0 && (size_t)n < sizeof(source) - used);
        used += (size_t)n;
    }
    n = snprintf(source + used, sizeof(source) - used,
            ".decl %s(x:int64)\n.decl output(x:int64)\n"
            "output(x) :- %s(x).\n", input_name, input_name);
    CHECK(n > 0 && (size_t)n < sizeof(source) - used);
    for (unsigned exact = 0; exact < 2; ++exact) {
        wirelog_error_t error;
        wirelog_program_t *program = wirelog_parse_string(source, &error);
        CHECK(program);
        wl_plan_t *plan = NULL;
        CHECK(!wl_plan_from_program(program, &plan));
        CHECK(plan->edb_count == 33 && plan->stratum_count == 1);
        wl_evaluation_control_t *control = NULL;
        /* Init + EDB slot + 64 compared bytes = 66 admitted actions.
         * The one-short budget cannot reach the deterministic cutoff. */
        CHECK(!wl_evaluation_control_create(exact ? 66 : 65, &control));
        wl_session_options_t options;
        wl_session_options_init(&options);
        options.evaluation_control = control;
        wl_session_t *session = NULL;
        CHECK(!wl_session_create_with_options(wl_backend_columnar(), plan, 1,
            &options, &session));
        int64_t value = 7;
        for (unsigned i = 0; i < 31; ++i) {
            n = snprintf(name, sizeof(name), "%s_%u", prefix, i);
            CHECK(n > 0 && (size_t)n < sizeof(name));
            CHECK(!wl_session_insert(session, name, &value, 1, 1));
        }
        CHECK(!wl_session_insert(session, input_name, &value, 1, 1));
        wl_col_session_t *col = (wl_col_session_t *)session;
        CHECK(col->nrels == 33);
        observed_admission_events = 0;
        wl_session_set_delta_cb(session, observed_admission_capture, NULL);
        /* Unsupported many-stratum shape is rejected by its count without
         * dereferencing fictitious trailing strata or beginning an attempt. */
        plan->stratum_count = UINT32_MAX;
        CHECK(wl_session_step(session) == ENOTSUP);
        plan->stratum_count = 1;
        wl_evaluation_control_report_t report;
        CHECK(wl_evaluation_control_report(control, &report) == ENOENT);
        controlled_observer_framed_lookup_hits = 0;
        wl_columnar_eval_serial_test_framed_checkpoint =
            controlled_observer_count_rule_start;
        observed_admission_max_byte = 0;
        wl_columnar_session_test_observed_preflight_checkpoint =
            observed_admission_checkpoint;
        CHECK(controlled_recursive_run(session, control)
            == (exact ? WL_EVALUATION_CONTROL_CANCELLED
                : WL_EVALUATION_CONTROL_WORK_LIMIT));
        wl_columnar_session_test_observed_preflight_checkpoint = NULL;
        CHECK(observed_admission_max_byte == (exact ? 64u : 63u));
        CHECK(!wl_evaluation_control_report(control, &report)
            && report.consumed == (exact ? 66u : 65u)
            && !report.cleanup_status);
        CHECK(!controlled_observer_framed_lookup_hits
            && !observed_admission_events && !col->delta_observer
            && !session_find_rel(col, "output") && col->nrels == 33);
        /* Cancellation releases an owner-free refusal: adding a registry
         * entry invalidates the partial cursor before the next attempt. */
        if (exact) {
            n = snprintf(name, sizeof(name), "%s_31", prefix);
            CHECK(n > 0 && (size_t)n < sizeof(name));
            CHECK(!wl_session_insert(session, name, &value, 1, 1));
            CHECK(!wl_session_remove(session, name, &value, 1, 1));
            CHECK(col->nrels == 34);
        }
        CHECK(!wl_evaluation_control_reset(control));
        CHECK(!wl_evaluation_control_configure(control, 0));
        CHECK(!controlled_recursive_run(session, control));
        CHECK(controlled_observer_framed_lookup_hits > 0
            && observed_admission_events == 1);
        const col_rel_t *output = session_find_rel(col, "output");
        CHECK(output && output->nrows == 1 && output->columns[0][0] == 7);
        wl_columnar_eval_serial_test_framed_checkpoint = NULL;
        CHECK(!wl_session_try_destroy(&session) && !session);
        wl_evaluation_control_release(control);
        wl_plan_free(plan);
        wirelog_program_free(program);
    }
}

static void
test_controlled_observed_large_output(void)
{
    static const char source[] =
        ".decl input(x:int64)\n"
        ".decl output(x:int64)\n"
        "output(x) :- input(x).\n";
    enum { LARGE_UNIQUE_ROWS = 5003, LARGE_INPUT_ROWS = LARGE_UNIQUE_ROWS + 2 };
    int64_t *large_rows = calloc(LARGE_INPUT_ROWS, sizeof(*large_rows));
    CHECK(large_rows);
    for (uint32_t i = 0; i < LARGE_UNIQUE_ROWS; ++i)
        large_rows[i] = (int64_t)i - (LARGE_UNIQUE_ROWS / 2);
    large_rows[LARGE_UNIQUE_ROWS] = large_rows[0];
    large_rows[LARGE_UNIQUE_ROWS + 1] = 0;
    wirelog_error_t error;
    wirelog_program_t *program = wirelog_parse_string(source, &error);
    CHECK(program);
    wl_plan_t *plan = NULL;
    CHECK(!wl_plan_from_program(program, &plan));
    wl_evaluation_control_t *control = NULL;
    CHECK(!wl_evaluation_control_create(0, &control));
    wl_session_options_t options;
    wl_session_options_init(&options);
    options.evaluation_control = control;
    wl_session_t *session = NULL;
    CHECK(!wl_session_create_with_options(wl_backend_columnar(), plan, 1,
        &options, &session));
    CHECK(!wl_session_insert(session, "input", large_rows, LARGE_INPUT_ROWS,
        1));
    controlled_observer_order_capture_t capture = {
        .first = -(LARGE_UNIQUE_ROWS / 2)
    };
    wl_session_set_delta_cb(session, controlled_observer_order_capture,
        &capture);
    CHECK(!controlled_recursive_run(session, control));
    CHECK(capture.count == LARGE_UNIQUE_ROWS);
    const col_rel_t *output = session_find_rel((wl_col_session_t *)session,
            "output");
    CHECK(output && output->nrows == LARGE_UNIQUE_ROWS
        && output->sorted_nrows == output->nrows
        && output->run_count == 1
        && output->run_ends[0] == output->nrows);
    wl_session_destroy(session);
    wl_evaluation_control_release(control);
    wl_plan_free(plan);
    wirelog_program_free(program);
    free(large_rows);
}

static bool controlled_session_join_stop;
static unsigned controlled_session_join_stop_phase;
static uint64_t controlled_session_join_phase17_hits;
static uint64_t controlled_session_join_cancel_after;

static void
controlled_session_join_checkpoint(wl_evaluation_control_t *control,
    unsigned phase, uint64_t progress)
{
    (void)progress;
    if (phase == 17)
        ++controlled_session_join_phase17_hits;
    if (!controlled_session_join_stop && phase == 17
        && controlled_session_join_phase17_hits
        == controlled_session_join_cancel_after){
        controlled_session_join_stop = true;
        controlled_session_join_stop_phase = phase;
        wl_evaluation_control_request_cancel(control);
    }
}

static unsigned controlled_join_setup_grants;

/* Observe the actual production grant; no capacity override is installed. */
static void
controlled_join_setup_grant_finished(const wl_col_session_t *session,
    wl_columnar_eval_serial_framed_host_action_t action,
    wl_evaluation_control_t *grant, int protocol)
{
    (void)session;
    wl_evaluation_control_report_t report;
    CHECK(!wl_evaluation_control_report(grant, &report));
    if (action == WL_COLUMNAR_EVAL_SERIAL_FRAMED_ADVANCE
        && report.consumed == 1792) {
        CHECK(report.limit == 2496 && !protocol && !report.result);
        ++controlled_join_setup_grants;
    }
}

static unsigned controlled_setup_boundary, controlled_setup_injections;
static bool controlled_setup_consumed_short, controlled_setup_dynamic;
static uint64_t controlled_setup_original_work;

static uint64_t
controlled_setup_exact_limit(const wl_col_session_t *session,
    wl_columnar_eval_serial_framed_host_action_t action, uint64_t limit)
{
    controlled_setup_boundary = 0;
    if (action != WL_COLUMNAR_EVAL_SERIAL_FRAMED_ADVANCE
        || !session->cleanup_active || controlled_setup_injections == 2)
        return limit;
    wl_columnar_eval_serial_framed_attempt_t *ctx = NULL;
    CHECK(!wl_columnar_eval_stack_framed_context(session->cleanup_active,
        (wl_col_session_t *)session, &ctx));
    if (ctx->phase != WL_COLUMNAR_EVAL_SERIAL_FRAMED_CHILD
        || ctx->child.phase != WL_COLUMNAR_EVAL_PLAN_NUMERIC_COMPOSE_READY)
        return limit;
    const wl_columnar_eval_plan_numeric_attempt_t *child = &ctx->child;
    CHECK(child->cursor < child->end && child->cursor < child->plan->op_count);
    if (child->plan->ops[child->cursor].op != WL_PLAN_OP_JOIN) return limit;
    if (controlled_setup_dynamic) CHECK(child->private_bindings
            && child->private_bindings->dynamic_entries && limit == 3072
            && wl_columnar_session_observed_bindings_authorized(session,
            child->private_bindings));
    else CHECK(!child->private_bindings && limit == 2496);
    if (controlled_setup_injections) CHECK(controlled_setup_consumed_short);
    else CHECK(!wl_evaluation_control_test_active_consumed(child->control,
            child->attempt_id, &controlled_setup_original_work));
    controlled_setup_boundary = ++controlled_setup_injections;
    uint64_t exact = controlled_setup_dynamic ? 1856 : 1792;
    return controlled_setup_boundary == 1 ? exact - 1 : exact;
}

static void
controlled_setup_exact_finished(const wl_col_session_t *session,
    wl_columnar_eval_serial_framed_host_action_t action,
    wl_evaluation_control_t *grant, int protocol)
{
    if (action != WL_COLUMNAR_EVAL_SERIAL_FRAMED_ADVANCE
        || !controlled_setup_injections || !session->cleanup_active) return;
    if (controlled_setup_injections == 2 && !controlled_setup_boundary) return;
    wl_columnar_eval_serial_framed_attempt_t *ctx = NULL;
    CHECK(!wl_columnar_eval_stack_framed_context(session->cleanup_active,
        (wl_col_session_t *)session, &ctx));
    wl_evaluation_control_report_t report;
    CHECK(!wl_evaluation_control_report(grant, &report));
    uint64_t exact = controlled_setup_dynamic ? 1856 : 1792;
    if (controlled_setup_boundary) {
        CHECK(ctx->phase == WL_COLUMNAR_EVAL_SERIAL_FRAMED_PENDING
            && ctx->pending_action == WL_COLUMNAR_EVAL_SERIAL_FRAMED_CHILD
            && ctx->pending_funding == grant
            && ctx->pending_funding_id == report.attempt_id);
        if (controlled_setup_boundary == 1) {
            uint64_t after;
            CHECK(protocol == WL_EVALUATION_CONTROL_WORK_LIMIT
                && report.limit == exact - 1 && report.consumed == exact - 128
                && report.result == WL_EVALUATION_CONTROL_WORK_LIMIT
                && ctx->child.phase ==
                WL_COLUMNAR_EVAL_PLAN_NUMERIC_COMPOSE_READY);
            CHECK(!wl_evaluation_control_test_active_consumed(
                    ctx->child.control,
                    ctx->child.attempt_id, &after)
                && after == controlled_setup_original_work);
        } else CHECK(!protocol && !report.result && report.limit == exact
                && report.consumed == exact
                && ctx->child.phase ==
                WL_COLUMNAR_EVAL_PLAN_NUMERIC_COMPOSE_PENDING
                && ctx->child.pending_action ==
                WL_COLUMNAR_EVAL_PLAN_NUMERIC_COMPOSE_READY);
    } else if (controlled_setup_injections == 1) {
        CHECK(!protocol && !report.result && report.consumed == 768
            && ctx->phase == WL_COLUMNAR_EVAL_SERIAL_FRAMED_CHILD
            && ctx->child.phase == WL_COLUMNAR_EVAL_PLAN_NUMERIC_COMPOSE_READY
            && !ctx->pending_funding && !ctx->pending_funding_id);
        controlled_setup_consumed_short = true;
    }
}

static void
test_controlled_join_setup_exact_retry(void)
{
    static const char source[] =
        ".decl a(k:int64)\n.decl b(k:int64)\n.decl output(k:int64)\n"
        "output(k) :- a(k), b(k).\n";
    for (unsigned dynamic = 0; dynamic < 2; ++dynamic) {
        wirelog_error_t error;
        wirelog_program_t *program = wirelog_parse_string(source, &error);
        wl_plan_t *plan = NULL;
        CHECK(program && !wl_plan_from_program(program, &plan));
        wl_evaluation_control_t *control = NULL;
        CHECK(!wl_evaluation_control_create(0, &control));
        wl_session_options_t options;
        wl_session_options_init(&options);
        options.evaluation_control = control;
        wl_session_t *session = NULL;
        CHECK(!wl_session_create_with_options(wl_backend_columnar(), plan, 1,
            &options, &session));
        const int64_t a[] = {1, 3}, b[] = {1, 2};
        CHECK(!wl_session_insert(session, "a", a, 2, 1));
        CHECK(!wl_session_insert(session, "b", b, 2, 1));
        controlled_observer_order_capture_t capture = {.first = 1};
        controlled_setup_dynamic = dynamic != 0;
        if (dynamic) wl_session_set_delta_cb(session,
                controlled_observer_order_capture, &capture);
        controlled_setup_boundary = controlled_setup_injections = 0;
        controlled_setup_consumed_short = false;
        wl_columnar_session_test_framed_grant_limit =
            controlled_setup_exact_limit;
        wl_columnar_session_test_framed_grant_finished =
            controlled_setup_exact_finished;
        CHECK(!controlled_recursive_run(session, control));
        if (dynamic) CHECK(capture.count == 1);
        wl_columnar_session_test_framed_grant_limit = NULL;
        wl_columnar_session_test_framed_grant_finished = NULL;
        CHECK(controlled_setup_injections == 2 &&
            controlled_setup_consumed_short);
        const col_rel_t *out = session_find_rel((wl_col_session_t *)session,
                "output");
        CHECK(out && out->nrows == 1 && out->ncols == 1 &&
            out->columns[0][0] == 1);
        wl_evaluation_control_report_t report;
        CHECK(!wl_evaluation_control_report(control,
            &report) && !report.result);
        wl_session_destroy(session);
        wl_evaluation_control_release(control);
        wl_plan_free(plan);
        wirelog_program_free(program);
    }
}

static void
test_framed_join_setup_bindings_need_capture(void)
{
    static const char source[] =
        ".decl a(k:int64)\n.decl b(k:int64)\n.decl output(k:int64)\n"
        "output(k) :- a(k), b(k).\n";
    const int64_t a[] = {1, 3}, b[] = {1, 2};
    const entry_input_t inputs[] = {{"a", a, 2, 1}, {"b", b, 2, 1}};
    entry_fixture_t f;
    entry_init_inputs(&f, source, inputs, 2, 0);
    col_rel_t *left = session_find_rel(f.session, "a");
    col_rel_t *right = session_find_rel(f.session, "b");
    CHECK(left && right);
    const char *names[] = {"a", "b", "c", "d"};
    col_rel_t *relations[] = {left, right, left, right};
    wl_columnar_eval_private_bindings_t bindings = {0};
    CHECK(!wl_columnar_eval_private_bindings_begin(&bindings, f.session,
        f.relation, f.operation, f.id, names, relations, 4));
    f.previous.private_bindings = &bindings;
    uint64_t before, after;
    CHECK(!wl_evaluation_control_test_active_consumed(f.operation, f.id,
        &before));
    /* Ordinary noncapture is deliberately not a bound capability. */
    CHECK(entry_turn(&f, false, 0) == EINVAL);
    CHECK(f.reply.kind == WL_COLUMNAR_EVAL_SERIAL_FRAMED_REPLY_REJECTED
        && !f.session->cleanup_active);
    CHECK(!wl_evaluation_control_test_active_consumed(f.operation, f.id,
        &after) && after == before);
    CHECK(!wl_evaluation_control_finish(f.operation,
        f.session->base.operation_admission, 0, 0));
    wl_evaluation_control_report_t report;
    CHECK(!wl_evaluation_control_report(f.operation, &report)
        && !report.consumed && !report.result);
    entry_destroy(&f);
}

static void
entry_init_static_capture_program(entry_fixture_t *f, const char *source,
    uint32_t op_count, const int64_t *edges, uint32_t rows, uint64_t limit)
{
    memset(f, 0, sizeof(*f));
    wirelog_error_t error;
    f->program = wirelog_parse_string(source, &error);
    CHECK(f->program && !wl_plan_from_program(f->program, &f->plan));
    for (uint32_t si = 0; si < f->plan->stratum_count; ++si)
        for (uint32_t ri = 0; ri < f->plan->strata[si].relation_count; ++ri)
            if (!strcmp(f->plan->strata[si].relations[ri].name, "path")) {
                f->stratum = &f->plan->strata[si];
                f->relation = &f->stratum->relations[ri];
            }
    CHECK(f->relation && f->stratum->is_recursive &&
        f->relation->op_count == op_count
        && wl_columnar_eval_plan_numeric_recursive_path_supported(f->relation));
    CHECK(!wl_evaluation_control_create(limit, &f->operation));
    wl_columnar_memory_resolution_t resolution = {
        .budget_bytes = UINT64_C(512) << 20,
            .usable_bytes = UINT64_C(512) << 20,
            .mode = WL_COLUMNAR_MEMORY_MODE_ENFORCING,
            .source = WL_COLUMNAR_MEMORY_SOURCE_ENV,
            .status = WL_COLUMNAR_MEMORY_OK
    };
    f->governor = wl_columnar_memory_governor_ref_create(&resolution);
    CHECK(f->governor);
    wl_session_options_t options;
    wl_session_options_init(&options);
    options.evaluation_control = f->operation;
    options.memory_governor = f->governor;
    wl_session_t *base = NULL;
    CHECK(!wl_session_create_with_options(wl_backend_columnar(), f->plan, 1,
        &options, &base));
    f->session = (wl_col_session_t *)base;
    CHECK(!wl_session_insert(base, "edge", edges, rows, 2));
    CHECK(!session_find_rel(f->session, "path"));
    CHECK(!wl_evaluation_control_begin(f->operation,
        base->operation_admission));
    f->id = wl_evaluation_control_active_attempt_id(f->operation);
    f->operation_identity = f->id + 1000;
    for (unsigned i = 0; i < 3; ++i)
        f->grants[i].control = control_new(0, &f->grants[i].owner);
}

static void
entry_init_static_capture(entry_fixture_t *f)
{
    const char *source =
        ".decl edge(x:int64,y:int64)\n.decl path(x:int64,y:int64)\n"
        "path(x,y) :- edge(x,y).\n"
        "path(x,z) :- path(x,y), edge(y,z).\n";
    const int64_t edges[] = {1, 2, 2, 3};
    entry_init_static_capture_program(f, source, 7, edges, 2, 0);
    CHECK(f->relation->op_count == 7);
}

static void
test_framed_join_setup_static_capture(void)
{
    entry_fixture_t f;
    entry_init_static_capture(&f);
    col_rel_t *edge = session_find_rel(f.session, "edge");
    CHECK(edge);
    col_relation_snapshot_t edge_snapshot = wl_columnar_relation_snapshot(edge);
    col_rel_t *frontier = col_rel_new_like("path", edge);
    const int64_t first[] = {1, 2};
    CHECK(frontier && !col_rel_append_row(frontier, first));
    const char *names[] = {"edge", "path", "alias_edge", "alias_path"};
    col_rel_t *relations[] = {edge, frontier, edge, frontier};
    wl_columnar_eval_private_bindings_t bindings = {0};
    CHECK(!wl_columnar_eval_private_bindings_begin(&bindings, f.session,
        f.relation, f.operation, f.id, names, relations, 4));
    col_rel_t *captured = NULL;
    f.previous.capture_only = true;
    f.previous.capture_out = &captured;
    f.previous.private_bindings = &bindings;
    wl_columnar_eval_serial_framed_attempt_t *ctx = NULL;
    for (unsigned turns = 0; ; ++turns) {
        CHECK(turns < 10000);
        ctx = entry_context(&f);
        if (ctx && ctx->phase == WL_COLUMNAR_EVAL_SERIAL_FRAMED_CHILD
            && ctx->child.phase == WL_COLUMNAR_EVAL_PLAN_NUMERIC_COMPOSE_READY
            && ctx->child.plan->ops[ctx->child.cursor].op == WL_PLAN_OP_JOIN)
            break;
        CHECK(!entry_turn(&f, false, 0));
    }
    CHECK(ctx->child.private_bindings == &bindings);
    uint64_t before, after;
    CHECK(!wl_evaluation_control_test_active_consumed(f.operation, f.id,
        &before));
    CHECK(entry_turn(&f, false, 2239) == WL_EVALUATION_CONTROL_WORK_LIMIT);
    CHECK(ctx->phase == WL_COLUMNAR_EVAL_SERIAL_FRAMED_PENDING
        && ctx->child.phase == WL_COLUMNAR_EVAL_PLAN_NUMERIC_COMPOSE_READY
        && ctx->pending_funding == f.previous.previous_funding
        && ctx->pending_funding_id == f.previous.previous_funding_id);
    wl_evaluation_control_report_t report;
    CHECK(!wl_evaluation_control_report(f.previous.previous_funding, &report)
        && report.limit == 2239 && report.consumed == 2112
        && report.result == WL_EVALUATION_CONTROL_WORK_LIMIT);
    CHECK(!wl_evaluation_control_test_active_consumed(f.operation, f.id,
        &after) && after == before);
    CHECK(!entry_turn(&f, false, 0)); /* Consume the real root result first. */
    CHECK(ctx->phase == WL_COLUMNAR_EVAL_SERIAL_FRAMED_CHILD
        && ctx->child.phase == WL_COLUMNAR_EVAL_PLAN_NUMERIC_COMPOSE_READY
        && !ctx->pending_funding && !ctx->pending_funding_id);
    CHECK(!entry_turn(&f, false, 2240));
    CHECK(ctx->phase == WL_COLUMNAR_EVAL_SERIAL_FRAMED_PENDING
        && ctx->child.phase == WL_COLUMNAR_EVAL_PLAN_NUMERIC_COMPOSE_PENDING
        && ctx->child.pending_action ==
        WL_COLUMNAR_EVAL_PLAN_NUMERIC_COMPOSE_READY);
    CHECK(!wl_evaluation_control_report(f.previous.previous_funding, &report)
        && report.limit == 2240 && report.consumed == 2240 && !report.result);
    entry_complete(&f);
    CHECK(!f.reply.execution_result && !f.reply.cleanup_result
        && !f.reply.committed && !session_find_rel(f.session, "path"));
    CHECK(wl_columnar_relation_snapshot_equal(edge_snapshot,
        wl_columnar_relation_snapshot(edge)));
    CHECK(captured && captured->nrows == 3 && captured->ncols == 2);
    const int64_t expected[][2] = {{1, 2}, {1, 3}, {2, 3}};
    for (unsigned i = 0; i < 3; ++i)
        CHECK(captured->columns[0][i] == expected[i][0]
            && captured->columns[1][i] == expected[i][1]);
    CHECK(!col_rel_destroy_checked(captured));
    CHECK(!col_rel_destroy_checked(frontier));
    entry_destroy(&f);
}

static void
test_controlled_session_join_step(void)
{
    static const char product[] =
        ".decl left(x:int64)\n"
        ".decl right(y:int64)\n"
        ".decl output(x:int64,y:int64)\n"
        "output(x,y) :- left(x), right(y).\n";
    static const char keyed_rejected[] =
        ".decl left(k:int64,x:int64)\n"
        ".decl right(k:int64,y:int64)\n"
        ".decl output(x:int64)\n"
        "output(x) :- left(k,x), right(k,y), y < 0.\n";
    enum { LEFT_COUNT = 64, RIGHT_COUNT = 513 };
    int64_t product_left[LEFT_COUNT];
    int64_t product_right[RIGHT_COUNT];
    int64_t keyed_left[LEFT_COUNT * 2];
    int64_t keyed_right[RIGHT_COUNT * 2];
    const char *sources[] = { product, keyed_rejected };
    const int64_t *left_rows[] = { product_left, keyed_left };
    const int64_t *right_rows[] = { product_right, keyed_right };
    const uint32_t left_width[] = { 1, 2 };
    const uint32_t right_width[] = { 1, 2 };
    const uint32_t left_count[] = { LEFT_COUNT, LEFT_COUNT };
    const uint32_t right_count[] = { RIGHT_COUNT, RIGHT_COUNT };

    for (uint32_t i = 0; i < LEFT_COUNT; ++i) {
        product_left[i] = (int64_t)i + 1;
        keyed_left[i * 2] = 1;
        keyed_left[i * 2 + 1] = (int64_t)i + 1;
    }
    for (uint32_t i = 0; i < RIGHT_COUNT; ++i) {
        product_right[i] = (int64_t)i + 1;
        keyed_right[i * 2] = 1;
        keyed_right[i * 2 + 1] = (int64_t)i + 1;
    }

    for (unsigned fixture = 0; fixture < 2; ++fixture) {
        wirelog_error_t error;
        wirelog_program_t *program = wirelog_parse_string(sources[fixture],
                &error);
        CHECK(program);
        wl_plan_t *plan = NULL;
        CHECK(!wl_plan_from_program(program, &plan));
        bool has_join = false;
        for (uint32_t si = 0; si < plan->stratum_count; ++si)
            for (uint32_t ri = 0; ri < plan->strata[si].relation_count; ++ri)
                for (uint32_t oi = 0;
                    oi < plan->strata[si].relations[ri].op_count; ++oi)
                    has_join |= plan->strata[si].relations[ri].ops[oi].op
                        == WL_PLAN_OP_JOIN;
        CHECK(has_join);

        wl_evaluation_control_t *control = NULL;
        CHECK(!wl_evaluation_control_create(0, &control));
        wl_session_options_t options;
        wl_session_options_init(&options);
        options.evaluation_control = control;
        wl_session_t *session = NULL;
        CHECK(!wl_session_create_with_options(wl_backend_columnar(), plan, 1,
            &options, &session));
        CHECK(!wl_session_insert(session, "left", left_rows[fixture],
            left_count[fixture], left_width[fixture]));
        CHECK(!wl_session_insert(session, "right", right_rows[fixture],
            right_count[fixture], right_width[fixture]));
        controlled_session_join_stop = false;
        controlled_session_join_stop_phase = 0;
        controlled_session_join_phase17_hits = 0;
        controlled_session_join_cancel_after = 128;
        wl_columnar_join_test_attempt_checkpoint =
            controlled_session_join_checkpoint;
        CHECK(controlled_recursive_run(session,
            control) == WL_EVALUATION_CONTROL_CANCELLED);
        wl_columnar_join_test_attempt_checkpoint = NULL;
        CHECK(controlled_session_join_stop
            && controlled_session_join_stop_phase == 17);
        CHECK(controlled_session_join_phase17_hits == 128);
        CHECK(!session_find_rel((wl_col_session_t *)session, "output"));
        wl_evaluation_control_report_t stopped;
        CHECK(!wl_evaluation_control_report(control, &stopped)
            && stopped.result == WL_EVALUATION_CONTROL_CANCELLED
            && stopped.consumed > 0);
        uint64_t allowance = stopped.consumed;
        CHECK(!wl_evaluation_control_reset(control));
        CHECK(!wl_evaluation_control_configure(control, allowance - 1));
        controlled_session_join_stop = false;
        controlled_session_join_phase17_hits = 0;
        controlled_session_join_cancel_after = UINT64_MAX;
        wl_columnar_join_test_attempt_checkpoint =
            controlled_session_join_checkpoint;
        CHECK(controlled_recursive_run(session,
            control) == WL_EVALUATION_CONTROL_WORK_LIMIT);
        wl_columnar_join_test_attempt_checkpoint = NULL;
        CHECK(controlled_session_join_phase17_hits == 127);
        CHECK(!session_find_rel((wl_col_session_t *)session, "output"));
        wl_evaluation_control_report_t limited;
        CHECK(!wl_evaluation_control_report(control, &limited)
            && limited.result == WL_EVALUATION_CONTROL_WORK_LIMIT
            && limited.consumed > 0);
        CHECK(!wl_evaluation_control_reset(control));
        CHECK(!wl_evaluation_control_configure(control, 0));
        CHECK(!wl_columnar_session_test_framed_grant_limit);
        controlled_join_setup_grants = 0;
        wl_columnar_session_test_framed_grant_finished =
            controlled_join_setup_grant_finished;
        CHECK(!observed_multi_step(session));
        wl_columnar_session_test_framed_grant_finished = NULL;
        CHECK(controlled_join_setup_grants > 0);
        const col_rel_t *output = session_find_rel((wl_col_session_t *)session,
                "output");
        CHECK(output && output->ncols == (fixture == 0 ? 2 : 1));
        if (fixture == 0) {
            CHECK(output->nrows == LEFT_COUNT * RIGHT_COUNT);
            for (uint32_t i = 0; i < output->nrows; ++i) {
                CHECK(output->columns[0][i]
                    == (int64_t)(i / RIGHT_COUNT) + 1);
                CHECK(output->columns[1][i]
                    == (int64_t)(i % RIGHT_COUNT) + 1);
            }
        } else {
            CHECK(output->nrows == 0);
        }
        wl_evaluation_control_report_t report;
        CHECK(!wl_evaluation_control_report(control, &report)
            && report.result == 0 && report.consumed > 0);
        wl_session_destroy(session);
        wl_evaluation_control_release(control);
        wl_plan_free(plan);
        wirelog_program_free(program);
    }
}

static void
test_controlled_step_preflight_byte_cursor(void)
{
    uint64_t common_overhead = UINT64_MAX;
    const unsigned quanta[] = {1, 7, 64};
    for (unsigned qi = 0; qi < sizeof(quanta) / sizeof(quanta[0]); ++qi) {
        char candidate_name[253], target_name[253], source[2048];
        memset(candidate_name, 'a', 251);
        memset(target_name, 'a', 251);
        candidate_name[251] = 'y';
        target_name[251] = 'z';
        candidate_name[252] = '\0';
        target_name[252] = '\0';
        int written = snprintf(source, sizeof(source),
                ".decl %s(x:int64)\n"
                ".decl %s(x:int64)\n"
                "%s(x) :- %s(x).\n",
                candidate_name, target_name, target_name, candidate_name);
        CHECK(written > 0 && (size_t)written < sizeof(source));
        wirelog_error_t error;
        wirelog_program_t *program = wirelog_parse_string(source, &error);
        CHECK(program);
        wl_plan_t *plan = NULL;
        CHECK(!wl_plan_from_program(program, &plan));
        wl_evaluation_control_t *control = NULL;
        CHECK(!wl_evaluation_control_create(UINT64_C(1000000), &control));
        wl_session_options_t options;
        wl_session_options_init(&options);
        options.evaluation_control = control;
        wl_session_t *base = NULL;
        CHECK(!wl_session_create_with_options(wl_backend_columnar(), plan, 1,
            &options, &base));
        wl_col_session_t *session = (wl_col_session_t *)base;
        const int64_t row[] = {7};
        CHECK(!wl_session_insert(base, candidate_name, row, 1, 1));
        wl_columnar_session_test_preflight_quantum = quanta[qi];

        uint64_t operation_id = 0;
        bool observed_long_prefix = false;
        for (unsigned turn = 0; turn < 1000; ++turn) {
            wl_columnar_session_test_preflight_state_t before = {0}, after;
            int before_rc = wl_columnar_session_test_preflight_snapshot(base,
                    &before);
            int rc = controlled_session_until_attempt(base, control);
            CHECK(rc == EAGAIN);
            uint64_t active_id = wl_evaluation_control_active_attempt_id(
                control);
            CHECK(active_id);
            if (!operation_id) operation_id = active_id;
            CHECK(active_id == operation_id);
            CHECK(!wl_columnar_session_test_preflight_snapshot(base, &after));
            CHECK(after.entry_charged);
            if (before_rc == 0)
                CHECK(after.charged_actions - before.charged_actions
                    <= quanta[qi]);
            else
                CHECK(after.charged_actions <= quanta[qi]);
            if (before_rc == 0 && before.target_name_byte_active
                && after.target_name_byte_active
                && before.registry_slot == after.registry_slot) {
                CHECK(after.name_byte > before.name_byte);
                CHECK(after.charged_actions - before.charged_actions
                    == after.name_byte - before.name_byte);
            }
            CHECK(!session_find_rel(session, target_name));
            if (after.target_name_byte_active && after.registry_slot == 0
                && after.name_byte >= 192 && after.name_byte < 251) {
                uint64_t overhead = after.charged_actions - after.name_byte;
                if (common_overhead == UINT64_MAX)
                    common_overhead = overhead;
                else
                    CHECK(overhead == common_overhead);
                observed_long_prefix = true;
                break;
            }
        }
        CHECK(observed_long_prefix && operation_id);

        wl_evaluation_control_request_cancel(control);
        CHECK(controlled_recursive_run(base, control)
            == WL_EVALUATION_CONTROL_CANCELLED);
        CHECK(!wl_evaluation_control_active_attempt_id(control)
            && !session_find_rel(session, target_name));
        wl_evaluation_control_report_t stopped;
        CHECK(!wl_evaluation_control_report(control, &stopped)
            && stopped.attempt_id == operation_id
            && stopped.result == WL_EVALUATION_CONTROL_CANCELLED);

        wl_columnar_session_test_preflight_quantum = 64;
        CHECK(!wl_evaluation_control_reset(control));
        CHECK(!wl_evaluation_control_configure(control, UINT64_C(1000000)));
        int rc = controlled_session_until_attempt(base, control);
        uint64_t fresh_id = wl_evaluation_control_active_attempt_id(control);
        CHECK(rc == EAGAIN && fresh_id > operation_id);
        bool done = false;
        for (unsigned turn = 0; turn < 10000; ++turn) {
            rc = wl_session_step(base);
            if (rc == EAGAIN) {
                CHECK(wl_evaluation_control_active_attempt_id(control)
                    == fresh_id);
                continue;
            }
            CHECK(!rc);
            done = true;
            break;
        }
        CHECK(done && !wl_evaluation_control_active_attempt_id(control));
        const col_rel_t *output = session_find_rel(session, target_name);
        CHECK(output && output->nrows == 1 && output->ncols == 1
            && output->columns[0][0] == 7);

        CHECK(!wl_session_try_destroy(&base) && !base);
        wl_evaluation_control_release(control);
        wl_plan_free(plan);
        wirelog_program_free(program);
    }
    wl_columnar_session_test_preflight_quantum = 64;
}

static void
test_controlled_step_preflight_work_limit_boundary(void)
{
    const char *source =
        ".decl input(x:int64)\n"
        ".decl output(x:int64)\n"
        "output(x) :- input(x).\n";
    wirelog_error_t error;
    wirelog_program_t *program = wirelog_parse_string(source, &error);
    CHECK(program);
    wl_plan_t *plan = NULL;
    CHECK(!wl_plan_from_program(program, &plan));
    wl_evaluation_control_t *control = NULL;
    CHECK(!wl_evaluation_control_create(UINT64_C(1000000), &control));
    wl_session_options_t options;
    wl_session_options_init(&options);
    options.evaluation_control = control;
    wl_session_t *base = NULL;
    CHECK(!wl_session_create_with_options(wl_backend_columnar(), plan, 1,
        &options, &base));
    const int64_t row[] = {7};
    CHECK(!wl_session_insert(base, "input", row, 1, 1));
    wl_col_session_t *session = (wl_col_session_t *)base;
    wl_columnar_session_test_preflight_quantum = 1;

    uint64_t needed = 0;
    for (unsigned turn = 0; turn < 1000; ++turn) {
        int rc = controlled_session_until_attempt(base, control);
        CHECK(rc == EAGAIN);
        wl_columnar_session_test_preflight_state_t state;
        CHECK(!wl_columnar_session_test_preflight_snapshot(base, &state));
        if (state.ready) {
            needed = state.charged_actions;
            break;
        }
    }
    CHECK(needed > 1);
    wl_evaluation_control_request_cancel(control);
    CHECK(controlled_recursive_run(base, control)
        == WL_EVALUATION_CONTROL_CANCELLED);
    CHECK(!session_find_rel(session, "output"));

    CHECK(!wl_evaluation_control_reset(control));
    CHECK(!wl_evaluation_control_configure(control, needed - 1));
    int rc = EAGAIN;
    for (unsigned turn = 0; turn < 1000 && rc == EAGAIN; ++turn)
        rc = wl_session_step(base);
    CHECK(rc == WL_EVALUATION_CONTROL_WORK_LIMIT);
    wl_evaluation_control_report_t report;
    CHECK(!wl_evaluation_control_report(control, &report)
        && report.result == WL_EVALUATION_CONTROL_WORK_LIMIT
        && report.consumed == needed - 1);
    CHECK(!session_find_rel(session, "output"));

    CHECK(!wl_evaluation_control_reset(control));
    CHECK(!wl_evaluation_control_configure(control, needed));
    rc = EAGAIN;
    bool ready = false;
    for (unsigned turn = 0; turn < 1000 && rc == EAGAIN; ++turn) {
        rc = controlled_session_until_attempt(base, control);
        if (rc == EAGAIN) {
            wl_columnar_session_test_preflight_state_t state;
            CHECK(!wl_columnar_session_test_preflight_snapshot(base, &state));
            if (state.ready) {
                ready = true;
                CHECK(state.charged_actions == needed);
                break;
            }
        }
    }
    CHECK(ready && rc == EAGAIN && !session_find_rel(session, "output"));
    wl_evaluation_control_request_cancel(control);
    CHECK(controlled_recursive_run(base, control)
        == WL_EVALUATION_CONTROL_CANCELLED);
    CHECK(!wl_evaluation_control_report(control, &report)
        && report.result == WL_EVALUATION_CONTROL_CANCELLED
        && report.consumed == needed);
    CHECK(!session_find_rel(session, "output"));

    wl_columnar_session_test_preflight_quantum = 64;
    CHECK(!wl_session_try_destroy(&base) && !base);
    wl_evaluation_control_release(control);
    wl_plan_free(plan);
    wirelog_program_free(program);
}

static void
test_controlled_step_scheduler_empty_strata(void)
{
    enum { EMPTY_STRATA = 70 };
    const char *source =
        ".decl input(x:int64)\n"
        ".decl output(x:int64)\n"
        "output(x) :- input(x).\n";
    wirelog_error_t error;
    wirelog_program_t *program = wirelog_parse_string(source, &error);
    CHECK(program);
    wl_plan_t *plan = NULL;
    CHECK(!wl_plan_from_program(program, &plan));
    CHECK(plan->stratum_count > 0);
    uint32_t total_strata = EMPTY_STRATA + plan->stratum_count;
    wl_plan_stratum_t *strata = calloc(total_strata, sizeof(*strata));
    CHECK(strata);
    memcpy(strata + EMPTY_STRATA, plan->strata,
        plan->stratum_count * sizeof(*strata));
    for (uint32_t i = EMPTY_STRATA; i < total_strata; ++i)
        strata[i].stratum_id += EMPTY_STRATA;
    wl_plan_t expanded = *plan;
    expanded.strata = strata;
    expanded.stratum_count = total_strata;

    wl_evaluation_control_t *control = NULL;
    CHECK(!wl_evaluation_control_create(UINT64_C(1000000), &control));
    wl_session_options_t options;
    wl_session_options_init(&options);
    options.evaluation_control = control;
    wl_session_t *base = NULL;
    CHECK(!wl_session_create_with_options(wl_backend_columnar(), &expanded, 1,
        &options, &base));
    const int64_t row[] = {7};
    CHECK(!wl_session_insert(base, "input", row, 1, 1));
    wl_col_session_t *session = (wl_col_session_t *)base;
    wl_columnar_session_test_preflight_quantum = 64;

    uint64_t operation_id = 0;
    uint32_t previous_eval_stratum = 0;
    bool previous_ready = false;
    bool scheduler_yielded = false;
    int rc = EAGAIN;
    for (unsigned turn = 0; turn < 1000 && rc == EAGAIN; ++turn) {
        rc = controlled_session_until_attempt(base, control);
        wl_columnar_session_test_preflight_state_t state;
        CHECK(!wl_columnar_session_test_preflight_snapshot(base, &state));
        if (!operation_id) {
            operation_id = wl_evaluation_control_active_attempt_id(control);
            CHECK(operation_id);
        }
        CHECK(state.call_actions <= 64);
        CHECK(state.eval_stratum <= total_strata);
        CHECK(!session_find_rel(session, "output")
            || state.eval_stratum == total_strata);
        if (previous_ready && state.ready
            && state.eval_stratum > previous_eval_stratum) {
            CHECK(state.eval_stratum - previous_eval_stratum <= 64);
        }
        if (state.ready && state.eval_stratum > 0
            && state.eval_stratum < EMPTY_STRATA) {
            CHECK(state.call_actions == 64);
            scheduler_yielded = true;
        }
        previous_eval_stratum = state.eval_stratum;
        previous_ready = state.ready;
        if (rc == EAGAIN) {
            CHECK(wl_evaluation_control_active_attempt_id(control)
                == operation_id);
            CHECK(!session_find_rel(session, "output"));
        }
    }
    CHECK(!rc && scheduler_yielded);
    const col_rel_t *output = session_find_rel(session, "output");
    CHECK(output && output->nrows == 1 && output->columns[0][0] == 7);

    CHECK(!wl_session_try_destroy(&base) && !base);
    wl_evaluation_control_release(control);
    free(strata);
    wl_plan_free(plan);
    wirelog_program_free(program);
}

static void
test_controlled_batch_join_filter_map_step(void)
{
    char a_name[101], b_name[101], source[1024];
    memset(a_name, 'a', sizeof(a_name) - 1); a_name[100] = '\0';
    memset(b_name, 'b', sizeof(b_name) - 1); b_name[100] = '\0';
    int written = snprintf(source, sizeof(source),
            ".decl %s(k:int64,x:int64)\n"
            ".decl %s(k:int64,y:int64)\n"
            ".decl output(k:int64,x:int64,k2:int64,y:int64)\n"
            "output(k,x,k,y) :- %s(k,x), %s(k,y), x < y.\n",
            a_name, b_name, a_name, b_name);
    CHECK(written > 0 && (size_t)written < sizeof(source));
    wirelog_error_t error;
    wirelog_program_t *program = wirelog_parse_string(source, &error);
    CHECK(program);
    wl_plan_t *plan = NULL;
    CHECK(!wl_plan_from_program(program, &plan));
    const wl_plan_relation_t *output = NULL;
    for (uint32_t si = 0; si < plan->stratum_count; ++si)
        for (uint32_t ri = 0; ri < plan->strata[si].relation_count; ++ri)
            if (!strcmp(plan->strata[si].relations[ri].name, "output"))
                output = &plan->strata[si].relations[ri];
    CHECK(output && output->op_count == 5
        && output->ops[0].op == WL_PLAN_OP_VARIABLE
        && output->ops[1].op == WL_PLAN_OP_JOIN
        && output->ops[2].op == WL_PLAN_OP_FILTER
        && output->ops[3].op == WL_PLAN_OP_MAP
        && output->ops[4].op == WL_PLAN_OP_CONSOLIDATE);

    wl_evaluation_control_t *control = NULL;
    CHECK(!wl_evaluation_control_create(1, &control));
    wl_session_options_t options;
    wl_session_options_init(&options);
    options.evaluation_control = control;
    wl_session_t *session = NULL;
    CHECK(!wl_session_create_with_options(wl_backend_columnar(), plan, 1,
        &options, &session));
    wl_col_session_t *columnar = (wl_col_session_t *)session;
    columnar->join_batch_bytes = 224;
    const int64_t left[] = {1, 1};
    const int64_t right[] = {1, 2};
    CHECK(!wl_session_insert(session, a_name, left, 1, 2));
    CHECK(!wl_session_insert(session, b_name, right, 1, 2));

    int rc = controlled_recursive_run(session, control);
    CHECK(rc == WL_EVALUATION_CONTROL_WORK_LIMIT);
    wl_evaluation_control_report_t stopped_report;
    CHECK(!wl_evaluation_control_report(control, &stopped_report)
        && stopped_report.result == WL_EVALUATION_CONTROL_WORK_LIMIT
        && stopped_report.attempt_id);
    CHECK(!wl_evaluation_control_active_attempt_id(control)
        && !columnar->cleanup_active
        && !session_find_rel(columnar, "output")
        && !columnar->controlled_materialized_batch_published_count);
    CHECK(!wl_evaluation_control_reset(control));
    CHECK(!wl_evaluation_control_configure(control, UINT64_C(1000000)));

    /* Batch plans now share Q64 admission. Select one actual metadata action
     * so this cancellation remains before frame construction even when the
     * source names are no longer traversed by the plan/target proof. */
    wl_columnar_session_test_preflight_quantum = 1;
    rc = controlled_session_until_attempt(session, control);
    CHECK(rc == EAGAIN);
    uint64_t operation_id = wl_evaluation_control_active_attempt_id(control);
    CHECK(operation_id && !columnar->cleanup_active);
    CHECK(wl_session_snapshot(session, NULL, NULL) == EBUSY);
    wl_evaluation_control_request_cancel(control);
    CHECK(controlled_recursive_run(session,
        control) == WL_EVALUATION_CONTROL_CANCELLED);
    CHECK(!wl_evaluation_control_active_attempt_id(control)
        && !columnar->cleanup_active
        && !session_find_rel(columnar, "output")
        && !columnar->controlled_materialized_batch_published_count);
    uint64_t cancelled_id = operation_id;
    CHECK(!wl_evaluation_control_reset(control));
    CHECK(!wl_evaluation_control_configure(control, UINT64_C(1000000)));

    rc = controlled_session_until_attempt(session, control);
    CHECK(rc == EAGAIN);
    operation_id = wl_evaluation_control_active_attempt_id(control);
    CHECK(operation_id > cancelled_id && !columnar->cleanup_active);
    wl_columnar_session_test_preflight_quantum = 64;
    bool finished = false;
    for (unsigned turn = 0; turn < 10000; ++turn) {
        rc = wl_session_step(session);
        if (rc == EAGAIN) {
            CHECK(wl_evaluation_control_active_attempt_id(control)
                == operation_id);
            continue;
        }
        CHECK(!rc);
        finished = true;
        break;
    }
    CHECK(finished && !wl_evaluation_control_active_attempt_id(control));
    const col_rel_t *result = session_find_rel(columnar, "output");
    CHECK(result && result->nrows == 1 && result->ncols == 4);
    CHECK(result->columns[0][0] == 1 && result->columns[1][0] == 1
        && result->columns[2][0] == 1 && result->columns[3][0] == 2);
    CHECK(columnar->controlled_materialized_batch_published_count == 1);
    CHECK(!wl_session_try_destroy(&session) && !session);
    wl_evaluation_control_release(control);
    wl_plan_free(plan);
    wirelog_program_free(program);
}

typedef struct {
    bool present;
    uint32_t rows;
} controlled_batch_delta_t;

static void
controlled_batch_add_delta(wl_col_session_t *session, const char *name,
    const col_rel_t *schema, const int64_t *rows, uint32_t row_count)
{
    col_rel_t *delta = col_rel_new_like(name, schema);
    CHECK(delta);
    delta->nrows = 0;
    delta->base_nrows = 0;
    delta->sorted_nrows = 0;
    delta->run_count = 0;
    bool denied = false;
    CHECK(!col_rel_append_rows_atomic(delta, rows, row_count, schema->ncols,
        &denied));
    CHECK(!session_add_rel(session, delta));
}

static int
controlled_batch_run_to_terminal(wl_session_t *session,
    wl_evaluation_control_t *control)
{
    int rc = controlled_session_until_attempt(session, control);
    uint64_t id = wl_evaluation_control_active_attempt_id(control);
    for (unsigned turn = 0; rc == EAGAIN && id && turn < 10000; ++turn) {
        rc = wl_session_step(session);
        if (rc == EAGAIN)
            CHECK(wl_evaluation_control_active_attempt_id(control) == id);
    }
    return rc;
}

static uint32_t controlled_batch_join_scan_checkpoints;

static void
controlled_batch_join_checkpoint(wl_evaluation_control_t *control,
    unsigned phase, uint64_t progress)
{
    (void)progress;
    /* Ordinary JOIN phase 17 fires after a candidate pair is selected. */
    if (phase == 17) {
        ++controlled_batch_join_scan_checkpoints;
        wl_evaluation_control_request_cancel(control);
    }
}

static void
controlled_batch_pipeline_checkpoint(wl_evaluation_control_t *control,
    unsigned phase, uint64_t generation, uint32_t extent, uint64_t work)
{
    /* A rejected tail may append no sink rows. Its completed candidate batch
     * still reaches the original-attempt precommit check. */
    if (phase == WL_COLUMNAR_JOIN_PIPELINE_TEST_BEFORE_ACK) {
        CHECK(generation && !extent && work);
        ++controlled_batch_join_scan_checkpoints;
        wl_evaluation_control_request_cancel(control);
    }
}

static void
test_controlled_batch_delta_selectors(void)
{
    static const char source[] =
        ".decl a(k:int64,x:int64)\n"
        ".decl b(k:int64,y:int64)\n"
        ".decl output(k:int64,x:int64,k2:int64,y:int64)\n"
        "output(k,x,k,y) :- a(k,x), b(k,y), x < y.\n";
    const int64_t left_rows[] = {1, 1, 1, 2};
    const int64_t right_rows[] = {1, 3, 1, 4};
    const int64_t left_delta_equal[] = {7, 70, 8, 80};
    const int64_t left_delta_larger[] = {7, 70, 8, 80, 9, 90};
    const int64_t left_delta_smaller[] = {7, 70};
    const int64_t right_delta_equal[] = {7, 70, 8, 80};
    const int64_t right_delta_larger[] = {7, 70, 8, 80, 9, 90};
    const int64_t right_delta_smaller[] = {7, 70};
    struct selector_case {
        controlled_batch_delta_t left, right;
        wl_delta_mode_t left_mode, right_mode;
        bool reject;
    } cases[] = {
        {{false, 0}, {false, 0}, WL_DELTA_AUTO, WL_DELTA_AUTO, false},
        {{true, 0}, {true, 0}, WL_DELTA_AUTO, WL_DELTA_AUTO, false},
        {{true, 2}, {false, 0}, WL_DELTA_AUTO, WL_DELTA_AUTO, false},
        {{true, 3}, {false, 0}, WL_DELTA_AUTO, WL_DELTA_AUTO, false},
        {{false, 0}, {true, 2}, WL_DELTA_AUTO, WL_DELTA_AUTO, false},
        {{false, 0}, {true, 3}, WL_DELTA_AUTO, WL_DELTA_AUTO, false},
        {{true, 1}, {false, 0}, WL_DELTA_AUTO, WL_DELTA_AUTO, false},
        {{false, 0}, {true, 1}, WL_DELTA_AUTO, WL_DELTA_AUTO, false},
        {{true, 1}, {true, 1}, WL_DELTA_FORCE_FULL,
         WL_DELTA_FORCE_FULL, false},
        {{false, 0}, {false, 0}, WL_DELTA_FORCE_DELTA,
         WL_DELTA_AUTO, false},
        {{false, 0}, {false, 0}, WL_DELTA_FORCE_EMPTY,
         WL_DELTA_AUTO, false},
        {{false, 0}, {false, 0}, WL_DELTA_FORCE_EMPTY_AFTER_SEED,
         WL_DELTA_AUTO, false},
        {{false, 0}, {false, 0}, (wl_delta_mode_t)99,
         WL_DELTA_AUTO, true},
        {{false, 0}, {false, 0}, WL_DELTA_AUTO,
         WL_DELTA_AUTO, false},
        {{false, 0}, {false, 0}, WL_DELTA_AUTO,
         WL_DELTA_AUTO, true},
        {{false, 0}, {false, 0}, WL_DELTA_AUTO,
         WL_DELTA_AUTO, false},
        {{true, 2}, {true, 3}, WL_DELTA_AUTO, WL_DELTA_AUTO, false},
        {{false, 0}, {false, 0}, WL_DELTA_AUTO,
         WL_DELTA_FORCE_DELTA, false},
        {{false, 0}, {false, 0}, WL_DELTA_AUTO,
         WL_DELTA_FORCE_EMPTY, true},
        {{false, 0}, {false, 0}, WL_DELTA_AUTO,
         WL_DELTA_FORCE_EMPTY_AFTER_SEED, true},
        {{false, 0}, {false, 0}, WL_DELTA_AUTO,
         (wl_delta_mode_t)99, true}
    };

    for (unsigned ci = 0; ci < sizeof(cases) / sizeof(cases[0]); ++ci) {
        wirelog_error_t error;
        wirelog_program_t *program = wirelog_parse_string(source, &error);
        CHECK(program);
        wl_plan_t *plan = NULL;
        CHECK(!wl_plan_from_program(program, &plan));
        const wl_plan_relation_t *output_const = NULL;
        for (uint32_t si = 0; si < plan->stratum_count; ++si)
            for (uint32_t ri = 0; ri < plan->strata[si].relation_count; ++ri)
                if (!strcmp(plan->strata[si].relations[ri].name, "output"))
                    output_const = &plan->strata[si].relations[ri];
        wl_plan_relation_t *output = (wl_plan_relation_t *)output_const;
        CHECK(output && output->op_count == 5);
        wl_plan_op_t *mutable_ops = (wl_plan_op_t *)output->ops;
        mutable_ops[0].delta_mode = cases[ci].left_mode;
        mutable_ops[1].delta_mode = cases[ci].right_mode;
        if (ci == 14) output->op_count = 4;

        wl_evaluation_control_t *control = NULL;
        uint64_t limit = UINT64_C(1000000);
        CHECK(!wl_evaluation_control_create(limit, &control));
        wl_session_options_t options;
        wl_session_options_init(&options);
        options.evaluation_control = control;
        wl_session_t *base = NULL;
        CHECK(!wl_session_create_with_options(wl_backend_columnar(), plan, 1,
            &options, &base));
        wl_col_session_t *session = (wl_col_session_t *)base;
        session->join_batch_bytes = 224;
        if (ci == 13) session->join_batch_strict = true;
        const int64_t *left_delta_rows = cases[ci].left.rows == 1
            ? left_delta_smaller : cases[ci].left.rows == 2
            ? left_delta_equal : left_delta_larger;
        const int64_t *right_delta_rows = cases[ci].right.rows == 1
            ? right_delta_smaller : cases[ci].right.rows == 2
            ? right_delta_equal : right_delta_larger;
        const int64_t no_output_left[] = {1, 4, 1, 5};
        const int64_t no_output_right[] = {1, 3, 1, 3};
        const int64_t *selected_left = ci == 15
            ? no_output_left : left_rows;
        const int64_t *selected_right = ci == 15
            ? no_output_right : right_rows;
        CHECK(!wl_session_insert(base, "a", selected_left, 2, 2));
        CHECK(!wl_session_insert(base, "b", selected_right, 2, 2));
        const col_rel_t *left_full = session_find_rel(session, "a");
        const col_rel_t *right_full = session_find_rel(session, "b");
        CHECK(left_full && right_full);
        if (cases[ci].left.present)
            controlled_batch_add_delta(session, "$d$a", left_full,
                left_delta_rows, cases[ci].left.rows);
        if (cases[ci].right.present)
            controlled_batch_add_delta(session, "$d$b", right_full,
                right_delta_rows, cases[ci].right.rows);

        if (ci == 15) {
            controlled_batch_join_scan_checkpoints = 0;
            wl_columnar_join_test_attempt_checkpoint =
                controlled_batch_join_checkpoint;
            wl_columnar_join_pipeline_test_numeric_checkpoint =
                controlled_batch_pipeline_checkpoint;
        }
        uint32_t cleanup_count = session->cleanup_active_count;
        uint64_t cleanup_bytes = session->cleanup_reserved_bytes;
        CHECK(!session->cleanup_active && !session->cleanup_pending
            && !session->cleanup_pending_count && !cleanup_count
            && !cleanup_bytes);
        int rc = ci == 15
            ? controlled_batch_run_to_terminal(base, control)
            : controlled_session_until_attempt(base, control);
        if (ci == 15) {
            wl_columnar_join_test_attempt_checkpoint = NULL;
            wl_columnar_join_pipeline_test_numeric_checkpoint = NULL;
        }
        if (cases[ci].reject) {
            CHECK(rc == ENOTSUP);
            CHECK(!wl_evaluation_control_active_attempt_id(control)
                && !session->cleanup_active
                && !session_find_rel(session, "output")
                && !session->controlled_materialized_batch_published_count);
        } else {
            if (ci == 15) {
                CHECK(rc == WL_EVALUATION_CONTROL_CANCELLED
                    && controlled_batch_join_scan_checkpoints > 0);
                CHECK(!session_find_rel(session, "output")
                    && !session->controlled_materialized_batch_published_count
                    && !wl_evaluation_control_active_attempt_id(control));
                wl_evaluation_control_report_t cancelled_report;
                CHECK(!wl_evaluation_control_report(control,
                    &cancelled_report)
                    && cancelled_report.result
                    == WL_EVALUATION_CONTROL_CANCELLED);
                CHECK(!wl_evaluation_control_reset(control));
                CHECK(!wl_evaluation_control_configure(control,
                    UINT64_C(1000000)));
                rc = controlled_session_until_attempt(base, control);
            }
            uint64_t id = wl_evaluation_control_active_attempt_id(control);
            CHECK(rc == 0 || (rc == EAGAIN && id));
            if (!rc) {
                CHECK(!session->cleanup_active && !session->cleanup_pending
                    && !session->cleanup_pending_count
                    && session->cleanup_active_count == cleanup_count
                    && session->cleanup_reserved_bytes == cleanup_bytes);
            } else if (session->cleanup_active) {
                wl_columnar_eval_serial_framed_view_t view;
                CHECK(session->cleanup_active_count == 1
                    && !session->cleanup_pending
                    && !session->cleanup_pending_count
                    && !wl_columnar_eval_stack_framed_inspect(
                        session->cleanup_active, session, &view));
                CHECK(view.session == session && view.control == control
                    && view.attempt_id == id && view.plan == output
                    && view.operation_identity
                    && view.cleanup_receipt_key.session_generation
                    && view.cleanup_receipt_key.receipt_id
                    && view.cleanup_receipt_key.plan_epoch
                    && view.cleanup_receipt_key.operation_attempt_id == id
                    && view.cleanup_receipt_key.operation_id
                    == view.operation_identity);
            }
            bool done = rc == 0;
            for (unsigned turn = 0; turn < 10000; ++turn) {
                rc = wl_session_step(base);
                if (rc == EAGAIN) {
                    CHECK(wl_evaluation_control_active_attempt_id(control)
                        == id);
                    if (session->cleanup_active) {
                        wl_columnar_eval_serial_framed_view_t view;
                        CHECK(session->cleanup_active_count == 1
                            && !session->cleanup_pending
                            && !session->cleanup_pending_count
                            && !wl_columnar_eval_stack_framed_inspect(
                                session->cleanup_active, session, &view));
                        CHECK(view.session == session && view.control == control
                            && view.attempt_id == id && view.plan == output
                            && view.operation_identity
                            && view.cleanup_receipt_key.session_generation
                            && view.cleanup_receipt_key.receipt_id
                            && view.cleanup_receipt_key.plan_epoch
                            && view.cleanup_receipt_key.operation_attempt_id ==
                            id
                            && view.cleanup_receipt_key.operation_id
                            == view.operation_identity);
                    }
                    continue;
                }
                CHECK(!rc);
                done = true;
                break;
            }
            CHECK(done && !wl_evaluation_control_active_attempt_id(control)
                && !session->cleanup_active && !session->cleanup_pending
                && !session->cleanup_pending_count
                && session->cleanup_active_count == cleanup_count
                && session->cleanup_reserved_bytes == cleanup_bytes);
            const col_rel_t *result = session_find_rel(session, "output");
            /* Full inputs produce the four key-1 combinations. Equal/larger
             * delta contents are
             * deliberately disjoint so accidental delta selection differs. */
            bool empty = ci == 6 || ci == 7 || ci == 10 || ci == 15;
            CHECK(result && result->nrows == (empty ? 0u : 4u)
                && result->ncols == 4);
            if (!empty) CHECK(result->columns[1][0] == 1
                    && result->columns[3][0] == 3
                    && result->columns[1][1] == 1 && result->columns[3][1] == 4
                    && result->columns[1][2] == 2 && result->columns[3][2] == 3
                    && result->columns[1][3] == 2 &&
                    result->columns[3][3] == 4);
            CHECK(session->controlled_materialized_batch_published_count
                == 1);
        }
        CHECK(!wl_session_try_destroy(&base) && !base);
        wl_evaluation_control_release(control);
        wl_plan_free(plan);
        wirelog_program_free(program);
    }
}

static void
test_controlled_batch_child_domain_rejection(void)
{
    static const char source[] =
        ".decl a(k:int64,x:int64)\n"
        ".decl b(k:int64,y:int64)\n"
        ".decl output(k:int64,x:int64,k2:int64,y:int64)\n"
        "output(k,x,k,y) :- a(k,x), b(k,y), x < y.\n";
    const int64_t matching_left[] = {1, 1, 1, 2};
    const int64_t matching_right[] = {1, 3, 1, 4};
    const int64_t empty_left[] = {1, 1};
    const int64_t empty_right[] = {2, 3};

    for (unsigned child = 0; child < 2; ++child)
        for (unsigned empty = 0; empty < 2; ++empty) {
            wirelog_error_t error;
            wirelog_program_t *program = wirelog_parse_string(source, &error);
            CHECK(program);
            wl_plan_t *plan = NULL;
            CHECK(!wl_plan_from_program(program, &plan));
            wl_plan_relation_t *output = NULL;
            for (uint32_t si = 0; si < plan->stratum_count; ++si)
                for (uint32_t ri = 0;
                    ri < plan->strata[si].relation_count; ++ri)
                    if (!strcmp(plan->strata[si].relations[ri].name,
                        "output"))
                        output = (wl_plan_relation_t *)&plan->strata[si].
                            relations[ri];
            CHECK(output && output->op_count == 5);
            wl_plan_op_t *ops = (wl_plan_op_t *)output->ops;
            uint8_t *byte = child == 0 ? ops[2].filter_expr.data
                : ops[3].map_exprs && ops[3].map_expr_count
                ? ops[3].map_exprs[0].data : NULL;
            CHECK(byte && (child == 0 ? ops[2].filter_expr.size
                : ops[3].map_exprs[0].size));
            uint8_t original = byte[0];
            byte[0] = UINT8_C(0xff);

            wl_evaluation_control_t *control = NULL;
            CHECK(!wl_evaluation_control_create(UINT64_C(1000000),
                &control));
            wl_session_options_t options;
            wl_session_options_init(&options);
            options.evaluation_control = control;
            wl_session_t *base = NULL;
            CHECK(!wl_session_create_with_options(wl_backend_columnar(),
                plan, 1, &options, &base));
            wl_col_session_t *session = (wl_col_session_t *)base;
            session->join_batch_bytes = 224;
            CHECK(!wl_session_insert(base, "a", empty
                ? empty_left : matching_left, empty ? 1 : 2, 2));
            CHECK(!wl_session_insert(base, "b", empty
                ? empty_right : matching_right, empty ? 1 : 2, 2));

            CHECK(controlled_batch_run_to_terminal(base, control)
                == ENOTSUP);
            CHECK(!wl_evaluation_control_active_attempt_id(control)
                && !session->cleanup_active && !session->cleanup_pending
                && !session->cleanup_active_count
                && !session->cleanup_reserved_bytes
                && !session_find_rel(session, "output")
                && !session->controlled_materialized_batch_published_count);
            CHECK(session_find_rel(session, "a")->nrows == (empty ? 1u : 2u)
                && session_find_rel(session, "b")->nrows == (empty ? 1u : 2u));

            byte[0] = original;
            CHECK(!wl_evaluation_control_reset(control));
            CHECK(!wl_evaluation_control_configure(control,
                UINT64_C(1000000)));
            CHECK(!controlled_batch_run_to_terminal(base, control));
            const col_rel_t *result = session_find_rel(session, "output");
            CHECK(result && result->ncols == 4
                && result->nrows == (empty ? 0u : 4u)
                && session->controlled_materialized_batch_published_count
                == 1);
            CHECK(!wl_session_try_destroy(&base) && !base);
            wl_evaluation_control_release(control);
            wl_plan_free(plan);
            wirelog_program_free(program);
        }
}

static void
test_controlled_session_step_prefix_resume(void)
{
    static const char source[] =
        ".decl input(x:int64)\n"
        ".decl left(x:int64)\n"
        ".decl right(x:int64)\n"
        "left(x) :- input(x).\n"
        "right(x) :- input(x).\n";
    const int64_t rows[] = {9, 2, 6};
    wirelog_error_t error;
    wirelog_program_t *program = wirelog_parse_string(source, &error);
    CHECK(program);
    wl_plan_t *plan = NULL;
    CHECK(!wl_plan_from_program(program, &plan));
    wl_evaluation_control_t *control = NULL;
    CHECK(!wl_evaluation_control_create(2000000, &control));
    wl_session_options_t options;
    wl_session_options_init(&options);
    options.evaluation_control = control;
    wl_session_t *session = NULL;
    CHECK(!wl_session_create_with_options(wl_backend_columnar(), plan, 1,
        &options, &session));
    CHECK(!wl_session_insert(session, "input", rows, 3, 1));

    wl_columnar_session_test_preflight_quantum = 7;
    wl_columnar_session_test_exhaust_after_relation = 1;
    int rc = controlled_session_until_attempt(session, control);
    uint64_t operation_id = wl_evaluation_control_active_attempt_id(control);
    CHECK(rc == EAGAIN && operation_id);
    unsigned yields = 0;
    for (unsigned turn = 0; turn < 10000; ++turn) {
        rc = wl_session_step(session);
        if (rc == EAGAIN) {
            CHECK(wl_evaluation_control_active_attempt_id(control)
                == operation_id);
            yields++;
            continue;
        }
        break;
    }
    CHECK(rc == WL_EVALUATION_CONTROL_WORK_LIMIT && yields > 1);
    wl_columnar_session_test_exhaust_after_relation = 0;
    wl_columnar_session_test_preflight_state_t stopped_state;
    CHECK(!wl_columnar_session_test_preflight_snapshot(session,
        &stopped_state));
    CHECK(stopped_state.cursor_advance_pending);
    wl_columnar_session_test_preflight_quantum = 64;
    CHECK(!wl_evaluation_control_active_attempt_id(control));
    const col_rel_t *left = session_find_rel((wl_col_session_t *)session,
            "left");
    const col_rel_t *right = session_find_rel((wl_col_session_t *)session,
            "right");
    CHECK((left != NULL) != (right != NULL));
    const col_rel_t *prefix = left ? left : right;
    CHECK(prefix && prefix->nrows == 3);
    CHECK(prefix->columns[0][0] == 2 && prefix->columns[0][1] == 6
        && prefix->columns[0][2] == 9);

    CHECK(wl_session_insert(session, "input", rows, 1, 1) == EBUSY);
    CHECK(wl_session_snapshot(session, NULL, NULL) == EBUSY);
    CHECK(!wl_evaluation_control_reset(control));
    CHECK(!wl_evaluation_control_configure(control, 0));
    CHECK(!observed_multi_step(session));

    left = session_find_rel((wl_col_session_t *)session, "left");
    right = session_find_rel((wl_col_session_t *)session, "right");
    CHECK(left && right && left->nrows == 3 && right->nrows == 3);
    CHECK(prefix->nrows == 3 && prefix->columns[0][0] == 2
        && prefix->columns[0][1] == 6 && prefix->columns[0][2] == 9);
    CHECK(left->columns[0][0] == 2 && left->columns[0][1] == 6
        && left->columns[0][2] == 9);
    CHECK(right->columns[0][0] == 2 && right->columns[0][1] == 6
        && right->columns[0][2] == 9);
    CHECK(!wl_session_insert(session, "input", rows, 1, 1));

    CHECK(!wl_session_try_destroy(&session) && !session);
    wl_evaluation_control_release(control);
    wl_plan_free(plan);
    wirelog_program_free(program);
}

static void
test_controlled_session_step_destroy_refusal(void)
{
    static const char source[] =
        ".decl input(x:int64)\n"
        ".decl output(x:int64)\n"
        "output(x) :- input(x).\n";
    wirelog_error_t error;
    wirelog_program_t *program = wirelog_parse_string(source, &error);
    CHECK(program);
    wl_plan_t *plan = NULL;
    CHECK(!wl_plan_from_program(program, &plan));
    wl_evaluation_control_t *control = NULL;
    CHECK(!wl_evaluation_control_create(0, &control));
    wl_session_options_t options;
    wl_session_options_init(&options);
    options.evaluation_control = control;
    wl_session_t *session = NULL;
    CHECK(!wl_session_create_with_options(wl_backend_columnar(), plan, 1,
        &options, &session));
    const int64_t input_rows[] = {3, 7, 11};
    CHECK(!wl_session_insert(session, "input", input_rows, 3, 1));

    wl_columnar_session_test_fail_framed_funding_before_stop = 1;
    CHECK(controlled_session_until_attempt(session, control) == EAGAIN);
    uint64_t attempt_id = wl_evaluation_control_active_attempt_id(control);
    CHECK(attempt_id != 0);
    wl_session_t *same_session = session;
    CHECK(wl_session_try_destroy(&session) == EBUSY
        && session == same_session
        && wl_evaluation_control_active_attempt_id(control) == attempt_id);
    CHECK(controlled_recursive_run(session, control) == 0);
    CHECK(!wl_evaluation_control_active_attempt_id(control));
    CHECK(!wl_session_try_destroy(&session) && !session);
    wl_evaluation_control_report_t report;
    CHECK(!wl_evaluation_control_report(control, &report));
    CHECK(report.attempt_id == attempt_id && report.result == 0);

    wl_evaluation_control_release(control);
    wl_plan_free(plan);
    wirelog_program_free(program);
}

#if !defined(_WIN32)
static void
test_controlled_session_step_void_destroy_precondition(void)
{
    pid_t child = fork();
    CHECK(child >= 0);
    if (child == 0) {
        static const char source[] =
            ".decl input(x:int64)\n"
            ".decl output(x:int64)\n"
            "output(x) :- input(x).\n";
        wirelog_error_t error;
        wirelog_program_t *program = wirelog_parse_string(source, &error);
        if (!program) _exit(3);
        wl_plan_t *plan = NULL;
        if (wl_plan_from_program(program, &plan) != 0) _exit(4);
        wl_evaluation_control_t *control = NULL;
        if (wl_evaluation_control_create(100000, &control) != 0) _exit(5);
        wl_session_options_t options;
        wl_session_options_init(&options);
        options.evaluation_control = control;
        wl_session_t *session = NULL;
        if (wl_session_create_with_options(wl_backend_columnar(), plan, 1,
            &options, &session) != 0)
            _exit(6);
        wl_columnar_session_test_fail_framed_funding_before_stop = 1;
        if (controlled_session_until_attempt(session, control) != EAGAIN
            || !wl_evaluation_control_active_attempt_id(control)) _exit(7);
        wl_session_destroy(session);
        _exit(8);
    }
    int status = 0;
    CHECK(waitpid(child, &status, 0) == child);
    CHECK(WIFSIGNALED(status) && WTERMSIG(status) == SIGABRT);
}
#endif

static void
test_controlled_session_snapshot_publication(void)
{
    static const char source[] =
        ".decl input(x:int64)\n"
        ".decl output(x:int64)\n"
        "output(x) :- input(x).\n";
    const int64_t rows[] = {7, 3, 11};
    wirelog_error_t error;
    wirelog_program_t *program = wirelog_parse_string(source, &error);
    CHECK(program);
    wl_plan_t *plan = NULL;
    CHECK(!wl_plan_from_program(program, &plan));

    wl_session_t *reference = NULL;
    CHECK(!wl_session_create(wl_backend_columnar(), plan, 1, &reference));
    CHECK(!wl_session_insert(reference, "input", rows, 3, 1));
    CHECK(!wl_session_step(reference));
    snapshot_capture_t expected = {0};
    CHECK(!wl_session_snapshot(reference, capture_snapshot_tuple, &expected));

    wl_evaluation_control_t *control = NULL;
    CHECK(!wl_evaluation_control_create(0, &control));
    wl_session_options_t options;
    wl_session_options_init(&options);
    options.evaluation_control = control;
    wl_session_t *session = NULL;
    CHECK(!wl_session_create_with_options(wl_backend_columnar(), plan, 1,
        &options, &session));
    CHECK(!wl_session_insert(session, "input", rows, 3, 1));
    CHECK(!observed_multi_step(session));

    wl_evaluation_control_report_t step_report, report;
    CHECK(!wl_evaluation_control_report(control, &step_report));
    CHECK(wl_session_snapshot(session, NULL, NULL) == EINVAL);
    CHECK(!wl_evaluation_control_report(control, &report));
    CHECK(report.attempt_id == step_report.attempt_id
        && report.result == step_report.result
        && !wl_evaluation_control_active_attempt_id(control));

    snapshot_capture_t actual = {0};
    wl_evaluation_control_request_cancel(control);
    CHECK(wl_session_snapshot(session, capture_snapshot_tuple, &actual)
        == WL_EVALUATION_CONTROL_CANCELLED);
    CHECK(actual.count == 0
        && !wl_evaluation_control_active_attempt_id(control));
    CHECK(!wl_evaluation_control_report(control, &report));
    CHECK(report.result == WL_EVALUATION_CONTROL_CANCELLED
        && report.stop_reason == WL_EVALUATION_CONTROL_CANCELLED
        && report.consumed == 0);
    CHECK(!wl_evaluation_control_reset(control));

    actual = (snapshot_capture_t){.cancel_control = control,
                                  .cancel_on_first = true};
    CHECK(!wl_session_snapshot(session, capture_snapshot_tuple, &actual));
    check_snapshot_equal(&actual, &expected);
    CHECK(!wl_evaluation_control_report(control, &report)
        && report.result == 0
        && report.stop_reason == WL_EVALUATION_CONTROL_NONE
        && report.consumed > 0);

    actual = (snapshot_capture_t){0};
    CHECK(wl_session_snapshot(session, capture_snapshot_tuple, &actual)
        == WL_EVALUATION_CONTROL_CANCELLED);
    CHECK(actual.count == 0);
    CHECK(!wl_evaluation_control_report(control, &report)
        && report.stop_reason == WL_EVALUATION_CONTROL_CANCELLED);
    CHECK(!wl_evaluation_control_reset(control));

    actual = (snapshot_capture_t){0};
    CHECK(!wl_session_snapshot(session, capture_snapshot_tuple, &actual));
    check_snapshot_equal(&actual, &expected);
    CHECK(!wl_session_insert(session, "input", rows, 1, 1));

    CHECK(!wl_session_try_destroy(&session) && !session);
    wl_evaluation_control_release(control);
    wl_session_destroy(reference);
    wl_plan_free(plan);
    wirelog_program_free(program);
}

extern void (*wl_columnar_session_test_snapshot_checkpoint)(
    wl_evaluation_control_t *, unsigned, size_t);
extern int wl_columnar_session_test_snapshot_allocation;
static unsigned snapshot_stop_phase;
static unsigned snapshot_checkpoint_hits;

static void
snapshot_prepare_checkpoint(wl_evaluation_control_t *control,
    unsigned phase, size_t index)
{
    if (phase == snapshot_stop_phase && (phase != 2 || index == 2)
        && (phase != 4 || index == 16)) {
        ++snapshot_checkpoint_hits;
        wl_evaluation_control_request_cancel(control);
    }
}

typedef struct {
    size_t rows;
    uint64_t hash;
} snapshot_wide_capture_t;

static void
snapshot_wide_capture(const char *name, const int64_t *row,
    uint32_t width, void *data)
{
    snapshot_wide_capture_t *capture = data;
    CHECK(name && row && width == 4);
    for (const unsigned char *p = (const unsigned char *)name; *p; ++p)
        capture->hash = capture->hash * 31 + *p;
    for (uint32_t i = 0; i < width; ++i)
        capture->hash = capture->hash * 31 + (uint64_t)row[i];
    ++capture->rows;
}

static void
test_controlled_snapshot_preparation(void)
{
    static const char source[] =
        ".decl input(a:int64,b:int64,c:int64,d:int64)\n"
        ".decl first_snapshot_result_with_a_long_common_prefix(a:int64,b:int64,c:int64,d:int64)\n"
        ".decl second_snapshot_result_with_a_long_common_prefix(a:int64,b:int64,c:int64,d:int64)\n"
        "first_snapshot_result_with_a_long_common_prefix(a,b,c,d) :- input(a,b,c,d).\n"
        "second_snapshot_result_with_a_long_common_prefix(a,b,c,d) :- input(a,b,c,d).\n";
    wirelog_error_t error;
    wirelog_program_t *program = wirelog_parse_string(source, &error);
    CHECK(program);
    wl_plan_t *plan = NULL;
    CHECK(!wl_plan_from_program(program, &plan));
    int64_t rows[128 * 4];
    for (size_t i = 0; i < sizeof(rows) / sizeof(rows[0]); ++i)
        rows[i] = (int64_t)i;
    wl_session_t *reference = NULL;
    CHECK(!wl_session_create(wl_backend_columnar(), plan, 1, &reference));
    CHECK(!wl_session_insert(reference, "input", rows, 128, 4));
    CHECK(!wl_session_step(reference));
    snapshot_wide_capture_t expected = {0};
    CHECK(!wl_session_snapshot(reference, snapshot_wide_capture, &expected));
    CHECK(expected.rows == 256);
    wl_evaluation_control_t *control = NULL;
    CHECK(!wl_evaluation_control_create(0, &control));
    wl_columnar_memory_resolution_t resolution = {
        .budget_bytes = UINT64_C(64) << 20,
            .usable_bytes = UINT64_C(64) << 20,
            .mode = WL_COLUMNAR_MEMORY_MODE_ENFORCING,
            .source = WL_COLUMNAR_MEMORY_SOURCE_ENV,
            .status = WL_COLUMNAR_MEMORY_OK
    };
    wl_columnar_memory_governor_ref_t *governor =
        wl_columnar_memory_governor_ref_create(&resolution);
    CHECK(governor);
    wl_session_options_t options;
    wl_session_options_init(&options);
    options.evaluation_control = control;
    options.memory_governor = governor;
    wl_session_t *session = NULL;
    CHECK(!wl_session_create_with_options(wl_backend_columnar(), plan, 1,
        &options, &session));
    CHECK(!wl_session_insert(session, "input", rows, 128, 4));
    CHECK(!controlled_recursive_run(session, control));
    wl_col_session_t *col = (wl_col_session_t *)session;
    wl_columnar_memory_governor_t *g =
        wl_columnar_memory_governor_ref_get(governor);
    uint64_t reserved = wl_columnar_memory_reserved(g);
    col_rel_t **registry = col->rels;
    uint32_t count = col->nrels;
    for (unsigned mode = 0; mode < 10; ++mode) {
        CHECK(!wl_evaluation_control_reset(control));
        /* Bootstrap256 + stratum1 + first plan entry1. */
        CHECK(!wl_evaluation_control_configure(control,
            mode < 2 ? 257 + mode : 0));
        snapshot_stop_phase = mode < 2 ? 1 : mode == 2 ? 2 : mode ==
            3 ? 3 : mode == 8 ? 4 : mode == 9 ? 5 : 0;
        snapshot_checkpoint_hits = 0;
        wl_columnar_session_test_snapshot_checkpoint =
            snapshot_prepare_checkpoint;
        wl_columnar_session_test_snapshot_allocation =
            mode == 4 ? 0 : mode == 5 ? 1 : -1;
        wl_columnar_source_access_writer_t writer = {0};
        if (mode == 6) {
            col_rel_t *first = session_find_rel(col,
                    plan->strata[0].relations[0].name);
            CHECK(first && !col_rel_source_writer_acquire(first, &writer));
        }
        wl_columnar_memory_reservation_t pressure;
        wl_columnar_memory_reservation_init(&pressure);
        if (mode == 7)
            CHECK(wl_columnar_memory_reserve_checked(g,
                g->budget_bytes - reserved, &pressure)
                == WL_COLUMNAR_MEMORY_ADMISSION_OK);
        snapshot_wide_capture_t actual = {0};
        int rc = wl_session_snapshot(session, snapshot_wide_capture, &actual);
        CHECK(rc == (mode == 0 ? WL_EVALUATION_CONTROL_WORK_LIMIT
            : mode < 4 ? WL_EVALUATION_CONTROL_CANCELLED
            : mode < 6 ? ENOMEM : mode == 6 ? EBUSY : mode == 7 ? ENOSPC
            : WL_EVALUATION_CONTROL_CANCELLED));
        CHECK(!actual.rows && !actual.hash && col->rels == registry
            && col->nrels == count && !col->cleanup_pending
            && !wl_evaluation_control_active_attempt_id(control));
        wl_evaluation_control_report_t report;
        CHECK(!wl_evaluation_control_report(control, &report)
            && report.result == rc && !report.cleanup_status);
        if (mode < 2)
            CHECK(report.consumed == 257 + mode
                && snapshot_checkpoint_hits == mode);
        if (mode == 2 || mode == 3 || mode >= 8)
            CHECK(snapshot_checkpoint_hits == 1);
        if (mode ==
            6) CHECK(!wl_columnar_source_access_writer_release(&writer));
        if (mode == 7) CHECK(wl_columnar_memory_rollback(&pressure));
        CHECK(wl_columnar_memory_reserved(g) == reserved);
        wl_columnar_session_test_snapshot_checkpoint = NULL;
        wl_columnar_session_test_snapshot_allocation = -1;
        CHECK(!wl_evaluation_control_reset(control));
        CHECK(!wl_evaluation_control_configure(control, 0));
        CHECK(!wl_session_snapshot(session, snapshot_wide_capture, &actual));
        CHECK(actual.rows == expected.rows && actual.hash == expected.hash
            && wl_columnar_memory_reserved(g) == reserved);
        for (uint32_t i = 0; i < col->nrels; ++i) {
            if (!col->rels[i]) continue;
            wl_columnar_source_access_writer_t check = {0};
            CHECK(!col_rel_source_writer_acquire(col->rels[i], &check));
            CHECK(!wl_columnar_source_access_writer_release(&check));
        }
    }
    /* Internal immutable projection fixture: compare duplicate entries,
     * missing names and an empty stratum with the raw cached emitter. The
     * projection is restored before destroying the original owned plan. */
    const wl_plan_stratum_t *saved_strata = plan->strata;
    uint32_t saved_count = plan->stratum_count;
    wl_plan_relation_t projected_relations[4];
    projected_relations[0] = saved_strata[0].relations[0];
    projected_relations[1] = projected_relations[0];
    projected_relations[2] = projected_relations[0];
    projected_relations[2].name = "absent_snapshot_relation";
    projected_relations[3] = projected_relations[0];
    wl_plan_stratum_t projection[2] = {0};
    projection[0].relation_count = 4;
    projection[0].relations = projected_relations;
    plan->strata = projection;
    plan->stratum_count = 2;
    snapshot_wide_capture_t projected_expected = {0}, projected_actual = {0};
    CHECK(!wl_session_snapshot(reference, snapshot_wide_capture,
        &projected_expected));
    CHECK(!wl_session_snapshot(session, snapshot_wide_capture,
        &projected_actual));
    CHECK(projected_expected.rows == 384
        && projected_actual.rows == projected_expected.rows
        && projected_actual.hash == projected_expected.hash);
    /* Exercise the staging allocator's optional-governor branch separately
     * from the still-owned relation storage credits. */
    col->memory_governor = NULL;
    projected_actual = (snapshot_wide_capture_t){0};
    CHECK(!wl_session_snapshot(session, snapshot_wide_capture,
        &projected_actual));
    col->memory_governor = governor;
    CHECK(projected_actual.rows == projected_expected.rows
        && projected_actual.hash == projected_expected.hash
        && wl_columnar_memory_reserved(g) == reserved);
    plan->stratum_count = 0;
    projected_actual = (snapshot_wide_capture_t){0};
    CHECK(!wl_session_snapshot(session, snapshot_wide_capture,
        &projected_actual) && !projected_actual.rows);
    plan->strata = saved_strata;
    plan->stratum_count = saved_count;
    CHECK(!wl_session_try_destroy(&session) && !session);
    CHECK(!wl_columnar_memory_reserved(g));
    wl_columnar_memory_governor_ref_release(governor);
    wl_evaluation_control_release(control);
    wl_session_destroy(reference);
    wl_plan_free(plan);
    wirelog_program_free(program);
}

/* Host admission evidence for foreign state and unsupported operators.
* Real LFTJ session admission is qualified in evaluation_lftj_hosts. */
static void
test_controlled_session_admission_matrix(void)
{
    static const char source[] =
        ".decl input(x:int64)\n"
        ".decl output(x:int64)\n"
        "output(x) :- input(x).\n";
    enum {
        ITERATION, RETRACTION, RIGHT_RETRACTION, DIFFERENTIAL,
        STRICT_BATCH, OTHER_BATCH_SHAPE, EXCHANGE, K_FUSION, CASES
    };
    for (unsigned mode = 0; mode < CASES; ++mode) {
        wirelog_error_t error;
        wirelog_program_t *program = wirelog_parse_string(source, &error);
        CHECK(program);
        wl_plan_t *plan = NULL;
        CHECK(!wl_plan_from_program(program, &plan));
        CHECK(plan->stratum_count == 1
            && plan->strata[0].relation_count == 1);
        wl_plan_op_t *ops = (wl_plan_op_t *)plan->strata[0].relations[0].ops;
        CHECK(plan->strata[0].relations[0].op_count == 3
            && ops[0].op == WL_PLAN_OP_VARIABLE);
        wl_evaluation_control_t *control = NULL;
        CHECK(!wl_evaluation_control_create(0, &control));
        wl_session_options_t options;
        wl_session_options_init(&options);
        options.evaluation_control = control;
        wl_session_t *base = NULL;
        CHECK(!wl_session_create_with_options(wl_backend_columnar(), plan, 1,
            &options, &base));
        wl_col_session_t *session = (wl_col_session_t *)base;
        const int64_t rows[] = {7, 3, 11};
        CHECK(!wl_session_insert(base, "input", rows, 3, 1));
        col_rel_t *input = session_find_rel(session, "input");
        col_relation_snapshot_t before = wl_columnar_relation_snapshot(input);
        uint32_t registered = session->nrels;
        snapshot_capture_t capture = {0};
        CHECK(wl_session_snapshot(base, NULL, NULL) == EINVAL);
        CHECK(!capture.count);
        wl_evaluation_control_report_t report;
        CHECK(wl_evaluation_control_report(control, &report) == ENOENT);

        switch (mode) {
        case ITERATION: session->current_iteration = 1; break;
        case RETRACTION: session->retraction_seeded = true; break;
        case RIGHT_RETRACTION: session->retraction_right_pass = true; break;
        case DIFFERENTIAL: session->diff_operators_active = true; break;
        case STRICT_BATCH:
            session->join_batch_bytes = 224;
            session->join_batch_strict = true;
            break;
        case OTHER_BATCH_SHAPE: session->join_batch_bytes = 224; break;
        case EXCHANGE: ops[0].op = WL_PLAN_OP_EXCHANGE; break;
        case K_FUSION: ops[0].op = WL_PLAN_OP_K_FUSION; break;
        default: CHECK(false);
        }
        controlled_observer_framed_lookup_hits = 0;
        wl_columnar_eval_serial_test_framed_checkpoint =
            controlled_observer_count_rule_start;
        if (mode == OTHER_BATCH_SHAPE || mode == STRICT_BATCH) {
            CHECK(!controlled_recursive_run(base, control));
            const col_rel_t *output = session_find_rel(session, "output");
            CHECK(controlled_observer_framed_lookup_hits == 1 && output
                && output->nrows == 3 && output->columns[0][0] == 3
                && output->columns[0][1] == 7 && output->columns[0][2] == 11
                && session->nrels == registered + 1
                && !wl_evaluation_control_active_attempt_id(control)
                && !session->cleanup_active && !session->cleanup_pending);
            CHECK(wl_columnar_relation_snapshot_equal(before,
                wl_columnar_relation_snapshot(input)));
            CHECK(!wl_evaluation_control_report(control, &report)
                && !report.result && report.consumed && !report.cleanup_status);
            wl_columnar_eval_serial_test_framed_checkpoint = NULL;
            CHECK(!wl_session_try_destroy(&base));
            wl_evaluation_control_release(control);
            wl_plan_free(plan); wirelog_program_free(program);
            continue;
        }
        CHECK(controlled_recursive_run(base, control) == ENOTSUP);
        CHECK(!controlled_observer_framed_lookup_hits
            && !wl_evaluation_control_active_attempt_id(control)
            && !session_find_rel(session, "output")
            && session->nrels == registered && !session->delta_observer
            && !session->cleanup_active && !session->cleanup_pending
            && !session->cleanup_active_count
            && !session->cleanup_reserved_bytes);
        CHECK(wl_columnar_relation_snapshot_equal(before,
            wl_columnar_relation_snapshot(input)));
        CHECK(input->nrows == 3 && input->columns[0][0] == 7
            && input->columns[0][1] == 3 && input->columns[0][2] == 11);
        if (mode <= STRICT_BATCH) {
            /* Static exclusions do not begin a control attempt. */
            CHECK(wl_evaluation_control_report(control, &report) == ENOENT);
        } else {
            /* Shape/operator rejection occurs in charged preflight. */
            CHECK(!wl_evaluation_control_report(control, &report)
                && report.result == ENOTSUP && report.consumed > 0
                && !report.cleanup_status);
        }
        session->current_iteration = 0;
        session->retraction_seeded = false;
        session->retraction_right_pass = false;
        session->diff_operators_active = false;
        session->join_batch_bytes = 0;
        session->join_batch_strict = false;
        ops[0].op = WL_PLAN_OP_VARIABLE;
        CHECK(!wl_evaluation_control_reset(control));
        CHECK(!controlled_recursive_run(base, control));
        CHECK(controlled_observer_framed_lookup_hits == 1);
        wl_columnar_eval_serial_test_framed_checkpoint = NULL;
        CHECK(!wl_session_snapshot(base, capture_snapshot_tuple, &capture));
        CHECK(capture.count == 3);
        const col_rel_t *output = session_find_rel(session, "output");
        CHECK(output && output->nrows == 3 && output->columns[0][0] == 3
            && output->columns[0][1] == 7 && output->columns[0][2] == 11);
        CHECK(!wl_session_try_destroy(&base) && !base);
        wl_evaluation_control_release(control);
        wl_plan_free(plan);
        wirelog_program_free(program);
    }
}

static void
test_entry_shapes(void)
{
    const unsigned widths[] = {0, 1, 17, 129};
    for (unsigned w = 0; w < 4; ++w)
        for (unsigned floating = 0; floating < 2; ++floating)
            for (unsigned empty = 0; empty < 2; ++empty) {
                /* Create leaves empty nullary/all-INT sources without a
                 * schema. MAP reads such a never-inserted source as an
                 * empty relation (#2301), so every shape commits. */
                char *source = entry_program(widths[w], floating);
                int64_t *rows = calloc(4 * (widths[w] ? widths[w] : 1),
                        sizeof(*rows)); CHECK(rows);
                const int values[] = {3, 1, 3, 2};
                for (unsigned r = 0; r < 4; ++r)
                    for (unsigned c = 0; c < widths[w]; ++c)
                        rows[r * widths[w] + c] = floating
                            ? wl_columnar_float_to_bits(values[r] + c + 0.5)
                            : values[r] + c;
                entry_fixture_t f;
                entry_init(&f, source, rows, empty ? 0 : 4, widths[w], 0);
                CHECK(f.relation->op_count >= 2
                    && f.relation->ops[0].op == WL_PLAN_OP_VARIABLE
                    && f.relation->ops[f.relation->op_count - 1].op ==
                    WL_PLAN_OP_CONSOLIDATE);
                entry_outer_guards(&f);
                CHECK(!entry_turn(&f, false, 0));
                CHECK(f.reply.kind == WL_COLUMNAR_EVAL_SERIAL_FRAMED_REPLY_MORE
                    && entry_context(&f));
                entry_outer_guards(&f);
                entry_complete(&f);
                CHECK(!f.reply.execution_result && f.reply.committed);
                const col_rel_t *out = session_rel_hash_lookup(f.session,
                        "output");
                CHECK(out && out->nrows == (empty ? 0 : widths[w] ? 3 : 1)
                    && out->ncols == widths[w]);
                for (unsigned r = 0; r < out->nrows; ++r)
                    for (unsigned c = 0; c < out->ncols; ++c)
                        CHECK(out->columns[c][r] == (floating
                            ? wl_columnar_float_to_bits(r + c + 1.5)
                            : (int64_t)(r + c + 1)));
                entry_compare(&f, source, rows, empty ? 0 : 4, widths[w]);
                CHECK(f.calls == f.witnesses && f.calls > 10);
                entry_destroy(&f); free(rows); free(source);
            }
}

static const char entry_generated_map[] =
    ".decl input(x:int64)\n.decl output(y:int64)\n"
    "output(x+1) :- input(x).\n";
static unsigned entry_map_checkpoint_count;

static void
entry_map_checkpoint(wl_evaluation_control_t *control, unsigned phase,
    uint64_t progress)
{
    (void)control;
    if (phase == 109 && progress == 0) ++entry_map_checkpoint_count;
}

static void
entry_map_fill_rows(int64_t *rows, uint32_t count)
{
    for (uint32_t i = 0; i < count; ++i) rows[i] = i + 1;
}

static unsigned
entry_map_trial(uint64_t limit, bool require_stop, bool require_success)
{
    int64_t rows[4096]; entry_map_fill_rows(rows, 4096);
    entry_fixture_t f; entry_init(&f, entry_generated_map, rows, 4096, 1,
        limit);
    const wl_plan_op_t *map = NULL; unsigned maps = 0;
    for (uint32_t i = 0; i < f.relation->op_count; ++i)
        if (f.relation->ops[i].op == WL_PLAN_OP_MAP) {
            map = &f.relation->ops[i]; ++maps;
        }
    CHECK(maps == 1 && map->map_exprs && map->map_exprs[0].data
        && map->map_exprs[0].size);
    wl_columnar_memory_governor_t *governor =
        wl_columnar_memory_governor_ref_get(f.session->memory_governor);
    uint64_t reserved = wl_columnar_memory_reserved(governor);
    col_rel_t **registry = f.session->rels;
    uint32_t registry_count = f.session->nrels;
    col_rel_t *input = session_find_rel(f.session, "input");
    CHECK(input && input->nrows == 4096 && input->ncols == 1);
    const int64_t *input_values = input->columns[0];
    entry_map_checkpoint_count = 0;
    wl_columnar_filter_test_attempt_checkpoint = entry_map_checkpoint;
    entry_complete(&f);
    wl_columnar_filter_test_attempt_checkpoint = NULL;
    unsigned reached = entry_map_checkpoint_count;
    if (require_stop) {
        CHECK(f.reply.execution_result == WL_EVALUATION_CONTROL_WORK_LIMIT
            && !f.reply.committed && !session_find_rel(f.session, "output")
            && session_find_rel(f.session, "input") == input
            && f.session->rels == registry && f.session->nrels == registry_count
            && input->columns[0] == input_values && input->nrows == 4096
            && wl_columnar_memory_reserved(governor) == reserved);
        for (uint32_t i = 0; i < 4096; ++i)
            CHECK(input_values[i] == (int64_t)i + 1);
    } else if (require_success) {
        CHECK(!f.reply.execution_result && f.reply.committed);
    }
    entry_destroy(&f);
    return reached;
}

static void
test_entry_generated_map_work_limit(void)
{
    const unsigned target = 1023;
    uint64_t low = 1, high = UINT64_C(1) << 30;
    CHECK(entry_map_trial(high, false, true) == 4096);
    while (low < high) {
        uint64_t mid = low + (high - low) / 2;
        if (entry_map_trial(mid, false, false) > target) high = mid;
        else low = mid + 1;
    }
    uint64_t limit = low;
    CHECK(entry_map_trial(limit - 1, true, false) <= target);
    CHECK(entry_map_trial(limit, true, false) == target + 1);
    CHECK(entry_map_trial(limit, true, false) == target + 1);

    int64_t rows[4096]; entry_map_fill_rows(rows, 4096);
    entry_fixture_t f; entry_init(&f, entry_generated_map, rows, 4096, 1,
        limit);
    entry_complete(&f);
    CHECK(f.reply.execution_result == WL_EVALUATION_CONTROL_WORK_LIMIT
        && !f.reply.committed && !session_find_rel(f.session, "output"));
    uint64_t stopped_id = f.id;
    CHECK(wl_evaluation_control_finish(f.operation,
        f.session->base.operation_admission,
        WL_EVALUATION_CONTROL_WORK_LIMIT, 0)
        == WL_EVALUATION_CONTROL_WORK_LIMIT);
    CHECK(!wl_evaluation_control_reset(f.operation));
    CHECK(!wl_evaluation_control_configure(f.operation, 0));
    CHECK(!wl_evaluation_control_begin(f.operation,
        f.session->base.operation_admission));
    f.id = wl_evaluation_control_active_attempt_id(f.operation);
    CHECK(f.id && f.id != stopped_id);
    f.previous.previous_valid = false;
    f.reply.kind = WL_COLUMNAR_EVAL_SERIAL_FRAMED_REPLY_REJECTED;
    entry_map_checkpoint_count = 0;
    wl_columnar_filter_test_attempt_checkpoint = entry_map_checkpoint;
    entry_complete(&f);
    wl_columnar_filter_test_attempt_checkpoint = NULL;
    CHECK(!f.reply.execution_result && f.reply.committed
        && entry_map_checkpoint_count == 4096);
    const col_rel_t *out = session_rel_hash_lookup(f.session, "output");
    CHECK(out && out->nrows == 4096 && out->ncols == 1);
    for (uint32_t i = 0; i < 4096; ++i)
        CHECK(out->columns[0][i] == (int64_t)i + 2);
    entry_compare(&f, entry_generated_map, rows, 4096, 1);
    entry_destroy(&f);
}

static const char entry_crc_eth_map[] =
    ".decl input(x:int64)\n.decl output(y:int64)\n"
    "output(crc32_ethernet(x)) :- input(x).\n";
static const char entry_crc_cast_map[] =
    ".decl input(x:int64)\n.decl output(y:int64)\n"
    "output(crc32_castagnoli(x)) :- input(x).\n";
static const char entry_crc_eth_filter[] =
    ".decl input(x:int64)\n.decl output(x:int64)\n"
    "output(x) :- input(x), crc32_ethernet(x) >= 0.\n";
static const char entry_crc_cast_filter[] =
    ".decl input(x:int64)\n.decl output(x:int64)\n"
    "output(x) :- input(x), crc32_castagnoli(x) >= 0.\n";

static void
entry_assert_generated_crc(const wl_plan_op_t *op, bool map,
    uint8_t expected)
{
    CHECK((map && op->op == WL_PLAN_OP_MAP && op->map_exprs)
        || (!map && op->op == WL_PLAN_OP_FILTER));
    const wl_plan_expr_buffer_t *expr = map ? &op->map_exprs[0]
        : &op->filter_expr;
    CHECK(expr->data && expr->size);
    uint32_t pos = 0, matches = 0;
    while (pos < expr->size) {
        uint8_t tag = expr->data[pos++];
        if (tag == expected) ++matches;
        if (tag == WL_PLAN_EXPR_VAR || tag == WL_PLAN_EXPR_VAR_FLOAT) {
            CHECK(expr->size - pos >= 2);
            uint16_t length;
            memcpy(&length, expr->data + pos, sizeof(length));
            pos += 2;
            CHECK(length <= expr->size - pos);
            pos += length;
        } else if (tag == WL_PLAN_EXPR_CONST_INT
            || tag == WL_PLAN_EXPR_CONST_FLOAT) {
            CHECK(expr->size - pos >= 8);
            pos += 8;
        } else if (tag == WL_PLAN_EXPR_BOOL) {
            CHECK(pos < expr->size);
            ++pos;
        }
    }
    CHECK(matches == 1);
}

static void
entry_compare_crc_values(entry_fixture_t *f, const char *source,
    const int64_t *rows, uint32_t count)
{
    wirelog_error_t error;
    wirelog_program_t *program = wirelog_parse_string(source, &error);
    CHECK(program);
    wl_plan_t *plan = NULL;
    CHECK(!wl_plan_from_program(program, &plan));
    wl_session_t *base = NULL;
    CHECK(!wl_session_create(wl_backend_columnar(), plan, 1, &base));
    if (count)
        CHECK(!wl_session_insert(base, "input", rows, count, 1));
    const wl_plan_relation_t *rp = NULL;
    for (uint32_t s = 0; s < plan->stratum_count; ++s)
        for (uint32_t r = 0; r < plan->strata[s].relation_count; ++r)
            if (!strcmp(plan->strata[s].relations[r].name, "output"))
                rp = &plan->strata[s].relations[r];
    CHECK(rp && !wl_columnar_eval_serial_framed_relation(rp,
        (wl_col_session_t *)base, false, NULL));
    const col_rel_t *a = session_rel_hash_lookup(f->session, "output");
    const col_rel_t *b = session_find_rel((wl_col_session_t *)base, "output");
    CHECK(a && b && a->nrows == b->nrows && a->ncols == b->ncols
        && a->sorted_nrows == a->nrows
        && a->run_count == (a->nrows != 0)
        && a->column_types && a->column_types[0] == WIRELOG_TYPE_INT64);
    if (b->column_types)
        CHECK(b->column_types[0] == a->column_types[0]);
    for (uint32_t c = 0; c < a->ncols; ++c) {
        CHECK(!strcmp(a->col_names[c], b->col_names[c]));
        for (uint32_t r = 0; r < a->nrows; ++r)
            CHECK(a->columns[c][r] == b->columns[c][r]);
    }
    CHECK(!wl_session_try_destroy(&base) && !base);
    wl_plan_free(plan);
    wirelog_program_free(program);
}

typedef struct {
    wl_evaluation_control_t *operation;
    bool target_seen, cancel;
    uint64_t target_hits, total_hits;
} entry_crc_probe_t;

static entry_crc_probe_t *entry_crc_probe;

static void entry_retry_after_stop(entry_fixture_t *f, const char *source,
    const entry_input_t *inputs, uint32_t input_count);

static void
entry_crc_checkpoint(wl_evaluation_control_t *control, unsigned phase,
    uint64_t progress, bool failed)
{
    (void)failed;
    entry_crc_probe_t *probe = entry_crc_probe;
    if (!probe || control != probe->operation || phase != 25) return;
    ++probe->total_hits;
    if (progress != 4) return;
    probe->target_seen = true;
    ++probe->target_hits;
    if (probe->cancel) {
        probe->cancel = false;
        (void)wl_evaluation_control_request_cancel(control);
    }
}

typedef struct {
    uint64_t consumed;
    int result;
    bool target_seen;
} entry_crc_trial_t;

static entry_crc_trial_t
entry_crc_limit_trial(uint64_t limit)
{
    static const int64_t rows[] = {1, 0, -1, INT64_MIN, INT64_MAX, 42, -42, 7};
    entry_fixture_t f;
    entry_init(&f, entry_crc_eth_map, rows,
        sizeof(rows) / sizeof(rows[0]), 1, limit);
    const wl_plan_op_t *map = NULL;
    for (uint32_t i = 0; i < f.relation->op_count; ++i)
        if (f.relation->ops[i].op == WL_PLAN_OP_MAP) map = &f.relation->ops[i];
    CHECK(map);
    entry_assert_generated_crc(map, true, WL_PLAN_EXPR_ARITH_CRC32_ETH);
    entry_crc_probe_t probe = {.operation = f.operation};
    entry_crc_probe = &probe;
    wl_columnar_expr_test_checkpoint = entry_crc_checkpoint;
    entry_complete(&f);
    wl_columnar_expr_test_checkpoint = NULL;
    entry_crc_probe = NULL;
    CHECK(f.reply.execution_result == WL_EVALUATION_CONTROL_WORK_LIMIT
        || (!f.reply.execution_result && f.reply.committed));
    if (f.reply.execution_result == WL_EVALUATION_CONTROL_WORK_LIMIT)
        CHECK(!f.reply.committed && !session_rel_hash_lookup(f.session,
            "output") && !f.session->cleanup_active
            && !f.session->cleanup_pending
            && !f.session->cleanup_reserved_bytes);
    entry_finish_original(&f);
    wl_evaluation_control_report_t report;
    CHECK(!wl_evaluation_control_report(f.operation, &report)
        && report.result == f.reply.execution_result
        && !report.cleanup_status);
    entry_crc_trial_t trial = {
        .consumed = report.consumed,
        .result = report.result,
        .target_seen = probe.target_seen
    };
    entry_destroy(&f);
    return trial;
}

static void
test_entry_generated_integer_crc(void)
{
    static const int64_t rows[] = {1, 0, -1, INT64_MIN, INT64_MAX, 42, -42};
    const struct {
        const char *source;
        bool map;
        uint8_t tag;
    } cases[] = {
        {entry_crc_eth_map, true, WL_PLAN_EXPR_ARITH_CRC32_ETH},
        {entry_crc_cast_map, true, WL_PLAN_EXPR_ARITH_CRC32_CAST},
        {entry_crc_eth_filter, false, WL_PLAN_EXPR_ARITH_CRC32_ETH},
        {entry_crc_cast_filter, false, WL_PLAN_EXPR_ARITH_CRC32_CAST}
    };
    for (size_t c = 0; c < sizeof(cases) / sizeof(cases[0]); ++c) {
        entry_fixture_t f;
        entry_init(&f, cases[c].source, rows,
            sizeof(rows) / sizeof(rows[0]), 1, 0);
        const wl_plan_op_t *op = NULL;
        for (uint32_t i = 0; i < f.relation->op_count; ++i)
            if (f.relation->ops[i].op == (cases[c].map
                ? WL_PLAN_OP_MAP : WL_PLAN_OP_FILTER)) op = &f.relation->ops[i];


        CHECK(op);
        entry_assert_generated_crc(op, cases[c].map, cases[c].tag);
        entry_complete(&f);
        CHECK(!f.reply.execution_result && f.reply.committed);
        const col_rel_t *out = session_rel_hash_lookup(f.session, "output");
        CHECK(out && out->nrows == sizeof(rows) / sizeof(rows[0]));
        if (cases[c].map) {
            uint16_t endian = 1;
            int64_t expected = cases[c].tag == WL_PLAN_EXPR_ARITH_CRC32_ETH
                ? (*(uint8_t *)&endian ? INT64_C(2844319735)
                    : INT64_C(304476159))
                : (*(uint8_t *)&endian ? INT64_C(3306475437)
                    : INT64_C(2118332809));
            bool found = false;
            for (uint32_t i = 0; i < out->nrows; ++i)
                found |= out->columns[0][i] == expected;
            CHECK(found);
        } else {
            for (uint32_t i = 0; i < out->nrows; ++i) {
                bool found = false;
                for (uint32_t r = 0; r < sizeof(rows) / sizeof(rows[0]); ++r)
                    found |= out->columns[0][i] == rows[r];
                CHECK(found);
            }
        }
        entry_compare_crc_values(&f, cases[c].source, rows,
            sizeof(rows) / sizeof(rows[0]));
        entry_destroy(&f);
    }

    static const char symbol_crc[] =
        ".decl input(x:symbol)\n.decl output(y:int64)\n"
        "output(crc32_ethernet(x)) :- input(x).\n";
    entry_fixture_t symbol;
    entry_init(&symbol, symbol_crc, rows,
        sizeof(rows) / sizeof(rows[0]), 1, 0);
    const wl_plan_op_t *symbol_map = NULL;
    for (uint32_t i = 0; i < symbol.relation->op_count; ++i)
        if (symbol.relation->ops[i].op == WL_PLAN_OP_MAP)
            symbol_map = &symbol.relation->ops[i];
    CHECK(symbol_map);
    entry_assert_generated_crc(symbol_map, true,
        WL_PLAN_EXPR_ARITH_CRC32_ETH_S);
    col_rel_t *symbol_input = session_find_rel(symbol.session, "input");
    entry_complete(&symbol);
    CHECK(!symbol.reply.execution_result && symbol.reply.committed
        && session_find_rel(symbol.session, "input") == symbol_input);
    /* #2299 now admits symbol CRC, including raw-compatible native-byte
     * fallback for IDs absent from the actual intern context. */
    entry_compare_crc_values(&symbol, symbol_crc, rows,
        sizeof(rows) / sizeof(rows[0]));
    entry_destroy(&symbol);

    /* Find the repeatable allowance that admits the fourth byte checkpoint.
     * With one int64 operand this checkpoint is inside the fixed CRC loop. */
    uint64_t low = 1, high = UINT64_C(1) << 20;
    CHECK(entry_crc_limit_trial(high).result == 0);
    while (low < high) {
        uint64_t mid = low + (high - low) / 2;
        if (entry_crc_limit_trial(mid).target_seen) high = mid;
        else low = mid + 1;
    }
    const uint64_t limit = low;
    entry_crc_trial_t below = entry_crc_limit_trial(limit - 1);
    entry_crc_trial_t exact = entry_crc_limit_trial(limit);
    entry_crc_trial_t repeat = entry_crc_limit_trial(limit);
    CHECK(!below.target_seen
        && below.result == WL_EVALUATION_CONTROL_WORK_LIMIT
        && exact.target_seen
        && exact.result == WL_EVALUATION_CONTROL_WORK_LIMIT
        && repeat.target_seen && repeat.result == exact.result
        && repeat.consumed == exact.consumed);

    static const int64_t cancel_rows[] = {1, 0, -1, INT64_MIN,
                                          INT64_MAX, 42, -42, 7};
    entry_fixture_t cancelled;
    entry_init(&cancelled, entry_crc_eth_map, cancel_rows,
        sizeof(cancel_rows) / sizeof(cancel_rows[0]), 1, 0);
    col_rel_t **old_rels = cancelled.session->rels;
    uint32_t old_nrels = cancelled.session->nrels;
    col_rel_t *old_input = session_find_rel(cancelled.session, "input");
    uint64_t reserved = wl_columnar_memory_reserved(
        wl_columnar_memory_governor_ref_get(
            cancelled.session->memory_governor));
    entry_crc_probe_t cancel_probe = {
        .operation = cancelled.operation, .cancel = true
    };
    entry_crc_probe = &cancel_probe;
    wl_columnar_expr_test_checkpoint = entry_crc_checkpoint;
    entry_complete(&cancelled);
    wl_columnar_expr_test_checkpoint = NULL;
    entry_crc_probe = NULL;
    CHECK(cancel_probe.target_hits == 1 && cancel_probe.total_hits == 4
        && cancelled.reply.execution_result == WL_EVALUATION_CONTROL_CANCELLED
        && !cancelled.reply.committed
        && !session_rel_hash_lookup(cancelled.session, "output")
        && cancelled.session->rels == old_rels
        && cancelled.session->nrels == old_nrels
        && session_find_rel(cancelled.session, "input") == old_input
        && old_input->nrows == sizeof(cancel_rows) / sizeof(cancel_rows[0])
        && wl_columnar_memory_reserved(wl_columnar_memory_governor_ref_get(
            cancelled.session->memory_governor)) == reserved
        && !cancelled.session->cleanup_active
        && !cancelled.session->cleanup_pending
        && !cancelled.session->cleanup_reserved_bytes);
    for (uint32_t i = 0; i < old_input->nrows; ++i)
        CHECK(old_input->columns[0][i] == cancel_rows[i]);
    entry_finish_original(&cancelled);
    CHECK(!wl_evaluation_control_reset(cancelled.operation));
    CHECK(!wl_evaluation_control_configure(cancelled.operation, 0));
    CHECK(!wl_evaluation_control_begin(cancelled.operation,
        cancelled.session->base.operation_admission));
    cancelled.id = wl_evaluation_control_active_attempt_id(
        cancelled.operation);
    CHECK(cancelled.id);
    cancelled.previous.previous_valid = false;
    memset(&cancelled.reply, 0, sizeof(cancelled.reply));
    cancelled.reply.kind = WL_COLUMNAR_EVAL_SERIAL_FRAMED_REPLY_REJECTED;
    entry_complete(&cancelled);
    CHECK(!cancelled.reply.execution_result && cancelled.reply.committed);
    entry_compare_crc_values(&cancelled, entry_crc_eth_map, cancel_rows,
        sizeof(cancel_rows) / sizeof(cancel_rows[0]));
    entry_destroy(&cancelled);
}

static const char entry_hash_map[] =
    ".decl input(x:int64)\n.decl output(y:int64)\n"
    "output(hash(x)) :- input(x).\n";
static const char entry_hash_filter[] =
    ".decl input(x:int64)\n.decl output(x:int64)\n"
    "output(x) :- input(x), hash(x) >= 0.\n";
static const char entry_hash_symbol_map[] =
    ".decl input(x:symbol)\n.decl output(y:int64)\n"
    "output(hash(x)) :- input(x).\n";

typedef struct {
    wl_evaluation_control_t *operation;
    bool target_seen, cancel;
    uint64_t target_hits;
} entry_hash_probe_t;

static entry_hash_probe_t *entry_hash_probe;

static void
entry_hash_checkpoint(wl_evaluation_control_t *control, unsigned phase,
    uint64_t progress, bool failed)
{
    (void)failed;
    entry_hash_probe_t *probe = entry_hash_probe;
    if (!probe || control != probe->operation || phase != 27 || progress != 1)
        return;
    probe->target_seen = true;
    ++probe->target_hits;
    if (probe->cancel) {
        probe->cancel = false;
        (void)wl_evaluation_control_request_cancel(control);
    }
}

typedef struct {
    uint64_t consumed;
    int result;
    bool target_seen;
} entry_hash_trial_t;

static entry_hash_trial_t
entry_hash_limit_trial(uint64_t limit)
{
    static const int64_t rows[] = {0, 1, -1, INT64_MIN, INT64_MAX, 42, -42};
    entry_fixture_t f;
    entry_init(&f, entry_hash_map, rows,
        sizeof(rows) / sizeof(rows[0]), 1, limit);
    const wl_plan_op_t *map = NULL;
    for (uint32_t i = 0; i < f.relation->op_count; ++i)
        if (f.relation->ops[i].op == WL_PLAN_OP_MAP) map = &f.relation->ops[i];
    CHECK(map && map->map_exprs && map->map_exprs[0].size);
    entry_assert_generated_crc(map, true, WL_PLAN_EXPR_ARITH_HASH);
    col_rel_t **registry = f.session->rels;
    uint32_t nrels = f.session->nrels;
    col_rel_t *input = session_find_rel(f.session, "input");
    CHECK(input && input->nrows == sizeof(rows) / sizeof(rows[0]));
    uint64_t reserved = wl_columnar_memory_reserved(
        wl_columnar_memory_governor_ref_get(f.session->memory_governor));
    entry_hash_probe_t probe = {.operation = f.operation};
    entry_hash_probe = &probe;
    wl_columnar_expr_test_checkpoint = entry_hash_checkpoint;
    entry_complete(&f);
    wl_columnar_expr_test_checkpoint = NULL;
    entry_hash_probe = NULL;
    CHECK(f.reply.execution_result == WL_EVALUATION_CONTROL_WORK_LIMIT
        || (!f.reply.execution_result && f.reply.committed));
    if (f.reply.execution_result == WL_EVALUATION_CONTROL_WORK_LIMIT) {
        CHECK(!f.reply.committed && !session_rel_hash_lookup(f.session,
            "output") && !f.session->cleanup_active
            && !f.session->cleanup_pending
            && !f.session->cleanup_reserved_bytes
            && f.session->rels == registry && f.session->nrels == nrels
            && session_find_rel(f.session, "input") == input
            && input->nrows == sizeof(rows) / sizeof(rows[0])
            && wl_columnar_memory_reserved(wl_columnar_memory_governor_ref_get(
                f.session->memory_governor)) == reserved);
        for (uint32_t r = 0; r < input->nrows; ++r)
            CHECK(input->columns[0][r] == rows[r]);
    }
    entry_finish_original(&f);
    wl_evaluation_control_report_t report;
    CHECK(!wl_evaluation_control_report(f.operation, &report)
        && report.result == f.reply.execution_result
        && !report.cleanup_status);
    entry_hash_trial_t trial = {
        .consumed = report.consumed,
        .result = report.result,
        .target_seen = probe.target_seen
    };
    entry_destroy(&f);
    return trial;
}

static void
test_entry_generated_integer_hash(void)
{
    static const int64_t rows[] = {0, 1, -1, INT64_MIN, INT64_MAX, 42, -42};
    const struct { int64_t value; uint64_t little, big; } vectors[] = {
        {0, UINT64_C(14374147212387527897), UINT64_C(14374147212387527897)},
        {1, UINT64_C(3439722301264460078), UINT64_C(17540194650411207667)},
        {-1, UINT64_C(5841669975847748627), UINT64_C(5841669975847748627)},
        {INT64_MIN, UINT64_C(9407778237848358495),
         UINT64_C(13234421416632580310)},
        {INT64_MAX, UINT64_C(11687913294787043142),
         UINT64_C(17884634274034869649)},
        {42, UINT64_C(15395265915043915720), UINT64_C(3337142596522283180)},
        {-42, UINT64_C(4321076967882013291), UINT64_C(17120161371623954849)}
    };
    uint16_t endian = 1;
    bool little_endian = *(uint8_t *)&endian != 0;
    entry_fixture_t map_fixture;
    entry_init(&map_fixture, entry_hash_map, rows,
        sizeof(rows) / sizeof(rows[0]), 1, 0);
    int64_t collision_id = wl_intern_put(map_fixture.plan->intern, "zero");
    CHECK(collision_id == 0 && !strcmp(wl_intern_reverse(
            map_fixture.plan->intern, collision_id), "zero"));
    const wl_plan_op_t *map = NULL;
    for (uint32_t i = 0; i < map_fixture.relation->op_count; ++i)
        if (map_fixture.relation->ops[i].op == WL_PLAN_OP_MAP)
            map = &map_fixture.relation->ops[i];
    CHECK(map && map->map_exprs && map->map_exprs[0].size);
    entry_assert_generated_crc(map, true, WL_PLAN_EXPR_ARITH_HASH);
    entry_complete(&map_fixture);
    CHECK(!map_fixture.reply.execution_result && map_fixture.reply.committed);
    const col_rel_t *out = session_rel_hash_lookup(map_fixture.session,
            "output");
    CHECK(out && out->nrows == sizeof(rows) / sizeof(rows[0])
        && out->ncols == 1 && out->column_types
        && out->column_types[0] == WIRELOG_TYPE_INT64);
    for (uint32_t i = 0; i < sizeof(vectors) / sizeof(vectors[0]); ++i) {
        uint64_t expected = little_endian ? vectors[i].little : vectors[i].big;
        bool found = false;
        for (uint32_t r = 0; r < out->nrows; ++r)
            found |= out->columns[0][r] == (int64_t)expected;
        CHECK(found);
    }
    entry_compare_crc_values(&map_fixture, entry_hash_map, rows,
        sizeof(rows) / sizeof(rows[0]));
    entry_destroy(&map_fixture);

    entry_fixture_t filter_fixture;
    entry_init(&filter_fixture, entry_hash_filter, rows,
        sizeof(rows) / sizeof(rows[0]), 1, 0);
    const wl_plan_op_t *filter = NULL;
    for (uint32_t i = 0; i < filter_fixture.relation->op_count; ++i)
        if (filter_fixture.relation->ops[i].op == WL_PLAN_OP_FILTER)
            filter = &filter_fixture.relation->ops[i];
    CHECK(filter && filter->filter_expr.size);
    entry_assert_generated_crc(filter, false, WL_PLAN_EXPR_ARITH_HASH);
    entry_complete(&filter_fixture);
    CHECK(!filter_fixture.reply.execution_result &&
        filter_fixture.reply.committed);
    entry_compare_crc_values(&filter_fixture, entry_hash_filter, rows,
        sizeof(rows) / sizeof(rows[0]));
    entry_destroy(&filter_fixture);

    entry_fixture_t symbol;
    entry_init(&symbol, entry_hash_symbol_map, rows,
        sizeof(rows) / sizeof(rows[0]), 1, 0);
    const wl_plan_op_t *symbol_map = NULL;
    for (uint32_t i = 0; i < symbol.relation->op_count; ++i)
        if (symbol.relation->ops[i].op == WL_PLAN_OP_MAP)
            symbol_map = &symbol.relation->ops[i];
    CHECK(symbol_map);
    entry_assert_generated_crc(symbol_map, true, WL_PLAN_EXPR_ARITH_HASH_S);
    col_rel_t *old_input = session_find_rel(symbol.session, "input");
    entry_complete(&symbol);
    CHECK(!symbol.reply.execution_result && symbol.reply.committed
        && session_find_rel(symbol.session, "input") == old_input);
    /* The formerly refused symbol domain now publishes exact raw-compatible
     * values through the same retained serial bridge as numeric HASH. */
    entry_compare_crc_values(&symbol, entry_hash_symbol_map, rows,
        sizeof(rows) / sizeof(rows[0]));
    entry_destroy(&symbol);

    uint64_t low = 1, high = UINT64_C(1) << 20;
    CHECK(entry_hash_limit_trial(high).result == 0);
    while (low < high) {
        uint64_t mid = low + (high - low) / 2;
        if (entry_hash_limit_trial(mid).target_seen) high = mid;
        else low = mid + 1;
    }
    entry_hash_trial_t below = entry_hash_limit_trial(low - 1);
    entry_hash_trial_t exact = entry_hash_limit_trial(low);
    entry_hash_trial_t repeat = entry_hash_limit_trial(low);
    CHECK(!below.target_seen
        && below.result == WL_EVALUATION_CONTROL_WORK_LIMIT
        && exact.target_seen && exact.result == WL_EVALUATION_CONTROL_WORK_LIMIT
        && repeat.target_seen && repeat.result == exact.result
        && repeat.consumed == exact.consumed);

    entry_fixture_t cancelled;
    entry_init(&cancelled, entry_hash_map, rows,
        sizeof(rows) / sizeof(rows[0]), 1, 0);
    col_rel_t **registry = cancelled.session->rels;
    uint32_t nrels = cancelled.session->nrels;
    col_rel_t *input = session_find_rel(cancelled.session, "input");
    uint64_t reserved = wl_columnar_memory_reserved(
        wl_columnar_memory_governor_ref_get(
            cancelled.session->memory_governor));
    entry_hash_probe_t cancel_probe = {
        .operation = cancelled.operation, .cancel = true
    };
    entry_hash_probe = &cancel_probe;
    wl_columnar_expr_test_checkpoint = entry_hash_checkpoint;
    entry_complete(&cancelled);
    wl_columnar_expr_test_checkpoint = NULL;
    entry_hash_probe = NULL;
    CHECK(cancel_probe.target_hits == 1
        && cancelled.reply.execution_result == WL_EVALUATION_CONTROL_CANCELLED
        && !cancelled.reply.committed
        && !session_rel_hash_lookup(cancelled.session, "output")
        && cancelled.session->rels == registry &&
        cancelled.session->nrels == nrels
        && session_find_rel(cancelled.session, "input") == input
        && input->nrows == sizeof(rows) / sizeof(rows[0])
        && wl_columnar_memory_reserved(wl_columnar_memory_governor_ref_get(
            cancelled.session->memory_governor)) == reserved);
    for (uint32_t r = 0; r < input->nrows; ++r)
        CHECK(input->columns[0][r] == rows[r]);
    entry_finish_original(&cancelled);
    CHECK(!wl_evaluation_control_reset(cancelled.operation));
    CHECK(!wl_evaluation_control_configure(cancelled.operation, 0));
    CHECK(!wl_evaluation_control_begin(cancelled.operation,
        cancelled.session->base.operation_admission));
    cancelled.id = wl_evaluation_control_active_attempt_id(cancelled.operation);
    CHECK(cancelled.id);
    cancelled.previous.previous_valid = false;
    memset(&cancelled.reply, 0, sizeof(cancelled.reply));
    cancelled.reply.kind = WL_COLUMNAR_EVAL_SERIAL_FRAMED_REPLY_REJECTED;
    entry_complete(&cancelled);
    CHECK(!cancelled.reply.execution_result && cancelled.reply.committed);
    entry_destroy(&cancelled);
}

static const char entry_simple[] =
    ".decl input(x:int64)\n.decl output(x:int64)\n"
    "output(x) :- input(x).\n";
static const int64_t entry_rows[] = {3, 1, 3, 2};

static void
test_entry_active_owner_without_root(void)
{
    for (unsigned c1 = 0; c1 < 2; ++c1) {
        entry_fixture_t f; entry_init(&f, entry_simple, entry_rows, 4, 1, 0);
        f.session->base.source_c1_admission = c1 != 0;
        CHECK(wl_evaluation_control_finish(f.operation,
            f.session->base.operation_admission, 7, 0) == 7);
        wl_evaluation_control_report_t frozen, after;
        CHECK(!wl_evaluation_control_report(f.operation, &frozen)
            && !wl_evaluation_control_begin(f.operation,
            f.session->base.operation_admission));
        f.id = wl_evaluation_control_active_attempt_id(f.operation);
        CHECK(f.id && !wl_evaluation_control_charge_attempt(f.operation, f.id,
            3)
            && !f.session->controlled_step && !f.session->cleanup_active);
        uint64_t before = wl_test_evaluation_guard_state(f.session);
        snapshot_capture_t capture = {0};
        CHECK(wl_session_step(&f.session->base) == EBUSY
            && wl_session_snapshot(&f.session->base, capture_snapshot_tuple,
            &capture) == EBUSY && !capture.count &&
            !f.session->controlled_step);
        /* A direct compatibility backend has no public Source Scope; exercise
         * that entry in its actual non-C1 configuration as well. */
        if (!c1)
            CHECK(f.session->base.backend->session_snapshot(&f.session->base,
                capture_snapshot_tuple, &capture) == EBUSY && !capture.count);
        uint64_t used = 0;
        CHECK(!wl_evaluation_control_test_active_consumed(f.operation, f.id,
            &used)
            && used == 3 && !wl_evaluation_control_report(f.operation, &after)
            && !memcmp(&frozen, &after, sizeof(frozen))
            && wl_test_evaluation_guard_state(f.session) == before
            && !session_find_rel(f.session, "output"));
        CHECK(!wl_evaluation_control_finish(f.operation,
            f.session->base.operation_admission, 0, 0));
        CHECK(!observed_multi_step(&f.session->base));
        const col_rel_t *output = session_find_rel(f.session, "output");
        CHECK(output && output->nrows == 3 && output->columns[0][0] == 1
            && output->columns[0][1] == 2 && output->columns[0][2] == 3);
        entry_destroy(&f);
    }
}

static const char entry_generated_count_reduce[] =
    ".decl input(x:int64)\n.decl output(n:int64)\n"
    "output(count(x)) :- input(x).\n";
static unsigned entry_reduce_checkpoint_count;
static uint64_t entry_reduce_last_progress;
static bool entry_reduce_target_seen;

static void
entry_reduce_checkpoint(wl_evaluation_control_t *control, unsigned phase,
    uint64_t progress)
{
    (void)control;
    if (phase != 36) return;
    ++entry_reduce_checkpoint_count;
    entry_reduce_last_progress = progress;
    if (progress == 1023) entry_reduce_target_seen = true;
}

typedef struct {
    unsigned checkpoints;
    uint64_t last_progress, consumed;
    int result, cleanup_status;
    wl_evaluation_control_stop_t stop_reason;
    bool target_seen, committed;
} entry_reduce_trial_t;

static entry_reduce_trial_t
entry_reduce_trial(uint64_t limit, bool require_success)
{
    int64_t rows[4096]; entry_map_fill_rows(rows, 4096);
    entry_fixture_t f; entry_init(&f, entry_generated_count_reduce, rows,
        4096, 1, limit);
    const wl_plan_op_t *reduce = NULL; unsigned reduces = 0;
    for (uint32_t i = 0; i < f.relation->op_count; ++i)
        if (f.relation->ops[i].op == WL_PLAN_OP_REDUCE) {
            reduce = &f.relation->ops[i]; ++reduces;
        }
    CHECK(reduces == 1 && reduce->agg_fn == WIRELOG_AGG_COUNT
        && reduce->group_by_count == 0);
    wl_columnar_memory_governor_t *governor =
        wl_columnar_memory_governor_ref_get(f.session->memory_governor);
    uint64_t reserved = wl_columnar_memory_reserved(governor);
    col_rel_t **registry = f.session->rels;
    uint32_t registry_count = f.session->nrels;
    col_rel_t *input = session_find_rel(f.session, "input");
    CHECK(input && input->nrows == 4096 && input->ncols == 1);
    const int64_t *input_values = input->columns[0];
    entry_reduce_checkpoint_count = 0;
    entry_reduce_last_progress = UINT64_MAX;
    entry_reduce_target_seen = false;
    wl_columnar_ops_test_reduce_attempt_checkpoint = entry_reduce_checkpoint;
    entry_complete(&f);
    wl_columnar_ops_test_reduce_attempt_checkpoint = NULL;

    entry_reduce_trial_t trial = {
        .checkpoints = entry_reduce_checkpoint_count,
        .last_progress = entry_reduce_last_progress,
        .target_seen = entry_reduce_target_seen,
        .committed = f.reply.committed
    };
    if (f.reply.execution_result == WL_EVALUATION_CONTROL_WORK_LIMIT) {
        CHECK(!f.reply.committed && !session_find_rel(f.session, "output")
            && session_rel_hash_lookup(f.session, "input") == input
            && f.session->rels == registry && f.session->nrels == registry_count
            && input->columns[0] == input_values && input->nrows == 4096
            && wl_columnar_memory_reserved(governor) == reserved);
        for (uint32_t i = 0; i < 4096; ++i)
            CHECK(input_values[i] == (int64_t)i + 1);
    } else {
        CHECK(!f.reply.execution_result && f.reply.committed);
        const col_rel_t *out = session_rel_hash_lookup(f.session, "output");
        CHECK(out && out->nrows == 1 && out->ncols == 1
            && out->columns[0][0] == 4096);
    }
    if (require_success)
        CHECK(!f.reply.execution_result && f.reply.committed
            && trial.checkpoints == 4096 && trial.last_progress == 4095);
    else if (!trial.target_seen)
        CHECK(f.reply.execution_result == WL_EVALUATION_CONTROL_WORK_LIMIT);

    entry_finish_original(&f);
    wl_evaluation_control_report_t report;
    CHECK(!wl_evaluation_control_report(f.operation, &report)
        && report.attempt_id == f.id && !report.cleanup_status);
    trial.consumed = report.consumed;
    trial.result = report.result;
    trial.stop_reason = report.stop_reason;
    trial.cleanup_status = report.cleanup_status;
    entry_destroy(&f);
    return trial;
}

static void
test_entry_generated_reduce_work_limit(void)
{
    const unsigned target = 1023;
    const entry_reduce_trial_t high = entry_reduce_trial(UINT64_C(1) << 30,
            true);
    uint64_t low = 1, upper = UINT64_C(1) << 30;
    while (low < upper) {
        uint64_t mid = low + (upper - low) / 2;
        entry_reduce_trial_t trial = entry_reduce_trial(mid, false);
        if (trial.target_seen) upper = mid;
        else low = mid + 1;
    }
    const uint64_t limit = low;
    const entry_reduce_trial_t below = entry_reduce_trial(limit - 1, false);
    const entry_reduce_trial_t boundary = entry_reduce_trial(limit, false);
    const entry_reduce_trial_t repeat = entry_reduce_trial(limit, false);
    CHECK(high.checkpoints == 4096 && high.last_progress == 4095
        && high.committed && high.result == 0);
    CHECK(!below.target_seen && below.last_progress == target - 1
        && below.result == WL_EVALUATION_CONTROL_WORK_LIMIT
        && below.stop_reason == WL_EVALUATION_CONTROL_WORK_LIMIT);
    CHECK(boundary.target_seen && boundary.last_progress == target
        && boundary.result == WL_EVALUATION_CONTROL_WORK_LIMIT
        && boundary.stop_reason == WL_EVALUATION_CONTROL_WORK_LIMIT);
    CHECK(repeat.target_seen && repeat.last_progress == target
        && repeat.result == boundary.result
        && repeat.consumed == boundary.consumed
        && repeat.stop_reason == boundary.stop_reason
        && repeat.cleanup_status == boundary.cleanup_status);

    int64_t rows[4096]; entry_map_fill_rows(rows, 4096);
    entry_fixture_t f; entry_init(&f, entry_generated_count_reduce, rows,
        4096, 1, limit);
    entry_complete(&f);
    CHECK(f.reply.execution_result == WL_EVALUATION_CONTROL_WORK_LIMIT
        && !f.reply.committed && !session_find_rel(f.session, "output"));
    const uint64_t stopped_id = f.id;
    entry_finish_original(&f);
    CHECK(!wl_evaluation_control_reset(f.operation));
    CHECK(!wl_evaluation_control_configure(f.operation, 0));
    CHECK(!wl_evaluation_control_begin(f.operation,
        f.session->base.operation_admission));
    f.id = wl_evaluation_control_active_attempt_id(f.operation);
    CHECK(f.id && f.id != stopped_id);
    f.previous.previous_valid = false;
    f.reply.kind = WL_COLUMNAR_EVAL_SERIAL_FRAMED_REPLY_REJECTED;
    entry_complete(&f);
    CHECK(!f.reply.execution_result && f.reply.committed);
    const col_rel_t *out = session_rel_hash_lookup(f.session, "output");
    CHECK(out && out->nrows == 1 && out->ncols == 1
        && out->columns[0][0] == 4096);
    entry_compare(&f, entry_generated_count_reduce, rows, 4096, 1);
    entry_destroy(&f);
}

static const char entry_generated_grouped_count[] =
    ".decl input(k:int64,x:int64)\n.decl output(k:int64,n:int64)\n"
    "output(k,count(x)) :- input(k,x).\n";

static entry_reduce_trial_t
entry_grouped_count_trial(uint64_t limit, bool require_success)
{
    int64_t rows[4096 * 2];
    for (uint32_t i = 0; i < 4096; ++i) {
        rows[2 * i] = (int64_t)(i % 4);
        rows[2 * i + 1] = (int64_t)i + 1;
    }
    entry_input_t input = {"input", rows, 4096, 2};
    entry_fixture_t f;
    entry_init_inputs(&f, entry_generated_grouped_count, &input, 1, limit);
    const wl_plan_op_t *reduce = NULL;
    unsigned reduces = 0;
    for (uint32_t i = 0; i < f.relation->op_count; ++i)
        if (f.relation->ops[i].op == WL_PLAN_OP_REDUCE) {
            reduce = &f.relation->ops[i];
            ++reduces;
        }
    CHECK(reduces == 1 && reduce->agg_fn == WIRELOG_AGG_COUNT
        && reduce->group_by_count == 1 && reduce->group_by_indices
        && reduce->group_by_indices[0] == 0 && reduce->aggregate_index == 1);
    wl_columnar_memory_governor_t *governor =
        wl_columnar_memory_governor_ref_get(f.session->memory_governor);
    uint64_t reserved = wl_columnar_memory_reserved(governor);
    col_rel_t **registry = f.session->rels;
    uint32_t registry_count = f.session->nrels;
    col_rel_t *source = session_find_rel(f.session, "input");
    CHECK(source && source->nrows == 4096 && source->ncols == 2);
    const int64_t *source_keys = source->columns[0];
    const int64_t *source_values = source->columns[1];
    entry_reduce_checkpoint_count = 0;
    entry_reduce_last_progress = UINT64_MAX;
    entry_reduce_target_seen = false;
    wl_columnar_ops_test_reduce_attempt_checkpoint = entry_reduce_checkpoint;
    entry_complete(&f);
    wl_columnar_ops_test_reduce_attempt_checkpoint = NULL;

    entry_reduce_trial_t trial = {
        .checkpoints = entry_reduce_checkpoint_count,
        .last_progress = entry_reduce_last_progress,
        .target_seen = entry_reduce_target_seen,
        .committed = f.reply.committed
    };
    if (f.reply.execution_result == WL_EVALUATION_CONTROL_WORK_LIMIT) {
        CHECK(!f.reply.committed && !session_find_rel(f.session, "output")
            && session_rel_hash_lookup(f.session, "input") == source
            && f.session->rels == registry && f.session->nrels == registry_count
            && source->columns[0] == source_keys
            && source->columns[1] == source_values && source->nrows == 4096
            && wl_columnar_memory_reserved(governor) == reserved);
        for (uint32_t i = 0; i < 4096; ++i)
            CHECK(source_keys[i] == (int64_t)(i % 4)
                && source_values[i] == (int64_t)i + 1);
    } else {
        CHECK(!f.reply.execution_result && f.reply.committed);
        const col_rel_t *out = session_rel_hash_lookup(f.session, "output");
        CHECK(out && out->nrows == 4 && out->ncols == 2);
        bool found[4] = {false, false, false, false};
        for (uint32_t r = 0; r < out->nrows; ++r) {
            int64_t key = out->columns[0][r];
            CHECK(key >= 0 && key < 4 && !found[key]
                && out->columns[1][r] == 1024);
            found[key] = true;
        }
        CHECK(found[0] && found[1] && found[2] && found[3]);
    }
    if (require_success)
        CHECK(!f.reply.execution_result && f.reply.committed
            && trial.checkpoints == 4096 && trial.last_progress == 4095);
    else if (!trial.target_seen)
        CHECK(f.reply.execution_result == WL_EVALUATION_CONTROL_WORK_LIMIT);

    entry_finish_original(&f);
    wl_evaluation_control_report_t report;
    CHECK(!wl_evaluation_control_report(f.operation, &report)
        && report.attempt_id == f.id && !report.cleanup_status);
    trial.consumed = report.consumed;
    trial.result = report.result;
    trial.stop_reason = report.stop_reason;
    trial.cleanup_status = report.cleanup_status;
    entry_destroy(&f);
    return trial;
}

static void
test_entry_generated_grouped_count_work_limit(void)
{
    const unsigned target = 1023;
    const entry_reduce_trial_t high = entry_grouped_count_trial(
        UINT64_C(1) << 30, true);
    uint64_t low = 1, upper = UINT64_C(1) << 30;
    while (low < upper) {
        uint64_t mid = low + (upper - low) / 2;
        entry_reduce_trial_t trial = entry_grouped_count_trial(mid, false);
        if (trial.target_seen) upper = mid;
        else low = mid + 1;
    }
    const uint64_t limit = low;
    const entry_reduce_trial_t below = entry_grouped_count_trial(limit - 1,
            false);
    const entry_reduce_trial_t boundary = entry_grouped_count_trial(limit,
            false);
    const entry_reduce_trial_t repeat = entry_grouped_count_trial(limit,
            false);
    CHECK(high.checkpoints == 4096 && high.last_progress == 4095
        && high.committed && high.result == 0);
    CHECK(!below.target_seen && below.last_progress == target - 1
        && below.result == WL_EVALUATION_CONTROL_WORK_LIMIT
        && below.stop_reason == WL_EVALUATION_CONTROL_WORK_LIMIT);
    CHECK(boundary.target_seen && boundary.last_progress == target
        && boundary.result == WL_EVALUATION_CONTROL_WORK_LIMIT
        && boundary.stop_reason == WL_EVALUATION_CONTROL_WORK_LIMIT);
    CHECK(repeat.target_seen && repeat.last_progress == target
        && repeat.result == boundary.result
        && repeat.consumed == boundary.consumed
        && repeat.stop_reason == boundary.stop_reason
        && repeat.cleanup_status == boundary.cleanup_status);

    int64_t rows[4096 * 2];
    for (uint32_t i = 0; i < 4096; ++i) {
        rows[2 * i] = (int64_t)(i % 4);
        rows[2 * i + 1] = (int64_t)i + 1;
    }
    entry_input_t input = {"input", rows, 4096, 2};
    entry_fixture_t f;
    entry_init_inputs(&f, entry_generated_grouped_count, &input, 1, limit);
    entry_complete(&f);
    CHECK(f.reply.execution_result == WL_EVALUATION_CONTROL_WORK_LIMIT
        && !f.reply.committed && !session_find_rel(f.session, "output"));
    const uint64_t stopped_id = f.id;
    entry_finish_original(&f);
    CHECK(!wl_evaluation_control_reset(f.operation));
    CHECK(!wl_evaluation_control_configure(f.operation, 0));
    CHECK(!wl_evaluation_control_begin(f.operation,
        f.session->base.operation_admission));
    f.id = wl_evaluation_control_active_attempt_id(f.operation);
    CHECK(f.id && f.id != stopped_id);
    f.previous.previous_valid = false;
    f.reply.kind = WL_COLUMNAR_EVAL_SERIAL_FRAMED_REPLY_REJECTED;
    entry_complete(&f);
    CHECK(!f.reply.execution_result && f.reply.committed);
    const col_rel_t *out = session_rel_hash_lookup(f.session, "output");
    CHECK(out && out->nrows == 4 && out->ncols == 2);
    bool found[4] = {false, false, false, false};
    for (uint32_t r = 0; r < out->nrows; ++r) {
        int64_t key = out->columns[0][r];
        CHECK(key >= 0 && key < 4 && !found[key]
            && out->columns[1][r] == 1024);
        found[key] = true;
    }
    CHECK(found[0] && found[1] && found[2] && found[3]);
    entry_compare_inputs(&f, entry_generated_grouped_count, &input, 1);
    entry_destroy(&f);
}

typedef struct {
    entry_fixture_t *fixture;
    unsigned phase46_hits, phase47_hits;
    uint64_t phase47_last_progress;
    bool target_seen;
} entry_numeric_reduce_probe_t;

static entry_numeric_reduce_probe_t *entry_numeric_reduce_probe;

static void
entry_numeric_reduce_checkpoint(wl_evaluation_control_t *control,
    unsigned phase, uint64_t progress)
{
    entry_numeric_reduce_probe_t *probe = entry_numeric_reduce_probe;
    if (!probe) return;
    bool belongs = control == probe->fixture->operation;
    for (unsigned i = 0; i < 3; ++i)
        belongs |= control == probe->fixture->grants[i].control;
    CHECK(belongs && wl_evaluation_control_active_attempt_id(control));
    if (phase == 46) ++probe->phase46_hits;
    if (phase == 47) {
        ++probe->phase47_hits;
        probe->phase47_last_progress = progress;
        /* phase 47 runs after the private group value is updated. */
        if (progress == 1023) probe->target_seen = true;
    }
}

typedef struct {
    const char *name;
    const char *source;
    wirelog_agg_fn_t fn;
    bool floating;
    int64_t expected_integer[4];
    double expected_float[4];
} entry_numeric_reduce_case_t;

static const entry_numeric_reduce_case_t entry_numeric_reduce_cases[] = {
    {.name = "MIN", .source = ".decl input(k:int64,x:int64)\n"
         ".decl output(k:int64,n:int64)\n"
         "output(k,min(x)) :- input(k,x).\n", .fn = WIRELOG_AGG_MIN,
     .expected_integer = {-2048, -2047, -2046, -2045}},
    {.name = "SUM", .source = ".decl input(k:int64,x:int64)\n"
         ".decl output(k:int64,n:int64)\n"
         "output(k,sum(x)) :- input(k,x).\n", .fn = WIRELOG_AGG_SUM,
     .expected_integer = {-2048, -1024, 0, 1024}},
    {.name = "MAX", .source = ".decl input(k:int64,x:int64)\n"
         ".decl output(k:int64,n:int64)\n"
         "output(k,max(x)) :- input(k,x).\n", .fn = WIRELOG_AGG_MAX,
     .expected_integer = {2044, 2045, 2046, 2047}},
    {.name = "FLOAT MIN", .source = ".decl input(k:int64,x:float)\n"
         ".decl output(k:int64,n:float)\n"
         "output(k,min(x)) :- input(k,x).\n", .fn = WIRELOG_AGG_MIN,
     .floating = true,
     .expected_float = {-512.0, -511.75, -511.5, -511.25}},
    {.name = "FLOAT SUM", .source = ".decl input(k:int64,x:float)\n"
         ".decl output(k:int64,n:float)\n"
         "output(k,sum(x)) :- input(k,x).\n", .fn = WIRELOG_AGG_SUM,
     .floating = true,
     .expected_float = {-512.0, -256.0, 0.0, 256.0}},
    {.name = "FLOAT MAX", .source = ".decl input(k:int64,x:float)\n"
         ".decl output(k:int64,n:float)\n"
         "output(k,max(x)) :- input(k,x).\n", .fn = WIRELOG_AGG_MAX,
     .floating = true,
     .expected_float = {511.0, 511.25, 511.5, 511.75}},
    {.name = "FLOAT AVG", .source = ".decl input(k:int64,x:float)\n"
         ".decl output(k:int64,n:float)\n"
         "output(k,average(x)) :- input(k,x).\n", .fn = WIRELOG_AGG_AVG,
     .floating = true,
     .expected_float = {-0.5, -0.25, 0.0, 0.25}}
};

static uint32_t
entry_numeric_reduce_float_index(uint32_t row)
{
    const uint32_t group_index = row / 4;
    if (group_index == 0) return 512;
    if (group_index == 1) return 1023;
    if (group_index == 2) return 0;
    const uint32_t remaining = group_index - 3;
    return remaining < 511 ? remaining + 1 : remaining + 2;
}

static int64_t
entry_numeric_reduce_input_value(uint32_t row, bool floating)
{
    if (!floating) return (int64_t)row - 2048;
    const uint32_t key = row % 4;
    const uint32_t value_index = entry_numeric_reduce_float_index(row);
    const double value = (double)((int64_t)4 * value_index + key - 2048)
        / 4.0;
    return (int64_t)wl_columnar_float_to_bits(value);
}

static void
entry_numeric_reduce_fill_rows(int64_t rows[4096 * 2])
{
    for (uint32_t i = 0; i < 4096; ++i) {
        rows[2 * i] = (int64_t)(i % 4);
        rows[2 * i + 1] = entry_numeric_reduce_input_value(i, false);
    }
}

static void
entry_numeric_reduce_fill_float_rows(int64_t rows[4096 * 2])
{
    for (uint32_t i = 0; i < 4096; ++i) {
        rows[2 * i] = (int64_t)(i % 4);
        rows[2 * i + 1] = entry_numeric_reduce_input_value(i, true);
    }
}

static void
entry_numeric_reduce_assert_output(const col_rel_t *out,
    const entry_numeric_reduce_case_t *test_case)
{
    CHECK(out && out->nrows == 4 && out->ncols == 2);
    bool found[4] = {false, false, false, false};
    if (test_case->floating)
        CHECK(out->column_types
            && out->column_types[0] == WIRELOG_TYPE_INT64
            && out->column_types[1] == WIRELOG_TYPE_FLOAT);
    for (uint32_t r = 0; r < out->nrows; ++r) {
        int64_t key = out->columns[0][r];
        CHECK(key >= 0 && key < 4 && !found[key]);
        if (test_case->floating)
            CHECK(out->columns[1][r] == (int64_t)
                wl_columnar_float_to_bits(test_case->expected_float[key]));
        else
            CHECK(out->columns[1][r] == test_case->expected_integer[key]);
        found[key] = true;
    }
    CHECK(found[0] && found[1] && found[2] && found[3]);
}

typedef struct {
    unsigned phase46_hits, phase47_hits;
    uint64_t phase47_last_progress, consumed;
    int result, cleanup_status;
    wl_evaluation_control_stop_t stop_reason;
    bool target_seen, committed;
} entry_numeric_reduce_trial_t;

static entry_numeric_reduce_trial_t
entry_numeric_reduce_trial(const entry_numeric_reduce_case_t *test_case,
    uint64_t limit, bool require_success)
{
    int64_t rows[4096 * 2];
    if (test_case->floating) entry_numeric_reduce_fill_float_rows(rows);
    else entry_numeric_reduce_fill_rows(rows);
    entry_input_t input = {"input", rows, 4096, 2};
    entry_fixture_t f;
    entry_init_inputs(&f, test_case->source, &input, 1, limit);
    const wl_plan_op_t *reduce = NULL;
    unsigned reduces = 0;
    for (uint32_t i = 0; i < f.relation->op_count; ++i)
        if (f.relation->ops[i].op == WL_PLAN_OP_REDUCE) {
            reduce = &f.relation->ops[i];
            ++reduces;
        }
    CHECK(reduces == 1 && reduce->agg_fn == test_case->fn
        && reduce->group_by_count == 1 && reduce->group_by_indices
        && reduce->group_by_indices[0] == 0 && reduce->aggregate_index == 1
        && reduce->agg_operand_type == (test_case->floating
            ? WL_PLAN_AGG_OPERAND_FLOAT : WL_PLAN_AGG_OPERAND_SCALAR)
        && reduce->agg_result_type == (test_case->floating
            ? WL_PLAN_AGG_OPERAND_FLOAT : WL_PLAN_AGG_OPERAND_SCALAR));
    wl_columnar_memory_governor_t *governor =
        wl_columnar_memory_governor_ref_get(f.session->memory_governor);
    uint64_t reserved = wl_columnar_memory_reserved(governor);
    col_rel_t **registry = f.session->rels;
    uint32_t registry_count = f.session->nrels;
    col_rel_t *source = session_find_rel(f.session, "input");
    CHECK(source && source->nrows == 4096 && source->ncols == 2);
    if (test_case->floating)
        CHECK(source->column_types
            && source->column_types[0] == WIRELOG_TYPE_INT64
            && source->column_types[1] == WIRELOG_TYPE_FLOAT);
    const int64_t *source_keys = source->columns[0];
    const int64_t *source_values = source->columns[1];
    entry_numeric_reduce_probe_t probe = {.fixture = &f,
                                          .phase47_last_progress = UINT64_MAX};
    entry_numeric_reduce_probe = &probe;
    wl_columnar_ops_test_reduce_attempt_checkpoint =
        entry_numeric_reduce_checkpoint;
    entry_complete(&f);
    wl_columnar_ops_test_reduce_attempt_checkpoint = NULL;
    entry_numeric_reduce_probe = NULL;

    entry_numeric_reduce_trial_t trial = {
        .phase46_hits = probe.phase46_hits,
        .phase47_hits = probe.phase47_hits,
        .phase47_last_progress = probe.phase47_last_progress,
        .target_seen = probe.target_seen,
        .committed = f.reply.committed
    };
    if (f.reply.execution_result == WL_EVALUATION_CONTROL_WORK_LIMIT) {
        CHECK(!f.reply.committed && !session_find_rel(f.session, "output")
            && session_rel_hash_lookup(f.session, "input") == source
            && f.session->rels == registry && f.session->nrels == registry_count
            && source->columns[0] == source_keys
            && source->columns[1] == source_values && source->nrows == 4096
            && wl_columnar_memory_reserved(governor) == reserved);
        for (uint32_t i = 0; i < 4096; ++i)
            CHECK(source_keys[i] == (int64_t)(i % 4)
                && source_values[i] == entry_numeric_reduce_input_value(i,
                test_case->floating));
    } else {
        CHECK(!f.reply.execution_result && f.reply.committed);
        entry_numeric_reduce_assert_output(
            session_rel_hash_lookup(f.session, "output"), test_case);
    }
    if (require_success)
        CHECK(!f.reply.execution_result && f.reply.committed
            && trial.phase46_hits == 4 && trial.phase47_hits == 4092
            && trial.phase47_last_progress == 4095);
    else if (!trial.target_seen)
        CHECK(f.reply.execution_result == WL_EVALUATION_CONTROL_WORK_LIMIT);

    entry_finish_original(&f);
    wl_evaluation_control_report_t report;
    CHECK(!wl_evaluation_control_report(f.operation, &report)
        && report.attempt_id == f.id && !report.cleanup_status);
    trial.consumed = report.consumed;
    trial.result = report.result;
    trial.stop_reason = report.stop_reason;
    trial.cleanup_status = report.cleanup_status;
    entry_destroy(&f);
    return trial;
}

static void
test_entry_generated_grouped_numeric_reduce_work_limit(void)
{
    for (unsigned i = 0; i < sizeof(entry_numeric_reduce_cases)
        / sizeof(entry_numeric_reduce_cases[0]); ++i) {
        const entry_numeric_reduce_case_t *test_case =
            &entry_numeric_reduce_cases[i];
        const entry_numeric_reduce_trial_t high = entry_numeric_reduce_trial(
            test_case, UINT64_C(1) << 30, true);
        uint64_t low = 1, upper = UINT64_C(1) << 30;
        while (low < upper) {
            uint64_t mid = low + (upper - low) / 2;
            entry_numeric_reduce_trial_t trial = entry_numeric_reduce_trial(
                test_case, mid, false);
            if (trial.target_seen) upper = mid;
            else low = mid + 1;
        }
        const uint64_t limit = low;
        const entry_numeric_reduce_trial_t below = entry_numeric_reduce_trial(
            test_case, limit - 1, false);
        const entry_numeric_reduce_trial_t boundary =
            entry_numeric_reduce_trial(test_case, limit, false);
        const entry_numeric_reduce_trial_t repeat =
            entry_numeric_reduce_trial(test_case, limit, false);
        CHECK(high.committed && high.result == 0
            && !below.target_seen && below.phase47_last_progress == 1022
            && below.result == WL_EVALUATION_CONTROL_WORK_LIMIT
            && below.stop_reason == WL_EVALUATION_CONTROL_WORK_LIMIT);
        CHECK(boundary.target_seen
            && boundary.phase47_last_progress == 1023
            && boundary.phase47_hits == 1020
            && boundary.result == WL_EVALUATION_CONTROL_WORK_LIMIT
            && boundary.stop_reason == WL_EVALUATION_CONTROL_WORK_LIMIT);
        CHECK(repeat.target_seen && repeat.phase47_last_progress == 1023
            && repeat.phase47_hits == boundary.phase47_hits
            && repeat.result == boundary.result
            && repeat.consumed == boundary.consumed
            && repeat.stop_reason == boundary.stop_reason
            && repeat.cleanup_status == boundary.cleanup_status);

        int64_t rows[4096 * 2];
        if (test_case->floating) entry_numeric_reduce_fill_float_rows(rows);
        else entry_numeric_reduce_fill_rows(rows);
        entry_input_t input = {"input", rows, 4096, 2};
        entry_fixture_t f;
        entry_init_inputs(&f, test_case->source, &input, 1, limit);
        entry_complete(&f);
        CHECK(f.reply.execution_result == WL_EVALUATION_CONTROL_WORK_LIMIT
            && !f.reply.committed && !session_find_rel(f.session, "output"));
        const uint64_t stopped_id = f.id;
        entry_finish_original(&f);
        CHECK(!wl_evaluation_control_reset(f.operation));
        CHECK(!wl_evaluation_control_configure(f.operation, 0));
        CHECK(!wl_evaluation_control_begin(f.operation,
            f.session->base.operation_admission));
        f.id = wl_evaluation_control_active_attempt_id(f.operation);
        CHECK(f.id && f.id != stopped_id);
        f.previous.previous_valid = false;
        f.reply.kind = WL_COLUMNAR_EVAL_SERIAL_FRAMED_REPLY_REJECTED;
        entry_complete(&f);
        CHECK(!f.reply.execution_result && f.reply.committed);
        entry_numeric_reduce_assert_output(
            session_rel_hash_lookup(f.session, "output"), test_case);
        entry_compare_inputs(&f, test_case->source, &input, 1);
        entry_destroy(&f);
    }
}

static void
entry_until(entry_fixture_t *f, wl_columnar_eval_serial_framed_phase_t phase)
{
    unsigned turns = 0;
    while (!entry_context(f) || entry_context(f)->phase != phase) {
        CHECK(++turns < 200000
            && f->reply.kind != WL_COLUMNAR_EVAL_SERIAL_FRAMED_REPLY_TERMINAL);
        CHECK(!entry_turn(f, false, 0));
    }
}

/* The controlled framed bootstrap is not a bounded JOIN: with
 * join_batch_bytes set it refuses with ENOTSUP before taking a frame,
 * admitting a byte or touching the output, and leaves the operation's
 * attempt active.  The refusal still leaves BOOTSTRAP_RECEIPT in
 * reply.kind, so a host must act on the protocol rc.  Strict mode alone
 * does not refuse: the guard reads the byte knob. */
static void
test_entry_refuses_join_batch_knob(void)
{
    entry_fixture_t f; entry_init(&f, entry_simple, entry_rows, 4, 1, 0);
    wl_columnar_memory_governor_t *g = wl_columnar_memory_governor_ref_get(
        f.session->memory_governor);
    uint64_t baseline = wl_columnar_memory_reserved(g);
    f.session->join_batch_bytes = 224;
    /* One ADVANCE built as entry_turn builds it; entry_turn itself would
     * record the receipt for a later turn to consume. */
    grant_t *grant = entry_grant(&f, 0);
    wl_columnar_eval_serial_framed_host_request_t request = f.previous;
    request.funding = grant->control; request.funding_id = grant->id;
    request.operation = f.operation; request.operation_id = f.id;
    request.operation_identity = f.operation_identity;
    request.action = WL_COLUMNAR_EVAL_SERIAL_FRAMED_ADVANCE;
    request.reply = &f.reply;
    CHECK(entry_host(&f, &request, grant) == ENOTSUP);
    wl_evaluation_control_report_t report;
    CHECK(!wl_evaluation_control_report(grant->control, &report)
        && report.attempt_id == grant->id && !report.cleanup_status
        && !wl_evaluation_control_active_attempt_id(grant->control));
    CHECK(!entry_context(&f) && !f.session->cleanup_active
        && !f.session->cleanup_pending && !f.session->cleanup_reserved_bytes
        && !session_find_rel(f.session, "output")
        && wl_columnar_memory_reserved(g) == baseline
        && wl_evaluation_control_active_attempt_id(f.operation) == f.id
        && f.session->join_batch_bytes == 224);
    f.session->join_batch_bytes = 0;
    f.session->join_batch_strict = true;
    CHECK(!entry_turn(&f, false, 0));
    CHECK(f.reply.kind == WL_COLUMNAR_EVAL_SERIAL_FRAMED_REPLY_MORE
        && entry_context(&f));
    f.session->join_batch_strict = false;
    entry_complete(&f);
    entry_destroy(&f);
}

static void
test_entry_receipts(void)
{
    entry_fixture_t f; entry_init(&f, entry_simple, entry_rows, 4, 1, 0);
    wl_columnar_memory_governor_t *g = wl_columnar_memory_governor_ref_get(
        f.session->memory_governor);
    uint64_t baseline = wl_columnar_memory_reserved(g);
    CHECK(entry_turn(&f, false, 383) == WL_EVALUATION_CONTROL_WORK_LIMIT);
    CHECK(f.reply.kind == WL_COLUMNAR_EVAL_SERIAL_FRAMED_REPLY_REJECTED
        && !f.session->cleanup_active &&
        wl_columnar_memory_reserved(g) == baseline);
    /* C384 succeeds, A's distinct384 refuses after actual controlled frame
     * allocation. The newly empty frame must close before this real return. */
    CHECK(entry_turn(&f, false, 767) == WL_EVALUATION_CONTROL_WORK_LIMIT);
    CHECK(f.reply.kind == WL_COLUMNAR_EVAL_SERIAL_FRAMED_REPLY_BOOTSTRAP_RECEIPT
        && !f.session->cleanup_active && !f.session->cleanup_pending
        && wl_columnar_memory_reserved(g) == baseline);
    wl_evaluation_control_t *prior = f.previous.previous_funding;
    uint64_t prior_id = f.previous.previous_funding_id;
    CHECK(entry_turn(&f, true, 0) == ENOENT);
    CHECK(f.previous.previous_valid && f.previous.previous_funding == prior
        && f.previous.previous_funding_id == prior_id);
    CHECK(entry_turn(&f, false, 383) == WL_EVALUATION_CONTROL_WORK_LIMIT);
    CHECK(f.previous.previous_valid && f.previous.previous_funding == prior
        && f.previous.previous_funding_id == prior_id);
    CHECK(!entry_turn(&f, false, 0));
    CHECK(f.reply.kind == WL_COLUMNAR_EVAL_SERIAL_FRAMED_REPLY_MORE
        && !f.previous.previous_valid && !f.session->cleanup_active);
    entry_until(&f, WL_COLUMNAR_EVAL_SERIAL_FRAMED_CHILD);
    /* No remaining grant for composition after actual C384+A384. */
    CHECK(entry_turn(&f, false, 768) == WL_EVALUATION_CONTROL_WORK_LIMIT);
    CHECK(entry_context(&f)->phase == WL_COLUMNAR_EVAL_SERIAL_FRAMED_PENDING);
    entry_outer_guards(&f);
    prior = f.previous.previous_funding;
    prior_id = f.previous.previous_funding_id;
    CHECK(!entry_turn(&f, true, 0));
    CHECK(f.reply.kind == WL_COLUMNAR_EVAL_SERIAL_FRAMED_REPLY_STATUS
        && f.reply.status.phase == WL_COLUMNAR_EVAL_SERIAL_FRAMED_PENDING
        && f.previous.previous_funding == prior
        && f.previous.previous_funding_id == prior_id);
    CHECK(entry_turn(&f, false, 767) == WL_EVALUATION_CONTROL_WORK_LIMIT);
    CHECK(f.previous.previous_valid && f.previous.previous_funding == prior
        && entry_context(&f)->pending_funding == prior);
    entry_complete(&f);
    CHECK(f.reply.committed && !f.reply.execution_result);
    entry_compare(&f, entry_simple, entry_rows, 4, 1); entry_destroy(&f);
}

static bool
entry_composed_progress_unchanged(
    const wl_columnar_eval_plan_numeric_attempt_t *a,
    const wl_columnar_eval_plan_numeric_attempt_t *b)
{
    return a->phase == b->phase && a->pending_action == b->pending_action
           && a->cursor == b->cursor && a->completed == b->completed
           && a->semantic_result == b->semantic_result
           && a->protocol_result == b->protocol_result
           && a->abort_requested == b->abort_requested
           && a->control == b->control && a->attempt_id == b->attempt_id
           && a->frame == b->frame && a->session == b->session
           && a->plan == b->plan && a->lftj.phase == b->lftj.phase
           && a->lftj.semantic_result == b->lftj.semantic_result
           && a->child_status.progress == b->child_status.progress
           && a->child_status.execution_result ==
           b->child_status.execution_result
           && a->child_status.cleanup_result == b->child_status.cleanup_result
           && a->child_status.semantic_result == b->child_status.semantic_result
           && a->child_status.committed == b->child_status.committed;
}

static void
test_entry_abort_and_unsupported_abort(void)
{
    entry_fixture_t supported;
    entry_init(&supported, entry_simple, entry_rows, 4, 1, 0);
    CHECK(!entry_turn(&supported, false, 0));
    CHECK(entry_context(&supported)->phase ==
        WL_COLUMNAR_EVAL_SERIAL_FRAMED_LOOKUP
        && entry_context(&supported)->abort_supported);
    CHECK(!entry_turn_action(&supported,
        WL_COLUMNAR_EVAL_SERIAL_FRAMED_ABORT, 0));
    CHECK(entry_context(&supported)->abort_requested
        && entry_context(&supported)->primary_result ==
        WL_EVALUATION_CONTROL_CANCELLED);
    entry_complete(&supported);
    CHECK(supported.reply.kind == WL_COLUMNAR_EVAL_SERIAL_FRAMED_REPLY_TERMINAL
        && supported.reply.execution_result == WL_EVALUATION_CONTROL_CANCELLED
        && !supported.reply.committed && !session_find_rel(supported.session,
        "output"));
    entry_finish_original(&supported);
    entry_destroy(&supported);

    static const char join_source[] =
        ".decl input(x:int64)\n.decl rhs(x:int64)\n"
        ".decl output(x:int64)\noutput(x) :- input(x), rhs(x).\n";
    const entry_input_t inputs[] = {
        {"input", entry_rows, 4, 1}, {"rhs", entry_rows, 4, 1}
    };
    entry_fixture_t join_abort;
    entry_init_inputs(&join_abort, join_source, inputs, 2, 0);
    CHECK(!entry_turn(&join_abort, false, 0));
    entry_until(&join_abort, WL_COLUMNAR_EVAL_SERIAL_FRAMED_CHILD);
    wl_columnar_eval_serial_framed_attempt_t *ctx = entry_context(&join_abort);
    CHECK(ctx && ctx->abort_supported
        && ctx->phase == WL_COLUMNAR_EVAL_SERIAL_FRAMED_CHILD);
    CHECK(!entry_turn_action(&join_abort,
        WL_COLUMNAR_EVAL_SERIAL_FRAMED_ABORT, 0));
    CHECK(entry_context(&join_abort)->abort_requested);
    entry_complete(&join_abort);
    CHECK(join_abort.reply.execution_result == WL_EVALUATION_CONTROL_CANCELLED
        && !join_abort.reply.committed
        && !session_find_rel(join_abort.session, "output"));
    entry_finish_original(&join_abort);
    entry_destroy(&join_abort);

    entry_fixture_t unsupported_pending;
    entry_init_inputs(&unsupported_pending, join_source, inputs, 2, 0);
    CHECK(!entry_turn(&unsupported_pending, false, 0));
    entry_until(&unsupported_pending, WL_COLUMNAR_EVAL_SERIAL_FRAMED_CHILD);
    CHECK(!entry_turn(&unsupported_pending, false, 0));
    ctx = entry_context(&unsupported_pending);
    CHECK(ctx->phase == WL_COLUMNAR_EVAL_SERIAL_FRAMED_PENDING
        && ctx->abort_supported);
    wl_columnar_eval_plan_numeric_phase_t child_phase = ctx->child.phase;
    CHECK(!entry_turn_action(&unsupported_pending,
        WL_COLUMNAR_EVAL_SERIAL_FRAMED_ABORT, 0));
    CHECK(entry_context(&unsupported_pending) == ctx
        && ctx->phase == WL_COLUMNAR_EVAL_SERIAL_FRAMED_CHILD
        && !ctx->pending_funding && !ctx->pending_funding_id
        && ctx->child.phase == child_phase && ctx->abort_requested);
    entry_complete(&unsupported_pending);
    CHECK(unsupported_pending.reply.execution_result ==
        WL_EVALUATION_CONTROL_CANCELLED && !unsupported_pending.reply.committed
        && !session_find_rel(unsupported_pending.session, "output"));
    entry_finish_original(&unsupported_pending);
    entry_destroy(&unsupported_pending);

    entry_fixture_t nested;
    entry_init(&nested, entry_generated_map, entry_rows, 4, 1, 0);
    CHECK(!entry_turn(&nested, false, 0));
    entry_until(&nested, WL_COLUMNAR_EVAL_SERIAL_FRAMED_CHILD);
    unsigned turns = 0;
    while (entry_context(&nested)->child.phase !=
        WL_COLUMNAR_EVAL_PLAN_NUMERIC_COMPOSE_PENDING) {
        CHECK(++turns < 200000);
        CHECK(!entry_turn(&nested, false, 0));
    }
    CHECK(entry_context(&nested)->phase ==
        WL_COLUMNAR_EVAL_SERIAL_FRAMED_PENDING);
    /* First consume the outer receipt for the child step that produced the
     * child PENDING result. A second step now consumes that inner result and
     * creates the nested framed receipt we exercise below. */
    CHECK(!entry_turn_action(&nested,
        WL_COLUMNAR_EVAL_SERIAL_FRAMED_ADVANCE, 0));
    CHECK(entry_context(&nested)->phase ==
        WL_COLUMNAR_EVAL_SERIAL_FRAMED_CHILD
        && entry_context(&nested)->child.phase ==
        WL_COLUMNAR_EVAL_PLAN_NUMERIC_COMPOSE_PENDING);
    CHECK(!entry_turn_action(&nested,
        WL_COLUMNAR_EVAL_SERIAL_FRAMED_ADVANCE, 0));
    ctx = entry_context(&nested);
    CHECK(ctx->phase == WL_COLUMNAR_EVAL_SERIAL_FRAMED_PENDING
        && ctx->pending_inner_consume
        && ctx->pending_funding == nested.previous.previous_funding
        && ctx->pending_funding_id == nested.previous.previous_funding_id);
    wl_columnar_eval_plan_numeric_attempt_t child_before = ctx->child;
    wl_evaluation_control_t *pending_grant = nested.previous.previous_funding;
    uint64_t pending_grant_id = nested.previous.previous_funding_id;
    wl_columnar_eval_serial_framed_host_reply_kind_t pending_kind =
        nested.previous.previous_kind;
    int pending_protocol = nested.previous.previous_protocol;

    /* A stale tuple cannot consume the outer PENDING receipt or latch abort. */
    grant_t *wrong_grant = entry_grant(&nested, 0);
    wl_columnar_eval_serial_framed_host_request_t wrong = nested.previous;
    wrong.funding = wrong_grant->control;
    wrong.funding_id = wrong_grant->id;
    wrong.operation = nested.operation;
    wrong.operation_id = nested.id;
    wrong.operation_identity = nested.operation_identity;
    wrong.action = WL_COLUMNAR_EVAL_SERIAL_FRAMED_ABORT;
    wrong.previous_funding_id++;
    wrong.reply = &nested.reply;
    CHECK(entry_host(&nested, &wrong, wrong_grant) == EINVAL);
    CHECK(ctx->phase == WL_COLUMNAR_EVAL_SERIAL_FRAMED_PENDING
        && !ctx->abort_requested
        && ctx->pending_funding == pending_grant
        && ctx->pending_funding_id == pending_grant_id
        && entry_composed_progress_unchanged(&child_before, &ctx->child)
        && nested.previous.previous_valid
        && nested.previous.previous_funding == pending_grant
        && nested.previous.previous_funding_id == pending_grant_id
        && nested.previous.previous_kind == pending_kind
        && nested.previous.previous_protocol == pending_protocol);

    /* Refusing the fresh outer grant also leaves both pending layers intact. */
    CHECK(entry_turn_action(&nested,
        WL_COLUMNAR_EVAL_SERIAL_FRAMED_ABORT, 383)
        == WL_EVALUATION_CONTROL_WORK_LIMIT);
    CHECK(ctx->phase == WL_COLUMNAR_EVAL_SERIAL_FRAMED_PENDING
        && !ctx->abort_requested
        && ctx->pending_funding == pending_grant
        && ctx->pending_funding_id == pending_grant_id
        && entry_composed_progress_unchanged(&child_before, &ctx->child)
        && nested.previous.previous_valid
        && nested.previous.previous_funding == pending_grant
        && nested.previous.previous_funding_id == pending_grant_id
        && nested.previous.previous_kind == pending_kind
        && nested.previous.previous_protocol == pending_protocol);

    /* The correct ABORT consumes only the framed receipt. It does not run
     * cleanup in the same request; the next request first latches child stop. */
    CHECK(!entry_turn_action(&nested,
        WL_COLUMNAR_EVAL_SERIAL_FRAMED_ABORT, 0));
    CHECK(ctx->abort_requested
        && ctx->phase == WL_COLUMNAR_EVAL_SERIAL_FRAMED_CHILD
        && !ctx->pending_funding && !ctx->pending_funding_id
        && ctx->child.phase == child_before.phase
        && ctx->child.cursor == child_before.cursor
        && ctx->child.completed == child_before.completed);
    CHECK(!entry_turn_action(&nested,
        WL_COLUMNAR_EVAL_SERIAL_FRAMED_ABORT, 0));
    CHECK(ctx->abort_requested && ctx->child.abort_requested);
    CHECK(ctx->phase == WL_COLUMNAR_EVAL_SERIAL_FRAMED_CHILD);
    CHECK(ctx->pending_funding == NULL);
    CHECK(ctx->pending_funding_id == 0);
    CHECK(ctx->child.phase == child_before.phase
        && ctx->child.cursor == child_before.cursor
        && ctx->child.completed == child_before.completed);
    entry_complete(&nested);
    CHECK(nested.reply.execution_result == WL_EVALUATION_CONTROL_CANCELLED
        && !nested.reply.committed);
    entry_finish_original(&nested);
    entry_destroy(&nested);
}

static void
test_entry_abort_publication_cutoff(void)
{
    entry_fixture_t before;
    entry_init(&before, entry_simple, entry_rows, 4, 1, 0);
    CHECK(!entry_turn(&before, false, 0));
    entry_until(&before, WL_COLUMNAR_EVAL_SERIAL_FRAMED_READY);
    CHECK(!entry_turn(&before, false, 0));
    wl_columnar_eval_serial_framed_attempt_t *ctx = entry_context(&before);
    CHECK(ctx->phase == WL_COLUMNAR_EVAL_SERIAL_FRAMED_IMAGE
        && !ctx->publication.committed);
    unsigned turns = 0;
    while (ctx->publication.phase !=
        WL_COLUMNAR_SESSION_HASH_REGISTRY_CUTOFF) {
        CHECK(++turns < 200000 && !entry_turn(&before, false, 0));
    }
    CHECK(!entry_turn_action(&before, WL_COLUMNAR_EVAL_SERIAL_FRAMED_ABORT, 0));
    entry_complete(&before);
    CHECK(before.reply.execution_result == WL_EVALUATION_CONTROL_CANCELLED
        && !before.reply.committed
        && !session_rel_hash_lookup(before.session, "output"));
    entry_finish_original(&before);
    entry_destroy(&before);

    entry_fixture_t after;
    entry_init(&after, entry_simple, entry_rows, 4, 1, 0);
    CHECK(!entry_turn(&after, false, 0));
    entry_until(&after, WL_COLUMNAR_EVAL_SERIAL_FRAMED_READY);
    CHECK(!entry_turn(&after, false, 0));
    ctx = entry_context(&after);
    turns = 0;
    while (!ctx->publication.committed)
        CHECK(++turns < 200000 && !entry_turn(&after, false, 0));
    col_rel_t *published = session_rel_hash_lookup(after.session, "output");
    CHECK(published && !entry_turn_action(&after,
        WL_COLUMNAR_EVAL_SERIAL_FRAMED_ABORT, 0));
    entry_complete(&after);
    CHECK(after.reply.execution_result == WL_EVALUATION_CONTROL_CANCELLED
        && after.reply.committed
        && session_rel_hash_lookup(after.session, "output") == published);
    entry_finish_original(&after);
    entry_destroy(&after);
}

static void
test_entry_receipt_only_continuation(void)
{
    entry_fixture_t f;
    entry_init(&f, entry_simple, entry_rows, 4, 1, 0);
    wl_columnar_eval_stack_cleanup_frame_t *frame = NULL;
    wl_columnar_eval_cleanup_receipt_key_t key;
    CHECK(!wl_columnar_eval_stack_cleanup_begin_receipted_attempt_controlled(
            f.session, &frame, f.operation, f.id, f.operation_identity, &key));
    CHECK(!wl_columnar_eval_stack_cleanup_receipt_prepare(frame, &key, 37,
        true));
    col_rel_t *owned = NULL;
    CHECK(!col_rel_deep_copy(session_find_rel(f.session, "input"), &owned,
        NULL));
    wl_columnar_source_access_reader_t reader = {0};
    CHECK(!col_rel_source_reader_acquire(owned, &reader));
    eval_stack_t *stack = wl_columnar_eval_stack_cleanup_stack(frame);
    CHECK(!eval_stack_push(stack, owned, true));
    wl_columnar_eval_cleanup_outcome_t outcome;
    CHECK(wl_columnar_eval_stack_cleanup_finish_receipted(&frame, &key,
        &outcome) == EBUSY && !frame
        && outcome == WL_COLUMNAR_EVAL_CLEANUP_OUTCOME_TRANSFERRED_TO_PENDING);
    CHECK(!f.session->cleanup_active && f.session->cleanup_pending_count == 1);

    CHECK(!entry_receipt_turn(&f, WL_COLUMNAR_EVAL_SERIAL_FRAMED_STATUS,
        &key));
    CHECK(f.reply.kind ==
        WL_COLUMNAR_EVAL_SERIAL_FRAMED_REPLY_TERMINAL_CLEANUP_PENDING
        && f.reply.execution_result == 37 && f.reply.committed
        && f.reply.cleanup_result == EBUSY);
    CHECK(entry_receipt_turn(&f, WL_COLUMNAR_EVAL_SERIAL_FRAMED_ABORT, &key)
        == EBUSY);
    CHECK(f.reply.kind ==
        WL_COLUMNAR_EVAL_SERIAL_FRAMED_REPLY_TERMINAL_CLEANUP_PENDING
        && f.reply.execution_result == 37 && f.reply.committed);
    CHECK(!col_rel_source_reader_release(&reader));
    CHECK(!entry_receipt_turn(&f,
        WL_COLUMNAR_EVAL_SERIAL_FRAMED_RECEIPT_RETRY, &key));
    CHECK(f.reply.kind == WL_COLUMNAR_EVAL_SERIAL_FRAMED_REPLY_TERMINAL
        && f.reply.execution_result == 37 && f.reply.committed
        && !f.reply.cleanup_result && !f.session->cleanup_pending);
    CHECK(!entry_receipt_turn(&f,
        WL_COLUMNAR_EVAL_SERIAL_FRAMED_RECEIPT_ACK, &key));
    CHECK(f.reply.kind == WL_COLUMNAR_EVAL_SERIAL_FRAMED_REPLY_TERMINAL
        && f.reply.execution_result == 37 && f.reply.committed);
    CHECK(entry_receipt_turn(&f, WL_COLUMNAR_EVAL_SERIAL_FRAMED_STATUS, &key)
        == ENOENT);
    entry_finish_original(&f);
    entry_destroy(&f);
}

static void
entry_receipt_ack_funded_turn(entry_fixture_t *f,
    const wl_columnar_eval_cleanup_receipt_key_t *key, uint64_t limit,
    int protocol, int result, uint64_t consumed)
{
    grant_t grant = {0};
    grant.control = control_new(limit, &grant.owner);
    CHECK(!wl_evaluation_control_begin(grant.control, &grant.owner));
    grant.id = wl_evaluation_control_active_attempt_id(grant.control);
    wl_columnar_eval_cleanup_receipt_ack_result_t ack =
        wl_columnar_eval_stack_cleanup_receipt_ack_funded(f->session, key,
            grant.control, grant.id);
    CHECK(ack.protocol == protocol && ack.execution_result == result);
    (void)wl_evaluation_control_finish(grant.control, &grant.owner, 0, 0);
    wl_evaluation_control_report_t report;
    CHECK(!wl_evaluation_control_report(grant.control, &report)
        && report.attempt_id == grant.id && report.consumed == consumed);
    CHECK(!wl_evaluation_control_detach(grant.control, &grant.owner));
    wl_evaluation_control_release(grant.control);
}

static void
test_entry_receipt_pool_position(unsigned peer_count)
{
    entry_fixture_t f;
    entry_init(&f, entry_simple, entry_rows, 4, 1, 0);
    CHECK(peer_count < WL_COLUMNAR_EVAL_STACK_CLEANUP_MAX_FRAMES);
    wl_columnar_eval_cleanup_receipt_key_t peers[
        WL_COLUMNAR_EVAL_STACK_CLEANUP_MAX_FRAMES];
    for (unsigned i = 0; i < peer_count; ++i)
        CHECK(!wl_columnar_eval_stack_cleanup_receipt_reserve(f.session,
            f.id, f.operation_identity, &peers[i]));
    uint64_t reserved = wl_columnar_memory_reserved(
        wl_columnar_memory_governor_ref_get(f.governor));
    wl_columnar_eval_stack_cleanup_frame_t *frame = NULL;
    wl_columnar_eval_cleanup_receipt_key_t key;
    CHECK(!wl_columnar_eval_stack_cleanup_begin_receipted_attempt_controlled(
            f.session, &frame, f.operation, f.id, f.operation_identity, &key));
    CHECK(f.session->cleanup_receipts[peer_count].key.receipt_id ==
        key.receipt_id);
    CHECK(wl_columnar_eval_stack_cleanup_receipt_frame_birth_index_bind(frame,
        &key) == EINVAL);
    wl_columnar_eval_cleanup_receipt_key_t unchanged_key;
    CHECK(!wl_columnar_eval_stack_cleanup_receipt_key_for_frame(frame,
        &unchanged_key)
        && foundation_key_equal(&key, &unchanged_key));
    entry_receipt_ack_funded_turn(&f, &key, 383,
        WL_EVALUATION_CONTROL_WORK_LIMIT, 0, 0);
    entry_receipt_ack_funded_turn(&f, &key, 384, EBUSY, 0, 384);
    CHECK(!wl_columnar_eval_stack_cleanup_receipt_prepare(frame, &key, 37,
        true));
    col_rel_t *owned = NULL;
    CHECK(!col_rel_deep_copy(session_find_rel(f.session, "input"), &owned,
        NULL));
    wl_columnar_source_access_reader_t reader = {0};
    CHECK(!col_rel_source_reader_acquire(owned, &reader));
    CHECK(!eval_stack_push(wl_columnar_eval_stack_cleanup_stack(frame), owned,
        true));
    wl_columnar_eval_cleanup_outcome_t outcome;
    CHECK(wl_columnar_eval_stack_cleanup_finish_receipted(&frame, &key,
        &outcome) == EBUSY && !frame
        && outcome == WL_COLUMNAR_EVAL_CLEANUP_OUTCOME_TRANSFERRED_TO_PENDING);
    entry_receipt_ack_funded_turn(&f, &key, 383,
        WL_EVALUATION_CONTROL_WORK_LIMIT, 0, 0);
    entry_receipt_ack_funded_turn(&f, &key, 384, EBUSY, 0, 384);
    const wl_columnar_eval_serial_framed_host_action_t actions[] = {
        WL_COLUMNAR_EVAL_SERIAL_FRAMED_STATUS,
        WL_COLUMNAR_EVAL_SERIAL_FRAMED_RECEIPT_ACK,
        WL_COLUMNAR_EVAL_SERIAL_FRAMED_RECEIPT_RETRY,
        WL_COLUMNAR_EVAL_SERIAL_FRAMED_ABORT
    };
    uint64_t consumed;
    for (unsigned i = 0; i < sizeof(actions) / sizeof(actions[0]); ++i) {
        CHECK(entry_receipt_turn_limit(&f, actions[i], &key, 383,
            &consumed) == WL_EVALUATION_CONTROL_WORK_LIMIT && !consumed);
        wl_columnar_eval_cleanup_receipt_t receipt;
        CHECK(!wl_columnar_eval_stack_cleanup_receipt_read(f.session, &key,
            &receipt) &&
            receipt.state == WL_COLUMNAR_EVAL_CLEANUP_RECEIPT_TRANSFERRED
            && receipt.result == 37 && f.session->cleanup_pending_count == 1);
    }
    for (unsigned field = 0; field < 3; ++field) {
        wl_columnar_eval_cleanup_receipt_key_t missing = key;
        if (field == 0) ++missing.receipt_id;
        else if (field == 1) ++missing.plan_epoch;
        else ++missing.session_generation;
        CHECK(entry_receipt_turn_limit(&f,
            WL_COLUMNAR_EVAL_SERIAL_FRAMED_STATUS,
            &missing, 383, &consumed) == ENOENT && !consumed);
    }
    entry_receipt_ack_funded_turn(&f, NULL, 383, ENOENT, 0, 0);
    for (unsigned field = 0; field < 5; ++field) {
        wl_columnar_eval_cleanup_receipt_key_t missing = key;
        if (field == 0) ++missing.receipt_id;
        else if (field == 1) ++missing.session_generation;
        else if (field == 2) ++missing.plan_epoch;
        else if (field == 3) ++missing.operation_attempt_id;
        else ++missing.operation_id;
        entry_receipt_ack_funded_turn(&f, &missing, 383, ENOENT, 0, 0);
    }
    CHECK(!entry_receipt_turn_limit(&f, WL_COLUMNAR_EVAL_SERIAL_FRAMED_STATUS,
        &key, 384, &consumed) && consumed == 384
        && f.reply.kind ==
        WL_COLUMNAR_EVAL_SERIAL_FRAMED_REPLY_TERMINAL_CLEANUP_PENDING);
    CHECK(entry_receipt_turn_limit(&f,
        WL_COLUMNAR_EVAL_SERIAL_FRAMED_RECEIPT_ACK,
        &key, 384, &consumed) == EBUSY && consumed == 384);
    CHECK(entry_receipt_turn_limit(&f,
        WL_COLUMNAR_EVAL_SERIAL_FRAMED_RECEIPT_RETRY,
        &key, 384, &consumed) == EBUSY && consumed == 384
        && f.session->cleanup_pending_count == 1);
    CHECK(!col_rel_source_reader_release(&reader));
    CHECK(!entry_receipt_turn_limit(&f,
        WL_COLUMNAR_EVAL_SERIAL_FRAMED_RECEIPT_RETRY,
        &key, 384, &consumed) && consumed == 384
        && f.reply.kind == WL_COLUMNAR_EVAL_SERIAL_FRAMED_REPLY_TERMINAL
        && f.reply.execution_result == 37 && f.reply.committed
        && !f.session->cleanup_pending && !f.session->cleanup_reserved_bytes);
    CHECK(entry_receipt_turn_limit(&f,
        WL_COLUMNAR_EVAL_SERIAL_FRAMED_RECEIPT_ACK,
        &key, 383, &consumed) == WL_EVALUATION_CONTROL_WORK_LIMIT && !consumed);
    wl_columnar_eval_cleanup_receipt_ack_result_t ack =
        wl_columnar_eval_stack_cleanup_receipt_ack_funded(f.session, &key,
            f.operation, f.id);
    CHECK(ack.protocol == EINVAL && !ack.execution_result);
    ack = wl_columnar_eval_stack_cleanup_receipt_ack_funded(f.session, &key,
            NULL, 0);
    CHECK(ack.protocol == EINVAL && !ack.execution_result);
    grant_t *grant = entry_grant(&f, 384);
    uint64_t old_id = grant->id;
    CHECK(!wl_evaluation_control_finish(grant->control, &grant->owner, 0, 0));
    ack = wl_columnar_eval_stack_cleanup_receipt_ack_funded(f.session, &key,
            grant->control, old_id);
    CHECK(ack.protocol == EINVAL && !ack.execution_result);
    CHECK(!wl_evaluation_control_reset(grant->control)
        && !wl_evaluation_control_begin(grant->control, &grant->owner));
    grant->id = wl_evaluation_control_active_attempt_id(grant->control);
    CHECK(grant->id != old_id);
    ack = wl_columnar_eval_stack_cleanup_receipt_ack_funded(f.session, &key,
            grant->control, old_id);
    CHECK(ack.protocol == EINVAL && !ack.execution_result);
    CHECK(!wl_evaluation_control_test_active_consumed(grant->control,
        grant->id, &consumed) && !consumed);
    wl_evaluation_control_request_cancel(grant->control);
    ack = wl_columnar_eval_stack_cleanup_receipt_ack_funded(f.session, &key,
            grant->control, grant->id);
    CHECK(ack.protocol == WL_EVALUATION_CONTROL_CANCELLED
        && !ack.execution_result);
    CHECK(wl_evaluation_control_finish(grant->control, &grant->owner, 0, 0)
        == WL_EVALUATION_CONTROL_CANCELLED);
    wl_evaluation_control_report_t report;
    CHECK(!wl_evaluation_control_report(grant->control, &report)
        && !report.consumed);
    wl_columnar_eval_cleanup_receipt_t receipt;
    CHECK(!wl_columnar_eval_stack_cleanup_receipt_read(f.session, &key,
        &receipt) && receipt.state == WL_COLUMNAR_EVAL_CLEANUP_RECEIPT_FREED
        && receipt.result == 37);
    entry_receipt_ack_funded_turn(&f, &key, 383,
        WL_EVALUATION_CONTROL_WORK_LIMIT, 0, 0);
    entry_receipt_ack_funded_turn(&f, &key, 384, 0, 37, 384);
    entry_receipt_ack_funded_turn(&f, &key, 383, ENOENT, 0, 0);
    CHECK(entry_receipt_turn_limit(&f, WL_COLUMNAR_EVAL_SERIAL_FRAMED_STATUS,
        &key, 383, &consumed) == ENOENT && !consumed);
    wl_columnar_eval_cleanup_receipt_key_t reused;
    CHECK(!wl_columnar_eval_stack_cleanup_receipt_reserve(f.session, f.id,
        f.operation_identity, &reused) && reused.receipt_id != key.receipt_id);
    entry_receipt_ack_funded_turn(&f, &key, 383, ENOENT, 0, 0);
    CHECK(!wl_columnar_eval_stack_cleanup_receipt_release(f.session, &reused));
    for (unsigned i = 0; i < peer_count; ++i)
        CHECK(!wl_columnar_eval_stack_cleanup_receipt_release(f.session,
            &peers[i]));
    for (unsigned i = 0; i < WL_COLUMNAR_EVAL_STACK_CLEANUP_MAX_FRAMES; ++i)
        CHECK(f.session->cleanup_receipts[i].state ==
            WL_COLUMNAR_EVAL_CLEANUP_RECEIPT_FREE);
    CHECK(wl_columnar_memory_reserved(
            wl_columnar_memory_governor_ref_get(f.governor)) == reserved);
    entry_finish_original(&f);
    entry_destroy(&f);
}

/* Genuine issued keys and consumed frame owners; no pool/link/phase seeds. */
static void
generic_receipt_owners(wl_col_session_t *session, unsigned expected)
{
    unsigned owners = 0;
    for (unsigned i = 0; i < WL_COLUMNAR_EVAL_STACK_CLEANUP_MAX_FRAMES; ++i) {
        if (session->cleanup_pending_owners[i]) {
            CHECK(session->cleanup_receipts[i].state ==
                WL_COLUMNAR_EVAL_CLEANUP_RECEIPT_TRANSFERRED);
            ++owners;
        }
    }
    CHECK(owners == expected && session->cleanup_pending_count == expected);
}

static void
test_generic_receipt_pending32(unsigned target)
{
    entry_fixture_t f;
    entry_init(&f, entry_simple, entry_rows, 4, 1, 0);
    wl_columnar_memory_governor_t *g =
        wl_columnar_memory_governor_ref_get(f.governor);
    wl_columnar_memory_reservation_t peer;
    wl_columnar_memory_reservation_init(&peer);
    CHECK(wl_columnar_memory_reserve(g, 17, &peer) &&
        wl_columnar_memory_commit(&peer, &peer));
    uint64_t baseline = wl_columnar_memory_reserved(g);
    wl_columnar_eval_stack_cleanup_frame_t *frames[32] = {0};
    wl_columnar_eval_cleanup_receipt_key_t keys[32];
    wl_columnar_source_access_reader_t readers[32] = {0}, top_reader = {0};
    eval_stack_t *observed = NULL;
    col_rel_t *borrowed = source_new("borrowed", 1, 1, false, 9);
    for (unsigned i = 0; i < 32; ++i) {
        CHECK(
            !wl_columnar_eval_stack_cleanup_begin_receipted_attempt_controlled(
                f.session, &frames[i], f.operation, f.id, f.operation_identity,
                &keys[i]));
        CHECK(f.session->cleanup_receipts[i].key.receipt_id ==
            keys[i].receipt_id);
        col_rel_t *owned = NULL;
        CHECK(!col_rel_deep_copy(session_find_rel(f.session, "input"), &owned,
            NULL));
        CHECK(!col_rel_source_reader_acquire(owned, &readers[i]));
        eval_stack_t *stack = wl_columnar_eval_stack_cleanup_stack(frames[i]);
        CHECK(stack && !eval_stack_push(stack, owned, true));
        *wl_columnar_eval_stack_cleanup_result(frames[i]) =
            eval_stack_pop(stack);
        if (i == target) {
            observed = stack;
            CHECK(!eval_stack_push(stack, borrowed, false));
            for (unsigned j = 1; j < COL_STACK_MAX; ++j) {
                col_rel_t *lower = source_new("stack-owned", 1, 1, false,
                        (int)j);
                if (j == COL_STACK_MAX - 1)
                    CHECK(!col_rel_source_reader_acquire(lower, &top_reader));
                CHECK(!eval_stack_push(stack, lower, true));
            }
            CHECK(stack->top == COL_STACK_MAX);
        }
        CHECK(!wl_columnar_eval_stack_cleanup_receipt_prepare(frames[i],
            &keys[i], 37, true));
    }
    CHECK(f.session->cleanup_active_count == 32 && !f.session->cleanup_pending);
    const uint64_t frame_bytes = wl_columnar_eval_stack_test_allocation_size();
    CHECK(wl_columnar_memory_reserved(g) == baseline + 32u * frame_bytes);
    for (unsigned i = 32; i > 0; --i) {
        wl_columnar_eval_cleanup_outcome_t outcome;
        CHECK(wl_columnar_eval_stack_cleanup_finish_receipted(&frames[i - 1],
            &keys[i - 1], &outcome) == EBUSY && !frames[i - 1] &&
            outcome == WL_COLUMNAR_EVAL_CLEANUP_OUTCOME_TRANSFERRED_TO_PENDING);
    }
    generic_receipt_owners(f.session, 32);
    CHECK(observed && observed->top == COL_STACK_MAX && borrowed->nrows == 1);
    for (unsigned j = 1; j + 1 < COL_STACK_MAX; ++j)
        CHECK(!observed->items[j].owned && !observed->items[j].rel);
    CHECK(observed->items[COL_STACK_MAX - 1].owned);
    /* Cleanup outlives the original: old key remains valid, successor gets0. */
    if (target == 15) {
        wl_evaluation_control_request_cancel(f.operation);
        CHECK(wl_evaluation_control_charge_attempt(f.operation, f.id, 0) ==
            WL_EVALUATION_CONTROL_CANCELLED);
    }
    CHECK(wl_evaluation_control_finish(f.operation,
        f.session->base.operation_admission, 0, 0) ==
        (target == 15 ? WL_EVALUATION_CONTROL_CANCELLED : 0));
    wl_evaluation_control_report_t old;
    CHECK(!wl_evaluation_control_report(f.operation,
        &old) && old.attempt_id == f.id);
    uint64_t inactive_work;
    CHECK(!entry_receipt_turn_limit(&f, WL_COLUMNAR_EVAL_SERIAL_FRAMED_STATUS,
        &keys[target], 384, &inactive_work) && inactive_work == 384);
    wl_evaluation_control_report_t unchanged;
    CHECK(!wl_evaluation_control_report(f.operation, &unchanged) &&
        unchanged.attempt_id == old.attempt_id &&
        unchanged.result == old.result && unchanged.consumed == old.consumed);
    CHECK(!wl_evaluation_control_reset(f.operation));
    CHECK(!wl_evaluation_control_begin(f.operation,
        f.session->base.operation_admission));
    uint64_t successor = wl_evaluation_control_active_attempt_id(f.operation);
    CHECK(successor != f.id);
    wl_columnar_eval_cleanup_receipt_t before, after;
    CHECK(!wl_columnar_eval_stack_cleanup_receipt_read(f.session, &keys[target],
        &before));
    wl_columnar_eval_stack_cleanup_frame_t *head = f.session->cleanup_pending;
    wl_columnar_eval_stack_cleanup_frame_t *owner_before[32];
    memcpy(owner_before, f.session->cleanup_pending_owners,
        sizeof(owner_before));
    uint64_t consumed;
    CHECK(entry_receipt_turn_limit(&f, WL_COLUMNAR_EVAL_SERIAL_FRAMED_STATUS,
        &keys[target], 383,
        &consumed) == WL_EVALUATION_CONTROL_WORK_LIMIT && !consumed);
    CHECK(!entry_receipt_turn_limit(&f, WL_COLUMNAR_EVAL_SERIAL_FRAMED_STATUS,
        &keys[target], 384, &consumed) && consumed == 384 &&
        f.reply.kind ==
        WL_COLUMNAR_EVAL_SERIAL_FRAMED_REPLY_TERMINAL_CLEANUP_PENDING);
    CHECK(!wl_columnar_eval_stack_cleanup_receipt_read(f.session, &keys[target],
        &after));
    CHECK(!memcmp(&before, &after, sizeof(before)) &&
        f.session->cleanup_pending == head &&
        !memcmp(owner_before, f.session->cleanup_pending_owners,
        sizeof(owner_before)) &&
        wl_columnar_memory_reserved(g) == baseline + 32u * frame_bytes);
    CHECK(!col_rel_source_reader_release(&readers[target]));
    CHECK(entry_receipt_turn_limit(&f,
        WL_COLUMNAR_EVAL_SERIAL_FRAMED_RECEIPT_RETRY,
        &keys[target], 384, &consumed) == EBUSY && consumed == 384);
    CHECK(!col_rel_source_reader_release(&top_reader));
    CHECK(entry_receipt_turn_limit(&f,
        WL_COLUMNAR_EVAL_SERIAL_FRAMED_RECEIPT_RETRY,
        &keys[target], 383,
        &consumed) == WL_EVALUATION_CONTROL_WORK_LIMIT && !consumed);
    CHECK(!entry_receipt_turn_limit(&f,
        WL_COLUMNAR_EVAL_SERIAL_FRAMED_RECEIPT_RETRY,
        &keys[target], 384, &consumed) && consumed == 384);
    generic_receipt_owners(f.session, 31);
    CHECK(wl_columnar_memory_reserved(g) == baseline + 31u * frame_bytes);
    CHECK(!entry_receipt_turn_limit(&f,
        WL_COLUMNAR_EVAL_SERIAL_FRAMED_RECEIPT_ACK,
        &keys[target], 384, &consumed) && consumed == 384);
    CHECK(entry_receipt_turn_limit(&f,
        WL_COLUMNAR_EVAL_SERIAL_FRAMED_RECEIPT_ACK,
        &keys[target], 383, &consumed) == ENOENT && !consumed);
    unsigned remaining = 31;
    for (unsigned i = 0; i < 32; ++i) if (i != target) {
            CHECK(!col_rel_source_reader_release(&readers[i]));
            if (i &
                1) CHECK(!wl_columnar_eval_stack_cleanup_receipt_retry(
                        f.session, &keys[i]));
            else CHECK(!entry_receipt_turn_limit(&f,
                    WL_COLUMNAR_EVAL_SERIAL_FRAMED_ABORT,
                    &keys[i], 384, &consumed) && consumed == 384);
            CHECK(!wl_columnar_eval_stack_cleanup_receipt_ack(f.session,
                &keys[i]));
            generic_receipt_owners(f.session, --remaining);
            CHECK(wl_columnar_memory_reserved(g) ==
                baseline + remaining * frame_bytes);
        }
    CHECK(!f.session->cleanup_pending && !f.session->cleanup_reserved_bytes);
    CHECK(!wl_evaluation_control_test_active_consumed(f.operation, successor,
        &consumed) && !consumed);
    CHECK(!wl_evaluation_control_finish(f.operation,
        f.session->base.operation_admission, 0, 0));
    wl_evaluation_control_report_t report;
    CHECK(!wl_evaluation_control_report(f.operation, &report) &&
        report.attempt_id == successor && !report.consumed);
    wl_columnar_eval_cleanup_receipt_key_t reused;
    CHECK(!wl_columnar_eval_stack_cleanup_receipt_reserve(f.session, f.id,
        f.operation_identity,
        &reused) && reused.receipt_id != keys[0].receipt_id);
    CHECK(entry_receipt_turn_limit(&f, WL_COLUMNAR_EVAL_SERIAL_FRAMED_STATUS,
        &keys[0], 383, &consumed) == ENOENT && !consumed);
    CHECK(!wl_columnar_eval_stack_cleanup_receipt_release(f.session, &reused));
    CHECK(wl_columnar_memory_release(&peer) &&
        wl_columnar_memory_reserved(g) == baseline - 17);
    CHECK(!col_rel_destroy_checked(borrowed));
    CHECK(!wl_evaluation_control_reset(f.operation));
    CHECK(!wl_evaluation_control_begin(f.operation,
        f.session->base.operation_admission));
    f.id = wl_evaluation_control_active_attempt_id(f.operation);
    f.operation_identity = f.id + 1000;
    entry_complete(&f); entry_compare(&f, entry_simple, entry_rows, 4, 1);
    wl_columnar_memory_governor_ref_t *last_pin = f.governor;
    wl_columnar_memory_governor_ref_retain(last_pin);
    entry_destroy(&f);
    CHECK(wl_columnar_memory_governor_ref_is_sole(last_pin) &&
        !wl_columnar_memory_reserved(wl_columnar_memory_governor_ref_get(
            last_pin)));
    wl_columnar_memory_governor_ref_release(last_pin);
}

static void
test_generic_receipt_mixed_unlink(void)
{
    entry_fixture_t f; entry_init(&f, entry_simple, entry_rows, 4, 1, 0);
    wl_columnar_eval_stack_cleanup_frame_t *frames[3] = {0};
    wl_columnar_eval_cleanup_receipt_key_t keys[3] = {0};
    wl_columnar_source_access_reader_t readers[3] = {0};
    uint64_t baseline =
        wl_columnar_memory_reserved(wl_columnar_memory_governor_ref_get(
                f.governor));
    for (unsigned i = 0; i < 3; ++i) {
        if (i == 1) CHECK(!wl_columnar_eval_stack_cleanup_begin(f.session,
                &frames[i]));
        else CHECK(
                !
                wl_columnar_eval_stack_cleanup_begin_receipted_attempt_controlled
                (
                    f.session, &frames[i], f.operation, f.id,
                    f.operation_identity, &keys[i]));
        col_rel_t *r = source_new("mixed", 1, 1, false, (int)i);
        CHECK(!col_rel_source_reader_acquire(r, &readers[i]));
        CHECK(!eval_stack_push(wl_columnar_eval_stack_cleanup_stack(frames[i]),
            r, true));
        if (i !=
            1) CHECK(!wl_columnar_eval_stack_cleanup_receipt_prepare(frames[i],
                &keys[i], 0, false));
    }
    for (unsigned i = 3; i > 0; --i) {
        if (i ==
            2) CHECK(wl_columnar_eval_stack_cleanup_finish(&frames[i - 1]) ==
                EBUSY);
        else {
            wl_columnar_eval_cleanup_outcome_t outcome;
            CHECK(wl_columnar_eval_stack_cleanup_finish_receipted(&frames[i -
                1],
                &keys[i - 1], &outcome) == EBUSY);
        }
    }
    CHECK(f.session->cleanup_pending_count == 3);
    CHECK(!col_rel_source_reader_release(&readers[1]));
    CHECK(wl_columnar_eval_stack_cleanup_retry(f.session) == EBUSY &&
        f.session->cleanup_pending_count == 2);
    CHECK(!col_rel_source_reader_release(&readers[2]));
    uint64_t consumed;
    CHECK(!entry_receipt_turn_limit(&f,
        WL_COLUMNAR_EVAL_SERIAL_FRAMED_RECEIPT_RETRY,
        &keys[2], 384, &consumed) && consumed == 384);
    CHECK(!wl_columnar_eval_stack_cleanup_receipt_ack(f.session, &keys[2]));
    CHECK(!col_rel_source_reader_release(&readers[0]));
    CHECK(!wl_columnar_eval_stack_cleanup_receipt_retry(f.session, &keys[0]));
    CHECK(!entry_receipt_turn_limit(&f,
        WL_COLUMNAR_EVAL_SERIAL_FRAMED_RECEIPT_ACK,
        &keys[0], 384, &consumed) && consumed == 384);
    generic_receipt_owners(f.session, 0);
    CHECK(!f.session->cleanup_pending && !f.session->cleanup_reserved_bytes &&
        wl_columnar_memory_reserved(wl_columnar_memory_governor_ref_get(
            f.governor)) == baseline);
    entry_destroy(&f);
}

struct generic_reader_owner {
    wl_columnar_source_access_reader_t reader;
    unsigned destroyed;
};

static wl_columnar_continuation_status_t
generic_reader_produce(void *ctx,
    const wl_columnar_continuation_cursor_t *cursor,
    wl_columnar_continuation_batch_t *batch)
{
    (void)ctx; (void)cursor; (void)batch;
    return WL_COLUMNAR_CONTINUATION_DONE;
}

static void
generic_reader_destroy(void *ctx)
{
    struct generic_reader_owner *owner = ctx;
    CHECK(!col_rel_source_reader_release(&owner->reader));
    ++owner->destroyed;
}

static void
test_generic_receipt_crossframe_continuation(void)
{
    entry_fixture_t f; entry_init(&f, entry_simple, entry_rows, 4, 1, 0);
    wl_columnar_eval_stack_cleanup_frame_t *outer = NULL, *inner = NULL;
    wl_columnar_eval_cleanup_receipt_key_t outer_key, inner_key;
    struct generic_reader_owner owner = {0};
    wl_columnar_source_access_reader_t outer_reader = {0};
    col_rel_t *inner_rel = source_new("inner-owned", 1, 1, false, 0);
    col_rel_t *outer_rel = source_new("outer-owned", 1, 1, false, 0);
    CHECK(!col_rel_source_reader_acquire(inner_rel, &owner.reader));
    CHECK(!col_rel_source_reader_acquire(outer_rel, &outer_reader));
    wl_columnar_continuation_producer_t producer = {
        .context = &owner, .produce = generic_reader_produce,
        .destroy = generic_reader_destroy
    };
    wl_columnar_continuation_cursor_t cursor = {0};
    wl_columnar_continuation_t *cont =
        wl_columnar_continuation_create(&producer, &cursor);
    CHECK(cont &&
        !wl_columnar_eval_stack_cleanup_begin_receipted_attempt_controlled(
            f.session, &outer, f.operation, f.id, f.operation_identity,
            &outer_key));
    eval_stack_t *stack = wl_columnar_eval_stack_cleanup_stack(outer);
    CHECK(!eval_stack_push_continuation(stack, cont) && !eval_stack_push(stack,
        outer_rel, true));
    *wl_columnar_eval_stack_cleanup_result(outer) = eval_stack_pop(stack);
    CHECK(!wl_columnar_eval_stack_cleanup_receipt_prepare(outer, &outer_key, 0,
        false));
    CHECK(!wl_columnar_eval_stack_cleanup_begin_receipted_attempt_controlled(
            f.session, &inner, f.operation, f.id, f.operation_identity,
            &inner_key));
    CHECK(!eval_stack_push(wl_columnar_eval_stack_cleanup_stack(inner),
        inner_rel, true));
    CHECK(!wl_columnar_eval_stack_cleanup_receipt_prepare(inner, &inner_key, 0,
        false));
    wl_columnar_eval_cleanup_outcome_t outcome;
    CHECK(wl_columnar_eval_stack_cleanup_finish_receipted(&inner, &inner_key,
        &outcome) == EBUSY && !inner && !owner.destroyed);
    CHECK(wl_columnar_eval_stack_cleanup_finish_receipted(&outer, &outer_key,
        &outcome) == EBUSY && !outer && owner.destroyed == 1);
    generic_receipt_owners(f.session, 2);
    uint64_t consumed;
    CHECK(!entry_receipt_turn_limit(&f,
        WL_COLUMNAR_EVAL_SERIAL_FRAMED_RECEIPT_RETRY,
        &inner_key, 384, &consumed) && consumed == 384 && owner.destroyed == 1);
    generic_receipt_owners(f.session, 1);
    CHECK(entry_receipt_turn_limit(&f,
        WL_COLUMNAR_EVAL_SERIAL_FRAMED_RECEIPT_RETRY,
        &outer_key, 384,
        &consumed) == EBUSY && consumed == 384 && owner.destroyed == 1);
    CHECK(!col_rel_source_reader_release(&outer_reader));
    CHECK(!entry_receipt_turn_limit(&f,
        WL_COLUMNAR_EVAL_SERIAL_FRAMED_RECEIPT_RETRY,
        &outer_key, 384, &consumed) && consumed == 384 && owner.destroyed == 1);
    CHECK(!wl_columnar_eval_stack_cleanup_receipt_ack(f.session, &inner_key));
    CHECK(!wl_columnar_eval_stack_cleanup_receipt_ack(f.session, &outer_key));
    generic_receipt_owners(f.session, 0);
    entry_destroy(&f);
}

static void
test_generic_receipt_entry_rejections(void)
{
    entry_fixture_t f; entry_init(&f, entry_simple, entry_rows, 4, 1, 0);
    wl_columnar_eval_cleanup_receipt_key_t key;
    CHECK(!wl_columnar_eval_stack_cleanup_receipt_reserve(f.session, f.id,
        f.operation_identity, &key));
    uint64_t baseline =
        wl_columnar_memory_reserved(wl_columnar_memory_governor_ref_get(
                f.governor));
    for (unsigned trial = 0; trial < 18; ++trial) {
        grant_t *grant = entry_grant(&f, 383);
        wl_columnar_eval_serial_framed_host_request_t request = {
            .operation = f.operation, .operation_id = f.id,
            .operation_identity = f.operation_identity,
            .funding = grant->control, .funding_id = grant->id,
            .receipt_key = key, .action = WL_COLUMNAR_EVAL_SERIAL_FRAMED_STATUS,
            .reply = &f.reply
        };
        const wl_plan_relation_t *rp = f.relation;
        wl_col_session_t *session = f.session;
        bool recursive = false; int expected = EINVAL;
        wl_col_session_t raw = {0};
        if (trial == 0) rp = NULL;
        else if (trial == 1) session = NULL;
        else if (trial == 2) request.reply = NULL;
        else if (trial == 3) request.operation_id = 0;
        else if (trial == 4) request.capture_only = true;
        else if (trial == 5) {
            recursive = true; expected = ENOTSUP;
        }else if (trial == 6) {
            request.receipt_key.receipt_id = 0; expected = ENOENT;
        }else if (trial == 7) request.receipt_key.session_generation = 0;
        else if (trial == 8) request.receipt_key.plan_epoch = 0;
        else if (trial == 9) {
            ++request.receipt_key.plan_epoch; expected = ENOENT;
        }else if (trial == 10) session = &raw;
        else if (trial == 11) request.funding = f.operation;
        else if (trial == 12) {
            wl_evaluation_control_request_cancel(grant->control);
            ++request.receipt_key.receipt_id; expected = ENOENT;
        } else if (trial == 13) request.reply = (void *)&request;
        else if (trial == 14) expected = ENOTSUP;
        else if (trial == 15) ++request.receipt_key.operation_attempt_id;
        else if (trial == 16) ++request.receipt_key.operation_id;
        else request.operation = NULL;
        f.reply.execution_result = 777;
        wl_columnar_eval_serial_framed_host_request_t before = request;
        CHECK(wl_columnar_eval_serial_framed_relation(rp, session, recursive,
            trial == 14 ? NULL : &request) == expected);
        if (trial == 13) CHECK(!memcmp(&request, &before, sizeof(request)));
        CHECK(f.reply.execution_result ==
            (trial == 2 || trial == 13 || trial == 14 ? 777 : EINVAL));
        (void)wl_evaluation_control_finish(grant->control, &grant->owner, 0, 0);
        wl_evaluation_control_report_t report;
        CHECK(!wl_evaluation_control_report(grant->control,
            &report) && !report.consumed);
        CHECK(wl_columnar_memory_reserved(wl_columnar_memory_governor_ref_get(
                f.governor)) == baseline);
        generic_receipt_owners(f.session, 0);
    }
    for (unsigned mode = 0; mode < 3; ++mode) {
        grant_t *grant = entry_grant(&f, 384);
        uint64_t saved = grant->id;
        if (mode == 0) wl_evaluation_control_request_cancel(grant->control);
        else {
            CHECK(!wl_evaluation_control_finish(grant->control, &grant->owner,
                0, 0));
            if (mode == 2) {
                CHECK(!wl_evaluation_control_reset(grant->control));
                CHECK(!wl_evaluation_control_begin(grant->control,
                    &grant->owner));
            }
        }
        wl_columnar_eval_serial_framed_host_request_t request = {
            .operation = f.operation, .operation_id = f.id,
            .operation_identity = f.operation_identity,
            .funding = grant->control,
            .funding_id = saved, .receipt_key = key,
            .action = WL_COLUMNAR_EVAL_SERIAL_FRAMED_STATUS, .reply = &f.reply
        };
        CHECK(wl_columnar_eval_serial_framed_relation(f.relation, f.session,
            false,
            &request) == (mode ? EINVAL : WL_EVALUATION_CONTROL_CANCELLED));
        if (mode != 1) (void)wl_evaluation_control_finish(grant->control,
                &grant->owner, 0, 0);
        wl_evaluation_control_report_t report;
        CHECK(!wl_evaluation_control_report(grant->control,
            &report) && !report.consumed);
    }
    const wl_columnar_eval_serial_framed_host_action_t actions[] = {
        WL_COLUMNAR_EVAL_SERIAL_FRAMED_STATUS,
        WL_COLUMNAR_EVAL_SERIAL_FRAMED_RECEIPT_RETRY,
        WL_COLUMNAR_EVAL_SERIAL_FRAMED_RECEIPT_ACK,
        WL_COLUMNAR_EVAL_SERIAL_FRAMED_ABORT
    };
    for (unsigned i = 0; i < 4; ++i) {
        uint64_t consumed;
        CHECK(entry_receipt_turn_limit(&f, actions[i], &key, 383, &consumed)
            == WL_EVALUATION_CONTROL_WORK_LIMIT && !consumed);
        CHECK(entry_receipt_turn_limit(&f, actions[i], &key, 384, &consumed)
            == EBUSY && consumed == 384);
    }
    CHECK(!wl_columnar_eval_stack_cleanup_receipt_release(f.session, &key));
    f.reply.execution_result = 0;
    CHECK(!entry_turn(&f, false, 0) && f.session->cleanup_active);
    grant_t *active_grant = entry_grant(&f, 384);
    wl_columnar_eval_serial_framed_host_request_t active = f.previous;
    active.operation = f.operation; active.operation_id = f.id;
    active.operation_identity = f.operation_identity;
    active.funding = active_grant->control;
    active.funding_id = active_grant->id;
    active.action = WL_COLUMNAR_EVAL_SERIAL_FRAMED_RECEIPT_ACK;
    active.receipt_key = entry_context(&f)->cleanup_receipt_key;
    active.reply = &f.reply;
    CHECK(entry_host(&f, &active, active_grant) == EBUSY);
    wl_evaluation_control_report_t active_report;
    CHECK(!wl_evaluation_control_report(active_grant->control, &active_report)
        && !active_report.consumed);
    entry_complete(&f); entry_compare(&f, entry_simple, entry_rows, 4, 1);
    entry_destroy(&f);
}

static void
test_cleanup_receipt_transfer_retry(void)
{
    wl_col_session_t session = {0};
    wl_mem_ledger_init(&session.mem_ledger, 0);
    wl_columnar_eval_stack_cleanup_frame_t *frame1 = NULL, *frame2 = NULL;
    wl_columnar_eval_cleanup_receipt_key_t key1, key2;
    CHECK(!wl_columnar_eval_stack_cleanup_begin_receipted_attempt_controlled(
            &session, &frame1, NULL, 17, 99, &key1));
    col_rel_t *relation1 = source_new("held1", 1, 2, false, 0);
    CHECK(!eval_stack_push(wl_columnar_eval_stack_cleanup_stack(frame1),
        relation1, true));
    wl_columnar_source_access_reader_t reader1 = {0};
    CHECK(!col_rel_source_reader_acquire(relation1, &reader1));
    CHECK(!wl_columnar_eval_stack_cleanup_begin_receipted_attempt_controlled(
            &session, &frame2, NULL, 18, 100, &key2));
    col_rel_t *relation2 = source_new("held2", 1, 2, false, 0);
    CHECK(!eval_stack_push(wl_columnar_eval_stack_cleanup_stack(frame2),
        relation2, true));
    wl_columnar_source_access_reader_t reader2 = {0};
    CHECK(!col_rel_source_reader_acquire(relation2, &reader2));
    CHECK(wl_columnar_eval_stack_cleanup_finish(&frame2) == EBUSY && frame2);
    CHECK(!wl_columnar_eval_stack_cleanup_receipt_prepare(frame2, &key2, 8,
        false));
    wl_columnar_eval_cleanup_outcome_t outcome;
    CHECK(wl_columnar_eval_stack_cleanup_finish_receipted(&frame2, &key2,
        &outcome) == EBUSY && !frame2
        && outcome == WL_COLUMNAR_EVAL_CLEANUP_OUTCOME_TRANSFERRED_TO_PENDING
        && session.cleanup_pending_count == 1);
    CHECK(wl_columnar_eval_stack_cleanup_finish(&frame1) == EBUSY && frame1);
    CHECK(!wl_columnar_eval_stack_cleanup_receipt_prepare(frame1, &key1, 7,
        true));
    CHECK(wl_columnar_eval_stack_cleanup_finish_receipted(&frame1, &key1,
        &outcome) == EBUSY && !frame1 && session.cleanup_pending_count == 2);
    wl_columnar_eval_cleanup_receipt_t receipt;
    CHECK(!wl_columnar_eval_stack_cleanup_receipt_read(&session, &key1,
        &receipt));
    CHECK(receipt.state == WL_COLUMNAR_EVAL_CLEANUP_RECEIPT_TRANSFERRED
        && receipt.result == 7 && receipt.committed
        && receipt.cleanup_result == EBUSY);
    CHECK(wl_columnar_eval_stack_cleanup_receipt_ack(&session, &key1) == EBUSY);
    CHECK(wl_columnar_eval_stack_cleanup_receipt_retry(&session, &key1)
        == EBUSY && session.cleanup_pending_count == 2);
    CHECK(!wl_columnar_eval_stack_cleanup_receipt_read(&session, &key1,
        &receipt));
    CHECK(receipt.state == WL_COLUMNAR_EVAL_CLEANUP_RECEIPT_TRANSFERRED
        && receipt.cleanup_result == EBUSY);
    CHECK(!col_rel_source_reader_release(&reader1));
    CHECK(!wl_columnar_eval_stack_cleanup_receipt_retry(&session, &key1)
        && session.cleanup_pending_count == 1);
    CHECK(!wl_columnar_eval_stack_cleanup_receipt_read(&session, &key1,
        &receipt));
    CHECK(receipt.state == WL_COLUMNAR_EVAL_CLEANUP_RECEIPT_FREED
        && !receipt.cleanup_result && receipt.result == 7 && receipt.committed);
    CHECK(!wl_columnar_eval_stack_cleanup_receipt_read(&session, &key2,
        &receipt));
    CHECK(receipt.state == WL_COLUMNAR_EVAL_CLEANUP_RECEIPT_TRANSFERRED
        && receipt.result == 8 && !receipt.committed);
    CHECK(!wl_columnar_eval_stack_cleanup_receipt_ack(&session, &key1));
    CHECK(!col_rel_source_reader_release(&reader2));
    CHECK(!wl_columnar_eval_stack_cleanup_receipt_retry(&session, &key2)
        && !session.cleanup_pending && !session.cleanup_pending_count);
    CHECK(!wl_columnar_eval_stack_cleanup_receipt_read(&session, &key2,
        &receipt));
    CHECK(receipt.state == WL_COLUMNAR_EVAL_CLEANUP_RECEIPT_FREED
        && receipt.result == 8 && !receipt.committed);
    CHECK(!wl_columnar_eval_stack_cleanup_receipt_ack(&session, &key2));
    CHECK(wl_columnar_eval_stack_cleanup_receipt_read(&session, &key2,
        &receipt) == ENOENT);
    wl_col_session_t other_session = {0};
    wl_columnar_eval_cleanup_receipt_key_t other_key;
    CHECK(!wl_columnar_eval_stack_cleanup_receipt_reserve(&other_session,
        17, 99, &other_key));
    CHECK(wl_columnar_eval_stack_cleanup_receipt_read(&other_session, &key1,
        &receipt) == ENOENT);
    CHECK(wl_columnar_eval_stack_cleanup_receipt_read(&session, &other_key,
        &receipt) == ENOENT);
    CHECK(!wl_columnar_eval_stack_cleanup_receipt_release(&other_session,
        &other_key));
    wl_columnar_eval_cleanup_receipt_key_t key;
    wl_columnar_eval_cleanup_receipt_key_t keys[
        WL_COLUMNAR_EVAL_STACK_CLEANUP_MAX_FRAMES];
    for (unsigned i = 0; i < WL_COLUMNAR_EVAL_STACK_CLEANUP_MAX_FRAMES; ++i)
        CHECK(!wl_columnar_eval_stack_cleanup_receipt_reserve(&session, 17,
            99, &keys[i]));
    for (unsigned i = 0; i < WL_COLUMNAR_EVAL_STACK_CLEANUP_MAX_FRAMES; ++i) {
        CHECK(!wl_columnar_eval_stack_cleanup_receipt_read(&session, &keys[i],
            &receipt) &&
            receipt.state == WL_COLUMNAR_EVAL_CLEANUP_RECEIPT_RESERVED
            && receipt.key.session_generation == keys[i].session_generation
            && receipt.key.receipt_id == keys[i].receipt_id
            && receipt.key.plan_epoch == keys[i].plan_epoch
            && receipt.key.operation_attempt_id == keys[i].operation_attempt_id
            && receipt.key.operation_id == keys[i].operation_id);
        for (unsigned field = 0; field < 3; ++field) {
            wl_columnar_eval_cleanup_receipt_key_t changed = keys[i];
            if (field == 0) ++changed.plan_epoch;
            else if (field == 1) ++changed.operation_attempt_id;
            else ++changed.operation_id;
            CHECK(wl_columnar_eval_stack_cleanup_receipt_read(&session,
                &changed,
                &receipt) == ENOENT);
            wl_columnar_eval_cleanup_receipt_t zero;
            memset(&zero, 0, sizeof(zero));
            CHECK(!memcmp(&receipt, &zero, sizeof(receipt)));
        }
    }
    CHECK(wl_columnar_eval_stack_cleanup_receipt_reserve(&session, 17, 99,
        &key) == ENOBUFS);
    for (unsigned i = 0; i < WL_COLUMNAR_EVAL_STACK_CLEANUP_MAX_FRAMES; ++i)
        CHECK(!wl_columnar_eval_stack_cleanup_receipt_release(&session,
            &keys[i]));
    session.cleanup_receipt_next_id = UINT64_MAX;
    CHECK(wl_columnar_eval_stack_cleanup_receipt_reserve(&session, 17, 99,
        &key) == EOVERFLOW && key.receipt_id == 0);
    session.cleanup_receipt_next_id = 101;
    session.cleanup_receipt_next_plan_epoch = UINT64_MAX;
    CHECK(wl_columnar_eval_stack_cleanup_receipt_reserve(&session, 17, 99,
        &key) == EOVERFLOW && key.receipt_id == 0);
    session.cleanup_receipt_next_plan_epoch = 101;
}

static void
test_cleanup_receipt_generation_overflow(void)
{
#ifdef WL_SESSION_TEST_HOOKS
    wl_col_session_t session = {0};
    wl_columnar_eval_cleanup_receipt_key_t key;
    wl_columnar_eval_stack_test_receipt_next_session_generation(UINT64_MAX);
    CHECK(wl_columnar_eval_stack_cleanup_receipt_reserve(&session, 17, 99,
        &key) == EOVERFLOW);
#endif
}

static void
test_entry_bootstrap_failures(void)
{
    uint64_t frame_cost = 1726 + 224 *
        ((wl_columnar_eval_stack_test_allocation_size() + 15) / 16);
    const uint64_t limits[] = {1, 191, 192, 767, 768, 895,
                               768 + frame_cost - 1, 768 + frame_cost,
                               768 + frame_cost + 75519};
    for (unsigned i = 0; i < sizeof(limits) / sizeof(limits[0]); ++i) {
        entry_fixture_t f;
        entry_init(&f, entry_simple, entry_rows, 4, 1, limits[i]);
        uint64_t baseline = wl_columnar_memory_reserved(
            wl_columnar_memory_governor_ref_get(f.session->memory_governor));
        CHECK(entry_turn(&f, false, 0) == WL_EVALUATION_CONTROL_WORK_LIMIT);
        CHECK(f.reply.kind ==
            WL_COLUMNAR_EVAL_SERIAL_FRAMED_REPLY_BOOTSTRAP_RECEIPT
            && !f.session->cleanup_active && !f.session->cleanup_pending
            && !f.session->cleanup_reserved_bytes);
        CHECK(wl_columnar_memory_reserved(wl_columnar_memory_governor_ref_get(
                f.session->memory_governor)) == baseline);
        CHECK(!entry_turn(&f, false, 0));
        CHECK(f.reply.kind == WL_COLUMNAR_EVAL_SERIAL_FRAMED_REPLY_TERMINAL
            && f.reply.execution_result == WL_EVALUATION_CONTROL_WORK_LIMIT
            && !f.reply.committed && !session_find_rel(f.session, "output"));
        entry_destroy(&f);
    }
    for (unsigned quota = 0; quota < 2; ++quota) {
        entry_fixture_t f; entry_init(&f, entry_simple, entry_rows, 4, 1, 0);
        wl_columnar_memory_governor_t *g = wl_columnar_memory_governor_ref_get(
            f.session->memory_governor);
        uint64_t baseline = wl_columnar_memory_reserved(g);
        wl_columnar_memory_reservation_t peer;
        wl_columnar_memory_reservation_init(&peer);
        if (quota) CHECK(wl_columnar_memory_reserve_checked(g,
                atomic_load_explicit(&g->usable_bytes,
                memory_order_acquire) - baseline, &peer)
                == WL_COLUMNAR_MEMORY_ADMISSION_OK);
        else wl_columnar_eval_stack_test_fail_allocation = 0;
        CHECK(entry_turn(&f, false, 0) == (quota ? ENOSPC : ENOMEM));
        wl_columnar_eval_stack_test_fail_allocation = -1;
        CHECK(f.reply.kind ==
            WL_COLUMNAR_EVAL_SERIAL_FRAMED_REPLY_BOOTSTRAP_RECEIPT
            && !f.session->cleanup_active && !f.session->cleanup_pending);
        CHECK(!entry_turn(&f, false, 0));
        CHECK(f.reply.kind == WL_COLUMNAR_EVAL_SERIAL_FRAMED_REPLY_TERMINAL
            && f.reply.execution_result == (quota ? ENOSPC : ENOMEM)
            && !f.reply.committed);
        if (quota) CHECK(wl_columnar_memory_rollback(&peer));
        CHECK(wl_columnar_memory_reserved(g) == baseline);
        CHECK(wl_evaluation_control_finish(f.operation,
            f.session->base.operation_admission, f.reply.execution_result, 0)
            == (quota ? ENOSPC : ENOMEM));
        CHECK(!wl_evaluation_control_reset(f.operation));
        CHECK(!wl_evaluation_control_begin(f.operation,
            f.session->base.operation_admission));
        f.id = wl_evaluation_control_active_attempt_id(f.operation);
        f.previous.previous_valid = false;
        f.reply.kind = WL_COLUMNAR_EVAL_SERIAL_FRAMED_REPLY_REJECTED;
        entry_complete(&f);
        CHECK(!f.reply.execution_result && f.reply.committed);
        entry_compare(&f, entry_simple, entry_rows, 4, 1); entry_destroy(&f);
    }
}

static void
test_entry_retained_publication(void)
{
    entry_fixture_t f; entry_init(&f, entry_simple, entry_rows, 4, 1, 0);
    entry_until(&f, WL_COLUMNAR_EVAL_SERIAL_FRAMED_ENTRY_DRAIN);
    wl_columnar_eval_serial_framed_attempt_t *ctx = entry_context(&f);
    CHECK(ctx->input.rel && ctx->input.owned);
    wl_columnar_source_access_reader_t reader = {0};
    CHECK(!col_rel_source_reader_acquire(ctx->input.rel, &reader));
    for (unsigned i = 0; i < 3; ++i) {
        CHECK(!entry_turn(&f, false, 0));
        CHECK(entry_context(&f) == ctx && ctx->phase ==
            WL_COLUMNAR_EVAL_SERIAL_FRAMED_ENTRY_DRAIN
            && ctx->cleanup_result == EBUSY
            && !session_rel_hash_lookup(f.session, "output"));
    }
    CHECK(!entry_turn(&f, true, 0) && f.reply.status.retained);
    CHECK(!col_rel_source_reader_release(&reader));
    unsigned turns = 0;
    while (!entry_context(&f)->committed) {
        CHECK(++turns < 200000 && !entry_turn(&f, false, 0));
    }
    col_rel_t *published = session_rel_hash_lookup(f.session, "output");
    CHECK(published && !ctx->candidate && ctx->publication.committed);
    entry_outer_guards(&f);
    wl_evaluation_control_request_cancel(f.operation);
    entry_outer_guards(&f);
    CHECK(entry_turn(&f, false, 383) == WL_EVALUATION_CONTROL_WORK_LIMIT);
    CHECK(entry_context(&f) == ctx && ctx->committed
        && session_rel_hash_lookup(f.session, "output") == published);
    CHECK(!entry_turn(&f, true, 0) && f.reply.status.committed);
    entry_complete(&f);
    CHECK(!f.reply.execution_result && f.reply.committed
        && session_rel_hash_lookup(f.session, "output") == published);
    entry_compare(&f, entry_simple, entry_rows, 4, 1);
    /* No post-cutoff original/HOST poll is invented. finish does not observe
     * a merely requested cancellation; the next attempt's charge does. */
    CHECK(!wl_evaluation_control_finish(f.operation,
        f.session->base.operation_admission, 0, 0));
    CHECK(!wl_evaluation_control_begin(f.operation,
        f.session->base.operation_admission));
    CHECK(wl_evaluation_control_charge(f.operation, 0)
        == WL_EVALUATION_CONTROL_CANCELLED);
    CHECK(wl_evaluation_control_finish(f.operation,
        f.session->base.operation_admission, 0, 0)
        == WL_EVALUATION_CONTROL_CANCELLED);
    entry_destroy(&f);
}

static entry_fixture_t *entry_fault_fixture;
static unsigned entry_stop_move;
static bool entry_turnover;

static void
entry_move_checkpoint(wl_columnar_eval_serial_framed_attempt_t *ctx)
{
    entry_fixture_t *f = entry_fault_fixture;
    if (!f || ctx != entry_context(f) || ctx->committed
        || !ctx->publication.identity || !entry_stop_move
        || ctx->publication.journal[entry_stop_move - 1] != 2) return;
    entry_stop_move = 0;
    if (!entry_turnover) wl_evaluation_control_request_cancel(f->operation);
    else {
        CHECK(!wl_evaluation_control_finish(f->operation,
            f->session->base.operation_admission, 0, 0));
        CHECK(!wl_evaluation_control_reset(f->operation));
        CHECK(!wl_evaluation_control_begin(f->operation,
            f->session->base.operation_admission));
        CHECK(wl_evaluation_control_active_attempt_id(f->operation) != f->id);
    }
}

static void
test_entry_reverse(void)
{
    for (unsigned move = 1; move <= 4; ++move)
        for (unsigned turnover = 0; turnover < 2; ++turnover) {
            entry_fixture_t f;
            entry_init(&f, entry_simple, entry_rows, 4, 1, 0);
            col_rel_t **old = f.session->rels;
            uint32_t count = f.session->nrels;
            uint64_t baseline = wl_columnar_memory_reserved(
                wl_columnar_memory_governor_ref_get(
                    f.session->memory_governor));
            entry_fault_fixture = &f; entry_stop_move = move;
            entry_turnover = turnover;
            wl_columnar_eval_serial_test_framed_checkpoint =
                entry_move_checkpoint;
            entry_complete(&f);
            wl_columnar_eval_serial_test_framed_checkpoint = NULL;
            entry_fault_fixture = NULL;
            CHECK(!entry_stop_move && !f.reply.committed
                && f.reply.execution_result ==
                (turnover ? EINVAL : WL_EVALUATION_CONTROL_CANCELLED)
                && f.session->rels == old && f.session->nrels == count
                && !session_rel_hash_lookup(f.session, "output")
                && wl_columnar_memory_reserved(
                    wl_columnar_memory_governor_ref_get(
                        f.session->memory_governor)) == baseline);
            if (turnover) {
                CHECK(!wl_evaluation_control_finish(f.operation,
                    f.session->base.operation_admission, 0, 0));
                wl_evaluation_control_report_t report;
                CHECK(!wl_evaluation_control_report(f.operation, &report)
                    && report.attempt_id != f.id && !report.consumed);
            } else entry_finish_original(&f);
            CHECK(!wl_evaluation_control_reset(f.operation));
            CHECK(!wl_evaluation_control_begin(f.operation,
                f.session->base.operation_admission));
            f.id = wl_evaluation_control_active_attempt_id(f.operation);
            f.previous.previous_valid = false;
            f.reply.kind = WL_COLUMNAR_EVAL_SERIAL_FRAMED_REPLY_REJECTED;
            entry_complete(&f);
            CHECK(!f.reply.execution_result && f.reply.committed);
            entry_compare(&f, entry_simple, entry_rows, 4, 1);
            entry_destroy(&f);
        }
}

static void
test_entry_generated_operators(void)
{
    const struct {
        const char *source;
        wl_plan_op_type_t required;
        uint32_t rows;
    } cases[] = {
        {".decl input(x:int64)\n.decl output(y:int64)\n"
         "output(x+1) :- input(x), x>1.\n", WL_PLAN_OP_FILTER, 2},
        {".decl input(x:int64)\n.decl output(x:int64,y:int64)\n"
         "output(x,y) :- input(x), input(y).\n", WL_PLAN_OP_JOIN, 9},
        {".decl input(x:int64)\n.decl output(n:int64)\n"
         "output(count(x)) :- input(x).\n", WL_PLAN_OP_REDUCE, 1},
        {".decl input(x:int64)\n.decl output(x:int64)\n"
         "output(x) :- input(x).\noutput(x+1) :- input(x).\n",
         WL_PLAN_OP_CONCAT, 4},
        {".decl input(x:int64)\n.decl output(x:int64)\n"
         "output(x) :- input(x).\noutput(x+1) :- input(x).\n"
         "output(x+2) :- input(x).\n", WL_PLAN_OP_CONCAT, 5}
    };
    for (unsigned i = 0; i < sizeof(cases) / sizeof(cases[0]); ++i) {
        entry_fixture_t f; entry_init(&f, cases[i].source, entry_rows, 4, 1, 0);
        bool reached = false;
        for (uint32_t op = 0; op < f.relation->op_count; ++op)
            reached |= f.relation->ops[op].op == cases[i].required;
        CHECK(reached); entry_complete(&f);
        CHECK(f.reply.committed && !f.reply.execution_result);
        const col_rel_t *out = session_rel_hash_lookup(f.session, "output");
        CHECK(out && out->nrows == cases[i].rows);
        if (i == 0) CHECK(out->columns[0][0] == 3 && out->columns[0][1] == 4);
        if (i == 1) for (uint32_t r = 0; r < 9; ++r)
                CHECK(out->columns[0][r] == (int64_t)(r / 3 + 1)
                    && out->columns[1][r] == (int64_t)(r % 3 + 1));
        if (i == 2) CHECK(out->columns[0][0] == 4);
        if (i >= 3) for (uint32_t r = 0; r < out->nrows; ++r)
                CHECK(out->columns[0][r] == (int64_t)r + 1);
        entry_compare(&f, cases[i].source, entry_rows, 4, 1); entry_destroy(&f);
    }
    test_entry_generated_map_work_limit();
    test_entry_generated_integer_crc();
    test_entry_generated_integer_hash();
    test_entry_generated_reduce_work_limit();
    test_entry_generated_grouped_count_work_limit();
    test_entry_generated_grouped_numeric_reduce_work_limit();
}

typedef struct {
    wl_evaluation_control_t *operation;
    uint64_t cancel_after;
    unsigned cancel_phase;
    uint64_t phase17_hits, phase30_hits, phase28_hits, phase46_hits;
    uint64_t last_progress;
    bool cancelled;
} entry_join_probe_t;

static entry_join_probe_t *entry_join_probe;

static void
entry_join_checkpoint(wl_evaluation_control_t *control, unsigned phase,
    uint64_t progress)
{
    entry_join_probe_t *probe = entry_join_probe;
    if (!probe || control != probe->operation) return;
    if (phase == 17) ++probe->phase17_hits;
    if (phase == 30) ++probe->phase30_hits;
    if (phase == 28) ++probe->phase28_hits;
    if (phase == 46) ++probe->phase46_hits;
    probe->last_progress = progress;
    uint64_t hits = phase == probe->cancel_phase
        ? (phase == 17 ? probe->phase17_hits
            : phase == 30 ? probe->phase30_hits
            : phase == 28 ? probe->phase28_hits : 0) : 0;
    if (probe->cancel_after && hits == probe->cancel_after) {
        probe->cancelled = true;
        (void)wl_evaluation_control_request_cancel(control);
    }
}

static const char entry_filter_product[] =
    ".decl input(x:int64)\n"
    ".decl right(y:int64,flag:int64)\n"
    ".decl output(x:int64,y:int64)\n"
    "output(x,y) :- input(x), right(y,1).\n";

static const char entry_filter_keyed[] =
    ".decl input(k:int64)\n"
    ".decl right(k:int64,flag:int64)\n"
    ".decl output(k:int64)\n"
    "output(k) :- input(k), right(k,1).\n";

static const wl_plan_op_t *
entry_assert_generated_join(entry_fixture_t *f, const char *right_name,
    uint32_t key_count)
{
    CHECK(f->relation->op_count >= 2
        && f->relation->ops[0].op == WL_PLAN_OP_VARIABLE
        && f->relation->ops[f->relation->op_count - 1].op ==
        WL_PLAN_OP_CONSOLIDATE);
    const wl_plan_op_t *found = NULL;
    for (uint32_t i = 0; i < f->relation->op_count; ++i) {
        const wl_plan_op_t *op = &f->relation->ops[i];
        if (op->op != WL_PLAN_OP_JOIN || !op->right_relation
            || strcmp(op->right_relation, right_name)) continue;
        CHECK(!found);
        found = op;
    }
    CHECK(found && found->key_count == key_count
        && found->right_filter_expr.data
        && found->right_filter_expr.size);
    return found;
}

static void
entry_large_inputs(int64_t input_rows[64], int64_t right_rows[513 * 2],
    bool keyed)
{
    for (uint32_t i = 0; i < 64; ++i)
        input_rows[i] = keyed ? (int64_t)(i + 1) * 1024 : 100 + i;
    for (uint32_t i = 0; i < 513; ++i) {
        right_rows[i * 2] = keyed
            ? (int64_t)(1000 + i / 2) * 1024 : 2000 + i;
        right_rows[i * 2 + 1] = (i & 1u) ? 0 : 1;
    }
}

static void
entry_assert_filtered_selection(const entry_join_probe_t *probe,
    uint32_t expected_rows)
{
    CHECK(probe->phase46_hits == expected_rows);
}

static void
test_entry_generated_right_filter_large(void)
{
    int64_t input_rows[64], right_rows[513 * 2];
    entry_large_inputs(input_rows, right_rows, false);
    const entry_input_t inputs[] = {
        {"input", input_rows, 64, 1},
        {"right", right_rows, 513, 2}
    };
    const uint32_t products = 64 * 257;
    entry_fixture_t f;
    entry_init_inputs(&f, entry_filter_product, inputs, 2, 0);
    const wl_plan_op_t *join = entry_assert_generated_join(&f, "right", 0);
    CHECK(join->right_filter_expr.size > 0 && f.session->memory_governor);
    entry_join_probe_t probe = {.operation = f.operation};
    entry_join_probe = &probe;
    wl_columnar_join_test_attempt_checkpoint = entry_join_checkpoint;
    entry_complete(&f);
    wl_columnar_join_test_attempt_checkpoint = NULL;
    entry_join_probe = NULL;
    CHECK(!f.reply.execution_result && f.reply.committed
        && probe.phase17_hits == products);
    entry_assert_filtered_selection(&probe, 257);
    const col_rel_t *out = session_rel_hash_lookup(f.session, "output");
    CHECK(out && out->nrows == products && out->ncols == 2);
    uint32_t row = 0;
    for (uint32_t x = 0; x < 64; ++x)
        for (uint32_t y = 0; y < 257; ++y, ++row)
            CHECK(out->columns[0][row] == input_rows[x]
                && out->columns[1][row] == right_rows[(2 * y) * 2]);
    entry_compare_inputs(&f, entry_filter_product, inputs, 2);
    entry_destroy(&f);
}

static void
entry_prepare_keyed_collision(int64_t input_rows[64],
    int64_t right_rows[513 * 2])
{
    entry_large_inputs(input_rows, right_rows, true);
}

static void
entry_assert_unpublished_and_unchanged(entry_fixture_t *f,
    col_rel_t **old_rels, uint32_t old_nrels, col_rel_t *input,
    col_rel_t *right, const int64_t *input_rows, const int64_t *right_rows,
    uint64_t reserved)
{
    bool inputs_unchanged = input->nrows == 64 && right->nrows == 513
        && right->ncols == 2
        && !memcmp(input->columns[0], input_rows, 64 * sizeof(int64_t));
    for (uint32_t r = 0; inputs_unchanged && r < 513; ++r)
        inputs_unchanged = right->columns[0][r] == right_rows[2 * r]
            && right->columns[1][r] == right_rows[2 * r + 1];
    CHECK(!f->reply.committed
        && !session_rel_hash_lookup(f->session, "output")
        && f->session->rels == old_rels && f->session->nrels == old_nrels
        && session_find_rel(f->session, "input") == input
        && session_find_rel(f->session, "right") == right
        && inputs_unchanged
        && (!f->governor || wl_columnar_memory_reserved(
            wl_columnar_memory_governor_ref_get(f->governor)) == reserved));
    CHECK(!f->session->cleanup_active && !f->session->cleanup_pending
        && !f->session->cleanup_reserved_bytes);
}

static void
entry_retry_after_finished_stop(entry_fixture_t *f, const char *source,
    const entry_input_t *inputs, uint32_t input_count)
{
    CHECK(!wl_evaluation_control_reset(f->operation));
    CHECK(!wl_evaluation_control_configure(f->operation, 0));
    CHECK(!wl_evaluation_control_begin(f->operation,
        f->session->base.operation_admission));
    f->id = wl_evaluation_control_active_attempt_id(f->operation);
    CHECK(f->id);
    f->previous.previous_valid = false;
    memset(&f->reply, 0, sizeof(f->reply));
    f->reply.kind = WL_COLUMNAR_EVAL_SERIAL_FRAMED_REPLY_REJECTED;
    entry_complete(f);
    CHECK(!f->reply.execution_result && f->reply.committed);
    entry_compare_inputs(f, source, inputs, input_count);
}

static void
entry_retry_after_stop(entry_fixture_t *f, const char *source,
    const entry_input_t *inputs, uint32_t input_count)
{
    entry_finish_original(f);
    entry_retry_after_finished_stop(f, source, inputs, input_count);
}

static void
test_entry_generated_join_abort_cleanup_retry(void)
{
    int64_t input_rows[64], right_rows[513 * 2];
    entry_large_inputs(input_rows, right_rows, false);
    const entry_input_t inputs[] = {
        {"input", input_rows, 64, 1},
        {"right", right_rows, 513, 2}
    };
    const uint32_t candidates = 64u * 257u;
    entry_fixture_t f;
    entry_init_inputs(&f, entry_filter_product, inputs, 2, 0);
    (void)entry_assert_generated_join(&f, "right", 0);
    col_rel_t **old_rels = f.session->rels;
    uint32_t old_nrels = f.session->nrels;
    col_rel_t *input = session_find_rel(f.session, "input");
    col_rel_t *right = session_find_rel(f.session, "right");
    uint64_t reserved = wl_columnar_memory_reserved(
        wl_columnar_memory_governor_ref_get(f.session->memory_governor));

    entry_join_probe_t probe = {.operation = f.operation};
    entry_join_probe = &probe;
    wl_columnar_join_test_attempt_checkpoint = entry_join_checkpoint;
    CHECK(!entry_turn(&f, false, 0));
    entry_until(&f, WL_COLUMNAR_EVAL_SERIAL_FRAMED_READY);
    wl_columnar_join_test_attempt_checkpoint = NULL;
    entry_join_probe = NULL;
    CHECK(probe.phase17_hits == candidates);

    wl_columnar_eval_serial_framed_attempt_t *ctx = entry_context(&f);
    CHECK(ctx && ctx->abort_supported && ctx->candidate && !ctx->committed);
    wl_columnar_source_access_reader_t reader = {0};
    CHECK(!col_rel_source_reader_acquire(ctx->candidate, &reader));

    /* The framed host serializes JOIN work on its owner thread, so ABORT is
     * issued after JOIN work has returned while its result remains private.
     * The held reader forces candidate cleanup to retain and retry. */
    CHECK(!entry_turn_action(&f,
        WL_COLUMNAR_EVAL_SERIAL_FRAMED_ABORT, 0));
    CHECK(entry_context(&f)->abort_requested);
    bool cleanup_refused = false;
    for (unsigned turn = 0; turn < 200000; ++turn) {
        if (entry_context(&f)->cleanup_result == EBUSY) {
            cleanup_refused = true;
            break;
        }
        CHECK(entry_context(&f)
            && !entry_turn(&f, false, 0));
    }
    CHECK(cleanup_refused && !f.reply.committed
        && !session_rel_hash_lookup(f.session, "output"));
    CHECK(!col_rel_source_reader_release(&reader));
    entry_complete(&f);
    CHECK(f.reply.execution_result == WL_EVALUATION_CONTROL_CANCELLED
        && !f.reply.committed && !session_rel_hash_lookup(f.session, "output"));
    entry_assert_unpublished_and_unchanged(&f, old_rels, old_nrels, input,
        right, input_rows, right_rows, reserved);
    entry_finish_original(&f);
    wl_evaluation_control_report_t report;
    CHECK(!wl_evaluation_control_report(f.operation, &report)
        && report.result == WL_EVALUATION_CONTROL_CANCELLED
        && report.consumed > 0);

    entry_retry_after_finished_stop(&f, entry_filter_product, inputs, 2);
    entry_destroy(&f);
}

static void
test_entry_generated_right_filter_collisions_and_stop(void)
{
    int64_t input_rows[64], right_rows[513 * 2];
    entry_prepare_keyed_collision(input_rows, right_rows);
    const entry_input_t inputs[] = {
        {"input", input_rows, 64, 1},
        {"right", right_rows, 513, 2}
    };
    const uint64_t pairs = 64u * 257u;

    entry_fixture_t complete;
    entry_init_inputs(&complete, entry_filter_keyed, inputs, 2, 0);
    const wl_plan_op_t *join = entry_assert_generated_join(&complete, "right",
            1);
    CHECK(join->key_count == 1 && complete.session->memory_governor);
    entry_join_probe_t full_probe = {.operation = complete.operation};
    entry_join_probe = &full_probe;
    wl_columnar_join_test_attempt_checkpoint = entry_join_checkpoint;
    entry_complete(&complete);
    wl_columnar_join_test_attempt_checkpoint = NULL;
    entry_join_probe = NULL;
    CHECK(!complete.reply.execution_result && complete.reply.committed
        && full_probe.phase17_hits == pairs
        && full_probe.phase30_hits == pairs);
    entry_assert_filtered_selection(&full_probe, 257);
    const col_rel_t *empty = session_rel_hash_lookup(complete.session,
            "output");
    CHECK(empty && !empty->nrows);
    entry_compare_inputs(&complete, entry_filter_keyed, inputs, 2);
    entry_finish_original(&complete);
    wl_evaluation_control_report_t complete_report;
    CHECK(!wl_evaluation_control_report(complete.operation, &complete_report)
        && complete_report.result == 0 && complete_report.consumed > 0);
    uint64_t measured_total = complete_report.consumed;
    entry_destroy(&complete);

    entry_fixture_t prefix_anchor;
    col_rel_t **prefix_rels;
    uint32_t prefix_nrels;
    col_rel_t *prefix_input, *prefix_right;
    uint64_t prefix_reserved;
    entry_init_inputs(&prefix_anchor, entry_filter_keyed, inputs, 2, 0);
    (void)entry_assert_generated_join(&prefix_anchor, "right", 1);
    prefix_rels = prefix_anchor.session->rels;
    prefix_nrels = prefix_anchor.session->nrels;
    prefix_input = session_find_rel(prefix_anchor.session, "input");
    prefix_right = session_find_rel(prefix_anchor.session, "right");
    prefix_reserved = wl_columnar_memory_reserved(
        wl_columnar_memory_governor_ref_get(prefix_anchor.governor));
    entry_join_probe_t anchor_probe = {
        .operation = prefix_anchor.operation,
        .cancel_after = 257,
        .cancel_phase = 28
    };
    entry_join_probe = &anchor_probe;
    wl_columnar_join_test_attempt_checkpoint = entry_join_checkpoint;
    entry_complete(&prefix_anchor);
    wl_columnar_join_test_attempt_checkpoint = NULL;
    entry_join_probe = NULL;
    CHECK(anchor_probe.cancelled && anchor_probe.phase28_hits == 257
        && !anchor_probe.phase17_hits
        && prefix_anchor.reply.execution_result ==
        WL_EVALUATION_CONTROL_CANCELLED);
    entry_assert_unpublished_and_unchanged(&prefix_anchor, prefix_rels,
        prefix_nrels, prefix_input, prefix_right, input_rows, right_rows,
        prefix_reserved);
    entry_finish_original(&prefix_anchor);
    wl_evaluation_control_report_t anchor_report;
    CHECK(!wl_evaluation_control_report(prefix_anchor.operation,
        &anchor_report)
        && anchor_report.result == WL_EVALUATION_CONTROL_CANCELLED
        && anchor_report.consumed > 0);
    uint64_t measured_k28 = anchor_report.consumed;
    entry_retry_after_finished_stop(&prefix_anchor, entry_filter_keyed,
        inputs, 2);
    entry_destroy(&prefix_anchor);

    /* To candidate 128, the source charges 576 initially, then 448 for
     * each additional candidate: parent WORK, match key CELL, phase17 CELL. */
    const uint64_t local_prefix = 576 + 127 * 448;
    entry_fixture_t prefix_short;
    entry_init_inputs(&prefix_short, entry_filter_keyed, inputs, 2,
        measured_k28 + local_prefix - 1);
    (void)entry_assert_generated_join(&prefix_short, "right", 1);
    prefix_rels = prefix_short.session->rels;
    prefix_nrels = prefix_short.session->nrels;
    prefix_input = session_find_rel(prefix_short.session, "input");
    prefix_right = session_find_rel(prefix_short.session, "right");
    prefix_reserved = wl_columnar_memory_reserved(
        wl_columnar_memory_governor_ref_get(prefix_short.governor));
    entry_join_probe_t short_probe = {.operation = prefix_short.operation};
    entry_join_probe = &short_probe;
    wl_columnar_join_test_attempt_checkpoint = entry_join_checkpoint;
    entry_complete(&prefix_short);
    wl_columnar_join_test_attempt_checkpoint = NULL;
    entry_join_probe = NULL;
    CHECK(prefix_short.reply.execution_result ==
        WL_EVALUATION_CONTROL_WORK_LIMIT && short_probe.phase17_hits == 127
        && short_probe.phase30_hits == 127
        && !prefix_short.reply.committed
        && !session_rel_hash_lookup(prefix_short.session, "output"));
    entry_assert_unpublished_and_unchanged(&prefix_short, prefix_rels,
        prefix_nrels, prefix_input, prefix_right, input_rows, right_rows,
        prefix_reserved);
    entry_finish_original(&prefix_short);
    wl_evaluation_control_report_t short_report;
    CHECK(!wl_evaluation_control_report(prefix_short.operation,
        &short_report)
        && short_report.result == WL_EVALUATION_CONTROL_WORK_LIMIT);
    entry_retry_after_finished_stop(&prefix_short, entry_filter_keyed,
        inputs, 2);
    entry_destroy(&prefix_short);

    entry_fixture_t prefix_exact;
    entry_init_inputs(&prefix_exact, entry_filter_keyed, inputs, 2,
        measured_k28 + local_prefix);
    (void)entry_assert_generated_join(&prefix_exact, "right", 1);
    prefix_rels = prefix_exact.session->rels;
    prefix_nrels = prefix_exact.session->nrels;
    prefix_input = session_find_rel(prefix_exact.session, "input");
    prefix_right = session_find_rel(prefix_exact.session, "right");
    prefix_reserved = wl_columnar_memory_reserved(
        wl_columnar_memory_governor_ref_get(prefix_exact.governor));
    entry_join_probe_t exact_probe = {
        .operation = prefix_exact.operation,
        .cancel_after = 128,
        .cancel_phase = 17
    };
    entry_join_probe = &exact_probe;
    wl_columnar_join_test_attempt_checkpoint = entry_join_checkpoint;
    entry_complete(&prefix_exact);
    wl_columnar_join_test_attempt_checkpoint = NULL;
    entry_join_probe = NULL;
    CHECK(exact_probe.cancelled && exact_probe.phase17_hits == 128
        && exact_probe.phase30_hits == 127
        && prefix_exact.reply.execution_result ==
        WL_EVALUATION_CONTROL_CANCELLED
        && !prefix_exact.reply.committed);
    entry_assert_unpublished_and_unchanged(&prefix_exact, prefix_rels,
        prefix_nrels, prefix_input, prefix_right, input_rows, right_rows,
        prefix_reserved);
    entry_finish_original(&prefix_exact);
    wl_evaluation_control_report_t prefix_report;
    CHECK(!wl_evaluation_control_report(prefix_exact.operation,
        &prefix_report)
        && prefix_report.result == WL_EVALUATION_CONTROL_CANCELLED
        && prefix_report.consumed == measured_k28 + local_prefix);
    entry_retry_after_finished_stop(&prefix_exact, entry_filter_keyed,
        inputs, 2);
    entry_destroy(&prefix_exact);

    entry_fixture_t exact;
    entry_init_inputs(&exact, entry_filter_keyed, inputs, 2, measured_total);
    entry_complete(&exact);
    CHECK(!exact.reply.execution_result && exact.reply.committed);
    entry_finish_original(&exact);
    wl_evaluation_control_report_t exact_report;
    CHECK(!wl_evaluation_control_report(exact.operation, &exact_report)
        && exact_report.consumed == measured_total);
    entry_destroy(&exact);

    entry_fixture_t short_one;
    entry_init_inputs(&short_one, entry_filter_keyed, inputs, 2,
        measured_total - 1);
    join = entry_assert_generated_join(&short_one, "right", 1);
    CHECK(join->right_filter_expr.data);
    col_rel_t **old_rels = short_one.session->rels;
    uint32_t old_nrels = short_one.session->nrels;
    col_rel_t *old_input = session_find_rel(short_one.session, "input");
    col_rel_t *old_right = session_find_rel(short_one.session, "right");
    uint64_t reserved = wl_columnar_memory_reserved(
        wl_columnar_memory_governor_ref_get(short_one.governor));
    entry_complete(&short_one);
    CHECK(short_one.reply.execution_result == WL_EVALUATION_CONTROL_WORK_LIMIT);
    entry_assert_unpublished_and_unchanged(&short_one, old_rels, old_nrels,
        old_input, old_right, input_rows, right_rows, reserved);
    entry_retry_after_stop(&short_one, entry_filter_keyed, inputs, 2);
    entry_destroy(&short_one);

    entry_fixture_t cancelled;
    entry_init_inputs(&cancelled, entry_filter_keyed, inputs, 2, 0);
    (void)entry_assert_generated_join(&cancelled, "right", 1);
    old_rels = cancelled.session->rels;
    old_nrels = cancelled.session->nrels;
    old_input = session_find_rel(cancelled.session, "input");
    old_right = session_find_rel(cancelled.session, "right");
    reserved = wl_columnar_memory_reserved(
        wl_columnar_memory_governor_ref_get(cancelled.governor));
    entry_join_probe_t cancel_probe = {
        .operation = cancelled.operation,
        .cancel_after = 777,
        .cancel_phase = 30
    };
    entry_join_probe = &cancel_probe;
    wl_columnar_join_test_attempt_checkpoint = entry_join_checkpoint;
    entry_complete(&cancelled);
    wl_columnar_join_test_attempt_checkpoint = NULL;
    entry_join_probe = NULL;
    CHECK(cancel_probe.cancelled && cancel_probe.phase30_hits == 777
        && cancelled.reply.execution_result ==
        WL_EVALUATION_CONTROL_CANCELLED);
    entry_assert_unpublished_and_unchanged(&cancelled, old_rels, old_nrels,
        old_input, old_right, input_rows, right_rows, reserved);
    entry_retry_after_stop(&cancelled, entry_filter_keyed, inputs, 2);
    entry_destroy(&cancelled);

    int64_t product_input[64], product_right[513 * 2];
    entry_large_inputs(product_input, product_right, false);
    const entry_input_t product_inputs[] = {
        {"input", product_input, 64, 1},
        {"right", product_right, 513, 2}
    };
    entry_fixture_t product;
    entry_init_inputs(&product, entry_filter_product, product_inputs, 2, 0);
    (void)entry_assert_generated_join(&product, "right", 0);
    entry_join_probe_t pair_cancel = {
        .operation = product.operation,
        .cancel_after = 8192,
        .cancel_phase = 17
    };
    entry_join_probe = &pair_cancel;
    wl_columnar_join_test_attempt_checkpoint = entry_join_checkpoint;
    entry_complete(&product);
    wl_columnar_join_test_attempt_checkpoint = NULL;
    entry_join_probe = NULL;
    CHECK(pair_cancel.cancelled && pair_cancel.phase17_hits == 8192
        && product.reply.execution_result == WL_EVALUATION_CONTROL_CANCELLED
        && !product.reply.committed
        && !session_rel_hash_lookup(product.session, "output"));
    entry_retry_after_stop(&product, entry_filter_product, product_inputs, 2);
    entry_destroy(&product);
}

static void
test_entry_generated_right_filter_product_work_boundary(void)
{
    int64_t input_rows[64], right_rows[513 * 2];
    entry_large_inputs(input_rows, right_rows, false);
    const entry_input_t inputs[] = {
        {"input", input_rows, 64, 1},
        {"right", right_rows, 513, 2}
    };

    /* Capture the actual original-control allowance through the exact
     * candidate checkpoint. Product output-cell and B2 charges vary by row,
     * so this is a fixture-specific empirical boundary, not a source tariff. */
    entry_fixture_t anchor;
    entry_init_inputs(&anchor, entry_filter_product, inputs, 2, 0);
    (void)entry_assert_generated_join(&anchor, "right", 0);
    col_rel_t **old_rels = anchor.session->rels;
    uint32_t old_nrels = anchor.session->nrels;
    col_rel_t *old_input = session_find_rel(anchor.session, "input");
    col_rel_t *old_right = session_find_rel(anchor.session, "right");
    uint64_t reserved = wl_columnar_memory_reserved(
        wl_columnar_memory_governor_ref_get(anchor.governor));
    entry_join_probe_t anchor_probe = {
        .operation = anchor.operation,
        .cancel_after = 128,
        .cancel_phase = 17
    };
    entry_join_probe = &anchor_probe;
    wl_columnar_join_test_attempt_checkpoint = entry_join_checkpoint;
    entry_complete(&anchor);
    wl_columnar_join_test_attempt_checkpoint = NULL;
    entry_join_probe = NULL;
    CHECK(anchor_probe.cancelled && anchor_probe.phase46_hits == 257
        && anchor_probe.phase17_hits == 128
        && anchor.reply.execution_result == WL_EVALUATION_CONTROL_CANCELLED);
    entry_assert_unpublished_and_unchanged(&anchor, old_rels, old_nrels,
        old_input, old_right, input_rows, right_rows, reserved);
    entry_finish_original(&anchor);
    wl_evaluation_control_report_t anchor_report;
    CHECK(!wl_evaluation_control_report(anchor.operation, &anchor_report)
        && anchor_report.result == WL_EVALUATION_CONTROL_CANCELLED
        && anchor_report.consumed > 0);
    uint64_t checkpoint_allowance = anchor_report.consumed;
    entry_retry_after_finished_stop(&anchor, entry_filter_product, inputs, 2);
    entry_destroy(&anchor);

    /* The one-unit-short charge cannot admit the 128-unit candidate
     * checkpoint charge, so the callback sees exactly 127 candidates. */
    entry_fixture_t short_one;
    entry_init_inputs(&short_one, entry_filter_product, inputs, 2,
        checkpoint_allowance - 1);
    (void)entry_assert_generated_join(&short_one, "right", 0);
    old_rels = short_one.session->rels;
    old_nrels = short_one.session->nrels;
    old_input = session_find_rel(short_one.session, "input");
    old_right = session_find_rel(short_one.session, "right");
    reserved = wl_columnar_memory_reserved(
        wl_columnar_memory_governor_ref_get(short_one.governor));
    entry_join_probe_t short_probe = {.operation = short_one.operation};
    entry_join_probe = &short_probe;
    wl_columnar_join_test_attempt_checkpoint = entry_join_checkpoint;
    entry_complete(&short_one);
    wl_columnar_join_test_attempt_checkpoint = NULL;
    entry_join_probe = NULL;
    CHECK(short_one.reply.execution_result == WL_EVALUATION_CONTROL_WORK_LIMIT
        && short_probe.phase46_hits == 257
        && short_probe.phase17_hits == 127 && !short_one.reply.committed);
    entry_assert_unpublished_and_unchanged(&short_one, old_rels, old_nrels,
        old_input, old_right, input_rows, right_rows, reserved);
    entry_finish_original(&short_one);
    wl_evaluation_control_report_t short_report;
    CHECK(!wl_evaluation_control_report(short_one.operation, &short_report)
        && short_report.result == WL_EVALUATION_CONTROL_WORK_LIMIT);
    entry_retry_after_finished_stop(&short_one, entry_filter_product, inputs,
        2);
    entry_destroy(&short_one);

    /* At the measured allowance the same callback is reachable exactly;
     * cancellation makes the cutoff deterministic before candidate output. */
    entry_fixture_t exact;
    entry_init_inputs(&exact, entry_filter_product, inputs, 2,
        checkpoint_allowance);
    (void)entry_assert_generated_join(&exact, "right", 0);
    entry_join_probe_t exact_probe = {
        .operation = exact.operation,
        .cancel_after = 128,
        .cancel_phase = 17
    };
    entry_join_probe = &exact_probe;
    wl_columnar_join_test_attempt_checkpoint = entry_join_checkpoint;
    entry_complete(&exact);
    wl_columnar_join_test_attempt_checkpoint = NULL;
    entry_join_probe = NULL;
    CHECK(exact_probe.cancelled && exact_probe.phase46_hits == 257
        && exact_probe.phase17_hits == 128
        && exact.reply.execution_result == WL_EVALUATION_CONTROL_CANCELLED
        && !exact.reply.committed);
    entry_finish_original(&exact);
    wl_evaluation_control_report_t exact_report;
    CHECK(!wl_evaluation_control_report(exact.operation, &exact_report)
        && exact_report.result == WL_EVALUATION_CONTROL_CANCELLED
        && exact_report.consumed == checkpoint_allowance);
    entry_retry_after_finished_stop(&exact, entry_filter_product, inputs, 2);
    entry_destroy(&exact);
}

static wl_columnar_eval_serial_framed_host_request_t
entry_request(entry_fixture_t *f, grant_t *grant)
{
    wl_columnar_eval_serial_framed_host_request_t request = f->previous;
    request.funding = grant->control; request.funding_id = grant->id;
    request.operation = f->operation; request.operation_id = f->id;
    request.operation_identity = f->operation_identity;
    request.action = WL_COLUMNAR_EVAL_SERIAL_FRAMED_ADVANCE;
    request.reply = &f->reply;
    return request;
}

typedef struct {
    entry_fixture_t *fixture;
    grant_t *grant;
    wl_columnar_eval_serial_framed_host_request_t request;
    int protocol;
} entry_foreign_thread_t;

static void *
entry_foreign_thread(void *argument)
{
    entry_foreign_thread_t *call = argument;
    call->protocol = entry_host(call->fixture, &call->request, call->grant);
    return NULL;
}

static void
test_entry_authority(void)
{
    entry_fixture_t f; entry_init(&f, entry_simple, entry_rows, 4, 1, 0);
    uint64_t cold = wl_test_evaluation_guard_state(f.session);
    for (unsigned bad = 0; bad < 4; ++bad) {
        grant_t *fresh = entry_grant(&f, 0);
        wl_columnar_eval_serial_framed_host_request_t invalid =
            entry_request(&f, fresh);
        if (bad == 0) ++invalid.funding_id;
        if (bad == 1) invalid.funding_id = 0;
        if (bad == 2) {
            invalid.funding = f.operation; invalid.funding_id = f.id;
        }
        if (bad == 3) {
            CHECK(fresh->id > 1); --invalid.funding_id;
        }
        CHECK(entry_host(&f, &invalid, fresh) == EINVAL
            && f.reply.kind == WL_COLUMNAR_EVAL_SERIAL_FRAMED_REPLY_REJECTED
            && !f.session->cleanup_active
            && wl_test_evaluation_guard_state(f.session) == cold);
        wl_evaluation_control_report_t report;
        CHECK(!wl_evaluation_control_active_attempt_id(fresh->control)
            && !wl_evaluation_control_report(fresh->control, &report)
            && report.attempt_id == fresh->id && !report.consumed
            && !report.result && !report.cleanup_status &&
            !report.execution_status);
    }
    CHECK(!entry_turn(&f, false, 0));
    uint64_t before = wl_test_evaluation_guard_state(f.session);
    grant_t *grant = entry_grant(&f, 0);
    wl_columnar_eval_serial_framed_host_request_t request = entry_request(&f,
            grant);
    ++request.operation_id;
    CHECK(entry_host(&f, &request, grant) == EINVAL
        && wl_test_evaluation_guard_state(f.session) == before);
    grant = entry_grant(&f, 0); request = entry_request(&f, grant);
    wl_plan_relation_t copy = *f.relation;
    CHECK(wl_columnar_eval_serial_framed_relation(&copy, f.session, false,
        &request) == EINVAL);
    CHECK(!wl_evaluation_control_finish(grant->control, &grant->owner, 0, 0));
    CHECK(wl_test_evaluation_guard_state(f.session) == before);
    grant = entry_grant(&f, 0);
    entry_foreign_thread_t call = {.fixture = &f, .grant = grant,
                                   .request = entry_request(&f, grant)};
    wl_thread_t thread;
    CHECK(!wl_thread_create(&thread, entry_foreign_thread, &call));
    CHECK(!wl_thread_join(&thread));
    CHECK(call.protocol == EBUSY &&
        wl_test_evaluation_guard_state(f.session) == before);

    grant = entry_grant(&f, 0); request = entry_request(&f, grant);
    wl_columnar_eval_stack_cleanup_frame_t *foreign = NULL;
    CHECK(!wl_columnar_eval_stack_cleanup_begin(f.session, &foreign));
    uint64_t foreign_before = wl_test_evaluation_guard_state(f.session);
    CHECK(entry_host(&f, &request, grant) == EBUSY
        && wl_test_evaluation_guard_state(f.session) == foreign_before
        && f.session->cleanup_active == foreign);
    CHECK(!wl_columnar_eval_stack_cleanup_finish(&foreign));
    CHECK(wl_test_evaluation_guard_state(f.session) == before);

    entry_until(&f, WL_COLUMNAR_EVAL_SERIAL_FRAMED_PENDING);
    wl_columnar_eval_serial_framed_attempt_t *ctx = entry_context(&f);
    wl_evaluation_control_t *pending = ctx->pending_funding;
    uint64_t pending_id = ctx->pending_funding_id;
    grant = entry_grant(&f, 0); request = entry_request(&f, grant);
    ++request.previous_funding_id;
    before = wl_test_evaluation_guard_state(f.session);
    CHECK(entry_host(&f, &request, grant) == EINVAL
        && ctx->pending_funding == pending &&
        ctx->pending_funding_id == pending_id
        && wl_test_evaluation_guard_state(f.session) == before);
    entry_complete(&f); CHECK(!f.reply.execution_result && f.reply.committed);
    entry_compare(&f, entry_simple, entry_rows, 4, 1); entry_destroy(&f);
}

static void
test_entry_generated_lftj(void)
{
    static const char source[] =
        ".decl input(x:int64)\n.decl a(x:int64)\n.decl b(x:int64)\n"
        ".decl output(x:int64)\noutput(x) :- input(x), a(x), b(x).\n";
    const entry_input_t inputs[] = {
        {"input", entry_rows, 4, 1},
        {"a", entry_rows, 4, 1},
        {"b", entry_rows, 4, 1}
    };
    entry_fixture_t f;
    entry_init_inputs(&f, source, inputs, 3, 0);
    bool lftj = false;
    bool map = false, consolidate = false;
    for (uint32_t i = 0; i < f.relation->op_count; ++i) {
        lftj |= f.relation->ops[i].op == WL_PLAN_OP_LFTJ;
        map |= f.relation->ops[i].op == WL_PLAN_OP_MAP;
        consolidate |= f.relation->ops[i].op == WL_PLAN_OP_CONSOLIDATE;
    }
    CHECK(lftj && map && consolidate);
    entry_complete(&f);
    CHECK(!f.reply.execution_result && f.reply.committed);
    col_rel_t *output = session_find_rel(f.session, "output");
    CHECK(output && output->ncols == 1 && output->nrows == 3);
    CHECK(col_rel_get(output, 0, 0) == 1
        && col_rel_get(output, 1, 0) == 2
        && col_rel_get(output, 2, 0) == 3);
    entry_destroy(&f);

    entry_fixture_t measured;
    entry_init_inputs(&measured, source, inputs, 3, 0);
    entry_complete(&measured);
    entry_finish_original(&measured);
    wl_evaluation_control_report_t report;
    CHECK(!wl_evaluation_control_report(measured.operation, &report)
        && report.consumed > 1);
    uint64_t limit = report.consumed - 1;
    uint64_t exact_limit = report.consumed;
    entry_destroy(&measured);

    entry_fixture_t exact;
    entry_init_inputs(&exact, source, inputs, 3, exact_limit);
    entry_complete(&exact);
    CHECK(!exact.reply.execution_result && exact.reply.committed);
    entry_destroy(&exact);

    entry_fixture_t stopped;
    entry_init_inputs(&stopped, source, inputs, 3, limit);
    col_rel_t **rels_before = stopped.session->rels;
    uint32_t nrels_before = stopped.session->nrels;
    uint64_t reserved_before = wl_columnar_memory_reserved(
        wl_columnar_memory_governor_ref_get(stopped.session->memory_governor));
    entry_complete(&stopped);
    CHECK(stopped.reply.execution_result ==
        WL_EVALUATION_CONTROL_WORK_LIMIT && !stopped.reply.committed
        && !session_rel_hash_lookup(stopped.session, "output")
        && stopped.session->rels == rels_before
        && stopped.session->nrels == nrels_before
        && wl_columnar_memory_reserved(wl_columnar_memory_governor_ref_get(
            stopped.session->memory_governor)) == reserved_before);
    entry_retry_after_stop(&stopped, source, inputs, 3);
    entry_destroy(&stopped);
}

static void
test_entry_generated_lftj_output_policy(void)
{
    static const char source[] =
        ".decl input(x:int64)\n.decl a(x:int64)\n.decl b(x:int64)\n"
        ".decl output(x:int64)\noutput(x) :- input(x), a(x), b(x).\n";
    const entry_input_t inputs[] = {
        {"input", entry_rows, 4, 1}, {"a", entry_rows, 4, 1},
        {"b", entry_rows, 4, 1}
    };
    entry_fixture_t f;
    entry_init_inputs(&f, source, inputs, 3, 0);
    bool lftj = false;
    for (uint32_t i = 0; i < f.relation->op_count; ++i) {
        lftj |= f.relation->ops[i].op == WL_PLAN_OP_LFTJ;
        CHECK(f.relation->ops[i].op != WL_PLAN_OP_JOIN);
    }
    CHECK(lftj);
    f.session->join_output_limit = 1;
    f.session->join_output_peak = 73;
    entry_complete(&f);
    CHECK(!f.reply.execution_result && f.reply.committed);
    const col_rel_t *actual = session_find_rel(f.session, "output");
    CHECK(actual && actual->nrows == 3 && actual->ncols == 1
        && actual->column_types[0] == WIRELOG_TYPE_INT64
        && f.session->join_output_limit == 1
        && f.session->join_output_peak == 73);
    for (uint32_t row = 0; row < 3; ++row)
        CHECK(col_rel_get(actual, row, 0) == (int64_t)row + 1);
    for (unsigned unlimited = 0; unlimited < 2; ++unlimited) {
        wl_session_t *base = NULL;
        CHECK(!wl_session_create(wl_backend_columnar(), f.plan, 1, &base));
        wl_col_session_t *raw = (wl_col_session_t *)base;
        raw->join_batch_bytes = 0;
        raw->join_batch_strict = false;
        for (unsigned i = 0; i < 3; ++i)
            CHECK(!wl_session_insert(base, inputs[i].name, inputs[i].rows,
                inputs[i].count, inputs[i].width));
        atomic_uint_fast64_t shared;
        atomic_init(&shared, 19);
        raw->join_output_limit = 1;
        raw->join_output_peak = 73;
        raw->join_output_shared_count = &shared;
        raw->join_output_shared_limit = unlimited ? 0 : 1;
        CHECK(!wl_columnar_eval_serial_framed_relation(f.relation, raw,
            false, NULL));
        const col_rel_t *expected = session_find_rel(raw, "output");
        CHECK(expected && expected->nrows == actual->nrows
            && expected->ncols == actual->ncols
            && expected->column_types[0] == actual->column_types[0]
            && !strcmp(expected->col_names[0], actual->col_names[0])
            && !expected->timestamps && !actual->timestamps
            && raw->join_output_peak == 73
            && atomic_load_explicit(&shared, memory_order_acquire) == 19);
        for (uint32_t row = 0; row < actual->nrows; ++row)
            CHECK(col_rel_get(expected, row, 0) == col_rel_get(actual, row, 0));
        wl_session_destroy(base);
    }
    entry_destroy(&f);

    /* Shared policy admission is still unsupported by the controlled entry. */
    entry_init_inputs(&f, source, inputs, 3, 0);
    atomic_uint_fast64_t shared;
    atomic_init(&shared, 19);
    f.session->join_output_shared_count = &shared;
    f.session->join_output_shared_limit = 1;
    f.session->join_output_limit = 1;
    f.session->join_output_peak = 73;
    col_rel_t *sources[3];
    col_relation_snapshot_t snapshots[3];
    for (unsigned i = 0; i < 3; ++i) {
        sources[i] = session_find_rel(f.session, inputs[i].name);
        CHECK(sources[i]);
        snapshots[i] = wl_columnar_relation_snapshot(sources[i]);
    }
    uint64_t reserved = wl_columnar_memory_reserved(
        wl_columnar_memory_governor_ref_get(f.session->memory_governor));
    entry_complete(&f);
    CHECK(f.reply.execution_result == ENOTSUP && !f.reply.committed
        && !session_find_rel(f.session, "output")
        && f.session->join_output_peak == 73
        && atomic_load_explicit(&shared, memory_order_acquire) == 19
        && wl_columnar_memory_reserved(wl_columnar_memory_governor_ref_get(
            f.session->memory_governor)) == reserved);
    for (unsigned i = 0; i < 3; ++i) {
        CHECK(session_find_rel(f.session, inputs[i].name) == sources[i]
            && wl_columnar_relation_snapshot_equal(snapshots[i],
            wl_columnar_relation_snapshot(sources[i])));
        CHECK(sources[i]->nrows == inputs[i].count);
        for (uint32_t row = 0; row < inputs[i].count; ++row)
            CHECK(col_rel_get(sources[i], row, 0) == inputs[i].rows[row]);
    }
    entry_destroy(&f);
}

static void
test_entry_generated_lftj_float_nonleading_duplicate_keys(void)
{
    static const char source[] =
        ".decl input(k:float, x:int64)\n"
        ".decl a(y:int64, k:float)\n"
        ".decl b(z:int64, k:float)\n"
        ".decl output(k:float, x:int64, y:int64, z:int64)\n"
        "output(k,x,y,z) :- input(k,x), a(y,k), b(z,k).\n";
    const int64_t input_rows[] = {
        (int64_t)0x4004000000000000, 10,
        (int64_t)0x3ff0000000000000, 11,
        (int64_t)0x4004000000000000, 12,
        (int64_t)0xc008000000000000, 13
    };
    const int64_t a_rows[] = {
        20, (int64_t)0x4004000000000000,
        21, (int64_t)0x3ff0000000000000,
        22, (int64_t)0x4004000000000000,
        23, (int64_t)0xc008000000000000
    };
    const int64_t b_rows[] = {
        30, (int64_t)0x4004000000000000,
        31, (int64_t)0x3ff0000000000000,
        32, (int64_t)0x4004000000000000,
        33, (int64_t)0xc008000000000000
    };
    const entry_input_t inputs[] = {
        {"input", input_rows, 4, 2},
        {"a", a_rows, 4, 2},
        {"b", b_rows, 4, 2}
    };
    entry_fixture_t f;
    entry_init_inputs(&f, source, inputs, 3, 0);
    const wl_plan_op_lftj_t *metadata = NULL;
    for (uint32_t i = 0; i < f.relation->op_count; ++i)
        if (f.relation->ops[i].op == WL_PLAN_OP_LFTJ)
            metadata = f.relation->ops[i].opaque_data;
    CHECK(metadata && metadata->k == 3
        && metadata->key_cols[0] == 0
        && metadata->key_cols[1] == 1
        && metadata->key_cols[2] == 1);
    entry_complete(&f);
    CHECK(!f.reply.execution_result && f.reply.committed);
    const col_rel_t *output = session_rel_hash_lookup(f.session, "output");
    CHECK(output && output->nrows == 10);
    static const int64_t expected[][4] = {
        {(int64_t)0xc008000000000000, 13, 23, 33},
        {0x3ff0000000000000, 11, 21, 31},
        {0x4004000000000000, 10, 20, 30},
        {0x4004000000000000, 10, 20, 32},
        {0x4004000000000000, 10, 22, 30},
        {0x4004000000000000, 10, 22, 32},
        {0x4004000000000000, 12, 20, 30},
        {0x4004000000000000, 12, 20, 32},
        {0x4004000000000000, 12, 22, 30},
        {0x4004000000000000, 12, 22, 32}
    };
    bool seen[sizeof(expected) / sizeof(expected[0])] = {false};
    CHECK(output->ncols == 4);
    for (uint32_t row = 0; row < output->nrows; ++row) {
        bool found = false;
        for (size_t i = 0; i < sizeof(expected) / sizeof(expected[0]); ++i) {
            if (output->columns[0][row] == expected[i][0]
                && output->columns[1][row] == expected[i][1]
                && output->columns[2][row] == expected[i][2]
                && output->columns[3][row] == expected[i][3]) {
                CHECK(!seen[i]);
                seen[i] = true;
                found = true;
                break;
            }
        }
        CHECK(found);
    }
    for (size_t i = 0; i < sizeof(expected) / sizeof(expected[0]); ++i)
        CHECK(seen[i]);
    entry_compare_inputs(&f, source, inputs, 3);
    entry_finish_original(&f);
    entry_destroy(&f);
}

static void
test_entry_generated_lftj_bounded_source_resolution(void)
{
    enum { FILLER_COUNT = 16, INPUT_COUNT = 3 };
    static const int64_t one[] = {7};
    static const char prefix[] =
        "shared_lftj_registry_name_prefix_for_bounded_resolution_";
    char names[INPUT_COUNT][96];
    char fillers[FILLER_COUNT][96];
    char source[8192] = {0};
    size_t used = 0;
    int n = 0;
    for (uint32_t i = 0; i < INPUT_COUNT; ++i) {
        n = snprintf(names[i], sizeof(names[i]), "%sinput_%u", prefix, i);
        CHECK(n > 0 && (size_t)n < sizeof(names[i]));
        n = snprintf(source + used, sizeof(source) - used,
                ".decl %s(k:int64)\n", names[i]);
        CHECK(n > 0 && (size_t)n < sizeof(source) - used);
        used += (size_t)n;
    }
    n = snprintf(source + used, sizeof(source) - used,
            ".decl output(k:int64)\noutput(k) :- %s(k), %s(k), %s(k).\n",
            names[0], names[1], names[2]);
    CHECK(n > 0 && (size_t)n < sizeof(source) - used);
    used += (size_t)n;

    entry_input_t inputs[INPUT_COUNT + FILLER_COUNT];
    for (uint32_t i = 0; i < INPUT_COUNT; ++i)
        inputs[i] = (entry_input_t){names[i], one, 1, 1};
    for (uint32_t i = 0; i < FILLER_COUNT; ++i) {
        n = snprintf(fillers[i], sizeof(fillers[i]), "%sunused_%02u", prefix,
                i);
        CHECK(n > 0 && (size_t)n < sizeof(fillers[i]));
        n = snprintf(source + used, sizeof(source) - used,
                ".decl %s(k:int64)\n", fillers[i]);
        CHECK(n > 0 && (size_t)n < sizeof(source) - used);
        used += (size_t)n;
        inputs[INPUT_COUNT + i] = (entry_input_t){fillers[i], one, 1, 1};
    }

    entry_fixture_t f;
    entry_init_inputs(&f, source, inputs, INPUT_COUNT + FILLER_COUNT, 0);
    bool has_lftj = false;
    for (uint32_t i = 0; i < f.relation->op_count; ++i)
        has_lftj |= f.relation->ops[i].op == WL_PLAN_OP_LFTJ;
    CHECK(has_lftj);
    /* Resolution must leave the normal registry hash untouched while it
     * scans long shared prefixes in the captured relation array. */
    CHECK(f.session->rel_hash_head && f.session->rel_hash_next);
    void *hash_head = f.session->rel_hash_head;
    void *hash_next = f.session->rel_hash_next;

    bool partial_lookup = false;
    for (unsigned turns = 0; turns < 200000; ++turns) {
        wl_columnar_eval_serial_framed_attempt_t *ctx = entry_context(&f);
        if (ctx && ctx->child.lftj.identity == &ctx->child.lftj
            && ctx->child.lftj.phase == WL_COLUMNAR_LFTJ_ATTEMPT_RESOLVE
            && ctx->child.lftj.inputs
            && (ctx->child.lftj.inputs[0].lookup_slot
            || ctx->child.lftj.inputs[0].lookup_name_byte)) {
            wl_columnar_lftj_attempt_t *attempt = &ctx->child.lftj;
            CHECK(attempt->inputs[0].lookup_slot == 0);
            CHECK(attempt->inputs[0].lookup_name_byte > 0);
            CHECK(attempt->input_count == 0);
            CHECK(f.session->rel_hash_head == hash_head
                && f.session->rel_hash_next == hash_next);
            for (uint32_t i = 0; i < INPUT_COUNT + FILLER_COUNT; ++i)
                CHECK(atomic_load_explicit(
                        &f.session->rels[i]->source_access.state,
                        memory_order_acquire) == 0);
            partial_lookup = true;
            break;
        }
        CHECK(f.reply.kind != WL_COLUMNAR_EVAL_SERIAL_FRAMED_REPLY_TERMINAL);
        CHECK(!entry_turn(&f, false, 0));
    }
    CHECK(partial_lookup);
    entry_complete(&f);
    CHECK(!f.reply.execution_result && f.reply.committed);
    const col_rel_t *output = session_rel_hash_lookup(f.session, "output");
    CHECK(output && output->nrows == 1 && output->ncols == 1
        && output->columns[0][0] == 7);
    entry_destroy(&f);
}

static void
test_entry_generated_lftj_empty_sources(void)
{
    static const char source[] =
        ".decl input(k:int64)\n.decl a(k:int64)\n.decl b(k:int64)\n"
        ".decl output(k:int64)\n"
        "output(k) :- input(k), a(k), b(k).\n";
    static const int64_t one[] = {7};
    for (uint32_t empty = 0; empty < 3; ++empty) {
        entry_input_t inputs[] = {
            {"input", one, 1, 1}, {"a", one, 1, 1}, {"b", one, 1, 1}
        };
        inputs[empty].rows = NULL;
        inputs[empty].count = 0;
        entry_fixture_t f;
        entry_init_inputs(&f, source, inputs, 3, 0);
        col_rel_t *empty_relation = col_rel_new_auto(inputs[empty].name, 1);
        CHECK(empty_relation && !session_add_rel(f.session, empty_relation));
        entry_complete(&f);
        CHECK(!f.reply.execution_result && f.reply.committed);
        const col_rel_t *output = session_rel_hash_lookup(f.session,
                "output");
        CHECK(output && output->ncols == 1 && output->nrows == 0);
        entry_destroy(&f);
    }
}

static bool
entry_lftj_source_reached(entry_fixture_t *f, uint32_t index,
    wl_columnar_lftj_source_phase_t phase)
{
    for (unsigned turns = 0; f->reply.kind !=
        WL_COLUMNAR_EVAL_SERIAL_FRAMED_REPLY_TERMINAL; ++turns) {
        CHECK(turns < 200000);
        wl_columnar_eval_serial_framed_attempt_t *ctx = entry_context(f);
        if (ctx && ctx->child.lftj.identity == &ctx->child.lftj
            && ctx->child.lftj.phase == WL_COLUMNAR_LFTJ_ATTEMPT_RESOLVE
            && ctx->child.lftj.inputs && ctx->child.lftj.cursor == index
            && index < ctx->child.lftj.metadata->k
            && ctx->child.lftj.inputs[index].source_phase == phase)
            return true;
        (void)entry_turn(f, false, 0);
    }
    return false;
}

static void
test_entry_generated_lftj_duplicate_names_rejected(void)
{
    static const char source[] =
        ".decl input(k:int64)\n.decl a(k:int64)\n.decl b(k:int64)\n"
        ".decl output(k:int64)\n"
        "output(k) :- input(k), a(k), b(k).\n";
    static const int64_t rows[] = {7};
    static const int64_t different_rows[] = {99};
    const entry_input_t inputs[] = {
        {"input", rows, 1, 1}, {"a", rows, 1, 1}, {"b", rows, 1, 1}
    };
    for (unsigned cached_hash = 0; cached_hash < 2; ++cached_hash) {
        for (unsigned duplicate_later_input = 0;
            duplicate_later_input < 2; ++duplicate_later_input) {
            uint32_t duplicate_slot = duplicate_later_input ? 2u : 0u;
            entry_fixture_t f;
            entry_init_inputs(&f, source, inputs, 3, 0);
            CHECK(f.session->nrels < f.session->rel_cap);
            col_rel_t *duplicate = col_rel_new_like(
                inputs[duplicate_slot].name, f.session->rels[duplicate_slot]);
            bool denied = false;
            CHECK(duplicate && !col_rel_append_rows_atomic(duplicate,
                different_rows, 1, 1, &denied) && !denied);
            uint32_t original_count = f.session->nrels;
            f.session->rels[f.session->nrels++] = duplicate;
            if (cached_hash)
                CHECK(!session_rel_build_hash(f.session));
            else
                session_rel_free_hash(f.session);

            wl_columnar_source_access_writer_t writer = {0};
            if (!duplicate_later_input) CHECK(
                    !wl_columnar_source_access_writer_acquire(
                        &f.session->rels[0]->source_access, &writer));
            else {
                /* Earlier inputs now finish their real reader/key/size pass
                * before a later duplicate lookup. No artificial writer may
                * indefinitely prevent that required earlier acquisition. */
                CHECK(entry_lftj_source_reached(&f, 1,
                    WL_COLUMNAR_LFTJ_SOURCE_LOOKUP));
                wl_columnar_eval_serial_framed_attempt_t *ctx =
                    entry_context(&f);
                CHECK(ctx && ctx->child.lftj.input_count == 1
                    && ctx->child.lftj.inputs[0].reader_held
                    && ctx->child.lftj.inputs[0].reader.owner
                    == &f.session->rels[0]->source_access
                    && ctx->child.lftj.inputs[0].reader.secondary_owner
                    == &f.session->rels[0]->descriptor_access);
            }
            entry_complete(&f);
            CHECK(f.reply.execution_result == ENOTSUP && !f.reply.committed);
            CHECK(atomic_load_explicit(&f.session->rels[0]->source_access.state,
                memory_order_acquire) ==
                (duplicate_later_input ? 0 : WL_COLUMNAR_SOURCE_ACCESS_WRITER));
            for (uint32_t i = 0; i < original_count; ++i) {
                CHECK(!atomic_load_explicit(
                        &f.session->rels[i]->descriptor_access.state,
                        memory_order_acquire));
                if (i || duplicate_later_input)
                    CHECK(!atomic_load_explicit(
                            &f.session->rels[i]->source_access.state,
                            memory_order_acquire));
            }
            bool output_present = false;
            for (uint32_t i = 0; i < f.session->nrels; ++i)
                output_present |= f.session->rels[i]
                    && !strcmp(f.session->rels[i]->name, "output");
            CHECK(!output_present);
            if (!duplicate_later_input)
                CHECK(!wl_columnar_source_access_writer_release(&writer));

            f.session->rels[original_count] = NULL;
            f.session->nrels = original_count;
            col_rel_destroy(duplicate);
            if (cached_hash) {
                session_rel_free_hash(f.session);
                CHECK(!session_rel_build_hash(f.session));
            } else {
                CHECK(!f.session->rel_hash_head && !f.session->rel_hash_next);
            }
            entry_destroy(&f);
        }
    }
}

static void
test_entry_generated_lftj_invalid_source_rows_rejected(void)
{
    static const char source[] =
        ".decl input(k:int64)\n.decl a(k:int64)\n.decl b(k:int64)\n"
        ".decl output(k:int64)\n"
        "output(k) :- input(k), a(k), b(k).\n";
    static const int64_t one[] = {7};
    entry_fixture_t f;
    entry_init(&f, source, one, 1, 1, 0);
    col_rel_t *wide = col_rel_new_auto("input", 65u);
    CHECK(wide);
    wide->nrows = wide->capacity + 1u;
    uint32_t input_slot = f.session->nrels;
    for (uint32_t i = 0; i < f.session->nrels; ++i)
        if (!strcmp(f.session->rels[i]->name, "input")) {
            input_slot = i;
            break;
        }
    CHECK(input_slot < f.session->nrels);
    col_rel_t *old = f.session->rels[input_slot];
    f.session->rels[input_slot] = wide;
    col_rel_destroy(old);

    entry_complete(&f);
    CHECK(f.reply.execution_result == EINVAL && !f.reply.committed);
    CHECK(atomic_load_explicit(&wide->source_access.state,
        memory_order_acquire) == 0);
    bool output_present = false;
    for (uint32_t i = 0; i < f.session->nrels; ++i)
        output_present |= f.session->rels[i]
            && !strcmp(f.session->rels[i]->name, "output");
    CHECK(!output_present);
    entry_destroy(&f);
}

static void
test_entry_generated_lftj_widest_output_row(void)
{
    enum { INPUT_COUNT = 8, INPUT_WIDTH = 8, OUTPUT_WIDTH = 64 };
    char source[8192] = {0};
    size_t used = 0;
    int n = 0;
    for (uint32_t r = 0; r < INPUT_COUNT; ++r) {
        n = snprintf(source + used, sizeof(source) - used,
                ".decl r%u(k:int64", r);
        CHECK(n > 0 && (size_t)n < sizeof(source) - used);
        used += (size_t)n;
        for (uint32_t c = 1; c < INPUT_WIDTH; ++c) {
            n = snprintf(source + used, sizeof(source) - used,
                    ",v%u_%u:int64", r, c);
            CHECK(n > 0 && (size_t)n < sizeof(source) - used);
            used += (size_t)n;
        }
        n = snprintf(source + used, sizeof(source) - used, ")\n");
        CHECK(n > 0 && (size_t)n < sizeof(source) - used);
        used += (size_t)n;
    }
    n = snprintf(source + used, sizeof(source) - used, ".decl output(");
    CHECK(n > 0 && (size_t)n < sizeof(source) - used);
    used += (size_t)n;
    for (uint32_t c = 0; c < OUTPUT_WIDTH; ++c) {
        n = snprintf(source + used, sizeof(source) - used, "%so%u:int64",
                c ? "," : "", c);
        CHECK(n > 0 && (size_t)n < sizeof(source) - used);
        used += (size_t)n;
    }
    n = snprintf(source + used, sizeof(source) - used, ")\noutput(");
    CHECK(n > 0 && (size_t)n < sizeof(source) - used);
    used += (size_t)n;
    for (uint32_t r = 0; r < INPUT_COUNT; ++r) {
        for (uint32_t c = 0; c < INPUT_WIDTH; ++c) {
            n = snprintf(source + used, sizeof(source) - used, "%s%s",
                    r || c ? "," : "", c ? "v" : "k");
            CHECK(n > 0 && (size_t)n < sizeof(source) - used);
            used += (size_t)n;
            if (c) {
                n = snprintf(source + used, sizeof(source) - used, "%u_%u",
                        r, c);
                CHECK(n > 0 && (size_t)n < sizeof(source) - used);
                used += (size_t)n;
            }
        }
    }
    n = snprintf(source + used, sizeof(source) - used, ") :- ");
    CHECK(n > 0 && (size_t)n < sizeof(source) - used);
    used += (size_t)n;
    for (uint32_t r = 0; r < INPUT_COUNT; ++r) {
        n = snprintf(source + used, sizeof(source) - used, "%sr%u(k",
                r ? "," : "", r);
        CHECK(n > 0 && (size_t)n < sizeof(source) - used);
        used += (size_t)n;
        for (uint32_t c = 1; c < INPUT_WIDTH; ++c) {
            n = snprintf(source + used, sizeof(source) - used, ",v%u_%u",
                    r, c);
            CHECK(n > 0 && (size_t)n < sizeof(source) - used);
            used += (size_t)n;
        }
        n = snprintf(source + used, sizeof(source) - used, ")%s",
                r + 1u == INPUT_COUNT ? ".\n" : "");
        CHECK(n > 0 && (size_t)n < sizeof(source) - used);
        used += (size_t)n;
    }

    char names[INPUT_COUNT][8];
    int64_t rows[INPUT_COUNT][INPUT_WIDTH];
    entry_input_t inputs[INPUT_COUNT];
    for (uint32_t r = 0; r < INPUT_COUNT; ++r) {
        n = snprintf(names[r], sizeof(names[r]), "r%u", r);
        CHECK(n > 0 && (size_t)n < sizeof(names[r]));
        rows[r][0] = 7;
        for (uint32_t c = 1; c < INPUT_WIDTH; ++c)
            rows[r][c] = 100 * (int64_t)r + c;
        inputs[r] = (entry_input_t){names[r], rows[r], 1, INPUT_WIDTH};
    }

    entry_fixture_t f;
    entry_init_inputs(&f, source, inputs, INPUT_COUNT, 0);
    const wl_plan_op_lftj_t *metadata = NULL;
    for (uint32_t i = 0; i < f.relation->op_count; ++i)
        if (f.relation->ops[i].op == WL_PLAN_OP_LFTJ)
            metadata = f.relation->ops[i].opaque_data;
    CHECK(metadata && metadata->k == INPUT_COUNT);
    entry_complete(&f);
    CHECK(!f.reply.execution_result && f.reply.committed);
    const col_rel_t *output = session_rel_hash_lookup(f.session, "output");
    CHECK(output && output->nrows == 1 && output->ncols == OUTPUT_WIDTH);
    for (uint32_t r = 0; r < INPUT_COUNT; ++r) {
        CHECK(output->columns[r * INPUT_WIDTH][0] == 7);
        for (uint32_t c = 1; c < INPUT_WIDTH; ++c)
            CHECK(output->columns[r * INPUT_WIDTH + c][0]
                == 100 * (int64_t)r + c);
    }
    entry_destroy(&f);
}

static bool
entry_lftj_phase_reached(entry_fixture_t *f,
    wl_columnar_lftj_attempt_phase_t target,
    wl_columnar_lftj_join_phase_t join_target)
{
    for (unsigned turns = 0; f->reply.kind !=
        WL_COLUMNAR_EVAL_SERIAL_FRAMED_REPLY_TERMINAL; ++turns) {
        CHECK(turns < 200000);
        wl_columnar_eval_serial_framed_attempt_t *ctx = entry_context(f);
        if (ctx && ctx->child.lftj.identity == &ctx->child.lftj
            && ctx->child.lftj.phase == target
            && (target != WL_COLUMNAR_LFTJ_ATTEMPT_JOIN
            || ctx->child.lftj.join_phase == join_target))
            return true;
        (void)entry_turn(f, false, 0);
    }
    return false;
}

static void
entry_assert_lftj_inputs_unchanged(entry_fixture_t *f,
    const entry_input_t *inputs, uint32_t input_count);

static unsigned lftj_writer_release_failures;
static int
lftj_writer_release_fail_once(
    wl_columnar_relation_mutation_single_t *single, unsigned slot)
{
    (void)single;
    if (slot == 0 && lftj_writer_release_failures++ == 0)
        return EIO;
    return 0;
}

static void
test_entry_generated_lftj_writer_end_retry(void)
{
    static const char source[] =
        ".decl input(x:int64)\n.decl a(x:int64)\n.decl b(x:int64)\n"
        ".decl output(x:int64)\noutput(x) :- input(x), a(x), b(x).\n";
    const entry_input_t inputs[] = {
        {"input", entry_rows, 4, 1},
        {"a", entry_rows, 4, 1},
        {"b", entry_rows, 4, 1}
    };
    entry_fixture_t f;
    entry_init_inputs(&f, source, inputs, 3, 0);
    uint64_t reserved_before = wl_columnar_memory_reserved(
        wl_columnar_memory_governor_ref_get(f.session->memory_governor));

    wl_columnar_eval_serial_framed_attempt_t *ctx = NULL;
    for (unsigned turn = 0; turn < 200000; ++turn) {
        ctx = entry_context(&f);
        if (ctx && ctx->child.lftj.identity == &ctx->child.lftj
            && ctx->child.lftj.writer_active)
            break;
        CHECK(f.reply.kind != WL_COLUMNAR_EVAL_SERIAL_FRAMED_REPLY_TERMINAL);
        CHECK(!entry_turn(&f, false, 0));
    }
    CHECK(ctx && ctx->child.lftj.identity == &ctx->child.lftj
        && ctx->child.lftj.writer_active
        && ctx->child.lftj.writer.raw.active);
    lftj_writer_release_failures = 0;
    wl_columnar_relation_test_single_release = lftj_writer_release_fail_once;
    int rc = 0;
    for (unsigned turn = 0; turn < 32 && !lftj_writer_release_failures;
        ++turn)
        rc = entry_turn_action(&f,
                WL_COLUMNAR_EVAL_SERIAL_FRAMED_ABORT, 0);
    wl_columnar_relation_test_single_release = NULL;
    CHECK(!rc && lftj_writer_release_failures == 1);
    ctx = entry_context(&f);
    CHECK(ctx && ctx->phase == WL_COLUMNAR_EVAL_SERIAL_FRAMED_PENDING
        && ctx->child.lftj.writer_active
        && ctx->child.lftj.writer.raw.active
        && ctx->child.lftj.writer.phase ==
        WL_COLUMNAR_RELATION_BATCH_DRAINING);

    /* The next host call supplies a fresh grant, consumes the child refusal,
     * then retries the same retained writer-finalization stage. */
    CHECK(!entry_turn(&f, false, 0));
    entry_complete(&f);
    CHECK(f.reply.execution_result == WL_EVALUATION_CONTROL_CANCELLED
        && !f.reply.committed && !session_rel_hash_lookup(f.session, "output")
        && wl_columnar_memory_reserved(wl_columnar_memory_governor_ref_get(
            f.session->memory_governor)) == reserved_before);
    entry_destroy(&f);
}

static void
test_entry_generated_lftj_successful_writer_end_retry(void)
{
    static const char source[] =
        ".decl input(x:int64)\n.decl a(x:int64)\n.decl b(x:int64)\n"
        ".decl output(x:int64)\noutput(x) :- input(x), a(x), b(x).\n";
    const entry_input_t inputs[] = {
        {"input", entry_rows, 4, 1},
        {"a", entry_rows, 4, 1},
        {"b", entry_rows, 4, 1}
    };
    entry_fixture_t f;
    entry_init_inputs(&f, source, inputs, 3, 0);
    CHECK(entry_lftj_phase_reached(&f, WL_COLUMNAR_LFTJ_ATTEMPT_RELEASE,
        WL_COLUMNAR_LFTJ_JOIN_INPUT_CHECK));
    wl_columnar_eval_serial_framed_attempt_t *ctx = entry_context(&f);
    CHECK(ctx && ctx->child.lftj.writer_active
        && !ctx->child.lftj.semantic_result
        && ctx->child.lftj.writer.raw.active
        && !session_rel_hash_lookup(f.session, "output"));

    lftj_writer_release_failures = 0;
    wl_columnar_relation_test_single_release = lftj_writer_release_fail_once;
    int rc = 0;
    for (unsigned turn = 0; turn < 32 && !lftj_writer_release_failures;
        ++turn)
        rc = entry_turn(&f, false, 0);
    wl_columnar_relation_test_single_release = NULL;
    CHECK(!rc && lftj_writer_release_failures == 1);
    ctx = entry_context(&f);
    CHECK(ctx && ctx->child.lftj.phase == WL_COLUMNAR_LFTJ_ATTEMPT_RELEASE
        && ctx->child.lftj.writer_active
        && ctx->child.lftj.writer.raw.active
        && ctx->child.lftj.writer.phase ==
        WL_COLUMNAR_RELATION_BATCH_DRAINING
        && !ctx->child.lftj.semantic_result
        && !session_rel_hash_lookup(f.session, "output"));

    entry_complete(&f);
    const col_rel_t *output = session_rel_hash_lookup(f.session, "output");
    CHECK(!f.reply.execution_result && f.reply.committed
        && output && output->nrows == 3 && output->ncols == 1
        && output->columns[0][0] == 1 && output->columns[0][1] == 2
        && output->columns[0][2] == 3);
    entry_assert_lftj_inputs_unchanged(&f, inputs, 3);
    entry_destroy(&f);
}

static void
test_entry_generated_lftj_resumable_reader_acquire(void)
{
    static const char source[] =
        ".decl input(x:int64)\n.decl a(x:int64)\n.decl b(x:int64)\n"
        ".decl output(x:int64)\noutput(x) :- input(x), a(x), b(x).\n";
    const entry_input_t inputs[] = {
        {"input", entry_rows, 4, 1},
        {"a", entry_rows, 4, 1},
        {"b", entry_rows, 4, 1}
    };
    entry_fixture_t f;
    entry_init_inputs(&f, source, inputs, 3, 0);
    col_rel_t *input = session_find_rel(f.session, "input");
    CHECK(input);
    CHECK(entry_lftj_source_reached(&f, 0, WL_COLUMNAR_LFTJ_SOURCE_READER));

    wl_columnar_source_access_writer_t descriptor_writer = { 0 };
    CHECK(!wl_columnar_source_access_writer_acquire(
            &input->descriptor_access, &descriptor_writer));
    CHECK(!entry_turn(&f, false, 0));
    wl_columnar_eval_serial_framed_attempt_t *ctx = entry_context(&f);
    CHECK(ctx && ctx->child.lftj.cursor == 0
        && ctx->child.lftj.inputs[0].reader.acquire_stage == 0
        && !ctx->child.lftj.semantic_result);
    CHECK(!wl_columnar_source_access_writer_release(&descriptor_writer));

    CHECK(!entry_turn(&f, false, 0));
    ctx = entry_context(&f);
    CHECK(ctx && ctx->child.lftj.cursor == 0
        && ctx->child.lftj.inputs[0].reader.acquire_stage == 1
        && ctx->child.lftj.inputs[0].reader.owner
        == &input->descriptor_access
        && !ctx->child.lftj.inputs[0].reader.secondary_owner);

    wl_columnar_source_access_writer_t storage_writer = { 0 };
    CHECK(!wl_columnar_source_access_writer_acquire(&input->source_access,
        &storage_writer));
    for (unsigned retry = 0; retry < 2; ++retry) {
        CHECK(!entry_turn(&f, false, 0));
        ctx = entry_context(&f);
        CHECK(ctx && ctx->child.lftj.cursor == 0
            && ctx->child.lftj.inputs[0].reader.acquire_stage == 1
            && ctx->child.lftj.inputs[0].reader.owner
            == &input->descriptor_access
            && !ctx->child.lftj.semantic_result);
    }
    CHECK(!wl_columnar_source_access_writer_release(&storage_writer));
    for (unsigned retry = 0; retry < 16; ++retry) {
        ctx = entry_context(&f);
        if (ctx && ctx->child.lftj.cursor == 1)
            break;
        CHECK(!entry_turn(&f, false, 0));
    }
    ctx = entry_context(&f);
    CHECK(ctx && ctx->child.lftj.cursor == 1
        && ctx->child.lftj.inputs[0].reader.acquire_stage == 0
        && ctx->child.lftj.inputs[0].reader.owner == &input->source_access
        && ctx->child.lftj.inputs[0].reader.secondary_owner
        == &input->descriptor_access);

    entry_complete(&f);
    const col_rel_t *output = session_rel_hash_lookup(f.session, "output");
    CHECK(!f.reply.execution_result && f.reply.committed
        && output && output->nrows == 3);
    entry_assert_lftj_inputs_unchanged(&f, inputs, 3);
    CHECK(atomic_load_explicit(&input->source_access.state,
        memory_order_acquire) == 0
        && atomic_load_explicit(&input->descriptor_access.state,
        memory_order_acquire) == 0);
    entry_destroy(&f);
}

static void
test_entry_generated_lftj_partial_reader_acquire_abort(void)
{
    static const char source[] =
        ".decl input(x:int64)\n.decl a(x:int64)\n.decl b(x:int64)\n"
        ".decl output(x:int64)\noutput(x) :- input(x), a(x), b(x).\n";
    const entry_input_t inputs[] = {
        {"input", entry_rows, 4, 1},
        {"a", entry_rows, 4, 1},
        {"b", entry_rows, 4, 1}
    };
    entry_fixture_t f;
    entry_init_inputs(&f, source, inputs, 3, 0);
    col_rel_t *input = session_find_rel(f.session, "input");
    CHECK(input && entry_lftj_source_reached(&f, 0,
        WL_COLUMNAR_LFTJ_SOURCE_READER));
    wl_columnar_eval_serial_framed_attempt_t *ctx = NULL;
    for (unsigned retry = 0; retry < 16; ++retry) {
        ctx = entry_context(&f);
        if (ctx && ctx->child.lftj.inputs[0].reader.acquire_stage == 1)
            break;
        CHECK(!entry_turn(&f, false, 0));
    }
    ctx = entry_context(&f);
    CHECK(ctx && ctx->child.lftj.inputs[0].reader.acquire_stage == 1
        && ctx->child.lftj.inputs[0].reader.owner
        == &input->descriptor_access);
    CHECK(!entry_turn_action(&f, WL_COLUMNAR_EVAL_SERIAL_FRAMED_ABORT, 0));
    entry_complete(&f);
    CHECK(f.reply.execution_result == WL_EVALUATION_CONTROL_CANCELLED
        && !f.reply.committed && !session_rel_hash_lookup(f.session, "output")
        && atomic_load_explicit(&input->descriptor_access.state,
        memory_order_acquire) == 0
        && atomic_load_explicit(&input->source_access.state,
        memory_order_acquire) == 0);
    entry_assert_lftj_inputs_unchanged(&f, inputs, 3);
    entry_destroy(&f);
}

static void
test_entry_generated_lftj_abort_cleanup_retry(void)
{
    static const char source[] =
        ".decl input(x:int64)\n.decl a(x:int64)\n.decl b(x:int64)\n"
        ".decl output(x:int64)\noutput(x) :- input(x), a(x), b(x).\n";
    const entry_input_t inputs[] = {
        {"input", entry_rows, 4, 1},
        {"a", entry_rows, 4, 1},
        {"b", entry_rows, 4, 1}
    };
    entry_fixture_t f;
    entry_init_inputs(&f, source, inputs, 3, 0);
    col_rel_t **old_rels = f.session->rels;
    uint32_t old_nrels = f.session->nrels;
    uint32_t old_arr_count = f.session->arr_count;
    col_arr_entry_t *old_arr_entries = f.session->arr_entries;
    uint64_t reserved_before = wl_columnar_memory_reserved(
        wl_columnar_memory_governor_ref_get(f.session->memory_governor));

    CHECK(entry_lftj_phase_reached(&f, WL_COLUMNAR_LFTJ_ATTEMPT_SORT,
        WL_COLUMNAR_LFTJ_JOIN_INPUT_CHECK));
    wl_columnar_eval_serial_framed_attempt_t *ctx = entry_context(&f);
    CHECK(ctx && ctx->abort_supported
        && ctx->child.lftj.identity == &ctx->child.lftj
        && ctx->child.lftj.phase == WL_COLUMNAR_LFTJ_ATTEMPT_SORT);
    bool lftj_done = false;
    CHECK(wl_columnar_ops_lftj_attempt_abort(&ctx->child.lftj, &lftj_done,
        f.operation, f.id) == EINVAL
        && !lftj_done
        && ctx->child.lftj.phase == WL_COLUMNAR_LFTJ_ATTEMPT_SORT
        && !ctx->child.lftj.semantic_result);
    grant_t *denied = entry_grant(&f, 1);
    CHECK(!wl_evaluation_control_charge_attempt(denied->control, denied->id,
        1));
    CHECK(wl_columnar_ops_lftj_attempt_abort(&ctx->child.lftj, &lftj_done,
        denied->control, denied->id)
        == WL_EVALUATION_CONTROL_WORK_LIMIT
        && !lftj_done
        && ctx->child.lftj.phase == WL_COLUMNAR_LFTJ_ATTEMPT_SORT
        && !ctx->child.lftj.semantic_result);
    CHECK(wl_evaluation_control_finish(denied->control, &denied->owner,
        0, 0) == WL_EVALUATION_CONTROL_WORK_LIMIT);
    CHECK(!entry_turn_action(&f, WL_COLUMNAR_EVAL_SERIAL_FRAMED_ABORT, 0));
    CHECK(ctx->abort_requested);

    for (unsigned turn = 0; turn < 16
        && ctx->child.lftj.phase != WL_COLUMNAR_LFTJ_ATTEMPT_RELEASE; ++turn)
        CHECK(!entry_turn_action(&f, WL_COLUMNAR_EVAL_SERIAL_FRAMED_ABORT, 0));
    CHECK(ctx->child.lftj.phase == WL_COLUMNAR_LFTJ_ATTEMPT_RELEASE);
    for (unsigned turn = 0; turn < 16
        && ctx->phase == WL_COLUMNAR_EVAL_SERIAL_FRAMED_PENDING; ++turn)
        CHECK(!entry_turn_action(&f, WL_COLUMNAR_EVAL_SERIAL_FRAMED_ABORT, 0));
    CHECK(ctx->phase != WL_COLUMNAR_EVAL_SERIAL_FRAMED_PENDING);
    uint64_t reserved_at_refusal = wl_columnar_memory_reserved(
        wl_columnar_memory_governor_ref_get(f.session->memory_governor));
    int cleanup_refusal = entry_turn_action(&f,
            WL_COLUMNAR_EVAL_SERIAL_FRAMED_ABORT, 1152);
    CHECK(cleanup_refusal == WL_EVALUATION_CONTROL_WORK_LIMIT);
    CHECK(ctx->phase == WL_COLUMNAR_EVAL_SERIAL_FRAMED_PENDING
        && ctx->child.phase == WL_COLUMNAR_EVAL_PLAN_NUMERIC_COMPOSE_PENDING
        && ctx->child.pending_action ==
        WL_COLUMNAR_EVAL_PLAN_NUMERIC_COMPOSE_LFTJ_CHILD
        && ctx->child.lftj.phase == WL_COLUMNAR_LFTJ_ATTEMPT_RELEASE
        && ctx->child.lftj.semantic_result
        == WL_EVALUATION_CONTROL_CANCELLED
        && ctx->child.lftj.inputs[0].reader.owner
        && f.session->rels == old_rels && f.session->nrels == old_nrels
        && !session_rel_hash_lookup(f.session, "output")
        && wl_columnar_memory_reserved(wl_columnar_memory_governor_ref_get(
            f.session->memory_governor)) == reserved_at_refusal);

    entry_complete(&f);
    CHECK(f.reply.execution_result == WL_EVALUATION_CONTROL_CANCELLED
        && !f.reply.committed && !session_rel_hash_lookup(f.session, "output")
        && f.session->rels == old_rels && f.session->nrels == old_nrels
        && f.session->arr_count == old_arr_count
        && f.session->arr_entries == old_arr_entries
        && wl_columnar_memory_reserved(wl_columnar_memory_governor_ref_get(
            f.session->memory_governor)) == reserved_before);
    entry_assert_lftj_inputs_unchanged(&f, inputs, 3);
    entry_finish_original(&f);
    wl_evaluation_control_report_t report;
    CHECK(!wl_evaluation_control_report(f.operation, &report)
        && report.result == WL_EVALUATION_CONTROL_CANCELLED
        && report.consumed > 0);
    entry_retry_after_finished_stop(&f, source, inputs, 3);
    entry_destroy(&f);
}

static uint64_t
entry_lftj_phase_minimum_limit(const char *source,
    const entry_input_t *inputs, uint32_t input_count,
    wl_columnar_lftj_attempt_phase_t target,
    wl_columnar_lftj_join_phase_t join_target)
{
    entry_fixture_t baseline;
    entry_init_inputs(&baseline, source, inputs, input_count, 0);
    entry_complete(&baseline);
    CHECK(!baseline.reply.execution_result && baseline.reply.committed);
    entry_finish_original(&baseline);
    wl_evaluation_control_report_t report;
    CHECK(!wl_evaluation_control_report(baseline.operation, &report)
        && report.consumed > 0);
    uint64_t low = 1, high = report.consumed;
    entry_destroy(&baseline);

    while (low < high) {
        uint64_t middle = low + (high - low) / 2u;
        entry_fixture_t trial;
        entry_init_inputs(&trial, source, inputs, input_count, middle);
        bool reached = entry_lftj_phase_reached(&trial, target, join_target);
        entry_complete(&trial);
        CHECK(trial.reply.execution_result == WL_EVALUATION_CONTROL_WORK_LIMIT
            || (!trial.reply.execution_result && trial.reply.committed));
        entry_finish_original(&trial);
        entry_destroy(&trial);
        if (reached) high = middle;
        else low = middle + 1u;
    }
    return low;
}

static void
entry_assert_lftj_inputs_unchanged(entry_fixture_t *f,
    const entry_input_t *inputs, uint32_t input_count)
{
    for (uint32_t i = 0; i < input_count; ++i) {
        const col_rel_t *rel = session_find_rel(f->session, inputs[i].name);
        CHECK(rel && rel->nrows == inputs[i].count
            && rel->ncols == inputs[i].width);
        for (uint32_t r = 0; r < inputs[i].count; ++r)
            for (uint32_t c = 0; c < inputs[i].width; ++c)
                CHECK(rel->columns[c][r]
                    == inputs[i].rows[(size_t)r * inputs[i].width + c]);
    }
}

static void
test_entry_generated_lftj_stops_inside_child(void)
{
    static const char source[] =
        ".decl input(x:int64)\n.decl a(x:int64)\n.decl b(x:int64)\n"
        ".decl output(x:int64)\noutput(x) :- input(x), a(x), b(x).\n";
    const entry_input_t inputs[] = {
        {"input", entry_rows, 4, 1},
        {"a", entry_rows, 4, 1},
        {"b", entry_rows, 4, 1}
    };
    const struct {
        wl_columnar_lftj_attempt_phase_t phase;
        wl_columnar_lftj_join_phase_t join_phase;
        bool cancel;
    } targets[] = {
        {WL_COLUMNAR_LFTJ_ATTEMPT_COPY, WL_COLUMNAR_LFTJ_JOIN_INPUT_CHECK,
         false},
        {WL_COLUMNAR_LFTJ_ATTEMPT_SORT, WL_COLUMNAR_LFTJ_JOIN_INPUT_CHECK,
         false},
        {WL_COLUMNAR_LFTJ_ATTEMPT_JOIN,
         WL_COLUMNAR_LFTJ_JOIN_PRODUCT_EMIT, false},
        {WL_COLUMNAR_LFTJ_ATTEMPT_SORT, WL_COLUMNAR_LFTJ_JOIN_INPUT_CHECK,
         true}
    };

    for (size_t i = 0; i < sizeof(targets) / sizeof(targets[0]); ++i) {
        int expected_result = targets[i].cancel
            ? WL_EVALUATION_CONTROL_CANCELLED
            : WL_EVALUATION_CONTROL_WORK_LIMIT;
        uint64_t limit = targets[i].cancel ? 0
            : entry_lftj_phase_minimum_limit(source, inputs, 3,
                targets[i].phase, targets[i].join_phase);
        entry_fixture_t stopped;
        entry_init_inputs(&stopped, source, inputs, 3, limit);
        col_rel_t **old_rels = stopped.session->rels;
        uint32_t old_nrels = stopped.session->nrels;
        uint32_t old_arr_count = stopped.session->arr_count;
        col_arr_entry_t *old_arr_entries = stopped.session->arr_entries;
        uint64_t reserved = wl_columnar_memory_reserved(
            wl_columnar_memory_governor_ref_get(
                stopped.session->memory_governor));
        CHECK(entry_lftj_phase_reached(&stopped, targets[i].phase,
            targets[i].join_phase));
        wl_columnar_eval_serial_framed_attempt_t *ctx = entry_context(&stopped);
        CHECK(ctx);
        if (targets[i].cancel)
            wl_evaluation_control_request_cancel(stopped.operation);
        for (unsigned turns = 0; !ctx->child.lftj.semantic_result; ++turns) {
            CHECK(turns < 100);
            (void)entry_turn(&stopped, false, 0);
        }
        CHECK(ctx->child.lftj.semantic_result == expected_result);
        entry_complete(&stopped);
        CHECK(stopped.reply.execution_result == expected_result
            && !stopped.reply.committed
            && !session_rel_hash_lookup(stopped.session, "output")
            && stopped.session->rels == old_rels
            && stopped.session->nrels == old_nrels
            && stopped.session->arr_count == old_arr_count
            && stopped.session->arr_entries == old_arr_entries
            && wl_columnar_memory_reserved(wl_columnar_memory_governor_ref_get(
                stopped.session->memory_governor)) == reserved);
        entry_assert_lftj_inputs_unchanged(&stopped, inputs, 3);
        entry_retry_after_stop(&stopped, source, inputs, 3);
        entry_destroy(&stopped);
    }
}

static void
test_entry_generated_lftj_allocation_precharge(void)
{
    enum { INPUT_COUNT = 3, ROW_COUNT = 256 };
    static const char source[] =
        ".decl input(k:int64)\n.decl a(k:int64)\n.decl b(k:int64)\n"
        ".decl output(k:int64)\noutput(k) :- input(k), a(k), b(k).\n";
    int64_t rows[ROW_COUNT];
    for (uint32_t i = 0; i < ROW_COUNT; ++i)
        rows[i] = (int64_t)i + 1;
    const entry_input_t inputs[] = {
        {"input", rows, ROW_COUNT, 1},
        {"a", rows, ROW_COUNT, 1},
        {"b", rows, ROW_COUNT, 1}
    };
    /* Three row cells and three dynamic type codes share one allocation;
     * each nonempty input pays two arrays and two allocation actions. */
    const uint64_t allocation_tariff = 6u + 8u
        + INPUT_COUNT * (2u * ROW_COUNT + 2u * 8u);
    const uint64_t precharge_prefix = entry_lftj_phase_minimum_limit(source,
            inputs, INPUT_COUNT,
            WL_COLUMNAR_LFTJ_ATTEMPT_ALLOC_PRECHARGE,
            WL_COLUMNAR_LFTJ_JOIN_INPUT_CHECK);
    CHECK(precharge_prefix > 0
        && allocation_tariff > WL_EVALUATION_CONTROL_QUANTUM);

    wl_columnar_lftj_test_clear_hooks();
    entry_fixture_t short_one;
    entry_init_inputs(&short_one, source, inputs, INPUT_COUNT,
        precharge_prefix + allocation_tariff - 1u);
    uint64_t short_reserved = wl_columnar_memory_reserved(
        wl_columnar_memory_governor_ref_get(
            short_one.session->memory_governor));
    CHECK(entry_lftj_phase_reached(&short_one,
        WL_COLUMNAR_LFTJ_ATTEMPT_ALLOC_PRECHARGE,
        WL_COLUMNAR_LFTJ_JOIN_INPUT_CHECK));
    entry_complete(&short_one);
    CHECK(short_one.reply.execution_result == WL_EVALUATION_CONTROL_WORK_LIMIT
        && !short_one.reply.committed
        && wl_columnar_memory_reserved(wl_columnar_memory_governor_ref_get(
            short_one.session->memory_governor)) == short_reserved);
    wl_columnar_lftj_test_hook_state_t short_hooks;
    wl_columnar_lftj_test_get_hook_state(&short_hooks);
    CHECK(short_hooks.controlled_allocation_work_total == allocation_tariff
        && short_hooks.controlled_allocation_work_charged
        < allocation_tariff
        && !short_hooks.controlled_row_allocations
        && !short_hooks.controlled_input_array_allocations
        && !short_hooks.controlled_input_array_bytes);
    entry_retry_after_stop(&short_one, source, inputs, INPUT_COUNT);
    const col_rel_t *short_output = session_rel_hash_lookup(short_one.session,
            "output");
    CHECK(short_output && short_output->nrows == ROW_COUNT);
    entry_destroy(&short_one);

    wl_columnar_lftj_test_clear_hooks();
    entry_fixture_t exact;
    entry_init_inputs(&exact, source, inputs, INPUT_COUNT,
        precharge_prefix + allocation_tariff);
    uint64_t exact_reserved = wl_columnar_memory_reserved(
        wl_columnar_memory_governor_ref_get(exact.session->memory_governor));
    CHECK(entry_lftj_phase_reached(&exact,
        WL_COLUMNAR_LFTJ_ATTEMPT_ALLOC_PRECHARGE,
        WL_COLUMNAR_LFTJ_JOIN_INPUT_CHECK));
    entry_complete(&exact);
    CHECK(exact.reply.execution_result == WL_EVALUATION_CONTROL_WORK_LIMIT
        && !exact.reply.committed
        && wl_columnar_memory_reserved(wl_columnar_memory_governor_ref_get(
            exact.session->memory_governor)) == exact_reserved);
    wl_columnar_lftj_test_hook_state_t exact_hooks;
    wl_columnar_lftj_test_get_hook_state(&exact_hooks);
    CHECK(exact_hooks.controlled_allocation_work_total == allocation_tariff
        && exact_hooks.controlled_allocation_work_charged == allocation_tariff
        && !exact_hooks.controlled_row_allocations
        && !exact_hooks.controlled_input_array_allocations
        && !exact_hooks.controlled_input_array_bytes);
    entry_retry_after_stop(&exact, source, inputs, INPUT_COUNT);
    const col_rel_t *exact_output = session_rel_hash_lookup(exact.session,
            "output");
    CHECK(exact_output && exact_output->nrows == ROW_COUNT);
    entry_destroy(&exact);

    /* The discovered precharge prefix is an empirical host allowance.
     * Independently specified source-reserve/commit stages add466/242.
     * Physical allocation requires actual admission, even after its separate
     * logical allocation tariff has been paid in full. */
    const uint64_t funding[] = {465, 466, 707, 708};
    const uint64_t admitted[] = {388, 466, 645, 708};
    for (unsigned boundary = 0; boundary < 4; ++boundary) {
        wl_columnar_lftj_test_clear_hooks();
        entry_fixture_t governed;
        entry_init_inputs(&governed, source, inputs, INPUT_COUNT,
            precharge_prefix + allocation_tariff + funding[boundary]);
        uint64_t reserved = wl_columnar_memory_reserved(
            wl_columnar_memory_governor_ref_get(
                governed.session->memory_governor));
        CHECK(entry_lftj_phase_reached(&governed,
            WL_COLUMNAR_LFTJ_ATTEMPT_ALLOC_PRECHARGE,
            WL_COLUMNAR_LFTJ_JOIN_INPUT_CHECK));
        entry_complete(&governed);
        uint64_t consumed = 0;
        CHECK(governed.reply.execution_result ==
            WL_EVALUATION_CONTROL_WORK_LIMIT
            && !governed.reply.committed
            && !wl_evaluation_control_test_active_consumed(governed.operation,
            governed.id, &consumed)
            && consumed ==
            precharge_prefix + allocation_tariff + admitted[boundary]
            && wl_columnar_memory_reserved(wl_columnar_memory_governor_ref_get(
                governed.session->memory_governor)) == reserved);
        wl_columnar_lftj_test_hook_state_t hooks;
        wl_columnar_lftj_test_get_hook_state(&hooks);
        CHECK(hooks.controlled_allocation_work_total == allocation_tariff
            && hooks.controlled_allocation_work_charged == allocation_tariff
            && hooks.controlled_row_allocations == (boundary ? 1u : 0u)
            && hooks.controlled_input_array_allocations
            == (boundary ? 2u * INPUT_COUNT : 0u)
            && hooks.controlled_input_array_bytes
            == (boundary ? 2u * INPUT_COUNT * ROW_COUNT *
            sizeof(int64_t) : 0u));
        entry_assert_lftj_inputs_unchanged(&governed, inputs, INPUT_COUNT);
        entry_retry_after_stop(&governed, source, inputs, INPUT_COUNT);
        const col_rel_t *out = session_rel_hash_lookup(governed.session,
                "output");
        CHECK(out && out->nrows == ROW_COUNT);
        entry_destroy(&governed);
    }

    {
        static const int64_t one[] = {7};
        const entry_input_t with_empty[] = {
            {"input", one, 1, 1}, {"a", NULL, 0, 1}, {"b", one, 1, 1}
        };
        wl_columnar_lftj_test_clear_hooks();
        entry_fixture_t empty;
        entry_init_inputs(&empty, source, with_empty, INPUT_COUNT, 0);
        col_rel_t *empty_relation = col_rel_new_auto("a", 1);
        CHECK(empty_relation && !session_add_rel(empty.session,
            empty_relation));
        entry_complete(&empty);
        CHECK(!empty.reply.execution_result && empty.reply.committed);
        const col_rel_t *output = session_rel_hash_lookup(empty.session,
                "output");
        CHECK(output && output->nrows == 0);
        wl_columnar_lftj_test_hook_state_t empty_hooks;
        wl_columnar_lftj_test_get_hook_state(&empty_hooks);
        CHECK(empty_hooks.controlled_row_allocations == 1
            && empty_hooks.controlled_input_array_allocations == 4
            && empty_hooks.controlled_input_array_bytes
            == 4u * sizeof(int64_t));
        entry_destroy(&empty);
    }

    {
        uint64_t total = UINT64_MAX - 1u;
        CHECK(wl_columnar_lftj_test_add_allocation_work(&total, 2u)
            == EOVERFLOW && total == UINT64_MAX - 1u);
        CHECK(!wl_columnar_lftj_test_add_allocation_work(&total, 1u)
            && total == UINT64_MAX);
        CHECK(wl_columnar_lftj_test_add_allocation_work(NULL, 1u) == EINVAL);
    }
    wl_columnar_lftj_test_clear_hooks();
}

static const char entry_filter_large[] =
    ".decl input(x:int64)\n"
    ".decl output(y:int64)\n"
    "output(x+1) :- input(x), x>1.\n";

typedef struct {
    wl_evaluation_control_t *operation;
    uint64_t target_row, phase13_hits;
    bool reached_target;
} entry_filter_probe_t;

static entry_filter_probe_t *entry_filter_probe;

static void
entry_filter_checkpoint(wl_evaluation_control_t *control, unsigned phase,
    uint64_t progress)
{
    entry_filter_probe_t *probe = entry_filter_probe;
    if (!probe || control != probe->operation || phase != 13) return;
    ++probe->phase13_hits;
    if (progress == probe->target_row) probe->reached_target = true;
}

static const wl_plan_op_t *
entry_assert_generated_filter(entry_fixture_t *f)
{
    const wl_plan_op_t *found = NULL;
    for (uint32_t i = 0; i < f->relation->op_count; ++i) {
        const wl_plan_op_t *op = &f->relation->ops[i];
        if (op->op != WL_PLAN_OP_FILTER) continue;
        CHECK(!found);
        found = op;
    }
    CHECK(found && found->filter_expr.data && found->filter_expr.size);
    return found;
}

typedef struct {
    int result;
    uint64_t consumed, phase13_hits;
    bool reached_target;
} entry_filter_trial_t;

static entry_filter_trial_t
entry_filter_run_trial(const int64_t *rows, uint32_t count, uint64_t limit,
    uint64_t target_row)
{
    entry_fixture_t f;
    entry_init(&f, entry_filter_large, rows, count, 1, limit);
    (void)entry_assert_generated_filter(&f);
    entry_filter_probe_t probe = {
        .operation = f.operation, .target_row = target_row
    };
    entry_filter_probe = &probe;
    wl_columnar_filter_test_attempt_checkpoint = entry_filter_checkpoint;
    entry_complete(&f);
    wl_columnar_filter_test_attempt_checkpoint = NULL;
    entry_filter_probe = NULL;
    CHECK(!f.reply.execution_result || f.reply.execution_result ==
        WL_EVALUATION_CONTROL_WORK_LIMIT);
    entry_finish_original(&f);
    wl_evaluation_control_report_t report;
    CHECK(!wl_evaluation_control_report(f.operation, &report)
        && report.result == f.reply.execution_result
        && !report.cleanup_status);
    entry_filter_trial_t trial = {
        .result = f.reply.execution_result,
        .consumed = report.consumed,
        .phase13_hits = probe.phase13_hits,
        .reached_target = probe.reached_target
    };
    entry_destroy(&f);
    return trial;
}

static void
entry_retry_large_filter(entry_fixture_t *f, const int64_t *rows,
    uint32_t count)
{
    CHECK(!wl_evaluation_control_reset(f->operation));
    CHECK(!wl_evaluation_control_configure(f->operation, 0));
    CHECK(!wl_evaluation_control_begin(f->operation,
        f->session->base.operation_admission));
    f->id = wl_evaluation_control_active_attempt_id(f->operation);
    CHECK(f->id);
    f->previous.previous_valid = false;
    memset(&f->reply, 0, sizeof(f->reply));
    f->reply.kind = WL_COLUMNAR_EVAL_SERIAL_FRAMED_REPLY_REJECTED;
    entry_complete(f);
    CHECK(!f->reply.execution_result && f->reply.committed);
    entry_compare(f, entry_filter_large, rows, count, 1);
    const col_rel_t *out = session_rel_hash_lookup(f->session, "output");
    CHECK(out && out->nrows == count - 1 && out->ncols == 1);
    for (uint32_t i = 0; i < out->nrows; ++i)
        CHECK(out->columns[0][i] == (int64_t)i + 3);
}

static void
test_entry_generated_filter_work_boundary(void)
{
    const uint32_t row_count = 4096;
    const uint64_t target_row = 1024;
    int64_t *rows = malloc((size_t)row_count * sizeof(*rows));
    CHECK(rows);
    for (uint32_t i = 0; i < row_count; ++i) rows[i] = (int64_t)i + 1;

    /* Search fresh operations for the first allowance that reaches the
     * known-true target row after predicate evaluation. This observes the
     * actual configured limit without turning cleanup-inclusive report totals
     * into a phase-local tariff. */
    uint64_t high = 256;
    entry_filter_trial_t trial = entry_filter_run_trial(rows, row_count, high,
            target_row);
    while (!trial.reached_target) {
        CHECK(high <= UINT64_MAX / 2);
        high *= 2;
        trial = entry_filter_run_trial(rows, row_count, high, target_row);
    }
    uint64_t low = 1;
    while (low < high) {
        uint64_t mid = low + (high - low) / 2;
        trial = entry_filter_run_trial(rows, row_count, mid, target_row);
        if (trial.reached_target) high = mid;
        else low = mid + 1;
    }
    const uint64_t limit = low;

    entry_filter_trial_t short_trial = entry_filter_run_trial(rows,
            row_count, limit - 1, target_row);
    CHECK(short_trial.result == WL_EVALUATION_CONTROL_WORK_LIMIT
        && !short_trial.reached_target);
    entry_filter_trial_t exact_trial = entry_filter_run_trial(rows,
            row_count, limit, target_row);
    CHECK(exact_trial.result == WL_EVALUATION_CONTROL_WORK_LIMIT
        && exact_trial.reached_target
        && exact_trial.phase13_hits == target_row + 1);
    entry_filter_trial_t repeated_trial = entry_filter_run_trial(rows,
            row_count, limit, target_row);
    CHECK(repeated_trial.result == exact_trial.result
        && repeated_trial.consumed == exact_trial.consumed
        && repeated_trial.phase13_hits == exact_trial.phase13_hits
        && repeated_trial.reached_target);

    entry_fixture_t retry;
    entry_init(&retry, entry_filter_large, rows, row_count, 1, limit);
    (void)entry_assert_generated_filter(&retry);
    col_rel_t **old_rels = retry.session->rels;
    uint32_t old_nrels = retry.session->nrels;
    col_rel_t *old_input = session_find_rel(retry.session, "input");
    uint64_t reserved = wl_columnar_memory_reserved(
        wl_columnar_memory_governor_ref_get(retry.governor));
    entry_filter_probe_t probe = {
        .operation = retry.operation, .target_row = target_row
    };
    entry_filter_probe = &probe;
    wl_columnar_filter_test_attempt_checkpoint = entry_filter_checkpoint;
    entry_complete(&retry);
    wl_columnar_filter_test_attempt_checkpoint = NULL;
    entry_filter_probe = NULL;
    CHECK(retry.reply.execution_result == WL_EVALUATION_CONTROL_WORK_LIMIT
        && probe.reached_target && probe.phase13_hits == target_row + 1
        && !retry.reply.committed
        && !session_rel_hash_lookup(retry.session, "output")
        && retry.session->rels == old_rels && retry.session->nrels == old_nrels
        && session_find_rel(retry.session, "input") == old_input
        && old_input->nrows == row_count
        && wl_columnar_memory_reserved(
            wl_columnar_memory_governor_ref_get(retry.governor)) == reserved
        && !retry.session->cleanup_active && !retry.session->cleanup_pending
        && !retry.session->cleanup_reserved_bytes);
    for (uint32_t i = 0; i < row_count; ++i)
        CHECK(old_input->columns[0][i] == rows[i]);
    entry_finish_original(&retry);
    wl_evaluation_control_report_t retry_report;
    CHECK(!wl_evaluation_control_report(retry.operation, &retry_report)
        && retry_report.result == WL_EVALUATION_CONTROL_WORK_LIMIT
        && retry_report.consumed == exact_trial.consumed);
    entry_retry_large_filter(&retry, rows, row_count);
    entry_destroy(&retry);
    free(rows);
}

static void
scalar_retirement_custom_release(struct ArrowSchema *schema)
{
    (void)schema;
}

static void
test_scalar_retirement_receipt(void)
{
    const uint32_t widths[] = {0, 1, 3, 257};
    for (unsigned test = 0; test < 4; ++test) {
        uint32_t width = widths[test];
        wl_columnar_memory_resolution_t resolution = {
            .budget_bytes = WL_COLUMNAR_MEMORY_MIN_BUDGET,
            .usable_bytes = WL_COLUMNAR_MEMORY_MIN_BUDGET,
            .mode = WL_COLUMNAR_MEMORY_MODE_ENFORCING
        };
        wl_columnar_memory_governor_ref_t *governor =
            wl_columnar_memory_governor_ref_create(&resolution);
        CHECK(governor);
        col_rel_t *relation = NULL;
        CHECK(!wl_columnar_relation_new_auto_governed("retire", width, 4,
            false, governor, &relation));
        int64_t row[257] = {0};
        CHECK(!col_rel_append_row(relation, row));
        uint64_t retained = wl_columnar_memory_reserved(
            wl_columnar_memory_governor_ref_get(governor));
        CHECK(retained);
        wl_mem_ledger_t ledger;
        wl_mem_ledger_init(&ledger, 0);
        if (width == 3) {
            relation->mem_ledger = &ledger;
            wl_mem_ledger_alloc(&ledger, WL_MEM_SUBSYS_RELATION,
                col_rel_owned_ledger_bytes(relation));
        }
        int owner = 0;
        wl_evaluation_control_t *control = control_new(0, &owner);
        CHECK(!wl_evaluation_control_begin(control, &owner));
        uint64_t id = wl_evaluation_control_active_attempt_id(control);
        wl_columnar_relation_scalar_retirement_t receipt = {0};
        if (width == 1) {
            wl_columnar_source_access_reader_t pin = {0};
            CHECK(!col_rel_source_reader_acquire(relation, &pin));
            CHECK(!wl_columnar_relation_scalar_retirement_begin(&receipt,
                relation));
            CHECK(wl_columnar_relation_scalar_retirement_prepare(&receipt,
                control, id) == EAGAIN);
            CHECK(!wl_columnar_relation_scalar_retirement_cancel(&receipt));
            CHECK(!col_rel_source_reader_release(&pin));
            void (*release)(struct ArrowSchema *) = relation->schema.release;
            relation->schema.release = scalar_retirement_custom_release;
            CHECK(!wl_columnar_relation_scalar_retirement_begin(&receipt,
                relation));
            CHECK(wl_columnar_relation_scalar_retirement_prepare(&receipt,
                control, id) == EAGAIN);
            CHECK(wl_columnar_relation_scalar_retirement_prepare(&receipt,
                control, id) == ENOTSUP);
            CHECK(!wl_columnar_relation_scalar_retirement_cancel(&receipt));
            relation->schema.release = release;
        }
        CHECK(!wl_columnar_relation_scalar_retirement_begin(&receipt,
            relation));
        int rc;
        do {
            rc = wl_columnar_relation_scalar_retirement_prepare(&receipt,
                    control, id);
        } while (rc == EAGAIN);
        CHECK(!rc && receipt.ready && relation->nrows == 1);
        CHECK(!wl_columnar_relation_scalar_retirement_cancel(&receipt));
        CHECK(relation->nrows == 1 && !strcmp(relation->name, "retire"));
        CHECK(wl_columnar_memory_reserved(
                wl_columnar_memory_governor_ref_get(governor)) == retained);
        wl_columnar_source_access_reader_t reader = {0};
        CHECK(!col_rel_source_reader_acquire(relation, &reader));
        CHECK(!col_rel_source_reader_release(&reader));
        CHECK(!wl_columnar_relation_scalar_retirement_begin(&receipt,
            relation));
        do {
            rc = wl_columnar_relation_scalar_retirement_prepare(&receipt,
                    control, id);
        } while (rc == EAGAIN);
        CHECK(!rc && !wl_columnar_relation_scalar_retirement_commit(&receipt));
        CHECK(wl_columnar_relation_scalar_retirement_cancel(&receipt) ==
            EINVAL);
        bool freed = false;
        unsigned calls = 0;
        do {
            /* Physical frees receive one unit; credit/ledger tails alternate
             * refused one-unit grants with enough funding to make progress. */
            (void)wl_evaluation_control_finish(control, &owner, 0, 0);
            CHECK(!wl_evaluation_control_reset(control));
            CHECK(!wl_evaluation_control_configure(control,
                (receipt.storage.relation && receipt.phase != 12)
                || calls % 2 ? 1 : 1024));
            CHECK(!wl_evaluation_control_begin(control, &owner));
            id = wl_evaluation_control_active_attempt_id(control);
            rc = wl_columnar_relation_scalar_retirement_step(&receipt, control,
                    id);
            CHECK(rc == 0 || rc == EAGAIN ||
                rc == WL_EVALUATION_CONTROL_WORK_LIMIT);
            if (!receipt.storage.relation) freed = true;
            CHECK(++calls < 10000);
        } while (rc);
        CHECK(freed &&
            receipt.storage.phase ==
            WL_COLUMNAR_RELATION_MANAGED_RETIREMENT_DONE);
        CHECK(!wl_columnar_memory_reserved(wl_columnar_memory_governor_ref_get(
                governor)));
        CHECK(!wl_columnar_relation_scalar_retirement_step(&receipt, control,
            id));
        wl_mem_ledger_snapshot_t snapshot;
        wl_mem_ledger_snapshot(&ledger, &snapshot);
        CHECK(snapshot.current_bytes == 0);
        (void)wl_evaluation_control_finish(control, &owner, 0, 0);
        CHECK(!wl_evaluation_control_detach(control, &owner));
        wl_evaluation_control_release(control);
        wl_columnar_memory_governor_ref_release(governor);
    }
}

/* A request boolean is not the session classifier capability. The same
 * generated plan remains usable by the ordinary bounded controlled route. */
static void
test_entry_streaming_requires_session_authorization(void)
{
    static const char text[] =
        ".decl a(k:int64,x:int64)\n.decl b(k:int64,y:int64)\n"
        ".decl output(k:int64,x:int64,k2:int64,y:int64)\n"
        "output(k,x,k,y) :- a(k,x), b(k,y), x < y.\n";
    const int64_t left[] = {1, 1, 1, 2}, right[] = {1, 3, 1, 4};
    const entry_input_t inputs[] = {{"a", left, 2, 2}, {"b", right, 2, 2}};
    entry_fixture_t f; entry_init_inputs(&f, text, inputs, 2, 0);
    uint64_t baseline = wl_columnar_memory_reserved(
        wl_columnar_memory_governor_ref_get(f.governor));
    f.session->join_batch_bytes = 64;
    f.previous.controlled_materialized_batch_fallback = true;
    CHECK(entry_turn(&f, false, 0) == ENOTSUP);
    CHECK(f.reply.kind == WL_COLUMNAR_EVAL_SERIAL_FRAMED_REPLY_BOOTSTRAP_RECEIPT
        && !f.session->cleanup_active && !f.session->cleanup_pending
        && !session_find_rel(f.session, "output")
        && baseline == wl_columnar_memory_reserved(
            wl_columnar_memory_governor_ref_get(f.governor)));
    CHECK(!entry_turn(&f, false, 0));
    CHECK(f.reply.kind == WL_COLUMNAR_EVAL_SERIAL_FRAMED_REPLY_TERMINAL
        && f.reply.execution_result == ENOTSUP && !f.reply.committed);
    entry_destroy(&f);
    entry_init_inputs(&f, text, inputs, 2, 0);
    entry_complete(&f);
    CHECK(!f.reply.execution_result && f.reply.committed);
    entry_compare_inputs(&f, text, inputs, 2);
    entry_destroy(&f);
}

/* Exercise the real root384 + child128 + ZERO256 composition. */
static void
test_framed_lftj_retirement_funding(void)
{
    fixture_t f;
    fixture_init(&f, 1, 4, false, true, 0);
    char *names[] = {"a", "b", "c"};
    uint32_t keys[] = {0, 0, 0}, projection = 0;
    wl_plan_op_lftj_t metadata = {.k = 3, .rel_names = names, .key_cols = keys};
    wl_plan_op_t ops[] = {{.op = WL_PLAN_OP_LFTJ, .opaque_data = &metadata},
                          {.op = WL_PLAN_OP_MAP, .project_count = 1,
                           .project_indices = &projection},
                          {.op = WL_PLAN_OP_CONSOLIDATE}};
    wl_plan_relation_t plan = {.name = "output", .ops = ops, .op_count = 3};
    begin(&f, &plan);
    for (unsigned n = 0; !f.ctx->child.lftj.output_owned; ++n) {
        CHECK(n < 100000); turn(&f);
    }
    wl_evaluation_control_request_cancel(f.operation);
    wl_columnar_lftj_attempt_t *a = &f.ctx->child.lftj;
    for (unsigned n = 0;
        a->retirement_initializer.phase != WL_COLUMNAR_RELATION_SCALAR_INIT_ZERO
        || f.ctx->phase != WL_COLUMNAR_EVAL_SERIAL_FRAMED_CHILD
        || f.ctx->child.phase == WL_COLUMNAR_EVAL_PLAN_NUMERIC_COMPOSE_PENDING;
        ++n) {
        CHECK(n < 100000); turn(&f);
    }
    unsigned char historic[sizeof(a->retirement)];
    memcpy(historic, &a->retirement, sizeof(historic));
    grant_t *g = grant_begin(&f, 767);
    int rc = host_step(&f, g, false);
    CHECK(rc == WL_EVALUATION_CONTROL_WORK_LIMIT && g->finish_status == rc);
    f.protocol = rc;
    wl_evaluation_control_report_t report;
    CHECK(!wl_evaluation_control_report(g->control,
        &report) && report.consumed == 512
        && a->retirement_initializer.phase ==
        WL_COLUMNAR_RELATION_SCALAR_INIT_ZERO
        && !memcmp(historic, &a->retirement, sizeof(historic)));
    for (unsigned n = 0; f.ctx->phase == WL_COLUMNAR_EVAL_SERIAL_FRAMED_PENDING
        || f.ctx->child.phase == WL_COLUMNAR_EVAL_PLAN_NUMERIC_COMPOSE_PENDING;
        ++n) {
        CHECK(n < 16); turn(&f);
    }
    g = grant_begin(&f, 768);
    CHECK(!host_step(&f, g, false) && !g->finish_status);
    f.protocol = 0;
    CHECK(!wl_evaluation_control_report(g->control,
        &report) && report.consumed == 768
        && a->retirement_initializer.phase ==
        WL_COLUMNAR_RELATION_SCALAR_INIT_ZERO
        && a->retirement_initializer.zero_offset == 64);
    run(&f);
    CHECK(f.ctx->phase == WL_COLUMNAR_EVAL_SERIAL_FRAMED_DONE
        && close_frame(&f) == WL_EVALUATION_CONTROL_CANCELLED);
    fixture_destroy(&f);
}

typedef struct {
    wl_session_t *session;
    wl_evaluation_control_t *original;
    unsigned role, action, hits, reentries;
    bool work_stop, observe_only;
    unsigned seen[7][11];
    wl_evaluation_control_t *explicit_end_grant;
    unsigned explicit_end_hits;
} session_retirement_probe_t;
static session_retirement_probe_t *session_retirement_probe;

static void
session_retirement_probe_checkpoint(wl_evaluation_control_t *funding,
    unsigned role, unsigned action, uint32_t index, const col_rel_t *target)
{
    (void)index;
    session_retirement_probe_t *p = session_retirement_probe;
    CHECK(p && p->session && role && role < 7 && action && action < 11
        && wl_evaluation_control_active_attempt_id(funding));
    ++p->seen[role][action];
    if (role == 1 && action == 7 && funding == p->explicit_end_grant)
        ++p->explicit_end_hits;
    if (action == 6) CHECK(!target || role != 6);
    wl_evaluation_control_report_t before = {0}, after = {0};
    int before_status = wl_evaluation_control_report(p->original, &before);
    CHECK(!before_status || before_status == ENOENT);
    CHECK(wl_session_step(p->session) == EBUSY);
    CHECK(p->session->backend->session_step(p->session) == EBUSY);
    snapshot_capture_t capture = {0};
    CHECK(wl_session_snapshot(p->session, capture_snapshot_tuple,
        &capture) == EBUSY && !capture.count);
    CHECK(p->session->backend->session_snapshot(p->session,
        capture_snapshot_tuple, &capture) == EBUSY
        && !capture.count);
    const int64_t row[] = {99, 99};
    CHECK(wl_session_insert(p->session, role == 6 ? "edge" : "input", row, 1,
        role == 6 ? 2 : 1) == EBUSY);
    wl_session_t *alias = p->session;
    CHECK(wl_session_try_destroy(&alias) == EBUSY && alias == p->session);
    CHECK(wl_evaluation_control_report(p->original, &after) == before_status);
    if (!before_status) CHECK(before.attempt_id == after.attempt_id
            && before.consumed == after.consumed &&
            before.result == after.result);
    ++p->reentries;
    if (!p->hits && role == p->role && action == p->action) {
        ++p->hits;
        if (p->observe_only) return;
        if (p->work_stop) CHECK(wl_evaluation_control_charge(p->original,
                UINT64_MAX)
                == WL_EVALUATION_CONTROL_WORK_LIMIT);
        else wl_evaluation_control_request_cancel(p->original);
    }
}

static bool staging_close_allow_retry;
typedef struct {
    wl_session_t *session;
    wl_evaluation_control_t *control;
    int expected;
    bool idle_destroy;
} retirement_peer_t;

static void *
retirement_peer(void *data)
{
    retirement_peer_t *p = data;
    if (p->idle_destroy) {
        wl_session_t *alias = p->session;
        CHECK(!wl_session_try_destroy(&alias) && !alias);
        p->session = NULL; return NULL;
    }
    uint64_t before[16], after[16];
    CHECK(!wl_columnar_session_test_retirement_view(
            (wl_col_session_t *)p->session, before)
        && (before[0] || (before[7] & 2u)));
    uint64_t id = wl_evaluation_control_active_attempt_id(p->control);
    wl_evaluation_control_report_t original_before = {0}, original_after = {0};
    int before_report = wl_evaluation_control_report(p->control,
            &original_before);
    CHECK(!before_report || before_report == ENOENT);
    uint64_t main_before[16], main_after[16];
    CHECK(!wl_columnar_session_test_main_view(
            (wl_col_session_t *)p->session, main_before));
    /* A completed physical leaf may still have a genuine selected MAIN
     * FINISH/report/TAKE obligation. Its foreign caller is refused by the
     * financier's actor guard before the retained Native WORK disposition. */
    bool financial = main_before[0] && main_before[1] == 3
        && main_before[3] && !main_before[4]
        && (!main_before[15] || main_before[10] || main_before[11])
        && main_before[5] && main_before[6] && main_before[7]
        && main_before[9];
    if (financial) CHECK(!main_before[8] && !main_before[4]);
    int expected = financial ? EBUSY : p->expected;
    wl_session_t *alias = p->session;
    CHECK(wl_session_try_destroy(&alias) == EBUSY && alias == p->session);
    int peer_result = wl_session_step(p->session);
    if (peer_result != expected) {
        uint64_t terminal[16];
        CHECK(!wl_columnar_session_test_terminal_view(
                (wl_col_session_t *)p->session, terminal));
        fprintf(stderr, "retirement peer: rc=%d expected=%d terminal=%" PRIu64
            " route=%" PRIu64 " registered=%" PRIu64 " flags=%" PRIu64 "\n",
            peer_result, expected, terminal[0], terminal[1], before[0],
            before[7]);
    }
    CHECK(peer_result == expected);
    CHECK(!wl_columnar_session_test_main_view(
            (wl_col_session_t *)p->session, main_after)
        && !memcmp(main_before, main_after, sizeof(main_before)));
    CHECK(wl_evaluation_control_active_attempt_id(p->control) == id);
    CHECK(wl_session_try_destroy(&alias) == EBUSY && alias == p->session);
    CHECK(!wl_columnar_session_test_retirement_view(
            (wl_col_session_t *)p->session, after)
        && !memcmp(before, after, sizeof(before)));
    CHECK(wl_evaluation_control_report(p->control,
        &original_after) == before_report);
    if (!before_report) CHECK(original_before.attempt_id ==
            original_after.attempt_id
            && original_before.limit == original_after.limit &&
            original_before.consumed == original_after.consumed
            && original_before.result == original_after.result &&
            original_before.stop_reason == original_after.stop_reason);
    return NULL;
}

static void
retirement_run_peer(wl_session_t *session, wl_evaluation_control_t *control,
    int expected)
{
    retirement_peer_t p = {.session = session, .control = control,
                           .expected = expected,
                           .idle_destroy = expected == 0};
    wl_thread_t thread;
    CHECK(!wl_thread_create(&thread, retirement_peer,
        &p) && !wl_thread_join(&thread));
    CHECK(p.session == (expected ? session : NULL));
}

/* These tests qualify the retained narrow staging protocol. Four-op FILTER
 * heads use the general transaction; all rows here are positive, so the
 * identity fixture preserves their concrete mutation/event histories. */
static wl_plan_t *
staging_identity_plan(wirelog_program_t **program)
{
    wirelog_error_t error;
    *program = wirelog_parse_string(
        ".decl input(x:int64)\n"
        ".decl output(x:int64)\n"
        "output(x) :- input(x).\n", &error);
    CHECK(*program);
    wl_plan_t *plan = NULL;
    CHECK(!wl_plan_from_program(*program, &plan));
    CHECK(plan->stratum_count == 1 && plan->strata[0].relation_count == 1);
    const wl_plan_relation_t *r = &plan->strata[0].relations[0];
    CHECK(r->op_count == 3 && r->ops[0].op == WL_PLAN_OP_VARIABLE
        && r->ops[1].op == WL_PLAN_OP_MAP
        && r->ops[1].project_count == 1 && r->ops[1].project_indices
        && r->ops[1].project_indices[0] == 0
        && r->ops[2].op == WL_PLAN_OP_CONSOLIDATE);
    return plan;
}

static void
test_session_retirement_initialization_stops(void)
{
    static const char general[] =
        ".decl input(x:int64)\n.decl output(x:int64)\n.decl other(x:int64)\n"
        "output(x) :- input(x), x > 0.\nother(x) :- input(x), x > 1.\n";
    static const char binary[] =
        ".decl edge(x:int64,y:int64)\n.decl path(x:int64,y:int64)\n"
        "path(x,y) :- edge(x,y).\n"
        "path(x,w) :- path(x,y), edge(y,z), edge(z,w).\n";
    const unsigned stages[] = {1, 2, 3, 4, 8, 6};
    const unsigned managed_stages[] = {10, 1, 6};
    for (unsigned kind = 0; kind < 4; ++kind)
        for (unsigned trial = 0; trial < (kind == 2 ? 4u : kind ? 7u : 6u);
            ++trial){
            bool peer_case = kind && trial == (kind == 2 ? 3u : 6u);
            unsigned stage = peer_case ? (kind == 2 ? 10u : 1u)
                : kind == 2 ? managed_stages[trial] : stages[trial];
            const char *source = kind == 1 ? general : kind ==
                2 ? binary : recursive_transaction_source;
            wirelog_error_t error;
            wirelog_program_t *program = NULL;
            wl_plan_t *plan = NULL;
            if (!kind) plan = staging_identity_plan(&program);
            else {
                program = wirelog_parse_string(source, &error);
                CHECK(program && !wl_plan_from_program(program, &plan));
            }
            wl_columnar_memory_resolution_t resolution = {
                .budget_bytes = WL_COLUMNAR_MEMORY_MIN_BUDGET,
                .usable_bytes = WL_COLUMNAR_MEMORY_MIN_BUDGET,
                .mode = WL_COLUMNAR_MEMORY_MODE_ENFORCING
            };
            wl_columnar_memory_governor_ref_t *g =
                wl_columnar_memory_governor_ref_create(&resolution);
            CHECK(g);
            wl_evaluation_control_t *control = NULL;
            CHECK(!wl_evaluation_control_create(0, &control));
            wl_session_options_t options; wl_session_options_init(&options);
            options.evaluation_control = control; options.memory_governor = g;
            wl_session_t *session = NULL, *reference = NULL;
            CHECK(!wl_session_create_with_options(wl_backend_columnar(), plan,
                1, &options, &session));
            CHECK(!wl_session_create(wl_backend_columnar(), plan, 1,
                &reference));
            if (kind == 2) ((wl_col_session_t *)session)->diff_enabled = false;
            observed_multi_capture_t *events = calloc(1, sizeof(*events));
            CHECK(events);
            if (kind != 2) wl_session_set_delta_cb(session,
                    observed_multi_capture, events);
            const int64_t input[] = {1, 3, 8},
                edges[] = {1, 2, 2, 3, 3, 4, 4, 5};
            const int64_t seed[] = {1, 2}, extra[] = {2, 3};
            for (unsigned n = 0; n < 2; ++n) {
                wl_session_t *s = n ? reference : session;
                if (kind < 2) CHECK(!wl_session_insert(s, "input", input, 3,
                        1));
                else if (kind == 2) CHECK(!wl_session_insert(s, "edge", edges,
                        4, 2));
                else {
                    CHECK(!wl_session_insert(s, "links", edges, 4, 2));
                    CHECK(!wl_session_insert(s, "seeds", seed, 1, 2));
                    CHECK(!wl_session_insert(s, "extra", extra, 1, 2));
                }
            }
            const col_rel_t *old = NULL;
            col_relation_snapshot_t old_image = {0};
            if (kind < 2) {
                CHECK(!observed_multi_step(session) &&
                    !wl_session_step(reference));
                old = session_find_rel((wl_col_session_t *)session, "output");
                CHECK(old); old_image = wl_columnar_relation_snapshot(old);
                int64_t removed = 3;
                CHECK(!wl_session_remove(session, "input", &removed, 1, 1));
                CHECK(!wl_session_remove(reference, "input", &removed, 1, 1));
                CHECK(!wl_evaluation_control_reset(control));
            }
            const char *input_name = kind < 2 ? "input" : kind ==
                2 ? "edge" : "links";
            col_rel_t *actual_input =
                session_find_rel((wl_col_session_t *)session, input_name);
            col_relation_snapshot_t input_image =
                wl_columnar_relation_snapshot(actual_input);
            unsigned before_events = events->count;
            session_retirement_probe_t probe = {.session = session,
                                                .original = control,
                                                .role = kind == 0 ? 1 : kind ==
                                                    1 ? 3 : kind == 2 ? 6 : 2,
                                                .action = stage,
                                                .observe_only = peer_case};
            session_retirement_probe = &probe;
            wl_columnar_session_test_retirement_checkpoint =
                session_retirement_probe_checkpoint;
            int rc;
            bool peer_selected = false, peer_done = false,
                peer_descriptor = false;
            if (peer_case) {
                uint64_t view[16];
                rc = EAGAIN;
                for (unsigned n = 0; rc == EAGAIN; ++n) {
                    CHECK(n < 100000);
                    rc = wl_session_step(session);
                    if (rc != EAGAIN) break;
                    CHECK(!wl_columnar_session_test_retirement_view(
                            (wl_col_session_t *)session, view));
                    bool target = view[0] &&
                        (kind == 1 ? view[3] == 13 && view[4] >= 2 && view[15]
                        : kind == 2 ? probe.seen[6][10] !=
                        0 : probe.seen[2][1] != 0);
                    if (target && !peer_selected) {
                        retirement_run_peer(session, control, EAGAIN);
                        peer_selected = true;
                    }
                    if (view[0] &&
                        (kind == 2 ? view[10] != 0 : kind == 3 &&
                        (view[10] & 1u)) && !peer_done){
                        retirement_run_peer(session, control, EAGAIN);
                        peer_done = true;
                    }
                    if (kind == 2 && view[0] && view[13] && !peer_descriptor) {
                        retirement_run_peer(session, control, EAGAIN);
                        peer_descriptor = true;
                    }
                }
                CHECK(!rc && peer_selected && (kind == 1 || peer_done)
                    && (kind != 2 || peer_descriptor));
                CHECK(!wl_columnar_session_test_retirement_view(
                        (wl_col_session_t *)session, view) && !view[0]);
            } else if (kind == 1 && trial == 0) {
                bool saw_disposal = false; uint64_t view[16]; rc = EAGAIN;
                for (unsigned n = 0; rc == EAGAIN; ++n) {
                    CHECK(n < 100000); rc = wl_session_step(session);
                    if (rc != EAGAIN) break;
                    CHECK(!wl_columnar_session_test_retirement_view(
                            (wl_col_session_t *)session, view));
                    if (view[0] && view[11] == 5 && !saw_disposal) {
                        retirement_run_peer(session, control, EAGAIN);
                        saw_disposal = true;
                    }
                }
                CHECK(saw_disposal);
            } else rc = observed_multi_step(session);
            wl_columnar_session_test_retirement_checkpoint = NULL;
            session_retirement_probe = NULL;
            bool published = peer_case || (kind < 2 && stage == 6);
            if (probe.hits != 1 || !probe.reentries ||
                rc != (published ? 0 : WL_EVALUATION_CONTROL_CANCELLED))
                fprintf(stderr,
                    "retirement history: kind=%u trial=%u stage=%u hits=%u reentries=%u rc=%d published=%d\n",
                    kind, trial, stage, probe.hits, probe.reentries, rc,
                    published);
            CHECK(probe.hits == 1 && probe.reentries &&
                rc == (published ? 0 : WL_EVALUATION_CONTROL_CANCELLED));
            CHECK(wl_columnar_relation_snapshot_equal(input_image,
                wl_columnar_relation_snapshot(actual_input)));
            if (!published) {
                const col_rel_t *head =
                    session_find_rel((wl_col_session_t *)session,
                        kind == 2 ? "path"
                    : kind == 3 ? "result" : "output");
                CHECK(head == old && events->count == before_events);
                if (old) CHECK(wl_columnar_relation_snapshot_equal(old_image,
                        wl_columnar_relation_snapshot(old)));
                CHECK(!wl_evaluation_control_reset(control));
                CHECK(!observed_multi_step(session));
            }
            CHECK(!wl_session_step(reference));
            const char *head_name = kind == 2 ? "path" : kind ==
                3 ? "result" : "output";
            const col_rel_t *out = session_find_rel((wl_col_session_t *)session,
                    head_name);
            const col_rel_t *raw =
                session_find_rel((wl_col_session_t *)reference, head_name);
            CHECK(out && raw && out->nrows == raw->nrows &&
                out->ncols == raw->ncols);
            for (uint32_t r = 0; r < raw->nrows; ++r)
                for (uint32_t c = 0; c < raw->ncols;
                    ++c) CHECK(out->columns[c][r] == raw->columns[c][r]);
            retirement_run_peer(session, control, 0); session = NULL;
            CHECK(!wl_session_try_destroy(&reference));
            wl_evaluation_control_release(control);
            /* The program/plan still owns its actual governed intern table.
             * Drop those final owners before requiring all credit returned. */
            wl_plan_free(plan); wirelog_program_free(program);
            CHECK(!wl_columnar_memory_reserved(
                    wl_columnar_memory_governor_ref_get(g)));
            wl_columnar_memory_governor_ref_release(g); free(events);
        }
}

extern bool wl_columnar_session_test_begin_failure_metadata_token(
    const wl_col_session_t *, const wl_columnar_memory_reservation_t *);
extern int wl_columnar_session_test_begin_failure_consumed(
    const wl_col_session_t *,
    const wl_columnar_memory_reservation_t *, uint64_t *);
static wl_session_t *begin_failure_metadata_session;
static wl_evaluation_control_t *begin_failure_metadata_control;
static wl_columnar_memory_governor_ref_t *begin_failure_metadata_governor;
static unsigned begin_failure_metadata_hits[2];
static bool begin_failure_metadata_in_hook;

static void
begin_failure_metadata_checkpoint(wl_columnar_memory_reservation_t *token,
    unsigned phase)
{
    if (begin_failure_metadata_in_hook || !begin_failure_metadata_session
        || (phase != WL_COLUMNAR_MEMORY_TEST_FINISH_PREPARING
        && phase != WL_COLUMNAR_MEMORY_TEST_FINISH_RELEASING)
        || !wl_columnar_session_test_begin_failure_metadata_token(
            (wl_col_session_t *)begin_failure_metadata_session, token)) return;
    begin_failure_metadata_in_hook = true;
    unsigned index = phase == WL_COLUMNAR_MEMORY_TEST_FINISH_RELEASING;
    ++begin_failure_metadata_hits[index];
    bool terminal = wl_columnar_session_test_terminal_credit(
        (wl_col_session_t *)begin_failure_metadata_session, token);
    uint64_t before[16], after[16];
    CHECK(!wl_columnar_session_test_retirement_view(
            (wl_col_session_t *)begin_failure_metadata_session, before)
        && !before[0] && (terminal ? (before[7] & 2u)
        && wl_columnar_session_test_terminal_busy(
            (wl_col_session_t *)begin_failure_metadata_session)
        : (before[7] & 6u) == 6u));
    uint64_t consumed, consumed_after;
    CHECK(!wl_columnar_session_test_begin_failure_consumed(
            (wl_col_session_t *)begin_failure_metadata_session, token,
            &consumed));
    if (terminal) {
        uint64_t view[16];
        CHECK(!wl_columnar_session_test_terminal_view(
                (wl_col_session_t *)begin_failure_metadata_session, view)
            && !view[2] && view[3] == token->bytes && view[3]
            && view[5] >= view[3] && consumed == 128);
    }
    uint64_t state = atomic_load_explicit(&token->state, memory_order_acquire);
    uint64_t owner = atomic_load_explicit(&token->owner_bits,
            memory_order_relaxed);
    uint64_t bytes = token->bytes, release_bytes = token->release_bytes;
    uint8_t mode = token->release_mode, from = token->release_from_state;
    const void *identity = token->identity;
    wl_columnar_memory_governor_t *governor = token->governor;
    uint64_t reserved = wl_columnar_memory_reserved(governor);
    bool sole =
        wl_columnar_memory_governor_ref_is_sole(
        begin_failure_metadata_governor);
    wl_evaluation_control_report_t original, unchanged;
    CHECK(!wl_evaluation_control_report(begin_failure_metadata_control,
        &original));
    const col_rel_t *source = session_find_rel(
        (wl_col_session_t *)begin_failure_metadata_session, "links");
    CHECK(source && source->nrows == 3);
    int64_t rows[6];
    for (unsigned row = 0; row < 3; ++row)
        for (unsigned col = 0; col < 2;
            ++col) rows[row * 2 + col] = source->columns[col][row];
    CHECK(wl_session_step(begin_failure_metadata_session) == EBUSY);
    CHECK(begin_failure_metadata_session->backend->session_step(
            begin_failure_metadata_session) == EBUSY);
    snapshot_capture_t capture = {0};
    CHECK(begin_failure_metadata_session->backend->session_snapshot(
            begin_failure_metadata_session, capture_snapshot_tuple,
            &capture) == EBUSY && !capture.count);
    wl_session_t *alias = begin_failure_metadata_session;
    CHECK(wl_session_try_destroy(&alias) == EBUSY &&
        alias == begin_failure_metadata_session);
    CHECK(!wl_columnar_session_test_retirement_view(
            (wl_col_session_t *)begin_failure_metadata_session, after)
        && !memcmp(before, after, sizeof(before)));
    CHECK(!wl_evaluation_control_active_attempt_id(
            begin_failure_metadata_control)
        && !wl_evaluation_control_report(begin_failure_metadata_control,
        &unchanged)
        && unchanged.attempt_id == original.attempt_id &&
        unchanged.limit == original.limit
        && unchanged.consumed == original.consumed &&
        unchanged.result == original.result
        && unchanged.stop_reason == original.stop_reason
        && unchanged.execution_status == original.execution_status
        && unchanged.cleanup_status == original.cleanup_status);
    CHECK(!wl_columnar_session_test_begin_failure_consumed(
            (wl_col_session_t *)begin_failure_metadata_session, token,
            &consumed_after)
        && consumed == consumed_after);
    CHECK(state == atomic_load_explicit(&token->state, memory_order_acquire)
        && owner == atomic_load_explicit(&token->owner_bits,
        memory_order_relaxed)
        && bytes == token->bytes && release_bytes == token->release_bytes
        && mode == token->release_mode && from == token->release_from_state
        && identity == token->identity && governor == token->governor
        && reserved == wl_columnar_memory_reserved(governor)
        && sole ==
        wl_columnar_memory_governor_ref_is_sole(
            begin_failure_metadata_governor));
    CHECK(source ==
        session_find_rel((wl_col_session_t *)begin_failure_metadata_session,
        "links")
        && source->nrows == 3);
    for (unsigned row = 0; row < 3; ++row)
        for (unsigned col = 0; col < 2;
            ++col) CHECK(rows[row * 2 + col] == source->columns[col][row]);
    begin_failure_metadata_in_hook = false;
}

static void
test_retirement_retained_work_native_owner(void)
{
    /* The supported full-image mode retains a stopped round; the frontier
     * mode has its own discard-on-stop lifecycle qualification above. */
    const char *source = recursive_transaction_source;
    for (unsigned max_id = 0; max_id < 2; ++max_id) {
        wirelog_error_t error;
        wirelog_program_t *program = wirelog_parse_string(source, &error);
        wl_plan_t *plan = NULL;
        CHECK(program && !wl_plan_from_program(program, &plan));
        wl_evaluation_control_t *control = NULL;
        CHECK(!wl_evaluation_control_create(UINT64_C(1000000000), &control));
        wl_columnar_memory_resolution_t resolution = {
            .budget_bytes = WL_COLUMNAR_MEMORY_MIN_BUDGET,
            .usable_bytes = WL_COLUMNAR_MEMORY_MIN_BUDGET,
            .mode = WL_COLUMNAR_MEMORY_MODE_ENFORCING
        };
        wl_columnar_memory_governor_ref_t *g =
            wl_columnar_memory_governor_ref_create(&resolution);
        CHECK(g);
        wl_session_options_t options; wl_session_options_init(&options);
        options.evaluation_control = control; options.memory_governor = g;
        wl_session_t *session = NULL, *reference = NULL;
        CHECK(!wl_session_create_with_options(wl_backend_columnar(), plan, 1,
            &options, &session));
        CHECK(!wl_session_create(wl_backend_columnar(), plan, 1, &reference));
        ((wl_col_session_t *)session)->diff_enabled = false;
        const int64_t rows[] = {1, 2, 2, 3, 3, 4}, seeds[] = {1, 2},
            extra[] = {2, 3};
        wl_session_t *sessions[] = {session, reference};
        for (unsigned n = 0; n < 2; ++n) {
            CHECK(!wl_session_insert(sessions[n], "links", rows, 3, 2)
                && !wl_session_insert(sessions[n], "seeds", seeds, 1, 2)
                && !wl_session_insert(sessions[n], "extra", extra, 1, 2));
        }
        observed_multi_capture_t *events = calloc(1, sizeof(*events));
        CHECK(events);
        wl_session_set_delta_cb(session, observed_multi_capture, events);
        if (max_id) CHECK(!wl_evaluation_control_test_seed_attempt_id(control,
                session->operation_admission, UINT64_MAX - 1));
        session_retirement_probe_t probe = {.session = session,
                                            .original = control,
                                            .role = 2, .action = 4,
                                            .work_stop = true};
        session_retirement_probe = &probe;
        wl_columnar_session_test_retirement_checkpoint =
            session_retirement_probe_checkpoint;
        int stopped = observed_multi_step(session);
        if (stopped != WL_EVALUATION_CONTROL_WORK_LIMIT || probe.hits != 1)
            fprintf(stderr, "retained work fixture: rc=%d hits=%u\n", stopped,
                probe.hits);
        CHECK(stopped == WL_EVALUATION_CONTROL_WORK_LIMIT && probe.hits == 1);
        uint64_t view[16];
        CHECK(!wl_columnar_session_test_retirement_view(
                (wl_col_session_t *)session, view)
            && view[0] && view[7] &&
            !wl_evaluation_control_active_attempt_id(control)
            && !events->count && !session_find_rel((wl_col_session_t *)session,
            "reach"));
        wl_evaluation_control_report_t original, unchanged;
        CHECK(!wl_evaluation_control_report(control, &original)
            && original.result == WL_EVALUATION_CONTROL_WORK_LIMIT
            && original.stop_reason == WL_EVALUATION_CONTROL_WORK_LIMIT);
        retirement_run_peer(session, control, WL_EVALUATION_CONTROL_WORK_LIMIT);
        CHECK(!wl_evaluation_control_reset(control) &&
            !wl_evaluation_control_configure(control, 0));
        retirement_run_peer(session, control, WL_EVALUATION_CONTROL_WORK_LIMIT);
        CHECK(!wl_evaluation_control_report(control, &unchanged)
            && unchanged.attempt_id == original.attempt_id &&
            unchanged.consumed == original.consumed
            && unchanged.limit == original.limit &&
            unchanged.result == original.result);
        if (max_id) {
            CHECK(original.attempt_id == UINT64_MAX);
            CHECK(controlled_recursive_run(session,
                control) == WL_EVALUATION_CONTROL_WORK_LIMIT);
            CHECK(!wl_columnar_session_test_retirement_view(
                    (wl_col_session_t *)session, view)
                && (view[7] & 2u) && view[0]);
            retirement_run_peer(session, control,
                WL_EVALUATION_CONTROL_WORK_LIMIT);
            wl_columnar_session_test_retirement_checkpoint = NULL;
            session_retirement_probe = NULL;
            begin_failure_metadata_session = session;
            begin_failure_metadata_control = control;
            begin_failure_metadata_governor = g;
            begin_failure_metadata_hits[0] = begin_failure_metadata_hits[1] = 0;
            serial_memory_checkpoint = begin_failure_metadata_checkpoint;
            bool metadata_pending = false;
            int result;
            for (unsigned turn = 0;; ++turn) {
                CHECK(turn < 100000);
                CHECK(!wl_columnar_session_test_retirement_view(
                        (wl_col_session_t *)session, view));
                if (!view[0] && (view[7] & 2u)) {
                    metadata_pending = true;
                    retirement_run_peer(session, control,
                        WL_EVALUATION_CONTROL_WORK_LIMIT);
                }
                result = wl_session_step(session);
                CHECK(!wl_evaluation_control_active_attempt_id(control)
                    && !wl_evaluation_control_report(control, &unchanged)
                    && unchanged.attempt_id == original.attempt_id
                    && unchanged.limit == original.limit &&
                    unchanged.consumed == original.consumed
                    && unchanged.result == original.result &&
                    unchanged.stop_reason == original.stop_reason
                    && unchanged.execution_status == original.execution_status
                    && unchanged.cleanup_status == original.cleanup_status
                    && !events->count &&
                    !session_find_rel((wl_col_session_t *)session, "reach"));
                if (result != WL_EVALUATION_CONTROL_WORK_LIMIT) break;
            }
            serial_memory_checkpoint = NULL;
            begin_failure_metadata_session = NULL;
            begin_failure_metadata_control = NULL;
            begin_failure_metadata_governor = NULL;
            CHECK(begin_failure_metadata_hits[0] &&
                begin_failure_metadata_hits[1]);
            CHECK(result == EOVERFLOW && metadata_pending);
            CHECK(wl_session_step(session) == EOVERFLOW
                && !wl_evaluation_control_active_attempt_id(control));
        } else {
            CHECK(wl_session_step(session) == EAGAIN &&
                wl_evaluation_control_active_attempt_id(control));
            CHECK(!wl_columnar_session_test_retirement_view(
                    (wl_col_session_t *)session, view)
                && view[0] && !view[7]);
            retirement_run_peer(session, control, EAGAIN);
            wl_columnar_session_test_retirement_checkpoint = NULL;
            session_retirement_probe = NULL;
            CHECK(!observed_multi_step(session) && !wl_session_step(reference));
            CHECK(!wl_columnar_session_test_retirement_view(
                    (wl_col_session_t *)session, view) && !view[0]);
            const col_rel_t *out = session_find_rel((wl_col_session_t *)session,
                    "reach");
            const col_rel_t *raw =
                session_find_rel((wl_col_session_t *)reference, "reach");
            CHECK(out && raw && out->nrows == 5 && raw->nrows == 5 &&
                events->count == 15);
            for (unsigned row = 0; row < 5; ++row)
                for (unsigned col = 0; col < 2;
                    ++col) CHECK(out->columns[col][row] ==
                        raw->columns[col][row]);
        }
        retirement_run_peer(session, control, 0); session = NULL;
        CHECK(!wl_session_try_destroy(&reference));
        wl_evaluation_control_release(control); wl_plan_free(plan);
        wirelog_program_free(program); free(events);
        CHECK(!wl_columnar_memory_reserved(wl_columnar_memory_governor_ref_get(
                g)));
        wl_columnar_memory_governor_ref_release(g);
    }
}

extern bool wl_columnar_session_test_staging_stale_funding_once;
extern wl_evaluation_control_t *wl_columnar_session_test_staging_end_funding;
extern uint64_t wl_columnar_session_test_staging_end_funding_id;
extern int wl_columnar_session_test_staging_status(const wl_col_session_t *,
    bool *, bool *, unsigned *, int *, int *);
extern int wl_columnar_session_test_staging_reader_status(
    const wl_col_session_t *,
    bool *, unsigned *, uint64_t *);

typedef struct {
    wl_session_t *session;
    wl_evaluation_control_t *original;
    uint64_t id;
    bool idle_destroy;
} staging_peer_t;

static void *
staging_peer(void *data)
{
    staging_peer_t *p = data;
    wl_session_t *alias = p->session;
    if (p->idle_destroy) {
        wl_evaluation_control_report_t saved, after;
        CHECK(!wl_evaluation_control_report(p->original, &saved));
        unsigned refusals = 0;
        int rc;
        while ((rc = wl_session_try_destroy(&alias)) == EAGAIN) {
            CHECK(staging_close_allow_retry && ++refusals <= 2
                && alias == p->session
                && !wl_evaluation_control_report(p->original, &after)
                && after.attempt_id == saved.attempt_id
                && after.limit == saved.limit &&
                after.consumed == saved.consumed
                && after.stop_reason == saved.stop_reason
                && after.execution_status == saved.execution_status
                && after.cleanup_status == saved.cleanup_status
                && after.result == saved.result);
        }
        CHECK(!rc && !alias);
        p->session = NULL; return NULL;
    }
    bool pending, selected, after_pending, after_selected;
    unsigned phase, after_phase;
    int result, cleanup, after_result, after_cleanup;
    CHECK(!wl_columnar_session_test_staging_status(
            (wl_col_session_t *)p->session,
            &pending, &selected, &phase, &result, &cleanup));
    bool held, after_held; unsigned reader_stage, after_reader_stage;
    uint64_t funding_id, after_funding_id;
    CHECK(!wl_columnar_session_test_staging_reader_status(
            (wl_col_session_t *)p->session,
            &held, &reader_stage, &funding_id));
    uint64_t main_before[16], main_after[16];
    CHECK(!wl_columnar_session_test_main_view(
            (wl_col_session_t *)p->session, main_before));
    /* Ordinary staging suspends behind its selected MAIN report, even
     * before Source FINISH starts. BEGIN_FAILURE's retained WORK return is
     * a different public disposition tested by retirement_peer above. */
    bool financial = main_before[0] && main_before[1] == 3
        && main_before[3] && !main_before[4] && !main_before[15]
        && main_before[5] && main_before[6] && main_before[7]
        && main_before[9];
    if (financial) CHECK(!main_before[8]);
    CHECK(wl_session_try_destroy(&alias) == EBUSY && alias == p->session);
    CHECK(wl_session_step(p->session) == (financial ? EBUSY : EAGAIN)
        && wl_evaluation_control_active_attempt_id(p->original) == p->id);
    CHECK(!wl_columnar_session_test_main_view(
            (wl_col_session_t *)p->session, main_after)
        && !memcmp(main_before, main_after, sizeof(main_before)));
    CHECK(wl_session_try_destroy(&alias) == EBUSY && alias == p->session);
    CHECK(!wl_columnar_session_test_staging_status(
            (wl_col_session_t *)p->session,
            &after_pending, &after_selected, &after_phase, &after_result,
            &after_cleanup));
    CHECK(pending == after_pending && selected == after_selected &&
        phase == after_phase
        && result == after_result && cleanup == after_cleanup);
    CHECK(!wl_columnar_session_test_staging_reader_status(
            (wl_col_session_t *)p->session,
            &after_held, &after_reader_stage, &after_funding_id)
        && held == after_held && reader_stage == after_reader_stage &&
        funding_id == after_funding_id);
    return NULL;
}

static void
staging_run_peer(wl_session_t *session, wl_evaluation_control_t *original,
    bool idle_destroy)
{
    staging_peer_t p = {.session = session, .original = original,
                        .id = wl_evaluation_control_active_attempt_id(original),
                        .idle_destroy = idle_destroy};
    wl_thread_t thread;
    CHECK(!wl_thread_create(&thread, staging_peer,
        &p) && !wl_thread_join(&thread));
    CHECK(p.session == (idle_destroy ? NULL : session));
}

static void
staging_ready_stop(wl_evaluation_control_t *control)
{
    session_retirement_probe_checkpoint(control, 1, 9, 0, NULL);
}

/* Copied diagnostic of an authentic dependency-free financial close; no
 * Native permission or private Step layout is borrowed by this test. */

typedef struct {
    wl_session_t *session;
    wl_evaluation_control_t *original;
    uint64_t id;
    int cause;
} staging_financial_peer_t;

static void *
staging_financial_peer(void *data)
{
    staging_financial_peer_t *p = data;
    bool pending, after_pending;
    unsigned phase, after_phase;
    int cause, after_cause;
    CHECK(!wl_columnar_session_test_prepared_finish_status(
            (wl_col_session_t *)p->session, &pending, &cause, &phase)
        && pending && cause == p->cause);
    uint64_t before, after;
    wl_evaluation_control_report_t report_before, report_after;
    CHECK(wl_evaluation_control_active_attempt_id(p->original) == p->id
        && !wl_evaluation_control_test_active_consumed(p->original, p->id,
        &before)
        && !wl_evaluation_control_report(p->original, &report_before));
    wl_session_t *same = p->session;
    CHECK(wl_session_try_destroy(&same) == EBUSY && same == p->session);
    CHECK(wl_session_step(p->session) == EBUSY);
    CHECK(wl_session_try_destroy(&same) == EBUSY && same == p->session);
    CHECK(!wl_columnar_session_test_prepared_finish_status(
            (wl_col_session_t *)p->session, &after_pending, &after_cause,
            &after_phase)
        && after_pending && after_cause == cause && after_phase == phase);
    CHECK(wl_evaluation_control_active_attempt_id(p->original) == p->id
        && !wl_evaluation_control_test_active_consumed(p->original, p->id,
        &after)
        && before == after && !wl_evaluation_control_report(p->original,
        &report_after)
        && !memcmp(&report_before, &report_after, sizeof(report_before)));
    bool native_held;
    unsigned native_stage;
    uint64_t native_id;
    CHECK(!wl_columnar_session_test_staging_reader_status(
            (wl_col_session_t *)p->session, &native_held, &native_stage,
            &native_id)
        && !native_held);
    return NULL;
}

static void
staging_run_financial_peer(wl_session_t *session,
    wl_evaluation_control_t *original, int cause)
{
    staging_financial_peer_t peer = {.session = session, .original = original,
                                     .id =
                                         wl_evaluation_control_active_attempt_id
                                             (original), .cause = cause};
    wl_thread_t thread;
    CHECK(!wl_thread_create(&thread, staging_financial_peer, &peer)
        && !wl_thread_join(&thread));
}

/* Observe the real retained observer CLOSE packets; never synthesize a
 * custodian, grant, observer or completion receipt for validation tests. */
extern void (*wl_columnar_eval_delta_test_close_validation_checkpoint)(
    wl_col_session_t *,
    const wl_columnar_eval_delta_observer_close_validation_t *,
    wl_evaluation_control_t *, uint64_t);
static unsigned staging_close_validation_calls;
static uint64_t staging_close_allocation;
static unsigned staging_close_fault_kind;
static bool staging_close_fault_ready, staging_close_fault_seen;

typedef struct {
    wl_col_session_t *session;
    wl_columnar_eval_delta_observer_close_validation_t *validation;
    wl_evaluation_control_t *funding;
    uint64_t id;
    bool begin;
} staging_close_validation_peer_t;

static int
staging_close_validation_call(staging_close_validation_peer_t *p,
    const void *parent,
    wl_columnar_eval_delta_observer_close_validation_t *validation)
{
    return p->begin
        ? wl_columnar_eval_delta_observer_close_validation_begin_owned(
        p->session, parent, validation, p->funding, p->id)
        : wl_columnar_eval_delta_observer_close_validation_step_owned(
        p->session, parent, validation, p->funding, p->id);
}

static void *
staging_close_validation_foreign(void *payload)
{
    staging_close_validation_peer_t *p = payload;
    CHECK(staging_close_validation_call(p, p->validation->parent,
        p->validation) == EINVAL);
    return NULL;
}

static void
staging_close_validation(wl_col_session_t *session,
    const wl_columnar_eval_delta_observer_close_validation_t *validation,
    wl_evaluation_control_t *funding, uint64_t id)
{
    uint64_t main_before[16], main_after[16], before, after;
    CHECK(validation->identity == validation && validation->busy
        && validation->session == session && validation->actor_valid
        && validation->parent && validation->observer);
    CHECK(!wl_columnar_session_test_main_view(session, main_before)
        && main_before[0] && main_before[1] == 3 && main_before[3]
        && main_before[4] && main_before[8]
        && main_before[6] == id && main_before[7] == staging_close_allocation
        && (main_before[2] == 18 || main_before[2] == 19));
    CHECK(!wl_evaluation_control_test_active_consumed(funding, id, &before)
        && before == 256);
    staging_close_validation_peer_t peer = {session,
                                            (
                                                wl_columnar_eval_delta_observer_close_validation_t
                                                *)validation,
                                            funding, id, main_before[2] == 18};
    wl_columnar_eval_delta_observer_close_validation_t copy = *validation;
    CHECK(staging_close_validation_call(&peer, validation->parent, &copy)
        == EINVAL);
    CHECK(staging_close_validation_call(&peer, &copy, peer.validation)
        == EINVAL);
    CHECK(staging_close_validation_call(&peer, validation->parent,
        peer.validation) == EBUSY);
    wl_thread_t thread;
    CHECK(!wl_thread_create(&thread, staging_close_validation_foreign, &peer)
        && !wl_thread_join(&thread));
    CHECK(!wl_evaluation_control_test_active_consumed(funding, id, &after)
        && after == before
        && !wl_columnar_session_test_main_view(session, main_after)
        && !memcmp(main_before, main_after, sizeof(main_before)));
    ++staging_close_validation_calls;
    if (staging_close_fault_kind && !staging_close_fault_seen
        && (staging_close_fault_ready ? validation->ready
        : validation->phase ==
        WL_COLUMNAR_EVAL_DELTA_CLOSE_VALIDATION_HEADER)) {
        staging_close_fault_seen = true;
        if (staging_close_fault_kind == 1)
            wl_evaluation_control_request_cancel(funding);
        else CHECK(wl_evaluation_control_charge_attempt(funding, id,
                UINT64_MAX) == WL_EVALUATION_CONTROL_WORK_LIMIT);
    }
}

static void
test_staging_native_pending_admission(void)
{
    const unsigned stages[] = {1, 2, 3, 4, 8, 9, 0};
    staging_close_validation_calls = 0;
    staging_close_fault_seen = false;
    for (unsigned work = 0; work < 2; ++work)
        for (unsigned trial = 0; trial < 7; ++trial) {
            if (work && trial == 6) continue;
            wirelog_program_t *program = NULL;
            wl_plan_t *plan = staging_identity_plan(&program);
            wl_evaluation_control_t *control = NULL;
            CHECK(!wl_evaluation_control_create(0, &control));
            wl_columnar_memory_resolution_t resolution = {
                .budget_bytes = WL_COLUMNAR_MEMORY_MIN_BUDGET,
                .usable_bytes = WL_COLUMNAR_MEMORY_MIN_BUDGET,
                .mode = WL_COLUMNAR_MEMORY_MODE_ENFORCING
            };
            wl_columnar_memory_governor_ref_t *g =
                wl_columnar_memory_governor_ref_create(&resolution);
            CHECK(g);
            wl_session_options_t options; wl_session_options_init(&options);
            options.evaluation_control = control; options.memory_governor = g;
            wl_session_t *session = NULL;
            CHECK(!wl_session_create_with_options(wl_backend_columnar(), plan,
                1, &options, &session));
            const int64_t rows[] = {1, 3, 8};
            CHECK(!wl_session_insert(session, "input", rows, 3, 1));
            observed_multi_capture_t *events = calloc(1, sizeof(*events));
            CHECK(events);
            wl_session_set_delta_cb(session, observed_multi_capture, events);
            CHECK(!observed_multi_step(session) && events->count == 3);
            const col_rel_t *head =
                session_find_rel((wl_col_session_t *)session, "output");
            col_relation_snapshot_t head_image =
                wl_columnar_relation_snapshot(head);
            int64_t removed = 3;
            CHECK(!wl_session_remove(session, "input", &removed, 1, 1));
            CHECK(!wl_evaluation_control_reset(control)
                && !wl_evaluation_control_configure(control,
                UINT64_C(1000000000)));
            bool pending = false, selected = false;
            unsigned phase; int semantic, cleanup;
            for (unsigned n = 0; stages[trial] && !selected; ++n) {
                CHECK(n < 100000 && wl_session_step(session) == EAGAIN);
                CHECK(!wl_columnar_session_test_staging_status(
                        (wl_col_session_t *)session,
                        &pending, &selected, &phase, &semantic, &cleanup));
            }
            if (stages[trial]) CHECK(!pending && !cleanup &&
                    wl_evaluation_control_active_attempt_id(control));
            col_rel_t *input = session_find_rel((wl_col_session_t *)session,
                    "input");
            CHECK(input && input->storage_owner == input);
            uint64_t storage_holds =
                atomic_load_explicit(&input->source_access.state,
                    memory_order_acquire);
            uint64_t descriptor_holds =
                atomic_load_explicit(&input->descriptor_access.state,
                    memory_order_acquire);
            if (stages[trial]) {
                CHECK(storage_holds && descriptor_holds);
                staging_run_peer(session, control, false); /* Before any BOOT, no cancellation yet. */
            } else wl_columnar_eval_delta_test_fail_prepare_current_alloc =
                    true;
            session_retirement_probe_t probe = {.session = session,
                                                .original = control,
                                                .role = 1,
                                                .action = stages[trial],
                                                .work_stop = work != 0};
            session_retirement_probe = &probe;
            wl_columnar_session_test_retirement_checkpoint =
                session_retirement_probe_checkpoint;
            wl_columnar_session_test_staging_prepared = stages[trial] ==
                9 ? staging_ready_stop : NULL;
            for (unsigned n = 0; !pending; ++n) {
                CHECK(n < 10000 && wl_session_step(session) == EAGAIN);
                CHECK(!wl_columnar_session_test_staging_status(
                        (wl_col_session_t *)session,
                        &pending, &selected, &phase, &semantic, &cleanup));
            }
            int expected = !stages[trial] ? ENOMEM
                : work ? WL_EVALUATION_CONTROL_WORK_LIMIT :
                WL_EVALUATION_CONTROL_CANCELLED;
            if (!stages[trial]) {
                CHECK(!wl_columnar_eval_delta_test_fail_prepare_current_alloc &&
                    !selected);
                storage_holds =
                    atomic_load_explicit(&input->source_access.state,
                        memory_order_acquire);
                descriptor_holds =
                    atomic_load_explicit(&input->descriptor_access.state,
                        memory_order_acquire);
                CHECK(storage_holds && descriptor_holds);
            }
            CHECK(probe.hits == (stages[trial] ? 1u : 0u) &&
                selected == (stages[trial] != 0)
                && semantic == expected && !cleanup
                && session->backend->session_controlled_step_state(session) ==
                WL_CONTROLLED_STEP_PENDING
                && wl_evaluation_control_reset(control) == EBUSY);
            staging_run_peer(session, control, false);
            if (trial == 3) {
                unsigned unchanged_phase = phase;
                wl_columnar_session_test_staging_stale_funding_once = true;
                CHECK(wl_session_step(session) == EAGAIN
                    && !wl_columnar_session_test_staging_stale_funding_once);
                CHECK(!wl_columnar_session_test_staging_status(
                        (wl_col_session_t *)session,
                        &pending, &selected, &phase, &semantic, &cleanup)
                    && pending && selected && phase == unchanged_phase &&
                    semantic == expected && cleanup == EINVAL);
                staging_run_peer(session, control, false); /* Error did not open admission. */
            }
            unsigned turns = 0, financial_turns = 0;
            unsigned main_report_turns = 0;
            uint64_t main_report_id = 0, main_report_identity = 0;
            bool financial_draining = false;
            bool saw_finalize = false, saw_reader_stage1 = false,
                tested_end_grants = false;
            int rc = EAGAIN;
            while (rc == EAGAIN) {
                uint64_t main_view[16];
                CHECK(!wl_columnar_session_test_main_view(
                        (wl_col_session_t *)session, main_view));
                bool main_report_pending = main_view[0]
                    && (main_view[1] == 1 || main_view[1] == 3
                    || main_view[1] == 4);
                if (!financial_draining && main_report_pending) {
                    CHECK(main_view[5] && main_view[6] && main_view[7]
                        && main_view[9] && !main_view[4] && main_view[8]);
                    if (main_view[6] != main_report_id) {
                        CHECK(!main_report_identity ||
                            (main_view[7] == main_report_identity
                            && main_view[6] > main_report_id));
                        main_report_identity = main_view[7];
                        main_report_id = main_view[6];
                        main_report_turns = 0;
                    }
                    /* The actual generation's FINISH and REPORT are each
                     * issued and taken once, followed by READY handoff.
                     * These are not another Native byte-clear action. */
                    CHECK(++main_report_turns <= 2 * 2 + 2);
                } else if (!financial_draining) {
                    /* Preserve the original Native 64-byte clear bound. */
                    CHECK(++turns <
                        8+(sizeof(wl_columnar_relation_scalar_retirement_t)+63)/
                        64);
                }
                rc = wl_session_step(session);
                CHECK(!wl_columnar_session_test_staging_status(
                        (wl_col_session_t *)session,
                        &pending, &selected, &phase, &semantic, &cleanup));
                if (rc == EAGAIN && !pending) {
                    bool parent_pending = false;
                    int parent_result = 0;
                    unsigned parent_phase;
                    CHECK(!wl_columnar_session_test_prepared_finish_status(
                            (wl_col_session_t *)session, &parent_pending,
                            &parent_result, &parent_phase)
                        && parent_pending && parent_result == expected
                        && !selected && !semantic);
                    /* Five real financial actions, each issued/taken once,
                     * followed by CLOSED handoff and semantic FINISH. This is
                     * separate from the unchanged Native clear-turn bound. */
                    CHECK(++financial_turns <= 2 * 5 + 2);
                    financial_draining = true;
                    CHECK(parent_phase ==
                        WL_COLUMNAR_SESSION_FINANCE_CLOSE_FINISH
                        || parent_phase ==
                        WL_COLUMNAR_SESSION_FINANCE_CLOSE_REPORT
                        || parent_phase ==
                        WL_COLUMNAR_SESSION_FINANCE_CLOSE_DETACH
                        || parent_phase ==
                        WL_COLUMNAR_SESSION_FINANCE_CLOSE_RELEASE
                        || parent_phase ==
                        WL_COLUMNAR_SESSION_FINANCE_CLOSE_CONSUME
                        || parent_phase ==
                        WL_COLUMNAR_SESSION_FINANCE_CLOSE_OBSERVED
                        || !parent_phase);
                    bool native_held;
                    unsigned native_stage;
                    uint64_t native_id;
                    CHECK(saw_finalize && saw_reader_stage1
                        && !wl_columnar_session_test_staging_reader_status(
                            (wl_col_session_t *)session, &native_held,
                            &native_stage, &native_id) && !native_held);
                    CHECK(atomic_load_explicit(&input->source_access.state,
                        memory_order_acquire) == storage_holds - 1
                        && atomic_load_explicit(&input->descriptor_access.state,
                        memory_order_acquire) == descriptor_holds - 1);
                    CHECK(wl_evaluation_control_reset(control) == EBUSY);
                    staging_run_financial_peer(session, control, expected);
                    continue;
                }
                if (rc == EAGAIN) {
                    CHECK(!financial_draining && pending &&
                        semantic == expected);
                    if (trial == 0 && !selected && !tested_end_grants) {
                        tested_end_grants = true;
                        for (unsigned exact = 0; exact < 2; ++exact) {
                            int owner = 0;
                            wl_evaluation_control_t *grant =
                                control_new(exact ? 128 : 127, &owner);
                            CHECK(!wl_evaluation_control_begin(grant, &owner));
                            uint64_t id =
                                wl_evaluation_control_active_attempt_id(grant);
                            wl_columnar_session_test_staging_end_funding =
                                grant;
                            wl_columnar_session_test_staging_end_funding_id =
                                id;
                            probe.explicit_end_grant = grant;
                            unsigned before_end = probe.explicit_end_hits;
                            for (unsigned wait = 0;
                                probe.explicit_end_hits == before_end; ++wait) {
                                /* Drain the genuine prior MAIN FINISH/report
                                 * and READY before the explicit reader grant.
                                 * The checkpoint must name this exact grant. */
                                CHECK(wait < 2 * 2 + 3
                                    && wl_session_step(session) == EAGAIN);
                            }
                            CHECK(probe.explicit_end_hits == before_end + 1);
                            probe.explicit_end_grant = NULL;
                            wl_columnar_session_test_staging_end_funding = NULL;
                            wl_columnar_session_test_staging_end_funding_id = 0;
                            CHECK(wl_evaluation_control_finish(grant, &owner, 0,
                                0)
                                == (exact ? 0 :
                                WL_EVALUATION_CONTROL_WORK_LIMIT));
                            wl_evaluation_control_report_t grant_report;
                            CHECK(!wl_evaluation_control_report(grant,
                                &grant_report)
                                && grant_report.consumed ==
                                (exact ? 128u : 0u));
                            CHECK(!wl_evaluation_control_detach(grant, &owner));
                            wl_evaluation_control_release(grant);
                            bool held; unsigned reader_stage;
                            uint64_t actual_id;
                            CHECK(
                                !wl_columnar_session_test_staging_reader_status(
                                    (wl_col_session_t *)session,
                                    &held, &reader_stage,
                                    &actual_id) && held &&
                                reader_stage == exact);
                            CHECK(atomic_load_explicit(
                                    &input->source_access.state,
                                    memory_order_acquire)
                                == storage_holds - exact
                                && atomic_load_explicit(
                                    &input->descriptor_access.state,
                                    memory_order_acquire) == descriptor_holds);
                            staging_run_peer(session, control, false);
                        }
                    }
                    bool held; unsigned release_stage; uint64_t funding_id;
                    CHECK(!wl_columnar_session_test_staging_reader_status(
                            (wl_col_session_t *)session,
                            &held, &release_stage, &funding_id) && funding_id);
                    uint64_t storage =
                        atomic_load_explicit(&input->source_access.state,
                            memory_order_acquire);
                    uint64_t descriptor =
                        atomic_load_explicit(&input->descriptor_access.state,
                            memory_order_acquire);
                    if (held && release_stage == 1) {
                        saw_reader_stage1 = true;
                        CHECK(storage == storage_holds - 1 &&
                            descriptor == descriptor_holds);
                    } else if (!held) {
                        saw_finalize = !selected;
                        CHECK(storage == storage_holds - 1 &&
                            descriptor == descriptor_holds - 1);
                    } else CHECK(!release_stage && storage == storage_holds &&
                            descriptor == descriptor_holds);
                    staging_run_peer(session, control, false);
                }
            }
            wl_columnar_session_test_retirement_checkpoint = NULL;
            wl_columnar_session_test_staging_prepared = NULL;
            session_retirement_probe = NULL;
            CHECK(rc == expected && saw_finalize && saw_reader_stage1 &&
                !pending && !selected
                && !wl_evaluation_control_active_attempt_id(control)
                && events->count == 3 &&
                session_find_rel((wl_col_session_t *)session, "output") == head
                && wl_columnar_relation_snapshot_equal(head_image,
                wl_columnar_relation_snapshot(head)));
            wl_evaluation_control_report_t report;
            CHECK(!wl_evaluation_control_report(control,
                &report) && report.result == expected
                && !report.cleanup_status && cleanup == (trial == 3 ? EINVAL
                    : trial == 0 ? WL_EVALUATION_CONTROL_WORK_LIMIT : 0));
            if (work) {
                /* Existing WORK_LIMIT logical retry admission remains closed.
                 * The native owner ends it through a genuine canceled retry. */
                wl_session_t *alias = session;
                CHECK(wl_session_try_destroy(&alias) == EBUSY &&
                    alias == session);
                CHECK(!wl_evaluation_control_reset(control) &&
                    !wl_evaluation_control_configure(control, 0));
                wl_evaluation_control_request_cancel(control);
                CHECK(observed_multi_step(session) ==
                    WL_EVALUATION_CONTROL_CANCELLED);
            }
            if (trial & 1u) {
                CHECK(!wl_evaluation_control_reset(control) &&
                    !wl_evaluation_control_configure(control, 0));
                int retry_result = observed_multi_step(session);
                if (retry_result || events->count != 4)
                    fprintf(stderr,
                        "staging healthy retry: trial=%u work=%u rc=%d events=%u\n",
                        trial, work, retry_result, events->count);
                CHECK(!retry_result && events->count == 4);
                const col_rel_t *out =
                    session_find_rel((wl_col_session_t *)session, "output");
                CHECK(out && out->nrows == 2 && out->columns[0][0] == 1 &&
                    out->columns[0][1] == 8);
            }
            uint64_t close_main[16];
            CHECK(!wl_columnar_session_test_main_view(
                    (wl_col_session_t *)session, close_main));
            staging_close_allocation = close_main[7];
            wl_columnar_eval_delta_test_close_validation_checkpoint =
                staging_close_validation;
            /* A prepared CLOSE registers its own observer once and releases
             * it once, each paying the observer MAIN fee on the reused grant;
             * a stopped attempt is retried and changes nothing. Odd trials
             * complete a healthy retry, so no retry is retained to close, and
             * stage 0 fails preparation, so the observer is not READY and
             * CLOSE is financial only. Neither runs the observer route. */
            observer_close_probe_t close_probe = {
                .session = (const wl_col_session_t *)session,
                .control = control
            };
            observer_close_probe_install(&close_probe);
            staging_run_peer(session, control, true); session = NULL;
            observer_close_probe_remove(&close_probe);
            unsigned prepared = !(trial & 1u) && stages[trial] ? 1u : 0u;
            CHECK(close_probe.registers == prepared
                && close_probe.releases == prepared);
            wl_columnar_eval_delta_test_close_validation_checkpoint = NULL;
            wl_evaluation_control_report_t after;
            CHECK(!wl_evaluation_control_report(control, &after));
            if (!work &&
                !(trial & 1u)) CHECK(after.attempt_id == report.attempt_id
                    && after.consumed == report.consumed &&
                    after.result == report.result
                    && after.cleanup_status == report.cleanup_status);
            wl_evaluation_control_release(control); wl_plan_free(plan);
            wirelog_program_free(program);
            CHECK(!wl_columnar_memory_reserved(
                    wl_columnar_memory_governor_ref_get(g)));
            wl_columnar_memory_governor_ref_release(g); free(events);
        }
    CHECK(staging_close_validation_calls);
    CHECK(!staging_close_fault_kind || staging_close_fault_seen);
}

static bool
foundation_key_equal(const wl_columnar_eval_cleanup_receipt_key_t *a,
    const wl_columnar_eval_cleanup_receipt_key_t *b)
{
    return a->session_generation == b->session_generation &&
           a->receipt_id == b->receipt_id
           && a->plan_epoch == b->plan_epoch &&
           a->operation_attempt_id == b->operation_attempt_id
           && a->operation_id == b->operation_id;
}

static void
foundation_status_check(const wl_columnar_eval_serial_framed_status_t *s,
    const wl_columnar_eval_serial_framed_attempt_t *ctx)
{
    CHECK(s->phase == ctx->phase && s->execution_result == ctx->primary_result
        && s->cleanup_result == ctx->cleanup_result &&
        s->committed == ctx->committed
        && s->ready == (ctx->phase == WL_COLUMNAR_EVAL_SERIAL_FRAMED_READY)
        && s->retained == (ctx->cleanup_result != 0));
}

static uint64_t
foundation_finish_grant(grant_t *grant)
{
    (void)wl_evaluation_control_finish(grant->control, &grant->owner, 0, 0);
    wl_evaluation_control_report_t report;
    CHECK(!wl_evaluation_control_report(grant->control,
        &report) && report.attempt_id == grant->id);
    return report.consumed;
}

static void
test_framed_copied_observations(void)
{
    const wl_columnar_eval_serial_framed_phase_t phases[] = {
        WL_COLUMNAR_EVAL_SERIAL_FRAMED_PENDING,
        WL_COLUMNAR_EVAL_SERIAL_FRAMED_READY,
        WL_COLUMNAR_EVAL_SERIAL_FRAMED_DONE
    };
    for (unsigned stage = 0; stage < 3; ++stage) {
        entry_fixture_t f; entry_init(&f, entry_simple, entry_rows, 4, 1, 0);
        entry_until(&f, phases[stage]);
        wl_columnar_eval_serial_framed_attempt_t *ctx = entry_context(&f);
        wl_columnar_eval_stack_cleanup_frame_t *frame =
            f.session->cleanup_active;
        wl_columnar_eval_serial_framed_attempt_t *saved =
            malloc(sizeof(*saved));
        CHECK(saved); memcpy(saved, ctx, sizeof(*saved));
        wl_columnar_eval_serial_framed_view_t view, poison;
        memset(&view, 0x5a, sizeof(view)); poison = view;
        uint64_t before, after;
        CHECK(!wl_evaluation_control_test_active_consumed(f.operation, f.id,
            &before));
        CHECK(!wl_columnar_eval_stack_framed_authenticate(frame, f.session,
            ctx));
        CHECK(wl_columnar_eval_stack_framed_authenticate(frame, f.session,
            saved) == EINVAL);
        CHECK(!wl_columnar_eval_stack_framed_inspect(frame, f.session, &view));
        CHECK(view.plan == ctx->plan && view.session == f.session &&
            view.control == f.operation
            && view.attempt_id == ctx->attempt_id &&
            view.operation_identity == ctx->operation_identity
            && view.private_bindings == ctx->private_bindings &&
            view.capture_out == ctx->capture_out
            && view.capture_only == ctx->capture_only &&
            view.abort_supported == ctx->abort_supported
            && view.controlled_materialized_batch_fallback ==
            ctx->controlled_materialized_batch_fallback
            && foundation_key_equal(&view.cleanup_receipt_key,
            &ctx->cleanup_receipt_key));
        foundation_status_check(&view.status, ctx);
        CHECK(wl_columnar_eval_stack_framed_inspect(frame, f.session,
            (wl_columnar_eval_serial_framed_view_t *)(void *)&ctx->
            cleanup_receipt_key) == EINVAL);
        CHECK(wl_columnar_eval_stack_framed_inspect(frame, f.session,
            NULL) == EINVAL);
        wl_columnar_eval_stack_cleanup_frame_t *nested = NULL;
        CHECK(!wl_columnar_eval_stack_cleanup_begin(f.session, &nested));
        view = poison;
        CHECK(wl_columnar_eval_stack_framed_authenticate(frame, f.session,
            ctx) == EBUSY);
        CHECK(wl_columnar_eval_stack_framed_inspect(frame, f.session,
            &view) == EBUSY
            && !memcmp(&view, &poison, sizeof(view)));
        CHECK(!wl_columnar_eval_stack_cleanup_finish(&nested));
        for (unsigned wrapper = 0; wrapper < 2; ++wrapper)
            for (unsigned exact = 0; exact < 2; ++exact) {
                grant_t *grant = entry_grant(&f, exact ? 384 : 383);
                wl_columnar_eval_serial_framed_status_t status, initial;
                wl_columnar_eval_cleanup_receipt_key_t key, key_initial;
                memset(&status, 0x6a, sizeof(status)); initial = status;
                memset(&key, 0x6a, sizeof(key)); key_initial = key;
                int rc =
                    wrapper ? wl_columnar_eval_serial_framed_attempt_status(ctx,
                        &status, grant->control, grant->id)
                    : wl_columnar_eval_stack_framed_status(frame, f.session,
                        &status,
                        &key, grant->control, grant->id);
                CHECK(rc == (exact ? 0 : WL_EVALUATION_CONTROL_WORK_LIMIT));
                CHECK(foundation_finish_grant(grant) == (exact ? 384u : 0u));
                if (exact) {
                    foundation_status_check(&status, ctx);
                    if (!wrapper) CHECK(foundation_key_equal(&key,
                            &ctx->cleanup_receipt_key));
                } else CHECK(!memcmp(&status, &initial, sizeof(status))
                        && !memcmp(&key, &key_initial, sizeof(key)));
            }
        for (unsigned bad = 0; bad < 5; ++bad) {
            grant_t *grant = entry_grant(&f, 384);
            wl_columnar_eval_serial_framed_status_t status;
            wl_columnar_eval_cleanup_receipt_key_t key;
            union { wl_columnar_eval_serial_framed_status_t status_alignment;
                    wl_columnar_eval_cleanup_receipt_key_t key_alignment;
                    unsigned char bytes[128]; } overlap;
            wl_columnar_eval_serial_framed_status_t *out = &status;
            wl_columnar_eval_cleanup_receipt_key_t *key_out = &key;
            if (bad == 0) out = NULL;
            if (bad == 1) key_out = NULL;
            if (bad == 2) out = (void *)&ctx->primary_result;
            if (bad == 3) key_out = &ctx->cleanup_receipt_key;
            if (bad == 4) {
                out = (void *)overlap.bytes; key_out = (void *)overlap.bytes;
            }
            CHECK(wl_columnar_eval_stack_framed_status(frame, f.session, out,
                key_out,
                grant->control, grant->id) == EINVAL);
            CHECK(!foundation_finish_grant(grant));
        }
        for (unsigned bad = 0; bad < 3; ++bad) {
            grant_t *grant = entry_grant(&f, 384);
            wl_columnar_eval_serial_framed_status_t status;
            wl_columnar_eval_cleanup_receipt_key_t key;
            wl_evaluation_control_t *funding = bad ==
                2 ? f.operation : grant->control;
            uint64_t funding_id = bad == 0 ? 0 : bad ==
                1 ? grant->id + 1 : f.id;
            CHECK(wl_columnar_eval_stack_framed_status(frame, f.session,
                &status, &key,
                funding, funding_id) == EINVAL);
            CHECK(!foundation_finish_grant(grant));
        }
        for (unsigned exact = 0; exact < 2; ++exact) {
            wl_columnar_eval_serial_framed_host_request_t previous = f.previous;
            CHECK(entry_turn_action(&f, WL_COLUMNAR_EVAL_SERIAL_FRAMED_STATUS,
                exact ? 768 : 767) ==
                (exact ? 0 : WL_EVALUATION_CONTROL_WORK_LIMIT));
            CHECK(f.reply.kind == WL_COLUMNAR_EVAL_SERIAL_FRAMED_REPLY_STATUS
                && foundation_key_equal(&f.reply.cleanup_receipt_key,
                &ctx->cleanup_receipt_key)
                && !memcmp(&previous, &f.previous, sizeof(previous)));
            if (exact) foundation_status_check(&f.reply.status, ctx);
            else CHECK(f.reply.status.phase ==
                    WL_COLUMNAR_EVAL_SERIAL_FRAMED_INERT
                    && !f.reply.status.execution_result &&
                    !f.reply.status.cleanup_result
                    && !f.reply.status.ready && !f.reply.status.retained &&
                    !f.reply.status.committed);
            wl_evaluation_control_report_t report;
            grant_t *host_grant = &f.grants[(f.next + 2u) % 3u];
            CHECK(!wl_evaluation_control_report(host_grant->control, &report)
                && report.consumed == (exact ? 768u : 384u));
        }
        CHECK(!memcmp(saved, ctx, sizeof(*saved)));
        CHECK(!wl_evaluation_control_test_active_consumed(f.operation, f.id,
            &after) && before == after);
        free(saved);
        entry_complete(&f);
        CHECK(!f.reply.execution_result && f.reply.committed);
        entry_destroy(&f);
    }
}

typedef struct {
    entry_fixture_t *fixture;
    grant_t *grant;
    int auth, inspect, status, wrapper, host;
    wl_columnar_eval_serial_framed_status_t output, initial;
} foundation_peer_t;

static void *
foundation_peer(void *argument)
{
    foundation_peer_t *p = argument; entry_fixture_t *f = p->fixture;
    wl_columnar_eval_stack_cleanup_frame_t *frame = f->session->cleanup_active;
    wl_columnar_eval_serial_framed_attempt_t *ctx = NULL;
    CHECK(!wl_columnar_eval_stack_framed_context(frame, f->session, &ctx));
    wl_columnar_eval_serial_framed_view_t view;
    wl_columnar_eval_cleanup_receipt_key_t key;
    p->auth = wl_columnar_eval_stack_framed_authenticate(frame, f->session,
            ctx);
    p->inspect = wl_columnar_eval_stack_framed_inspect(frame, f->session,
            &view);
    p->status = wl_columnar_eval_stack_framed_status(frame, f->session,
            &p->output, &key,
            p->grant->control, p->grant->id);
    p->wrapper = wl_columnar_eval_serial_framed_attempt_status(ctx, &p->output,
            p->grant->control, p->grant->id);
    wl_columnar_eval_serial_framed_host_request_t request = entry_request(f,
            p->grant);
    request.action = WL_COLUMNAR_EVAL_SERIAL_FRAMED_STATUS;
    p->host = entry_host(f, &request, p->grant);
    return NULL;
}

static void
test_framed_observation_native_and_turnover(void)
{
    entry_fixture_t f; entry_init(&f, entry_simple, entry_rows, 4, 1, 0);
    entry_until(&f, WL_COLUMNAR_EVAL_SERIAL_FRAMED_DONE);
    wl_columnar_eval_serial_framed_attempt_t *ctx = entry_context(&f);
    grant_t *grant = entry_grant(&f, 0);
    foundation_peer_t peer = {.fixture = &f, .grant = grant};
    memset(&peer.output, 0x5b, sizeof(peer.output)); peer.initial = peer.output;
    wl_thread_t thread;
    CHECK(!wl_thread_create(&thread, foundation_peer,
        &peer) && !wl_thread_join(&thread));
    CHECK(peer.auth == EINVAL && peer.inspect == EBUSY && peer.status == EINVAL
        && peer.wrapper == EINVAL && peer.host == EBUSY
        && !memcmp(&peer.output, &peer.initial, sizeof(peer.output)));
    wl_evaluation_control_report_t report;
    CHECK(!wl_evaluation_control_report(grant->control,
        &report) && !report.consumed);
    wl_evaluation_control_request_cancel(f.operation);
    CHECK(wl_evaluation_control_charge(f.operation,
        0) == WL_EVALUATION_CONTROL_CANCELLED);
    CHECK(wl_evaluation_control_finish(f.operation,
        f.session->base.operation_admission, 0, 0)
        == WL_EVALUATION_CONTROL_CANCELLED);
    wl_evaluation_control_report_t original;
    CHECK(!wl_evaluation_control_report(f.operation, &original));
    CHECK(!wl_evaluation_control_reset(f.operation));
    CHECK(!wl_evaluation_control_begin(f.operation,
        f.session->base.operation_admission));
    uint64_t successor = wl_evaluation_control_active_attempt_id(f.operation),
        work;
    CHECK(successor && successor != f.id);
    CHECK(!entry_turn_action(&f, WL_COLUMNAR_EVAL_SERIAL_FRAMED_STATUS, 768));
    foundation_status_check(&f.reply.status, ctx);
    CHECK(!wl_evaluation_control_test_active_consumed(f.operation, successor,
        &work) && !work);
    CHECK(!wl_evaluation_control_report(f.operation, &report)
        && report.attempt_id == original.attempt_id &&
        report.result == original.result
        && report.consumed == original.consumed &&
        report.stop_reason == original.stop_reason);
    entry_complete(&f);
    CHECK(!wl_evaluation_control_test_active_consumed(f.operation, successor,
        &work) && !work);
    CHECK(!wl_evaluation_control_finish(f.operation,
        f.session->base.operation_admission, 0, 0));
    entry_destroy(&f);
}

static entry_fixture_t *foundation_retire_fixture;
static bool foundation_recreate;
static unsigned foundation_retire_hits;
static uint64_t foundation_new_operation;
static wl_columnar_eval_cleanup_receipt_key_t foundation_new_key;

static void
foundation_retire_checkpoint(wl_columnar_eval_stack_cleanup_frame_t *frame,
    wl_col_session_t *session)
{
    entry_fixture_t *f = foundation_retire_fixture;
    CHECK(f && session == f->session && frame == session->cleanup_active
        && !foundation_retire_hits++);
    wl_columnar_eval_stack_test_framed_status_checkpoint = NULL;
    wl_columnar_eval_serial_framed_attempt_t *ctx = entry_context(f);
    CHECK(ctx->phase == WL_COLUMNAR_EVAL_SERIAL_FRAMED_DONE);
    wl_columnar_eval_cleanup_receipt_key_t old_key = ctx->cleanup_receipt_key;
    int owner = 0, result = EINVAL; bool committed = false;
    wl_evaluation_control_t *funding = control_new(0, &owner);
    CHECK(!wl_evaluation_control_begin(funding, &owner));
    uint64_t id = wl_evaluation_control_active_attempt_id(funding);
    CHECK(!wl_columnar_eval_serial_framed_attempt_close(ctx, &result,
        &committed, funding, id)
        && !result && committed && !session->cleanup_active);
    /* ctx/frame are now freed. Only copied keys and live session are used. */
    CHECK(!wl_columnar_eval_stack_cleanup_receipt_ack(session, &old_key));
    if (foundation_recreate) {
        wl_columnar_eval_stack_cleanup_frame_t *fresh = NULL;
        foundation_new_operation = f->operation_identity + 1;
        CHECK(
            !wl_columnar_eval_stack_cleanup_begin_receipted_attempt_controlled(
                session, &fresh, f->operation, f->id, foundation_new_operation,
                &foundation_new_key));
        CHECK(!foundation_key_equal(&foundation_new_key, &old_key));
        CHECK(!wl_columnar_eval_serial_framed_attempt_begin(fresh, session,
            f->relation,
            f->operation, f->id, foundation_new_operation, false, funding, id));
    }
    CHECK(!wl_evaluation_control_finish(funding, &owner, 0, 0));
    CHECK(!wl_evaluation_control_detach(funding, &owner));
    wl_evaluation_control_release(funding);
}

static void
test_framed_status_real_retirement(void)
{
    for (unsigned route = 0; route < 3; ++route)
        for (unsigned recreate = 0; recreate < 2; ++recreate) {
            entry_fixture_t f;
            entry_init(&f, entry_simple, entry_rows, 4, 1, 0);
            entry_until(&f, WL_COLUMNAR_EVAL_SERIAL_FRAMED_DONE);
            wl_columnar_eval_serial_framed_attempt_t *ctx = entry_context(&f);
            wl_columnar_eval_stack_cleanup_frame_t *frame =
                f.session->cleanup_active;
            grant_t *grant = entry_grant(&f, 0);
            wl_columnar_eval_serial_framed_status_t out, saved;
            wl_columnar_eval_cleanup_receipt_key_t key, saved_key;
            memset(&out, 0x3c, sizeof(out)); saved = out;
            memset(&key, 0x3c, sizeof(key)); saved_key = key;
            foundation_retire_fixture = &f; foundation_recreate = recreate != 0;
            foundation_retire_hits = 0;
            wl_columnar_eval_stack_test_framed_status_checkpoint =
                foundation_retire_checkpoint;
            int rc;
            if (route ==
                0) rc = wl_columnar_eval_serial_framed_attempt_status(ctx, &out,
                        grant->control, grant->id);
            else if (route ==
                1) rc = wl_columnar_eval_stack_framed_status(frame, f.session,
                        &out, &key, grant->control, grant->id);
            else {
                wl_columnar_eval_serial_framed_host_request_t request =
                    entry_request(&f, grant);
                request.action = WL_COLUMNAR_EVAL_SERIAL_FRAMED_STATUS;
                rc = wl_columnar_eval_serial_framed_relation(f.relation,
                        f.session, false, &request);
            }
            wl_columnar_eval_stack_test_framed_status_checkpoint = NULL;
            foundation_retire_fixture = NULL;
            CHECK(foundation_retire_hits == 1 && (rc == EBUSY || rc == EINVAL)
                && !memcmp(&out, &saved, sizeof(out)) && !memcmp(&key,
                &saved_key, sizeof(key)));
            CHECK(foundation_finish_grant(grant) == (route == 2 ? 768u : 384u));
            /* Never dereference the old ctx/frame after the status boundary. */
            f.previous.previous_valid = false;
            if (recreate) {
                f.operation_identity = foundation_new_operation;
                f.reply.kind = WL_COLUMNAR_EVAL_SERIAL_FRAMED_REPLY_MORE;
                CHECK(!entry_turn_action(&f,
                    WL_COLUMNAR_EVAL_SERIAL_FRAMED_ABORT, 0));
                entry_complete(&f);
                CHECK(f.reply.execution_result ==
                    WL_EVALUATION_CONTROL_CANCELLED && !f.reply.committed);
            } else {
                f.reply.kind = WL_COLUMNAR_EVAL_SERIAL_FRAMED_REPLY_TERMINAL;
                f.reply.execution_result = 0; f.reply.committed = true;
            }
            entry_destroy(&f);
        }
}

static void
framed_prepared_until(wl_columnar_eval_stack_unary_prepared_t *p,
    wl_columnar_eval_stack_unary_prepared_phase_t phase)
{
    for (unsigned turn = 0; ; ++turn) {
        wl_columnar_eval_stack_unary_prepared_status_t status;
        CHECK(!wl_columnar_eval_stack_unary_prepared_query(p, &status));
        if (status.phase == phase) return;
        CHECK(turn < 1000 && !wl_columnar_eval_stack_unary_prepared_step(p));
    }
}

static grant_t
framed_prepared_grant(uint64_t limit, int *owner)
{
    grant_t grant = {0};
    grant.control = control_new(limit, owner);
    CHECK(!wl_evaluation_control_begin(grant.control, owner));
    grant.id = wl_evaluation_control_active_attempt_id(grant.control);
    return grant;
}

static uint64_t
framed_prepared_grant_end(grant_t *grant, int *owner)
{
    (void)wl_evaluation_control_finish(grant->control, owner, 0, 0);
    wl_evaluation_control_report_t report;
    CHECK(!wl_evaluation_control_report(grant->control, &report));
    CHECK(!wl_evaluation_control_detach(grant->control, owner));
    wl_evaluation_control_release(grant->control);
    return report.consumed;
}

static wl_columnar_eval_stack_unary_prepared_t *framed_checkpoint_prepared;
static const wl_columnar_eval_plan_numeric_attempt_t *framed_checkpoint_parent;

static void
framed_checkpoint_begin_prepared(wl_columnar_eval_stack_cleanup_frame_t *frame,
    wl_col_session_t *session)
{
    CHECK(session->cleanup_active == frame);
    CHECK(!test_prepared_begin_staged(
            framed_checkpoint_prepared,
            frame, framed_checkpoint_parent));
}

static void
test_framed_actual_prepared_exclusion(void)
{
    entry_fixture_t f; entry_init(&f, entry_simple, entry_rows, 4, 1, 0);
    wl_columnar_eval_serial_framed_attempt_t *ctx = NULL;
    wl_columnar_eval_stack_cleanup_frame_t *frame = NULL;
    eval_stack_t *stack = NULL;
    for (unsigned turn = 0; ; ++turn) {
        CHECK(turn < 10000);
        ctx = entry_context(&f);
        if (ctx && ctx->child_bound &&
            ctx->child.phase == WL_COLUMNAR_EVAL_PLAN_NUMERIC_COMPOSE_READY) {
            frame = f.session->cleanup_active;
            stack = wl_columnar_eval_stack_cleanup_stack(frame);
            if (stack && stack->top == 1 && ctx->child.cursor < ctx->child.end
                && ctx->child.plan->ops[ctx->child.cursor].op ==
                WL_PLAN_OP_CONSOLIDATE) break;
        }
        CHECK(!entry_turn(&f, false, 0));
    }
    wl_columnar_eval_plan_numeric_attempt_t *child = &ctx->child;
    CHECK(!wl_columnar_eval_stack_unary_begin_attempt_owned(frame, f.operation,
        f.id, child));
    col_rel_t *old = stack->items[0].rel;
    CHECK(old && old->ncols == 1 && old->nrows == 4);
    col_rel_t **slot = NULL;
    CHECK(!wl_columnar_eval_stack_unary_output_owned(frame, &slot, child));
    CHECK(
        !wl_columnar_relation_new_like_governed_checked_mode_attempt_controlled(
            "prepared framed clone", old, f.session->memory_governor, false,
            slot, f.operation, f.id));
    for (uint32_t r = 0; r < old->nrows; ++r) {
        int64_t row[] = {old->columns[0][r]};
        CHECK(!col_rel_append_row(*slot, row));
    }
    if (stack->items[0].owned) {
        bool ready = false;
        for (unsigned turn = 0; !ready; ++turn) {
            CHECK(turn < 1000);
            CHECK(!wl_columnar_eval_stack_unary_prepare_scalar_retirement_owned(
                    frame, child, &ready));
        }
    }
    wl_columnar_eval_serial_framed_attempt_t *saved = malloc(sizeof(*saved));
    CHECK(saved); memcpy(saved, ctx, sizeof(*saved));
    const wl_columnar_eval_cleanup_receipt_key_t key = ctx->cleanup_receipt_key;
    wl_columnar_eval_serial_framed_host_request_t previous = f.previous;
    wl_columnar_eval_stack_unary_prepared_t prepared = {0};
    /* Before the status hook, this is ordinary disjoint external storage.
     * The genuine hook creates its actual owner; copying must recheck it. */
    int hook_owner = 0;
    grant_t hook_grant = framed_prepared_grant(0, &hook_owner);
    wl_columnar_eval_cleanup_receipt_key_t hook_key;
    memset(&hook_key, 0x39, sizeof(hook_key));
    wl_columnar_eval_cleanup_receipt_key_t hook_key_before = hook_key;
    framed_checkpoint_prepared = &prepared; framed_checkpoint_parent = child;
    wl_columnar_eval_stack_test_framed_status_checkpoint =
        framed_checkpoint_begin_prepared;
    CHECK(wl_columnar_eval_stack_framed_status(frame, f.session,
        (void *)&prepared,
        &hook_key, hook_grant.control, hook_grant.id) == EINVAL);
    wl_columnar_eval_stack_test_framed_status_checkpoint = NULL;
    framed_checkpoint_prepared = NULL; framed_checkpoint_parent = NULL;
    CHECK(prepared.identity == &prepared &&
        prepared.phase == WL_COLUMNAR_EVAL_STACK_PREPARED_HEAD
        && !memcmp(&hook_key, &hook_key_before, sizeof(hook_key))
        && framed_prepared_grant_end(&hook_grant, &hook_owner) == 384);
    framed_prepared_until(&prepared, WL_COLUMNAR_EVAL_STACK_PREPARED_READY);
    wl_columnar_eval_serial_framed_view_t view;
    CHECK(!wl_columnar_eval_stack_framed_inspect(frame, f.session, &view)
        && view.prepared_unary_present && view.plan == f.relation
        && foundation_key_equal(&view.cleanup_receipt_key, &key));
    CHECK(!wl_columnar_eval_stack_framed_authenticate(frame, f.session, ctx)
        && !wl_columnar_eval_stack_numeric_owner(frame, child));
    /* The marker's receipt is genuinely separate from the frame allocation.
     * Copied observation cannot write through it or its numeric parent. */
    CHECK(wl_columnar_eval_stack_framed_inspect(frame, f.session,
        (void *)&prepared) == EINVAL);
    CHECK(wl_columnar_eval_stack_framed_inspect(frame, f.session,
        (void *)&child->phase) == EINVAL);
    wl_columnar_eval_stack_unary_prepared_t receipt_before;
    memcpy(&receipt_before, &prepared, sizeof(prepared));
    int alias_owner = 0;
    grant_t alias_grant = framed_prepared_grant(0, &alias_owner);
    wl_columnar_eval_serial_framed_status_t alias_status;
    wl_columnar_eval_cleanup_receipt_key_t alias_key;
    CHECK(wl_columnar_eval_stack_framed_status(frame, f.session,
        (void *)&prepared,
        &alias_key, alias_grant.control, alias_grant.id) == EINVAL);
    CHECK(wl_columnar_eval_stack_framed_status(frame, f.session, &alias_status,
        (void *)&prepared, alias_grant.control, alias_grant.id) == EINVAL);
    CHECK(wl_columnar_eval_stack_framed_status(frame, f.session,
        (void *)&child->phase,
        &alias_key, alias_grant.control, alias_grant.id) == EINVAL);
    CHECK(wl_columnar_eval_stack_cleanup_receipt_key_for_frame(frame,
        (void *)&prepared) == EINVAL);
    CHECK(wl_columnar_eval_stack_cleanup_receipt_read(f.session, &key,
        (void *)&prepared) == EINVAL);
    CHECK(wl_columnar_eval_stack_test_unary_observe(frame, child,
        (void *)&prepared) == EINVAL);
    CHECK(wl_columnar_eval_plan_numeric_composed_attempt_status(child,
        (void *)&prepared,
        alias_grant.control, alias_grant.id) == EINVAL);
    CHECK(wl_columnar_eval_plan_numeric_private_bindings_get(child, frame,
        f.session,
        f.operation, f.id, &child->private_bindings) == EINVAL);
    wl_columnar_eval_serial_framed_host_request_t alias_request = previous;
    alias_request.reply = (void *)&prepared;
    CHECK(wl_columnar_eval_serial_framed_relation(f.relation, f.session, false,
        &alias_request) == EINVAL);
    alias_request.reply = (void *)&child->phase;
    CHECK(wl_columnar_eval_serial_framed_relation(f.relation, f.session, false,
        &alias_request) == EINVAL);
    /* Request bytes are receipt bytes, not a valid request to interpret.
     * Refusal must precede even reading a reply pointer from that storage. */
    CHECK(wl_columnar_eval_serial_framed_relation(f.relation, f.session, false,
        (void *)&prepared) == EINVAL);
    CHECK(!framed_prepared_grant_end(&alias_grant, &alias_owner));
    CHECK(!memcmp(&receipt_before, &prepared,
        sizeof(prepared)) && !memcmp(saved, ctx, sizeof(*saved)));
    wl_columnar_eval_serial_framed_attempt_t *loan = NULL;
    CHECK(wl_columnar_eval_stack_framed_context(frame, f.session,
        &loan) == EBUSY && !loan);
    uint64_t before, after;
    CHECK(!wl_evaluation_control_test_active_consumed(f.operation, f.id,
        &before));
    for (unsigned exact = 0; exact < 2; ++exact) {
        int owner = 0;
        grant_t grant = framed_prepared_grant(exact ? 768 : 767, &owner);
        wl_columnar_eval_serial_framed_host_reply_t reply;
        wl_columnar_eval_serial_framed_host_request_t request = previous;
        request.funding = grant.control; request.funding_id = grant.id;
        request.operation = f.operation; request.operation_id = f.id;
        request.operation_identity = f.operation_identity;
        request.reply = &reply;
        request.action = WL_COLUMNAR_EVAL_SERIAL_FRAMED_STATUS;
        int rc = wl_columnar_eval_serial_framed_relation(f.relation, f.session,
                false, &request);
        CHECK(rc == (exact ? 0 : WL_EVALUATION_CONTROL_WORK_LIMIT)
            && reply.kind == WL_COLUMNAR_EVAL_SERIAL_FRAMED_REPLY_STATUS
            && foundation_key_equal(&reply.cleanup_receipt_key, &key));
        if (exact) foundation_status_check(&reply.status, ctx);
        else CHECK(reply.status.phase == WL_COLUMNAR_EVAL_SERIAL_FRAMED_INERT);
        CHECK(framed_prepared_grant_end(&grant,
            &owner) == (exact ? 768u : 384u));
    }
    int owner = 0; grant_t grant = framed_prepared_grant(0, &owner);
    wl_columnar_eval_serial_framed_host_reply_t reply;
    wl_columnar_eval_serial_framed_host_request_t request = previous;
    request.funding = grant.control; request.funding_id = grant.id;
    request.operation = f.operation; request.operation_id = f.id;
    request.operation_identity = f.operation_identity; request.reply = &reply;
    request.action = WL_COLUMNAR_EVAL_SERIAL_FRAMED_ADVANCE;
    CHECK(wl_columnar_eval_serial_framed_relation(f.relation, f.session, false,
        &request) == EBUSY);
    request.action = WL_COLUMNAR_EVAL_SERIAL_FRAMED_ABORT;
    CHECK(wl_columnar_eval_serial_framed_relation(f.relation, f.session, false,
        &request) == EBUSY);
    CHECK(wl_columnar_eval_serial_framed_attempt_step(ctx, grant.control,
        grant.id) == EBUSY);
    CHECK(wl_columnar_eval_serial_framed_consume_result(ctx, 0, grant.control,
        grant.id) == EBUSY);
    CHECK(wl_columnar_eval_serial_framed_attempt_publish(ctx, grant.control,
        grant.id) == EBUSY);
    CHECK(wl_columnar_eval_serial_framed_attempt_discard(ctx, grant.control,
        grant.id) == EBUSY);
    int semantic = 12345; bool committed = true;
    CHECK(wl_columnar_eval_serial_framed_attempt_close(ctx, &semantic,
        &committed,
        grant.control, grant.id) == EBUSY && semantic == 12345 && committed);
    CHECK(!framed_prepared_grant_end(&grant, &owner));
    CHECK(!memcmp(saved, ctx, sizeof(*saved)) && !memcmp(&previous, &f.previous,
        sizeof(previous)));
    CHECK(!wl_evaluation_control_test_active_consumed(f.operation, f.id,
        &after) && before == after);
    free(saved);
    CHECK(wl_columnar_eval_stack_test_auto_observe(frame, f.session,
        (void *)&prepared) == EINVAL);
    CHECK(wl_columnar_eval_stack_test_auto_observe(frame, f.session,
        (void *)child) == EINVAL);
    framed_prepared_until(&prepared, WL_COLUMNAR_EVAL_STACK_PREPARED_SEALED);
    wl_columnar_eval_stack_unary_commit_prepared_nofail(&prepared);
    grant = framed_prepared_grant(0, &owner);
    for (unsigned turn = 0; ; ++turn) {
        wl_columnar_eval_stack_unary_prepared_status_t status;
        CHECK(!wl_columnar_eval_stack_unary_prepared_query(&prepared, &status));
        if (status.phase == WL_COLUMNAR_EVAL_STACK_PREPARED_ACK_READY) break;
        CHECK(turn < 1000 &&
            !wl_columnar_eval_stack_unary_prepared_drain(&prepared,
            grant.control, grant.id));
    }
    CHECK(!wl_columnar_eval_stack_unary_prepared_ack(&prepared, grant.control,
        grant.id));
    bool done = false;
    for (unsigned turn = 0; !done; ++turn) {
        CHECK(turn < 10000);
        CHECK(!wl_columnar_eval_stack_unary_finish_scalar_funded_owned(frame, 0,
            child,
            grant.control, grant.id, &semantic, &done) && !semantic);
    }
    CHECK(!wl_columnar_eval_stack_unary_reset_owned(frame, child));
    CHECK(framed_prepared_grant_end(&grant, &owner));
    CHECK(!wl_columnar_eval_stack_framed_inspect(frame, f.session,
        &view) && !view.prepared_unary_present);
    entry_complete(&f);
    CHECK(!f.reply.execution_result && f.reply.committed);
    col_rel_t *output = session_rel_hash_lookup(f.session, "output");
    CHECK(output && output->nrows == 3 && output->ncols == 1
        && output->columns[0][0] == 1 && output->columns[0][1] == 2 &&
        output->columns[0][2] == 3);
    entry_destroy(&f);
    wl_columnar_eval_stack_unary_prepared_status_t status;
    CHECK(!wl_columnar_eval_stack_unary_prepared_query(&prepared,
        &status) && status.committed && !status.first_result);
}

static void
entry_automatic_geometry(entry_fixture_t *f)
{
    wl_columnar_eval_stack_cleanup_frame_t *frame = f->session->cleanup_active;
    wl_columnar_eval_stack_test_auto_observation_t observation;
    CHECK(!wl_columnar_eval_stack_test_auto_observe(frame, f->session,
        &observation));
    size_t bytes = wl_columnar_eval_stack_test_allocation_size();
    unsigned char *saved = malloc(bytes); CHECK(saved);
    memcpy(saved, frame, bytes);
    CHECK(wl_columnar_eval_stack_cleanup_receipt_read(f->session,
        &f->reply.cleanup_receipt_key, (void *)observation.receipt) == EINVAL);
    CHECK(!memcmp(saved, frame, bytes));
    wl_columnar_eval_serial_framed_attempt_t *ctx = entry_context(f);
    if (ctx) {
        const wl_columnar_eval_private_bindings_t **out =
            (void *)observation.receipt;
        CHECK(wl_columnar_eval_plan_numeric_private_bindings_get(&ctx->child,
            frame, f->session, f->operation, f->id, out) == EINVAL);
        CHECK(!memcmp(saved, frame, bytes));
        wl_col_session_t foreign = {0};
        CHECK(wl_columnar_eval_plan_numeric_private_bindings_get(&ctx->child,
            frame, &foreign, f->operation, f->id, out) == EINVAL);
        CHECK(!memcmp(saved, frame, bytes));
        grant_t *funding = entry_grant(f, 0);
        wl_columnar_join_setup_result_t result =
            wl_columnar_eval_plan_numeric_private_bindings_get_funded(
            &ctx->child, frame, f->session, f->operation, f->id,
            funding->control, funding->id, out);
        CHECK(result.protocol == EINVAL && !memcmp(saved, frame, bytes));
        CHECK(!wl_evaluation_control_finish(funding->control, &funding->owner,
            0, 0));
        wl_evaluation_control_report_t report;
        CHECK(!wl_evaluation_control_report(funding->control, &report)
            && !report.consumed);
    }
    grant_t *grant = entry_grant(f, 0);
    wl_columnar_eval_serial_framed_host_request_t request = entry_request(f,
            grant);
    CHECK(entry_host(f, observation.receipt, grant) == EINVAL);
    CHECK(!memcmp(saved, frame, bytes));
    grant = entry_grant(f, 0); request = entry_request(f, grant);
    request.reply = (void *)observation.receipt;
    CHECK(entry_host(f, &request, grant) == EINVAL);
    CHECK(!memcmp(saved, frame, bytes));
    grant = entry_grant(f, 0); request = entry_request(f, grant);
    request.reply = (void *)&request;
    wl_columnar_eval_serial_framed_host_request_t request_before = request;
    CHECK(entry_host(f, &request, grant) == EINVAL
        && !memcmp(&request, &request_before, sizeof(request)));
    CHECK(!memcmp(saved, frame, bytes));
    grant = entry_grant(f, 0); request = entry_request(f, grant);
    request.reply = (void *)(UINTPTR_MAX - 4);
    CHECK(entry_host(f, &request, grant) == EINVAL);
    CHECK(!memcmp(saved, frame, bytes));
    grant = entry_grant(f, 0);
    CHECK(entry_host(f, (void *)(UINTPTR_MAX - 4), grant) == EINVAL);
    CHECK(!memcmp(saved, frame, bytes));
    free(saved);
}

static void
entry_automatic_parked_geometry(entry_fixture_t *f)
{
    wl_columnar_eval_stack_cleanup_frame_t *outer = f->session->cleanup_active;
    wl_columnar_eval_serial_framed_attempt_t *ctx = entry_context(f);
    wl_columnar_eval_stack_test_auto_observation_t observation;
    CHECK(ctx && !wl_columnar_eval_stack_test_auto_observe(outer, f->session,
        &observation));
    CHECK(!wl_columnar_eval_stack_frame_mutation_blocked(outer));
    wl_columnar_eval_cleanup_receipt_key_t key, copied_key;
    CHECK(!wl_columnar_eval_stack_cleanup_receipt_key_for_frame(outer, &key));
    wl_columnar_eval_serial_framed_host_request_t previous = f->previous;
    wl_evaluation_control_report_t launch_before = {0}, launch_after = {0};
    wl_evaluation_control_t *launch = f->previous.previous_funding;
    if (observation.launch) {
        CHECK(observation.launch == launch);
        CHECK(!wl_evaluation_control_report(launch, &launch_before));
    }
    uint64_t active_id = wl_evaluation_control_active_attempt_id(f->operation);
    uint64_t original_before, original_after;
    CHECK(!wl_evaluation_control_test_active_consumed(f->operation, active_id,
        &original_before));
    wl_columnar_eval_stack_cleanup_frame_t *nested = NULL;
    CHECK(!wl_columnar_eval_stack_cleanup_begin(f->session, &nested));
    size_t bytes = wl_columnar_eval_stack_test_allocation_size();
    unsigned char *outer_before = malloc(bytes), *nested_before = malloc(bytes);
    CHECK(outer_before && nested_before);
    memcpy(outer_before, outer, bytes);
    memcpy(nested_before, nested, bytes);
    const wl_columnar_eval_private_bindings_t **outputs[] = {
        (void *)observation.receipt,
        (void *)((const unsigned char *)observation.receipt
        + offsetof(wl_columnar_eval_stack_unary_prepared_t, frame))
    };
    for (unsigned i = 0; i < 2; ++i) {
        CHECK(wl_columnar_eval_plan_numeric_private_bindings_get(&ctx->child,
            outer, f->session, f->operation, f->id, outputs[i]) == EINVAL);
        CHECK(!memcmp(outer_before, outer, bytes));
        int owner = 0;
        grant_t short_grant = framed_prepared_grant(127, &owner);
        wl_columnar_join_setup_result_t result =
            wl_columnar_eval_plan_numeric_private_bindings_get_funded(
            &ctx->child, outer, f->session, f->operation, f->id,
            short_grant.control, short_grant.id, outputs[i]);
        CHECK(result.protocol == WL_EVALUATION_CONTROL_WORK_LIMIT
            && result.outcome == WL_COLUMNAR_JOIN_SETUP_FUNDING_REFUSED);
        CHECK(!framed_prepared_grant_end(&short_grant, &owner));
        CHECK(!memcmp(outer_before, outer, bytes));
        grant_t exact_grant = framed_prepared_grant(128, &owner);
        result = wl_columnar_eval_plan_numeric_private_bindings_get_funded(
            &ctx->child, outer, f->session, f->operation, f->id,
            exact_grant.control, exact_grant.id, outputs[i]);
        CHECK(result.protocol == EINVAL
            && result.outcome == WL_COLUMNAR_JOIN_SETUP_INVALID);
        CHECK(framed_prepared_grant_end(&exact_grant, &owner) == 128);
        CHECK(!memcmp(outer_before, outer, bytes));
    }
    CHECK(wl_columnar_eval_stack_cleanup_receipt_key_for_frame(outer,
        (void *)observation.receipt) == EINVAL);
    CHECK(!memcmp(outer_before, outer, bytes));
    CHECK(!wl_columnar_eval_stack_cleanup_receipt_key_for_frame(outer,
        &copied_key) && foundation_key_equal(&key, &copied_key));
    CHECK(wl_columnar_eval_stack_framed_inspect(outer, f->session,
        (void *)observation.receipt) == EBUSY);
    CHECK(!memcmp(outer_before, outer, bytes));
    CHECK(!memcmp(nested_before, nested, bytes));
    CHECK(!memcmp(&f->previous, &previous, sizeof(previous)));
    CHECK(!wl_evaluation_control_test_active_consumed(f->operation, active_id,
        &original_after) && original_before == original_after);
    if (observation.launch) {
        CHECK(!wl_evaluation_control_report(launch, &launch_after));
        CHECK(!memcmp(&launch_before, &launch_after, sizeof(launch_before)));
    }
    CHECK(!wl_columnar_eval_stack_cleanup_finish(&nested) && !nested);
    CHECK(f->session->cleanup_active == outer
        && !memcmp(outer_before, outer, bytes));
    free(nested_before); free(outer_before);
}

static void
test_entry_automatic_first_cause_turnover(void)
{
    const char *source = ".decl a(k:int64)\n.decl b(k:int64)\n"
        ".decl output(k:int64)\noutput(k) :- a(k), b(k).\n";
    const int64_t a[] = {1, 2}, b[] = {2, 3};
    const entry_input_t inputs[] = {{"a", a, 2, 1}, {"b", b, 2, 1}};
    for (unsigned trial = 0; trial < 4; ++trial) {
        entry_fixture_t f;
        entry_init_inputs(&f, source, inputs, 2, UINT64_MAX - 1);
        wl_columnar_eval_stack_test_auto_observation_t observation;
        for (unsigned turn = 0; ; ++turn) {
            CHECK(turn < 100000);
            if (f.session->cleanup_active) {
                CHECK(!wl_columnar_eval_stack_test_auto_observe(
                        f.session->cleanup_active, f.session, &observation));
                unsigned target = trial < 2
                    ? WL_COLUMNAR_EVAL_STACK_PREPARED_SEALED
                    : trial ==
                    2 ? WL_COLUMNAR_EVAL_STACK_PREPARED_COMMITTED_DRAIN
                    : WL_COLUMNAR_EVAL_STACK_PREPARED_FINISH_HEAD;
                if (observation.receipt_phase == target) break;
            }
            CHECK(!entry_turn(&f, false, 0));
        }
        int cause = trial == 1 ? WL_EVALUATION_CONTROL_WORK_LIMIT
            : WL_EVALUATION_CONTROL_CANCELLED;
        if (trial == 1)
            CHECK(wl_evaluation_control_charge(f.operation,
                UINT64_MAX) == cause);
        else if (trial == 0) wl_evaluation_control_request_cancel(f.operation);
        /*1152 metadata is admitted; the actual cancel128 is one short. */
        CHECK((trial < 2 ? entry_turn(&f, false, 1279)
                : entry_turn_action(&f, WL_COLUMNAR_EVAL_SERIAL_FRAMED_ABORT,
            1279)) == WL_EVALUATION_CONTROL_WORK_LIMIT);
        CHECK(!wl_columnar_eval_stack_test_auto_observe(
                f.session->cleanup_active,
                f.session, &observation));
        if (trial < 2) CHECK(observation.receipt_phase ==
                WL_COLUMNAR_EVAL_STACK_PREPARED_SEALED &&
                !observation.committed);
        else CHECK(observation.abort_requested
                && (trial == 2 ? observation.committed : observation.finish));
        /* Postcutoff ABORT stores native intent without polling original.
         * Ending that still-unpolled generation therefore reports success. */
        CHECK(wl_evaluation_control_finish(f.operation,
            f.session->base.operation_admission, 0,
            0) == (trial < 2 ? cause : 0));
        CHECK(!wl_evaluation_control_reset(f.operation));
        CHECK(!wl_evaluation_control_configure(f.operation, 0));
        CHECK(!wl_evaluation_control_begin(f.operation,
            f.session->base.operation_admission));
        uint64_t successor =
            wl_evaluation_control_active_attempt_id(f.operation);
        CHECK(successor != f.id);
        if (trial < 2) entry_complete(&f);
        else {
            for (unsigned turn = 0; f.reply.kind !=
                WL_COLUMNAR_EVAL_SERIAL_FRAMED_REPLY_TERMINAL; ++turn) {
                CHECK(turn < 10000);
                CHECK(!entry_turn_action(&f,
                    WL_COLUMNAR_EVAL_SERIAL_FRAMED_ABORT, 0));
            }
            /* Finish the genuine final receipt acknowledgment and checks. */
            entry_complete(&f);
        }
        CHECK(f.reply.execution_result == cause && !f.reply.committed
            && !session_find_rel(f.session, "output"));
        uint64_t consumed;
        CHECK(!wl_evaluation_control_test_active_consumed(f.operation,
            successor,
            &consumed) && consumed == 0);
        CHECK(!wl_evaluation_control_finish(f.operation,
            f.session->base.operation_admission, 0, 0));
        entry_destroy(&f);
    }
}

static void
test_entry_automatic_begin_failure_turnover(void)
{
    const char *source = ".decl a(k:int64)\n.decl b(k:int64)\n"
        ".decl output(k:int64)\noutput(k) :- a(k), b(k).\n";
    const int64_t a[] = {1, 2}, b[] = {2, 3};
    const entry_input_t inputs[] = {{"a", a, 2, 1}, {"b", b, 2, 1}};
    entry_fixture_t f;
    entry_init_inputs(&f, source, inputs, 2, UINT64_MAX - 1);
    for (unsigned turn = 0; ; ++turn) {
        CHECK(turn < 100000);
        wl_columnar_eval_serial_framed_attempt_t *ctx = entry_context(&f);
        if (ctx && ctx->child_bound && ctx->phase ==
            WL_COLUMNAR_EVAL_SERIAL_FRAMED_CHILD && ctx->child.phase ==
            WL_COLUMNAR_EVAL_PLAN_NUMERIC_COMPOSE_UNARY_CHILD) {
            wl_columnar_filter_context_t *filter = NULL;
            CHECK(!wl_columnar_eval_stack_filter_context_owned(
                    f.session->cleanup_active, &filter, &ctx->child));
            if (filter->stage == WL_COLUMNAR_FILTER_STAGE_JOIN_DECIDE) break;
        }
        CHECK(!entry_turn(&f, false, 0));
    }
    uint64_t consumed;
    CHECK(!wl_evaluation_control_test_active_consumed(f.operation, f.id,
        &consumed) && consumed < UINT64_MAX - 256);
    /* Leave255 actual original units for the genuine256 constructor. */
    CHECK(!wl_evaluation_control_charge(f.operation,
        UINT64_MAX - 1 - consumed - 255));
    CHECK(!entry_turn(&f, false, 0));
    wl_columnar_eval_serial_framed_host_request_t initial_launch = f.previous;
    wl_evaluation_control_report_t launch_before, launch_after;
    CHECK(!wl_evaluation_control_report(initial_launch.previous_funding,
        &launch_before));
    const unsigned cancellation_bound =
        (sizeof(wl_columnar_eval_stack_unary_prepared_t) + 63) / 64 + 3;
    wl_columnar_eval_stack_prepared_init_view_t initializing;
    bool saw_cause = false;
    for (unsigned turn = 0; ; ++turn) {
        CHECK(turn < cancellation_bound);
        CHECK(!wl_columnar_eval_stack_auto_initializer_inspect(
                f.session->cleanup_active, f.session, &initializing));
        if (initializing.physical_cancelled) break;
        int protocol = entry_turn(&f, false, 256);
        CHECK(!protocol || protocol == WL_EVALUATION_CONTROL_WORK_LIMIT);
        saw_cause = saw_cause || protocol == WL_EVALUATION_CONTROL_WORK_LIMIT;
    }
    CHECK(saw_cause &&
        initializing.semantic_cause == WL_EVALUATION_CONTROL_WORK_LIMIT
        && !initializing.action_pending && !initializing.launch_consumed
        && !initializing.physical_published
        && !memcmp(&initial_launch, &f.previous, sizeof(initial_launch)));
    wl_columnar_eval_stack_test_auto_observation_t observation;
    CHECK(!wl_columnar_eval_stack_test_auto_observe(f.session->cleanup_active,
        f.session,
        &observation) && observation.launch && observation.initializer_pending
        && observation.receipt_phase == WL_COLUMNAR_EVAL_STACK_PREPARED_INERT
        && !observation.launch_protocol
        && observation.first_result == WL_EVALUATION_CONTROL_WORK_LIMIT);
    CHECK(!wl_evaluation_control_report(initial_launch.previous_funding,
        &launch_after)
        && !memcmp(&launch_before, &launch_after, sizeof(launch_before)));
    /* Cancellation has made the target physically inert, but its immutable
    * launch still pins this actual frame until the real consume action. */
    wl_columnar_eval_stack_cleanup_frame_t *nested = NULL;
    CHECK(wl_columnar_eval_stack_cleanup_begin(f.session,
        &nested) == EBUSY && !nested);
    CHECK(wl_evaluation_control_finish(f.operation,
        f.session->base.operation_admission, 0,
        0) == WL_EVALUATION_CONTROL_WORK_LIMIT);
    CHECK(!wl_evaluation_control_reset(f.operation));
    CHECK(!wl_evaluation_control_configure(f.operation, 0));
    CHECK(!wl_evaluation_control_begin(f.operation,
        f.session->base.operation_admission));
    uint64_t successor = wl_evaluation_control_active_attempt_id(f.operation);
    CHECK(successor != f.id);
    CHECK(!entry_turn(&f, false, 256));
    CHECK(!wl_columnar_eval_stack_test_auto_observe(f.session->cleanup_active,
        f.session, &observation) && !observation.launch
        && observation.receipt_phase == WL_COLUMNAR_EVAL_STACK_PREPARED_INERT
        && observation.launch_protocol == WL_EVALUATION_CONTROL_WORK_LIMIT
        && !observation.initializer_pending);
    entry_automatic_parked_geometry(&f);
    entry_complete(&f);
    CHECK(f.reply.execution_result == WL_EVALUATION_CONTROL_WORK_LIMIT
        && !f.reply.committed && !session_find_rel(f.session, "output"));
    CHECK(!wl_evaluation_control_test_active_consumed(f.operation, successor,
        &consumed) && consumed == 0);
    CHECK(!wl_evaluation_control_finish(f.operation,
        f.session->base.operation_admission, 0, 0));
    entry_destroy(&f);
}

static void
test_entry_automatic_prepared_funding(unsigned peer_count)
{
    const char *source = ".decl a(k:int64,x:int64)\n"
        ".decl b(k:int64,t:int64,y:int64)\n.decl c(t:int64,z:int64)\n"
        ".decl output(x:int64,y:int64,z:int64)\n"
        "output(x,y,z) :- a(k,x), b(k,t,y), c(t,z).\n";
    const int64_t a[] = {1, 10, 2, 20};
    const int64_t b[] = {1, 7, 100, 2, 8, 200};
    const int64_t c[] = {7, 1000, 8, 2000};
    const entry_input_t inputs[] = {{"a", a, 2, 2}, {"b", b, 2, 3},
                                    {"c", c, 2, 2}};
    entry_fixture_t f;
    entry_init_inputs(&f, source, inputs, 3, 0);
    CHECK(peer_count < WL_COLUMNAR_EVAL_STACK_CLEANUP_MAX_FRAMES);
    wl_columnar_eval_cleanup_receipt_key_t peers[
        WL_COLUMNAR_EVAL_STACK_CLEANUP_MAX_FRAMES];
    for (unsigned i = 0; i < peer_count; ++i)
        CHECK(!wl_columnar_eval_stack_cleanup_receipt_reserve(f.session,
            f.id, f.operation_identity, &peers[i]));
    for (unsigned turn = 0; ; ++turn) {
        CHECK(turn < 100000);
        if (f.session->cleanup_active
            && wl_columnar_eval_stack_frame_mutation_blocked(
                f.session->cleanup_active)) break;
        CHECK(!entry_turn(&f, false, 0));
    }
    CHECK(wl_columnar_eval_stack_auto_initializer_pending(
            f.session->cleanup_active));
    wl_columnar_eval_serial_framed_host_request_t immutable_launch = f.previous;
    wl_evaluation_control_report_t immutable_report, current_report;
    CHECK(!wl_evaluation_control_report(immutable_launch.previous_funding,
        &immutable_report));
    uint64_t before_initialization, after_initialization;
    CHECK(!wl_evaluation_control_test_active_consumed(f.operation, f.id,
        &before_initialization));
    for (unsigned retry = 0; retry != 4; ++retry) {
        CHECK(entry_turn(&f, false, 255) == WL_EVALUATION_CONTROL_WORK_LIMIT);
        /* The same invalid transport/range matrix also exercises the new
        * initializer front while the real external owner is retained. */
        if (!retry) entry_automatic_geometry(&f);
        wl_columnar_eval_stack_prepared_init_view_t view;
        CHECK(!wl_columnar_eval_stack_auto_initializer_inspect(
                f.session->cleanup_active,
                f.session,
                &view) &&
            view.phase == WL_COLUMNAR_EVAL_STACK_PREPARED_INIT_CAPTURE
            && !view.action_pending && !view.performed &&
            !view.physical_published);
        CHECK(!memcmp(&immutable_launch, &f.previous,
            sizeof(immutable_launch)));
    }
    CHECK(!wl_evaluation_control_test_active_consumed(f.operation, f.id,
        &after_initialization)
        && after_initialization == before_initialization);
    const unsigned initializer_bound =
        (sizeof(wl_columnar_eval_stack_unary_prepared_t) + 63) / 64 + 7;
    for (unsigned turn = 0; wl_columnar_eval_stack_auto_initializer_pending(
            f.session->cleanup_active); ++turn) {
        CHECK(turn < initializer_bound && !entry_turn(&f, false, 256));
        CHECK(!memcmp(&immutable_launch, &f.previous,
            sizeof(immutable_launch)));
        CHECK(!wl_evaluation_control_report(immutable_launch.previous_funding,
            &current_report)
            && !memcmp(&immutable_report, &current_report,
            sizeof(immutable_report)));
    }
    CHECK(!wl_evaluation_control_test_active_consumed(f.operation, f.id,
        &after_initialization)
        && after_initialization == before_initialization + 256);
    wl_columnar_eval_stack_test_auto_observation_t observed;
    CHECK(!wl_columnar_eval_stack_test_auto_observe(f.session->cleanup_active,
        f.session, &observed));
    CHECK(observed.receipt_phase == WL_COLUMNAR_EVAL_STACK_PREPARED_JOIN_HEAD
        && observed.launch && !observed.busy);
    entry_automatic_geometry(&f);
    wl_evaluation_control_t *launch = f.previous.previous_funding;
    CHECK(observed.launch == launch);
    wl_evaluation_control_report_t before = {0}, after = {0};
    CHECK(!wl_evaluation_control_report(launch, &before));
    wl_columnar_eval_serial_framed_host_request_t previous = f.previous;
    const uint64_t limits[] = {383, 511, 703, 895, 1023, 1151};
    unsigned used_slots = 0;
    for (unsigned turn = 0; turn < 24; ++turn) {
        CHECK(entry_turn(&f, false, limits[turn % 6])
            == WL_EVALUATION_CONTROL_WORK_LIMIT);
        CHECK(!memcmp(&f.previous, &previous, sizeof(previous)));
        CHECK(!wl_evaluation_control_report(launch, &after)
            && !memcmp(&before, &after, sizeof(before))
            && !wl_evaluation_control_active_attempt_id(launch));
        CHECK(!wl_columnar_eval_stack_test_auto_observe(
                f.session->cleanup_active,
                f.session, &observed));
        CHECK(observed.receipt_phase ==
            WL_COLUMNAR_EVAL_STACK_PREPARED_JOIN_HEAD
            && observed.launch == launch && !observed.busy);
        unsigned slot = (f.next + 2) % 3;
        CHECK(f.grants[slot].control != launch);
        used_slots |= 1u << slot;
    }
    CHECK(used_slots && (used_slots & (used_slots - 1)));
    CHECK(!entry_turn(&f, false, 1152));
    CHECK(!wl_columnar_eval_stack_test_auto_observe(f.session->cleanup_active,
        f.session, &observed));
    CHECK(observed.receipt_phase == WL_COLUMNAR_EVAL_STACK_PREPARED_JOIN_STATE);
    for (unsigned turn = 0; ; ++turn) {
        CHECK(turn < 1000);
        CHECK(!wl_columnar_eval_stack_test_auto_observe(
                f.session->cleanup_active,
                f.session, &observed));
        if (observed.receipt_phase == WL_COLUMNAR_EVAL_STACK_PREPARED_ACKED)
            break;
        CHECK(!entry_turn(&f, false, 0));
    }
    CHECK(observed.launch == launch && observed.parent_phase ==
        WL_COLUMNAR_EVAL_SERIAL_FRAMED_PENDING
        && !wl_columnar_eval_stack_frame_mutation_blocked(
            f.session->cleanup_active));
    entry_automatic_geometry(&f);
    entry_automatic_parked_geometry(&f);
    previous = f.previous;
    CHECK(entry_turn(&f, false, 895) == WL_EVALUATION_CONTROL_WORK_LIMIT);
    CHECK(!memcmp(&f.previous, &previous, sizeof(previous)));
    CHECK(!wl_evaluation_control_report(launch, &after)
        && !memcmp(&before, &after, sizeof(before)));
    CHECK(!entry_turn(&f, false, 896));
    CHECK(!wl_columnar_eval_stack_test_auto_observe(f.session->cleanup_active,
        f.session, &observed) && !observed.launch);
    entry_automatic_parked_geometry(&f);
    for (unsigned turn = 0; ; ++turn) {
        CHECK(turn < 1000);
        wl_columnar_eval_serial_framed_attempt_t *ctx = entry_context(&f);
        wl_columnar_filter_context_t *filter = NULL;
        CHECK(ctx && !wl_columnar_eval_stack_filter_context_owned(
                f.session->cleanup_active, &filter, &ctx->child));
        if (ctx->phase == WL_COLUMNAR_EVAL_SERIAL_FRAMED_CHILD
            && ctx->child.phase ==
            WL_COLUMNAR_EVAL_PLAN_NUMERIC_COMPOSE_UNARY_CHILD
            && filter->stage == WL_COLUMNAR_FILTER_STAGE_FINISH) break;
        CHECK(!entry_turn(&f, false, 0));
    }
    CHECK(entry_turn(&f, false, 1599) == WL_EVALUATION_CONTROL_WORK_LIMIT);
    CHECK(!wl_columnar_eval_stack_test_auto_observe(f.session->cleanup_active,
        f.session, &observed) && observed.launch && observed.finish
        && observed.receipt_phase == WL_COLUMNAR_EVAL_STACK_PREPARED_ACKED);
    entry_automatic_parked_geometry(&f);
    CHECK(!entry_turn(&f, false, 896));
    CHECK(!entry_turn(&f, false, 1600));
    CHECK(!wl_columnar_eval_stack_test_auto_observe(f.session->cleanup_active,
        f.session, &observed) && observed.launch && observed.finish
        && observed.receipt_phase ==
        WL_COLUMNAR_EVAL_STACK_PREPARED_FINISH_HEAD);
    for (unsigned turn = 0; ; ++turn) {
        CHECK(turn < 1000);
        CHECK(!wl_columnar_eval_stack_test_auto_observe(
                f.session->cleanup_active, f.session, &observed));
        if (observed.receipt_phase == WL_COLUMNAR_EVAL_STACK_PREPARED_ACKED)
            break;
        CHECK(!entry_turn(&f, false, 0));
    }
    CHECK(observed.finish && observed.launch);
    entry_automatic_parked_geometry(&f);
    entry_complete(&f);
    CHECK(!f.reply.execution_result && f.reply.committed);
    const col_rel_t *output = session_find_rel(f.session, "output");
    CHECK(output && output->nrows == 2 && output->ncols == 3
        && output->columns[0][0] == 10 && output->columns[2][1] == 2000);
    for (unsigned i = 0; i < peer_count; ++i)
        CHECK(!wl_columnar_eval_stack_cleanup_receipt_release(f.session,
            &peers[i]));
    entry_destroy(&f);
}

static unsigned bound_finish_heads;

static void
bound_prepared_checkpoint(wl_columnar_eval_stack_unary_prepared_t *receipt)
{
    if (receipt->phase == WL_COLUMNAR_EVAL_STACK_PREPARED_FINISH_HEAD)
        ++bound_finish_heads;
}

static void
test_entry_bound_automatic_turnover(void)
{
    const char *source = ".decl edge(x:int64,y:int64)\n"
        ".decl path(x:int64,y:int64)\n"
        "path(x,y) :- edge(x,y).\n"
        "path(x,w) :- path(x,y), edge(y,z), edge(z,w).\n";
    const int64_t edges[] = {1, 2, 2, 3, 3, 4};
    for (unsigned trial = 0; trial < 7; ++trial) {
        entry_fixture_t f;
        entry_init_static_capture_program(&f, source, 8, edges, 3,
            UINT64_MAX - 1);
        col_rel_t *edge = session_find_rel(f.session, "edge");
        col_rel_t *frontier = col_rel_new_like("path", edge);
        const int64_t first[] = {1, 2};
        CHECK(frontier && !col_rel_append_row(frontier, first));
        col_relation_snapshot_t edge_before =
            wl_columnar_relation_snapshot(edge);
        col_relation_snapshot_t frontier_before =
            wl_columnar_relation_snapshot(frontier);
        const char *names[] = {"edge", "path"};
        col_rel_t *relations[] = {edge, frontier};
        wl_columnar_eval_private_bindings_t bindings = {0};
        CHECK(!wl_columnar_eval_private_bindings_begin(&bindings, f.session,
            f.relation, f.operation, f.id, names, relations, 2));
        col_rel_t *captured = NULL;
        f.previous.capture_only = true;
        f.previous.capture_out = &captured;
        f.previous.private_bindings = &bindings;
        bound_finish_heads = 0;
        wl_columnar_eval_stack_test_unary_prepared_checkpoint =
            bound_prepared_checkpoint;
        int cause = (trial == 3 ||
            trial == 5) ? WL_EVALUATION_CONTROL_CANCELLED :
            WL_EVALUATION_CONTROL_WORK_LIMIT;
        uint64_t successor = 0;
        if (trial) {
            uint32_t target = trial == 2 ? 4 : 3;
            for (unsigned turn = 0; ; ++turn) {
                CHECK(turn < 100000);
                wl_columnar_eval_serial_framed_attempt_t *ctx =
                    entry_context(&f);
                if (ctx && ctx->phase == WL_COLUMNAR_EVAL_SERIAL_FRAMED_CHILD
                    && ctx->child.phase ==
                    WL_COLUMNAR_EVAL_PLAN_NUMERIC_COMPOSE_UNARY_CHILD
                    && ctx->child.cursor == target) {
                    wl_columnar_filter_context_t *filter = NULL;
                    CHECK(!wl_columnar_eval_stack_filter_context_owned(
                            f.session->cleanup_active, &filter, &ctx->child));
                    if (filter->stage == WL_COLUMNAR_FILTER_STAGE_JOIN_DECIDE)
                        break;
                }
                CHECK(!entry_turn(&f, false, 0));
            }
            wl_columnar_eval_stack_test_auto_observation_t before, after;
            CHECK(!wl_columnar_eval_stack_test_auto_observe(
                    f.session->cleanup_active, f.session, &before));
            CHECK(before.saved_binding == &bindings
                && before.saved_binding_generation == bindings.generation);
            CHECK(before.receipt_phase == (trial == 2
                ? WL_COLUMNAR_EVAL_STACK_PREPARED_ACKED :
                WL_COLUMNAR_EVAL_STACK_PREPARED_INERT));
            if (trial == 2) CHECK(before.committed && before.finish);
            if (trial <= 2) {
                uint64_t consumed;
                CHECK(!wl_evaluation_control_test_active_consumed(f.operation,
                    f.id, &consumed) && consumed < UINT64_MAX - 256);
                CHECK(!wl_evaluation_control_charge(f.operation,
                    UINT64_MAX - 1 - consumed - 255));
            }
            /* The initial CHILD call registers an external initializer;
             * actual Original ADMIT belongs to a later genuine Native turn. */
            CHECK(!entry_turn(&f, false, 0));
            wl_columnar_eval_stack_prepared_init_view_t initialized;
            CHECK(!wl_columnar_eval_stack_auto_initializer_inspect(
                    f.session->cleanup_active, f.session, &initialized)
                && initialized.phase ==
                WL_COLUMNAR_EVAL_STACK_PREPARED_INIT_CAPTURE);
            bool initializer_cancel = trial <= 2 || trial >= 5;
            if (trial >= 3 && trial <= 4) {
                /* Preserve the original published-owner cancellation test:
                 * only a genuine PUBLISH plus matching action ACK earns HEAD. */
                const unsigned publish_bound =
                    (sizeof(wl_columnar_eval_stack_unary_prepared_t) + 63) /
                    64 + 7;
                for (unsigned turn = 0; ; ++turn) {
                    CHECK(turn < publish_bound);
                    CHECK(!wl_columnar_eval_stack_test_auto_observe(
                            f.session->cleanup_active, f.session, &after));
                    if (!after.initializer_pending) break;
                    CHECK(!entry_turn(&f, false, 0));
                }
                CHECK(after.receipt_phase ==
                    WL_COLUMNAR_EVAL_STACK_PREPARED_JOIN_HEAD
                    && after.launch && !after.committed);
            } else if (trial >= 5) {
                /* Additional actual partial-owner scenarios have no published
                * prepared owner and must never synthesize its FINISH hook. */
                CHECK(!entry_turn(&f, false, 0));
                CHECK(!entry_turn(&f, false, 0));
                CHECK(!wl_columnar_eval_stack_auto_initializer_inspect(
                        f.session->cleanup_active, f.session, &initialized)
                    && initialized.phase ==
                    WL_COLUMNAR_EVAL_STACK_PREPARED_INIT_CLEAR
                    && !initialized.physical_published);
            }
            if (trial >= 3) {
                if (trial == 3 || trial == 5)
                    wl_evaluation_control_request_cancel(f.operation);
                else CHECK(wl_evaluation_control_charge(f.operation,
                        UINT64_MAX) == cause);
            }
            bool saw_initializer_cause = false;
            if (initializer_cancel) {
                const unsigned cancel_turn_bound =
                    (sizeof(wl_columnar_eval_stack_unary_prepared_t) + 63) /
                    64 + 3;
                for (unsigned turn = 0; ; ++turn) {
                    CHECK(turn < cancel_turn_bound);
                    CHECK(!wl_columnar_eval_stack_auto_initializer_inspect(
                            f.session->cleanup_active, f.session,
                            &initialized));
                    if (initialized.physical_cancelled) break;
                    int protocol = entry_turn(&f, false, 0);
                    CHECK(!protocol || protocol == cause);
                    saw_initializer_cause = saw_initializer_cause ||
                        protocol == cause;
                    CHECK(f.reply.kind ==
                        WL_COLUMNAR_EVAL_SERIAL_FRAMED_REPLY_PREPARED_MORE);
                }
                CHECK(saw_initializer_cause &&
                    initialized.semantic_cause == cause
                    && !initialized.action_pending &&
                    !initialized.launch_consumed
                    && !initialized.physical_published);
            } else {
                /* Existing published receipt uses its genuine cancel/drain/ACK
                 * family, independently of the new external initializer. */
                for (unsigned turn = 0; ; ++turn) {
                    CHECK(turn < 10000);
                    CHECK(!wl_columnar_eval_stack_test_auto_observe(
                            f.session->cleanup_active, f.session, &after));
                    if (after.receipt_phase ==
                        WL_COLUMNAR_EVAL_STACK_PREPARED_ACKED)
                        break;
                    int protocol = entry_turn(&f, false, 0);
                    CHECK(!protocol || protocol == cause || (protocol == EAGAIN
                        && f.reply.kind ==
                        WL_COLUMNAR_EVAL_SERIAL_FRAMED_REPLY_PREPARED_MORE));
                }
            }
            CHECK(!wl_columnar_eval_stack_test_auto_observe(
                    f.session->cleanup_active, f.session, &after));
            CHECK(after.launch && !after.finish
                && after.initializer_pending == initializer_cancel
                && after.saved_binding == before.saved_binding
                && after.saved_binding_generation ==
                before.saved_binding_generation
                && after.operation == &f.relation->ops[target]
                && !after.launch_protocol && after.first_result == cause);
            if (trial <= 2) {
                CHECK(after.receipt_phase == before.receipt_phase
                    && after.committed == before.committed
                    && initialized.physical_cancelled);
            } else CHECK(!after.committed && after.receipt_phase ==
                    (initializer_cancel ?
                    WL_COLUMNAR_EVAL_STACK_PREPARED_INERT :
                    WL_COLUMNAR_EVAL_STACK_PREPARED_ACKED));
            if (trial == 2) CHECK(before.operation != after.operation);
            /* Distinct real256 action consumes the immutable launch, then
            * its actual completed support report ACK releases the pin. */
            CHECK(!entry_turn(&f, false, initializer_cancel ? 256 : 896));
            CHECK(!wl_columnar_eval_stack_test_auto_observe(
                    f.session->cleanup_active, f.session,
                    &after) && !after.launch && after.abort_requested
                && !wl_columnar_eval_stack_auto_initializer_pending(
                    f.session->cleanup_active));
            CHECK(wl_evaluation_control_finish(f.operation,
                f.session->base.operation_admission, 0, 0) == cause);
            CHECK(!wl_evaluation_control_reset(f.operation));
            CHECK(!wl_evaluation_control_configure(f.operation, 0));
            CHECK(!wl_evaluation_control_begin(f.operation,
                f.session->base.operation_admission));
            successor = wl_evaluation_control_active_attempt_id(f.operation);
            CHECK(successor != f.id && !captured);
        }
        /* Real numeric ACK clears its binding evidence before the parent
         * consumes the completed ACK grant. Refusals must retain that gap. */
        const unsigned char unused_lftj[sizeof(wl_columnar_lftj_attempt_t)] =
        {0};
        bool saw_unused_lftj = false;
        for (unsigned turn = 0; ; ++turn) {
            CHECK(turn < 100000);
            wl_columnar_eval_serial_framed_attempt_t *ctx = entry_context(&f);
            if (!ctx) {
                int protocol = entry_turn(&f, false, 0);
                CHECK(!protocol || (protocol == EAGAIN && f.reply.kind ==
                    WL_COLUMNAR_EVAL_SERIAL_FRAMED_REPLY_PREPARED_MORE));
                continue;
            }
            if (ctx->child.identity == &ctx->child) {
                CHECK(!memcmp(&ctx->child.lftj, unused_lftj,
                    sizeof(unused_lftj)));
                saw_unused_lftj = true;
            }
            if (ctx->phase == WL_COLUMNAR_EVAL_SERIAL_FRAMED_PENDING
                && ctx->pending_action ==
                WL_COLUMNAR_EVAL_SERIAL_FRAMED_CHILD_ACK
                && !ctx->child.identity) {
                wl_columnar_eval_stack_test_auto_observation_t observation;
                CHECK(!wl_columnar_eval_stack_test_auto_observe(
                        f.session->cleanup_active, f.session, &observation));
                CHECK(!observation.saved_binding
                    && !observation.saved_binding_generation && saw_unused_lftj
                    && !ctx->child.control && !ctx->child.private_bindings
                    && ctx->child.phase == WL_COLUMNAR_EVAL_PLAN_NUMERIC_INERT
                    && !memcmp(&ctx->child.lftj, unused_lftj,
                    sizeof(unused_lftj)));
                wl_columnar_eval_serial_framed_host_request_t previous =
                    f.previous;
                wl_columnar_eval_serial_framed_host_action_t action = trial
                    ? WL_COLUMNAR_EVAL_SERIAL_FRAMED_ABORT
                    : WL_COLUMNAR_EVAL_SERIAL_FRAMED_ADVANCE;
                CHECK(entry_turn_action(&f, action, 383)
                    == WL_EVALUATION_CONTROL_WORK_LIMIT);
                CHECK(!memcmp(&previous, &f.previous, sizeof(previous)));
                CHECK(entry_turn_action(&f, action, 767)
                    == WL_EVALUATION_CONTROL_WORK_LIMIT);
                CHECK(!memcmp(&previous, &f.previous, sizeof(previous)));
                CHECK(!entry_turn_action(&f, action, 768));
                CHECK(!ctx->child_bound);
                break;
            }
            int protocol = entry_turn_action(&f, trial
                ? WL_COLUMNAR_EVAL_SERIAL_FRAMED_ABORT
                : WL_COLUMNAR_EVAL_SERIAL_FRAMED_ADVANCE, 0);
            CHECK(!protocol || (protocol == EAGAIN && f.reply.kind ==
                WL_COLUMNAR_EVAL_SERIAL_FRAMED_REPLY_PREPARED_MORE));
        }
        entry_complete(&f);
        wl_columnar_eval_stack_test_unary_prepared_checkpoint = NULL;
        /* Only actually published owners produce positive FINISH_HEAD work. */
        CHECK(bound_finish_heads == (!trial ? 2u :
            (trial >= 2 && trial <= 4) ? 1u : 0u));
        CHECK(!f.reply.cleanup_result && !f.reply.committed
            && !session_find_rel(f.session, "path"));
        CHECK(wl_columnar_relation_snapshot_equal(edge_before,
            wl_columnar_relation_snapshot(edge)));
        CHECK(wl_columnar_relation_snapshot_equal(frontier_before,
            wl_columnar_relation_snapshot(frontier)));
        if (!trial) {
            CHECK(!f.reply.execution_result && captured && captured->nrows == 4
                && captured->ncols == 2);
            const int64_t expected[][2] = {{1, 2}, {1, 4}, {2, 3}, {3, 4}};
            for (unsigned r = 0; r < 4; ++r)
                CHECK(captured->columns[0][r] == expected[r][0]
                    && captured->columns[1][r] == expected[r][1]);
            CHECK(!col_rel_destroy_checked(captured));
        } else {
            CHECK(f.reply.execution_result == cause
                && !captured);
            uint64_t consumed;
            CHECK(!wl_evaluation_control_test_active_consumed(f.operation,
                successor, &consumed) && !consumed);
            CHECK(!wl_evaluation_control_finish(f.operation,
                f.session->base.operation_admission, 0, 0));
        }
        CHECK(!col_rel_destroy_checked(frontier));
        entry_destroy(&f);
    }
}

static void
test_operator_finish_excludes_real_framed_child(void)
{
    wirelog_error_t error;
    wirelog_program_t *program = wirelog_parse_string(
        ".decl a(x:int64)\n.decl output(x:int64)\noutput(x+1):-a(x).\n",
        &error);
    wl_plan_t *compiled = NULL;
    CHECK(program && !wl_plan_from_program(program, &compiled));
    const wl_plan_relation_t *body = NULL;
    for (uint32_t s = 0; s < compiled->stratum_count; ++s)
        for (uint32_t r = 0; r < compiled->strata[s].relation_count; ++r)
            if (!strcmp(compiled->strata[s].relations[r].name, "output"))
                body = &compiled->strata[s].relations[r];
    CHECK(body);
    fixture_t f; fixture_init(&f, 1, 3, false, true, 0); begin(&f, body);
    bool reached = false;
    for (unsigned turns = 0; !reached; ++turns) {
        CHECK(turns < 10000 &&
            f.ctx->phase != WL_COLUMNAR_EVAL_SERIAL_FRAMED_DONE);
        if (f.ctx->child_bound) {
            wl_columnar_filter_context_t *child = NULL;
            if (!wl_columnar_eval_stack_filter_context_nonstream_owned(f.frame,
                &child,
                &f.ctx->child) &&
                child->stage == WL_COLUMNAR_FILTER_STAGE_FINISH
                && !child->busy && child->unary_started
                && !wl_columnar_eval_stack_frame_mutation_blocked(f.frame)) {
                CHECK(!f.ctx->native_cleanup
                    && !wl_columnar_eval_stack_numeric_owner(f.frame,
                    &f.ctx->child));
                wl_columnar_eval_serial_framed_attempt_t *saved =
                    malloc(sizeof(*saved));
                CHECK(saved); memcpy(saved, f.ctx, sizeof(*saved));
                wl_columnar_eval_stack_unary_prepared_t receipt = {0},
                    inert = receipt;
                int owner = 0;
                wl_evaluation_control_t *funding = control_new(0, &owner);
                CHECK(!wl_evaluation_control_begin(funding, &owner));
                uint64_t id = wl_evaluation_control_active_attempt_id(funding),
                    spent;
                CHECK(
                    wl_columnar_eval_stack_unary_prepared_operator_finish_begin(
                        &receipt, f.frame, &f.ctx->child, funding, id) == EBUSY
                    && !memcmp(&inert, &receipt, sizeof(receipt))
                    && !memcmp(saved, f.ctx, sizeof(*saved))
                    && !wl_evaluation_control_test_active_consumed(funding, id,
                    &spent)
                    && !spent);
                CHECK(!wl_evaluation_control_finish(funding, &owner, 0, 0)
                    && !wl_evaluation_control_detach(funding, &owner));
                wl_evaluation_control_release(funding); free(saved);
                reached = true;
            }
        }
        if (!reached) turn(&f);
    }
    run(&f); CHECK(f.ctx->phase == WL_COLUMNAR_EVAL_SERIAL_FRAMED_READY);
    compare_raw(&f, body);
    discard(&f); run(&f); CHECK(!close_frame(&f)); fixture_destroy(&f);
    wl_plan_free(compiled); wirelog_program_free(program);
}

/* A real custom backend tests the generic admission handoff contract only.
 * It is not a fabricated Columnar Root, resource journal or Native proof. */
typedef struct {
    wl_session_t base;
    wl_backend_controlled_completion_t request;
    uint64_t sequence;
    unsigned reads, commits, state_reads;
    bool select;
    wl_controlled_step_state_t state;
    int step_result;
    unsigned fault;
    wl_session_source_metadata_result_t metadata;
    wl_evaluation_control_report_t metadata_report;
    uint64_t metadata_id, metadata_successor;
    unsigned metadata_phase, metadata_finishes, metadata_reports,
        metadata_issues, metadata_fault;
    bool metadata_busy, metadata_fault_fired;
    bool metadata_recipe_mode;
    wl_session_source_metadata_recipe_t metadata_recipe;
    unsigned metadata_preparations[3];
} completion_contract_session_t;

static unsigned completion_contract_creates, completion_contract_destroys;

static int
completion_contract_create(const wl_plan_t *plan, uint32_t workers,
    wl_session_t **out)
{
    (void)plan; (void)workers;
    ++completion_contract_creates;
    completion_contract_session_t *s = calloc(1, sizeof(*s));
    if (!s) return ENOMEM;
    *out = &s->base;
    return 0;
}

static int
completion_contract_create_options(const wl_plan_t *plan, uint32_t workers,
    const wl_session_options_t *options, wl_session_t **out)
{
    (void)options;
    return completion_contract_create(plan, workers, out);
}

static void
completion_contract_destroy(wl_session_t *session)
{
    ++completion_contract_destroys;
    free(session);
}

static int
completion_contract_step(wl_session_t *session)
{
    completion_contract_session_t *s = (void *)session;
    if (!s->select) return s->step_result;
    CHECK(!s->request.selected && !s->commits);
    uint64_t ticket = ++s->sequence;
    s->request = (wl_backend_controlled_completion_t){
        .operation_identity = ticket, .ticket = ticket,
        .kind = WL_BACKEND_CONTROLLED_COMPLETION_STEP,
        .state = WL_CONTROLLED_STEP_COMPLETE, .result = 0, .selected = true
    };
    return EAGAIN;
}

static wl_controlled_step_state_t
completion_contract_state(const wl_session_t *session)
{
    completion_contract_session_t *s = (void *)session;
    ++s->state_reads;
    return s->state;
}

static int
completion_contract_observe(const wl_session_t *session,
    wl_backend_controlled_completion_kind_t kind, bool dispatched,
    wl_backend_controlled_completion_t *selected_out)
{
    completion_contract_session_t *s = (void *)session;
    CHECK(kind == WL_BACKEND_CONTROLLED_COMPLETION_STEP);
    ++s->reads;
    if (s->fault == 1) return -2;
    if (s->fault == 2) return 100;
    if ((dispatched && s->request.selected) || s->fault == 3) {
        *selected_out = s->request;
        if (s->fault ==
            4) selected_out->state = (wl_controlled_step_state_t)100;
        if (s->fault == 5) selected_out->ticket = 0;
        if (s->fault == 6) selected_out->operation_identity = 0;
        if (s->fault ==
            7) selected_out->kind = WL_BACKEND_CONTROLLED_COMPLETION_CLOSE;
        if (s->fault == 8) selected_out->selected = false;
        return WL_BACKEND_CONTROLLED_OBSERVATION_COMPLETION_READY;
    }
    return s->state;
}

static void
completion_contract_commit(wl_session_t *session,
    const wl_backend_controlled_completion_t *completion)
{
    completion_contract_session_t *s = (void *)session;
    CHECK(s->request.selected && completion->selected && !s->commits
        && completion->kind == s->request.kind
        && completion->ticket == s->request.ticket
        && completion->operation_identity == s->request.operation_identity
        && completion->state == s->request.state &&
        completion->result == s->request.result);
    s->request.selected = false;
    ++s->commits;
}

/* This custom backend exercises only real financial/admission ownership. It
* creates no Columnar Native owner and is not operator coverage evidence. */
static int
metadata_contract_action(void *payload)
{
    completion_contract_session_t *s = payload;
    CHECK(s->metadata_busy && s->metadata.scheduled);
    int rc;
    if (s->metadata_phase == 1) {
        rc = wl_evaluation_control_financier_finish_commit(
            s->base.evaluation_control, s->base.operation_admission,
            s->metadata_id);
        if (rc) return rc;
        ++s->metadata_finishes; s->metadata_phase = 2;
    } else {
        CHECK(s->metadata_phase == 2);
        rc = wl_evaluation_control_financier_report_owned(
            s->base.evaluation_control, s->base.operation_admission,
            s->metadata_id, &s->metadata_report);
        if (rc) return rc;
        ++s->metadata_reports; s->metadata_phase = 3;
    }
    return 0;
}

static void
metadata_contract_after(void *payload)
{
    completion_contract_session_t *s = payload;
    CHECK(s->metadata_busy && s->metadata.scheduled && s->metadata.ready);
    ++s->metadata_issues;
    if (!s->metadata.financial_result && !s->metadata.preparation_protocol) {
        wl_evaluation_control_report_t source_report;
        CHECK(!wl_session_test_source_early_report(&s->base, &source_report)
            && !source_report.result && source_report.consumed == 512);
    }
    /* Real same-thread public reentry and destruction are denied while the
     * admitted issuer is still alive, after BANK settlement/unbinding. */
    CHECK(wl_session_step(&s->base) == EBUSY);
    const int64_t row = 1;
    CHECK(wl_session_insert(&s->base, "input", &row, 0, 1) == EBUSY);
    wl_session_t *same = &s->base;
    CHECK(wl_session_try_destroy(&same) == EBUSY && same == &s->base);
    if (s->metadata.preparation_protocol) {
        CHECK(s->metadata_fault == 7
            && s->metadata.preparation_protocol == EINVAL
            && s->metadata.financial_result == EINVAL
            && !s->metadata.outcome.action_called && !s->metadata.semantic_valid
            && wl_evaluation_control_active_attempt_id(
                s->base.evaluation_control)
            == s->metadata_successor);
    } else if (s->metadata.financial_result) {
        CHECK(s->metadata.financial_result == WL_EVALUATION_CONTROL_CANCELLED
            && s->metadata_fault_fired);
        CHECK(!wl_session_test_source_final_reset_cancel(&s->base));
    }
}

typedef struct {
    completion_contract_session_t *session;
    int result;
} metadata_contract_peer_t;

static void *
metadata_contract_foreign_take(void *payload)
{
    metadata_contract_peer_t *peer = payload;
    completion_contract_session_t *s = peer->session;
    wl_evaluation_control_source_phase_result_t out;
    unsigned before;
    peer->result = s->metadata_recipe_mode ?
        wl_session_source_step_metadata_take_recipe(&s->base,
            &s->metadata_recipe, &out, &before) :
        wl_session_source_step_metadata_take(&s->base, &s->metadata,
            s, s->metadata_id, s->metadata_id,
            WL_SESSION_SOURCE_METADATA_FINANCIER, &out, &before);
    return NULL;
}

static int
metadata_recipe_contract_resolve(const wl_session_source_metadata_recipe_t *r,
    unsigned group, wl_session_source_metadata_preparation_t *p)
{
    completion_contract_session_t *s = (void *)r->root;
    if (r != &s->metadata_recipe || r->identity != r
        || r->session != &s->base || r->root_identity != (uint64_t)(uintptr_t)s
        || r->role != WL_SESSION_SOURCE_METADATA_MAIN
        || r->result != &s->metadata || r->result->recipe != r
        || r->busy != &s->metadata_busy || r->phase != &s->metadata_phase)
        return EINVAL;
    if (group == WL_SESSION_SOURCE_METADATA_AFTER) {
        metadata_contract_after(s); return 0;
    }
    if (group == WL_SESSION_SOURCE_METADATA_SELECT)
        return s->metadata_id && s->metadata_phase &&
               s->metadata_busy ? 0 : EINVAL;
    if (group == WL_SESSION_SOURCE_METADATA_TAKE) {
        return s->metadata.owner != s || s->metadata.session != &s->base
               || s->metadata.admission != s->base.operation_admission
               || s->metadata.operation_id != s->metadata_id
               || s->metadata.operation_identity != s->metadata_id
               || s->metadata.kind != WL_SESSION_SOURCE_METADATA_FINANCIER
               ? EINVAL : 0;
    }
    CHECK(group < 3 && p && s->metadata_busy && s->metadata.scheduled);
    ++s->metadata_preparations[group];
    if (group == 0)
        return s->metadata.before_phase == s->metadata_phase ? 0 : EINVAL;
    if (group == 1) {
        uint64_t active = wl_evaluation_control_active_attempt_id(
            s->base.evaluation_control);
        return (s->metadata_phase == 1 && active == s->metadata_id)
               || (s->metadata_phase == 2 && !active) ? 0 : EINVAL;
    }
    s->metadata.owner = s; s->metadata.session = &s->base;
    s->metadata.admission = s->base.operation_admission;
    s->metadata.operation_id = s->metadata_id;
    s->metadata.operation_identity = s->metadata_id;
    s->metadata.kind = WL_SESSION_SOURCE_METADATA_FINANCIER;
    p->source.action = metadata_contract_action; p->source.payload = s;
    p->source.result_published = true;
    return 0;
}

static int
metadata_recipe_contract_step(wl_session_t *session)
{
    completion_contract_session_t *s = (void *)session;
    if (!s->metadata_phase) {
        CHECK(!wl_evaluation_control_begin(session->evaluation_control,
            session->operation_admission));
        s->metadata_id = wl_evaluation_control_active_attempt_id(
            session->evaluation_control);
        CHECK(s->metadata_id); s->metadata_phase = 1;
    }
    if (s->metadata.ready) {
        s->metadata_busy = true;
        wl_evaluation_control_source_phase_result_t out = {17, 23, true};
        unsigned before = 99;
        wl_session_source_metadata_recipe_t copy = s->metadata_recipe;
        CHECK(wl_session_source_step_metadata_take_recipe(session, &copy,
            &out, &before) == -EINVAL && out.financial_result == 17
            && out.action_result == 23 && out.action_called && before == 99);
        metadata_contract_peer_t peer = {s, 0}; wl_thread_t thread;
        CHECK(!wl_thread_create(&thread, metadata_contract_foreign_take,
            &peer));
        CHECK(!wl_thread_join(&thread) && peer.result == -EINVAL);
        if (s->metadata.semantic_valid) {
            ++s->metadata.operation_id;
            CHECK(wl_session_source_step_metadata_take_recipe(session,
                &s->metadata_recipe, &out, &before) == -EINVAL);
            --s->metadata.operation_id;
            s->metadata.kind = WL_SESSION_SOURCE_METADATA_CONSTRUCTION;
            CHECK(wl_session_source_step_metadata_take_recipe(session,
                &s->metadata_recipe, &out, &before) == -EINVAL);
            s->metadata.kind = WL_SESSION_SOURCE_METADATA_FINANCIER;
        } else {
            CHECK((s->metadata.financial_result
                == WL_EVALUATION_CONTROL_CANCELLED
                || s->metadata.preparation_protocol == EINVAL)
                && !s->metadata.outcome.action_called);
        }
        CHECK(wl_session_source_step_metadata_take_recipe(session,
            &s->metadata_recipe, &out, &before) == 1);
        CHECK(before == 1 || before == 2);
        s->metadata_busy = false;
        CHECK(!s->metadata.ready && !s->metadata.scheduled
            && !s->metadata.semantic_valid && !s->metadata_busy);
        CHECK(wl_session_source_step_metadata_take_recipe(session,
            &s->metadata_recipe, &out, &before) == 0);
        if (s->metadata.preparation_protocol) {
            CHECK(s->metadata_fault == 7 && out.financial_result == EINVAL
                && !out.action_called && before == 1);
            s->state = WL_CONTROLLED_STEP_IDLE;
            return s->metadata.preparation_protocol;
        }
        if (out.financial_result || s->metadata_phase != 3) return EAGAIN;
        CHECK(out.action_called && !out.action_result
            && s->metadata_finishes == 1 && s->metadata_reports == 1
            && s->metadata_report.attempt_id == s->metadata_id
            && !s->metadata_report.result && !s->metadata_report.consumed);
        s->state = WL_CONTROLLED_STEP_COMPLETE;
        return 0;
    }
    s->state = WL_CONTROLLED_STEP_NATIVE_ERROR_CLEANUP_PENDING;
    s->metadata_busy = false;
    CHECK(wl_session_source_step_metadata_select_recipe(session,
        &s->metadata_recipe) == -EINVAL && !s->metadata.scheduled);
    s->metadata_busy = true;
    wl_session_source_metadata_recipe_t copy = s->metadata_recipe;
    CHECK(wl_session_source_step_metadata_select_recipe(session, &copy)
        == -EINVAL && !s->metadata.scheduled);
    copy.identity = &copy;
    CHECK(wl_session_source_step_metadata_select_recipe(session, &copy)
        == -EINVAL && !s->metadata.scheduled);
    for (unsigned invalid = 0; invalid < 4; ++invalid) {
        copy = s->metadata_recipe; copy.identity = &copy;
        if (invalid == 0) copy.result = NULL;
        if (invalid == 1) copy.busy = NULL;
        if (invalid == 2) copy.phase = NULL;
        if (invalid == 3) copy.root = NULL;
        CHECK(wl_session_source_step_metadata_select_recipe(session, &copy)
            == -EINVAL && !s->metadata.scheduled);
    }
    s->metadata_recipe.role = WL_SESSION_SOURCE_METADATA_OBSERVER;
    CHECK(wl_session_source_step_metadata_select_recipe(session,
        &s->metadata_recipe) == -EINVAL && !s->metadata.scheduled);
    s->metadata_recipe.role = WL_SESSION_SOURCE_METADATA_MAIN;
    CHECK(wl_session_source_step_metadata_select_recipe(session,
        &s->metadata_recipe) == 1);
    CHECK(wl_session_source_step_metadata_select_recipe(session,
        &s->metadata_recipe) == -EBUSY);
    if (s->metadata_fault && !s->metadata_fault_fired) {
        s->metadata_fault_fired = true;
        if (s->metadata_fault == 7) {
            /* Genuine Original turnover is allowed while this immutable
             * financial recipe is selected. Its live tuple proof must refuse
             * the old id without touching the real new generation. */
            wl_evaluation_control_attempt_finish_result_t ended =
                wl_evaluation_control_finish_attempt(
                session->evaluation_control,
                session->operation_admission, s->metadata_id, 0, 0);
            CHECK(!ended.protocol && ended.report_valid
                && ended.report.attempt_id == s->metadata_id &&
                !ended.report.result);
            CHECK(!wl_evaluation_control_begin(session->evaluation_control,
                session->operation_admission));
            s->metadata_successor = wl_evaluation_control_active_attempt_id(
                session->evaluation_control);
            CHECK(s->metadata_successor > s->metadata_id);
        } else if (s->metadata_fault >= 3)
            wl_evaluation_control_test_source_metadata_cancel_at =
                s->metadata_fault - 2;
        else if (s->metadata_fault == 1)
            wl_evaluation_control_test_source_lexical_cancel_before_action =
                true;
        else wl_evaluation_control_test_source_lexical_cancel_after_action =
                true;
    }
    return EAGAIN;
}

static int
metadata_contract_step(wl_session_t *session)
{
    completion_contract_session_t *s = (void *)session;
    if (s->metadata_recipe_mode) return metadata_recipe_contract_step(session);
    if (!s->metadata_phase) {
        CHECK(!wl_evaluation_control_begin(session->evaluation_control,
            session->operation_admission));
        s->metadata_id =
            wl_evaluation_control_active_attempt_id(
            session->evaluation_control);
        CHECK(s->metadata_id); s->metadata_phase = 1;
    }
    if (s->metadata.ready) {
        wl_session_source_metadata_result_t copy = s->metadata;
        wl_evaluation_control_source_phase_result_t out = {17, 23, true};
        unsigned before = 99;
        CHECK(wl_session_source_step_metadata_take(session, &copy, s,
            s->metadata_id, s->metadata_id,
            WL_SESSION_SOURCE_METADATA_FINANCIER, &out, &before) == -EINVAL);
        CHECK(wl_session_source_step_metadata_take(session, &s->metadata,
            &copy, s->metadata_id, s->metadata_id,
            WL_SESSION_SOURCE_METADATA_FINANCIER, &out, &before) == -EINVAL);
        CHECK(wl_session_source_step_metadata_take(session, &s->metadata, s,
            s->metadata_id + 1, s->metadata_id,
            WL_SESSION_SOURCE_METADATA_FINANCIER, &out, &before) == -EINVAL);
        CHECK(wl_session_source_step_metadata_take(session, &s->metadata, s,
            s->metadata_id, s->metadata_id + 1,
            WL_SESSION_SOURCE_METADATA_FINANCIER, &out, &before) == -EINVAL);
        CHECK(wl_session_source_step_metadata_take(session, &s->metadata, s,
            s->metadata_id, s->metadata_id,
            WL_SESSION_SOURCE_METADATA_CONSTRUCTION, &out, &before) == -EINVAL);
        CHECK(out.financial_result == 17 && out.action_result == 23
            && out.action_called && before == 99 && s->metadata.ready);
        metadata_contract_peer_t peer = {s, 0}; wl_thread_t thread;
        CHECK(!wl_thread_create(&thread, metadata_contract_foreign_take,
            &peer));
        CHECK(!wl_thread_join(&thread) && peer.result == -EINVAL);
        CHECK(wl_session_source_step_metadata_take(session, &s->metadata, s,
            s->metadata_id, s->metadata_id,
            WL_SESSION_SOURCE_METADATA_FINANCIER, &out, &before) == 1);
        CHECK(before == 1 || before == 2);
        CHECK(!s->metadata.identity && !s->metadata.ready
            && !s->metadata.scheduled && !s->metadata_busy);
        CHECK(wl_session_source_step_metadata_take(session, &s->metadata, s,
            s->metadata_id, s->metadata_id,
            WL_SESSION_SOURCE_METADATA_FINANCIER, &out, &before) == 0);
        if (out.financial_result || s->metadata_phase != 3) return EAGAIN;
        CHECK(out.action_called && !out.action_result
            && s->metadata_finishes == 1 && s->metadata_reports == 1
            && s->metadata_report.attempt_id == s->metadata_id
            && !s->metadata_report.result && !s->metadata_report.consumed);
        s->state = WL_CONTROLLED_STEP_COMPLETE;
        return 0;
    }
    s->state = WL_CONTROLLED_STEP_NATIVE_ERROR_CLEANUP_PENDING;
    s->metadata_busy = true;
    const wl_session_source_metadata_request_t request = {
        .result = &s->metadata, .owner = s, .action = metadata_contract_action,
        .payload = s, .busy = &s->metadata_busy, .phase = &s->metadata_phase,
        .operation_id = s->metadata_id, .operation_identity = s->metadata_id,
        .before_phase = s->metadata_phase,
        .kind = WL_SESSION_SOURCE_METADATA_FINANCIER,
        .after = metadata_contract_after
    };
    wl_session_source_metadata_request_t invalid = request;
    invalid.operation_identity = 0;
    CHECK(wl_session_source_step_metadata_select(session, &invalid) == -EINVAL
        && !s->metadata.identity && !s->metadata.scheduled);
    invalid = request; invalid.operation_id = 0;
    CHECK(wl_session_source_step_metadata_select(session, &invalid) == -EINVAL
        && !s->metadata.identity && !s->metadata.scheduled);
    invalid.kind = WL_SESSION_SOURCE_METADATA_CONSTRUCTION;
    CHECK(wl_session_source_step_metadata_select(session, &invalid) == -EINVAL
        && !s->metadata.identity && !s->metadata.scheduled);
    CHECK(wl_session_source_step_metadata_select(session, &request) == 1);
    CHECK(wl_session_source_step_metadata_select(session, &request) == -EBUSY);
    if (s->metadata_fault && !s->metadata_fault_fired) {
        s->metadata_fault_fired = true;
        if (s->metadata_fault == 1)
            wl_evaluation_control_test_source_lexical_cancel_before_action =
                true;
        else wl_evaluation_control_test_source_lexical_cancel_after_action =
                true;
    }
    return EAGAIN;
}

static int
metadata_contract_other_resolver(const wl_session_source_metadata_recipe_t *r,
    unsigned group, wl_session_source_metadata_preparation_t *prepared)
{
    (void)r; (void)group; (void)prepared;
    CHECK(false);
    return EINVAL;
}

static void
test_metadata_backend_contract(void)
{
    wl_compute_backend_t backend = {
        .name = "metadata-contract",
        .session_create = completion_contract_create,
        .session_create_with_options = completion_contract_create_options,
        .session_destroy = completion_contract_destroy,
        .session_step = metadata_contract_step,
        .session_controlled_step_state = completion_contract_state
    };
    for (unsigned variant = 0; variant < 13; ++variant) {
        bool recipe_mode = variant >= 3;
        unsigned fault = variant >= 11 ? 0 :
            recipe_mode ? variant - 3 : variant;
        /* A class declaration does not identify the actual audited producer.
         * Exercise both an absent token and a different resolver token. */
        backend.session_source_metadata_canonical_resolver = variant == 12 ?
            metadata_contract_other_resolver : NULL;
        wl_evaluation_control_t *control = NULL;
        CHECK(!wl_evaluation_control_create(17, &control));
        wl_session_options_t options; wl_session_options_init(&options);
        options.evaluation_control = control;
        wl_session_t *session = NULL;
        CHECK(!wl_session_create_with_options(&backend, NULL, 1, &options,
            &session));
        completion_contract_session_t *s = (void *)session;
        s->metadata_fault = fault;
        s->metadata_recipe_mode = recipe_mode;
        if (recipe_mode) {
            /* Fixture setup only; no production Source price/provenance is
             * inferred from this custom financial backend's role binding. */
            s->metadata_recipe = (wl_session_source_metadata_recipe_t){
                .identity = &s->metadata_recipe, .session = session, .root = s,
                .root_identity = (uint64_t)(uintptr_t)s,
                .role = WL_SESSION_SOURCE_METADATA_MAIN,
                .result = &s->metadata, .busy = &s->metadata_busy,
                .phase = &s->metadata_phase,
                .resolve = metadata_recipe_contract_resolve
            };
            if (variant >= 11)
                s->metadata_recipe.accounting_class =
                    WL_SESSION_SOURCE_METADATA_ACCOUNTING_COLUMNAR_ROLE;
            s->metadata.recipe = &s->metadata_recipe;
        }
        CHECK(wl_session_source_step_metadata_select(session, NULL) == 0);
        CHECK(wl_session_source_step_metadata_select_recipe(session,
            NULL) == 0);
        CHECK(wl_session_step(session) == EAGAIN && s->metadata.ready
            && !s->metadata.scheduled && !s->metadata_busy && !s->state_reads);
        if (recipe_mode && fault == 7) {
            CHECK(wl_session_step(session) == EINVAL
                && !s->metadata_finishes && !s->metadata_reports
                && s->metadata_issues == 1 && !s->metadata.ready);
            wl_evaluation_control_report_t report;
            uint64_t used = UINT64_MAX;
            CHECK(!wl_evaluation_control_report(control, &report)
                && report.attempt_id == s->metadata_id && !report.result
                && !wl_evaluation_control_test_active_consumed(control,
                s->metadata_successor, &used) && !used);
            wl_evaluation_control_attempt_finish_result_t ended =
                wl_evaluation_control_finish_attempt(control,
                    session->operation_admission, s->metadata_successor, 0, 0);
            CHECK(!ended.protocol && ended.report_valid && !ended.report.result
                && !ended.report.consumed);
            CHECK(!wl_session_try_destroy(&session));
            wl_evaluation_control_release(control);
            continue;
        }
        unsigned turns = 0;
        int rc;
        do {
            CHECK(++turns < 16); rc = wl_session_step(session);
        }while (rc == EAGAIN);
        CHECK(!rc && s->metadata_finishes == 1 && s->metadata_reports == 1
            && s->metadata_issues == (fault == 1 || fault >= 3 ? 3u : 2u)
            && !wl_evaluation_control_active_attempt_id(control));
        CHECK(!wl_session_try_destroy(&session));
        wl_evaluation_control_release(control);
    }
}

static void
test_completion_backend_contract(void)
{
    wl_compute_backend_t backend = {
        .name = "completion-contract",
        .session_create = completion_contract_create,
        .session_create_with_options = completion_contract_create_options,
        .session_destroy = completion_contract_destroy,
        .session_step = completion_contract_step,
        .session_controlled_step_state = completion_contract_state
    };
    wl_evaluation_control_t *control = NULL;
    CHECK(!wl_evaluation_control_create(512, &control));
    wl_session_options_t options; wl_session_options_init(&options);
    options.evaluation_control = control;
    unsigned creates = completion_contract_creates,
        destroys = completion_contract_destroys;
    for (unsigned partial = 0; partial < 2; ++partial) {
        backend.session_controlled_step_observe =
            partial ? NULL : completion_contract_observe;
        backend.session_controlled_completion_commit =
            partial ? completion_contract_commit : NULL;
        wl_session_t *session = NULL;
        CHECK(wl_session_create_with_options(&backend, NULL, 1, &options,
            &session) == EINVAL
            && !session && completion_contract_creates == creates
            && completion_contract_destroys == destroys);
    }
    /* Options errors precede rejection of a partial hook pair. */
    wl_session_options_t malformed = options;
    malformed.spill_quota_bytes = 1;
    wl_session_t *rejected = NULL;
    CHECK(wl_session_create_with_options(&backend, NULL, 1, &malformed,
        &rejected) == EINVAL && !rejected
        && completion_contract_creates == creates);
    /* Missing controlled creation support is ENOTSUP before partial-pair
     * EINVAL, making the precedence distinguishable by its public result. */
    backend.session_create_with_options = NULL;
    CHECK(wl_session_create_with_options(&backend, NULL, 1, &options,
        &rejected) == ENOTSUP && !rejected
        && completion_contract_creates == creates);
    backend.session_create_with_options = completion_contract_create_options;
    for (unsigned mode = 0; mode < 3; ++mode) {
        backend.session_controlled_step_observe =
            mode ? completion_contract_observe : NULL;
        backend.session_controlled_completion_commit =
            mode ? completion_contract_commit : NULL;
        wl_session_t *session = NULL;
        CHECK(!wl_session_create_with_options(&backend, NULL, 1, &options,
            &session));
        completion_contract_session_t *s = (void *)session;
        s->select = mode == 2;
        s->step_result = EAGAIN;
        CHECK(wl_session_step(session) == (mode == 2 ? 0 : EIO));
        CHECK(s->reads == (mode ? 1u : 0u) &&
            s->commits == (mode == 2 ? 1u : 0u)
            && s->state_reads == (mode ? 0u : 1u)
            && !s->request.selected &&
            !wl_evaluation_control_active_attempt_id(control));
        if (mode == 2) {
            int64_t row = 1;
            CHECK(wl_session_insert(session, "input", &row, 1, 1) == EBUSY);
        }
        CHECK(!wl_session_try_destroy(&session) && !session);
    }
    CHECK(completion_contract_creates == creates + 3
        && completion_contract_destroys == destroys + 3);
    /* Every ordinary state is supplied by the observer exactly once. The
     * poisoned out parameter must remain byte-identical on that branch. */
    backend.session_controlled_step_observe = completion_contract_observe;
    backend.session_controlled_completion_commit = completion_contract_commit;
    for (int state = WL_CONTROLLED_STEP_IDLE;
        state <= WL_CONTROLLED_STEP_NATIVE_ERROR_CLEANUP_PENDING; ++state){
        wl_session_t *session = NULL;
        CHECK(!wl_session_create_with_options(&backend, NULL, 1, &options,
            &session));
        completion_contract_session_t *s = (void *)session;
        s->state = (wl_controlled_step_state_t)state;
        s->step_result = WL_EVALUATION_CONTROL_WORK_LIMIT;
        wl_backend_controlled_completion_t poison, saved;
        memset(&poison, 0xa5, sizeof(poison));
        memcpy(&saved, &poison, sizeof(saved));
        CHECK(completion_contract_observe(session,
            WL_BACKEND_CONTROLLED_COMPLETION_STEP, true, &poison) == state
            && !memcmp(&poison, &saved, sizeof(poison)));
        s->reads = 0;
        CHECK(controlled_recursive_run(session,
            control) == WL_EVALUATION_CONTROL_WORK_LIMIT
            && s->reads == 1 && s->state_reads == 0 && !s->commits);
        int64_t row = 1;
        if (state == WL_CONTROLLED_STEP_PENDING
            || state == WL_CONTROLLED_STEP_NATIVE_ERROR_CLEANUP_PENDING) {
            CHECK(wl_session_insert(session, "input", &row, 1, 1) == EBUSY);
            /* A genuine subsequent backend observation discharges this custom
             * backend's pending state; no public admission fields are edited. */
            s->state = WL_CONTROLLED_STEP_IDLE;
            s->step_result = 0;
            CHECK(!wl_session_step(session));
        }
        CHECK(!wl_session_try_destroy(&session) && !session);
    }
    /* An old prepared request must survive a call which did not dispatch,
    * including both input-load failure and a missing backend callback. */
    for (unsigned failure = 0; failure < 2; ++failure) {
        wl_session_t *session = NULL;
        CHECK(!wl_session_create_with_options(&backend, NULL, 1, &options,
            &session));
        completion_contract_session_t *s = (void *)session;
        s->request = (wl_backend_controlled_completion_t){
            .operation_identity = 17, .ticket = 19,
            .kind = WL_BACKEND_CONTROLLED_COMPLETION_STEP,
            .state = WL_CONTROLLED_STEP_COMPLETE, .result = EDOM,
            .selected = true
        };
        if (failure) backend.session_step = NULL;
        else session->input_load_failed = true;
        CHECK(wl_session_step(session) == -1 && s->reads == 1
            && !s->state_reads && !s->commits && s->request.selected);
        backend.session_step = completion_contract_step;
        session->input_load_failed = false;
        /* This dispatch returns the prepared genuine request, then commits
        * exactly once while generic admission still excludes mutations. */
        CHECK(wl_session_step(session) == EDOM && s->commits == 1
            && s->reads == 2 && !s->request.selected);
        CHECK(!wl_session_try_destroy(&session) && !session);
    }
#if !defined(_WIN32)
    for (unsigned fault = 1; fault <= 8; ++fault) {
        pid_t child = fork();
        CHECK(child >= 0);
        if (!child) {
            wl_session_t *session = NULL;
            if (wl_session_create_with_options(&backend, NULL, 1, &options,
                &session))
                _exit(3);
            completion_contract_session_t *s = (void *)session;
            s->fault = fault;
            s->select = true;
            if (fault == 3) {
                session->input_load_failed = true;
                s->request = (wl_backend_controlled_completion_t){
                    .operation_identity = 1, .ticket = 1,
                    .kind = WL_BACKEND_CONTROLLED_COMPLETION_STEP,
                    .state = WL_CONTROLLED_STEP_COMPLETE, .selected = true
                };
            }
            wl_session_step(session);
            _exit(4);
        }
        int status = 0;
        CHECK(waitpid(child, &status, 0) == child);
        CHECK(WIFSIGNALED(status) && WTERMSIG(status) == SIGABRT);
    }
#endif
    wl_evaluation_control_release(control);
}

/* A real observed recursive child must remain recoverable after Original ends. */
static wl_session_t *observed_owner_session;
static wl_evaluation_control_t *observed_owner_control;
static unsigned observed_owner_cut, observed_owner_fault;
static bool observed_owner_seen;
static uint64_t observed_owner_successor;
static wl_evaluation_control_report_t observed_owner_frozen;
static unsigned observed_owner_events, observed_owner_mask;
static wl_columnar_eval_cleanup_receipt_key_t observed_owner_key;
static unsigned observed_owner_receipt_index;
static const wl_plan_relation_t *observed_owner_plan;
static const wl_columnar_eval_private_bindings_t *observed_owner_bindings;
static col_rel_t **observed_owner_capture_out;
static bool observed_owner_batch_fallback;
static bool observed_owner_refused;
static unsigned observed_owner_financial_stops;
static bool observed_owner_peer_probed, observed_owner_wrong_key_probed;
static const wl_columnar_relation_scalar_source_t *observed_begin_record;
static bool observed_begin_retained;

static void *
observed_owner_peer(void *unused)
{
    (void)unused;
    wl_session_t *alias = observed_owner_session;
    int rc = wl_session_step(alias);
    if (rc != EBUSY) fprintf(stderr,
            "peer cut=%u fault=%u registeredprobe=%u rc=%d\n",
            observed_owner_cut, observed_owner_fault,
            observed_owner_peer_probed, rc);
    CHECK(rc == EBUSY);
    CHECK(wl_session_try_destroy(&alias) == EBUSY &&
        alias == observed_owner_session);
    return NULL;
}

static void
observed_owner_negative_probes(void)
{
    wl_col_session_t *col = (wl_col_session_t *)observed_owner_session;
    if (!observed_owner_seen || !observed_owner_fault ||
        observed_owner_fault >= 5) return;
    if (!observed_owner_peer_probed) {
        wl_thread_t thread;
        CHECK(!wl_thread_create(&thread, observed_owner_peer, NULL)
            && !wl_thread_join(&thread));
        observed_owner_peer_probed = true;
    }
    if (observed_owner_wrong_key_probed) return;
    int owner = 0;
    grant_t grant = framed_prepared_grant(UINT64_C(1000000), &owner);
    wl_columnar_session_observed_cleanup_result_t proof =
        wl_columnar_session_observed_cleanup_frame_prove(col,
            col->cleanup_active,
            grant.control, grant.id, NULL);
    if (!proof.protocol) {
        wl_columnar_eval_stack_cleanup_frame_t *active = col->cleanup_active;
        wl_columnar_eval_cleanup_receipt_t receipts[
            WL_COLUMNAR_EVAL_STACK_CLEANUP_MAX_FRAMES];
        memcpy(receipts, col->cleanup_receipts, sizeof(receipts));
        wl_columnar_eval_serial_framed_host_reply_t reply = {0};
        wl_columnar_eval_serial_framed_host_request_t request = {
            .funding = grant.control, .funding_id = grant.id,
            .operation = observed_owner_control,
            .operation_id = observed_owner_key.operation_attempt_id,
            .operation_identity = observed_owner_key.operation_id,
            .action = WL_COLUMNAR_EVAL_SERIAL_FRAMED_NATIVE_CLEANUP,
            .receipt_key = observed_owner_key, .reply = &reply,
            .capture_only = true, .private_bindings = observed_owner_bindings,
            .capture_out = observed_owner_capture_out,
            .controlled_materialized_batch_fallback =
                observed_owner_batch_fallback
        };
        ++request.receipt_key.receipt_id;
        CHECK(wl_columnar_eval_serial_framed_relation(observed_owner_plan, col,
            false, &request) == EINVAL);
        CHECK(col->cleanup_active == active
            && !memcmp(receipts, col->cleanup_receipts, sizeof(receipts))
            && observed_owner_events == 1);
        if (observed_owner_cut == 5) {
            request.action = WL_COLUMNAR_EVAL_SERIAL_FRAMED_RECEIPT_ACK;
            CHECK(wl_columnar_eval_serial_framed_relation(observed_owner_plan,
                col, false, &request) == EINVAL);
            request.receipt_key = observed_owner_key;
            request.funding = observed_owner_control;
            request.funding_id = observed_owner_successor
                ? observed_owner_successor :
                observed_owner_key.operation_attempt_id;
            CHECK(wl_columnar_eval_serial_framed_relation(observed_owner_plan,
                col, false, &request) == EINVAL);
            if (observed_owner_successor) {
                uint64_t consumed = UINT64_MAX;
                CHECK(!wl_evaluation_control_test_active_consumed(
                        observed_owner_control,
                        observed_owner_successor, &consumed) && !consumed);
            }
            request.funding = grant.control; request.funding_id = grant.id;
            request.receipt_key = observed_owner_key;
            for (unsigned repeat = 0; repeat < 2; ++repeat) {
                CHECK(!wl_columnar_eval_serial_framed_relation(
                        observed_owner_plan,
                        col, false, &request));
                CHECK(reply.kind ==
                    WL_COLUMNAR_EVAL_SERIAL_FRAMED_REPLY_TERMINAL
                    && !reply.execution_result && !reply.cleanup_result
                    && !memcmp(receipts, col->cleanup_receipts,
                    sizeof(receipts)));
            }
            request.action = WL_COLUMNAR_EVAL_SERIAL_FRAMED_STATUS;
            CHECK(wl_columnar_eval_serial_framed_relation(observed_owner_plan,
                col, false, &request) == ENOENT);
        }
        wl_thread_t thread;
        CHECK(!wl_thread_create(&thread, observed_owner_peer, NULL)
            && !wl_thread_join(&thread));
        observed_owner_wrong_key_probed = true;
    }
    (void)framed_prepared_grant_end(&grant, &owner);
}

static uint64_t
observed_owner_host_limit(const wl_col_session_t *session,
    wl_columnar_eval_serial_framed_host_action_t action, uint64_t limit)
{
    (void)session;
    if (observed_owner_seen && observed_owner_fault == 4 &&
        !observed_owner_refused
        && action != WL_COLUMNAR_EVAL_SERIAL_FRAMED_ADVANCE
        && action != WL_COLUMNAR_EVAL_SERIAL_FRAMED_STATUS) {
        observed_owner_refused = true;
        return 1;
    }
    return limit;
}

static uint64_t
observed_owner_metadata_limit(const wl_col_session_t *session,
    wl_columnar_session_metadata_purpose_t purpose, uint64_t limit)
{
    (void)session;
    if (observed_owner_seen && observed_owner_fault == 3 &&
        !observed_owner_refused
        && purpose == WL_COLUMNAR_SESSION_METADATA_NATIVE_ERROR) {
        observed_owner_refused = true;
        return limit - 1;
    }
    return limit;
}

static void
observed_owner_metadata_finished(const wl_col_session_t *session,
    wl_columnar_session_metadata_purpose_t purpose,
    wl_columnar_session_metadata_event_t event, int body,
    wl_evaluation_control_report_t report)
{
    (void)session; (void)event; (void)body;
    if (observed_owner_seen &&
        purpose == WL_COLUMNAR_SESSION_METADATA_NATIVE_ERROR
        && report.result == WL_EVALUATION_CONTROL_WORK_LIMIT) {
        CHECK(observed_owner_fault == 3 && !report.consumed);
        ++observed_owner_financial_stops;
    }
}

static unsigned
observed_owner_edge(int64_t a, int64_t b)
{
    if (a == 1 && b == 2) return 1;
    if (a == 2 && b == 3) return 2;
    if (a == 3 && b == 4) return 4;
    if (a == 1 && b == 3) return 8;
    if (a == 2 && b == 4) return 16;
    if (a == 1 && b == 4) return 32;
    return 0;
}

static void
observed_owner_capture(const char *name, const int64_t *row, uint32_t width,
    int32_t diff, void *payload)
{
    (void)payload;
    if (strcmp(name, "output")) return;
    unsigned bit = width == 2 ? observed_owner_edge(row[0], row[1]) : 0;
    CHECK(bit && diff == 1 && !(observed_owner_mask & bit));
    observed_owner_mask |= bit; ++observed_owner_events;
}

static void
observed_owner_checkpoint(const wl_col_session_t *session,
    wl_columnar_eval_serial_framed_host_action_t action,
    wl_evaluation_control_t *funding, int protocol)
{
    (void)funding;
    if (observed_owner_seen) {
        if (observed_owner_cut >= 10 && observed_owner_fault &&
            !observed_begin_retained){
            CHECK(session->cleanup_active && observed_begin_record
                && observed_begin_record->identity == observed_begin_record
                && observed_begin_record->phase ==
                WL_COLUMNAR_RELATION_SCALAR_SOURCE_ENDING
                && observed_begin_record->first_result_saved
                && observed_begin_record->first_result == EINVAL
                && observed_begin_record->descriptor_reader.owner);
            CHECK((observed_begin_record->owner_reader.owner != NULL) ==
                (observed_owner_cut != 10));
            observed_begin_retained = true;
        }
        if (protocol == WL_EVALUATION_CONTROL_WORK_LIMIT
            || (observed_owner_fault == 5 &&
            protocol == WL_EVALUATION_CONTROL_CANCELLED))
            ++observed_owner_financial_stops;
        return;
    }
    if (observed_owner_fault >= 5 || observed_owner_cut >= 10) return;
    uint64_t id =
        wl_evaluation_control_active_attempt_id(observed_owner_control);
    wl_columnar_eval_serial_framed_attempt_t *ctx = NULL;
    if (session->cleanup_active && observed_owner_cut == 6) {
        wl_columnar_eval_serial_framed_view_t view;
        if (wl_columnar_eval_stack_framed_inspect(session->cleanup_active,
            session,
            &view) || !view.prepared_unary_present || !view.capture_only
            || !view.private_bindings ||
            !((const wl_columnar_eval_private_bindings_t *)view.private_bindings)
            ->dynamic_entries)
            return;
        CHECK(wl_columnar_eval_stack_framed_context(session->cleanup_active,
            (wl_col_session_t *)session, &ctx) == EBUSY);
        observed_owner_key = view.cleanup_receipt_key;
        observed_owner_plan = view.plan;
        observed_owner_bindings = view.private_bindings;
        observed_owner_capture_out = (col_rel_t **)view.capture_out;
        observed_owner_batch_fallback =
            view.controlled_materialized_batch_fallback;
    } else if (session->cleanup_active) {
        if (wl_columnar_eval_stack_framed_context(session->cleanup_active,
            (wl_col_session_t *)session, &ctx) || !ctx->capture_only
            || !ctx->private_bindings ||
            !ctx->private_bindings->dynamic_entries)
            return;
        observed_owner_key = ctx->cleanup_receipt_key;
        observed_owner_plan = ctx->plan;
        observed_owner_bindings = ctx->private_bindings;
        observed_owner_capture_out = ctx->capture_out;
        observed_owner_batch_fallback =
            ctx->controlled_materialized_batch_fallback;
        for (unsigned i = 0; i < WL_COLUMNAR_EVAL_STACK_CLEANUP_MAX_FRAMES; ++i)
            if (session->cleanup_receipts[i].key.receipt_id ==
                observed_owner_key.receipt_id
                && session->cleanup_receipts[i].state !=
                WL_COLUMNAR_EVAL_CLEANUP_RECEIPT_FREE)
                observed_owner_receipt_index = i;
    }
    if (observed_owner_cut == 4 || observed_owner_cut == 5) {
        if (session->cleanup_active || session->cleanup_pending
            || !observed_owner_key.receipt_id) return;
        const wl_columnar_eval_cleanup_receipt_t *receipt =
            &session->cleanup_receipts[observed_owner_receipt_index];
        if (observed_owner_cut == 4
            ? receipt->state != WL_COLUMNAR_EVAL_CLEANUP_RECEIPT_FREED
            : action != WL_COLUMNAR_EVAL_SERIAL_FRAMED_RECEIPT_ACK
            || receipt->state != WL_COLUMNAR_EVAL_CLEANUP_RECEIPT_FREE)
            return;
    } else if (observed_owner_cut != 6) {
        if (!ctx) return;
        if (observed_owner_cut == 7) {
            if (!ctx->child_bound ||
                ctx->child.source.identity != &ctx->child.source
                || ctx->child.source.phase !=
                WL_COLUMNAR_RELATION_SCALAR_SOURCE_ENDING
                || ctx->child.source.end_cursor != 1) return;
        } else if (observed_owner_cut == 8 || observed_owner_cut == 9) {
            if (!ctx->child_bound) return;
            wl_columnar_filter_context_t *filter = NULL;
            if (wl_columnar_eval_stack_filter_context_owned(
                    session->cleanup_active,
                    &filter, &ctx->child)) return;
            const wl_columnar_relation_scalar_source_t *source =
                observed_owner_cut == 8
                ? &filter->source : &filter->join_right;
            if (filter->stage !=
                (observed_owner_cut == 8 ? WL_COLUMNAR_FILTER_STAGE_SOURCE
                : WL_COLUMNAR_FILTER_STAGE_JOIN_RIGHT_SOURCE)
                || !(observed_owner_cut ==
                8 ? filter->source_initialized : filter->join_right_initialized)
                || source->phase != WL_COLUMNAR_RELATION_SCALAR_SOURCE_ENDING
                || source->end_cursor != 1) return;
        } else if (observed_owner_cut == 2) {
            if (ctx->phase != WL_COLUMNAR_EVAL_SERIAL_FRAMED_LOOKUP ||
                ctx->child_bound)
                return;
        } else if (observed_owner_cut == 3) {
            if (ctx->phase != WL_COLUMNAR_EVAL_SERIAL_FRAMED_PENDING
                || !ctx->child_bound) return;
        } else if (ctx->phase != WL_COLUMNAR_EVAL_SERIAL_FRAMED_CHILD
            || !ctx->child_bound
            || ctx->child.phase != (observed_owner_cut == 0
                ? WL_COLUMNAR_EVAL_PLAN_NUMERIC_COMPOSE_PREFLIGHT
                : WL_COLUMNAR_EVAL_PLAN_NUMERIC_COMPOSE_UNARY_CHILD)) return;
    }
    observed_owner_seen = true;
    if (!observed_owner_fault) return;
    CHECK(id &&
        (ctx ? ctx->attempt_id : observed_owner_key.operation_attempt_id) ==
        id);
    wl_evaluation_control_attempt_finish_result_t ended =
        wl_evaluation_control_finish_attempt(observed_owner_control,
            observed_owner_session->operation_admission, id, 0, 0);
    CHECK(!ended.protocol && ended.report_valid && !ended.report.result);
    observed_owner_frozen = ended.report;
    if (observed_owner_fault == 2) {
        CHECK(!wl_evaluation_control_begin(observed_owner_control,
            observed_owner_session->operation_admission));
        observed_owner_successor =
            wl_evaluation_control_active_attempt_id(observed_owner_control);
        CHECK(observed_owner_successor && observed_owner_successor != id);
    }
}

static void
observed_source_begin_claim(wl_evaluation_control_t *control,
    wl_columnar_source_access_gate_t *gate, bool acquired)
{
    if (observed_owner_seen || !acquired ||
        control != observed_owner_control) return;
    wl_col_session_t *session = (wl_col_session_t *)observed_owner_session;
    if (!session || !session->cleanup_active) return;
    wl_columnar_eval_serial_framed_attempt_t *ctx = NULL;
    if (wl_columnar_eval_stack_framed_context(session->cleanup_active, session,
        &ctx)
        || !ctx->capture_only || !ctx->private_bindings ||
        !ctx->child_bound) return;
    if (observed_owner_cut < 12 && !ctx->child.source_initialized) return;
    wl_columnar_relation_scalar_source_t *source = &ctx->child.source;
    if (observed_owner_cut >= 12) {
        wl_columnar_filter_context_t *filter = NULL;
        if (wl_columnar_eval_stack_filter_context_owned(session->cleanup_active,
            &filter, &ctx->child)) return;
        if (!(observed_owner_cut ==
            12 ? filter->source_initialized :
            filter->join_right_initialized)) return;
        source = observed_owner_cut ==
            12 ? &filter->source : &filter->join_right;
    }
    if (source->identity != source || !source->descriptor) return;
    const wl_columnar_source_access_reader_t *reader = observed_owner_cut == 10
        ? &source->descriptor_reader : &source->owner_reader;
    if (source->phase !=
        (observed_owner_cut == 10 ? WL_COLUMNAR_RELATION_SCALAR_SOURCE_INERT
        : WL_COLUMNAR_RELATION_SCALAR_SOURCE_DESCRIPTOR)
        || reader->identity != (uintptr_t)reader ||
        reader->owner != gate) return;
    observed_owner_seen = true; observed_begin_record = source;
    observed_owner_key = ctx->cleanup_receipt_key;
    observed_owner_plan = ctx->plan;
    observed_owner_bindings = ctx->private_bindings;
    observed_owner_capture_out = ctx->capture_out;
    observed_owner_batch_fallback = ctx->controlled_materialized_batch_fallback;
    if (!observed_owner_fault) return;
    uint64_t id = wl_evaluation_control_active_attempt_id(control);
    CHECK(id && id == ctx->attempt_id);
    wl_evaluation_control_attempt_finish_result_t ended =
        wl_evaluation_control_finish_attempt(control,
            observed_owner_session->operation_admission, id, 0, 0);
    CHECK(!ended.protocol && ended.report_valid && !ended.report.result);
    observed_owner_frozen = ended.report;
    if (observed_owner_fault == 2) {
        CHECK(!wl_evaluation_control_begin(control,
            observed_owner_session->operation_admission));
        observed_owner_successor =
            wl_evaluation_control_active_attempt_id(control);
        CHECK(observed_owner_successor && observed_owner_successor != id);
    }
}

static void
observed_source_footer(const wl_columnar_relation_scalar_source_t *source,
    wl_evaluation_control_t *funding, uint64_t id, unsigned point)
{
    if (observed_owner_seen || observed_owner_fault < 5 || point != 1
        || source->phase != WL_COLUMNAR_RELATION_SCALAR_SOURCE_DRAINED) return;
    wl_col_session_t *session = (wl_col_session_t *)observed_owner_session;
    if (!session || !session->cleanup_active) return;
    wl_columnar_eval_serial_framed_attempt_t *ctx = NULL;
    if (wl_columnar_eval_stack_framed_context(session->cleanup_active, session,
        &ctx)
        || !ctx->capture_only || !ctx->private_bindings ||
        !ctx->child_bound) return;
    if (observed_owner_cut == 7) {
        if (source != &ctx->child.source) return;
    } else {
        wl_columnar_filter_context_t *filter = NULL;
        if (wl_columnar_eval_stack_filter_context_owned(session->cleanup_active,
            &filter, &ctx->child)
            || source !=
            (observed_owner_cut ==
            8 ? &filter->source : &filter->join_right)) return;
    }
    CHECK(funding != observed_owner_control && id);
    observed_owner_seen = true;
    if (observed_owner_fault ==
        5) wl_evaluation_control_request_cancel(funding);
    else {
        uint64_t consumed = 0;
        CHECK(!wl_evaluation_control_test_active_consumed(funding, id,
            &consumed));
        CHECK(wl_evaluation_control_charge_attempt(funding, id,
            UINT64_MAX - consumed)
            == WL_EVALUATION_CONTROL_WORK_LIMIT);
    }
}

static int
observed_owner_complete(wl_session_t *session)
{
    for (unsigned turn = 0; turn < 100000; ++turn) {
        int rc = wl_session_step(session);
        if (rc != EAGAIN) return rc;
        observed_owner_negative_probes();
    }
    CHECK(false); return EIO;
}

static void
observed_owner_contents(wl_session_t *session, unsigned expected_mask)
{
    const col_rel_t *out = session_find_rel((wl_col_session_t *)session,
            "output");
    CHECK(out && out->ncols == 2);
    unsigned mask = 0;
    for (uint32_t r = 0; r < out->nrows; ++r) {
        unsigned bit = observed_owner_edge(out->columns[0][r],
                out->columns[1][r]);
        CHECK(bit && !(mask & bit)); mask |= bit;
    }
    CHECK(mask == expected_mask &&
        out->nrows == (expected_mask == 1 ? 1u : 6u));
}

static void
test_observed_owner_recovery_range(unsigned first, unsigned last,
    unsigned faults)
{
    for (unsigned cut = first; cut < last; ++cut)
        for (unsigned fault = 0; fault < faults; ++fault) {
            /* After ACK this owner consumes its journal without another host. */
            if (cut == 5 && fault == 4) continue;
            wirelog_error_t error;
            wirelog_program_t *program = wirelog_parse_string(
                ".decl input(x:int64,y:int64)\n.decl output(x:int64,y:int64)\n"
                "output(x,y):-input(x,y).\n"
                "output(x,z):-output(x,y),input(y,z).\n", &error);
            wl_plan_t *plan = NULL;
            CHECK(program && !wl_plan_from_program(program, &plan));
            CHECK(!wl_evaluation_control_create(UINT64_C(1000000000),
                &observed_owner_control));
            wl_session_options_t options; wl_session_options_init(&options);
            options.evaluation_control = observed_owner_control;
            CHECK(!wl_session_create_with_options(wl_backend_columnar(), plan,
                1,
                &options, &observed_owner_session));
            wl_col_session_t *col = (wl_col_session_t *)observed_owner_session;
            wl_columnar_memory_governor_ref_t *governor = col->memory_governor;
            wl_columnar_memory_governor_ref_retain(governor);
            observed_owner_events = observed_owner_mask = 0;
            observed_owner_seen = false;
            wl_session_set_delta_cb(observed_owner_session,
                observed_owner_capture, NULL);
            const int64_t initial[] = {1, 2}, added[] = {2, 3, 3, 4};
            CHECK(!wl_session_insert(observed_owner_session, "input", initial,
                1, 2)
                && !observed_owner_complete(observed_owner_session));
            observed_owner_contents(observed_owner_session, 1);
            CHECK(observed_owner_events == 1 && observed_owner_mask == 1);
            CHECK(!wl_session_insert(observed_owner_session, "input", added, 2,
                2));
            observed_owner_cut = cut; observed_owner_fault = fault;
            observed_owner_seen = false; observed_owner_successor = 0;
            memset(&observed_owner_key, 0, sizeof(observed_owner_key));
            observed_owner_receipt_index = 0;
            observed_owner_refused = false;
            observed_begin_record = NULL; observed_begin_retained = false;
            observed_owner_peer_probed = observed_owner_wrong_key_probed =
                false;
            observed_owner_financial_stops = 0;
            wl_columnar_session_test_framed_grant_limit =
                observed_owner_host_limit;
            wl_columnar_session_test_metadata_limit =
                observed_owner_metadata_limit;
            wl_columnar_session_test_metadata_finished =
                observed_owner_metadata_finished;
            wl_columnar_session_test_framed_grant_finished =
                observed_owner_checkpoint;
            wl_columnar_relation_test_scalar_end_checkpoint = fault >=
                5 ? observed_source_footer : NULL;
            wl_columnar_relation_test_after_reader_cas = cut >=
                10 ? observed_source_begin_claim : NULL;
            int rc = observed_owner_complete(observed_owner_session);
            wl_columnar_session_test_framed_grant_finished = NULL;
            wl_columnar_relation_test_scalar_end_checkpoint = NULL;
            wl_columnar_relation_test_after_reader_cas = NULL;
            wl_columnar_session_test_framed_grant_limit = NULL;
            wl_columnar_session_test_metadata_limit = NULL;
            wl_columnar_session_test_metadata_finished = NULL;
            if (fault == 3 || fault == 4) {
                if (!observed_owner_refused ||
                    observed_owner_financial_stops != 1)
                    fprintf(stderr,
                        "funding cut=%u fault=%u refused=%u stops=%u rc=%d\n",
                        cut, fault, observed_owner_refused,
                        observed_owner_financial_stops, rc);
                CHECK(observed_owner_refused &&
                    observed_owner_financial_stops == 1);
            }
            if (fault >= 5) CHECK(observed_owner_financial_stops == 1);
            bool ended_original = fault && fault < 5;
            if (!observed_owner_seen || rc != (ended_original ? EINVAL : 0))
                fprintf(stderr,
                    "observed owner cut=%u fault=%u seen=%u rc=%d\n",
                    cut, fault, observed_owner_seen, rc);
            CHECK(observed_owner_seen && rc == (ended_original ? EINVAL : 0));
            CHECK(!col->cleanup_active && !col->cleanup_pending &&
                !col->cleanup_reserved_bytes);
            if (ended_original) {
                if (cut >= 10) CHECK(observed_begin_retained);
                CHECK(observed_owner_peer_probed &&
                    observed_owner_wrong_key_probed);
                CHECK(observed_owner_events == 1 && observed_owner_mask == 1);
                observed_owner_contents(observed_owner_session, 1);
                wl_evaluation_control_report_t report;
                CHECK(!wl_evaluation_control_report(observed_owner_control,
                    &report)
                    && report.attempt_id == observed_owner_frozen.attempt_id
                    && report.limit == observed_owner_frozen.limit
                    && report.consumed == observed_owner_frozen.consumed
                    && report.stop_reason == observed_owner_frozen.stop_reason
                    && report.execution_status ==
                    observed_owner_frozen.execution_status
                    && report.cleanup_status ==
                    observed_owner_frozen.cleanup_status
                    && report.result == observed_owner_frozen.result);
                if (observed_owner_successor) {
                    uint64_t used = UINT64_MAX;
                    CHECK(!wl_evaluation_control_test_active_consumed(
                            observed_owner_control,
                            observed_owner_successor, &used) && !used);
                    wl_evaluation_control_attempt_finish_result_t ended =
                        wl_evaluation_control_finish_attempt(
                        observed_owner_control,
                        observed_owner_session->operation_admission,
                        observed_owner_successor, 0, 0);
                    CHECK(!ended.protocol && ended.report_valid &&
                        !ended.report.consumed);
                }
                observed_owner_seen = false;
                CHECK(!wl_evaluation_control_reset(observed_owner_control)
                    && !observed_owner_complete(observed_owner_session));
            }
            observed_owner_contents(observed_owner_session, 63);
            CHECK(observed_owner_events == 6 && observed_owner_mask == 63
                && !observed_owner_complete(observed_owner_session)
                && observed_owner_events == 6);
            CHECK(!wl_session_try_destroy(&observed_owner_session) &&
                !observed_owner_session);
            wl_evaluation_control_release(observed_owner_control);
            observed_owner_control = NULL;
            wl_plan_free(plan); wirelog_program_free(program);
            CHECK(!wl_columnar_memory_reserved(
                    wl_columnar_memory_governor_ref_get(governor)));
            wl_columnar_memory_governor_ref_release(governor);
        }
}

static void
test_observed_owner_recovery(void)
{
    test_observed_owner_recovery_range(0, 7, 5);
}

int
main(int argc, char **argv)
{
    if (argc == 2 && !strcmp(argv[1], "--observer-error-metadata")) {
        CHECK(!unsetenv("WIRELOG_JOIN_BATCH_BYTES"));
        CHECK(!unsetenv("WIRELOG_JOIN_BATCH_STRICT"));
        test_observer_error_metadata(); return 0;
    }
    if (argc == 2 && !strcmp(argv[1], "--recursive-transaction-stops")) {
        test_controlled_recursive_transaction_stops(); return 0;
    }
    if (argc == 2 && !strcmp(argv[1], "--frontier-original-stops")) {
        test_controlled_recursive_frontier_stops(); return 0;
    }
    if (argc == 2 && !strcmp(argv[1], "--frontier-main-stops")) {
        test_controlled_recursive_frontier_main_stops(); return 0;
    }
    if (argc == 2 && !strcmp(argv[1], "--committed-observer-main-stops")) {
        test_controlled_committed_observer_main_stops(); return 0;
    }
    if (argc == 2 && !strcmp(argv[1], "--diff-main-stops")) {
        test_controlled_persistent_diff_main_stops(); return 0;
    }
    if (argc == 2 && !strcmp(argv[1], "--merge-ack-main-stops")) {
        test_controlled_recursive_merge_ack_main_stops();
        test_controlled_recursive_merge_ack_abort_refusal(); return 0;
    }
    if (argc == 2 && !strcmp(argv[1], "--recursive-post-finish-metadata")) {
        test_controlled_recursive_post_finish_metadata();
        test_controlled_recursive_step_general_join_chain(); return 0;
    }
    test_controlled_recursive_post_finish_metadata();
    if (argc == 2 && !strcmp(argv[1], "--recursive-watchdog-policy")) {
        test_controlled_recursive_watchdog_policy(); return 0;
    }
    if (argc == 2 && !strcmp(argv[1], "--recursive-successor-work")) {
        controlled_recursive_watchdog_report = true;
        test_controlled_recursive_watchdog_policy();
        test_controlled_recursive_step_after_public_edge_append();
        test_controlled_recursive_successor_work_boundaries();
        return 0;
    }
    test_controlled_recursive_watchdog_policy();
    if (argc == 2 && !strcmp(argv[1], "--recursive-single-join-work")) {
        controlled_recursive_watchdog_report = true;
        test_controlled_recursive_step_publication_and_stops(); return 0;
    }
    if (argc == 2 && !strcmp(argv[1], "--recursive-two-join-work")) {
        controlled_recursive_watchdog_report = true;
        test_controlled_recursive_two_join_step(); return 0;
    }
    if (argc == 2 && !strcmp(argv[1], "--staging-native-recovery")) {
        test_staging_native_pending_admission();
        staging_close_allow_retry = true;
        for (unsigned kind = 1; kind <= 2; ++kind)
            for (unsigned ready = 0; ready < 2; ++ready) {
                staging_close_fault_kind = kind;
                staging_close_fault_ready = ready != 0;
                test_staging_native_pending_admission();
            }
        return 0;
    }
    if (argc == 2 && !strcmp(argv[1], "--observed-source-begin-recovery")) {
        test_observed_owner_recovery_range(10, 14, 3); return 0;
    }
    if (argc == 2 && !strcmp(argv[1], "--observed-source-end-recovery")) {
        test_observed_owner_recovery_range(7, 10, 7); return 0;
    }
    if (argc == 2 && !strcmp(argv[1], "--observed-owner-recovery")) {
        test_observed_owner_recovery(); return 0;
    }
    if (argc == 2 && !strcmp(argv[1], "--metadata-contract")) {
        test_metadata_backend_contract(); return 0;
    }
    if (argc == 2 && !strcmp(argv[1], "--completion-contract")) {
        test_completion_backend_contract();
        return 0;
    }
    if (argc != 1) return 2;

    test_program_append_bounds();
    /* Issue #2262: session.c reads WIRELOG_JOIN_BATCH_BYTES and _STRICT when
     * a session is created, and controlled STEP refuses strict mode and the
     * batch-configured shapes other than the one in SEMANTICS.md (#1821).
     * The tests here that exercise the knob set the session fields directly,
     * so clear the inherited environment before any session or child
     * process exists. */
    CHECK(!unsetenv("WIRELOG_JOIN_BATCH_BYTES"));
    CHECK(!unsetenv("WIRELOG_JOIN_BATCH_STRICT"));
    test_entry_bound_automatic_turnover();
    test_entry_automatic_prepared_funding(0);
    test_entry_automatic_prepared_funding(15);
    test_entry_automatic_prepared_funding(31);
    test_entry_automatic_first_cause_turnover();
    test_entry_automatic_begin_failure_turnover();
    test_retirement_retained_work_native_owner();
    test_staging_native_pending_admission();
    test_session_retirement_initialization_stops();
    test_framed_lftj_retirement_funding();
    test_framed_actual_prepared_exclusion();
    test_framed_copied_observations();
    test_framed_observation_native_and_turnover();
    test_framed_status_real_retirement();
    test_entry_streaming_requires_session_authorization();
    test_recursive_reachability_plan_manifest();
    test_recursive_two_join_plan_manifest();
    test_controlled_recursive_two_join_step();
    test_controlled_recursive_two_join_successor_stop();
    test_controlled_recursive_step_publication_and_stops();
    test_controlled_recursive_step_after_public_edge_append();
    test_controlled_recursive_successor_work_boundaries();
    test_controlled_recursive_successor_stop_preserves_published_path();
    test_controlled_recursive_snapshot_rejects_prelease_mutation();
    test_controlled_recursive_step_requires_edge_before_attempt();
    test_controlled_recursive_step_general_join_chain();
    test_controlled_session_step_resume();
    test_controlled_recursive_transaction();
    test_controlled_recursive_frontiers();
    test_controlled_recursive_frontier_stops();
    test_controlled_recursive_frontier_main_stops();
    test_controlled_recursive_union_heads();
    test_recursive_union_workers();
    test_controlled_recursive_transaction_successors();
    test_controlled_recursive_transaction_stops();
    test_controlled_recursive_transaction_shapes();
    test_controlled_recursive_transaction_refusals();
    test_controlled_recursive_transaction_nonlinear_view();
    test_controlled_observed_multi();
    test_controlled_persistent_join();
    test_controlled_append_successors();
    test_controlled_frontier_map_failures();
    test_controlled_persistent_stops();
    test_controlled_persistent_refusals();
    test_controlled_incremental_consolidate_step();
    test_controlled_observed_wide_public();
    test_controlled_observed_transaction_budget();
    test_controlled_observed_missing_private_head();
    test_controlled_observed_step();
    test_observer_error_metadata();
    test_scalar_retirement_receipt();
    test_controlled_observed_filter_successors();
    test_controlled_observed_filter_stops();
    test_controlled_observed_preflight_rejections();
    test_controlled_observed_large_output();
    test_controlled_observed_admission_work();
    test_controlled_session_join_step();
    test_controlled_join_setup_exact_retry();
    test_framed_join_setup_bindings_need_capture();
    test_framed_join_setup_static_capture();
    test_controlled_step_preflight_byte_cursor();
    test_controlled_step_preflight_work_limit_boundary();
    test_controlled_step_scheduler_empty_strata();
    test_controlled_batch_join_filter_map_step();
    test_controlled_batch_delta_selectors();
    test_controlled_batch_child_domain_rejection();
    test_controlled_session_step_prefix_resume();
    test_controlled_session_step_destroy_refusal();
#if !defined(_WIN32)
    test_controlled_session_step_void_destroy_precondition();
#endif
    test_controlled_session_snapshot_publication();
    test_controlled_snapshot_preparation();
    test_controlled_session_admission_matrix();
    test_entry_active_owner_without_root();
    test_entry_shapes(); test_entry_generated_operators();
    test_entry_generated_right_filter_large();
    test_entry_generated_join_abort_cleanup_retry();
    test_entry_generated_right_filter_collisions_and_stop();
    test_entry_generated_right_filter_product_work_boundary();
    test_entry_receipts(); test_entry_abort_and_unsupported_abort();
    test_entry_abort_publication_cutoff();
    test_entry_receipt_only_continuation();
    test_entry_receipt_pool_position(0);
    test_entry_receipt_pool_position(15);
    test_entry_receipt_pool_position(31);
    test_generic_receipt_pending32(0);
    test_generic_receipt_pending32(15);
    test_generic_receipt_pending32(31);
    test_generic_receipt_entry_rejections();
    test_generic_receipt_mixed_unlink();
    test_generic_receipt_crossframe_continuation();
    test_cleanup_receipt_transfer_retry();
    test_entry_bootstrap_failures();
    test_entry_refuses_join_batch_knob();
    test_entry_retained_publication(); test_entry_reverse();
    test_entry_authority(); test_entry_generated_lftj();
    test_entry_generated_lftj_output_policy();
    test_entry_generated_lftj_float_nonleading_duplicate_keys();
    test_entry_generated_lftj_bounded_source_resolution();
    test_entry_generated_lftj_empty_sources();
    test_entry_generated_lftj_duplicate_names_rejected();
    test_entry_generated_lftj_invalid_source_rows_rejected();
    test_entry_generated_lftj_widest_output_row();
    test_entry_generated_lftj_writer_end_retry();
    test_entry_generated_lftj_successful_writer_end_retry();
    test_entry_generated_lftj_resumable_reader_acquire();
    test_entry_generated_lftj_partial_reader_acquire_abort();
    test_entry_generated_lftj_abort_cleanup_retry();
    test_entry_generated_lftj_stops_inside_child();
    test_entry_generated_lftj_allocation_precharge();
    test_entry_generated_filter_work_boundary();

    test_operator_finish_excludes_real_framed_child();
    test_shapes(); test_generated_union();
    test_generated_abort_scan_captures(); test_abort_scan_framed_error_order();
    test_refusal_and_identity();
    test_failures(); test_retained_and_consume_refusal();
    test_growth_quota_and_retry(); test_bootstrap_limits();
    test_cleanup_receipt_attempt_identity();
    test_publication_shapes(); test_publication_reverse();
    test_publication_failures();
    test_cleanup_receipt_generation_overflow();
    puts("evaluation_serial: real result bridge, publication and drain passed");
    return 0;
}
