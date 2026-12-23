/* Real session wrappers over compiler-selected LFTJ. */
#ifndef _WIN32
#define _DEFAULT_SOURCE 1
#endif
#include "../wirelog/columnar/internal.h"
#include "../wirelog/columnar/join_batch.h"
#include "../wirelog/util/log.h"
#include "../wirelog/exec_plan_gen.h"
#include "../wirelog/session.h"
#include "../wirelog/session_options.h"
#include "../wirelog/wirelog.h"
#include "controlled_step_observation.h"
#include <errno.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <stdarg.h>

extern void (*wl_columnar_session_test_before_fresh_shape)(wl_col_session_t *);
extern void (*wl_columnar_session_test_source_tail)(const wl_col_session_t *,
    const wl_session_source_finance_t *);

#define CHECK(x) do { if (!(x)) { fprintf(stderr, "%s:%d: %s\n", \
                                      __FILE__, __LINE__, #x); abort(); \
                      } } while (0)

static int
finish_step(wl_session_t *s)
{
    if (!s->evaluation_control) return wl_session_step(s);
    wl_evaluation_control_t *control = s->evaluation_control;
    wl_test_completed_step_t ended = {0};
    uint64_t attempt = 0;
    wl_evaluation_control_report_t initial;
    int initial_report = wl_evaluation_control_report(s->evaluation_control,
            &initial);
    CHECK(!initial_report || initial_report == ENOENT);
    uint64_t completed_before = initial_report ? 0 : initial.attempt_id;
    for (unsigned i = 0; i < 1000000; ++i) {
        int rc = wl_session_step(s);
        if (ended.selected) {
            wl_evaluation_control_report_t report;
            CHECK(!wl_evaluation_control_report(control, &report)
                && wl_test_completed_step_unchanged(&ended,
                s->evaluation_control == control,
                wl_evaluation_control_active_attempt_id(control), &report));
        }
        if (rc != EAGAIN) return rc;
        uint64_t active = wl_evaluation_control_active_attempt_id(
            s->evaluation_control);
        if (!active) {
            if (attempt && wl_test_completed_step_observe(s, control,
                active, attempt, &ended)) continue;
            /* Genuine role initialization and post-FINISH metadata can own
             * continuation without an Original generation. */
            wl_controlled_step_state_t state =
                s->backend->session_controlled_step_state(s);
            if (state != WL_CONTROLLED_STEP_NATIVE_ERROR_CLEANUP_PENDING) {
                uint64_t binding[10];
                CHECK(!attempt && state == WL_CONTROLLED_STEP_PENDING
                    && !wl_columnar_session_test_metadata_bind_view(
                        COL_SESSION(s), binding)
                    && binding[0] == 2 && binding[1] == 4
                    && !binding[2] && !binding[3] && !binding[4]
                    && !binding[5] && !binding[6] && !binding[7]);
                wl_evaluation_control_report_t report;
                int observed = wl_evaluation_control_report(
                    s->evaluation_control, &report);
                CHECK((observed == ENOENT && !completed_before)
                    || (!observed && report.attempt_id == completed_before));
            }
            if (attempt) {
                wl_evaluation_control_report_t report;
                CHECK(!wl_evaluation_control_report(s->evaluation_control,
                    &report) && report.attempt_id == attempt);
            }
            continue;
        }
        CHECK(!ended.selected && (!attempt || attempt == active));
        attempt = active;
    }
    CHECK(false);
    return EIO;
}

static void
test_generic_begin_prefix(void)
{
    const char *text = ".decl a(x:int64)\n.decl b(x:int64)\n"
        ".decl c(x:int64)\n.decl output(x:int64)\n"
        "output(x) :- a(x), b(x), c(x).\n";
    wirelog_error_t error;
    wirelog_program_t *program = wirelog_parse_string(text, &error);
    wl_plan_t *plan = NULL;
    CHECK(program && !wl_plan_from_program(program, &plan));
    CHECK(plan->stratum_count == 1 && plan->strata[0].relation_count == 1);
    const wl_plan_op_t *op = &plan->strata[0].relations[0].ops[0];
    CHECK(op->op == WL_PLAN_OP_LFTJ);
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
    options.memory_governor = governor;
    wl_session_t *session = NULL;
    CHECK(!wl_session_create_with_options(wl_backend_columnar(), plan, 1,
        &options, &session));
    const int64_t value = 7;
    const char *names[] = {"a", "b", "c"};
    for (unsigned i = 0; i < 3; ++i)
        CHECK(!wl_session_insert(session, names[i], &value, 1, 1));
    wl_col_session_t *s = COL_SESSION(session);
    uint64_t baseline = wl_columnar_memory_reserved(
        wl_columnar_memory_governor_ref_get(governor));
    for (unsigned variant = 0; variant < 4; ++variant) {
        wl_columnar_eval_stack_cleanup_frame_t *frame = NULL;
        CHECK(!wl_columnar_eval_stack_cleanup_begin(s, &frame));
        CHECK(frame && s->cleanup_active_count == 1
            && !s->cleanup_pending_count);
        wl_evaluation_control_t *control = NULL;
        int owner = 0;
        uint64_t limit = variant ? 256 : 255;
        CHECK(!wl_evaluation_control_create(limit, &control)
            && !wl_evaluation_control_attach(control, &owner)
            && !wl_evaluation_control_begin(control, &owner));
        uint64_t id = wl_evaluation_control_active_attempt_id(control);
        CHECK(id);
        wl_columnar_lftj_attempt_t child;
        unsigned char before[sizeof(child)];
        memset(&child, 0xa5, sizeof(child));
        memcpy(before, &child, sizeof(child));
        if (variant == 2) wl_evaluation_control_request_cancel(control);
        wl_plan_op_t invalid = *op;
        invalid.op = WL_PLAN_OP_VARIABLE;
        int rc = wl_columnar_ops_lftj_attempt_begin(&child,
                variant == 3 ? &invalid : op, frame, s, control, id, NULL);
        int expected = variant == 0 ? WL_EVALUATION_CONTROL_WORK_LIMIT
            : variant == 2 ? WL_EVALUATION_CONTROL_CANCELLED
            : variant == 3 ? EINVAL : 0;
        CHECK(rc == expected);
        if (rc) CHECK(!memcmp(&child, before, sizeof(child)));
        else {
            CHECK(child.identity == &child && child.metadata == op->opaque_data
                && child.frame == frame && !child.numeric_owner
                && child.session == s && child.registry == s->rels
                && child.registry_count == s->nrels && !child.private_bindings
                && child.control == control && child.attempt_id == id
                && child.phase == WL_COLUMNAR_LFTJ_ATTEMPT_RESOLVE);
            CHECK(!child.cleanup_cursor && !child.cleanup_input_stage
                && !child.semantic_result && !child.inputs && !child.input_count
                && !child.cursor && !child.total_columns && !child.row_bytes
                && !child.scratch_size_cursor && !child.scratch_size_initialized
                && !child.raw_preflight_scratch_bytes
                && !child.raw_preflight_initialized
                && !child.allocation_work_total &&
                !child.allocation_work_charged
                && !child.output_types && !child.row && !child.scratch_bytes
                && !child.output_rows && !child.output_written
                && !child.scratch_reserved && !child.scratch_committed
                && !child.output_pass && !child.output && !child.writer_active
                && !child.output_owned && !child.registered);
            for (unsigned i = 0; i < WL_LFTJ_MAX_K; ++i)
                CHECK(!child.binary_offset[i]);
            CHECK(child.scratch_reservation.identity ==
                &child.scratch_reservation
                && !child.scratch_reservation.governor
                && !child.scratch_reservation.bytes
                && !atomic_load_explicit(&child.scratch_reservation.owner_bits,
                memory_order_relaxed)
                && atomic_load_explicit(&child.scratch_reservation.state,
                memory_order_relaxed) == WL_COLUMNAR_MEMORY_RESERVATION_EMPTY);
            CHECK(child.thread_valid && !child.busy
                && !child.writer_drain.identity
                && !child.retirement_initializer.identity
                && !child.retirement_initializer.parent
                && !child.retirement_initializer.retirement
                && !child.retirement_initializer.relation
                && !child.retirement_initializer.thread_valid
                && !child.retirement_initializer.busy
                && !child.retirement_initializer.zero_offset
                && !child.retirement_initializer.token_index
                && child.retirement_initializer.phase
                == WL_COLUMNAR_RELATION_SCALAR_INIT_INERT
                && !child.retirement_started && !child.retirement_committed
                && !child.retirement_drained);
#if defined(WL_HAVE_C11_THREADS)
            CHECK(thrd_equal(child.owner_thread, thrd_current()));
#elif defined(_WIN32) || defined(_WIN64)
            CHECK(child.owner_thread == GetCurrentThreadId());
#else
            CHECK(pthread_equal(child.owner_thread, pthread_self()));
#endif
            /* The historic retirement was never initialized or inspected. */
            CHECK(!memcmp(&child.retirement,
                before + offsetof(wl_columnar_lftj_attempt_t, retirement),
                sizeof(child.retirement)));
        }
        int stopped = variant == 0 ? WL_EVALUATION_CONTROL_WORK_LIMIT
            : variant == 2 ? WL_EVALUATION_CONTROL_CANCELLED : 0;
        CHECK(wl_evaluation_control_finish(control, &owner, 0, 0) == stopped);
        wl_evaluation_control_report_t report, after;
        CHECK(!wl_evaluation_control_report(control, &report)
            && report.attempt_id == id && report.limit == limit
            && report.consumed == (rc ? 0u : 256u)
            && !report.execution_status && !report.cleanup_status
            && report.result == stopped);
        if (!rc) {
            wl_evaluation_control_t *funding = NULL;
            int support_owner = 0;
            CHECK(!wl_evaluation_control_create(256, &funding)
                && !wl_evaluation_control_attach(funding, &support_owner)
                && !wl_evaluation_control_begin(funding, &support_owner));
            bool done = false;
            CHECK(!wl_columnar_ops_lftj_attempt_abort(&child, &done, funding,
                wl_evaluation_control_active_attempt_id(funding)) && done);
            CHECK(child.phase == WL_COLUMNAR_LFTJ_ATTEMPT_DONE
                && !child.inputs && !child.output && !child.scratch_reserved
                && !child.writer_active && !child.retirement_started);
            CHECK(!wl_evaluation_control_finish(funding, &support_owner, 0, 0)
                && !wl_evaluation_control_report(funding, &after)
                && after.consumed == 1 && !after.result);
            CHECK(!wl_evaluation_control_detach(funding, &support_owner));
            wl_evaluation_control_release(funding);
        }
        CHECK(!wl_columnar_eval_stack_cleanup_finish(&frame) && !frame
            && !s->cleanup_active_count && !s->cleanup_pending_count
            && !s->cleanup_reserved_bytes
            && wl_columnar_memory_reserved(
                wl_columnar_memory_governor_ref_get(governor)) == baseline);
        CHECK(!wl_evaluation_control_report(control, &after)
            && wl_test_completed_step_report_equal(&report, &after));
        CHECK(!wl_evaluation_control_detach(control, &owner));
        wl_evaluation_control_release(control);
    }
    CHECK(!wl_session_try_destroy(&session));
    wl_plan_free(plan);
    wirelog_program_free(program);
    CHECK(!wl_columnar_memory_reserved(
            wl_columnar_memory_governor_ref_get(governor)));
    wl_columnar_memory_governor_ref_release(governor);
}
static void
test_session_initial(void)
{
    const char *text = ".decl a(x:int64)\n.decl b(x:int64)\n"
        ".decl c(x:int64)\n.decl output(x:int64)\n"
        "output(x) :- a(x), b(x), c(x).\n";
    wirelog_error_t error;
    wirelog_program_t *program = wirelog_parse_string(text, &error);
    wl_plan_t *plan = NULL;
    CHECK(program && !wl_plan_from_program(program, &plan));
    CHECK(plan->stratum_count == 1 && plan->strata[0].relation_count == 1);
    const wl_plan_relation_t *head = &plan->strata[0].relations[0];
    CHECK(head->ops[0].op == WL_PLAN_OP_LFTJ);
    wl_evaluation_control_t *control = NULL;
    CHECK(!wl_evaluation_control_create(0, &control));
    wl_session_options_t options;
    wl_session_options_init(&options);
    options.evaluation_control = control;
    wl_session_t *session = NULL;
    CHECK(!wl_session_create_with_options(wl_backend_columnar(), plan, 1,
        &options, &session));
    const int64_t values[] = {3, 1, 2, 2};
    const char *names[] = {"a", "b", "c"};
    for (unsigned i = 0; i < 3; ++i)
        CHECK(!wl_session_insert(session, names[i], values, 4, 1));
    int rc = finish_step(session);
    if (rc) fprintf(stderr, "LFTJ initial session rc=%d\n", rc);
    CHECK(!rc);
    col_rel_t *out = session_find_rel((wl_col_session_t *)session, "output");
    CHECK(out && out->nrows == 3 && out->ncols == 1);
    CHECK(out->columns[0][0] == 1 && out->columns[0][1] == 2
        && out->columns[0][2] == 3);
    CHECK(!wl_session_try_destroy(&session));
    wl_evaluation_control_release(control);
    wl_plan_free(plan);
    wirelog_program_free(program);
}

typedef struct { int64_t cells[4]; int diff; } tuple_t;
typedef struct { tuple_t rows[128]; unsigned count; } capture_t;
typedef struct {
    wirelog_program_t *program;
    wl_plan_t *plan;
    wl_evaluation_control_t *control;
    wl_columnar_memory_governor_ref_t *governor;
    wl_session_t *session, *raw;
    int64_t data[3][4 * 25];
    unsigned widths[3], counts[3];
    bool floating;
    capture_t events;
} fixture_t;

typedef struct {
    col_rel_t *relation;
    col_relation_snapshot_t snapshot;
    int64_t values[4 * 25];
    col_delta_timestamp_t stamps[4];
    unsigned rows, width;
    bool timestamped;
} source_image_t;

static source_image_t
image(wl_session_t *s, unsigned source)
{
    char name[2] = {(char)('a' + source), 0};
    source_image_t out = {0};
    out.relation = session_find_rel((wl_col_session_t *)s, name);
    CHECK(out.relation && out.relation->nrows <= 4
        && out.relation->ncols <= 25);
    out.rows = out.relation->nrows; out.width = out.relation->ncols;
    out.timestamped = out.relation->timestamps != NULL;
    out.snapshot = wl_columnar_relation_snapshot(out.relation);
    for (unsigned r = 0; r < out.rows; ++r) {
        if (out.timestamped) out.stamps[r] = out.relation->timestamps[r];
        for (unsigned c = 0; c < out.width; ++c)
            out.values[r * out.width + c] = out.relation->columns[c][r];
    }
    return out;
}

static void
unchanged(wl_session_t *s, unsigned source, const source_image_t *before,
    bool exact)
{
    source_image_t after = image(s, source);
    CHECK(after.rows == before->rows && after.width == before->width
        && after.timestamped == before->timestamped);
    if (exact) CHECK(after.relation == before->relation
            && wl_columnar_relation_snapshot_equal(before->snapshot,
            after.snapshot));
    size_t cells = (size_t)after.rows * after.width;
    CHECK(cells <= sizeof(after.values) / sizeof(after.values[0]));
    CHECK(!memcmp(after.values, before->values,
        cells * sizeof(after.values[0])));
    for (unsigned r = 0; after.timestamped && r < after.rows; ++r) {
        const col_delta_timestamp_t *a = &after.stamps[r],
            *b = &before->stamps[r];
        CHECK(a->iteration == b->iteration && a->stratum == b->stratum
            && a->worker == b->worker && a->_reserved == b->_reserved
            && a->multiplicity == b->multiplicity);
    }
}

static void
on_delta(const char *name, const int64_t *row, uint32_t width, int diff,
    void *data)
{
    if (strcmp(name, "output")) return;
    capture_t *c = data;
    CHECK(width == 4 && c->count < 128);
    tuple_t *t = &c->rows[c->count++];
    memcpy(t->cells, row, sizeof(t->cells));
    t->diff = diff;
}

static void
on_tuple(const char *name, const int64_t *row, uint32_t width, void *data)
{
    on_delta(name, row, width, 1, data);
}

static int
compare_tuple(const void *a, const void *b)
{
    const tuple_t *x = a, *y = b;
    for (unsigned i = 0; i < 4; ++i)
        if (x->cells[i] != y->cells[i])
            return (x->cells[i] > y->cells[i]) - (x->cells[i] < y->cells[i]);
    return (x->diff > y->diff) - (x->diff < y->diff);
}

static void
equal(capture_t *a, capture_t *b)
{
    CHECK(a->count == b->count);
    qsort(a->rows, a->count, sizeof(*a->rows), compare_tuple);
    qsort(b->rows, b->count, sizeof(*b->rows), compare_tuple);
    for (unsigned i = 0; i < a->count; ++i)
        CHECK(!compare_tuple(&a->rows[i], &b->rows[i]));
}

static void
text_add(char *out, size_t capacity, size_t *used, const char *format, ...)
{
    va_list args;
    va_start(args, format);
    int n = vsnprintf(out + *used, capacity - *used, format, args);
    va_end(args);
    CHECK(n >= 0 && (size_t)n < capacity - *used);
    *used += (size_t)n;
}

static int64_t
key_bits(bool floating, unsigned key)
{
    if (!floating) return key;
    double value = key;
    int64_t bits;
    memcpy(&bits, &value, sizeof(bits));
    return bits;
}

static void
fixture_init_plan(fixture_t *f, bool wide, bool floating, bool observed,
    bool timestamps, bool empty, unsigned recursive)
{
    memset(f, 0, sizeof(*f));
    f->floating = floating;
    char text[8192] = {0}; size_t used = 0;
    for (unsigned s = 0; s < 3; ++s) {
        unsigned width = wide ? (s ? 24 : 25) : 2;
        f->widths[s] = width;
        f->counts[s] = empty && s == 1 ? 0 : 4;
        text_add(text, sizeof(text), &used, ".decl %c(", 'a' + s);
        for (unsigned col = 0; col < width; ++col) {
            bool key = col == (s ? 0 : width - 1);
            text_add(text, sizeof(text), &used, "%sp%u:%s",
                col ? "," : "", col, key && floating ? "float" : "int64");
        }
        text_add(text, sizeof(text), &used, ")\n");
        for (unsigned row = 0; row < f->counts[s]; ++row)
            for (unsigned col = 0; col < width; ++col) {
                static const unsigned keys[] = {3, 1, 2, 2};
                f->data[s][row * width + col] =
                    col == (s ? 0 : width - 1)
                    ? key_bits(floating, keys[row])
                    : (int64_t)(10 * (row + 1) + s + col);
            }
    }
    text_add(text, sizeof(text), &used,
        ".decl output(k:%s,v:int64,w:int64,z:int64)\n"
        "output(k,v,w,z) :- ", floating ? "float" : "int64");
    for (unsigned s = 0; s < 3; ++s) {
        text_add(text, sizeof(text), &used, "%s%c(", s ? ", " : "", 'a'+s);
        for (unsigned col = 0; col < f->widths[s]; ++col) {
            const char *name = col == (s ? 0 : f->widths[s] - 1) ? "k"
                : col == (s ? 1 : 0) ? (s == 0 ? "v" : s == 1 ? "w" : "z")
                : "_";
            text_add(text, sizeof(text), &used, "%s%s", col ? "," : "", name);
        }
        text_add(text, sizeof(text), &used, ")");
    }
    text_add(text, sizeof(text), &used, ".\n");
    if (recursive == 2 || recursive == 3) {
        char *rule = strstr(text, "output(k,v,w,z) :- ");
        CHECK(rule);
        char copy[4096];
        CHECK(strlen(rule) < sizeof(copy));
        strcpy(copy, rule);
        used = (size_t)(rule - text);
        text_add(text, sizeof(text), &used,
            "output(k,v,w,z) :- output(k,v,w,z).\n%s", copy);
        if (recursive == 3)
            text_add(text, sizeof(text), &used, "%s", copy);
    }
    if (recursive == 4) text_add(text, sizeof(text), &used,
            "output(k,v,w,z) :- output(k,v,w,z), b(k,w).\n");
    if (recursive == 1) text_add(text, sizeof(text), &used,
            "output(k,v,w,z) :- output(k,v,w,z).\n");
    wirelog_error_t error;
    f->program = wirelog_parse_string(text, &error);
    CHECK(f->program && !wl_plan_from_program(f->program, &f->plan));
    CHECK(f->plan->stratum_count == 1);
    CHECK(f->plan->strata[0].relations[0].ops[recursive == 2 ||
        recursive == 3 ? 2 : 0].op ==
        WL_PLAN_OP_LFTJ);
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
    if (observed) wl_session_set_delta_cb(f->session, on_delta, &f->events);
    for (unsigned s = 0; s < 3; ++s) {
        char name[2] = {(char)('a'+s), 0};
        wl_session_t *sessions[] = {f->session, f->raw};
        for (unsigned i = 0; i < 2; ++i) {
            CHECK(!wl_session_insert(sessions[i], name, f->data[s],
                f->counts[s], f->widths[s]));
            if (!f->counts[s]) {
                /* Establish the accepted empty relation schema through the
                 * API; an uninitialized zero-column source is a raw error. */
                CHECK(!wl_session_insert(sessions[i], name, f->data[s], 1,
                    f->widths[s]));
                CHECK(!wl_session_remove(sessions[i], name, f->data[s], 1,
                    f->widths[s]));
            }
            if (timestamps && f->counts[s]) {
                col_rel_t *rel =
                    session_find_rel((wl_col_session_t *)sessions[i],
                        name);
                CHECK(rel && !col_rel_enable_timestamps(rel));
                for (unsigned r = 0; r < rel->nrows; ++r)
                    rel->timestamps[r] = (col_delta_timestamp_t){
                        .iteration = 100-r, .stratum = s, .worker = r,
                        .multiplicity = r ? (int64_t)r-2 : -4
                    };
                wl_columnar_relation_touch_storage(rel);
            }
        }
    }
}

static void
fixture_init(fixture_t *f, bool wide, bool floating, bool observed,
    bool timestamps, bool empty)
{
    fixture_init_plan(f, wide, floating, observed, timestamps, empty, false);
}

static void
fixture_destroy(fixture_t *f)
{
    CHECK(!wl_session_try_destroy(&f->session));
    CHECK(!wl_session_try_destroy(&f->raw));
    wl_plan_free(f->plan);
    wirelog_program_free(f->program);
    /* Both sessions and the program share the intern table. Its reservation
     * is live until the last program/session owner is released. */
    uint64_t reserved = wl_columnar_memory_reserved(
        wl_columnar_memory_governor_ref_get(f->governor));
    if (reserved) fprintf(stderr, "LFTJ teardown retained=%llu\n",
            (unsigned long long)reserved);
    CHECK(!wl_columnar_memory_reserved(
            wl_columnar_memory_governor_ref_get(f->governor)));
    wl_columnar_memory_governor_ref_release(f->governor);
    wl_evaluation_control_release(f->control);
}

/* Independent literal equijoin over the fixture's input arrays. */
static capture_t
oracle(const fixture_t *f)
{
    capture_t out = {0};
    for (unsigned a = 0; a < f->counts[0]; ++a)
        for (unsigned b = 0; b < f->counts[1]; ++b)
            for (unsigned c = 0; c < f->counts[2]; ++c) {
                int64_t key = f->data[0][a * f->widths[0]+f->widths[0]-1];
                if (key != f->data[1][b * f->widths[1]]
                    || key != f->data[2][c * f->widths[2]]) continue;
                tuple_t *t = &out.rows[out.count++];
                t->cells[0] = key;
                t->cells[1] = f->data[0][a * f->widths[0]];
                t->cells[2] = f->data[1][b * f->widths[1]+1];
                t->cells[3] = f->data[2][c * f->widths[2]+1];
                t->diff = 1;
            }
    return out;
}

static capture_t
head_capture(wl_session_t *base)
{
    col_rel_t *head = session_find_rel((wl_col_session_t *)base, "output");
    CHECK(head && head->ncols == 4 && !head->timestamps);
    capture_t c = {0};
    for (unsigned r = 0; r < head->nrows; ++r) {
        int64_t row[4];
        for (unsigned col = 0; col < 4; ++col) row[col] = head->columns[col][r];
        on_delta("output", row, 4, 1, &c);
    }
    return c;
}

static void
head_schema_equal(const fixture_t *f)
{
    const col_rel_t *actual = session_find_rel((wl_col_session_t *)f->session,
            "output");
    const col_rel_t *raw = session_find_rel((wl_col_session_t *)f->raw,
            "output");
    CHECK(actual && raw && actual->ncols == 4 && raw->ncols == 4
        && actual->schema_ok && raw->schema_ok
        && actual->declared_ncols == raw->declared_ncols
        && actual->has_graph_column == raw->has_graph_column
        && actual->graph_col_idx == raw->graph_col_idx
        && actual->column_types && raw->column_types
        && actual->schema.n_children == raw->schema.n_children);
    for (unsigned c = 0; c < 4; ++c) {
        char name[16]; snprintf(name, sizeof(name), "col%u", c);
        wirelog_column_type_t expected = !c &&
            f->floating ? WIRELOG_TYPE_FLOAT : WIRELOG_TYPE_INT64;
        CHECK(!strcmp(actual->col_names[c], name) && !strcmp(raw->col_names[c],
            name)
            && actual->column_types[c] == expected &&
            raw->column_types[c] == expected
            && !strcmp(actual->schema.children[c]->format,
            raw->schema.children[c]->format));
    }
}

static void
test_session_domains(void)
{
    for (unsigned wide = 0; wide < 2; ++wide)
        for (unsigned floating = 0; floating < 2; ++floating)
            for (unsigned observed = 0; observed < 2; ++observed)
                for (unsigned snapshot = 0; snapshot < 2; ++snapshot)
                    for (unsigned empty = 0; empty < 2; ++empty) {
                        fixture_t f;
                        fixture_init(&f, wide, floating, observed, true, empty);
                        source_image_t before[3];
                        for (unsigned s = 0; s < 3; ++s)
                            before[s] = image(f.session, s);
                        capture_t expected = oracle(&f), captured = {0};
                        fprintf(stderr,
                            "domains wide=%u float=%u observed=%u snapshot=%u empty=%u\n",
                            wide, floating, observed, snapshot, empty);
                        CHECK(expected.count == (empty ? 0u : 10u));
                        if (snapshot)
                            CHECK(!wl_session_snapshot(f.session, on_tuple,
                                &captured));
                        else {
                            int rc = finish_step(f.session);
                            if (rc) fprintf(stderr, "domains rc=%d\n", rc);
                            CHECK(!rc);
                        }
                        capture_t actual = head_capture(f.session);
                        equal(&actual, &expected);
                        if (snapshot) equal(&captured, &expected);
                        if (observed) equal(&f.events, &expected);
                        CHECK(!finish_step(f.raw));
                        head_schema_equal(&f);
                        actual = head_capture(f.raw);
                        equal(&actual, &expected);
                        CHECK(!((wl_col_session_t *)f.session)->sarr_count);
                        for (unsigned s = 0; s < 3; ++s)
                            unchanged(f.session, s, &before[s], false);
                        /* No-op repeat is stable and does not replay events. */
                        unsigned delivered = f.events.count;
                        CHECK(!finish_step(f.session));
                        CHECK(f.events.count == delivered);
                        fixture_destroy(&f);
                    }
}

static bool
contains(const capture_t *c, const tuple_t *t)
{
    for (unsigned i = 0; i < c->count; ++i)
        if (!memcmp(c->rows[i].cells, t->cells, sizeof(t->cells))) return true;
    return false;
}

static capture_t
event_difference(const capture_t *before, const capture_t *after)
{
    capture_t out = {0};
    for (unsigned i = 0; i < before->count; ++i)
        if (!contains(after, &before->rows[i])) {
            out.rows[out.count] = before->rows[i];
            out.rows[out.count++].diff = -1;
        }
    for (unsigned i = 0; i < after->count; ++i)
        if (!contains(before, &after->rows[i]))
            out.rows[out.count++] = after->rows[i];
    return out;
}

static void qualification_cache(const fixture_t *);

static void
test_successors(void)
{
    for (unsigned observed = 0; observed < 2; ++observed)
        for (unsigned snapshot = 0; snapshot < 2; ++snapshot) {
            fixture_t f;
            fixture_init(&f, true, false, observed, true, false);
            capture_t prior = {0};
            for (unsigned cycle = 0; cycle < 3; ++cycle) {
                f.events.count = 0;
                if (cycle == 1) {
                    for (unsigned s = 0; s < 2; ++s)
                        CHECK(!wl_session_remove(s ? f.raw : f.session,
                            "a", f.data[0] + 3 * f.widths[0], 1, f.widths[0]));
                    f.counts[0] = 3;
                } else if (cycle == 2) {
                    f.data[0][3 * f.widths[0]] = 999;
                    for (unsigned s = 0; s < 2; ++s)
                        CHECK(!wl_session_insert(s ? f.raw : f.session,
                            "a", f.data[0] + 3 * f.widths[0], 1, f.widths[0]));
                    f.counts[0] = 4;
                }
                capture_t expected = oracle(&f), captured = {0};
                if (snapshot) CHECK(!wl_session_snapshot(f.session, on_tuple,
                        &captured));
                else CHECK(!finish_step(f.session));
                capture_t actual = head_capture(f.session);
                equal(&actual, &expected);
                CHECK(expected.count == (cycle == 1 ? 6u : 10u));
                if (observed) {
                    capture_t events = event_difference(&prior, &expected);
                    equal(&f.events, &events);
                }
                CHECK(!finish_step(f.raw));
                actual = head_capture(f.raw);
                equal(&actual, &expected);
                qualification_cache(&f);
                prior = expected;
            }
            fixture_destroy(&f);
        }
}

static fixture_t *stopping;
static unsigned stop_target, stop_work;
static bool stop_hit;
static const void *stop_metadata;
static unsigned phase_hits[WL_COLUMNAR_LFTJ_ATTEMPT_DONE + 1];

static void
stop_checkpoint(wl_evaluation_control_t *control,
    const wl_columnar_lftj_attempt_t *a)
{
    CHECK(stopping && control == stopping->control);
    CHECK(a->attempt_id == wl_evaluation_control_active_attempt_id(control));
    if (stop_metadata && stop_metadata != a->metadata) return;
    ++phase_hits[a->phase];
    if (stop_hit || (unsigned)a->phase != stop_target) return;
    if (a->phase == WL_COLUMNAR_LFTJ_ATTEMPT_COPY
        && (!a->inputs || !a->inputs[0].copy_cell)) return;
    if (a->phase == WL_COLUMNAR_LFTJ_ATTEMPT_SCHEMA && !a->fill_col) return;
    if (a->phase == WL_COLUMNAR_LFTJ_ATTEMPT_OUTPUT_BEGIN)
        CHECK(a->output && a->output_owned && !a->output->column_types
            && !a->output->timestamps && !a->registered);
    if (a->phase == WL_COLUMNAR_LFTJ_ATTEMPT_SORT
        && !a->inputs[0].sort_run && !a->inputs[0].sort_copying) return;
    if (a->phase == WL_COLUMNAR_LFTJ_ATTEMPT_JOIN
        && (!a->output_pass ||
        a->join_phase != WL_COLUMNAR_LFTJ_JOIN_PRODUCT_EMIT
        || a->fill_input || !a->fill_col)) return;
    stop_hit = true;
    if (stop_work) CHECK(wl_evaluation_control_charge(control, UINT64_MAX)
            == WL_EVALUATION_CONTROL_WORK_LIMIT);
    else wl_evaluation_control_request_cancel(control);
}

static void
test_recursive(void)
{
    fixture_t rejected;
    fixture_init_plan(&rejected, false, false, true, false, false, true);
    wl_plan_body_t *body = rejected.plan->strata[0].bodies;
    const void *payload = body->recursive_lftj_slots[0];
    CHECK(payload &&
        payload == rejected.plan->strata[0].relations[0].ops[0].opaque_data);
    body->recursive_lftj_slots[0] = NULL;
    CHECK(finish_step(rejected.session) == ENOTSUP && !rejected.events.count);
    body->recursive_lftj_slots[0] = payload;
    fixture_destroy(&rejected);
    fixture_init_plan(&rejected, false, false, true, false, false, 3);
    body = rejected.plan->strata[0].bodies;
    CHECK(body->recursive_lftj_count > 5 && body->recursive_lftj_slots[2] &&
        body->recursive_lftj_slots[5]);
    payload = body->recursive_lftj_slots[5];
    body->recursive_lftj_slots[5] = body->recursive_lftj_slots[2];
    CHECK(finish_step(rejected.session) == ENOTSUP && !rejected.events.count);
    body->recursive_lftj_slots[5] = payload;
    fixture_destroy(&rejected);
    fixture_init_plan(&rejected, false, false, true, false, false, 4);
    const wl_plan_relation_t *head = rejected.plan->strata[0].relations;
    const wl_plan_op_t *tail = head->ops + head->op_count - 1;
    CHECK(tail->op == WL_PLAN_OP_EXCHANGE);
    wl_plan_op_exchange_t *exchange =
        (wl_plan_op_exchange_t *)tail->opaque_data;
    CHECK(exchange && !exchange->num_workers);
    exchange->num_workers = 2;
    CHECK(finish_step(rejected.session) == ENOTSUP && !rejected.events.count);
    exchange->num_workers = 0;
    fixture_destroy(&rejected);
    for (unsigned order = 1; order <= 4; ++order)
        for (unsigned work = 0; work < 2; ++work) {
            fixture_t f;
            fixture_init_plan(&f, false, false, true, false, false, order);
            stop_metadata =
                f.plan->strata[0].bodies[0].recursive_lftj_slots[order ==
                    3 ? 5 : order == 2 ? 2 : 0];
            CHECK(stop_metadata);
            CHECK(f.plan->strata[0].is_recursive);
            CHECK(!wl_evaluation_control_configure(f.control,
                UINT64_C(1000000000)));
            stopping = &f;
            stop_target = WL_COLUMNAR_LFTJ_ATTEMPT_JOIN;
            stop_work = work;
            stop_hit = false;
            wl_columnar_lftj_test_attempt_checkpoint = stop_checkpoint;
            int rc = finish_step(f.session);
            wl_columnar_lftj_test_attempt_checkpoint = NULL;
            stopping = NULL;
            stop_metadata = NULL;
            if (!stop_hit) fprintf(stderr, "missed LFTJ stop rc=%d\n", rc);
            CHECK(stop_hit && rc == (work ? WL_EVALUATION_CONTROL_WORK_LIMIT
            : WL_EVALUATION_CONTROL_CANCELLED));
            CHECK(!f.events.count &&
                !session_find_rel((wl_col_session_t *)f.session, "output"));
            CHECK(!wl_evaluation_control_reset(f.control));
            CHECK(!wl_evaluation_control_configure(f.control, 0));
            CHECK(!finish_step(f.session) && !wl_session_step(f.raw));
            capture_t expected = oracle(&f), actual = head_capture(f.session);
            capture_t raw = head_capture(f.raw);
            CHECK(expected.count);
            equal(&actual, &expected);
            equal(&raw, &expected);
            equal(&f.events, &expected);
            head_schema_equal(&f);
            /* Remove a key with a single match after a successful retry. */
            f.events.count = 0;
            CHECK(!wl_session_remove(f.session, "b", f.data[1], 1, 2));
            CHECK(!wl_session_remove(f.raw, "b", f.data[1], 1, 2));
            CHECK(!finish_step(f.session) && !wl_session_step(f.raw));
            actual = head_capture(f.session);
            raw = head_capture(f.raw);
            equal(&actual, &raw);
            CHECK(actual.count + 1 == expected.count && f.events.count == 1 &&
                f.events.rows[0].diff == -1 && f.events.rows[0].cells[0] == 3);
            fixture_destroy(&f);
        }
}

static void
test_stops(void)
{
    const unsigned targets[] = {
        WL_COLUMNAR_LFTJ_ATTEMPT_RESOLVE, WL_COLUMNAR_LFTJ_ATTEMPT_ACQUIRE,
        WL_COLUMNAR_LFTJ_ATTEMPT_ALLOC_PRECHARGE,
        WL_COLUMNAR_LFTJ_ATTEMPT_ALLOC,
        WL_COLUMNAR_LFTJ_ATTEMPT_SCHEMA, WL_COLUMNAR_LFTJ_ATTEMPT_COPY,
        WL_COLUMNAR_LFTJ_ATTEMPT_SORT, WL_COLUMNAR_LFTJ_ATTEMPT_JOIN,
        WL_COLUMNAR_LFTJ_ATTEMPT_OUTPUT_CREATE,
        WL_COLUMNAR_LFTJ_ATTEMPT_OUTPUT_BEGIN,
        WL_COLUMNAR_LFTJ_ATTEMPT_OUTPUT_END,
        WL_COLUMNAR_LFTJ_ATTEMPT_RELEASE
    };
    for (unsigned target = 0; target < sizeof(targets)/sizeof(targets[0]);
        ++target)
        for (unsigned work = 0; work < 2; ++work) {
            fixture_t f;
            fixture_init(&f, true, false, true, true, false);
            CHECK(!wl_evaluation_control_configure(f.control,
                UINT64_C(1000000000)));
            source_image_t before[3];
            for (unsigned s = 0; s < 3; ++s) before[s] = image(f.session, s);
            wl_col_session_t *session = (wl_col_session_t *)f.session;
            col_rel_t **registry = session->rels;
            uint32_t registered = session->nrels;
            uint64_t reserved = wl_columnar_memory_reserved(
                wl_columnar_memory_governor_ref_get(f.governor));
            stopping = &f; stop_target = targets[target]; stop_work = work;
            stop_hit = false;
            wl_columnar_lftj_test_attempt_checkpoint = stop_checkpoint;
            int rc = finish_step(f.session);
            wl_columnar_lftj_test_attempt_checkpoint = NULL;
            stopping = NULL;
            CHECK(stop_hit && rc == (work ? WL_EVALUATION_CONTROL_WORK_LIMIT
                : WL_EVALUATION_CONTROL_CANCELLED));
            CHECK(!f.events.count && !session_find_rel(session, "output"));
            CHECK(session->rels == registry && session->nrels == registered);
            uint64_t after_reserved = wl_columnar_memory_reserved(
                wl_columnar_memory_governor_ref_get(f.governor));
            /* STEP work exhaustion may retain the prepared host image for
            * retry. The LFTJ child is drained; retained host readers still
            * protect input mutation. Cancellation discards that image. */
            if (work) {
                CHECK(after_reserved >= reserved);
                if (after_reserved > reserved)
                    CHECK(wl_session_insert(f.session, "a", f.data[0], 1,
                        f.widths[0]) == EBUSY);
            } else CHECK(after_reserved == reserved);
            CHECK(!session->cleanup_active && !session->cleanup_pending
                && !session->cleanup_reserved_bytes);
            for (unsigned s = 0; s < 3;
                ++s) unchanged(f.session, s, &before[s], true);
            wl_evaluation_control_report_t a = {0}, b = {0};
            CHECK(!wl_evaluation_control_report(f.control, &a));
            CHECK(!wl_evaluation_control_report(f.control, &b));
            CHECK(a.result == rc && !a.cleanup_status
                && !memcmp(&a, &b, sizeof(a)));
            CHECK(wl_columnar_memory_reserved(
                    wl_columnar_memory_governor_ref_get(f.governor)) ==
                after_reserved);
            CHECK(!wl_evaluation_control_reset(f.control));
            CHECK(!finish_step(f.session));
            capture_t expected = oracle(&f), actual = head_capture(f.session);
            equal(&actual, &expected); equal(&f.events, &expected);
            CHECK(!wl_evaluation_control_report(f.control, &b));
            CHECK(!b.result && a.attempt_id != b.attempt_id);
            fixture_destroy(&f);
        }
    for (unsigned i = 0; i < sizeof(targets)/sizeof(targets[0]); ++i)
        CHECK(phase_hits[targets[i]]);
}

static int
drive(fixture_t *f, bool snapshot, capture_t *out)
{
    return snapshot ? wl_session_snapshot(f->session, on_tuple, out)
        : finish_step(f->session);
}

static void
test_dirty_stops(void)
{
    for (unsigned observed = 0; observed < 2; ++observed)
        for (unsigned snapshot = 0; snapshot < 2; ++snapshot)
            for (unsigned work = 0; work < 2; ++work) {
                fixture_t f;
                fixture_init(&f, true, false, observed, true, false);
                capture_t captured = {0};
                CHECK(!drive(&f, snapshot, &captured));
                capture_t prior = oracle(&f);
                f.events.count = 0;
                col_rel_t *input =
                    session_find_rel((wl_col_session_t *)f.session, "a");
                wl_columnar_source_access_reader_t foreign = {0};
                CHECK(!col_rel_source_reader_acquire(input, &foreign));
                CHECK(wl_session_remove(f.session, "a",
                    f.data[0] + 3 * f.widths[0],
                    1, f.widths[0]) == EBUSY);
                CHECK(!col_rel_source_reader_release(&foreign));
                CHECK(!wl_session_remove(f.session, "a",
                    f.data[0] + 3 * f.widths[0],
                    1, f.widths[0]));
                f.counts[0] = 3;
                source_image_t before[3];
                for (unsigned s = 0; s < 3;
                    ++s) before[s] = image(f.session, s);
                col_rel_t *head =
                    session_find_rel((wl_col_session_t *)f.session, "output");
                col_relation_snapshot_t head_before =
                    wl_columnar_relation_snapshot(head);
                CHECK(!wl_evaluation_control_configure(f.control,
                    UINT64_C(1000000000)));
                stopping = &f; stop_target = WL_COLUMNAR_LFTJ_ATTEMPT_SCHEMA;
                stop_work = work; stop_hit = false;
                wl_columnar_lftj_test_attempt_checkpoint = stop_checkpoint;
                captured.count = 0;
                int rc = drive(&f, snapshot, &captured);
                wl_columnar_lftj_test_attempt_checkpoint = NULL;
                stopping = NULL;
                CHECK(stop_hit && rc == (work ? WL_EVALUATION_CONTROL_WORK_LIMIT
                    : WL_EVALUATION_CONTROL_CANCELLED));
                CHECK(!captured.count && !f.events.count);
                CHECK(session_find_rel((wl_col_session_t *)f.session,
                    "output") == head);
                CHECK(wl_columnar_relation_snapshot_equal(head_before,
                    wl_columnar_relation_snapshot(head)));
                capture_t actual = head_capture(f.session);
                equal(&actual, &prior);
                for (unsigned s = 0; s < 3;
                    ++s) unchanged(f.session, s, &before[s], true);
                CHECK(!wl_evaluation_control_reset(f.control));
                captured.count = 0;
                CHECK(!drive(&f, snapshot, &captured));
                capture_t expected = oracle(&f);
                actual = head_capture(f.session); equal(&actual, &expected);
                CHECK(expected.count == 6);
                if (observed) {
                    capture_t delta = event_difference(&prior, &expected);
                    CHECK(delta.count == 4);
                    equal(&f.events, &delta);
                }
                unsigned delivered = f.events.count;
                captured.count = 0;
                CHECK(!drive(&f, snapshot, &captured));
                CHECK(f.events.count == delivered);
                fixture_destroy(&f);
            }
}

static unsigned failure_kind;
static bool failure_hit;
static wl_columnar_memory_reservation_t peer;

static bool authentication_hit;

static void
check_private_authority(wl_evaluation_control_t *control,
    const wl_columnar_lftj_attempt_t *a)
{
    if (authentication_hit ||
        a->phase != WL_COLUMNAR_LFTJ_ATTEMPT_RESOLVE) return;
    CHECK(stopping && control == stopping->control && a->private_bindings
        && a->private_bindings->dynamic_entries);
    authentication_hit = true;
    const char *name = NULL; col_rel_t *source = NULL;
    CHECK(!wl_columnar_eval_private_binding_get(a->private_bindings, 0,
        &name, &source) && name && source);
    wl_columnar_eval_private_bindings_t copied = *a->private_bindings;
    copied.identity = (uintptr_t)&copied;
    CHECK(wl_columnar_eval_private_binding_get(&copied, 0, &name, &source)
        == EINVAL);
    wl_columnar_eval_plan_numeric_attempt_t forged =
        *(const wl_columnar_eval_plan_numeric_attempt_t *)a->numeric_owner;
    forged.identity = &forged;
    forged.private_bindings = &copied;
    wl_columnar_lftj_attempt_t child = {0};
    wl_plan_op_t op = {.op = WL_PLAN_OP_LFTJ,
                       .opaque_data = (void *)a->metadata};
    CHECK(wl_columnar_ops_lftj_attempt_begin(&child, &op, a->frame,
        a->session, a->control, a->attempt_id, &forged) == EINVAL);
    CHECK(!child.identity && !child.inputs && !child.output);
}

static void
test_private_authority(void)
{
    fixture_t f;
    fixture_init(&f, true, false, true, true, false);
    stopping = &f; authentication_hit = false;
    wl_columnar_lftj_test_attempt_checkpoint = check_private_authority;
    CHECK(!finish_step(f.session));
    wl_columnar_lftj_test_attempt_checkpoint = NULL; stopping = NULL;
    CHECK(authentication_hit);
    capture_t expected = oracle(&f), actual = head_capture(f.session);
    equal(&actual, &expected); equal(&f.events, &expected);
    fixture_destroy(&f);
}

static bool failure_credit_hit;
static void
fail_output_credit(wl_evaluation_control_t *control, unsigned phase)
{
    if (!failure_hit || failure_credit_hit || phase) return;
    CHECK(stopping && control == stopping->control && failure_kind >= 3);
    failure_credit_hit = true;
    if (failure_kind == 4)
        CHECK(wl_evaluation_control_charge(control,
            UINT64_MAX) == WL_EVALUATION_CONTROL_WORK_LIMIT);
    else wl_evaluation_control_request_cancel(control);
}

static void
fail_output(wl_evaluation_control_t *control,
    const wl_columnar_lftj_attempt_t *a)
{
    if (failure_hit ||
        a->phase != WL_COLUMNAR_LFTJ_ATTEMPT_OUTPUT_CREATE) return;
    CHECK(stopping && control == stopping->control && a->output_rows == 10);
    failure_hit = true;
    if (failure_kind == 1) {
        wl_columnar_memory_governor_t *g =
            wl_columnar_memory_governor_ref_get(stopping->governor);
        uint64_t available = atomic_load_explicit(&g->usable_bytes,
                memory_order_acquire) - wl_columnar_memory_reserved(g);
        CHECK(wl_columnar_memory_reserve_checked(g, available, &peer)
            == WL_COLUMNAR_MEMORY_ADMISSION_OK);
    } else if (failure_kind == 0 || failure_kind == 2)
        wl_columnar_relation_test_constructor_fail_allocation = 1;
    if (failure_kind == 2) wl_evaluation_control_request_cancel(control);
}

static void
test_output_failures(void)
{
    for (unsigned kind = 0; kind < 5; ++kind) {
        fixture_t f;
        fixture_init(&f, true, false, true, true, false);
        if (kind == 4) CHECK(!wl_evaluation_control_configure(f.control,
                UINT64_C(1000000000)));
        source_image_t before[3];
        for (unsigned s = 0; s < 3; ++s) before[s] = image(f.session, s);
        uint64_t reserved = wl_columnar_memory_reserved(
            wl_columnar_memory_governor_ref_get(f.governor));
        wl_columnar_memory_reservation_init(&peer);
        stopping = &f; failure_kind = kind;
        failure_hit = failure_credit_hit = false;
        wl_columnar_lftj_test_attempt_checkpoint = fail_output;
        wl_columnar_relation_test_constructor_committed = kind >=
            3 ? fail_output_credit : NULL;
        int rc = finish_step(f.session);
        wl_columnar_lftj_test_attempt_checkpoint = NULL; stopping = NULL;
        wl_columnar_relation_test_constructor_committed = NULL;
        wl_columnar_relation_test_constructor_fail_allocation = 0;
        if (peer.governor) CHECK(wl_columnar_memory_rollback(&peer));
        CHECK(failure_hit && rc == (kind == 0 ? ENOMEM : kind == 1 ? ENOSPC
            : kind ==
            4 ? WL_EVALUATION_CONTROL_WORK_LIMIT :
            WL_EVALUATION_CONTROL_CANCELLED));
        CHECK(failure_credit_hit == (kind >= 3));
        for (unsigned s = 0; s < 3;
            ++s) unchanged(f.session, s, &before[s], true);
        CHECK(!f.events.count &&
            !session_find_rel((wl_col_session_t *)f.session,
            "output"));
        uint64_t after_reserved = wl_columnar_memory_reserved(
            wl_columnar_memory_governor_ref_get(f.governor));
        CHECK(kind == 4 ? after_reserved >= reserved : after_reserved ==
            reserved);
        if (after_reserved > reserved)
            CHECK(wl_session_insert(f.session, "a", f.data[0], 1,
                f.widths[0]) == EBUSY);
        CHECK(!wl_evaluation_control_reset(f.control));
        CHECK(!finish_step(f.session));
        capture_t expected = oracle(&f), actual = head_capture(f.session);
        equal(&actual, &expected); equal(&f.events, &expected);
        fixture_destroy(&f);
    }
}

static const wl_columnar_lftj_attempt_t *emitting;
static unsigned append_tails;

static void
observe_emit(wl_evaluation_control_t *control,
    const wl_columnar_lftj_attempt_t *a)
{
    CHECK(stopping && control == stopping->control);
    emitting = a->phase == WL_COLUMNAR_LFTJ_ATTEMPT_JOIN && a->output_pass
        && a->join_phase == WL_COLUMNAR_LFTJ_JOIN_PRODUCT_EMIT
        && a->fill_input == a->input_count ? a : NULL;
}

static void
stop_append(wl_evaluation_control_t *control, uint64_t work)
{
    (void)work;
    if (stop_hit || !emitting || control != stopping->control) return;
    if (++append_tails != 100) return;
    CHECK(emitting->output && emitting->writer_active
        && emitting->output->nrows == emitting->output_written);
    stop_hit = true;
    if (stop_work) CHECK(wl_evaluation_control_charge(control, UINT64_MAX)
            == WL_EVALUATION_CONTROL_WORK_LIMIT);
    else wl_evaluation_control_request_cancel(control);
}

static void
test_partial_append(void)
{
    for (unsigned work = 0; work < 2; ++work) {
        fixture_t f;
        fixture_init(&f, true, false, false, true, false);
        CHECK(!wl_evaluation_control_configure(f.control,
            UINT64_C(1000000000)));
        stopping = &f; stop_hit = false; stop_work = work;
        emitting = NULL; append_tails = 0;
        wl_columnar_lftj_test_attempt_checkpoint = observe_emit;
        wl_columnar_relation_test_work_checkpoint = stop_append;
        int rc = finish_step(f.session);
        wl_columnar_lftj_test_attempt_checkpoint = NULL;
        wl_columnar_relation_test_work_checkpoint = NULL;
        emitting = NULL; stopping = NULL;
        CHECK(stop_hit && append_tails == 100
            && rc == (work ? WL_EVALUATION_CONTROL_WORK_LIMIT
                : WL_EVALUATION_CONTROL_CANCELLED));
        CHECK(!session_find_rel((wl_col_session_t *)f.session, "output"));
        CHECK(!wl_evaluation_control_reset(f.control));
        CHECK(!finish_step(f.session));
        capture_t expected = oracle(&f), actual = head_capture(f.session);
        equal(&actual, &expected);
        fixture_destroy(&f);
    }
}

static wl_session_t *metadata_maximum_session;
static unsigned metadata_maximum_names, metadata_maximum_installs;
static unsigned reset_target = UINT32_MAX, reset_calls;
static bool reset_end_original, reset_stopped, reset_verified;
static uint32_t reset_saved_position;
static wl_evaluation_control_report_t reset_frozen;

static void
stop_reset(wl_evaluation_control_t *control,
    const wl_columnar_lftj_attempt_t *a)
{
    if (reset_stopped || a->phase != WL_COLUMNAR_LFTJ_ATTEMPT_OUTPUT_BEGIN
        || !a->writer_active) return;
    CHECK(a->input_count == 64 && metadata_maximum_session
        && control == metadata_maximum_session->evaluation_control);
    if (reset_calls++ != reset_target) return;
    reset_saved_position = a->inputs[reset_target].position;
    CHECK(reset_saved_position && a->output_owned && a->output_pass);
    reset_stopped = true;
    if (reset_end_original) {
        wl_evaluation_control_attempt_finish_result_t ended =
            wl_evaluation_control_finish_attempt(control,
                metadata_maximum_session->operation_admission,
                wl_evaluation_control_active_attempt_id(control), 0, 0);
        CHECK(!ended.protocol && ended.report_valid && !ended.report.result
            && ended.report.consumed);
        reset_frozen = ended.report;
    } else wl_evaluation_control_request_cancel(control);
}

static void
verify_reset_refusal(const wl_col_session_t *session,
    wl_columnar_eval_serial_framed_host_action_t action,
    wl_evaluation_control_t *funding, int protocol)
{
    (void)action; (void)funding; (void)protocol;
    CHECK((const wl_session_t *)session == metadata_maximum_session);
    if (!reset_stopped || reset_verified || !session->cleanup_active) return;
    wl_columnar_eval_serial_framed_attempt_t *ctx = NULL;
    if (wl_columnar_eval_stack_framed_context(session->cleanup_active,
        (wl_col_session_t *)session, &ctx)) return;
    const wl_columnar_lftj_attempt_t *a = &ctx->child.lftj;
    CHECK(a->identity == a && a->phase == WL_COLUMNAR_LFTJ_ATTEMPT_RELEASE
        && a->inputs && a->input_count == 64
        && a->inputs[reset_target].position == reset_saved_position);
    reset_verified = true;
}

static void
metadata_maximum_host_checkpoint(wl_columnar_eval_plan_numeric_attempt_t *r)
{
    CHECK(metadata_maximum_session &&
        r->session == (wl_col_session_t *)metadata_maximum_session
        && r->composed_busy && !wl_columnar_eval_stack_numeric_owner(r->frame,
        r));
    if (r->lftj_metadata.phase == WL_COLUMNAR_LFTJ_METADATA_NAMES) {
        CHECK(r->lftj_metadata.k == 64 &&
            r->lftj_metadata.name_index == metadata_maximum_names);
        ++metadata_maximum_names;
    }
    if (r->lftj_metadata.phase == WL_COLUMNAR_LFTJ_METADATA_INSTALL) {
        CHECK(r->lftj_metadata.prefix_cleared && !r->lftj.identity);
        ++metadata_maximum_installs;
    }
}

static void
test_session_metadata_maximum(void)
{
    /* Enlarge a valid internal plan before any session borrows it. This is
     * actual session hosting, not a claim that the optimizer emits64 sources. */
    const char *text = ".decl a(x:int64)\n.decl b(x:int64)\n.decl c(x:int64)\n"
        ".decl output(x:int64)\noutput(x) :- a(x), b(x), c(x).\n";
    wirelog_error_t error;
    wirelog_program_t *program = wirelog_parse_string(text, &error);
    wl_plan_t *plan = NULL;
    CHECK(program && !wl_plan_from_program(program, &plan));
    const wl_plan_relation_t *head = &plan->strata[0].relations[0];
    CHECK(head->ops[0].op == WL_PLAN_OP_LFTJ);
    wl_plan_op_lftj_t *metadata = head->ops[0].opaque_data;
    CHECK(metadata && metadata->k == 3);
    char **names = calloc(64, sizeof(*names));
    uint32_t *keys = calloc(64, sizeof(*keys));
    CHECK(names && keys);
    for (unsigned i = 0; i < 64; ++i) {
        const char *name = metadata->rel_names[i % 3];
        names[i] = malloc(strlen(name) + 1); CHECK(names[i]);
        memcpy(names[i], name, strlen(name) + 1);
        keys[i] = metadata->key_cols[i % 3];
    }
    for (uint32_t i = 0; i < metadata->k; ++i) free(metadata->rel_names[i]);
    free(metadata->rel_names); free(metadata->key_cols);
    metadata->rel_names = names; metadata->key_cols = keys; metadata->k = 64;
    wl_evaluation_control_t *control = NULL;
    CHECK(!wl_evaluation_control_create(0, &control));
    wl_columnar_memory_resolution_t resolution =
    {.budget_bytes = WL_COLUMNAR_MEMORY_MIN_BUDGET,
     .usable_bytes =
         WL_COLUMNAR_MEMORY_MIN_BUDGET,
     .mode = WL_COLUMNAR_MEMORY_MODE_ENFORCING};
    wl_columnar_memory_governor_ref_t *g =
        wl_columnar_memory_governor_ref_create(&resolution); CHECK(g);
    wl_session_options_t options; wl_session_options_init(&options);
    options.evaluation_control = control; options.memory_governor = g;
    wl_session_t *session = NULL, *raw = NULL;
    CHECK(!wl_session_create_with_options(wl_backend_columnar(), plan, 1,
        &options, &session));
    CHECK(!wl_session_create(wl_backend_columnar(), plan, 1, &raw));
    const int64_t values[] = {3, 1, 2}; const char *sources[] = {"a", "b", "c"};
    for (unsigned i = 0; i < 3; ++i) {
        CHECK(!wl_session_insert(session, sources[i], values, 3, 1));
        CHECK(!wl_session_insert(raw, sources[i], values, 3, 1));
    }
    metadata_maximum_session = session;
    metadata_maximum_names = metadata_maximum_installs = 0;
    reset_calls = 0; reset_stopped = reset_verified = false;
    uint64_t reserved = wl_columnar_memory_reserved(
        wl_columnar_memory_governor_ref_get(g));
    if (reset_target != UINT32_MAX) {
        wl_columnar_lftj_test_attempt_checkpoint = stop_reset;
        wl_columnar_session_test_framed_grant_finished = verify_reset_refusal;
    }
    wl_columnar_eval_plan_test_lftj_metadata_checkpoint =
        metadata_maximum_host_checkpoint;
    int rc = EAGAIN;
    for (unsigned turn = 0; turn < 100000 && rc == EAGAIN; ++turn)
        rc = wl_session_step(session);
    wl_columnar_lftj_test_attempt_checkpoint = NULL;
    wl_columnar_session_test_framed_grant_finished = NULL;
    wl_columnar_eval_plan_test_lftj_metadata_checkpoint = NULL;
    metadata_maximum_session = NULL;
    CHECK(metadata_maximum_names == 64 && metadata_maximum_installs == 1);
    if (reset_target != UINT32_MAX) {
        CHECK(reset_stopped && reset_verified && reset_calls == reset_target + 1
            && rc ==
            (reset_end_original ? EINVAL : WL_EVALUATION_CONTROL_CANCELLED)
            && !session_find_rel((wl_col_session_t *)session, "output")
            && wl_columnar_memory_reserved(wl_columnar_memory_governor_ref_get(
                g))
            == reserved);
        if (reset_end_original) {
            wl_evaluation_control_report_t report;
            CHECK(!wl_evaluation_control_report(control, &report)
                && report.attempt_id == reset_frozen.attempt_id
                && report.limit == reset_frozen.limit
                && report.consumed == reset_frozen.consumed
                && report.result == reset_frozen.result
                && report.stop_reason == reset_frozen.stop_reason
                && report.execution_status == reset_frozen.execution_status
                && report.cleanup_status == reset_frozen.cleanup_status);
        }
        CHECK(!wl_evaluation_control_reset(control) && !finish_step(session));
    } else CHECK(!rc);
    CHECK(!wl_session_step(raw));
    const col_rel_t *actual = session_find_rel((wl_col_session_t *)session,
            "output");
    const col_rel_t *expected = session_find_rel((wl_col_session_t *)raw,
            "output");
    CHECK(actual && expected && actual->ncols == 1 && expected->ncols == 1
        && actual->nrows == 3 && expected->nrows == 3);
    for (unsigned row = 0; row < 3;
        ++row) CHECK(actual->columns[0][row] == (int64_t)row + 1
            && actual->columns[0][row] == expected->columns[0][row]);
    for (unsigned i = 0; i < 3; ++i) {
        const col_rel_t *input = session_find_rel((wl_col_session_t *)session,
                sources[i]);
        CHECK(input && input->nrows == 3);
        for (unsigned row = 0; row < 3;
            ++row) CHECK(input->columns[0][row] == values[row]);
    }
    CHECK(!wl_session_try_destroy(&session) && !wl_session_try_destroy(&raw));
    wl_evaluation_control_release(control); wl_plan_free(plan);
    wirelog_program_free(program);
    CHECK(!wl_columnar_memory_reserved(wl_columnar_memory_governor_ref_get(g))
        && wl_columnar_memory_governor_ref_is_sole(g));
    wl_columnar_memory_governor_ref_release(g);
}

static wl_session_t *metadata_dynamic_session;
static unsigned metadata_dynamic_hits, metadata_dynamic_events;
static unsigned metadata_dynamic_masks[2];

static void
metadata_dynamic_checkpoint(wl_columnar_eval_plan_numeric_attempt_t *r)
{
    if (r->lftj_metadata.phase !=
        WL_COLUMNAR_LFTJ_METADATA_BIND_DYNAMIC) return;
    CHECK(metadata_dynamic_session &&
        r->session == (wl_col_session_t *)metadata_dynamic_session
        && r->private_bindings && r->private_bindings->dynamic_entries
        && r->private_bindings->count > WL_COLUMNAR_EVAL_PRIVATE_BINDING_MAX
        && r->lftj_metadata.binding_count == r->private_bindings->count
        && r->lftj_metadata.binding_generation ==
        r->private_bindings->generation
        && wl_columnar_session_observed_bindings_authorized(r->session,
        r->private_bindings));
    ++metadata_dynamic_hits;
}

static void
metadata_dynamic_delta(const char *name, const int64_t *row, uint32_t width,
    int diff, void *data)
{
    (void)data;
    CHECK(metadata_dynamic_session && width == 1 && diff == 1 && row[0] >= 1 &&
        row[0] <= 3);
    unsigned head = !strcmp(name, "one") ? 0 : !strcmp(name, "two") ? 1 : 2;
    CHECK(head < 2 &&
        !(metadata_dynamic_masks[head] & (1u << (unsigned)row[0])));
    metadata_dynamic_masks[head] |= 1u << (unsigned)row[0];
    ++metadata_dynamic_events;
    CHECK(session_find_rel((wl_col_session_t *)metadata_dynamic_session, "one")
        && session_find_rel((wl_col_session_t *)metadata_dynamic_session,
        "two"));
}

static void
test_session_metadata_dynamic_bindings(void)
{
    const char *text = ".decl a(x:int64)\n.decl b(x:int64)\n.decl c(x:int64)\n"
        ".decl one(x:int64)\n.decl two(x:int64)\n"
        "one(x) :- a(x), b(x), c(x).\ntwo(x) :- a(x), x > 1.\n";
    wirelog_error_t error;
    wirelog_program_t *program = wirelog_parse_string(text, &error);
    wl_plan_t *plan = NULL;
    CHECK(program && !wl_plan_from_program(program, &plan));
    wl_evaluation_control_t *control = NULL;
    CHECK(!wl_evaluation_control_create(0, &control));
    wl_columnar_memory_resolution_t resolution =
    {.budget_bytes = WL_COLUMNAR_MEMORY_MIN_BUDGET,
     .usable_bytes =
         WL_COLUMNAR_MEMORY_MIN_BUDGET,
     .mode = WL_COLUMNAR_MEMORY_MODE_ENFORCING};
    wl_columnar_memory_governor_ref_t *g =
        wl_columnar_memory_governor_ref_create(&resolution); CHECK(g);
    wl_session_options_t options; wl_session_options_init(&options);
    options.evaluation_control = control; options.memory_governor = g;
    wl_session_t *session = NULL, *raw = NULL;
    CHECK(!wl_session_create_with_options(wl_backend_columnar(), plan, 1,
        &options, &session)
        && !wl_session_create(wl_backend_columnar(), plan, 1, &raw));
    const int64_t rows[] = {3, 1, 2}; const char *names[] = {"a", "b", "c"};
    for (unsigned i = 0; i < 3; ++i) {
        CHECK(!wl_session_insert(session, names[i], rows, 3, 1)
            && !wl_session_insert(raw, names[i], rows, 3, 1));
    }
    metadata_dynamic_session = session;
    metadata_dynamic_hits = metadata_dynamic_events = 0;
    metadata_dynamic_masks[0] = metadata_dynamic_masks[1] = 0;
    wl_session_set_delta_cb(session, metadata_dynamic_delta, NULL);
    wl_columnar_eval_plan_test_lftj_metadata_checkpoint =
        metadata_dynamic_checkpoint;
    int rc = finish_step(session);
    if (rc) fprintf(stderr, "dynamic metadata session: %d\n", rc);
    CHECK(!rc && metadata_dynamic_hits == 1 && metadata_dynamic_events == 5
        && metadata_dynamic_masks[0] == 14 && metadata_dynamic_masks[1] == 12);
    wl_columnar_eval_plan_test_lftj_metadata_checkpoint = NULL;
    metadata_dynamic_session = NULL;
    CHECK(!wl_session_step(raw));
    for (unsigned head = 0; head < 2; ++head) {
        const char *name = head ? "two" : "one";
        const col_rel_t *actual = session_find_rel((wl_col_session_t *)session,
                name);
        const col_rel_t *expected = session_find_rel((wl_col_session_t *)raw,
                name);
        CHECK(actual && expected && actual->nrows == (head ? 2u : 3u)
            && actual->nrows == expected->nrows && actual->ncols == 1 &&
            expected->ncols == 1);
        for (unsigned r = 0; r < actual->nrows; ++r)
            CHECK(actual->columns[0][r] == expected->columns[0][r]);
    }
    CHECK(!wl_session_try_destroy(&session) && !wl_session_try_destroy(&raw));
    wl_evaluation_control_release(control); wl_plan_free(plan);
    wirelog_program_free(program);
    CHECK(!wl_columnar_memory_reserved(wl_columnar_memory_governor_ref_get(g))
        && wl_columnar_memory_governor_ref_is_sole(g));
    wl_columnar_memory_governor_ref_release(g);
}

static unsigned fresh_source_reads;
static unsigned source_tail_paths;

static void
observe_source_tail(const wl_col_session_t *session,
    const wl_session_source_finance_t *source)
{
    CHECK(session->base.source_c1_admission && source->active
        && source->control != session->base.evaluation_control
        && source->id >= 4 && source->charged == 72);
    wl_evaluation_control_report_t prior;
    CHECK(!wl_evaluation_control_report(source->control, &prior)
        && !prior.result && !prior.execution_status && !prior.cleanup_status
        && prior.limit == 672 && prior.attempt_id + 1 == source->id);
    uint64_t consumed = UINT64_MAX;
    CHECK(!wl_evaluation_control_test_active_consumed(source->control,
        source->id, &consumed) && consumed == 72);
    /* Independent contractual phase sums: no-frame48+80, repeated157+80,
     * default157+126+192+80 and observed157+170+192+80. Initial births
     * pay192 for their journal; repeated/no-frame paths do not. A previous
     * generation's allowance cannot fund this freshly admitted tail. */
    const uint64_t late[] = {48 + 80, 157 + 80, 157 + 126 + 192 + 80,
                             157 + 170 + 192 + 80};
    unsigned i;
    for (i = 0; i < 4; ++i)
        if (prior.consumed == late[i]) {
            source_tail_paths |= 1u << i; break;
        }
    CHECK(i < 4);
}

static void
refuse_fresh_source(wl_col_session_t *session)
{
    CHECK(session->base.source_c1_admission && !session->join_batch_bytes
        && !session->controlled_step);
    ++fresh_source_reads;
    wl_session_testhook_refuse_source_read(1);
}

static void
test_default_source_admission(void)
{
    source_tail_paths = 0;
    for (unsigned observed = 0; observed < 2; ++observed) {
        fixture_t f;
        fixture_init(&f, false, false, observed, true, false);
        wl_col_session_t *session = (wl_col_session_t *)f.session;
        CHECK(f.session->source_c1_admission && !session->join_batch_bytes
            && !f.raw->source_c1_admission);
        source_image_t before[3];
        for (unsigned i = 0; i < 3; ++i) before[i] = image(f.session, i);
        uint64_t reserved = wl_columnar_memory_reserved(
            wl_columnar_memory_governor_ref_get(f.governor));
        fresh_source_reads = 0;
        wl_columnar_session_test_before_fresh_shape = refuse_fresh_source;
        CHECK(finish_step(f.session) == EINVAL);
        wl_columnar_session_test_before_fresh_shape = NULL;
        wl_session_testhook_refuse_source_read(0);
        CHECK(fresh_source_reads == 1 && !session->controlled_step
            && !session->cleanup_active && !session->cleanup_pending
            && !session_find_rel(session, "output") && !f.events.count);
        CHECK(!wl_evaluation_control_active_attempt_id(f.control));
        wl_evaluation_control_report_t report;
        CHECK(wl_evaluation_control_report(f.control, &report) == ENOENT);
        CHECK(reserved == wl_columnar_memory_reserved(
                wl_columnar_memory_governor_ref_get(f.governor)));
        for (unsigned i = 0; i < 3; ++i)
            unchanged(f.session, i, &before[i], true);
        wl_columnar_session_test_source_tail = observe_source_tail;
        CHECK(!finish_step(f.session) && !finish_step(f.raw));
        wl_columnar_session_test_source_tail = NULL;
        capture_t expected = oracle(&f), actual = head_capture(f.session);
        CHECK(expected.count == 10);
        equal(&actual, &expected);
        if (observed) equal(&f.events, &expected);
        head_schema_equal(&f);
        fixture_destroy(&f);
    }
    CHECK(source_tail_paths == 15);
}

static void
test_source_route_classification(void)
{
    static const char *const programs[] = {
        ".decl a(x:int64)\n.decl output(x:int64)\noutput(x):-a(x).\n",
        ".decl a(x:int64)\n.decl b(x:int64)\n.decl c(x:int64)\n"
        ".decl output(x:int64)\n.decl extra(x:int64)\n"
        "output(x):-a(x),b(x),c(x).\nextra(x):-a(x).\n",
        ".decl a(x:int64)\n.decl b(x:int64)\n.decl c(x:int64)\n"
        ".decl output(x:int64)\n.decl r(x:int64)\n"
        "output(x):-a(x),b(x),c(x).\nr(x):-a(x).\nr(x):-r(x),b(x).\n"
    };
    for (unsigned shape = 0; shape < 3; ++shape)
        for (unsigned workers = 1; workers <= 2; ++workers) {
            wirelog_error_t error;
            wirelog_program_t *program = wirelog_parse_string(programs[shape],
                    &error);
            wl_plan_t *plan = NULL;
            CHECK(program && !wl_plan_from_program(program, &plan));
            bool lftj = false, recursive = false;
            for (uint32_t si = 0; si < plan->stratum_count; ++si) {
                const wl_plan_stratum_t *stratum = &plan->strata[si];
                recursive |= stratum->is_recursive;
                for (uint32_t ri = 0; ri < stratum->relation_count; ++ri)
                    for (uint32_t oi = 0; oi < stratum->relations[ri].op_count;
                        ++oi)
                        lftj |= stratum->relations[ri].ops[oi].op ==
                            WL_PLAN_OP_LFTJ;
            }
            CHECK(lftj == (shape != 0) && recursive == (shape == 2));
            wl_evaluation_control_t *control = NULL;
            CHECK(!wl_evaluation_control_create(0, &control));
            wl_session_options_t options;
            wl_session_options_init(&options);
            options.evaluation_control = control;
            wl_session_t *session = NULL;
            CHECK(!wl_session_create_with_options(wl_backend_columnar(), plan,
                workers, &options, &session));
            CHECK(session->source_c1_admission == (shape == 1 && workers == 1));
            CHECK(!((wl_col_session_t *)session)->join_batch_bytes
                && !wl_evaluation_control_active_attempt_id(control));
            wl_evaluation_control_report_t report;
            CHECK(wl_evaluation_control_report(control, &report) == ENOENT);
            if (shape == 1 && workers == 1) {
                const char *names[] = {"a", "b", "c"};
                for (unsigned i = 0; i < 3; ++i)
                    CHECK(!wl_session_insert(session, names[i],
                        (int64_t[]){3, 1, 2, 2}, 4, 1));
                CHECK(!finish_step(session));
                for (unsigned i = 0; i < 2; ++i) {
                    const col_rel_t *out =
                        session_find_rel((wl_col_session_t *)session,
                            i ? "extra" : "output");
                    CHECK(out && out->nrows == 3 && out->ncols == 1);
                    for (uint32_t row = 0; row < 3; ++row)
                        CHECK(out->columns[0][row] == (int64_t)row + 1);
                }
            }
            CHECK(!wl_session_try_destroy(&session));
            wl_evaluation_control_release(control);
            wl_plan_free(plan); wirelog_program_free(program);
        }
}

static void
test_source_protected_worker_state(void)
{
    fixture_t f;
    fixture_init(&f, false, false, true, true, false);
    wl_col_session_t *session = (wl_col_session_t *)f.session;
    CHECK(f.session->source_c1_admission);
    atomic_uint_fast64_t shared;
    atomic_init(&shared, 19);
    session->join_output_shared_count = &shared;
    session->join_output_shared_limit = 1;
    CHECK(finish_step(f.session) == ENOTSUP);
    CHECK(!session_find_rel(session, "output") && !f.events.count
        && atomic_load_explicit(&shared, memory_order_acquire) == 19
        && !session->cleanup_active && !session->cleanup_pending);
    session->join_output_shared_count = NULL;
    CHECK(!finish_step(f.session));
    capture_t expected = oracle(&f), actual = head_capture(f.session);
    equal(&actual, &expected); equal(&f.events, &expected);
    fixture_destroy(&f);
}

static void
configure_native(const char *name, const char *value)
{
#ifdef _WIN32
    CHECK(!_putenv_s(name, value ? value : ""));
#else
    CHECK(value ? !setenv(name, value, 1) : !unsetenv(name));
#endif
}

typedef struct { unsigned count, mask; } policy_capture_t;
static bool policy_batch, policy_strict;
static unsigned policy_depth_mask, policy_names_mask;

static void
policy_delta(const char *name, const int64_t *row, uint32_t width, int diff,
    void *data)
{
    if (strcmp(name, "output")) return;
    policy_capture_t *capture = data;
    CHECK(width == 1 && diff == 1 && row[0] >= 1 && row[0] <= 4);
    ++capture->count; capture->mask |= 1u << (unsigned)(row[0] - 1);
}

static void
policy_tuple(const char *name, const int64_t *row, uint32_t width, void *data)
{
    policy_delta(name, row, width, 1, data);
}

static void
policy_metadata_depth(wl_columnar_eval_plan_numeric_attempt_t *record)
{
    const wl_columnar_lftj_metadata_proof_t *proof = &record->lftj_metadata;
    if (proof->phase != WL_COLUMNAR_LFTJ_METADATA_HEADER
        && proof->phase != WL_COLUMNAR_LFTJ_METADATA_NAMES) return;
    CHECK(record->runtime_depth <= 1 && proof->op_index == record->cursor);
    unsigned bit = 1u << record->runtime_depth;
    if (proof->phase == WL_COLUMNAR_LFTJ_METADATA_HEADER) {
        policy_depth_mask |= bit;
        if (record->runtime_depth) {
            eval_stack_t *stack =
                wl_columnar_eval_stack_cleanup_stack(record->frame);
            CHECK(record->lftj.phase == WL_COLUMNAR_LFTJ_ATTEMPT_DONE
                && stack->top == 1 && stack->items[0].rel->nrows == 2
                && stack->items[0].rel->ncols == 1
                && stack->items[0].rel->columns[0][0] == 1
                && stack->items[0].rel->columns[0][1] == 2);
        }
    } else {
        policy_names_mask |= bit;
        CHECK(!policy_batch || !policy_strict);
        CHECK(record->session->join_batch_fallback_count ==
            (policy_batch ? record->runtime_depth + 1 : 0));
    }
}

static void
test_two_lftj_policy(void)
{
    const char *text = ".decl a(x:int64)\n.decl b(x:int64)\n"
        ".decl c(x:int64)\n.decl d(x:int64)\n.decl e(x:int64)\n"
        ".decl output(x:int64)\n"
        "output(x):-a(x),b(x),c(x).\noutput(x):-a(x),d(x),e(x).\n";
    const char *env_names[] = {"WIRELOG_JOIN_BATCH_BYTES",
                               "WIRELOG_JOIN_BATCH_STRICT"};
    char *saved[2] = {NULL, NULL};
    for (unsigned i = 0; i < 2; ++i) {
        const char *value = getenv(env_names[i]);
        if (value) {
            saved[i] = malloc(strlen(value) + 1); CHECK(saved[i]);
            memcpy(saved[i], value, strlen(value) + 1);
        }
    }
    for (unsigned batch = 0; batch < 2; ++batch)
        for (unsigned strict = 0; strict < 2; ++strict)
            for (unsigned observed = 0; observed < 2; ++observed)
                for (unsigned snapshot = 0; snapshot < 2; ++snapshot) {
                    configure_native(env_names[0], batch ? "64" : "0");
                    configure_native(env_names[1], strict ? "1" : "0");
                    wirelog_error_t error;
                    wirelog_program_t *program = wirelog_parse_string(text,
                            &error);
                    wl_plan_t *plan = NULL;
                    CHECK(program && !wl_plan_from_program(program, &plan));
                    unsigned lftj = 0, concat = 0;
                    for (uint32_t st = 0; st < plan->stratum_count; ++st)
                        for (uint32_t r =
                            0; r < plan->strata[st].relation_count;
                            ++r)
                            for (uint32_t op = 0;
                                op < plan->strata[st].relations[r].op_count;
                                ++op){
                                wl_plan_op_type_t kind =
                                    plan->strata[st].relations[r].ops[op].op;
                                lftj += kind == WL_PLAN_OP_LFTJ;
                                concat += kind == WL_PLAN_OP_CONCAT;
                            }
                    CHECK(lftj == 2 && concat == 1);
                    wl_evaluation_control_t *control = NULL;
                    CHECK(!wl_evaluation_control_create(0, &control));
                    wl_session_options_t options;
                    wl_session_options_init(&options);
                    options.evaluation_control = control;
                    wl_session_t *session = NULL, *raw = NULL;
                    CHECK(!wl_session_create_with_options(wl_backend_columnar(),
                        plan, 1,
                        &options, &session)
                        && !wl_session_create(wl_backend_columnar(), plan, 1,
                        &raw));
                    /* Ordinary JOIN cap is not an LFTJ output cap. */
                    ((wl_col_session_t *)session)->join_output_limit = 1;
                    ((wl_col_session_t *)raw)->join_output_limit = 1;
                    policy_capture_t events = {0}, tuples = {0};
                    if (observed) wl_session_set_delta_cb(session, policy_delta,
                            &events);
                    const char *names[] = {"a", "b", "c", "d", "e"};
                    const int64_t values[][4] = {{1, 2, 3, 4}, {1, 2}, {2, 1},
                                                 {3, 4}, {4, 3}};
                    for (unsigned i = 0; i < 5; ++i) {
                        CHECK(!wl_session_insert(session, names[i], values[i],
                            i ? 2 : 4, 1)
                            && !wl_session_insert(raw, names[i], values[i],
                            i ? 2 : 4, 1));
                    }
                    wl_log_thresholds[WL_LOG_SEC_JOIN] = WL_LOG_WARN;
                    policy_batch = batch; policy_strict = strict;
                    policy_depth_mask = policy_names_mask = 0;
                    wl_columnar_eval_plan_test_lftj_metadata_checkpoint =
                        policy_metadata_depth;
                    int rc = snapshot ? wl_session_snapshot(session,
                            policy_tuple, &tuples)
                        : finish_step(session);
                    wl_columnar_eval_plan_test_lftj_metadata_checkpoint = NULL;
                    bool refused = batch && strict;
                    if (rc != (refused ? ENOTSUP : 0)) fprintf(stderr,
                            "policy batch=%u strict=%u observed=%u snapshot=%u rc=%d depth=%u names=%u\n",
                            batch, strict, observed, snapshot, rc,
                            policy_depth_mask, policy_names_mask);
                    CHECK(rc == (refused ? ENOTSUP : 0));
                    CHECK(finish_step(raw) == rc);
                    CHECK(policy_depth_mask == (refused ? 1u : 3u)
                        && policy_names_mask == (refused ? 0u : 3u));
                    wl_col_session_t *actual = (wl_col_session_t *)session;
                    wl_col_session_t *reference = (wl_col_session_t *)raw;
                    CHECK(actual->join_batch_fallback_count == (batch &&
                        !strict ? 2u : 0u)
                        && reference->join_batch_fallback_count ==
                        actual->join_batch_fallback_count);
                    if (batch &&
                        !strict) CHECK(actual->join_batch_last_reason ==
                            COL_JOIN_BATCH_EXCLUDED_LFTJ);
                    if (refused) CHECK(!events.count && !tuples.count);
                    else {
                        col_rel_t *out = session_find_rel(actual, "output");
                        col_rel_t *expected = session_find_rel(reference,
                                "output");
                        CHECK(out && expected && out->nrows == 4 &&
                            expected->nrows == 4
                            && out->ncols == 1 && expected->ncols == 1);
                        for (unsigned row = 0; row < 4; ++row)
                            CHECK(out->columns[0][row] == (int64_t)row + 1
                                && expected->columns[0][row] ==
                                out->columns[0][row]);
                        CHECK(!strcmp(out->col_names[0], expected->col_names[0])
                            && out->schema.n_children ==
                            expected->schema.n_children);
                        if (observed) CHECK(events.count == 4 &&
                                events.mask == 15);
                        if (snapshot) CHECK(tuples.count == 4 &&
                                tuples.mask == 15);
                        unsigned count = actual->join_batch_fallback_count;
                        CHECK(!finish_step(session) &&
                            actual->join_batch_fallback_count == count);
                    }
                    CHECK(!actual->sarr_count && !actual->cleanup_active &&
                        !actual->cleanup_pending);
                    CHECK(!wl_session_try_destroy(&session) &&
                        !wl_session_try_destroy(&raw));
                    wl_evaluation_control_release(control); wl_plan_free(plan);
                    wirelog_program_free(program);
                }
    for (unsigned i = 0; i < 2; ++i) {
        configure_native(env_names[i], saved[i]); free(saved[i]);
    }
}

static void
native_fixture_init(fixture_t *f, bool observed, bool batch)
{
    const char *names[] = {"WIRELOG_JOIN_BATCH_BYTES",
                           "WIRELOG_JOIN_BATCH_STRICT"};
    char *saved[2] = {NULL, NULL};
    for (unsigned i = 0; i < 2; ++i) {
        const char *value = getenv(names[i]);
        if (value) {
            saved[i] = malloc(strlen(value) + 1);
            CHECK(saved[i]);
            memcpy(saved[i], value, strlen(value) + 1);
        }
        configure_native(names[i], i ? "0" : batch ? "64" : "0");
    }
    fixture_init(f, true, false, observed, true, false);
    for (unsigned i = 0; i < 2; ++i) {
        configure_native(names[i], saved[i]);
        free(saved[i]);
    }
}

typedef struct {
    fixture_t *fixture;
    bool ended;
    bool refuse_funding, successor;
    bool owner_probed;
    unsigned target;
    unsigned funding_refusals;
    unsigned initializer_mask;
    uintptr_t initializer_identity;
    uint64_t copy_cut;
    bool copy_refusal_observed;
    size_t ack_cut;
    bool ack_refused;
    uint64_t successor_id;
    wl_evaluation_control_report_t frozen;
} native_source_test_t;

static native_source_test_t *native_source;

static void
end_native_original(wl_evaluation_control_t *control,
    const wl_columnar_lftj_attempt_t *attempt)
{
    native_source_test_t *test = native_source;
    CHECK(test && control == test->fixture->control);
    if (test->ended) return;
    bool ready = false;
    switch (test->target) {
    case 0:
        ready = attempt->phase == WL_COLUMNAR_LFTJ_ATTEMPT_COPY
            && attempt->inputs && attempt->inputs[0].copy_cell;
        break;
    case 1:
        ready = attempt->phase == WL_COLUMNAR_LFTJ_ATTEMPT_SORT
            && (attempt->inputs[0].sort_run || attempt->inputs[0].sort_copying);
        break;
    case 2:
        ready = attempt->phase == WL_COLUMNAR_LFTJ_ATTEMPT_JOIN
            && !attempt->output_pass
            && attempt->join_phase == WL_COLUMNAR_LFTJ_JOIN_SEEK_SEARCH
            && attempt->seek_lo < attempt->seek_hi;
        break;
    case 3:
        ready = attempt->phase == WL_COLUMNAR_LFTJ_ATTEMPT_JOIN
            && !attempt->output_pass && attempt->output_rows
            && attempt->join_phase == WL_COLUMNAR_LFTJ_JOIN_PRODUCT_COUNT;
        break;
    case 4:
        ready = attempt->phase == WL_COLUMNAR_LFTJ_ATTEMPT_OUTPUT_BEGIN
            && attempt->output_owned && attempt->output &&
            !attempt->writer_active;
        break;
    case 5:
        ready = attempt->phase == WL_COLUMNAR_LFTJ_ATTEMPT_JOIN
            && attempt->output_pass && attempt->output_written
            && attempt->writer_active && attempt->fill_col
            && attempt->join_phase == WL_COLUMNAR_LFTJ_JOIN_PRODUCT_EMIT;
        break;
    case 6:
        ready = attempt->phase == WL_COLUMNAR_LFTJ_ATTEMPT_OUTPUT_END
            && attempt->writer_active && attempt->output_written == 10;
        break;
    default: CHECK(false);
    }
    if (!ready) return;
    uint64_t id = wl_evaluation_control_active_attempt_id(control);
    wl_evaluation_control_attempt_finish_result_t ended =
        wl_evaluation_control_finish_attempt(control,
            test->fixture->session->operation_admission, id, 0, 0);
    CHECK(!ended.protocol && ended.report_valid && ended.report.consumed
        && !ended.report.result);
    test->frozen = ended.report;
    test->ended = true;
    if (test->target == 0) {
        CHECK(attempt->inputs[0].copy_cell == 1);
        test->copy_cut = attempt->inputs[0].copy_cell;
    }
    test->initializer_identity = (uintptr_t)&attempt->retirement_initializer;
    if (test->successor) {
        CHECK(!wl_evaluation_control_reset(control));
        wl_evaluation_control_attempt_begin_result_t next =
            wl_evaluation_control_begin_attempt(control,
                test->fixture->session->operation_admission);
        CHECK(!next.protocol && next.attempt_id != id);
        test->successor_id = next.attempt_id;
    }
}

static void
native_initializer_checkpoint(
    wl_columnar_relation_scalar_retirement_initializer_t *initializer,
    wl_evaluation_control_t *funding, unsigned api)
{
    native_source_test_t *test = native_source;
    CHECK(test);
    if (!test->ended ||
        (uintptr_t)initializer != test->initializer_identity) return;
    CHECK(api >= 1 && api <= 4 && funding != test->fixture->control
        && wl_evaluation_control_active_attempt_id(funding));
    test->initializer_mask |= 1u << api;
}

static void
verify_copy_refusal(const wl_col_session_t *session,
    wl_columnar_eval_serial_framed_host_action_t action,
    wl_evaluation_control_t *funding, int protocol)
{
    (void)action; (void)funding; (void)protocol;
    native_source_test_t *test = native_source;
    CHECK(test && session == (wl_col_session_t *)test->fixture->session);
    if (!test->ended || !test->copy_cut || test->copy_refusal_observed
        || !session->cleanup_active) return;
    wl_columnar_eval_serial_framed_attempt_t *ctx = NULL;
    if (wl_columnar_eval_stack_framed_context(session->cleanup_active,
        (wl_col_session_t *)session, &ctx)) return;
    const wl_columnar_lftj_attempt_t *a = &ctx->child.lftj;
    CHECK(a->identity == a && a->phase == WL_COLUMNAR_LFTJ_ATTEMPT_RELEASE
        && a->inputs && a->inputs[0].copy_cell == test->copy_cut);
    test->copy_refusal_observed = true;
}

static uint64_t
refuse_native_funding(const wl_col_session_t *session,
    wl_columnar_eval_serial_framed_host_action_t action, uint64_t limit)
{
    native_source_test_t *test = native_source;
    CHECK(test && session == (wl_col_session_t *)test->fixture->session);
    if (test->ended && test->refuse_funding && !test->funding_refusals
        && action == WL_COLUMNAR_EVAL_SERIAL_FRAMED_NATIVE_CLEANUP) {
        ++test->funding_refusals;
        return 1;
    }
    return limit;
}

static void
refuse_native_ack(wl_columnar_eval_plan_numeric_attempt_t *n,
    wl_evaluation_control_t *funding, uint64_t id, size_t offset)
{
    native_source_test_t *test = native_source;
    CHECK(test);
    if (!test->ended || test->ack_refused || offset != test->ack_cut) return;
    CHECK(n->control == test->fixture->control && n->composed_busy
        && n->phase == WL_COLUMNAR_EVAL_PLAN_NUMERIC_COMPOSE_DONE
        && funding != n->control
        && !wl_columnar_eval_stack_numeric_owner(n->frame, n));
    uint64_t before = 0, after = 0;
    CHECK(!wl_evaluation_control_test_active_consumed(funding, id, &before)
        && wl_columnar_eval_plan_numeric_composed_attempt_ack(n, funding,
        id) == EBUSY
        && !wl_evaluation_control_test_active_consumed(funding, id, &after)
        && before == after);
    test->ack_refused = true;
    wl_evaluation_control_request_cancel(funding);
}

static void
test_native_owner_boundaries(wl_columnar_eval_serial_framed_attempt_t *ctx)
{
    /* A real paused owner supplies provenance. Calls below are component
     * funding/negative probes; they do not synthesize a public scheduler. */
    wl_columnar_eval_plan_numeric_attempt_t *n = &ctx->child;
    CHECK(n->semantic_result
        && n->phase == WL_COLUMNAR_EVAL_PLAN_NUMERIC_COMPOSE_LFTJ_CHILD
        && n->lftj.phase == WL_COLUMNAR_LFTJ_ATTEMPT_RELEASE);
    uint64_t proof = 80 + 64 + (ctx->private_bindings ? 104 : 48)
        + (wl_columnar_eval_stack_cleanup_receipt_key_protected(ctx->frame)
        ? 112 : 72);
    const unsigned ends[] = {31, 32, 39, 40};
    for (unsigned i = 0; i < sizeof(ends) / sizeof(ends[0]); ++i) {
        wl_columnar_eval_plan_numeric_attempt_t before = *n;
        wl_evaluation_control_t *funding = NULL;
        int owner = 0;
        CHECK(!wl_evaluation_control_create(proof + ends[i], &funding)
            && !wl_evaluation_control_attach(funding, &owner)
            && !wl_evaluation_control_begin(funding, &owner));
        uint64_t id = wl_evaluation_control_active_attempt_id(funding);
        CHECK(wl_columnar_eval_plan_numeric_join_cleanup_step(ctx, funding, id)
            == WL_EVALUATION_CONTROL_WORK_LIMIT);
        CHECK(!memcmp(n, &before, sizeof(before)));
        CHECK(wl_evaluation_control_finish(funding, &owner, 0, 0)
            == WL_EVALUATION_CONTROL_WORK_LIMIT);
        wl_evaluation_control_report_t report;
        CHECK(!wl_evaluation_control_report(funding, &report)
            && report.consumed == proof + (i == 0 ? 0 : i == 3 ? 40 : 32));
        CHECK(!wl_evaluation_control_detach(funding, &owner));
        wl_evaluation_control_release(funding);
    }
    for (unsigned variant = 0; variant < 13; ++variant) {
        wl_columnar_lftj_attempt_t original = n->lftj;
        wl_columnar_eval_plan_numeric_phase_t phase = n->phase;
        wl_columnar_eval_plan_numeric_phase_t pending = n->pending_action;
        if (variant == 0) n->lftj.identity = &original;
        if (variant == 1) n->lftj.numeric_owner = NULL;
        if (variant == 2) n->lftj.thread_valid = false;
        if (variant == 3) n->lftj.busy = true;
        if (variant == 4) n->lftj.metadata = NULL;
        if (variant == 5) n->lftj.phase = WL_COLUMNAR_LFTJ_ATTEMPT_DONE;
        if (variant == 6) {
            n->phase = WL_COLUMNAR_EVAL_PLAN_NUMERIC_COMPOSE_PENDING;
            n->pending_action =
                WL_COLUMNAR_EVAL_PLAN_NUMERIC_COMPOSE_UNARY_CHILD;
        }
        if (variant == 7) ++n->lftj.attempt_id;
        if (variant == 8) n->lftj.frame = NULL;
        if (variant == 9) n->lftj.session = NULL;
        if (variant == 10) n->lftj.control = NULL;
        if (variant == 11) n->lftj.cleanup_cursor = n->lftj.input_count + 1;
        if (variant == 12) n->lftj.cleanup_input_stage = 4;
        wl_columnar_eval_plan_numeric_attempt_t before = *n;
        int owner = 0;
        wl_evaluation_control_t *funding = NULL;
        CHECK(!wl_evaluation_control_create(0, &funding)
            && !wl_evaluation_control_attach(funding, &owner)
            && !wl_evaluation_control_begin(funding, &owner));
        int rc = wl_columnar_eval_plan_numeric_join_cleanup_step(ctx, funding,
                wl_evaluation_control_active_attempt_id(funding));
        CHECK(rc == (variant == 3 ? EBUSY : EINVAL));
        CHECK(!memcmp(n, &before, sizeof(before)));
        CHECK(!wl_evaluation_control_finish(funding, &owner, 0, 0)
            && !wl_evaluation_control_detach(funding, &owner));
        wl_evaluation_control_release(funding);
        n->lftj = original;
        n->phase = phase; n->pending_action = pending;
    }
    wl_columnar_eval_plan_numeric_attempt_t before = *n;
    CHECK(wl_columnar_eval_plan_numeric_join_cleanup_step(ctx,
        ctx->control, ctx->attempt_id) == EINVAL);
    CHECK(!memcmp(n, &before, sizeof(before)));
    int owner = 0;
    wl_evaluation_control_t *funding = NULL;
    CHECK(!wl_evaluation_control_create(0, &funding)
        && !wl_evaluation_control_attach(funding, &owner)
        && !wl_evaluation_control_begin(funding, &owner));
    uint64_t stale_id = wl_evaluation_control_active_attempt_id(funding);
    CHECK(!wl_evaluation_control_finish(funding, &owner, 0, 0)
        && !wl_evaluation_control_reset(funding)
        && !wl_evaluation_control_begin(funding, &owner));
    uint64_t id = wl_evaluation_control_active_attempt_id(funding);
    CHECK(id != stale_id && wl_columnar_eval_plan_numeric_join_cleanup_step(ctx,
        funding, stale_id) == EINVAL && !memcmp(n, &before, sizeof(before)));
    uint64_t used = UINT64_MAX;
    CHECK(!wl_evaluation_control_test_active_consumed(funding, id,
        &used) && !used);
    wl_columnar_eval_serial_framed_attempt_t *copy = malloc(sizeof(*copy));
    CHECK(copy); *copy = *ctx;
    CHECK(wl_columnar_eval_plan_numeric_join_cleanup_step(copy, funding,
        id) == EINVAL
        && !memcmp(n, &before, sizeof(before)));
    free(copy);
    CHECK(!wl_evaluation_control_finish(funding, &owner, 0, 0)
        && !wl_evaluation_control_detach(funding, &owner));
    wl_evaluation_control_release(funding);
}

static void
test_native_cleanup(void)
{
    const size_t ack_cuts[] = {SIZE_MAX, 0, 1024,
                               sizeof(wl_columnar_lftj_attempt_t)};
    for (unsigned batch = 0; batch < 2; ++batch)
        for (unsigned scenario = 0; scenario < 9; ++scenario)
            for (unsigned observed = 0; observed < 2; ++observed)
                for (unsigned snapshot = 0; snapshot < 2; ++snapshot) {
                    fixture_t f;
                    native_fixture_init(&f, observed, batch);
                    CHECK(f.session->source_c1_admission
                        && ((wl_col_session_t *)f.session)->join_batch_bytes ==
                        (batch ? 64u : 0u));
                    source_image_t sources[3];
                    for (unsigned i = 0; i < 3;
                        ++i) sources[i] = image(f.session, i);
                    wl_columnar_memory_governor_t *governor =
                        wl_columnar_memory_governor_ref_get(f.governor);
                    uint64_t reserved = wl_columnar_memory_reserved(governor);
                    wl_columnar_memory_reservation_t foreign;
                    wl_columnar_memory_reservation_init(&foreign);
                    CHECK(wl_columnar_memory_reserve_checked(governor, 4096,
                        &foreign)
                        == WL_COLUMNAR_MEMORY_ADMISSION_OK);
                    native_source_test_t test = {.fixture = &f,
                                                 .target = scenario <
                                                     7 ? scenario : scenario ==
                                                     7 ? 0u : 5u,
                                                 .refuse_funding = scenario !=
                                                     7,
                                                 .successor = scenario == 8,
                                                 .ack_cut = ack_cuts[scenario %
                                                         4]};
                    native_source = &test;
                    wl_columnar_lftj_test_attempt_checkpoint =
                        end_native_original;
                    wl_columnar_session_test_framed_grant_finished =
                        verify_copy_refusal;
                    wl_columnar_eval_plan_test_lftj_ack_checkpoint =
                        refuse_native_ack;
                    wl_columnar_session_test_framed_grant_limit =
                        refuse_native_funding;
                    wl_columnar_relation_scalar_retirement_init_test_checkpoint
                        =
                        native_initializer_checkpoint;
                    capture_t captured = {0};
                    int rc = EAGAIN;
                    if (snapshot) rc = wl_session_snapshot(f.session, on_tuple,
                                &captured);
                    else {
                        for (unsigned i = 0; i < 1000000 && rc == EAGAIN; ++i) {
                            rc = wl_session_step(f.session);
                            uint64_t active =
                                wl_evaluation_control_active_attempt_id(
                                f.control);
                            if (test.ended) CHECK(active == test.successor_id);
                            else if (rc == EAGAIN && !active) {
                                uint64_t binding[10];
                                wl_controlled_step_state_t state =
                                    f.session->backend->
                                    session_controlled_step_state(f.session);
                                CHECK(state ==
                                    WL_CONTROLLED_STEP_NATIVE_ERROR_CLEANUP_PENDING
                                    || (state == WL_CONTROLLED_STEP_PENDING
                                    && !
                                    wl_columnar_session_test_metadata_bind_view(
                                        COL_SESSION(f.session), binding)
                                    && binding[0] == 2 && binding[1] == 4
                                    && !binding[4] && !binding[5]));
                            }
                            if (test.ended && !scenario && !observed &&
                                !test.owner_probed) {
                                wl_col_session_t *session =
                                    (wl_col_session_t *)f.session;
                                wl_columnar_eval_serial_framed_attempt_t *ctx =
                                    NULL;
                                if (wl_columnar_session_test_native_error_phase(
                                        session)
                                    == WL_COLUMNAR_SESSION_NATIVE_ERROR_CHILD
                                    && !wl_columnar_eval_stack_framed_context(
                                        session->cleanup_active,
                                        session, &ctx)
                                    && ctx->phase ==
                                    WL_COLUMNAR_EVAL_SERIAL_FRAMED_CHILD
                                    && ctx->child.semantic_result
                                    && ctx->child.phase ==
                                    WL_COLUMNAR_EVAL_PLAN_NUMERIC_COMPOSE_LFTJ_CHILD
                                    && ctx->child.lftj.phase ==
                                    WL_COLUMNAR_LFTJ_ATTEMPT_RELEASE) {
                                    test_native_owner_boundaries(ctx);
                                    test.owner_probed = true;
                                }
                            }
                        }
                    }
                    wl_columnar_session_test_framed_grant_limit = NULL;
                    wl_columnar_session_test_framed_grant_finished = NULL;
                    wl_columnar_eval_plan_test_lftj_ack_checkpoint = NULL;
                    CHECK(test.ack_refused);
                    wl_columnar_lftj_test_attempt_checkpoint = NULL;
                    CHECK(!test.copy_cut || test.copy_refusal_observed);
                    wl_columnar_relation_scalar_retirement_init_test_checkpoint
                        =
                        NULL;
                    if (!test.ended ||
                        test.funding_refusals != test.refuse_funding ||
                        rc != EINVAL)
                        fprintf(stderr,
                            "native scenario=%u observed=%u snapshot=%u ended=%u funding=%u rc=%d\n",
                            scenario, observed, snapshot, test.ended,
                            test.funding_refusals, rc);
                    CHECK(test.ended &&
                        test.funding_refusals == test.refuse_funding &&
                        rc == EINVAL);
                    CHECK(test.initializer_mask ==
                        (test.target >= 4 ? 30u : 0u));
                    if (!scenario && !observed &&
                        !snapshot) CHECK(test.owner_probed);
                    CHECK(!captured.count && !f.events.count
                        && !session_find_rel((wl_col_session_t *)f.session,
                        "output"));
                    CHECK(wl_columnar_memory_reserved(governor) ==
                        reserved + 4096
                        && foreign.governor == governor && foreign.bytes == 4096
                        && atomic_load_explicit(&foreign.state,
                        memory_order_acquire)
                        == WL_COLUMNAR_MEMORY_RESERVATION_RESERVED);
                    for (unsigned i = 0; i < 3; ++i)
                        unchanged(f.session, i, &sources[i], true);
                    wl_evaluation_control_report_t report;
                    CHECK(!wl_evaluation_control_report(f.control, &report));
                    CHECK(report.attempt_id == test.frozen.attempt_id
                        && report.consumed == test.frozen.consumed
                        && report.result == test.frozen.result
                        && report.limit == test.frozen.limit
                        && report.stop_reason == test.frozen.stop_reason
                        && report.execution_status ==
                        test.frozen.execution_status
                        && report.cleanup_status == test.frozen.cleanup_status);
                    if (test.successor_id) {
                        uint64_t consumed = UINT64_MAX;
                        CHECK(wl_evaluation_control_active_attempt_id(
                                f.control) ==
                            test.successor_id
                            && !wl_evaluation_control_test_active_consumed(
                                f.control,
                                test.successor_id, &consumed) && !consumed);
                        wl_session_t *slot = f.session;
                        CHECK(wl_session_try_destroy(&slot) == EBUSY &&
                            slot == f.session);
                        wl_evaluation_control_attempt_finish_result_t ended =
                            wl_evaluation_control_finish_attempt(f.control,
                                f.session->operation_admission,
                                test.successor_id,
                                0, 0);
                        CHECK(!ended.protocol && ended.report_valid &&
                            !ended.report.consumed
                            && !ended.report.result);
                    }
                    CHECK(!wl_evaluation_control_reset(f.control));
                    captured.count = 0;
                    CHECK(!drive(&f, snapshot, &captured));
                    capture_t expected = oracle(&f),
                        actual = head_capture(f.session);
                    equal(&actual, &expected);
                    if (snapshot) equal(&captured, &expected);
                    if (observed) equal(&f.events, &expected);
                    CHECK(wl_columnar_memory_rollback(&foreign));
                    native_source = NULL;
                    fixture_destroy(&f);
                }
}

static wl_columnar_lftj_metadata_phase_t native_metadata_target;
static uint32_t native_metadata_depth;

static void
end_metadata_between_activations(const wl_col_session_t *session,
    wl_columnar_eval_serial_framed_host_action_t action,
    wl_evaluation_control_t *funding, int protocol)
{
    (void)funding;
    native_source_test_t *test = native_source;
    CHECK(test && session == (wl_col_session_t *)test->fixture->session);
    if (test->ended || protocol || action !=
        WL_COLUMNAR_EVAL_SERIAL_FRAMED_ADVANCE || !session->cleanup_active)
        return;
    wl_columnar_eval_serial_framed_attempt_t *ctx = NULL;
    if (wl_columnar_eval_stack_framed_context(session->cleanup_active,
        (wl_col_session_t *)session, &ctx) || !ctx->child_bound) return;
    const wl_columnar_eval_plan_numeric_attempt_t *n = &ctx->child;
    if ((n->phase != WL_COLUMNAR_EVAL_PLAN_NUMERIC_COMPOSE_PREFLIGHT_LFTJ
        && n->phase != WL_COLUMNAR_EVAL_PLAN_NUMERIC_COMPOSE_LFTJ_BEGIN)
        || n->runtime_depth != native_metadata_depth
        || (!native_metadata_depth && n->lftj.identity)
        || n->lftj_metadata.phase != native_metadata_target
        || (native_metadata_target == WL_COLUMNAR_LFTJ_METADATA_NAMES
        && n->lftj_metadata.name_index != 1)) return;
    CHECK(!n->composed_busy);
    if (native_metadata_depth) {
        eval_stack_t *stack = wl_columnar_eval_stack_cleanup_stack(n->frame);
        CHECK(native_metadata_depth == 1 && stack->top == 1
            && stack->items[0].owned && stack->items[0].rel->nrows == 2
            && stack->items[0].rel->ncols == 1
            && stack->items[0].rel->columns[0][0] == 1
            && stack->items[0].rel->columns[0][1] == 2
            && (n->lftj_metadata.phase == WL_COLUMNAR_LFTJ_METADATA_INSTALL
                ? !n->lftj.identity
                : n->lftj.identity == &n->lftj
            && n->lftj.phase == WL_COLUMNAR_LFTJ_ATTEMPT_DONE));
    }
    wl_evaluation_control_t *control = test->fixture->control;
    uint64_t id = wl_evaluation_control_active_attempt_id(control);
    wl_evaluation_control_attempt_finish_result_t ended =
        wl_evaluation_control_finish_attempt(control,
            test->fixture->session->operation_admission, id, 0, 0);
    CHECK(!ended.protocol && ended.report_valid && ended.report.consumed
        && !ended.report.result);
    test->frozen = ended.report;
    test->ended = true;
    if (test->successor) {
        CHECK(!wl_evaluation_control_reset(control));
        wl_evaluation_control_attempt_begin_result_t next =
            wl_evaluation_control_begin_attempt(control,
                test->fixture->session->operation_admission);
        CHECK(!next.protocol && next.attempt_id != id);
        test->successor_id = next.attempt_id;
    }
}

static void
test_native_metadata_boundaries(wl_columnar_eval_serial_framed_attempt_t *ctx)
{
    wl_columnar_eval_plan_numeric_attempt_t *n = &ctx->child;
    CHECK(!n->composed_busy && !n->lftj.identity);
    for (unsigned variant = 0; variant < 14; ++variant) {
        wl_columnar_lftj_metadata_proof_t saved = n->lftj_metadata;
        uint32_t cursor = n->cursor;
        bool dispatch = n->lftj_metadata_dispatch;
        if (variant == 0) n->lftj_metadata_dispatch = true;
        if (variant == 1) n->lftj_metadata.op_index = n->end;
        if (variant == 2) n->lftj_metadata.operation = NULL;
        if (variant == 3) ++n->cursor;
        if (variant ==
            4) n->lftj_metadata.phase = WL_COLUMNAR_LFTJ_METADATA_CONSUMED;
        if (variant >= 5 &&
            saved.phase == WL_COLUMNAR_LFTJ_METADATA_HEADER) continue;
        if (variant == 5) n->lftj_metadata.metadata = NULL;
        if (variant == 6) n->lftj_metadata.names = NULL;
        if (variant == 7) n->lftj_metadata.keys = NULL;
        if (variant == 8) n->lftj_metadata.name_index =
                saved.phase == WL_COLUMNAR_LFTJ_METADATA_NAMES ? saved.k : 0;
        if (variant == 9) {
            if (saved.phase < WL_COLUMNAR_LFTJ_METADATA_PREFIX) continue;
            n->lftj_metadata.prefix_cleared = !saved.prefix_cleared;
        }
        if (variant == 10) {
            if (saved.phase <= WL_COLUMNAR_LFTJ_METADATA_BIND_HEADER) continue;
            n->lftj_metadata.bindings = saved.bindings ? NULL :
                (const wl_columnar_eval_private_bindings_t *)ctx;
        }
        if (variant == 11) {
            if (saved.phase < WL_COLUMNAR_LFTJ_METADATA_PREFIX) continue;
            n->lftj_metadata.registry = NULL;
        }
        if (variant == 12) n->lftj_metadata.k = WL_LFTJ_MAX_K + 1;
        if (variant == 13) {
            if (saved.phase <= WL_COLUMNAR_LFTJ_METADATA_BIND_HEADER) continue;
            ++n->lftj_metadata.binding_generation;
        }
        wl_columnar_lftj_metadata_proof_t before = n->lftj_metadata;
        int cause = n->semantic_result, primary = ctx->primary_result;
        int owner = 0;
        wl_evaluation_control_t *funding = NULL;
        CHECK(!wl_evaluation_control_create(0, &funding)
            && !wl_evaluation_control_attach(funding, &owner)
            && !wl_evaluation_control_begin(funding, &owner));
        CHECK(wl_columnar_eval_plan_numeric_join_cleanup_step(ctx, funding,
            wl_evaluation_control_active_attempt_id(funding)) == EINVAL
            && !memcmp(&n->lftj_metadata, &before, sizeof(before))
            && n->semantic_result == cause && ctx->primary_result == primary
            && !n->composed_busy && !n->lftj.identity);
        CHECK(!wl_evaluation_control_finish(funding, &owner, 0, 0)
            && !wl_evaluation_control_detach(funding, &owner));
        wl_evaluation_control_release(funding);
        n->lftj_metadata = saved; n->cursor = cursor;
        n->lftj_metadata_dispatch = dispatch;
    }
    CHECK(wl_columnar_eval_plan_numeric_join_cleanup_step(ctx,
        ctx->control, ctx->attempt_id) == EINVAL);
    uint64_t proof = 80 + 64 + (ctx->private_bindings ? 104 : 48)
        + (wl_columnar_eval_stack_cleanup_receipt_key_protected(ctx->frame) ?
        112 : 72);
    const unsigned ends[] = {31, 32, 39, 40};
    for (unsigned i = 0; i < 4; ++i) {
        wl_columnar_lftj_metadata_proof_t before = n->lftj_metadata;
        int owner = 0;
        wl_evaluation_control_t *funding = NULL;
        CHECK(!wl_evaluation_control_create(proof + ends[i], &funding)
            && !wl_evaluation_control_attach(funding, &owner)
            && !wl_evaluation_control_begin(funding, &owner));
        CHECK(wl_columnar_eval_plan_numeric_join_cleanup_step(ctx, funding,
            wl_evaluation_control_active_attempt_id(funding)) ==
            WL_EVALUATION_CONTROL_WORK_LIMIT
            && !memcmp(&n->lftj_metadata, &before, sizeof(before))
            && !n->composed_busy && !n->lftj.identity);
        /* Forty pays genuine intent/redirect; the separate clear128 still
        * refuses. Earlier endpoints stop before that owned transition. */
        CHECK(i != 3 ||
            n->phase == WL_COLUMNAR_EVAL_PLAN_NUMERIC_COMPOSE_RELEASE);
        CHECK(wl_evaluation_control_finish(funding, &owner, 0, 0)
            == WL_EVALUATION_CONTROL_WORK_LIMIT);
        wl_evaluation_control_report_t report;
        CHECK(!wl_evaluation_control_report(funding, &report)
            && report.consumed == proof + (i == 0 ? 0 : i == 3 ? 40 : 32));
        CHECK(!wl_evaluation_control_detach(funding, &owner));
        wl_evaluation_control_release(funding);
    }
}

static void
test_metadata_native_cleanup(void)
{
    const wl_columnar_lftj_metadata_phase_t phases[] = {
        WL_COLUMNAR_LFTJ_METADATA_HEADER, WL_COLUMNAR_LFTJ_METADATA_NAMES,
        WL_COLUMNAR_LFTJ_METADATA_VALIDATED,
        WL_COLUMNAR_LFTJ_METADATA_BIND_HEADER,
        WL_COLUMNAR_LFTJ_METADATA_BIND_DYNAMIC,
        WL_COLUMNAR_LFTJ_METADATA_BIND_FINAL, WL_COLUMNAR_LFTJ_METADATA_PREFIX,
        WL_COLUMNAR_LFTJ_METADATA_INSTALL
    };
    for (unsigned phase = 0; phase < sizeof(phases)/sizeof(phases[0]); ++phase)
        for (unsigned batch = 0; batch < 2; ++batch)
            for (unsigned observed = 0; observed < 2; ++observed)
                for (unsigned snapshot = 0; snapshot < 2; ++snapshot) {
                    if (phases[phase] ==
                        WL_COLUMNAR_LFTJ_METADATA_BIND_DYNAMIC &&
                        !observed) continue;
                    fixture_t f;
                    native_fixture_init(&f, observed, batch);
                    source_image_t before[3];
                    for (unsigned i = 0; i < 3;
                        ++i) before[i] = image(f.session, i);
                    wl_columnar_memory_governor_t *g =
                        wl_columnar_memory_governor_ref_get(f.governor);
                    uint64_t reserved = wl_columnar_memory_reserved(g);
                    wl_columnar_memory_reservation_t foreign;
                    wl_columnar_memory_reservation_init(&foreign);
                    CHECK(wl_columnar_memory_reserve_checked(g, 4096, &foreign)
                        == WL_COLUMNAR_MEMORY_ADMISSION_OK);
                    native_source_test_t test = {.fixture = &f,
                                                 .refuse_funding = true,
                                                 .successor = phases[phase] ==
                                                     WL_COLUMNAR_LFTJ_METADATA_NAMES};
                    native_source = &test;
                    native_metadata_target = phases[phase];
                    wl_columnar_session_test_framed_grant_finished =
                        end_metadata_between_activations;
                    wl_columnar_session_test_framed_grant_limit =
                        refuse_native_funding;
                    capture_t captured = {0};
                    int rc = EAGAIN;
                    if (snapshot) rc = wl_session_snapshot(f.session, on_tuple,
                                &captured);
                    else for (unsigned turn = 0; turn < 2048 && rc == EAGAIN;
                            ++turn) {
                            rc = wl_session_step(f.session);
                            if (!batch && test.ended && !test.owner_probed) {
                                wl_col_session_t *session =
                                    (wl_col_session_t *)f.session;
                                wl_columnar_eval_serial_framed_attempt_t *ctx =
                                    NULL;
                                if (wl_columnar_session_test_native_error_phase(
                                        session)
                                    == WL_COLUMNAR_SESSION_NATIVE_ERROR_CHILD
                                    && !wl_columnar_eval_stack_framed_context(
                                        session->cleanup_active,
                                        session,
                                        &ctx) &&
                                    ctx->phase ==
                                    WL_COLUMNAR_EVAL_SERIAL_FRAMED_CHILD
                                    && (ctx->child.phase ==
                                    WL_COLUMNAR_EVAL_PLAN_NUMERIC_COMPOSE_PREFLIGHT_LFTJ
                                    || ctx->child.phase ==
                                    WL_COLUMNAR_EVAL_PLAN_NUMERIC_COMPOSE_LFTJ_BEGIN))
                                {
                                    test_native_metadata_boundaries(ctx);
                                    test.owner_probed = true;
                                }
                            }
                        }
                    wl_columnar_session_test_framed_grant_finished = NULL;
                    wl_columnar_session_test_framed_grant_limit = NULL;
                    if (!test.ended || test.funding_refusals != 1 ||
                        rc != EINVAL)
                        fprintf(stderr,
                            "metadata native phase=%u batch=%u observed=%u snapshot=%u ended=%u refusals=%u rc=%d\n",
                            (unsigned)phases[phase], batch, observed, snapshot,
                            (unsigned)test.ended, test.funding_refusals, rc);
                    CHECK(test.ended && test.funding_refusals == 1 &&
                        rc == EINVAL);
                    if (!batch && !snapshot) CHECK(test.owner_probed);
                    CHECK(!session_find_rel((wl_col_session_t *)f.session,
                        "output")
                        && !f.events.count && !captured.count
                        && wl_columnar_memory_reserved(g) == reserved + 4096
                        && foreign.governor == g && foreign.bytes == 4096
                        && atomic_load_explicit(&foreign.state,
                        memory_order_acquire)
                        == WL_COLUMNAR_MEMORY_RESERVATION_RESERVED);
                    for (unsigned i = 0; i < 3;
                        ++i) unchanged(f.session, i, &before[i], true);
                    wl_evaluation_control_report_t report;
                    CHECK(!wl_evaluation_control_report(f.control, &report)
                        && report.attempt_id == test.frozen.attempt_id
                        && report.limit == test.frozen.limit
                        && report.consumed == test.frozen.consumed
                        && report.result == test.frozen.result
                        && report.stop_reason == test.frozen.stop_reason
                        && report.execution_status ==
                        test.frozen.execution_status
                        && report.cleanup_status == test.frozen.cleanup_status);
                    if (test.successor_id) {
                        uint64_t used = UINT64_MAX;
                        CHECK(wl_evaluation_control_active_attempt_id(
                                f.control) == test.successor_id
                            && !wl_evaluation_control_test_active_consumed(
                                f.control,
                                test.successor_id, &used) && !used);
                        wl_session_t *slot = f.session;
                        CHECK(wl_session_try_destroy(&slot) == EBUSY &&
                            slot == f.session);
                        wl_evaluation_control_attempt_finish_result_t ended =
                            wl_evaluation_control_finish_attempt(f.control,
                                f.session->operation_admission,
                                test.successor_id, 0, 0);
                        CHECK(!ended.protocol && ended.report_valid &&
                            !ended.report.consumed);
                    }
                    CHECK(!wl_evaluation_control_reset(f.control));
                    captured.count = 0;
                    CHECK(!drive(&f, snapshot, &captured));
                    capture_t expected = oracle(&f),
                        actual = head_capture(f.session);
                    equal(&actual, &expected);
                    if (snapshot) equal(&captured, &expected);
                    if (observed) equal(&f.events, &expected);
                    CHECK(!finish_step(f.raw));
                    head_schema_equal(&f);
                    CHECK(wl_columnar_memory_rollback(&foreign));
                    native_source = NULL;
                    fixture_destroy(&f);
                }
}

static void
test_lftj_policy_error_order(unsigned batch_begin, unsigned batch_end)
{
    CHECK(batch_begin < batch_end && batch_end <= 2);
    for (unsigned batch = batch_begin; batch < batch_end; ++batch)
        for (unsigned strict = 0; strict < 2; ++strict)
            for (unsigned observed = 0; observed < 2; ++observed)
                for (unsigned snapshot = 0; snapshot < 2; ++snapshot)
                    for (unsigned mode = 0; mode < 10; ++mode) {
                        fixture_t f;
                        native_fixture_init(&f, observed, batch);
                        wl_log_thresholds[WL_LOG_SEC_JOIN] = WL_LOG_WARN;
                        wl_col_session_t *session =
                            (wl_col_session_t *)f.session;
                        wl_col_session_t *raw = (wl_col_session_t *)f.raw;
                        session->join_batch_strict = raw->join_batch_strict =
                            strict;
                        session->join_output_limit = raw->join_output_limit = 1;
                        wl_plan_op_t *op = (wl_plan_op_t *)
                            &f.plan->strata[0].relations[0].ops[0];
                        CHECK(op->op == WL_PLAN_OP_LFTJ);
                        wl_plan_op_lftj_t *metadata = op->opaque_data;
                        wl_plan_op_lftj_t saved = *metadata;
                        char *last_name = metadata->rel_names[2];
                        uint32_t last_key = metadata->key_cols[2];
                        uint32_t first_key = metadata->key_cols[0];
                        char *names[65]; uint32_t keys[65];
                        for (unsigned i = 0; i < 65; ++i) {
                            names[i] = saved.rel_names[i < 3 ? i : 0];
                            keys[i] = saved.key_cols[i < 3 ? i : 0];
                        }
                        if (!mode) op->opaque_data = NULL;
                        else if (mode == 1) metadata->k = 1;
                        else if (mode == 2) metadata->rel_names = NULL;
                        else if (mode == 3) metadata->key_cols = NULL;
                        else if (mode == 4) metadata->rel_names[2] = NULL;
                        else if (mode == 5) metadata->rel_names[2] = "missing";
                        else if (mode == 6) metadata->key_cols[2] = UINT32_MAX;
                        else if (mode == 7) {
                            metadata->k = 65; metadata->rel_names = names;
                            metadata->key_cols = keys;
                        }
                        if (mode == 9) {
                            metadata->rel_names[2] = NULL;
                            metadata->key_cols[0] = UINT32_MAX;
                        }
                        /* The reusable helper must remain policy-pure. */
                        (void)wl_columnar_lftj_metadata_header(op, session);
                        CHECK(!session->join_batch_fallback_count
                            && !session->join_batch_warned_reasons);
                        source_image_t before[3];
                        for (unsigned i = 0; i < 3;
                            ++i) before[i] = image(f.session, i);
                        bool minimal = mode >= 4;
                        int expected = minimal && batch && strict ? ENOTSUP
                            : mode == 8 ? 0 : mode == 4 ||
                            mode == 5 ? ENOENT : EINVAL;
                        capture_t captured = {0};
                        int rc = drive(&f, snapshot, &captured);
                        int raw_rc = finish_step(f.raw);
                        if (rc != expected || raw_rc != expected)
                            fprintf(stderr,
                                "policy order mode=%u batch=%u strict=%u observed=%u snapshot=%u rc=%d raw=%d expected=%d\n",
                                mode, batch, strict, observed, snapshot, rc,
                                raw_rc, expected);
                        CHECK(rc == expected && raw_rc == expected);
                        unsigned count = minimal && batch && !strict ? 1 : 0;
                        CHECK(session->join_batch_fallback_count == count
                            && raw->join_batch_fallback_count == count);
                        if (count) CHECK(session->join_batch_last_reason ==
                                COL_JOIN_BATCH_EXCLUDED_LFTJ
                                && raw->join_batch_last_reason ==
                                COL_JOIN_BATCH_EXCLUDED_LFTJ);
                        if (expected) CHECK(!captured.count && !f.events.count);
                        else {
                            capture_t literal = oracle(&f),
                                actual = head_capture(f.session);
                            CHECK(literal.count == 10);
                            equal(&actual, &literal);
                            if (observed) equal(&f.events, &literal);
                            if (snapshot) equal(&captured, &literal);
                            head_schema_equal(&f);
                        }
                        for (unsigned i = 0; i < 3;
                            ++i) unchanged(f.session, i, &before[i],
                                expected != 0);
                        /* Restore owned metadata before its real destructor. */
                        op->opaque_data = metadata; *metadata = saved;
                        metadata->rel_names[2] = last_name;
                        metadata->key_cols[2] = last_key;
                        metadata->key_cols[0] = first_key;
                        if (expected) {
                            session->join_batch_strict =
                                raw->join_batch_strict = false;
                            CHECK(!wl_evaluation_control_reset(f.control));
                            CHECK(!drive(&f, snapshot,
                                &captured) && !finish_step(f.raw));
                            capture_t literal = oracle(&f),
                                actual = head_capture(f.session);
                            CHECK(literal.count == 10);
                            equal(&actual, &literal);
                            if (observed) equal(&f.events, &literal);
                            if (snapshot) equal(&captured, &literal);
                            CHECK(session->join_batch_fallback_count ==
                                count + batch
                                && raw->join_batch_fallback_count ==
                                count + batch);
                        }
                        fixture_destroy(&f);
                    }
}

static void
test_second_lftj_metadata_cleanup(void)
{
    const char *text = ".decl a(x:int64)\n.decl b(x:int64)\n"
        ".decl c(x:int64)\n.decl d(x:int64)\n.decl e(x:int64)\n"
        ".decl output(x:int64)\n"
        "output(x):-a(x),b(x),c(x).\noutput(x):-a(x),d(x),e(x).\n";
    const wl_columnar_lftj_metadata_phase_t phases[] = {
        WL_COLUMNAR_LFTJ_METADATA_HEADER, WL_COLUMNAR_LFTJ_METADATA_NAMES,
        WL_COLUMNAR_LFTJ_METADATA_VALIDATED,
        WL_COLUMNAR_LFTJ_METADATA_BIND_HEADER,
        WL_COLUMNAR_LFTJ_METADATA_BIND_DYNAMIC,
        WL_COLUMNAR_LFTJ_METADATA_BIND_FINAL,
        WL_COLUMNAR_LFTJ_METADATA_PREFIX, WL_COLUMNAR_LFTJ_METADATA_INSTALL
    };
    for (unsigned batch = 0; batch < 2; ++batch)
        for (unsigned observed = 0; observed < 2; ++observed)
            for (unsigned snapshot = 0; snapshot < 2; ++snapshot)
                for (unsigned phase = 0;
                    phase < sizeof(phases)/sizeof(phases[0]); ++phase){
                    if (!observed &&
                        phases[phase] ==
                        WL_COLUMNAR_LFTJ_METADATA_BIND_DYNAMIC) continue;
                    fixture_t f = {0}; wirelog_error_t error;
                    f.program = wirelog_parse_string(text, &error);
                    CHECK(f.program && !wl_plan_from_program(f.program,
                        &f.plan));
                    CHECK(!wl_evaluation_control_create(0, &f.control));
                    wl_columnar_memory_resolution_t resolution = {
                        .budget_bytes = UINT64_C(512)<<20,
                            .usable_bytes = UINT64_C(512)<<20,
                            .mode = WL_COLUMNAR_MEMORY_MODE_ENFORCING
                    };
                    f.governor =
                        wl_columnar_memory_governor_ref_create(&resolution);
                    CHECK(f.governor);
                    wl_session_options_t options;
                    wl_session_options_init(&options);
                    options.evaluation_control = f.control;
                    options.memory_governor = f.governor;
                    CHECK(!wl_session_create_with_options(wl_backend_columnar(),
                        f.plan, 1,
                        &options, &f.session)
                        && !wl_session_create(wl_backend_columnar(), f.plan, 1,
                        &f.raw));
                    ((wl_col_session_t *)f.session)->join_batch_bytes =
                        batch ? 64 : 0;
                    ((wl_col_session_t *)f.raw)->join_batch_bytes =
                        batch ? 64 : 0;
                    ((wl_col_session_t *)f.session)->join_batch_strict = false;
                    ((wl_col_session_t *)f.raw)->join_batch_strict = false;
                    wl_log_thresholds[WL_LOG_SEC_JOIN] = WL_LOG_WARN;
                    policy_capture_t events = {0}, captured = {0};
                    if (observed) wl_session_set_delta_cb(f.session,
                            policy_delta, &events);
                    const char *names[] = {"a", "b", "c", "d", "e"};
                    const int64_t values[][4] = {{1, 2, 3, 4}, {1, 2}, {2, 1},
                                                 {3, 4}, {4, 3}};
                    for (unsigned i = 0; i < 5; ++i) {
                        CHECK(!wl_session_insert(f.session, names[i], values[i],
                            i ? 2 : 4, 1)
                            && !wl_session_insert(f.raw, names[i], values[i],
                            i ? 2 : 4, 1));
                    }
                    source_image_t before[5];
                    for (unsigned i = 0; i < 5;
                        ++i) before[i] = image(f.session, i);
                    wl_columnar_memory_governor_t *g =
                        wl_columnar_memory_governor_ref_get(f.governor);
                    uint64_t baseline = wl_columnar_memory_reserved(g);
                    wl_columnar_memory_reservation_t peer;
                    wl_columnar_memory_reservation_init(&peer);
                    CHECK(wl_columnar_memory_reserve_checked(g, 4096, &peer)
                        == WL_COLUMNAR_MEMORY_ADMISSION_OK);
                    native_source_test_t test = {.fixture = &f,
                                                 .refuse_funding = true,
                                                 .successor = phases[phase] ==
                                                     WL_COLUMNAR_LFTJ_METADATA_NAMES};
                    native_source = &test;
                    native_metadata_target = phases[phase];
                    native_metadata_depth = 1;
                    wl_columnar_session_test_framed_grant_finished =
                        end_metadata_between_activations;
                    wl_columnar_session_test_framed_grant_limit =
                        refuse_native_funding;
                    int rc = EAGAIN;
                    if (snapshot) rc = wl_session_snapshot(f.session,
                                policy_tuple, &captured);
                    else for (unsigned turn = 0; turn < 2048 && rc == EAGAIN;
                            ++turn)
                            rc = wl_session_step(f.session);
                    wl_columnar_session_test_framed_grant_finished = NULL;
                    wl_columnar_session_test_framed_grant_limit = NULL;
                    CHECK(test.ended && test.funding_refusals == 1 &&
                        rc == EINVAL
                        && !events.count && !captured.count
                        && !session_find_rel((wl_col_session_t *)f.session,
                        "output")
                        && wl_columnar_memory_reserved(g) == baseline + 4096
                        && peer.governor == g && peer.bytes == 4096);
                    unsigned recorded = batch ? phases[phase] ==
                        WL_COLUMNAR_LFTJ_METADATA_HEADER ? 1 : 2 : 0;
                    CHECK(
                        ((wl_col_session_t *)f.session)->
                        join_batch_fallback_count == recorded);
                    for (unsigned i = 0; i < 5;
                        ++i) unchanged(f.session, i, &before[i], true);
                    wl_evaluation_control_report_t report;
                    CHECK(!wl_evaluation_control_report(f.control, &report)
                        && report.attempt_id == test.frozen.attempt_id
                        && report.limit == test.frozen.limit
                        && report.consumed == test.frozen.consumed
                        && report.result == test.frozen.result
                        && report.stop_reason == test.frozen.stop_reason
                        && report.execution_status ==
                        test.frozen.execution_status
                        && report.cleanup_status == test.frozen.cleanup_status);
                    if (test.successor_id) {
                        uint64_t used = UINT64_MAX;
                        CHECK(wl_evaluation_control_active_attempt_id(
                                f.control) == test.successor_id
                            && !wl_evaluation_control_test_active_consumed(
                                f.control, test.successor_id, &used)
                            && !used);
                        wl_session_t *slot = f.session;
                        CHECK(wl_session_try_destroy(&slot) == EBUSY &&
                            slot == f.session);
                        wl_evaluation_control_attempt_finish_result_t ended =
                            wl_evaluation_control_finish_attempt(
                            f.control, f.session->operation_admission,
                            test.successor_id, 0, 0);
                        CHECK(!ended.protocol && ended.report_valid &&
                            !ended.report.consumed);
                    }
                    CHECK(!wl_evaluation_control_reset(f.control));
                    native_source = NULL; native_metadata_depth = 0;
                    CHECK(!(snapshot ? wl_session_snapshot(f.session,
                        policy_tuple, &captured)
                        : finish_step(f.session)) && !finish_step(f.raw));
                    col_rel_t *out =
                        session_find_rel((wl_col_session_t *)f.session,
                            "output");
                    col_rel_t *raw = session_find_rel((wl_col_session_t *)f.raw,
                            "output");
                    CHECK(out && raw && out->ncols == 1 && raw->ncols == 1
                        && out->nrows == 4 && raw->nrows == 4);
                    for (unsigned row = 0; row < 4; ++row)
                        CHECK(out->columns[0][row] == (int64_t)row + 1
                            && raw->columns[0][row] == out->columns[0][row]);
                    if (observed) CHECK(events.count == 4 && events.mask == 15);
                    if (snapshot) CHECK(captured.count == 4 &&
                            captured.mask == 15);
                    CHECK(
                        ((wl_col_session_t *)f.session)->
                        join_batch_fallback_count == recorded + 2 * batch
                        && ((wl_col_session_t *)f.raw)->
                        join_batch_fallback_count == 2 * batch);
                    CHECK(wl_columnar_memory_rollback(&peer));
                    fixture_destroy(&f);
                }
}

static void
test_lftj_join_suffix_policy(void)
{
    const char *text = ".decl a(x:int64,y:int64)\n.decl b(x:int64)\n"
        ".decl c(x:int64)\n.decl d(y:int64)\n.decl output(x:int64)\n"
        "output(x):-a(x,y),b(x),c(x),d(y).\n";
    for (unsigned batch = 0; batch < 2; ++batch)
        for (unsigned strict = 0; strict < 2; ++strict)
            for (unsigned limited = 0; limited < 2; ++limited)
                for (unsigned observed = 0; observed < 2; ++observed)
                    for (unsigned snapshot = 0; snapshot < 2; ++snapshot) {
                        wirelog_error_t error;
                        wirelog_program_t *program = wirelog_parse_string(text,
                                &error);
                        wl_plan_t *plan = NULL;
                        CHECK(program && !wl_plan_from_program(program, &plan));
                        unsigned lftj = 0, join = 0;
                        for (uint32_t st = 0; st < plan->stratum_count; ++st)
                            for (uint32_t r = 0;
                                r < plan->strata[st].relation_count; ++r)
                                for (uint32_t op = 0;
                                    op < plan->strata[st].relations[r].op_count;
                                    ++op){
                                    lftj +=
                                        plan->strata[st].relations[r].ops[op].op
                                        == WL_PLAN_OP_LFTJ;
                                    join +=
                                        plan->strata[st].relations[r].ops[op].op
                                        == WL_PLAN_OP_JOIN;
                                }
                        CHECK(lftj == 1 && join == 1);
                        wl_evaluation_control_t *control = NULL;
                        CHECK(!wl_evaluation_control_create(0, &control));
                        wl_session_options_t options;
                        wl_session_options_init(&options);
                        options.evaluation_control = control;
                        wl_session_t *session = NULL, *reference = NULL;
                        CHECK(!wl_session_create_with_options(
                                wl_backend_columnar(), plan, 1,
                                &options, &session)
                            && !wl_session_create(wl_backend_columnar(), plan,
                            1, &reference));
                        wl_col_session_t *actual = (wl_col_session_t *)session;
                        wl_col_session_t *raw = (wl_col_session_t *)reference;
                        actual->join_batch_bytes = raw->join_batch_bytes =
                            batch ? 64 : 0;
                        actual->join_batch_strict = raw->join_batch_strict =
                            strict;
                        actual->join_output_limit = raw->join_output_limit =
                            limited ? 1 : 0;
                        wl_log_thresholds[WL_LOG_SEC_JOIN] = WL_LOG_WARN;
                        policy_capture_t events = {0}, captured = {0};
                        if (observed) wl_session_set_delta_cb(session,
                                policy_delta, &events);
                        const int64_t a[] = {1, 10, 2, 20}, keys[] = {1, 2},
                            d[] = {10, 20};
                        wl_session_t *sessions[] = {session, reference};
                        for (unsigned i = 0; i < 2; ++i) {
                            CHECK(!wl_session_insert(sessions[i], "a", a, 2, 2)
                                && !wl_session_insert(sessions[i], "b", keys, 2,
                                1)
                                && !wl_session_insert(sessions[i], "c", keys, 2,
                                1)
                                && !wl_session_insert(sessions[i], "d", d, 2,
                                1));
                        }
                        int expected = batch &&
                            strict ? ENOTSUP : limited ? EOVERFLOW : 0;
                        int rc = snapshot ? wl_session_snapshot(session,
                                policy_tuple, &captured)
                            : finish_step(session);
                        int raw_rc = finish_step(reference);
                        if (rc != expected || raw_rc != expected)
                            fprintf(stderr,
                                "suffix batch=%u strict=%u limited=%u observed=%u snapshot=%u rc=%d raw=%d expected=%d\n",
                                batch, strict, limited, observed, snapshot, rc,
                                raw_rc, expected);
                        CHECK(rc == expected && raw_rc == expected
                            && actual->join_batch_fallback_count ==
                            raw->join_batch_fallback_count
                            && actual->join_batch_last_reason ==
                            raw->join_batch_last_reason);
                        if (batch &&
                            !strict) CHECK(actual->join_batch_fallback_count >=
                                1);
                        else CHECK(!actual->join_batch_fallback_count);
                        if (expected) {
                            CHECK(!events.count && !captured.count);
                            actual->join_batch_strict = raw->join_batch_strict =
                                false;
                            actual->join_output_limit = raw->join_output_limit =
                                3;
                            CHECK(!wl_evaluation_control_reset(control));
                            CHECK(!(snapshot ? wl_session_snapshot(session,
                                policy_tuple, &captured)
                                : finish_step(session)) &&
                                !finish_step(reference));
                        }
                        col_rel_t *out = session_find_rel(actual, "output");
                        col_rel_t *oracle = session_find_rel(raw, "output");
                        CHECK(out && oracle && out->nrows == 2 &&
                            oracle->nrows == 2
                            && out->ncols == 1 && oracle->ncols == 1);
                        for (unsigned row = 0; row < 2; ++row)
                            CHECK(out->columns[0][row] == (int64_t)row + 1
                                && oracle->columns[0][row] ==
                                out->columns[0][row]);
                        if (observed) CHECK(events.count == 2 &&
                                events.mask == 3);
                        if (snapshot) CHECK(captured.count == 2 &&
                                captured.mask == 3);
                        CHECK(!wl_session_try_destroy(&session) &&
                            !wl_session_try_destroy(&reference));
                        wl_evaluation_control_release(control);
                        wl_plan_free(plan);
                        wirelog_program_free(program);
                    }
}

/* Closing witnesses reuse real public sessions and existing controller hooks. */
typedef void (*qualification_delta_cb_t)(const char *, const int64_t *,
    uint32_t, int, void *);

static void
qualification_fixture(fixture_t *f, const char *text,
    const int64_t *const rows[3], const unsigned counts[3],
    const unsigned widths[3], bool batch, qualification_delta_cb_t callback,
    void *user)
{
    memset(f, 0, sizeof(*f));
    wirelog_error_t error;
    f->program = wirelog_parse_string(text, &error);
    CHECK(f->program && !wl_plan_from_program(f->program, &f->plan));
    CHECK(!wl_evaluation_control_create(0, &f->control));
    wl_columnar_memory_resolution_t resolution = {
        .budget_bytes = UINT64_C(512)<<20, .usable_bytes = UINT64_C(512)<<20,
            .mode = WL_COLUMNAR_MEMORY_MODE_ENFORCING
    };
    f->governor = wl_columnar_memory_governor_ref_create(&resolution);
    CHECK(f->governor);
    wl_session_options_t options; wl_session_options_init(&options);
    options.evaluation_control = f->control;
    options.memory_governor = f->governor;
    CHECK(!wl_session_create_with_options(wl_backend_columnar(), f->plan, 1,
        &options, &f->session)
        && !wl_session_create(wl_backend_columnar(), f->plan, 1, &f->raw));
    ((wl_col_session_t *)f->session)->join_batch_bytes = batch ? 64 : 0;
    ((wl_col_session_t *)f->raw)->join_batch_bytes = batch ? 64 : 0;
    ((wl_col_session_t *)f->session)->join_batch_strict = false;
    ((wl_col_session_t *)f->raw)->join_batch_strict = false;
    if (callback) wl_session_set_delta_cb(f->session, callback, user);
    for (unsigned s = 0; s < 3; ++s) {
        CHECK(counts[s] <= 4 && widths[s] <= 25);
        f->counts[s] = counts[s]; f->widths[s] = widths[s];
        memcpy(f->data[s], rows[s], counts[s] * widths[s] * sizeof(int64_t));
        char name[2] = {(char)('a' + s), 0};
        CHECK(!wl_session_insert(f->session, name, rows[s], counts[s],
            widths[s])
            && !wl_session_insert(f->raw, name, rows[s], counts[s], widths[s]));
    }
    CHECK(f->plan->stratum_count == 1
        && f->plan->strata[0].relation_count == 1
        && f->plan->strata[0].relations[0].ops[0].op == WL_PLAN_OP_LFTJ);
}

static void
qualification_head(fixture_t *f, const int64_t *literal,
    unsigned rows, unsigned width)
{
    col_rel_t *actual = session_find_rel((wl_col_session_t *)f->session,
            "output");
    col_rel_t *raw = session_find_rel((wl_col_session_t *)f->raw, "output");
    CHECK(actual && raw && actual->nrows == rows && raw->nrows == rows
        && actual->ncols == width && raw->ncols == width
        && actual->schema.n_children == width && raw->schema.n_children == width
        && !actual->timestamps && !raw->timestamps);
    for (unsigned c = 0; c < width; ++c) {
        CHECK(actual->column_types && raw->column_types
            && actual->column_types[c] == WIRELOG_TYPE_INT64
            && raw->column_types[c] == WIRELOG_TYPE_INT64
            && !strcmp(actual->col_names[c], raw->col_names[c])
            && !strcmp(actual->schema.children[c]->format,
            raw->schema.children[c]->format));
        for (unsigned r = 0; r < rows; ++r)
            CHECK(actual->columns[c][r] == literal[r * width + c]
                && raw->columns[c][r] == literal[r * width + c]);
    }
}

static bool
qualification_report_equal(const wl_evaluation_control_report_t *a,
    const wl_evaluation_control_report_t *b)
{
    return a->attempt_id == b->attempt_id && a->limit == b->limit
           && a->consumed == b->consumed && a->result == b->result
           && a->stop_reason == b->stop_reason
           && a->execution_status == b->execution_status
           && a->cleanup_status == b->cleanup_status;
}

typedef struct {
    fixture_t *fixture;
    uint64_t prefix;
    bool reached, compared, output_create, emitted, cancel;
} qualification_seek_t;
static qualification_seek_t *qualification_seek;

static void
qualification_seek_checkpoint(wl_evaluation_control_t *control,
    const wl_columnar_lftj_attempt_t *a)
{
    qualification_seek_t *p = qualification_seek;
    CHECK(p && control == p->fixture->control);
    if (a->phase == WL_COLUMNAR_LFTJ_ATTEMPT_JOIN
        && a->join_phase == WL_COLUMNAR_LFTJ_JOIN_PRODUCT_EMIT)
        p->emitted = true;
    if (a->phase == WL_COLUMNAR_LFTJ_ATTEMPT_OUTPUT_CREATE) {
        p->output_create = true;
        CHECK(!a->output_rows && !a->output_written && !a->output &&
            !a->writer_active);
    }
    if (a->phase != WL_COLUMNAR_LFTJ_ATTEMPT_JOIN || a->output_pass
        || a->join_phase != WL_COLUMNAR_LFTJ_JOIN_SEEK_SEARCH) return;
    CHECK(a->join_index == 0 && a->input_count == 3 && a->max_key == 3
        && a->inputs[0].nrows == 1 && a->inputs[0].ncols == 1
        && a->inputs[0].rows[0] == 1 && !a->output_rows && !a->output
        && !a->writer_active);
    if (!p->reached) {
        CHECK(!a->seek_lo && a->seek_hi == 1);
        CHECK(!wl_evaluation_control_test_active_consumed(control,
            a->attempt_id, &p->prefix));
        p->reached = true;
        if (p->cancel) wl_evaluation_control_request_cancel(control);
    } else {
        CHECK(a->seek_lo == 1 && a->seek_hi == 1);
        p->compared = true;
    }
}

static void
test_lftj_nonoutput_seek(void)
{
    const char *text = ".decl a(x:int64)\n.decl b(x:int64)\n"
        ".decl c(x:int64)\n.decl output(x:int64)\n"
        "output(x):-a(x),b(x),c(x).\n";
    const int64_t disjoint[] = {1, 2, 3}, positive = 3;
    const int64_t *rows[] = {&disjoint[0], &disjoint[1], &disjoint[2]};
    const unsigned counts[] = {1, 1, 1}, widths[] = {1, 1, 1};
    for (unsigned batch = 0; batch < 2; ++batch)
        for (unsigned observed = 0; observed < 2; ++observed)
            for (unsigned snapshot = 0; snapshot < 2; ++snapshot) {
                uint64_t empirical_prefix = 0;
                for (unsigned mode = 0; mode < 4; ++mode) {
                    fixture_t f; policy_capture_t events = {0}, tuples = {0};
                    qualification_fixture(&f, text, rows, counts, widths, batch,
                        observed ? policy_delta : NULL, &events);
                    if (mode == 1 || mode == 2)
                        CHECK(!wl_evaluation_control_configure(f.control,
                            empirical_prefix + mode - 1));
                    source_image_t before[3];
                    for (unsigned i = 0; i < 3;
                        ++i) before[i] = image(f.session, i);
                    wl_columnar_memory_governor_t *g =
                        wl_columnar_memory_governor_ref_get(f.governor);
                    uint64_t baseline = wl_columnar_memory_reserved(g);
                    wl_columnar_memory_reservation_t peer;
                    wl_columnar_memory_reservation_init(&peer);
                    CHECK(wl_columnar_memory_reserve_checked(g, 4096, &peer)
                        == WL_COLUMNAR_MEMORY_ADMISSION_OK);
                    qualification_seek_t probe = {.fixture = &f,
                                                  .cancel = mode == 3};
                    qualification_seek = &probe;
                    wl_columnar_lftj_test_attempt_checkpoint =
                        qualification_seek_checkpoint;
                    int rc = snapshot ? wl_session_snapshot(f.session,
                            policy_tuple, &tuples)
                        : finish_step(f.session);
                    wl_columnar_lftj_test_attempt_checkpoint = NULL;
                    qualification_seek = NULL;
                    CHECK(probe.reached && !probe.emitted && !events.count &&
                        !tuples.count);
                    if (!mode) {
                        CHECK(!rc && probe.compared && probe.output_create);
                        empirical_prefix = probe.prefix;
                        CHECK(empirical_prefix);
                        CHECK(!finish_step(f.raw));
                        qualification_head(&f, NULL, 0, 1);
                    } else {
                        int expected = mode ==
                            3 ? WL_EVALUATION_CONTROL_CANCELLED :
                            WL_EVALUATION_CONTROL_WORK_LIMIT;
                        if (rc != expected) fprintf(stderr,
                                "seek mode=%u batch=%u observed=%u snapshot=%u rc=%d prefix=%llu actualprefix=%llu\n",
                                mode, batch, observed, snapshot, rc,
                                (unsigned long long)empirical_prefix,
                                (unsigned long long)probe.prefix);
                        CHECK(rc == expected && probe.prefix == empirical_prefix
                            && probe.compared == (mode == 2)
                            && probe.output_create == (mode == 2)
                            && !session_find_rel((wl_col_session_t *)f.session,
                            "output")
                            );
                        uint64_t retained = wl_columnar_memory_reserved(g);
                        /* WORK can retain the actual prepared host image;
                         * child/receipt debt is gone and readers still guard it. */
                        if (mode == 3) CHECK(retained == baseline + 4096);
                        else {
                            CHECK(retained >= baseline + 4096);
                            if (retained > baseline + 4096)
                                CHECK(wl_session_insert(f.session, "a", rows[0],
                                    1, 1) == EBUSY);
                        }
                        wl_col_session_t *session =
                            (wl_col_session_t *)f.session;
                        CHECK(!session->cleanup_active &&
                            !session->cleanup_pending
                            && !session->cleanup_reserved_bytes);

                        wl_evaluation_control_report_t report, frozen;
                        CHECK(!wl_evaluation_control_report(f.control, &report)
                            && report.consumed == empirical_prefix + (mode == 2)
                            && report.result == expected &&
                            report.stop_reason == expected
                            && !report.execution_status &&
                            !report.cleanup_status);
                        frozen = report;
                        for (unsigned i = 0; i < 3;
                            ++i) unchanged(f.session, i, &before[i], true);
                        CHECK(!wl_evaluation_control_report(f.control, &report)
                            && qualification_report_equal(&report, &frozen));
                        CHECK(!wl_evaluation_control_reset(f.control)
                            && !wl_evaluation_control_configure(f.control, 0));
                        CHECK(!(snapshot ? wl_session_snapshot(f.session,
                            policy_tuple, &tuples)
                            : finish_step(f.session)) && !finish_step(f.raw));
                        qualification_head(&f, NULL, 0, 1);
                    }
                    CHECK(peer.governor == g && peer.bytes == 4096
                        && wl_columnar_memory_rollback(&peer));
                    CHECK(!finish_step(f.session) && !events.count);
                    fixture_destroy(&f);
                }
                /* Same natural plan/domain has a nonvacuous intersecting control. */
                const int64_t *matching[] = {&positive, &positive, &positive};
                fixture_t f; policy_capture_t events = {0}, tuples = {0};
                qualification_fixture(&f, text, matching, counts, widths, batch,
                    observed ? policy_delta : NULL, &events);
                CHECK(!(snapshot ? wl_session_snapshot(f.session, policy_tuple,
                    &tuples)
                    : finish_step(f.session)) && !finish_step(f.raw));
                qualification_head(&f, &positive, 1, 1);
                if (observed) CHECK(events.count == 1 && events.mask == 4);
                if (snapshot) CHECK(tuples.count == 1 && tuples.mask == 4);
                fixture_destroy(&f);
            }
}

static void
qualification_cache(const fixture_t *f)
{
    const wl_col_session_t *actual = (const wl_col_session_t *)f->session;
    wl_col_session_t *raw = (wl_col_session_t *)f->raw;
    CHECK(!actual->sarr_count && raw->sarr_count >= 3 &&
        !raw->sarr_active_pins);
    for (uint32_t e = 0; e < raw->sarr_count; ++e)
        CHECK(!raw->sarr_entries[e].sarr.pin_count);
    for (unsigned i = 0; i < 3; ++i) {
        char name[2] = {(char)('a' + i), 0};
        col_rel_t *source = session_find_rel(raw, name);
        CHECK(source);
        bool present = false; uint32_t key = 0;
        for (uint32_t e = 0; e < raw->sarr_count; ++e)
            if (!strcmp(raw->sarr_entries[e].rel_name, name)) {
                key = raw->sarr_entries[e].key_col; present = true; break;
            }
        CHECK(present && key < source->ncols);
        /* Public bookkeeping can advance the source generation after a raw
         * call. A genuine lease reuses or rebuilds the warm entry as needed;
         * a historical cache slot need not remain current after publication. */
        col_sorted_arrangement_probe_t probe = {0};
        CHECK(!col_session_acquire_sorted_arrangement_probe(f->raw, source, key,
            &probe)
            && probe.active && probe.source == source && probe.arr
            && probe.arr->pin_count == 1
            && probe.arr->indexed_rows == source->nrows
            && probe.arr->ncols == source->ncols
            && wl_columnar_relation_snapshot_equal(probe.source_snapshot,
            wl_columnar_relation_snapshot(source))
            && wl_columnar_relation_snapshot_equal(probe.arr->source_snapshot,
            probe.source_snapshot));
        CHECK(!col_sorted_arrangement_probe_release(&probe)
            && !raw->sarr_active_pins);
    }

}

static void
aggregate_delta(const char *name, const int64_t *row, uint32_t width,
    int diff, void *data)
{
    if (strcmp(name, "output")) return;
    capture_t *capture = data;
    CHECK(width == 2 && capture->count < 128 && (diff == -1 || diff == 1));
    tuple_t *tuple = &capture->rows[capture->count++];
    memset(tuple, 0, sizeof(*tuple));
    tuple->cells[0] = row[0]; tuple->cells[1] = row[1]; tuple->diff = diff;
}

static void
aggregate_tuple(const char *name, const int64_t *row, uint32_t width,
    void *data)
{
    aggregate_delta(name, row, width, 1, data);
}

static capture_t
aggregate_expected(unsigned cycle)
{
    CHECK(cycle < 3);
    const int64_t values[3][4] = {{1, 8, 2, 1}, {1, 4, 2, 1}, {1, 4, 2, 2}};
    capture_t out = {0};
    aggregate_delta("output", values[cycle], 2, 1, &out);
    aggregate_delta("output", values[cycle] + 2, 2, 1, &out);
    return out;
}

static void
test_lftj_aggregate_successors(void)
{
    const char *text = ".decl a(k:int64,v:int64)\n.decl b(k:int64,p:int64)\n"
        ".decl c(k:int64,q:int64)\n.decl output(k:int64,n:int64)\n"
        "output(k,count(v)):-a(k,v),b(k,p),c(k,q).\n";
    const int64_t a[] = {1, 10, 1, 20, 2, 7};
    const int64_t b[] = {1, 100, 1, 101, 2, 102};
    const int64_t c[] = {1, 200, 1, 201, 2, 202};
    const int64_t *rows[] = {a, b, c};
    const unsigned counts[] = {3, 3, 3}, widths[] = {2, 2, 2};
    const int64_t literals[3][4] = {{1, 8, 2, 1}, {1, 4, 2, 1}, {1, 4, 2, 2}};
    for (unsigned batch = 0; batch < 2; ++batch)
        for (unsigned observed = 0; observed < 2; ++observed)
            for (unsigned snapshot = 0; snapshot < 2; ++snapshot)
                for (unsigned work = 0; work < 2; ++work) {
                    fixture_t f; capture_t events = {0}, tuples = {0};
                    qualification_fixture(&f, text, rows, counts, widths, batch,
                        observed ? aggregate_delta : NULL, &events);
                    CHECK(!wl_evaluation_control_configure(f.control,
                        UINT64_C(1000000000)));
                    const wl_plan_relation_t *head =
                        &f.plan->strata[0].relations[0];
                    bool reduced = false;
                    for (uint32_t i = 1; i < head->op_count; ++i)
                        reduced |= head->ops[i].op == WL_PLAN_OP_REDUCE;
                    CHECK(reduced &&
                        head->ops[head->op_count - 1].op ==
                        WL_PLAN_OP_CONSOLIDATE);
                    int initial = snapshot ? wl_session_snapshot(f.session,
                            aggregate_tuple, &tuples)
                        : finish_step(f.session);
                    int reference = finish_step(f.raw);
                    if (initial || reference) fprintf(stderr,
                            "aggregate initial batch=%u observed=%u snapshot=%u work=%u rc=%d raw=%d\n",
                            batch, observed, snapshot, work, initial,
                            reference);
                    CHECK(!initial && !reference);
                    qualification_head(&f, literals[0], 2, 2);
                    qualification_cache(&f);
                    capture_t prior = aggregate_expected(0);
                    if (observed) equal(&events, &prior);
                    if (snapshot) equal(&tuples, &prior);
                    events.count = tuples.count = 0;
                    wl_columnar_memory_governor_t *g =
                        wl_columnar_memory_governor_ref_get(f.governor);
                    wl_columnar_memory_reservation_t peer;
                    wl_columnar_memory_reservation_init(&peer);
                    CHECK(wl_columnar_memory_reserve_checked(g, 4096, &peer)
                        == WL_COLUMNAR_MEMORY_ADMISSION_OK);
                    const int64_t removed[] = {1, 20};
                    CHECK(!wl_session_remove(f.session, "a", removed, 1, 2)
                        && !wl_session_remove(f.raw, "a", removed, 1, 2));
                    col_rel_t *old =
                        session_find_rel((wl_col_session_t *)f.session,
                            "output");
                    col_relation_snapshot_t old_snapshot =
                        wl_columnar_relation_snapshot(old);
                    source_image_t before[3];
                    for (unsigned i = 0; i < 3;
                        ++i) before[i] = image(f.session, i);
                    uint64_t reserved = wl_columnar_memory_reserved(g);
                    stopping = &f; stop_target = WL_COLUMNAR_LFTJ_ATTEMPT_COPY;
                    stop_work = work; stop_hit = false;
                    wl_columnar_lftj_test_attempt_checkpoint = stop_checkpoint;
                    int rc = snapshot ? wl_session_snapshot(f.session,
                            aggregate_tuple, &tuples)
                        : finish_step(f.session);
                    wl_columnar_lftj_test_attempt_checkpoint = NULL;
                    stopping = NULL;
                    CHECK(stop_hit &&
                        rc == (work ? WL_EVALUATION_CONTROL_WORK_LIMIT
                        : WL_EVALUATION_CONTROL_CANCELLED)
                        && !events.count && !tuples.count
                        && session_find_rel((wl_col_session_t *)f.session,
                        "output") == old
                        && wl_columnar_relation_snapshot_equal(old_snapshot,
                        wl_columnar_relation_snapshot(old)));
                    qualification_head(&f, literals[0], 2, 2);
                    for (unsigned i = 0; i < 3;
                        ++i) unchanged(f.session, i, &before[i], true);
                    uint64_t retained = wl_columnar_memory_reserved(g);
                    if (!observed &&
                        !snapshot) CHECK(work ? retained >=
                            reserved : retained == reserved);
                    else {
                        /* A fresh observed/Snapshot call can retire previous
                        * delivery storage. Its old credit is not a rollback
                        * baseline; peer ownership and final teardown are. */
                        CHECK(retained >= 4096 && peer.governor == g
                            && peer.bytes == 4096
                            && atomic_load_explicit(&peer.state,
                            memory_order_acquire)
                            == WL_COLUMNAR_MEMORY_RESERVATION_RESERVED);
                    }
                    if (retained > reserved)
                        CHECK(wl_session_insert(f.session, "a", a, 1,
                            2) == EBUSY);
                    wl_evaluation_control_report_t frozen, report;
                    CHECK(!wl_evaluation_control_report(f.control, &frozen)
                        && frozen.result == rc && frozen.stop_reason == rc
                        && !frozen.execution_status && !frozen.cleanup_status
                        && !wl_evaluation_control_report(f.control, &report)
                        && qualification_report_equal(&frozen, &report));
                    CHECK(!wl_evaluation_control_reset(f.control));
                    for (unsigned cycle = 1; cycle < 3; ++cycle) {
                        if (cycle == 2) {
                            const int64_t added[] = {2, 9};
                            CHECK(!wl_session_insert(f.session, "a", added, 1,
                                2)
                                && !wl_session_insert(f.raw, "a", added, 1, 2));
                        }
                        events.count = tuples.count = 0;
                        CHECK(!(snapshot ? wl_session_snapshot(f.session,
                            aggregate_tuple, &tuples)
                            : finish_step(f.session)) && !finish_step(f.raw));
                        qualification_head(&f, literals[cycle], 2, 2);
                        qualification_cache(&f);
                        capture_t expected = aggregate_expected(cycle);
                        capture_t delta = event_difference(&prior, &expected);
                        CHECK(delta.count == 2);
                        if (observed) equal(&events, &delta);
                        if (snapshot) equal(&tuples, &expected);
                        prior = expected;
                        unsigned delivered = events.count;
                        CHECK(!finish_step(f.session) &&
                            events.count == delivered);
                    }
                    CHECK(peer.governor == g && peer.bytes == 4096
                        && wl_columnar_memory_rollback(&peer));
                    fixture_destroy(&f);
                }
}

typedef struct {
    fixture_t *fixture;
    capture_t expected;
    bool work, fired;
    uint64_t id, consumed;
} qualification_postcut_t;

static void
qualification_postcut_delta(const char *name, const int64_t *row,
    uint32_t width, int diff, void *user)
{
    qualification_postcut_t *p = user;
    if (strcmp(name, "output")) return;
    if (!p->fired) {
        capture_t actual = head_capture(p->fixture->session);
        equal(&actual, &p->expected);
        p->fired = true;
        p->id = wl_evaluation_control_active_attempt_id(p->fixture->control);
        CHECK(p->id && !wl_evaluation_control_test_active_consumed(
                p->fixture->control, p->id, &p->consumed));
        if (p->work) {
            /* Explicit user-callback stop propagation, not a finite engine
             * action oracle or a SOURCE performed-work contribution. */
            CHECK(wl_evaluation_control_charge_attempt(p->fixture->control,
                p->id, UINT64_MAX) == WL_EVALUATION_CONTROL_WORK_LIMIT);
        } else wl_evaluation_control_request_cancel(p->fixture->control);
    }
    on_delta(name, row, width, diff, &p->fixture->events);
}

static void
test_lftj_postcut_delivery(void)
{
    for (unsigned batch = 0; batch < 2; ++batch)
        for (unsigned snapshot = 0; snapshot < 2; ++snapshot)
            for (unsigned work = 0; work < 2; ++work) {
                fixture_t f; native_fixture_init(&f, true, batch);
                CHECK(!wl_evaluation_control_configure(f.control,
                    UINT64_C(1000000000)));
                qualification_postcut_t cut = {.fixture = &f,
                                               .expected = oracle(&f),
                                               .work = work};
                CHECK(cut.expected.count == 10);
                wl_session_set_delta_cb(f.session, qualification_postcut_delta,
                    &cut);
                capture_t tuples = {0};
                int rc = snapshot ? wl_session_snapshot(f.session, on_tuple,
                        &tuples)
                    : finish_step(f.session);
                int expected = work ? WL_EVALUATION_CONTROL_WORK_LIMIT : 0;
                if (rc != expected) fprintf(stderr,
                        "postcut batch=%u snapshot=%u work=%u rc=%d expected=%d\n",
                        batch, snapshot, work, rc, expected);
                CHECK(cut.fired && rc == expected);
                capture_t actual = head_capture(f.session);
                equal(&actual, &cut.expected); equal(&f.events, &cut.expected);
                if (snapshot) equal(&tuples, &cut.expected);
                CHECK(!finish_step(f.raw)); head_schema_equal(&f);
                actual = head_capture(f.raw); equal(&actual, &cut.expected);
                wl_evaluation_control_report_t report, frozen;
                CHECK(!wl_evaluation_control_report(f.control, &report)
                    && report.attempt_id == cut.id
                    && report.limit == UINT64_C(1000000000)
                    && report.consumed == cut.consumed
                    && report.result == expected
                    && report.stop_reason ==
                    (work ? WL_EVALUATION_CONTROL_WORK_LIMIT :
                    WL_EVALUATION_CONTROL_NONE)
                    && !report.execution_status && !report.cleanup_status);
                frozen = report;
                unsigned delivered = f.events.count;
                CHECK(!wl_evaluation_control_reset(f.control));
                int resumed = finish_step(f.session);
                if (resumed || f.events.count != delivered)
                    fprintf(stderr,
                        "postcut retry batch=%u snapshot=%u work=%u rc=%d events=%u/%u state=%d\n",
                        batch, snapshot, work, resumed, f.events.count,
                        delivered, f.session->backend->
                        session_controlled_step_state(f.session));
                CHECK(!resumed && f.events.count == delivered
                    && !wl_evaluation_control_report(f.control, &report));
                if (report.attempt_id == frozen.attempt_id)
                    CHECK(qualification_report_equal(&report, &frozen));
                else CHECK(report.attempt_id > frozen.attempt_id &&
                        !report.result
                        && report.stop_reason == WL_EVALUATION_CONTROL_NONE
                        && !report.execution_status && !report.cleanup_status);
                actual = head_capture(f.session); equal(&actual, &cut.expected);
                fixture_destroy(&f);
            }
}

int
main(int argc, char **argv)
{
    if (argc > 2 || (argc == 2 && strcmp(argv[1],
        "recursive") && strcmp(argv[1], "domains")
        && strcmp(argv[1], "recovery") && strcmp(argv[1], "failures")
        && strcmp(argv[1], "native") && strcmp(argv[1], "admission")
        && strcmp(argv[1], "qualification")
        && strcmp(argv[1], "metadata-native") && strcmp(argv[1],
        "policy") && strcmp(argv[1], "policy-two")
        && strcmp(argv[1], "policy-errors")
        && strcmp(argv[1], "policy-errors-unbatched")
        && strcmp(argv[1], "policy-errors-batched")
        && strcmp(argv[1], "policy-metadata")
        && strcmp(argv[1], "policy-suffix") && strcmp(argv[1],
        "microsteps"))) {
        fprintf(stderr,
            "usage: %s [recursive|domains|recovery|failures|admission|native|"
            "metadata-native|policy|policy-two|policy-errors|"
            "policy-errors-unbatched|policy-errors-batched|policy-metadata|"
            "policy-suffix|qualification|microsteps]\n",
            argv[0]);
        return EXIT_FAILURE;
    }
    if (argc == 1 || !strcmp(argv[1], "recursive")) test_recursive();
    if (argc == 1 || !strcmp(argv[1], "domains")) {
        test_generic_begin_prefix();
        test_session_initial();
        test_session_metadata_maximum();
        test_session_metadata_dynamic_bindings();
        test_session_domains();
    }
    if (argc == 1 || !strcmp(argv[1], "recovery")) {
        test_successors();
        test_stops();
        test_dirty_stops();
        test_partial_append();
    }
    if (argc == 1 || !strcmp(argv[1], "failures")) {
        test_output_failures();
        test_private_authority();
    }
    if (argc == 1 || !strcmp(argv[1], "admission")) {
        test_default_source_admission();
        test_source_route_classification();
        test_source_protected_worker_state();
    }
    if (argc == 1 || !strcmp(argv[1], "native")) test_native_cleanup();
    if (argc == 1 || !strcmp(argv[1],
        "metadata-native")) test_metadata_native_cleanup();
    if (argc == 1 || !strcmp(argv[1], "microsteps")) {
        const unsigned cuts[] = {0, 31, 63};
        /* Allocated-k64 component limits; natural compiler paths have their
         * separate domains/native literal schema and row oracles. */
        for (unsigned ended = 0; ended < 2; ++ended)
            for (unsigned i = 0; i < 3; ++i) {
                reset_target = cuts[i]; reset_end_original = ended;
                test_session_metadata_maximum();
            }
        reset_target = UINT32_MAX;
    }
    bool all_policy = argc == 1 || !strcmp(argv[1], "policy");
    if (all_policy || !strncmp(argv[1], "policy-", 7)) {
        uint8_t threshold = wl_log_thresholds[WL_LOG_SEC_JOIN];
        wl_log_thresholds[WL_LOG_SEC_JOIN] = WL_LOG_WARN;
        if (all_policy || !strcmp(argv[1], "policy-two"))
            test_two_lftj_policy();
        if (all_policy || !strcmp(argv[1], "policy-errors"))
            test_lftj_policy_error_order(0, 2);
        else if (!strcmp(argv[1], "policy-errors-unbatched"))
            test_lftj_policy_error_order(0, 1);
        else if (!strcmp(argv[1], "policy-errors-batched"))
            test_lftj_policy_error_order(1, 2);
        if (all_policy || !strcmp(argv[1], "policy-metadata"))
            test_second_lftj_metadata_cleanup();
        if (all_policy || !strcmp(argv[1], "policy-suffix"))
            test_lftj_join_suffix_policy();
        wl_log_thresholds[WL_LOG_SEC_JOIN] = threshold;
    }
    if (argc == 1 || !strcmp(argv[1], "qualification")) {
        test_lftj_nonoutput_seek();
        test_lftj_postcut_delivery();
        test_lftj_aggregate_successors();
    }
    puts("LFTJ session tests passed");
    return 0;
}
