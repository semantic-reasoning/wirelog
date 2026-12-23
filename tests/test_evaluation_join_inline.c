/* Natural ordinary JOIN over INLINE sources: physical lanes and real retry. */
#ifndef _WIN32
#define _DEFAULT_SOURCE 1
#endif
#include "../wirelog/columnar/internal.h"
#include "../wirelog/columnar/join_batch.h"
#include "../wirelog/columnar/join_pipeline.h"
#include "../wirelog/exec_plan_gen.h"
#include "../wirelog/session.h"
#include "../wirelog/wirelog.h"
#include <errno.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#define CHECK(x) do { if (!(x)) { fprintf(stderr, "%s:%d: %s\n", \
                                      __FILE__, __LINE__, #x); abort(); \
                      } } while (0)

#include "prepared_begin.h"

typedef struct { int64_t x, y; int sign; } row_t;
typedef struct { row_t rows[32]; unsigned count; } capture_t;
typedef struct {
    wirelog_program_t *program;
    wl_plan_t *plan;
    const wl_plan_op_t *join;
    wl_evaluation_control_t *control;
    wl_columnar_memory_governor_ref_t *governor;
    wl_session_t *s, *raw;
    unsigned kind, route, left_width, right_width;
    int64_t ys[5], tag, floating;
    capture_t events;
} fixture_t;
static fixture_t *active;
extern void (*wl_columnar_session_test_request_cut)(
    const wl_session_source_finance_t *, bool);
extern void (*wl_columnar_eval_serial_test_source_finish)(
    const wl_session_source_finance_t *);
extern void (*wl_columnar_session_test_source_tail)(const wl_col_session_t *,
    const wl_session_source_finance_t *);
extern void (*wl_columnar_session_test_framed_grant_finished)(
    const wl_col_session_t *,
    wl_columnar_eval_serial_framed_host_action_t, wl_evaluation_control_t *,
    int);
extern void (*wl_session_test_k3_return_receipt)(const wl_session_t *, uint64_t,
    const wl_evaluation_control_report_t *);
extern void (*wl_columnar_session_test_ordinary_registration)(
    const wl_session_source_finance_t *, uint64_t);
static uint64_t registration_price;
extern void (*wl_columnar_eval_serial_test_body_native)(
    const wl_columnar_eval_serial_framed_host_request_t *,
    const wl_session_source_finance_t *);
static wl_evaluation_control_t *paired_native;
static uint64_t paired_id;
static bool paired_finished, paired_checked, paired_previous_valid;
static wl_evaluation_control_t *paired_previous;
static uint64_t paired_previous_id;
static wl_columnar_eval_stack_cleanup_frame_t *paired_frame;
static wl_columnar_eval_cleanup_receipt_key_t paired_key;
static unsigned finance_refusals, finance_native_calls, return_payments;
static uint64_t mandatory_identity, stopped_id[7], stopped_sum[7];
static wl_evaluation_control_t *stopped_finance[7];
static const wl_session_source_finance_t *finance_record;

static void
ordinary_request(const wl_session_source_finance_t *source, bool rebound)
{
    CHECK(active && source->ordinary_join && !source->preserved_body &&
        source->observed_host && source->control != active->control &&
        source->active && source->id &&
        wl_evaluation_control_active_attempt_id(source->control) == source->id);
    finance_record = source;
    if ((finance_refusals == 0 && !rebound) ||
        (finance_refusals == 1 && rebound)) {
        CHECK(source->charged == (rebound ? 0u : 345u));
        ++finance_refusals;
        wl_evaluation_control_request_cancel(source->control);
    }
}

static void
ordinary_paired_native(
    const wl_columnar_eval_serial_framed_host_request_t *request,
    const wl_session_source_finance_t *body)
{
    if (paired_finished && !paired_checked) {
        const wl_col_session_t *sess = COL_SESSION(active->s);
        wl_columnar_eval_serial_framed_view_t view;
        CHECK(sess->cleanup_active == paired_frame &&
            !wl_columnar_eval_stack_framed_inspect(paired_frame, sess, &view) &&
            !memcmp(&view.cleanup_receipt_key, &paired_key,
            sizeof(paired_key)) &&
            request->previous_valid == paired_previous_valid &&
            request->previous_funding == paired_previous &&
            request->previous_funding_id == paired_previous_id);
        paired_checked = true;
    }
    if (finance_refusals != 9 ||
        request->action != WL_COLUMNAR_EVAL_SERIAL_FRAMED_STATUS) return;
    CHECK(body->active && body->control != request->funding &&
        body->control != request->operation &&
        request->funding != request->operation);
    const wl_col_session_t *sess = COL_SESSION(active->s);
    wl_columnar_eval_serial_framed_view_t view;
    paired_frame = sess->cleanup_active;
    CHECK(paired_frame && !wl_columnar_eval_stack_framed_inspect(paired_frame,
        sess, &view) &&
        view.cleanup_receipt_key.receipt_id);
    paired_key = view.cleanup_receipt_key;
    paired_previous = request->previous_funding;
    paired_previous_valid = request->previous_valid;
    paired_previous_id = request->previous_funding_id;
    if (paired_previous) CHECK(!wl_evaluation_control_retain(paired_previous));
    paired_native = request->funding;
    paired_id = request->funding_id;
    CHECK(!wl_evaluation_control_retain(paired_native));
    stopped_finance[6] = body->control;
    CHECK(!wl_evaluation_control_retain(stopped_finance[6]));
    stopped_id[6] = body->id; stopped_sum[6] = body->charged;
    ++finance_refusals;
    wl_evaluation_control_request_cancel(paired_native);
    wl_evaluation_control_request_cancel(body->control);
}

static void
ordinary_late_cancel(const wl_col_session_t *sess,
    wl_columnar_eval_serial_framed_host_action_t action,
    wl_evaluation_control_t *native, int protocol)
{
    if (paired_native && paired_native == native) {
        wl_evaluation_control_report_t report;
        CHECK(!paired_finished &&
            action == WL_COLUMNAR_EVAL_SERIAL_FRAMED_STATUS &&
            protocol == WL_EVALUATION_CONTROL_CANCELLED &&
            !wl_evaluation_control_report(native, &report) &&
            report.attempt_id == paired_id && report.result == protocol &&
            (int)report.stop_reason == protocol && !report.consumed);
        paired_finished = true;
    }
    if (finance_refusals != 3 || !finance_native_calls || protocol ||
        !finance_record ||
        !finance_record->active || finance_record->charged != 157) return;
    CHECK(active && &sess->base == active->s &&
        !wl_evaluation_control_active_attempt_id(native) &&
        finance_record->control != native &&
        finance_record->control != active->control);
    stopped_finance[0] = finance_record->control;
    CHECK(!wl_evaluation_control_retain(stopped_finance[0]));
    stopped_id[0] = finance_record->id;
    stopped_sum[0] = finance_record->charged;
    ++finance_refusals;
    wl_evaluation_control_request_cancel(stopped_finance[0]);
}

static void
ordinary_late_work(const wl_col_session_t *sess,
    const wl_session_source_finance_t *source)
{
    if (!source->ordinary_join) return;
    bool paid_end = finance_refusals == 5 && source->charged == 248;
    if (!paid_end && (finance_refusals != 4 || source->charged != 72)) return;
    CHECK(active && &sess->base == active->s && source->active &&
        source->control != active->control);
    unsigned slot = paid_end ? 2 : 1;
    stopped_finance[slot] = source->control;
    CHECK(!wl_evaluation_control_retain(stopped_finance[slot]));
    stopped_id[slot] = source->id; stopped_sum[slot] = source->charged;
    ++finance_refusals;
    if (paid_end) wl_evaluation_control_request_cancel(source->control);
    else CHECK(wl_evaluation_control_charge_attempt(source->control, source->id,
            UINT64_MAX) == WL_EVALUATION_CONTROL_WORK_LIMIT);
}

static void
ordinary_registration(const wl_session_source_finance_t *source, uint64_t price)
{
    if (finance_refusals == 6 && (price == 126 || price == 170))
        registration_price = price;
    else if (finance_refusals != 7 || price != 192) return;
    unsigned slot = finance_refusals - 3;
    CHECK(source->ordinary_join && source->active &&
        source->control != active->control &&
        (slot == 3 ? source->charged == 157 :
        source->charged == 157 + 126 || source->charged == 157 + 170));
    stopped_finance[slot] = source->control;
    CHECK(!wl_evaluation_control_retain(stopped_finance[slot]));
    stopped_sum[slot] = source->charged; stopped_id[slot] = source->id;
    ++finance_refusals;
    wl_evaluation_control_request_cancel(source->control);
}

static void
ordinary_return_receipt(const wl_session_t *sess, uint64_t identity,
    const wl_evaluation_control_report_t *report)
{
    const uint64_t amounts[] = {224, 80, 72, 176, 224, 176, 224, 224,
                                registration_price, 192, 80, 72, 176, 224, 192,
                                80, 72, 176, 224, 224, 81, 157, 80, 72, 176};
    CHECK(active && sess == active->s &&
        return_payments < sizeof(amounts) / sizeof(amounts[0]) &&
        report->limit == 256 && report->attempt_id &&
        !report->stop_reason && !report->result &&
        !report->execution_status && !report->cleanup_status &&
        report->consumed == amounts[return_payments++] &&
        identity != wl_evaluation_control_identity(active->control) &&
        identity != wl_evaluation_control_identity(stopped_finance[0]));
    if (!mandatory_identity) mandatory_identity = identity;
    CHECK(identity == mandatory_identity);
}
static void
ordinary_finish(const wl_session_source_finance_t *source)
{
    CHECK(source == finance_record && source->ordinary_join && source->active &&
        source->control != active->control);
    if (finance_refusals == 8 && source->charged == 672) {
        stopped_finance[5] = source->control;
        CHECK(!wl_evaluation_control_retain(stopped_finance[5]));
        stopped_sum[5] = source->charged; stopped_id[5] = source->id;
        ++finance_refusals;
        wl_evaluation_control_request_cancel(source->control);
    }
    if (finance_refusals == 2 && source->charged == 672) {
        ++finance_refusals;
        wl_evaluation_control_request_cancel(source->control);
    }
}

static bool configured, streamed, stream_strict, pressure, cap_policy;
static unsigned cap_limit;
enum {
    PRESSURE_PREPARE_DENIED = 10,
    PRESSURE_SINK_DENIED,
    PRESSURE_ACK_DENIED,
    PRESSURE_PREPARE_ALLOC,
    PRESSURE_SINK_ALLOC
};
static wl_columnar_memory_reservation_t pressure_peer;
static bool pressure_triggered, pressure_error_seen;
static uint64_t pressure_denials_before, pressure_ack_generation;
static unsigned pressure_acks_before;
static unsigned stream_produced, stream_acked, stream_rejected, stream_kept,
    stream_cells;
static uint64_t stream_attempt, stream_generation;
static void
configure(const char *name, const char *value)
{
#ifdef _WIN32
    CHECK(!_putenv_s(name, value ? value : ""));
#else
    CHECK(value ? !setenv(name, value, 1) : !unsetenv(name));
#endif
}
static unsigned inline_seen, pairs, filter_rows, mode;
static uint32_t right_row;
static bool stopped, joined_rejected;

static int
order(const void *a, const void *b)
{
    const row_t *x = a, *y = b;
    if (x->x != y->x) return (x->x > y->x) - (x->x < y->x);
    if (x->y != y->y) return (x->y > y->y) - (x->y < y->y);
    return (x->sign > y->sign) - (x->sign < y->sign);
}
static void
capture(const char *name, const int64_t *row, uint32_t width, int diff,
    void *arg)
{
    capture_t *c = arg;
    CHECK(!strcmp(name, "out") && width == 2 && (diff == 1 || diff == -1)
        && c->count < 32);
    c->rows[c->count++] = (row_t){row[0], row[1], diff};
}
static void tuple(const char *name, const int64_t *row, uint32_t width,
    void *arg)
{
    capture(name, row, width, 1, arg);
}
static void
same(capture_t *a, capture_t *b)
{
    qsort(a->rows, a->count, sizeof(row_t), order);
    qsort(b->rows, b->count, sizeof(row_t), order);
    CHECK(a->count == b->count);
    for (unsigned i = 0; i < a->count;
        ++i) CHECK(!order(&a->rows[i], &b->rows[i]));
}
static bool
contains(const capture_t *c, const row_t *r)
{
    for (unsigned i = 0; i < c->count; ++i)
        if (c->rows[i].x == r->x && c->rows[i].y == r->y) return true;
    return false;
}
static capture_t
difference(const capture_t *before, const capture_t *after)
{
    capture_t c = {0};
    const capture_t *sides[] = {before, after};
    for (unsigned s = 0; s < 2; ++s)
        for (unsigned i = 0; i < sides[s]->count; ++i)
            if (!contains(sides[1 - s], &sides[s]->rows[i])) {
                c.rows[c.count] = sides[s]->rows[i];
                c.rows[c.count++].sign = s ? 1 : -1;
            }
    return c;
}
static int
evaluate(fixture_t *f, wl_session_t *s, capture_t *image)
{
    for (unsigned turn = 0; turn < 100000; ++turn) {
        int rc = f->route == 2 ? wl_session_snapshot(s, tuple, image)
            : wl_session_step(s);
        if (rc != EAGAIN) return rc;
    }
    CHECK(false); return EIO;
}
static void
image(wl_session_t *s, capture_t *want, bool strings)
{
    col_rel_t *out = session_find_rel(COL_SESSION(s), "out");
    CHECK(out && out->ncols == 2);
    capture_t got = {0};
    for (uint32_t i = 0; i < out->nrows; ++i)
        capture("out",
            (int64_t[]){col_rel_get(out, i, 0), col_rel_get(out, i, 1)},
            2, 1, &got);
    same(&got, want);
    if (out->nrows) CHECK(out->column_types
            && out->column_types[0] == WIRELOG_TYPE_INT64
            && out->column_types[1] ==
            (strings ? WIRELOG_TYPE_STRING : WIRELOG_TYPE_INT64)
            && out->compound_kind == WIRELOG_COMPOUND_KIND_NONE);
}

/* Independent logical rows. Predicate-false y0/"x" has flag1 and matches a
 * key, so it genuinely reaches the post-JOIN FILTER. No production evaluator
 * or uncontrolled result is used to derive this reference. */
static capture_t
expected(fixture_t *f, bool changed, bool removed)
{
    capture_t c = {0};
    const int64_t xs[] = {1, 2, 3};
    const int64_t keys[] = {1, 2, 1};
    const unsigned rhs[] = {0, 3, 4};
    const int64_t rkeys[] = {1, 2, 2};
    unsigned left_count = changed && f->kind ? 3 : 2;
    unsigned right_count = changed && !f->kind ? 3 : 2;
    for (unsigned l = 0; l < left_count; ++l)
        for (unsigned r = 0; r < right_count; ++r) {
            if ((removed && !r) ||
                (f->kind != 3 && keys[l] != rkeys[r])) continue;
            c.rows[c.count++] = (row_t){xs[l] + (streamed &&
                                        f->kind == 1 ? 1 : 0), f->ys[rhs[r]],
                                        1};
        }
    return c;
}
static void
observe_source(const wl_columnar_relation_scalar_source_t *s, unsigned bit)
{
    CHECK(s->phase == WL_COLUMNAR_RELATION_SCALAR_SOURCE_HELD && s->descriptor
        && s->width == s->descriptor->ncols && s->columns ==
        (const int64_t *const *)s->descriptor->columns);
    if (s->descriptor->compound_kind != WIRELOG_COMPOUND_KIND_INLINE) return;
    CHECK(s->descriptor->compound_arity_map &&
        s->descriptor->compound_arity_len);
    inline_seen |= bit;
    if (active->kind >= 2 && bit == 1)
        CHECK(s->width == 4 && s->types[0] == WIRELOG_TYPE_STRING
            && s->types[1] == WIRELOG_TYPE_FLOAT);
    if (active->kind >= 2 && bit == 2)
        CHECK(s->width == 4 && s->types[1] == WIRELOG_TYPE_STRING);
}
static void
checkpoint(wl_evaluation_control_t *control, unsigned phase, uint64_t progress)
{
    CHECK(active && control == active->control);
    if (phase == 44) ++filter_rows;
    if (phase != 17 && phase != 18) return;
    wl_col_session_t *session = COL_SESSION(active->s);
    wl_columnar_eval_serial_framed_attempt_t *root = NULL;
    CHECK(!wl_columnar_eval_stack_framed_context(session->cleanup_active,
        session, &root));
    wl_columnar_filter_context_t *ctx = NULL;
    CHECK(!wl_columnar_eval_stack_filter_context_owned(session->cleanup_active,
        &ctx, &root->child));
    CHECK(ctx->source_initialized && ctx->join_right_initialized &&
        ctx->pin_owned
        && root->child.control == control);
    observe_source(&ctx->source, 1); observe_source(&ctx->join_right, 2);
    if (phase == 17) {
        ++pairs; right_row = (uint32_t)(progress % ctx->join_right.nrows);
    }
    if (phase != 18) return; /* phase18 is after a real matching row gather. */
    unsigned y_lane = active->kind == 1 ? 3 : 1;
    if (ctx->join_right.columns[y_lane][right_row] ==
        active->ys[1]) joined_rejected = true;
    const col_rel_t *held = active->kind ? ctx->join_right.descriptor
        : ctx->source.descriptor;
    if (!mode || stopped || pairs < 2
        || held->compound_kind != WIRELOG_COMPOUND_KIND_INLINE
        || progress != 1) return;
    stopped = true;
    /* Both original readers are HELD here; the ordinary retirement must
     * release them after cancellation/WORK, with no borrowed new permission. */
    if (mode == 1) wl_evaluation_control_request_cancel(control);
    else CHECK(wl_evaluation_control_charge_attempt(control,
            wl_evaluation_control_active_attempt_id(control), UINT64_MAX)
            == WL_EVALUATION_CONTROL_WORK_LIMIT);
}
static void
insert_left(fixture_t *f, wl_session_t *s, int64_t k, int64_t x)
{
    if (streamed && f->kind == 2) k = wl_columnar_float_to_bits((double)k);
    int64_t row[] = {f->kind >= 2 ? f->tag : 100,
                     f->kind >= 2 ? f->floating : 200, k, x};
    CHECK(!wl_session_insert(s, "a", f->kind == 1 ? &row[2] : row, 1,
        f->left_width));
}
static void
right_row_values(fixture_t *f, unsigned n, int64_t *row)
{
    int64_t key = streamed && n == 2 ? 91 : n == 3 || n == 4 ? 2 : 1;
    int64_t flag = streamed &&
        f->kind == 2 ? (n == 1 ? 0 : 100) : n == 2 ? 0 : 1;
    if (streamed && f->kind == 2) key = wl_columnar_float_to_bits((double)key);
    if (!f->kind) {
        row[0] = key; row[1] = f->ys[n]; row[2] = flag;
    }else if (f->kind == 1) {
        row[0] = 300; row[1] = 400; row[2] = key; row[3] = f->ys[n];
        row[4] = flag;
    } else {
        row[0] = key; row[1] = f->ys[n]; row[2] = 500; row[3] = flag;
    }
}
static void
right_change(fixture_t *f, wl_session_t *s, unsigned n, bool remove)
{
    int64_t row[5]; right_row_values(f, n, row);
    CHECK(!(remove ? wl_session_remove(s, "b", row, 1, f->right_width)
        : wl_session_insert(s, "b", row, 1, f->right_width)));
}
static void
stream_stop_now(wl_evaluation_control_t *control)
{
    CHECK(!stopped); stopped = true;
    if (mode % 2) wl_evaluation_control_request_cancel(control);
    else CHECK(wl_evaluation_control_charge_attempt(control,
            wl_evaluation_control_active_attempt_id(control), UINT64_MAX)
            == WL_EVALUATION_CONTROL_WORK_LIMIT);
}
static void
pressure_reserve(void)
{
    wl_columnar_memory_governor_t *gov =
        wl_columnar_memory_governor_ref_get(active->governor);
    uint64_t usable = atomic_load_explicit(&gov->usable_bytes,
            memory_order_acquire), used = wl_columnar_memory_reserved(gov);
    CHECK(!pressure_triggered && usable > used && usable - used > 1);
    CHECK(wl_columnar_memory_reserve(gov, usable - used - 1, &pressure_peer));
    CHECK(wl_columnar_memory_reserved(gov) == usable - 1);
    CHECK(pressure_peer.identity == &pressure_peer && pressure_peer.bytes
        && atomic_load_explicit(&pressure_peer.state, memory_order_acquire)
        == WL_COLUMNAR_MEMORY_RESERVATION_RESERVED);
    pressure_denials_before = wl_columnar_memory_denials(gov);
    pressure_triggered = true;
}
static void
pressure_first_error(wl_evaluation_control_t *control, int result)
{
    if (!pressure || mode < PRESSURE_PREPARE_DENIED) return;
    CHECK(control == active->control && pressure_triggered
        && !pressure_error_seen);
    pressure_error_seen = true;
    wl_columnar_memory_governor_t *gov =
        wl_columnar_memory_governor_ref_get(active->governor);
    if (mode <= PRESSURE_ACK_DENIED) {
        CHECK(result == ENOSPC && wl_columnar_memory_denials(gov)
            > pressure_denials_before);
        /* Only the actual selected denial returns the competitor's capacity.
         * Mandatory cleanup then runs with that capacity available. */
        uint64_t before = wl_columnar_memory_reserved(gov),
            bytes = pressure_peer.bytes;
        CHECK(before >= bytes && wl_columnar_memory_rollback(&pressure_peer));
        CHECK(wl_columnar_memory_reserved(gov) == before - bytes);
        CHECK(atomic_load_explicit(&pressure_peer.state, memory_order_acquire)
            == WL_COLUMNAR_MEMORY_RESERVATION_RELEASED);
    } else {
        CHECK(result == ENOMEM && wl_columnar_memory_denials(gov)
            == pressure_denials_before);
        CHECK(mode == PRESSURE_PREPARE_ALLOC
            ? !wl_columnar_join_batch_test_prepare_fail_allocation
            : !wl_columnar_relation_test_constructor_fail_allocation);
    }
}
static void
sources_writable(const col_rel_t *left, const col_rel_t *right)
{
    const col_rel_t *sources[] = {left, right};
    for (unsigned i = 0; i < 2; ++i) {
        wl_columnar_source_access_writer_t writer = {0};
        CHECK(!col_rel_source_writer_acquire(sources[i], &writer));
        CHECK(!wl_columnar_source_access_writer_release(&writer));
    }
}
static void
stream_prepare(const wl_columnar_join_batch_prepare_t *a)
{
    if (a->phase < 4) return;
    const col_rel_t *rel[] = {a->left, a->right};
    const wl_columnar_source_access_reader_t *readers[] = {&a->left_reader,
                                                           &a->right_reader};
    for (unsigned i = 0; i < 2; ++i) {
        CHECK(readers[i]->identity == (uintptr_t)readers[i]
            && readers[i]->secondary_owner == &rel[i]->descriptor_access
            && readers[i]->owner == &rel[i]->storage_owner->source_access);
        if (rel[i]->compound_kind ==
            WIRELOG_COMPOUND_KIND_INLINE) inline_seen |= 1u << i;
    }
    if (pressure && !pressure_triggered &&
        ((mode == PRESSURE_PREPARE_DENIED && a->phase == 11) ||
        (mode == PRESSURE_PREPARE_ALLOC && a->phase == 8 && a->cursor == 2))) {
        CHECK(a->arrays_committed && a->keys && a->arrangement.ht_head);
        if (mode == PRESSURE_PREPARE_DENIED) {
            CHECK(a->types && a->key_row
                && a->arrangement.indexed_rows == a->right->nrows);
            pressure_reserve();
        } else {
            wl_columnar_join_batch_test_prepare_fail_allocation = 1;
            pressure_triggered = true;
        }
    }
    if (active->kind == 2) CHECK(a->left->column_types[0] == WIRELOG_TYPE_STRING
            && a->left->column_types[1] == WIRELOG_TYPE_FLOAT
            && a->left->column_types[2] == WIRELOG_TYPE_FLOAT
            && a->right->column_types[0] == WIRELOG_TYPE_FLOAT
            && a->right->column_types[1] == WIRELOG_TYPE_STRING);
}
/* A generation names a batch within one Original. Validate it on both
 * sides of consume/ACK and through retirement of the actual JOIN host. */
typedef struct {
    uint64_t attempt, generation;
    uint32_t extent;
    bool exchanged, consumed, restored, before_ack;
    bool producer_done, committed, advanced, schema_only;
} stream_history_t;
static stream_history_t *stage_stream;

static void
stream_transition(wl_evaluation_control_t *control, unsigned event,
    uint64_t generation, uint32_t extent, uint64_t work)
{
    stream_history_t *s = stage_stream;
    if (!s) return;
    uint64_t id = wl_evaluation_control_active_attempt_id(control);
    CHECK(id && (!s->attempt || s->attempt == id));
    s->attempt = id;
    uint64_t next = s->schema_only ? 0 : s->generation + 1;
    switch (event) {
    case WL_COLUMNAR_JOIN_PIPELINE_TEST_EXCHANGED:
        CHECK(generation == next && !s->exchanged && work
            && s->producer_done == s->schema_only);
        s->exchanged = true;
        break;
    case WL_COLUMNAR_JOIN_PIPELINE_TEST_CONSUMER:
        CHECK(s->exchanged && !s->restored && generation == next);
        s->consumed = true;
        break;
    case WL_COLUMNAR_JOIN_PIPELINE_TEST_RESTORED:
        CHECK(s->consumed && !s->restored && generation == next);
        s->restored = true;
        break;
    case WL_COLUMNAR_JOIN_PIPELINE_TEST_BEFORE_ACK:
        CHECK(!s->schema_only && s->restored && !s->before_ack &&
            generation == next);
        s->before_ack = true;
        break;
    case WL_COLUMNAR_JOIN_PIPELINE_TEST_AFTER_ACK:
        CHECK(s->before_ack && generation == ++s->generation
            && work && extent >= s->extent);
        s->extent = extent;
        s->exchanged = s->consumed = s->restored = s->before_ack = false;
        break;
    case WL_COLUMNAR_JOIN_PIPELINE_TEST_PRODUCER_DONE:
        CHECK(!s->exchanged && (s->schema_only || s->generation)
            && !s->producer_done && work);
        s->producer_done = true;
        break;
    case WL_COLUMNAR_JOIN_PIPELINE_TEST_AFTER_COMMIT:
        CHECK(s->producer_done && !s->committed && extent == s->extent
            && (!s->schema_only || s->restored));
        s->committed = true;
        break;
    }
}

static void
stream_advanced(const wl_columnar_eval_plan_numeric_attempt_t *record,
    uint32_t first, uint32_t consumed)
{
    stream_history_t *s = stage_stream;
    if (!s) return;
    CHECK(!s->advanced && record->control == active->control &&
        record->attempt_id == s->attempt && record->cursor == first + consumed
        && record->plan->ops[first].op == WL_PLAN_OP_JOIN
        && !record->join_host && !record->join_host_admitted
        && !record->join_host_governor && !active->events.count);
    if (s->schema_only && active->kind == 0)
        CHECK(consumed == 1 && !s->committed && !s->producer_done
            && !s->exchanged && !s->generation && !s->extent);
    else CHECK(consumed > 1 && s->committed);
    s->advanced = true;
}

static int
evaluate_stage(fixture_t *f, capture_t *image, bool schema_only)
{
    if (!streamed) return evaluate(f, f->s, image);
    stream_history_t history = {.schema_only = schema_only};
    stage_stream = &history;
    wl_columnar_eval_plan_test_join_advanced = stream_advanced;
    int rc = evaluate(f, f->s, image);
    stage_stream = NULL;
    wl_columnar_eval_plan_test_join_advanced = NULL;
    CHECK(!rc && history.advanced && (schema_only ?
        !history.generation && !history.extent : history.generation &&
        history.extent));
    wl_evaluation_control_report_t report;
    CHECK(!wl_evaluation_control_report(f->control, &report) &&
        report.attempt_id == history.attempt && report.consumed &&
        !report.result && !report.execution_status && !report.cleanup_status &&
        !report.stop_reason &&
        !wl_evaluation_control_active_attempt_id(f->control));
    return rc;
}

/* Unary prepared initializer reachability witness (#2367). The unary
 * BEGIN has no production caller; these selectors call it from the
 * BEFORE_COMMIT test hook of the JOIN host, run under the streamed
 * batch-fallback selectors, before the host commits. The hook is shared by
 * the streaming and non-streaming host paths and the stream is checked per
 * run, not per hook call. They show that this host state is accepted by the
 * BEGIN on its non-owned input branch, that a commit is refused while the
 * initializer is pending, and that a cancelled initializer leaves the host
 * commit and its public result intact. Commits rotate through three cases: a
 * cancellation before ADMIT, a cancellation after ADMIT and the first CLEAR,
 * and a one-short support at CAPTURE followed by the same cancellation after
 * ADMIT. */
static bool prepared_route;
static unsigned prepared_commits, prepared_cases[3];
static wl_columnar_eval_stack_unary_prepared_t prepared_target;

static bool
prepared_target_zero(void)
{
    static const wl_columnar_eval_stack_unary_prepared_t zero;
    return !memcmp(&prepared_target, &zero, sizeof(zero));
}

static uint64_t
prepared_original_consumed(
    const wl_columnar_eval_plan_numeric_attempt_t *owner)
{
    uint64_t consumed = 0;
    CHECK(!wl_evaluation_control_test_active_consumed(owner->control,
        owner->attempt_id, &consumed));
    return consumed;
}

/* One initializer action under a fresh support generation of the given
 * limit, then its FINISH, report and one-use ACK. A one-short support is
 * refused before the action fee is charged, so it consumes nothing and leaves
 * no ACK to take. */
static int
prepared_action(wl_columnar_eval_stack_cleanup_frame_t *frame,
    const wl_columnar_eval_plan_numeric_attempt_t *owner, bool cancel,
    uint64_t limit, bool *done)
{
    int support_owner = 0;
    wl_evaluation_control_t *support = NULL;
    CHECK(!wl_evaluation_control_create(limit, &support) &&
        !wl_evaluation_control_attach(support, &support_owner) &&
        !wl_evaluation_control_begin(support, &support_owner));
    uint64_t id = wl_evaluation_control_active_attempt_id(support);
    *done = false;
    int rc = cancel ? wl_columnar_eval_stack_unary_prepared_init_cancel_owned(
        frame, owner, support, id, done) :
        wl_columnar_eval_stack_unary_prepared_init_step_owned(frame, owner,
            support, id, done);
    bool funded = limit >= WL_COLUMNAR_EVAL_STACK_PREPARED_INIT_ACTION_WORK;
    if (funded) {
        CHECK(wl_columnar_eval_stack_unary_prepared_init_action_ack_owned(
                frame, owner, support, id) == EBUSY);
    }
    (void)wl_evaluation_control_finish(support, &support_owner, 0, 0);
    wl_evaluation_control_report_t report;
    CHECK(!wl_evaluation_control_report(support, &report) &&
        report.attempt_id == id && report.consumed == (funded ?
        WL_COLUMNAR_EVAL_STACK_PREPARED_INIT_ACTION_WORK : 0u));
    int ack = wl_columnar_eval_stack_unary_prepared_init_action_ack_owned(
        frame, owner, support, id);
    CHECK(funded ? !ack : ack != 0);
    CHECK(!wl_evaluation_control_detach(support, &support_owner));
    wl_evaluation_control_release(support);
    return rc;
}

static void
prepared_commit_witness(void)
{
    wl_col_session_t *sess = COL_SESSION(active->s);
    wl_columnar_eval_stack_cleanup_frame_t *frame = sess->cleanup_active;
    wl_columnar_eval_serial_framed_attempt_t *root = NULL;
    CHECK(frame && !wl_columnar_eval_stack_framed_context(frame, sess, &root)
        && root);
    const wl_columnar_eval_plan_numeric_attempt_t *owner = &root->child;
    CHECK(owner->control == active->control && owner->join_host &&
        owner->plan->ops[owner->cursor].op == WL_PLAN_OP_JOIN);
    const col_rel_t *input = NULL;
    bool owned = true;
    CHECK(!wl_columnar_eval_stack_unary_input_info_owned(frame, &input,
        &owned, owner) && input && !owned);
    uint64_t before = prepared_original_consumed(owner);
    memset(&prepared_target, 0, sizeof(prepared_target));
    bool selected = false, done = false;
    CHECK(!wl_columnar_eval_stack_auto_initializer_pending(frame) &&
        !test_unary_begin(&prepared_target, frame,
        owner, &selected) && selected &&
        wl_columnar_eval_stack_auto_initializer_pending(frame));
    /* Every case: a commit while the initializer is pending is refused before
     * it writes its out-parameter. */
    bool committed = true;
    CHECK(wl_columnar_eval_stack_unary_commit_numeric_join_owned(frame,
        &committed, owner) == EBUSY && committed);
    unsigned c = prepared_commits++ % 3u;
    ++prepared_cases[c];
    if (c == 2) {
        CHECK(prepared_action(frame, owner, false,
            WL_COLUMNAR_EVAL_STACK_PREPARED_INIT_ACTION_WORK - 1u, &done)
            == WL_EVALUATION_CONTROL_WORK_LIMIT && !done &&
            prepared_target_zero() &&
            prepared_original_consumed(owner) == before);
    }
    uint64_t admitted = 0;
    if (c) {
        /* CAPTURE, ADMIT and the first CLEAR. ADMIT takes the Original's one
         * fixed debit and a reference. */
        for (unsigned step = 0; step < 3; ++step) {
            CHECK(!prepared_action(frame, owner, false,
                WL_COLUMNAR_EVAL_STACK_PREPARED_INIT_ACTION_WORK, &done) &&
                !done);
            if (step == 0) CHECK(prepared_original_consumed(owner) == before);
        }
        admitted = 256u;
        CHECK(prepared_original_consumed(owner) == before + admitted);
        CHECK(wl_columnar_eval_stack_unary_commit_numeric_join_owned(frame,
            &committed, owner) == EBUSY && committed);
    }
    /* After ADMIT the cancellation clears the whole target again from byte
     * zero, one CLEAR_CHUNK per action; before ADMIT it owns no target bytes
     * and takes one action. */
    unsigned want = c ? (unsigned)((sizeof(prepared_target) +
        WL_COLUMNAR_EVAL_STACK_PREPARED_CLEAR_CHUNK - 1u) /
        WL_COLUMNAR_EVAL_STACK_PREPARED_CLEAR_CHUNK) : 1u;
    for (unsigned n = 1; ; ++n) {
        CHECK(n <= want && prepared_action(frame, owner, true,
            WL_COLUMNAR_EVAL_STACK_PREPARED_INIT_ACTION_WORK, &done) ==
            WL_EVALUATION_CONTROL_CANCELLED);
        if (done) {
            CHECK(n == want); break;
        }
    }
    CHECK(!wl_columnar_eval_stack_auto_initializer_pending(frame) &&
        prepared_target_zero() &&
        prepared_original_consumed(owner) == before + admitted);
}

static void
stream_event(wl_evaluation_control_t *control, unsigned event,
    uint64_t generation, uint32_t extent, uint64_t work)
{
    if (prepared_route
        && event == WL_COLUMNAR_JOIN_PIPELINE_TEST_BEFORE_COMMIT)
        prepared_commit_witness();
    if (wl_columnar_session_test_request_cut && finance_record) {
        CHECK(!finance_record->active && !finance_record->id &&
            finance_record->control != control);
        ++finance_native_calls;
    }
    stream_transition(control, event, generation, extent, work);
    CHECK(active && control == active->control);
    uint64_t id = wl_evaluation_control_active_attempt_id(control);
    CHECK(id);
    if (id != stream_attempt) {
        stream_attempt = id; stream_generation = 0;
    }
    if (event == WL_COLUMNAR_JOIN_PIPELINE_TEST_PRODUCE) ++stream_produced;
    if (event == WL_COLUMNAR_JOIN_PIPELINE_TEST_AFTER_ACK) {
        CHECK(generation == ++stream_generation); ++stream_acked;
    }
    if (pressure && !pressure_triggered) {
        if (event == WL_COLUMNAR_JOIN_PIPELINE_TEST_SINK_SCHEMA &&
            (mode == PRESSURE_SINK_DENIED || mode == PRESSURE_SINK_ALLOC)) {
            if (mode == PRESSURE_SINK_DENIED) pressure_reserve();
            else {
                wl_columnar_relation_test_constructor_fail_allocation = 1;
                pressure_triggered = true;
            }
        } else if (mode == PRESSURE_ACK_DENIED &&
            event == WL_COLUMNAR_JOIN_PIPELINE_TEST_AFTER_ACK && extent > 0) {
            CHECK(generation && work && stream_acked > pressure_acks_before);
            pressure_ack_generation = generation;
            pressure_reserve();
        }
    }
    bool before = event == WL_COLUMNAR_JOIN_PIPELINE_TEST_BEFORE_ACK;
    bool after = event == WL_COLUMNAR_JOIN_PIPELINE_TEST_AFTER_ACK;
    if (!stopped && generation >= 2 &&
        ((before && (mode == 5 || mode == 6)) ||
        (after && (mode == 7 || mode == 8))))
        stream_stop_now(control);
}
static void
stream_write(wl_evaluation_control_t *control, unsigned phase, uint64_t column,
    const col_rel_t *batch)
{
    CHECK(batch && batch->compound_kind == WIRELOG_COMPOUND_KIND_NONE
        && batch->ncols >= 2 && batch->column_types);
    if (phase != 1) return;
    ++stream_cells;
    if (!stopped && (mode == 1 || mode == 2) && column == 1) {
        CHECK(!batch->nrows); /* first cell is private; row not published */
        stream_stop_now(control);
    }
}
static uint32_t
stream_lane(const fixture_t *f, uint32_t physical)
{
    if (!f->join->project_count) return physical;
    for (uint32_t c = 0; c < f->join->project_count; ++c)
        if (f->join->project_indices[c] == physical) return c;
    CHECK(false); return 0;
}
static void
stream_filter(wl_evaluation_control_t *control, unsigned phase, uint64_t row)
{
    if (phase != 13 || control != active->control) return;
    wl_columnar_eval_serial_framed_attempt_t *root = NULL;
    CHECK(!wl_columnar_eval_stack_framed_context(COL_SESSION(
            active->s)->cleanup_active,
        COL_SESSION(active->s), &root));
    wl_columnar_filter_context_t *ctx = NULL;
    CHECK(!wl_columnar_eval_stack_filter_context_owned(COL_SESSION(
            active->s)->cleanup_active,
        &ctx, &root->child));
    CHECK(ctx->source.phase == WL_COLUMNAR_RELATION_SCALAR_SOURCE_HELD
        && ctx->source.descriptor->compound_kind == WIRELOG_COMPOUND_KIND_NONE
        && row < ctx->source.nrows);
    uint32_t y = stream_lane(active,
            active->left_width + (active->kind == 1 ? 3 : 1));
    CHECK(y < ctx->width && ctx->source.types[y] ==
        (active->kind == 2 ? WIRELOG_TYPE_STRING : WIRELOG_TYPE_INT64));
    /* The only matching rejected fact is literal y=0 / y="x". The other
     * rejected-looking input has a nonmatching key91. */
    bool reject = ctx->values[y] == active->ys[1];
    if (reject) ++stream_rejected; else ++stream_kept;
    if (reject && !stopped &&
        (mode == 3 || mode == 4)) stream_stop_now(control);
}
static void
run(unsigned kind, unsigned route, unsigned fault)
{
    fixture_t f = {.kind = kind, .route = route};
    const char *texts[] = {
        ".decl a(p:pair/2 inline,k:int64,x:int64)\n.decl b(k:int64,y:int64,flag:int64)\n"
        ".decl out(x:int64,y:int64)\nout(x,y):-a(pair(v,w),k,x),b(k,y,1),x<y.\n",
        ".decl a(k:int64,x:int64)\n.decl b(p:pair/2 inline,k:int64,y:int64,flag:int64)\n"
        ".decl out(x:int64,y:int64)\nout(x,y):-a(k,x),b(pair(v,w),k,y,1),x<y.\n",
        ".decl a(p:pair(symbol,float) inline,k:int64,x:int64)\n"
        ".decl b(k:int64,p:pair(symbol,int64) inline,flag:int64)\n"
        ".decl out(x:int64,y:string)\nout(x,y):-a(pair(tag,v),k,x),b(k,pair(y,w),1),strlen(y)>2.\n",
        ".decl a(p:pair(symbol,float) inline,k:int64,x:int64)\n"
        ".decl b(k:int64,p:pair(symbol,int64) inline,flag:int64)\n"
        ".decl out(x:int64,y:string)\nout(x,y):-a(pair(tag,v),k,x),b(j,pair(y,w),1),strlen(y)>2.\n"
    };
    const char *unfiltered[] = {
        ".decl a(p:pair/2 inline,k:int64,x:int64)\n.decl b(k:int64,y:int64,flag:int64)\n"
        ".decl out(x:int64,y:int64)\nout(x,y):-a(pair(v,w),k,x),b(k,y,flag).\n",
        ".decl a(k:int64,x:int64)\n.decl b(p:pair/2 inline,k:int64,y:int64,flag:int64)\n"
        ".decl out(x:int64,y:int64)\nout(x,y):-a(k,x),b(pair(v,w),k,y,flag).\n",
        ".decl a(p:pair(symbol,float) inline,k:int64,x:int64)\n"
        ".decl b(k:int64,p:pair(symbol,int64) inline,flag:int64)\n"
        ".decl out(x:int64,y:string)\nout(x,y):-a(pair(tag,v),k,x),b(k,pair(y,w),flag).\n"
    };
    const char *stream_texts[] = {
        ".decl a(p:pair/2 inline,k:int64,x:int64)\n.decl b(k:int64,y:int64,flag:int64)\n"
        ".decl out(x:int64,y:int64)\nout(x,y):-a(pair(v,w),k,x),b(k,y,flag),x<y.\n",
        ".decl a(k:int64,x:int64)\n.decl b(p:pair/2 inline,k:int64,y:int64,flag:int64)\n"
        ".decl out(x:int64,y:int64)\nout(x+1,y):-a(k,x),b(pair(v,w),k,y,flag),x<y.\n",
        ".decl a(p:pair(symbol,float) inline,k:float,x:int64)\n"
        ".decl b(k:float,p:pair(symbol,int64) inline,flag:int64)\n"
        ".decl out(x:int64,y:string)\nout(x,y):-a(pair(tag,v),k,x),b(k,pair(y,w),flag),x<flag.\n"
    };
    wirelog_error_t error;
    f.program =
        wirelog_parse_string(streamed ? stream_texts[kind] : configured ?
            unfiltered[kind] : texts[kind],
            &error);
    CHECK(f.program && !wl_plan_from_program(f.program, &f.plan));
    CHECK(f.plan->stratum_count == 1 && f.plan->strata[0].relation_count == 1);
    const wl_plan_relation_t *p = &f.plan->strata[0].relations[0];
    const wl_plan_op_t *join = NULL;
    for (uint32_t i = 0; i < p->op_count; ++i)
        if (p->ops[i].op == WL_PLAN_OP_JOIN) {
            CHECK(!join); join = &p->ops[i];
        }
    CHECK(join && !strcmp(join->right_relation,
        "b") &&
        (configured ? !join->right_filter_expr.size :
        join->right_filter_expr.size)
        && join->key_count == (kind == 3 ? 0u : 1u));
    if (kind != 3) CHECK(!strcmp(join->left_keys[0],
            kind == 1 ? "col0" : "col2")
            && !strcmp(join->right_keys[0], kind == 1 ? "col2" : "col0"));
    f.join = join;
    f.left_width = kind == 1 ? 2 : 4;
    f.right_width = !kind ? 3 : kind == 1 ? 5 : 4;
    f.tag = wl_intern_put(f.plan->intern, "tag");
    f.floating = wl_columnar_float_to_bits(1.5);
    int64_t values[] = {10, 0, 99, 20, 30};
    const char *strings[] = {"keep", "x", "ignored", "also", "more"};
    for (unsigned i = 0; i < 5;
        ++i) f.ys[i] = kind >= 2 ? wl_intern_put(f.plan->intern,
                strings[i]) : values[i];
    CHECK(!wl_evaluation_control_create(UINT64_C(1000000000), &f.control));
    wl_columnar_memory_resolution_t resolution =
    {.budget_bytes = WL_COLUMNAR_MEMORY_MIN_BUDGET,
     .usable_bytes =
         WL_COLUMNAR_MEMORY_MIN_BUDGET,
     .mode = WL_COLUMNAR_MEMORY_MODE_ENFORCING};
    f.governor = wl_columnar_memory_governor_ref_create(&resolution);
    CHECK(f.governor);
    wl_session_options_t options; wl_session_options_init(&options);
    options.evaluation_control = f.control;
    options.memory_governor = f.governor;
    configure("WIRELOG_JOIN_BATCH_BYTES",
        streamed ? "64" : configured ? "256" : NULL);
    configure("WIRELOG_JOIN_BATCH_STRICT",
        streamed && stream_strict ? "1" : NULL);
    configure("WIRELOG_JOIN_OUTPUT_LIMIT", NULL);
    CHECK(!wl_session_create_with_options(wl_backend_columnar(), f.plan, 1,
        &options, &f.s));
    CHECK(!wl_session_create(wl_backend_columnar(), f.plan, 1, &f.raw));
    if (route == 0) wl_session_set_delta_cb(f.s, capture, &f.events);
    active = &f; mode = 0; inline_seen = pairs = filter_rows = 0;
    stopped = joined_rejected = false;
    stream_produced = stream_acked = stream_rejected = stream_kept =
        stream_cells = 0;
    stream_attempt = stream_generation = 0;
    pressure_triggered = pressure_error_seen = false;
    pressure_ack_generation = 0;
    wl_columnar_memory_reservation_init(&pressure_peer);
    wl_columnar_join_pipeline_test_first_error = pressure
        ? pressure_first_error : NULL;
    wl_columnar_join_test_attempt_checkpoint = streamed ? NULL : checkpoint;
    if (streamed) {
        uint32_t ji = (uint32_t)(join - p->ops), tail = UINT32_MAX;
        CHECK(wl_columnar_join_pipeline_preflight(p, ji, COL_SESSION(f.s),
            &tail)
            == WL_COLUMNAR_JOIN_PIPELINE_ELIGIBLE && tail > ji);
        if (!fault && !pressure && !cap_policy && !stream_strict && kind == 2) {
            finance_refusals = finance_native_calls = return_payments = 0;
            mandatory_identity = registration_price = 0;
            paired_native = paired_previous = NULL;
            paired_finished = paired_checked = false;
            wl_columnar_eval_serial_test_body_native = ordinary_paired_native;
            wl_columnar_session_test_ordinary_registration =
                ordinary_registration;
            memset(stopped_finance, 0, sizeof(stopped_finance));
            wl_columnar_session_test_framed_grant_finished =
                ordinary_late_cancel;
            wl_columnar_session_test_source_tail = ordinary_late_work;
            wl_session_test_k3_return_receipt = ordinary_return_receipt;
            finance_record = NULL;
            wl_columnar_session_test_request_cut = ordinary_request;
            wl_columnar_eval_serial_test_source_finish = ordinary_finish;
        }
        wl_columnar_join_batch_test_prepare_checkpoint = stream_prepare;
        wl_columnar_join_pipeline_test_numeric_checkpoint = stream_event;
        wl_columnar_join_batch_test_control_checkpoint = stream_write;
        wl_columnar_filter_test_attempt_checkpoint = stream_filter;
    }
    wl_session_t *sessions[] = {f.s, f.raw};
    for (unsigned i = 0; i < 2; ++i) {
        insert_left(&f, sessions[i], 1, 1); insert_left(&f, sessions[i], 2, 2);
        if (!streamed) insert_left(&f, sessions[i], 1, 1); /* Duplicate control. */
        capture_t empty = {0};
        CHECK(!(i ? evaluate(&f, sessions[i], &empty) : evaluate_stage(&f,
            &empty, true)) && !empty.count);
    }
    capture_t old = {0};
    for (unsigned stage = 0; stage < 3; ++stage) {
        for (unsigned i = 0; i < 2; ++i) {
            if (!stage) for (unsigned n = 0; n < 4;
                    ++n) {
                    if (streamed || !configured || n == 0 || n == 3)
                        right_change(&f, sessions[i], n, false);
                }
            else if (stage == 1) {
                if (kind) insert_left(&f, sessions[i], 1, 3);
                else right_change(&f, sessions[i], 4, false);
            } else right_change(&f, sessions[i], 0, true);
        }
        if (stage == 1 && cap_policy) {
            /* Equal internal policy pressure on the same pending successor. */
            COL_SESSION(f.s)->join_output_limit = cap_limit;
            COL_SESSION(f.raw)->join_output_limit = cap_limit;
        }
        capture_t snap = {0}, raw_snap = {0};
        if (stage == 1 && (fault || cap_policy) &&
            (!cap_policy || cap_limit < 4)) {
            mode = fault; pairs = 0; stopped = false;
            if (pressure) {
                pressure_denials_before = wl_columnar_memory_denials(
                    wl_columnar_memory_governor_ref_get(f.governor));
                pressure_acks_before = stream_acked;
            }
            col_rel_t *head = session_find_rel(COL_SESSION(f.s), "out");
            col_rel_t *left = session_find_rel(COL_SESSION(f.s), "a"),
                *right = session_find_rel(COL_SESSION(f.s), "b");
            col_relation_snapshot_t ls = wl_columnar_relation_snapshot(left),
                rs = wl_columnar_relation_snapshot(right);
            uint32_t lm[8] = {0}, rm[8] = {0};
            uint32_t ln = left->compound_arity_len,
                rn = right->compound_arity_len;
            CHECK(ln <= 8 && rn <= 8);
            if (ln) memcpy(lm, left->compound_arity_map, ln * sizeof(*lm));
            if (rn) memcpy(rm, right->compound_arity_map, rn * sizeof(*rm));
            if (streamed && fault == 9) COL_SESSION(f.s)->join_output_limit = 3;
            int rc = evaluate(&f, f.s, &snap);
            int wanted = cap_policy ? EOVERFLOW : pressure ? (fault <=
                PRESSURE_ACK_DENIED
                ? ENOSPC : ENOMEM) : streamed && fault == 9 ? EOVERFLOW
                : (fault %
                2 ? WL_EVALUATION_CONTROL_CANCELLED :
                WL_EVALUATION_CONTROL_WORK_LIMIT);
            if (pressure && rc != wanted) fprintf(stderr,
                    "pressure kind=%u route=%u fault=%u strict=%u rc=%d expected=%d triggered=%u first_error=%u\n",
                    kind, route, fault, stream_strict, rc, wanted,
                    pressure_triggered, pressure_error_seen);
            CHECK((cap_policy || pressure ||
                (streamed && fault == 9) ? !stopped : stopped) &&
                rc == wanted
                && !snap.count && !f.events.count &&
                COL_SESSION(f.s)->pending_input_change
                && session_find_rel(COL_SESSION(f.s), "out") == head);
            image(f.s, &old, kind >= 2);
            CHECK(wl_columnar_relation_snapshot_equal(ls,
                wl_columnar_relation_snapshot(left))
                && wl_columnar_relation_snapshot_equal(rs,
                wl_columnar_relation_snapshot(right)));
            CHECK(left->compound_arity_len == ln &&
                right->compound_arity_len == rn);
            if (ln) CHECK(!memcmp(lm, left->compound_arity_map,
                    ln * sizeof(*lm)));
            if (rn) CHECK(!memcmp(rm, right->compound_arity_map,
                    rn * sizeof(*rm)));
            wl_evaluation_control_report_t report;
            CHECK(!wl_evaluation_control_report(f.control,
                &report) && report.result == rc
                && report.consumed && !report.cleanup_status);
            if (pressure) {
                CHECK(pressure_triggered && pressure_error_seen);
                CHECK(COL_SESSION(f.s)->memory_budget_denied ==
                    (fault <= PRESSURE_ACK_DENIED));
                if (fault ==
                    PRESSURE_ACK_DENIED) CHECK(pressure_ack_generation);
                sources_writable(left, right);
                CHECK(!wl_columnar_join_batch_test_prepare_fail_allocation
                    && !wl_columnar_relation_test_constructor_fail_allocation);
            }
            if (cap_policy) {
                capture_t failed_raw = {0};
                CHECK(COL_SESSION(f.s)->join_output_limit == cap_limit &&
                    COL_SESSION(f.raw)->join_output_limit == cap_limit);
                int raw_failure = evaluate(&f, f.raw, &failed_raw);
                if (raw_failure != EOVERFLOW) fprintf(stderr,
                        "cap kind=%u route=%u strict=%u limit=%u raw=%d\n",
                        kind, route, stream_strict, cap_limit, raw_failure);
                CHECK(raw_failure == EOVERFLOW && !failed_raw.count);
                /* Raw status is qualified under equal pressure; controlled
                 * old-head rollback is the distinct transaction assertion. */
                sources_writable(left, right);
            }
            CHECK(!wl_evaluation_control_reset(f.control)); mode = 0;
            if (cap_policy) {
                COL_SESSION(f.s)->join_output_limit = 4;
                COL_SESSION(f.raw)->join_output_limit = 4;
            }
            if (streamed && fault == 9) COL_SESSION(f.s)->join_output_limit = 4;
        }
        unsigned produced_before = stream_produced, acked_before = stream_acked,
            rejected_before = stream_rejected, kept_before = stream_kept;
        int controlled_rc = evaluate_stage(&f, &snap, false);
        int raw_rc = evaluate(&f, f.raw, &raw_snap);
        if (controlled_rc || raw_rc) fprintf(stderr,
                "kind=%u route=%u fault=%u stage=%u controlled=%d raw=%d\n",
                kind, route, fault, stage, controlled_rc, raw_rc);
        CHECK(!controlled_rc && !raw_rc);
        if (cap_policy && stage == 1) CHECK(stream_produced > produced_before
                && stream_acked > acked_before &&
                stream_rejected > rejected_before
                && stream_kept > kept_before);
        capture_t want = expected(&f, stage > 0, stage == 2);
        image(f.s, &want, kind >= 2); image(f.raw, &want, kind >= 2);
        if (route == 2) {
            same(&snap, &want); same(&raw_snap, &want);
        }
        if (route == 0) {
            capture_t ev = difference(&old, &want); same(&f.events, &ev);
            f.events.count = 0;
        }
        old = want;
        snap.count = raw_snap.count = 0;
        CHECK(!evaluate(&f, f.s, &snap) && !evaluate(&f, f.raw, &raw_snap));
        CHECK(!f.events.count);
        if (route == 2) {
            same(&snap, &want); same(&raw_snap, &want);
        }
    }
    CHECK(inline_seen == (kind == 0 ? 1u : kind == 1 ? 2u : 3u));
    if (streamed) CHECK(stream_produced && stream_acked >= 2 &&
            stream_rejected && stream_kept
            && (kind != 2 || stream_cells));
    else CHECK(pairs &&
            (configured ? !filter_rows : filter_rows && joined_rejected));
    wl_columnar_join_batch_test_prepare_checkpoint = NULL;
    wl_columnar_join_pipeline_test_first_error = NULL;
    if (wl_columnar_session_test_request_cut) {
        CHECK(finance_refusals == 10 && paired_finished && paired_checked &&
            finance_native_calls &&
            return_payments == 25);
        for (unsigned i = 0; i < 7; ++i) {
            wl_evaluation_control_report_t report;
            int stop =
                i == 1 ? WL_EVALUATION_CONTROL_WORK_LIMIT :
                WL_EVALUATION_CONTROL_CANCELLED;
            CHECK(stopped_finance[i] &&
                !wl_evaluation_control_active_attempt_id(stopped_finance[i]) &&
                !wl_evaluation_control_report(stopped_finance[i], &report) &&
                report.attempt_id == stopped_id[i] &&
                report.consumed == stopped_sum[i] &&
                (int)report.stop_reason == stop && report.result == stop &&
                !report.execution_status && !report.cleanup_status &&
                wl_evaluation_control_identity(stopped_finance[i]) !=
                mandatory_identity);
            wl_evaluation_control_release(stopped_finance[i]);
        }
        wl_columnar_session_test_framed_grant_finished = NULL;
        wl_columnar_session_test_source_tail = NULL;
        wl_session_test_k3_return_receipt = NULL;
        wl_columnar_session_test_ordinary_registration = NULL;
        wl_columnar_eval_serial_test_body_native = NULL;
        wl_evaluation_control_release(paired_native);
        wl_evaluation_control_release(paired_previous);
        wl_columnar_session_test_request_cut = NULL;
        wl_columnar_eval_serial_test_source_finish = NULL;
        finance_record = NULL;
    }
    wl_columnar_join_pipeline_test_numeric_checkpoint = NULL;
    wl_columnar_join_batch_test_control_checkpoint = NULL;
    wl_columnar_filter_test_attempt_checkpoint = NULL;
    wl_columnar_join_test_attempt_checkpoint = NULL; active = NULL;
    CHECK(!wl_session_try_destroy(&f.s) && !wl_session_try_destroy(&f.raw));
    wl_evaluation_control_release(f.control); wl_plan_free(f.plan);
    wirelog_program_free(f.program);
    CHECK(!wl_columnar_memory_reserved(wl_columnar_memory_governor_ref_get(
            f.governor)));
    wl_columnar_memory_governor_ref_release(f.governor);
}
int main(int argc, char **argv)
{
    cap_policy = argc >= 2 && !strncmp(argv[1], "cap-", 4);
    pressure = argc >= 2 && !strncmp(argv[1], "pressure-", 9);
    prepared_route = argc >= 2 && !strncmp(argv[1], "prepared-", 9);
    streamed = cap_policy || pressure || prepared_route ||
        (argc >= 2 && !strncmp(argv[1], "streamed-", 9));
    CHECK(argc == (streamed ? 4 : 2));
    configured = streamed || !strncmp(argv[1], "configured-", 11);
    const char *name = cap_policy ? argv[1] + 4 : streamed ? argv[1] +
        9 : configured ? argv[1] +
        11 : argv[1];
    unsigned route = !strcmp(name, "observed") ? 0 : !strcmp(name,
            "plain") ? 1 : 2;
    CHECK(route != 2 || !strcmp(name, "snapshot"));
    if (streamed) {
        unsigned kind = (unsigned)strtoul(argv[2], NULL, 10);
        stream_strict = !strcmp(argv[3], "1");
        CHECK(kind < 3 && (!strcmp(argv[3], "0") || stream_strict));
        if (cap_policy) {
            for (cap_limit = 2; cap_limit <= 4;
                ++cap_limit) run(kind, route, 0);
        } else {
            /* The prepared selectors witness healthy commits only. */
            unsigned faults = prepared_route ? 1u : 10u;
            for (unsigned fault = pressure ? PRESSURE_PREPARE_DENIED : 0;
                fault < (pressure ? PRESSURE_SINK_ALLOC + 1 : faults);
                ++fault) {
                if (!pressure && kind != 2 &&
                    (fault == 1 || fault == 2)) continue;
                run(kind, route, fault);
            }
        }
    } else for (unsigned kind = 0; kind < (configured ? 3u : 4u); ++kind)
            for (unsigned fault = 0; fault < 3;
                ++fault) run(kind, route, fault);
    if (prepared_route)
        CHECK(prepared_cases[0] && prepared_cases[1] && prepared_cases[2]);
    puts("INLINE JOIN physical source/predicate/signed retry histories passed");
    return 0;
}
