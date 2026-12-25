/* Persistent evaluator cleanup ownership (Issue #1661).
* Copyright (C) CleverPlant. Licensed under LGPL-3.0. */
#include "../wirelog/columnar/internal.h"
#include "../wirelog/thread.h"
#include "../wirelog/columnar/mem_ledger_publication.h"
#include <stdio.h>
#include <stdlib.h>

#define CHECK(c) do { if (!(c)) { \
                          fprintf(stderr, "%s:%d: %s\n", __FILE__, __LINE__, \
                              #c); exit(1); \
                      } } while (0)

static wl_col_session_t *
new_session(void)
{
    wl_col_session_t *s = calloc(1, sizeof(*s));
    wl_columnar_memory_resolution_t resolution = {
        .budget_bytes = 1024 * 1024, .usable_bytes = 1024 * 1024,
        .mode = WL_COLUMNAR_MEMORY_MODE_ENFORCING,
        .source = WL_COLUMNAR_MEMORY_SOURCE_ENV,
        .status = WL_COLUMNAR_MEMORY_OK
    };
    CHECK(s);
    wl_mem_ledger_init(&s->mem_ledger, 0);
    s->frontier_ops = &col_frontier_epoch_ops;
    s->memory_governor = wl_columnar_memory_governor_ref_create(&resolution);
    s->delta_pool = delta_pool_create(64, sizeof(col_rel_t), 65536);
    s->eval_arena = wl_arena_create(65536);
    CHECK(s->memory_governor && s->delta_pool && s->eval_arena);
    return s;
}

static uint64_t
reserved(wl_col_session_t *s)
{
    return wl_columnar_memory_reserved(
        wl_columnar_memory_governor_ref_get(s->memory_governor));
}

static void
destroy_session(wl_col_session_t *s)
{
    CHECK(!s->cleanup_active && !s->cleanup_pending);
    CHECK(s->cleanup_reserved_bytes == 0 && reserved(s) == 0);
    col_session_mem_sample(s);
    CHECK(atomic_load_explicit(&s->mem_ledger.subsys_bytes[
            WL_MEM_SUBSYS_TEMPORARY], memory_order_relaxed) == 0);
    delta_pool_destroy(s->delta_pool);
    wl_arena_free(s->eval_arena);
    wl_columnar_memory_governor_ref_release(s->memory_governor);
    free(s);
}

static uint32_t *
segments(void)
{
    uint32_t *p = malloc(2 * sizeof(*p));
    CHECK(p);
    p[0] = 0;
    p[1] = 1;
    return p;
}

static void
test_admission_and_nesting(void)
{
    wl_col_session_t *s = new_session();
    wl_columnar_eval_stack_cleanup_frame_t *frames[
        WL_COLUMNAR_EVAL_STACK_CLEANUP_MAX_FRAMES] = { 0 };
    wl_columnar_eval_stack_cleanup_frame_t *extra = NULL;
    CHECK(wl_columnar_eval_stack_cleanup_begin(s, &frames[0]) == 0);
    CHECK(wl_columnar_session_cleanup_ready(s) == 0);
    uint64_t bytes = reserved(s);
    CHECK(bytes > 0 && s->cleanup_reserved_bytes == bytes);
    wl_col_session_t *worker = calloc(1, sizeof(*worker));
    CHECK(worker && col_worker_session_create(s, 0, NULL, 0, worker) == 0);
    CHECK(!worker->cleanup_active && !worker->cleanup_pending
        && worker->cleanup_active_count == 0 &&
        worker->cleanup_pending_count == 0
        && worker->cleanup_reserved_bytes == 0);
    wl_columnar_eval_stack_cleanup_frame_t *worker_frame = NULL;
    CHECK(wl_columnar_eval_stack_cleanup_begin(worker, &worker_frame) == 0);
    CHECK(wl_columnar_session_cleanup_ready(worker) == 0);
    delta_pool_t *worker_pool = worker->delta_pool;
    wl_arena_t *worker_arena = worker->eval_arena;
    uint64_t active_bytes = reserved(s);
    CHECK(col_worker_session_destroy(worker) == EBUSY);
    CHECK(!worker->teardown_started && worker->cleanup_active == worker_frame
        && worker->cleanup_active_count == 1 &&
        worker->delta_pool == worker_pool
        && worker->eval_arena == worker_arena && reserved(s) == active_bytes);
    CHECK(wl_columnar_eval_stack_cleanup_finish(&worker_frame) == 0);
    CHECK(!worker_frame && !worker->cleanup_active);
    CHECK(col_worker_session_destroy(worker) == 0);
    free(worker);
    atomic_store_explicit(
        &wl_columnar_memory_governor_ref_get(s->memory_governor)->usable_bytes,
        bytes, memory_order_relaxed);
    CHECK(wl_columnar_eval_stack_cleanup_begin(s, &extra) == ENOSPC);
    CHECK(extra == NULL && reserved(s) == bytes &&
        s->cleanup_active_count == 1);
    atomic_store_explicit(
        &wl_columnar_memory_governor_ref_get(s->memory_governor)->usable_bytes,
        1024 * 1024, memory_order_relaxed);
    for (uint32_t i = 1; i < WL_COLUMNAR_EVAL_STACK_CLEANUP_MAX_FRAMES; i++)
        CHECK(wl_columnar_eval_stack_cleanup_begin(s, &frames[i]) == 0);
    CHECK(wl_columnar_eval_stack_cleanup_begin(s, &extra) == ENOBUFS);
    CHECK(extra == NULL && reserved(s)
        == bytes * WL_COLUMNAR_EVAL_STACK_CLEANUP_MAX_FRAMES);
    CHECK(wl_columnar_eval_stack_cleanup_finish(&frames[0]) == EBUSY);
    CHECK(frames[0] != NULL);
    CHECK(wl_columnar_eval_stack_cleanup_retry(s) == EBUSY);
    col_session_mem_sample(s);
    CHECK(atomic_load_explicit(&s->mem_ledger.subsys_bytes[
            WL_MEM_SUBSYS_TEMPORARY], memory_order_relaxed) == reserved(s));
    for (uint32_t i = WL_COLUMNAR_EVAL_STACK_CLEANUP_MAX_FRAMES; i > 0; i--)
        CHECK(wl_columnar_eval_stack_cleanup_finish(&frames[i - 1]) == 0);
    CHECK(wl_columnar_eval_stack_cleanup_retry(s) == 0);
    s->cleanup_reserved_bytes = UINT64_MAX;
    CHECK(wl_columnar_eval_stack_cleanup_begin(s, &extra) == EOVERFLOW);
    CHECK(extra == NULL && reserved(s) == 0);
    s->cleanup_reserved_bytes = 0;
    destroy_session(s);
}

static void
test_storage_refusal(unsigned storage)
{
    wl_col_session_t *s = new_session();
    wl_columnar_eval_stack_cleanup_frame_t *frame = NULL, *extra = NULL;
    col_rel_t *r = storage == 0 ? col_rel_new_auto("heap", 1)
        : col_rel_pool_new_auto(s->delta_pool,
            storage == 2 ? s->eval_arena : NULL, "pool", 1);
    col_rel_t *borrowed = col_rel_new_auto("borrowed", 1);
    wl_columnar_source_access_reader_t reader = { 0 };
    int64_t value = 42;
    CHECK(r && borrowed && col_rel_append_row(r, &value) == 0);
    CHECK(col_rel_source_reader_acquire(r, &reader) == 0);
    CHECK(wl_columnar_eval_stack_cleanup_begin(s, &frame) == 0);
    uint64_t bytes = reserved(s);
    eval_stack_t *stack = wl_columnar_eval_stack_cleanup_stack(frame);
    CHECK(eval_stack_push(stack, borrowed, false) == 0);
    stack->items[0].seg_boundaries = segments();
    stack->items[0].seg_count = 1;
    CHECK(eval_stack_push(stack, col_rel_new_auto("lower-owned", 1),
        true) == 0);
    CHECK(stack->items[1].rel);
    eval_entry_t *result = wl_columnar_eval_stack_cleanup_result(frame);
    result->rel = r;
    result->owned = true;
    result->seg_boundaries = segments();
    result->seg_count = 1;
    CHECK(wl_columnar_eval_stack_cleanup_finish(&frame) == EBUSY);
    CHECK(!frame && s->cleanup_pending_count == 1 && reserved(s) == bytes);
    col_session_mem_sample(s);
    CHECK(atomic_load_explicit(&s->mem_ledger.subsys_bytes[
            WL_MEM_SUBSYS_TEMPORARY], memory_order_relaxed) >= bytes);
    CHECK(wl_columnar_eval_stack_cleanup_begin(s, &extra) == EBUSY && !extra);
    CHECK(wl_columnar_eval_stack_cleanup_retry(s) == EBUSY);
    CHECK(wl_columnar_eval_stack_cleanup_retry(s) == EBUSY);
    CHECK(r->columns[0][0] == 42 && reserved(s) == bytes);
    CHECK(borrowed->ncols == 1);
    CHECK(col_rel_source_reader_release(&reader) == 0);
    CHECK(wl_columnar_eval_stack_cleanup_retry(s) == 0);
    CHECK(!s->cleanup_pending && s->cleanup_pending_count == 0);
    if (storage != 0)
        CHECK(r->columns == NULL && r->name == NULL);
    col_rel_destroy(borrowed);
    destroy_session(s);
}

static void
test_progress_past_refusal(void)
{
    wl_col_session_t *s = new_session();
    wl_columnar_eval_stack_cleanup_frame_t *a = NULL, *b = NULL;
    wl_columnar_source_access_reader_t ra = { 0 }, rb = { 0 };
    col_rel_t *one = col_rel_new_auto("one", 1);
    col_rel_t *two = col_rel_new_auto("two", 1);
    CHECK(one && two);
    CHECK(col_rel_source_reader_acquire(one, &ra) == 0);
    CHECK(col_rel_source_reader_acquire(two, &rb) == 0);
    CHECK(wl_columnar_eval_stack_cleanup_begin(s, &a) == 0);
    CHECK(wl_columnar_eval_stack_cleanup_begin(s, &b) == 0);
    CHECK(eval_stack_push(wl_columnar_eval_stack_cleanup_stack(a), one,
        true) == 0);
    CHECK(eval_stack_push(wl_columnar_eval_stack_cleanup_stack(b), two,
        true) == 0);
    CHECK(wl_columnar_eval_stack_cleanup_finish(&b) == EBUSY && !b);
    CHECK(wl_columnar_session_cleanup_ready(s) == EBUSY);
    CHECK(wl_columnar_eval_stack_cleanup_retry(s) == EBUSY);
    CHECK(wl_columnar_eval_stack_cleanup_finish(&a) == EBUSY && !a);
    CHECK(s->cleanup_pending_count == 2);
    uint64_t bytes = reserved(s);
    CHECK(col_rel_source_reader_release(&rb) == 0);
    CHECK(wl_columnar_eval_stack_cleanup_retry(s) == EBUSY);
    CHECK(s->cleanup_pending_count == 1 && reserved(s) == bytes / 2);
    CHECK(col_rel_source_reader_release(&ra) == 0);
    CHECK(wl_columnar_eval_stack_cleanup_retry(s) == 0);
    destroy_session(s);
}

struct reader_context {
    wl_columnar_source_access_reader_t reader;
    unsigned destroyed;
};

static wl_columnar_continuation_status_t
unused_produce(void *ctx, const wl_columnar_continuation_cursor_t *cursor,
    wl_columnar_continuation_batch_t *batch)
{
    (void)ctx;
    (void)cursor;
    (void)batch;
    return WL_COLUMNAR_CONTINUATION_DONE;
}

static void
release_reader(void *ctx)
{
    struct reader_context *context = ctx;
    CHECK(col_rel_source_reader_release(&context->reader) == 0);
    context->destroyed++;
}

static void
test_continuation_reader_cleanup(void)
{
    wl_col_session_t *s = new_session();
    wl_columnar_eval_stack_cleanup_frame_t *outer = NULL, *inner = NULL;
    struct reader_context context = { 0 };
    col_rel_t *r = col_rel_new_auto("reader-owned", 1);
    CHECK(r && col_rel_source_reader_acquire(r, &context.reader) == 0);
    wl_columnar_continuation_producer_t producer = {
        .context = &context, .produce = unused_produce,
        .destroy = release_reader
    };
    wl_columnar_continuation_cursor_t cursor = { 0 };
    wl_columnar_continuation_t *cont =
        wl_columnar_continuation_create(&producer,
            &cursor);
    CHECK(cont);
    CHECK(wl_columnar_eval_stack_cleanup_begin(s, &outer) == 0);
    CHECK(eval_stack_push_continuation(
            wl_columnar_eval_stack_cleanup_stack(outer), cont) == 0);
    CHECK(wl_columnar_eval_stack_cleanup_begin(s, &inner) == 0);
    CHECK(eval_stack_push(wl_columnar_eval_stack_cleanup_stack(inner), r,
        true) == 0);
    CHECK(wl_columnar_eval_stack_cleanup_finish(&inner) == EBUSY);
    CHECK(wl_columnar_eval_stack_cleanup_finish(&outer) == 0);
    CHECK(context.destroyed == 1);
    CHECK(wl_columnar_eval_stack_cleanup_retry(s) == 0);
    CHECK(context.destroyed == 1);
    destroy_session(s);
}

struct deferred_cleanup {
    struct reader_context reader;
    wl_columnar_eval_stack_cleanup_frame_t *frame;
    wl_col_session_t *session;
    unsigned pending_during_publish;
};

static wl_columnar_continuation_status_t
deferred_cleanup_produce(void *ctx,
    const wl_columnar_continuation_cursor_t *cursor,
    wl_columnar_continuation_batch_t *batch)
{
    (void)cursor; (void)batch;
    struct deferred_cleanup *d = ctx;
    /* The producer is genuinely publishing: destroy is deferred by its real
     * protocol, while finish consumes the only mutable frame handle. */
    CHECK(wl_columnar_eval_stack_cleanup_finish(&d->frame) == EBUSY &&
        !d->frame && d->session->cleanup_pending_count == 1 &&
        !d->reader.destroyed);
    d->pending_during_publish++;
    return WL_COLUMNAR_CONTINUATION_DONE;
}

static void
deferred_cleanup_destroy(void *ctx)
{
    struct deferred_cleanup *d = ctx;
    release_reader(&d->reader);
}

static wl_columnar_continuation_status_t
unused_sink_batch(void *ctx, const wl_columnar_continuation_batch_t *batch)
{
    (void)ctx; (void)batch;
    CHECK(false); return WL_COLUMNAR_CONTINUATION_INVALID;
}

static wl_columnar_continuation_status_t
unused_sink_reserve(void *ctx, uint64_t bytes, uint32_t rows)
{
    (void)ctx; (void)bytes; (void)rows;
    CHECK(false); return WL_COLUMNAR_CONTINUATION_INVALID;
}

static wl_columnar_continuation_status_t
unused_sink_commit(void *ctx, bool *committed)
{
    (void)ctx; (void)committed;
    CHECK(false); return WL_COLUMNAR_CONTINUATION_INVALID;
}

static void
unused_sink_abort(void *ctx)
{
    (void)ctx; CHECK(false);
}

static void
test_deferred_publishing_cleanup(void)
{
    wl_col_session_t *s = new_session();
    struct deferred_cleanup d = {.session = s};
    col_rel_t *r = col_rel_new_auto("deferred-publishing", 1);
    CHECK(r && !col_rel_source_reader_acquire(r, &d.reader.reader));
    CHECK(!wl_columnar_eval_stack_cleanup_begin(s, &d.frame));
    wl_columnar_continuation_producer_t producer = {
        .context = &d, .produce = deferred_cleanup_produce,
        .destroy = deferred_cleanup_destroy
    };
    wl_columnar_continuation_cursor_t cursor = {0};
    wl_columnar_continuation_t *cont =
        wl_columnar_continuation_create(&producer, &cursor);
    eval_stack_t *stack = wl_columnar_eval_stack_cleanup_stack(d.frame);
    CHECK(cont && !eval_stack_push_continuation(stack, cont));
    CHECK(!eval_stack_push(stack, r, true));
    wl_columnar_continuation_sink_t sink = {
        .begin = unused_sink_batch, .reserve = unused_sink_reserve,
        .append = unused_sink_batch, .commit = unused_sink_commit,
        .abort = unused_sink_abort
    };
    CHECK(wl_columnar_continuation_publish(cont,
        &sink) == WL_COLUMNAR_CONTINUATION_DONE);
    CHECK(d.pending_during_publish == 1 && d.reader.destroyed == 1);
    CHECK(!wl_columnar_eval_stack_cleanup_retry(s) && !s->cleanup_pending);
    CHECK(d.reader.destroyed == 1);
    destroy_session(s);
}

static void
test_indexed_nested_retry(void)
{
    wl_col_session_t *s = new_session();
    for (unsigned cycle = 0; cycle < 3; ++cycle) {
        wl_columnar_eval_stack_cleanup_frame_t *frames[3] = {0};
        wl_columnar_eval_cleanup_receipt_key_t keys[3];
        wl_columnar_source_access_reader_t held[3] = {0};
        struct reader_context cross = {0};
        uint64_t costs[3];
        for (unsigned i = 0; i < 3; ++i) {
            uint64_t baseline = reserved(s);
            CHECK(
                !
                wl_columnar_eval_stack_cleanup_begin_receipted_attempt_controlled
                (
                    s, &frames[i], NULL, 17+i, 100+i, &keys[i]));
            eval_stack_t *stack =
                wl_columnar_eval_stack_cleanup_stack(frames[i]);
            col_rel_t *r = NULL;
            CHECK(!wl_columnar_relation_new_auto_governed("wide",
                i == 1 ? 257 : 1, 1, false, s->memory_governor, &r));
            costs[i] = reserved(s) - baseline;
            CHECK(r && !col_rel_source_reader_acquire(r, &held[i]));
            if (i == 0) {
                wl_columnar_continuation_producer_t producer = {
                    .context = &cross, .produce = unused_produce,
                    .destroy = release_reader
                };
                wl_columnar_continuation_cursor_t cursor = {0};
                wl_columnar_continuation_t *continuation =
                    wl_columnar_continuation_create(&producer, &cursor);
                CHECK(continuation && !eval_stack_push_continuation(stack,
                    continuation));
            }
            if (i == 1) CHECK(!col_rel_source_reader_acquire(r, &cross.reader));
            CHECK(!eval_stack_push(stack, r, true));
            CHECK(!wl_columnar_eval_stack_cleanup_receipt_prepare(frames[i],
                &keys[i], EOVERFLOW, i == 1));
        }
        uint64_t bytes = reserved(s);
        CHECK(bytes > s->cleanup_reserved_bytes && costs[1] > costs[0]);
        for (unsigned i = 3; i-- > 0;) {
            wl_columnar_eval_cleanup_outcome_t outcome;
            CHECK(wl_columnar_eval_stack_cleanup_finish_receipted(&frames[i],
                &keys[i], &outcome) == EBUSY && !frames[i] &&
                outcome ==
                WL_COLUMNAR_EVAL_CLEANUP_OUTCOME_TRANSFERRED_TO_PENDING);
            CHECK(cross.destroyed == (i == 0));
        }
        CHECK(s->cleanup_pending_count == 3 && reserved(s) == bytes);
        wl_columnar_eval_stack_cleanup_frame_t *middle =
            s->cleanup_pending_owners[1];
        CHECK(middle && s->cleanup_pending == s->cleanup_pending_owners[0]);
        s->cleanup_pending_owners[1] = NULL;
        CHECK(wl_columnar_eval_stack_cleanup_receipt_retry(s,
            &keys[1]) == ENOENT);
        s->cleanup_pending_owners[1] = s->cleanup_pending;
        CHECK(wl_columnar_eval_stack_cleanup_receipt_retry(s,
            &keys[1]) == EINVAL);
        s->cleanup_pending_owners[1] = middle;
        CHECK(wl_columnar_eval_stack_cleanup_receipt_retry(s,
            &keys[1]) == EBUSY);
        CHECK(reserved(s) == bytes && s->cleanup_pending_count == 3);
        const unsigned order[] = {1, 2, 0};
        for (unsigned j = 0; j < 3; ++j) {
            unsigned i = order[j];
            CHECK(!col_rel_source_reader_release(&held[i]));
            CHECK(!wl_columnar_eval_stack_cleanup_receipt_retry(s, &keys[i]));
            CHECK(!wl_columnar_eval_stack_cleanup_receipt_retry(s, &keys[i]));
            CHECK(s->cleanup_pending_count == 2-j &&
                !s->cleanup_pending_owners[i]);
            bytes -= costs[i];
            CHECK(reserved(s) == bytes && cross.destroyed == 1);
            wl_columnar_eval_cleanup_receipt_t receipt;
            CHECK(!wl_columnar_eval_stack_cleanup_receipt_read(s, &keys[i],
                &receipt));
            CHECK(receipt.state == WL_COLUMNAR_EVAL_CLEANUP_RECEIPT_FREED &&
                receipt.result == EOVERFLOW && receipt.committed == (i == 1) &&
                !receipt.cleanup_result);
            CHECK(!wl_columnar_eval_stack_cleanup_receipt_ack(s, &keys[i]));
            CHECK(wl_columnar_eval_stack_cleanup_receipt_ack(s,
                &keys[i]) == ENOENT);
        }
        CHECK(!s->cleanup_pending && !s->cleanup_reserved_bytes &&
            !reserved(s));
    }
    destroy_session(s);
}

static void
test_worker_pending_owner_copy(void)
{
    wl_col_session_t *s = new_session();
    wl_columnar_eval_stack_cleanup_frame_t *frame = NULL;
    wl_columnar_eval_cleanup_receipt_key_t key;
    CHECK(!wl_columnar_eval_stack_cleanup_begin_receipted_attempt_controlled(
            s, &frame, NULL, 17, 99, &key));
    col_rel_t *r = col_rel_new_auto("worker-copy-pending", 1);
    wl_columnar_source_access_reader_t reader = {0};
    CHECK(r && !col_rel_source_reader_acquire(r, &reader));
    CHECK(!eval_stack_push(wl_columnar_eval_stack_cleanup_stack(frame), r,
        true));
    CHECK(!wl_columnar_eval_stack_cleanup_receipt_prepare(frame, &key, 37,
        false));
    wl_columnar_eval_cleanup_outcome_t outcome;
    CHECK(wl_columnar_eval_stack_cleanup_finish_receipted(&frame, &key,
        &outcome) == EBUSY && !frame);
    CHECK(s->cleanup_pending_owners[0] == s->cleanup_pending &&
        s->cleanup_pending);
    wl_col_session_t *worker = calloc(1, sizeof(*worker));
    CHECK(worker && !col_worker_session_create(s, 0, NULL, 0, worker));
    for (unsigned i = 0; i < WL_COLUMNAR_EVAL_STACK_CLEANUP_MAX_FRAMES; ++i)
        CHECK(!worker->cleanup_pending_owners[i] &&
            worker->cleanup_receipts[i].state ==
            WL_COLUMNAR_EVAL_CLEANUP_RECEIPT_FREE);
    CHECK(!worker->cleanup_pending && !worker->cleanup_active &&
        s->cleanup_pending_owners[0] == s->cleanup_pending);
    CHECK(!col_worker_session_destroy(worker)); free(worker);
    CHECK(!col_rel_source_reader_release(&reader));
    CHECK(!wl_columnar_eval_stack_cleanup_receipt_retry(s, &key));
    CHECK(!s->cleanup_pending_owners[0]);
    CHECK(!wl_columnar_eval_stack_cleanup_receipt_ack(s, &key));
    destroy_session(s);
}

static int frame_owner;
static wl_evaluation_control_t *frame_control;
static wl_columnar_memory_governor_t *frame_governor;
static wl_columnar_memory_reservation_t frame_peer;
static unsigned frame_event, frame_stop, frame_mode, frame_later;
static unsigned frame_kinds[2048], frame_phases[2048];
static uint64_t frame_progress[2048];
static unsigned frame_failed_cas, frame_physical;
static bool frame_restarted, frame_contention, frame_peer_added;
static bool frame_cleanup_restart;
static wl_columnar_memory_governor_ref_t *frame_drop_ref;
static bool frame_target;
static unsigned frame_target_kind, frame_target_phase;
static wl_evaluation_control_report_t frame_old;
enum { FRAME_LOCAL, FRAME_PHASE, FRAME_WORK, FRAME_BEFORE, FRAME_AFTER };

static wl_evaluation_control_t *
frame_begin(uint64_t limit)
{
    frame_event = frame_later = frame_failed_cas = frame_physical = 0;
    frame_restarted = frame_peer_added = false;
    frame_control = NULL;
    CHECK(wl_evaluation_control_create(limit, &frame_control) == 0);
    CHECK(wl_evaluation_control_attach(frame_control, &frame_owner) == 0);
    CHECK(wl_evaluation_control_begin(frame_control, &frame_owner) == 0);
    return frame_control;
}

static void
frame_restart(void)
{
    CHECK(!frame_restarted);
    int result = wl_evaluation_control_finish(frame_control, &frame_owner, 0,
            0);
    CHECK(result == 0 || (frame_cleanup_restart
        && result == WL_EVALUATION_CONTROL_WORK_LIMIT));
    CHECK(wl_evaluation_control_report(frame_control, &frame_old) == 0);
    CHECK(wl_evaluation_control_reset(frame_control) == 0);
    CHECK(wl_evaluation_control_begin(frame_control, &frame_owner) == 0);
    frame_restarted = true;
}

static uint64_t
frame_finish(int result)
{
    wl_evaluation_control_report_t report;
    CHECK(frame_later == 0);
    uint64_t id = wl_evaluation_control_active_attempt_id(frame_control);
    CHECK(wl_evaluation_control_finish(frame_control, &frame_owner,
        frame_restarted ? 0 : result > 0 ? result : 0, 0)
        == (frame_restarted ? 0 : result));
    CHECK(wl_evaluation_control_report(frame_control, &report) == 0);
    CHECK(report.attempt_id == id);
    if (frame_restarted)
        CHECK(id != frame_old.attempt_id && report.consumed == 0
            && report.result == 0 && report.execution_status == 0
            && report.cleanup_status == 0
            && report.stop_reason == WL_EVALUATION_CONTROL_NONE);
    CHECK(wl_evaluation_control_detach(frame_control, &frame_owner) == 0);
    wl_evaluation_control_release(frame_control);
    frame_control = NULL;
    return frame_restarted ? frame_old.consumed : report.consumed;
}

static void
frame_forward(wl_evaluation_control_t *c, unsigned kind, unsigned phase)
{
    CHECK(c == frame_control);
    if (frame_restarted) {
        frame_later++;
        return;
    }
    CHECK(frame_event < 2048);
    frame_kinds[frame_event] = kind;
    frame_phases[frame_event++] = phase;
    if (frame_target && !frame_stop && kind == frame_target_kind
        && phase == frame_target_phase)
        frame_stop = frame_event;
    if (frame_event != frame_stop)
        return;
    if (frame_mode == 0)
        wl_evaluation_control_request_cancel(c);
    else if (frame_mode == 1)
        CHECK(wl_evaluation_control_charge(c, UINT64_MAX) == EOVERFLOW);
    else
        frame_restart();
}

static void
frame_checkpoint(wl_evaluation_control_t *c, unsigned phase, uint64_t progress)
{
    (void)progress;
    if (phase == WL_COLUMNAR_EVAL_STACK_PHYSICAL_FREED_PHASE) {
        CHECK(!c);
        frame_physical++;
        if (frame_governor)
            CHECK(wl_columnar_memory_reserved(frame_governor)
                > (frame_peer_added ? 17 : 0));
        if (frame_cleanup_restart)
            frame_restart();
        return;
    }
    if (frame_drop_ref && phase == WL_COLUMNAR_EVAL_STACK_MOVED_PHASE) {
        wl_columnar_memory_governor_ref_release(frame_drop_ref);
        frame_drop_ref = NULL;
    }
    if (!frame_restarted && frame_event < 2048)
        frame_progress[frame_event] = progress;
    frame_forward(c, FRAME_LOCAL, phase);
}

static void
frame_gov_phase(wl_evaluation_control_t *c,
    wl_columnar_memory_reservation_t *token, unsigned phase)
{
    if (!c) return;
    CHECK(token && token->identity == token);
    frame_forward(c, FRAME_PHASE, phase);
}

static void
frame_gov_work(wl_evaluation_control_t *c, uint64_t work)
{
    if (!c) return;
    CHECK(work > 0 && work <= WL_EVALUATION_CONTROL_QUANTUM);
    frame_forward(c, FRAME_WORK, 0);
}

static void *
frame_peer_reserve(void *arg)
{
    CHECK(wl_columnar_memory_reserve(arg, 17, &frame_peer));
    return NULL;
}

static void
frame_gov_before(wl_evaluation_control_t *c,
    wl_columnar_memory_governor_t *g, uint64_t total, bool overflow)
{
    (void)total; (void)overflow;
    if (!c) return;
    if (frame_contention && !frame_peer_added) {
        wl_thread_t tid;
        CHECK(wl_thread_create(&tid, frame_peer_reserve, g) == 0);
        CHECK(wl_thread_join(&tid) == 0);
        frame_peer_added = true;
    }
    frame_forward(c, FRAME_BEFORE, 0);
}

static void
frame_gov_after(wl_evaluation_control_t *c,
    wl_columnar_memory_governor_t *g, bool success, bool overflow)
{
    (void)g; (void)overflow;
    if (!c) return;
    if (!success) frame_failed_cas++;
    frame_forward(c, FRAME_AFTER, 0);
}

static void
frame_hooks(bool enabled)
{
    wl_columnar_eval_stack_test_checkpoint = enabled ? frame_checkpoint : NULL;
    wl_columnar_memory_governor_test_checkpoint =
        enabled ? frame_gov_phase : NULL;
    wl_columnar_memory_governor_test_work_checkpoint =
        enabled ? frame_gov_work : NULL;
    wl_columnar_memory_governor_test_before_total_cas =
        enabled ? frame_gov_before : NULL;
    wl_columnar_memory_governor_test_after_total_cas =
        enabled ? frame_gov_after : NULL;
}

static int
frame_admit(wl_col_session_t *s, wl_columnar_eval_stack_cleanup_frame_t **out)
{
    return wl_columnar_eval_stack_cleanup_begin_attempt_controlled(s, out,
               frame_control,
               wl_evaluation_control_active_attempt_id(frame_control));
}

static uint64_t
frame_cost(bool governed)
{
    uint64_t n = (wl_columnar_eval_stack_test_allocation_size() + 15) / 16;
    return (governed ? UINT64_C(1726) : UINT64_C(928)) + UINT64_C(224) * n;
}

static void
test_frame_literal_admissions(void)
{
    /* Independent literal debit schedule; count ZERO chunks over the complete
     * physical allocation, including the private automatic receipt tail. */
    uint64_t n = (wl_columnar_eval_stack_test_allocation_size() + 15) / 16;
    for (unsigned governed = 0; governed < 2; governed++) {
        wl_col_session_t *s = new_session();
        wl_columnar_memory_governor_ref_t *saved = s->memory_governor;
        if (!governed) s->memory_governor = NULL;
        uint64_t fees[1024]; unsigned count = 0;
        fees[count++] = 128; fees[count++] = 160;
        if (governed) {
            fees[count++] = 240; fees[count++] = 74; fees[count++] = 54;
            fees[count++] = 84; fees[count++] = 29;
        }
        fees[count++] = 160;
        CHECK(n + count + 8 < 1024);
        for (uint64_t i = 0; i < n; i++) fees[count++] = 224;
        fees[count++] = 128; fees[count++] = 192;
        if (governed) {
            fees[count++] = 160; fees[count++] = 74;
            fees[count++] = 54; fees[count++] = 29;
        }
        fees[count++] = 160;
        uint64_t prefix = 0;
        for (unsigned i = 0; i < count; i++) {
            uint64_t previous = prefix; prefix += fees[i];
            for (unsigned exact = 0; exact < 2; exact++) {
                frame_begin(exact ? prefix : prefix - 1);
                wl_columnar_eval_stack_cleanup_frame_t *out = NULL;
                int rc = frame_admit(s, &out);
                bool final = exact && i + 1 == count;
                CHECK(rc == (final ? 0 : WL_EVALUATION_CONTROL_WORK_LIMIT));
                CHECK(frame_finish(rc) == (exact ? prefix : previous));
                if (final) {
                    CHECK(out &&
                        wl_columnar_eval_stack_cleanup_stack(out)->top == 0);
                    CHECK(wl_columnar_eval_stack_cleanup_finish(&out) == 0);
                } else CHECK(!out);
                CHECK(!s->cleanup_active && !s->cleanup_pending
                    && s->cleanup_active_count == 0 &&
                    s->cleanup_reserved_bytes == 0);
                if (governed) CHECK(reserved(s) == 0);
                CHECK(wl_columnar_memory_governor_ref_is_sole(saved));
            }
        }
        CHECK(prefix == frame_cost(governed));
        s->memory_governor = saved;
        destroy_session(s);
    }
}

static void
test_frame_all_interruptions(void)
{
    frame_hooks(true);
    for (unsigned governed = 0; governed < 2; governed++) {
        wl_col_session_t *s = new_session();
        wl_columnar_memory_governor_ref_t *saved = s->memory_governor;
        if (!governed) s->memory_governor = NULL;
        frame_governor =
            governed ? wl_columnar_memory_governor_ref_get(saved) : NULL;
        frame_stop = 0;
        frame_begin(0);
        wl_columnar_eval_stack_cleanup_frame_t *out = NULL;
        CHECK(frame_admit(s, &out) == 0);
        unsigned total = frame_event;
        unsigned kinds[2048]; memcpy(kinds, frame_kinds, sizeof(kinds));
        CHECK(frame_finish(0) == frame_cost(governed));
        CHECK(wl_columnar_eval_stack_cleanup_finish(&out) == 0);
        for (unsigned mode = 0; mode < 3; mode++) {
            for (unsigned stop = 1; stop <= total; stop++) {
                frame_stop = stop; frame_mode = mode;
                frame_begin(0);
                CHECK(!out);
                int rc = frame_admit(s, &out);
                CHECK(rc == (mode == 0 ? WL_EVALUATION_CONTROL_CANCELLED
                    : mode == 1 ? EOVERFLOW : EINVAL));
                CHECK(!out && !s->cleanup_active && !s->cleanup_pending
                    && s->cleanup_active_count == 0 &&
                    s->cleanup_reserved_bytes == 0);
                unsigned suffix = mode == 2 ? 0
                    : kinds[stop - 1] == FRAME_BEFORE ? 2
                    : kinds[stop - 1] == FRAME_AFTER ? 1 : 0;
                CHECK(frame_event == stop + suffix);
                (void)frame_finish(rc);
                if (governed) CHECK(reserved(s) == 0);
                CHECK(wl_columnar_memory_governor_ref_is_sole(saved));
            }
        }
        frame_stop = 0;
        s->memory_governor = saved;
        destroy_session(s);
    }
    frame_governor = NULL;
    frame_hooks(false);
}

static void
test_frame_faults_and_peer(void)
{
    wl_col_session_t *s = new_session();
    frame_governor = wl_columnar_memory_governor_ref_get(s->memory_governor);
    frame_hooks(true); frame_stop = 0;
    wl_columnar_eval_stack_cleanup_frame_t *out = NULL;
    wl_columnar_eval_stack_test_fail_allocation = 0;
    frame_begin(0);
    CHECK(frame_admit(s, &out) == ENOMEM && !out);
    CHECK(frame_finish(ENOMEM) == 929 && reserved(s) == 0 &&
        frame_physical == 0);
    wl_columnar_eval_stack_test_fail_allocation = -1;
    atomic_store_explicit(&frame_governor->usable_bytes, 1,
        memory_order_relaxed);
    frame_begin(0);
    CHECK(frame_admit(s, &out) == ENOSPC && !out && s->memory_budget_denied);
    CHECK(frame_finish(ENOSPC) == 740 && reserved(s) == 0);
    s->memory_budget_denied = false;
    atomic_store_explicit(&frame_governor->usable_bytes, 1024 * 1024,
        memory_order_relaxed);
    frame_contention = true;
    wl_columnar_memory_reservation_init(&frame_peer);
    frame_begin(0);
    CHECK(frame_admit(s,
        &out) == 0 && out && frame_peer_added && frame_failed_cas == 1);
    CHECK(frame_finish(0) == frame_cost(true) + 84);
    CHECK(wl_columnar_eval_stack_cleanup_finish(&out) == 0 &&
        reserved(s) == 17);
    CHECK(wl_columnar_memory_rollback(&frame_peer) && reserved(s) == 0);
    frame_contention = false;
    /* Mandatory partial-allocation retirement may restart the control, but
     * cannot charge or publish into the new attempt. Stop first zero chunk. */
    frame_stop = 0;
    frame_cleanup_restart = true;
    frame_begin(929);
    CHECK(frame_admit(s, &out) == WL_EVALUATION_CONTROL_WORK_LIMIT && !out);
    CHECK(frame_physical == 1 && frame_restarted);
    CHECK(frame_finish(WL_EVALUATION_CONTROL_WORK_LIMIT) == 929);
    frame_cleanup_restart = false;
    frame_hooks(false); frame_governor = NULL;
    destroy_session(s);
}

static void
test_frame_typed_precedence(void)
{
    wl_col_session_t *s = new_session();
    frame_governor = wl_columnar_memory_governor_ref_get(s->memory_governor);
    frame_hooks(true);
    for (unsigned allocation = 0; allocation < 2; allocation++) {
        for (unsigned mode = 0; mode < 3; mode++) {
            frame_mode = mode; frame_stop = 0; frame_target = true;
            frame_target_kind = FRAME_LOCAL;
            frame_target_phase =
                allocation ? WL_COLUMNAR_EVAL_STACK_ALLOCATION_PHASE
                : WL_COLUMNAR_EVAL_STACK_RESERVE_PHASE;
            s->memory_budget_denied = false;
            atomic_store_explicit(&frame_governor->usable_bytes,
                allocation ? 1024 * 1024 : 1, memory_order_relaxed);
            wl_columnar_eval_stack_test_fail_allocation = allocation ? 0 : -1;
            frame_begin(0);
            wl_columnar_eval_stack_cleanup_frame_t *out = NULL;
            int expected = mode == 0 ? allocation ? ENOMEM : ENOSPC
                : mode == 1 ? EOVERFLOW : EINVAL;
            CHECK(frame_admit(s, &out) == expected && !out && frame_stop);
            CHECK(frame_event == frame_stop && reserved(s) == 0);
            CHECK(s->memory_budget_denied == !allocation);
            (void)frame_finish(expected);
        }
    }
    wl_columnar_eval_stack_test_fail_allocation = -1;
    /* Child VERDICT cancellation owes the work seam and returned-status
     * caller seam. Positive/stale stop before authoritative status/flag. */
    for (unsigned mode = 0; mode < 3; mode++) {
        frame_mode = mode; frame_stop = 0; frame_target = true;
        frame_target_kind = FRAME_PHASE;
        frame_target_phase = WL_COLUMNAR_MEMORY_GOVERNOR_VERDICT;
        s->memory_budget_denied = false;
        atomic_store_explicit(&frame_governor->usable_bytes, 1,
            memory_order_relaxed);
        frame_begin(0);
        wl_columnar_eval_stack_cleanup_frame_t *out = NULL;
        int expected = mode == 0 ? ENOSPC : mode == 1 ? EOVERFLOW : EINVAL;
        CHECK(frame_admit(s, &out) == expected && !out && frame_stop);
        CHECK(frame_event == frame_stop + (mode == 0 ? 2 : 0));
        CHECK(s->memory_budget_denied == (mode == 0) && reserved(s) == 0);
        (void)frame_finish(expected);
    }
    frame_target = false; frame_stop = 0;
    atomic_store_explicit(&frame_governor->usable_bytes, 1024 * 1024,
        memory_order_relaxed);
    frame_hooks(false); frame_governor = NULL;
    destroy_session(s);
}

static void
test_frame_contract_and_retained_cleanup(void)
{
    wl_col_session_t *s = new_session();
    wl_columnar_eval_stack_cleanup_frame_t *out = NULL;
    CHECK(wl_columnar_eval_stack_cleanup_begin_attempt_controlled(s, &out, NULL,
        0) == 0);
    CHECK(wl_columnar_eval_stack_cleanup_finish(&out) == 0);
    frame_begin(0);
    uint64_t id = wl_evaluation_control_active_attempt_id(frame_control);
    CHECK(wl_columnar_eval_stack_cleanup_begin_attempt_controlled(NULL, &out,
        frame_control, id) == EINVAL);
    CHECK(wl_columnar_eval_stack_cleanup_begin_attempt_controlled(s, NULL,
        frame_control, id) == EINVAL);
    CHECK(wl_columnar_eval_stack_cleanup_begin_attempt_controlled(s, &out,
        frame_control, 0) == EINVAL);
    CHECK(wl_columnar_eval_stack_cleanup_begin_attempt_controlled(s, &out,
        frame_control, id + 1) == EINVAL);
    CHECK(frame_finish(EINVAL) == 0);
    frame_begin(0);
    id = wl_evaluation_control_active_attempt_id(frame_control);
    CHECK(wl_evaluation_control_finish(frame_control, &frame_owner, 0, 0) == 0);
    CHECK(wl_columnar_eval_stack_cleanup_begin_attempt_controlled(s, &out,
        frame_control, id) == EINVAL && !out);
    wl_evaluation_control_report_t inactive;
    CHECK(wl_evaluation_control_report(frame_control, &inactive) == 0
        && inactive.consumed == 0);
    CHECK(wl_evaluation_control_detach(frame_control, &frame_owner) == 0);
    wl_evaluation_control_release(frame_control); frame_control = NULL;
    frame_begin(0); s->cleanup_reserved_bytes = UINT64_MAX;
    CHECK(frame_admit(s, &out) == EOVERFLOW && !out);
    CHECK(frame_finish(EOVERFLOW) == 128);
    s->cleanup_reserved_bytes = 0;
    frame_begin(0);
    CHECK(frame_admit(s, &out) == 0);
    CHECK(frame_finish(0) == frame_cost(true));
    wl_columnar_eval_stack_cleanup_frame_t *original = out;
    frame_begin(0);
    CHECK(frame_admit(s, &out) == EINVAL && out == original);
    CHECK(frame_finish(EINVAL) == 0);
    col_rel_t *r = col_rel_new_auto("attempt-retained", 1);
    wl_columnar_source_access_reader_t reader = { 0 };
    CHECK(r && col_rel_source_reader_acquire(r, &reader) == 0);
    CHECK(eval_stack_push(wl_columnar_eval_stack_cleanup_stack(out), r,
        true) == 0);
    CHECK(wl_columnar_eval_stack_cleanup_finish(&out) == EBUSY && !out);
    frame_begin(0);
    CHECK(frame_admit(s, &out) == EBUSY && !out);
    CHECK(frame_finish(EBUSY) == 128);
    CHECK(col_rel_source_reader_release(&reader) == 0);
    CHECK(wl_columnar_eval_stack_cleanup_retry(s) == 0);
    /* Active cap refusal with real raw frames, no fabricated handles. */
    wl_columnar_eval_stack_cleanup_frame_t *frames[
        WL_COLUMNAR_EVAL_STACK_CLEANUP_MAX_FRAMES] = { 0 };
    for (unsigned i = 0; i < WL_COLUMNAR_EVAL_STACK_CLEANUP_MAX_FRAMES; i++)
        CHECK(wl_columnar_eval_stack_cleanup_begin(s, &frames[i]) == 0);
    frame_begin(0);
    CHECK(frame_admit(s, &out) == ENOBUFS && !out);
    CHECK(frame_finish(ENOBUFS) == 128);
    for (unsigned i = WL_COLUMNAR_EVAL_STACK_CLEANUP_MAX_FRAMES; i > 0; i--)
        CHECK(wl_columnar_eval_stack_cleanup_finish(&frames[i - 1]) == 0);
    destroy_session(s);
}

static void
test_frame_sole_pin(void)
{
    wl_col_session_t *s = new_session();
    wl_columnar_memory_governor_ref_t *g = s->memory_governor;
    frame_governor = wl_columnar_memory_governor_ref_get(g);
    frame_hooks(true); frame_stop = 0; frame_drop_ref = g;
    frame_begin(0);
    wl_columnar_eval_stack_cleanup_frame_t *out = NULL;
    CHECK(frame_admit(s, &out) == 0 && out && !frame_drop_ref);
    CHECK(wl_columnar_memory_governor_ref_is_sole(g));
    CHECK(frame_finish(0) == frame_cost(true));
    /* Frame alone pins the original governor; no access after its free. */
    frame_hooks(false); frame_governor = NULL;
    CHECK(wl_columnar_eval_stack_cleanup_finish(&out) == 0 && !out);
    s->memory_governor = NULL;
    CHECK(!s->cleanup_active && !s->cleanup_pending &&
        !s->cleanup_reserved_bytes);
    delta_pool_destroy(s->delta_pool);
    wl_arena_free(s->eval_arena);
    free(s);
}

static col_rel_t *
unary_relation(wl_col_session_t *s, int64_t value)
{
    col_rel_t *r = NULL;
    if (s->memory_governor)
        CHECK(wl_columnar_relation_new_auto_governed("unary", 1, 1, false,
            s->memory_governor, &r) == 0);
    else
        r = col_rel_new_auto("unary", 1);
    CHECK(r && col_rel_append_row(r, &value) == 0);
    return r;
}

static void
unary_row(col_rel_t *r, int64_t value)
{
    CHECK(r && r->nrows == 1 && r->ncols == 1 && r->columns[0][0] == value);
}

static bool
unary_entry_equal(const eval_entry_t *a, const eval_entry_t *b)
{
    return a->rel == b->rel && a->owned == b->owned
           && a->is_delta == b->is_delta &&
           a->seg_boundaries == b->seg_boundaries
           && a->seg_count == b->seg_count && a->kind == b->kind
           && a->continuation == b->continuation;
}

static col_rel_t *
unary_frame(wl_col_session_t *s, wl_columnar_eval_stack_cleanup_frame_t **f,
    unsigned top, bool top_owned)
{
    CHECK(top > 0 && top <= COL_STACK_MAX);
    CHECK(wl_columnar_eval_stack_cleanup_begin(s, f) == 0);
    eval_stack_t *stack = wl_columnar_eval_stack_cleanup_stack(*f);
    for (unsigned i = 0; i < top; i++)
        CHECK(eval_stack_push(stack, unary_relation(s, 1000 + i),
            i + 1 == top ? top_owned : true) == 0);
    return stack->items[top - 1].rel;
}

static int
unary_begin(wl_columnar_eval_stack_cleanup_frame_t *f)
{
    return wl_columnar_eval_stack_unary_begin_attempt_controlled(f,
               frame_control,
               wl_evaluation_control_active_attempt_id(frame_control));
}

static col_rel_t **
unary_output(wl_columnar_eval_stack_cleanup_frame_t *f)
{
    col_rel_t **slot = NULL;
    /* Complete accessor work belongs to its caller, independently of the
     * begin/commit tariffs. These literal48/56 are accepted caller envelopes. */
    CHECK(wl_evaluation_control_charge(frame_control, 56) == 0);
    CHECK(wl_columnar_eval_stack_unary_output(f, &slot) == 0 && slot && !*slot);
    return slot;
}

struct unary_thread_context {
    wl_columnar_eval_stack_cleanup_frame_t *frame;
    bool retry;
    int result, reset_result, input_result, output_result;
};

static void *
unary_other_thread(void *arg)
{
    struct unary_thread_context *ctx = arg;
    const col_rel_t *input = (const col_rel_t *)&frame_owner;
    col_rel_t **output = (col_rel_t **)&frame_owner;
    if (!ctx->retry) {
        ctx->input_result = wl_columnar_eval_stack_unary_input(ctx->frame,
                &input);
        ctx->output_result = wl_columnar_eval_stack_unary_output(ctx->frame,
                &output);
        CHECK(input == (const col_rel_t *)&frame_owner
            && output == (col_rel_t **)&frame_owner);
    }
    ctx->result = wl_columnar_eval_stack_unary_finish(ctx->frame, EIO);
    ctx->reset_result = wl_columnar_eval_stack_unary_reset(ctx->frame);
    return NULL;
}

static void
test_unary_frame_initialization(void)
{
    uint64_t bytes = wl_columnar_eval_stack_test_allocation_size();
    CHECK(bytes > sizeof(eval_stack_t) + sizeof(eval_entry_t)
        + sizeof(wl_columnar_memory_reservation_t) + 3 * sizeof(void *));
    for (unsigned type = 0; type < 4; type++) {
        wl_col_session_t *s = new_session();
        wl_columnar_memory_governor_ref_t *saved = s->memory_governor;
        if (type & 1) s->memory_governor = NULL;
        wl_columnar_eval_stack_cleanup_frame_t *f = NULL;
        if (type & 2) {
            frame_begin(0);
            CHECK(frame_admit(s, &f) == 0);
            CHECK(frame_finish(0) == frame_cost(!(type & 1)));
        } else CHECK(wl_columnar_eval_stack_cleanup_begin(s, &f) == 0);
        CHECK(s->cleanup_reserved_bytes == bytes);
        if (!(type & 1)) CHECK(reserved(s) == bytes);
        col_rel_t *r = unary_relation(s, 7);
        CHECK(eval_stack_push(wl_columnar_eval_stack_cleanup_stack(f), r,
            true) == 0);
        frame_begin(0);
        CHECK(unary_begin(f) == 0);
        const col_rel_t *input = NULL;
        CHECK(wl_evaluation_control_charge(frame_control, 48) == 0);
        CHECK(wl_columnar_eval_stack_unary_input(f, &input) == 0 && input == r);
        CHECK(wl_columnar_eval_stack_unary_finish(f, 0) == 0);
        CHECK(frame_finish(0) == 544 + 48);
        CHECK(wl_columnar_eval_stack_unary_reset(f) == 0);
        CHECK(wl_columnar_eval_stack_cleanup_finish(&f) == 0);
        s->memory_governor = saved;
        destroy_session(s);
    }
    wl_col_session_t *s = new_session();
    wl_columnar_memory_governor_t *g =
        wl_columnar_memory_governor_ref_get(s->memory_governor);
    wl_columnar_eval_stack_cleanup_frame_t *f = NULL;
    atomic_store_explicit(&g->usable_bytes, bytes - 1, memory_order_relaxed);
    CHECK(wl_columnar_eval_stack_cleanup_begin(s, &f) == ENOSPC && !f);
    CHECK(!s->cleanup_active && !s->cleanup_reserved_bytes && reserved(s) == 0);
    atomic_store_explicit(&g->usable_bytes, bytes, memory_order_relaxed);
    CHECK(wl_columnar_eval_stack_cleanup_begin(s,
        &f) == 0 && reserved(s) == bytes);
    CHECK(wl_columnar_eval_stack_cleanup_finish(&f) == 0 && reserved(s) == 0);
    destroy_session(s);
}

static void
test_unary_literal_boundaries(void)
{
    const uint64_t begin_fees[] = { 160, 128, 256 };
    uint64_t prefix = 0;
    for (unsigned i = 0; i < 3; i++) {
        uint64_t previous = prefix; prefix += begin_fees[i];
        for (unsigned exact = 0; exact < 2; exact++) {
            wl_col_session_t *s = new_session();
            wl_columnar_eval_stack_cleanup_frame_t *f = NULL;
            col_rel_t *input = unary_frame(s, &f, 1, true);
            eval_entry_t original =
                wl_columnar_eval_stack_cleanup_stack(f)->items[0];
            frame_begin(exact ? prefix : prefix - 1);
            int rc = unary_begin(f);
            bool active = exact && i == 2;
            CHECK(rc == (active ? 0 : WL_EVALUATION_CONTROL_WORK_LIMIT));
            CHECK(wl_columnar_eval_stack_unary_finish(f,
                rc) == (active ? 0 : EINVAL));
            CHECK(frame_finish(rc) == (exact ? prefix : previous));
            CHECK(unary_entry_equal(&original,
                &wl_columnar_eval_stack_cleanup_stack(f)->items[0]));
            unary_row(input, 1000);
            CHECK(wl_columnar_eval_stack_cleanup_finish(&f) == 0);
            destroy_session(s);
        }
    }
    CHECK(prefix == 544);
    /* Top32 covers every actual per-entry debit and the final cutoff. */
    uint64_t fees[COL_STACK_MAX + 3];
    fees[0] = 192; fees[1] = 128;
    for (unsigned i = 0; i < COL_STACK_MAX; i++) fees[i + 2] = 128;
    fees[COL_STACK_MAX + 2] = 128;
    prefix = 0;
    for (unsigned i = 0; i < COL_STACK_MAX + 3; i++) {
        uint64_t previous = prefix; prefix += fees[i];
        for (unsigned exact = 0; exact < 2; exact++) {
            wl_col_session_t *s = new_session();
            wl_columnar_eval_stack_cleanup_frame_t *f = NULL;
            (void)unary_frame(s, &f, COL_STACK_MAX, true);
            eval_stack_t *stack = wl_columnar_eval_stack_cleanup_stack(f);
            eval_entry_t original[COL_STACK_MAX];
            memcpy(original, stack->items, sizeof(original));
            frame_begin(544 + 56 + (exact ? prefix : prefix - 1));
            CHECK(unary_begin(f) == 0);
            col_rel_t **slot = unary_output(f);
            col_rel_t *output = unary_relation(s, 9000); *slot = output;
            bool committed = true;
            int rc = wl_columnar_eval_stack_unary_commit_attempt_controlled(f,
                    &committed);
            bool final = exact && i == COL_STACK_MAX + 2;
            CHECK(rc == (final ? 0 : WL_EVALUATION_CONTROL_WORK_LIMIT));
            CHECK(committed == final && stack->top == COL_STACK_MAX);
            for (unsigned j = 0; j < COL_STACK_MAX - 1; j++)
                CHECK(unary_entry_equal(&original[j], &stack->items[j]));
            if (final) CHECK(stack->items[COL_STACK_MAX - 1].rel == output);
            else CHECK(unary_entry_equal(&original[COL_STACK_MAX - 1],
                    &stack->items[COL_STACK_MAX - 1]));
            CHECK(wl_columnar_eval_stack_unary_finish(f, rc) == rc);
            CHECK(frame_finish(rc) == 544 + 56 + (exact ? prefix : previous));
            CHECK(wl_columnar_eval_stack_cleanup_finish(&f) == 0);
            destroy_session(s);
        }
    }
    CHECK(prefix == 448 + 128 * COL_STACK_MAX);
}

static void
test_unary_aliases(void)
{
    for (unsigned owned = 0; owned < 2; owned++)
        for (unsigned target_owned = 0; target_owned < 2; target_owned++)
            for (unsigned alias_kind = 0; alias_kind < 3; alias_kind++)
                for (unsigned commit = 0; commit < 2; commit++)
                    for (unsigned first_kind = 0; first_kind < 3;
                        first_kind++) {
                        wl_col_session_t *s = new_session();
                        wl_columnar_eval_stack_cleanup_frame_t *f = NULL;
                        /* At31 the original index30 is caught by the fixed head.
                         * Lower index29 genuinely exercises the scalar remainder. */
                        unsigned top = alias_kind == 1 ? 31 : 32;
                        col_rel_t *input = unary_frame(s, &f, top, owned != 0);
                        eval_stack_t *stack =
                            wl_columnar_eval_stack_cleanup_stack(f);
                        eval_entry_t *result =
                            wl_columnar_eval_stack_cleanup_result(f);
                        result->rel = unary_relation(s, 7000);
                        result->owned = true;
                        eval_entry_t *target = alias_kind == 0
                        ? &stack->items[top - 1] : alias_kind == 1
                        ? &stack->items[29] : result;
                        target->owned = target_owned != 0;
                        col_rel_t *candidate = target->rel;
                        bool input_borrowed = !stack->items[top - 1].owned;
                        bool candidate_borrowed = !target->owned;
                        bool external_candidate = candidate_borrowed
                            && candidate != input;
                        eval_entry_t original[COL_STACK_MAX];
                        memcpy(original, stack->items, sizeof(original));
                        eval_entry_t original_result = *result;
                        uint64_t baseline = reserved(s);
                        frame_begin(0);
                        CHECK(unary_begin(f) == 0);
                        col_rel_t **slot = unary_output(f); *slot = candidate;
                        uint64_t extra = 0;
                        if (commit) {
                            bool published = true;
                            CHECK(
                                wl_columnar_eval_stack_unary_commit_attempt_controlled
                                    (f, &published) == EINVAL && !published);
                            extra = alias_kind == 1 ? 320 + 128 * 30 : 320;
                        }
                        int first = first_kind == 0 ? 0 : first_kind ==
                            1 ? WL_EVALUATION_CONTROL_CANCELLED : EIO;
                        if (first_kind == 1) {
                            wl_evaluation_control_request_cancel(frame_control);
                            CHECK(wl_evaluation_control_charge(frame_control,
                                0) == WL_EVALUATION_CONTROL_CANCELLED);
                        }
                        int expected = first ? first : EINVAL;
                        CHECK(wl_columnar_eval_stack_unary_finish(f,
                            first) == expected);
                        CHECK(wl_columnar_eval_stack_unary_finish(f,
                            ENOMEM) == expected);
                        CHECK(stack->top == top && reserved(s) == baseline);
                        for (unsigned i = 0; i < top; i++) {
                            CHECK(unary_entry_equal(&original[i],
                                &stack->items[i]));
                            unary_row(stack->items[i].rel, 1000 + i);
                        }
                        CHECK(unary_entry_equal(&original_result, result));
                        unary_row(result->rel, 7000);
                        CHECK(frame_finish(expected) == 544 + 56 + extra);
                        CHECK(wl_columnar_eval_stack_unary_reset(f) == 0);
                        CHECK(wl_columnar_eval_stack_cleanup_finish(&f) == 0);
                        if (input_borrowed) {
                            unary_row(input, 1000 + top - 1);
                            CHECK(col_rel_destroy_checked(input) == 0);
                        }
                        if (external_candidate) {
                            unary_row(candidate, alias_kind == 1 ? 1029 : 7000);
                            CHECK(col_rel_destroy_checked(candidate) == 0);
                        }
                        CHECK(reserved(s) == 0);
                        destroy_session(s);
                    }
    /* Inactive copied pointers are not live owners and must not collide. */
    for (unsigned commit = 0; commit < 2; commit++) {
        wl_col_session_t *s = new_session();
        wl_columnar_eval_stack_cleanup_frame_t *f = NULL;
        col_rel_t *input = unary_frame(s, &f, 5, true);
        col_rel_t *candidate = unary_relation(s, 12345);
        eval_stack_t *stack = wl_columnar_eval_stack_cleanup_stack(f);
        stack->items[5].rel = candidate; stack->items[5].owned = true;
        frame_begin(0); CHECK(unary_begin(f) == 0);
        *unary_output(f) = candidate;
        if (commit) {
            bool published = false;
            CHECK(wl_columnar_eval_stack_unary_commit_attempt_controlled(f,
                &published) == 0 && published);
            CHECK(stack->items[4].rel == candidate);
        }
        CHECK(wl_columnar_eval_stack_unary_finish(f, 0) == 0);
        if (!commit) unary_row(input, 1004);
        CHECK(frame_finish(0) == 544 + 56 + (commit ? 448 + 128 * 5 : 0));
        CHECK(wl_columnar_eval_stack_cleanup_finish(&f) == 0);
        destroy_session(s);
    }
}

static void
test_unary_retained_and_thread_lifetime(void)
{
    for (unsigned commit = 0; commit < 2; commit++)
        for (unsigned first_kind = 0; first_kind < 3; first_kind++) {
            wl_col_session_t *s = new_session();
            wl_columnar_eval_stack_cleanup_frame_t *f = NULL;
            col_rel_t *input = unary_frame(s, &f, 32, true);
            eval_stack_t *stack = wl_columnar_eval_stack_cleanup_stack(f);
            stack->items[31].is_delta = true;
            stack->items[31].seg_boundaries = segments();
            stack->items[31].seg_count = 1;
            uint32_t *saved_segments = stack->items[31].seg_boundaries;
            eval_entry_t original = stack->items[31];
            eval_entry_t *result = wl_columnar_eval_stack_cleanup_result(f);
            result->rel = unary_relation(s, 7000); result->owned = true;
            frame_begin(0); CHECK(unary_begin(f) == 0);
            const col_rel_t *borrowed = NULL;
            CHECK(wl_evaluation_control_charge(frame_control, 48) == 0);
            CHECK(wl_columnar_eval_stack_unary_input(f,
                &borrowed) == 0 && borrowed == input);
            col_rel_t *output = unary_relation(s, 9000);
            *unary_output(f) = output;
            struct unary_thread_context wrong = { .frame = f };
            wl_thread_t tid;
            CHECK(wl_thread_create(&tid, unary_other_thread, &wrong) == 0);
            CHECK(wl_thread_join(&tid) == 0);
            CHECK(wrong.result == EINVAL && wrong.reset_result == EBUSY
                && wrong.input_result == EINVAL &&
                wrong.output_result == EINVAL);
            CHECK(unary_entry_equal(&original, &stack->items[31]));
            wl_columnar_eval_stack_cleanup_frame_t *handle = f;
            CHECK(wl_columnar_eval_stack_cleanup_finish(&handle) == EBUSY &&
                handle == f);
            wl_columnar_source_access_reader_t reader = { 0 };
            CHECK(col_rel_source_reader_acquire(commit ? input : output,
                &reader) == 0);
            if (commit) {
                bool published = false;
                CHECK(wl_columnar_eval_stack_unary_commit_attempt_controlled(f,
                    &published) == 0 && published);
                CHECK(stack->top == 32 && stack->items[31].rel == output
                    && stack->items[31].owned && !stack->items[31].is_delta
                    && !stack->items[31].seg_boundaries &&
                    !stack->items[31].seg_count
                    && stack->items[31].kind == WL_COLUMNAR_EVAL_ENTRY_RELATION
                    && !stack->items[31].continuation);
                CHECK(wl_columnar_eval_stack_cleanup_finish(&handle) == EBUSY &&
                    handle == f);
            }
            int first = first_kind == 0 ? 0 : first_kind ==
                1 ? WL_EVALUATION_CONTROL_CANCELLED : EIO;
            if (first_kind == 1) {
                wl_evaluation_control_request_cancel(frame_control);
                CHECK(wl_evaluation_control_charge(frame_control,
                    0) == WL_EVALUATION_CONTROL_CANCELLED);
            }
            int expected = first ? first : EBUSY;
            CHECK(wl_columnar_eval_stack_unary_finish(f, first) == expected);
            CHECK(wl_columnar_eval_stack_unary_reset(f) == EBUSY);
            unary_row(input, 1031); unary_row(output, 9000);
            unary_row(result->rel, 7000);
            CHECK(saved_segments[0] == 0 && saved_segments[1] == 1);
            CHECK(frame_finish(expected) ==
                544 + 48 + 56 + (commit ? 448 + 128 * 32 : 0));
            /* The old control has been released. Joined later host thread
             * retires only established authority, never old saved bindings. */
            CHECK(col_rel_source_reader_release(&reader) == 0);
            struct unary_thread_context retry = { .frame = f, .retry = true };
            CHECK(wl_thread_create(&tid, unary_other_thread, &retry) == 0);
            CHECK(wl_thread_join(&tid) == 0);
            CHECK(retry.result == first && retry.reset_result == 0);
            if (!commit) CHECK(unary_entry_equal(&original, &stack->items[31]));
            else unary_row(stack->items[31].rel, 9000);
            CHECK(wl_columnar_eval_stack_cleanup_finish(&f) == 0);
            destroy_session(s);
        }
}

static uint64_t
unary_hook_prefix(unsigned phase, uint64_t progress)
{
    if (phase == WL_COLUMNAR_EVAL_STACK_UNARY_BEGIN_VALID_PHASE) return 160;
    if (phase == WL_COLUMNAR_EVAL_STACK_UNARY_BEGIN_PREPARED_PHASE
        || phase ==
        WL_COLUMNAR_EVAL_STACK_UNARY_ACTIVE_CUTOFF_PHASE) return 544;
    if (phase ==
        WL_COLUMNAR_EVAL_STACK_UNARY_COMMIT_VALID_PHASE) return 544 + 56 + 192;
    if (phase ==
        WL_COLUMNAR_EVAL_STACK_UNARY_COLLISION_PHASE) return 544 + 56 + 320 +
               128 * progress;
    CHECK(phase == WL_COLUMNAR_EVAL_STACK_UNARY_COMMIT_CUTOFF_PHASE);
    return 544 + 56 + 448 + 128 * progress;
}

static void
test_unary_all_interruptions(void)
{
    frame_hooks(true); frame_stop = 0;
    wl_col_session_t *s = new_session();
    wl_columnar_eval_stack_cleanup_frame_t *f = NULL;
    (void)unary_frame(s, &f, 32, true);
    frame_begin(0); CHECK(unary_begin(f) == 0);
    *unary_output(f) = unary_relation(s, 9000);
    bool published = false;
    CHECK(wl_columnar_eval_stack_unary_commit_attempt_controlled(f,
        &published) == 0 && published);
    unsigned total = frame_event;
    CHECK(total == 6 + 32);
    unsigned phases[2048]; uint64_t progress[2048];
    memcpy(phases, frame_phases, sizeof(phases));
    memcpy(progress, frame_progress, sizeof(progress));
    CHECK(wl_columnar_eval_stack_unary_finish(f, 0) == 0);
    CHECK(frame_finish(0) == 544 + 56 + 448 + 128 * 32);
    CHECK(wl_columnar_eval_stack_cleanup_finish(&f) == 0); destroy_session(s);
    for (unsigned mode = 0; mode < 3; mode++)
        for (unsigned stop = 1; stop <= total; stop++) {
            s = new_session(); f = NULL;
            (void)unary_frame(s, &f, 32, true);
            eval_stack_t *stack = wl_columnar_eval_stack_cleanup_stack(f);
            eval_entry_t original[32];
            memcpy(original, stack->items, sizeof(original));
            frame_stop = stop; frame_mode = mode; frame_begin(0);
            int rc = unary_begin(f); bool active = rc == 0;
            published = true;
            if (!rc) {
                *unary_output(f) = unary_relation(s, 9000);
                rc = wl_columnar_eval_stack_unary_commit_attempt_controlled(f,
                        &published);
                CHECK(!published);
            }
            int expected = mode == 0 ? WL_EVALUATION_CONTROL_CANCELLED : mode ==
                1 ? EOVERFLOW : EINVAL;
            CHECK(rc == expected && frame_event == stop);
            for (unsigned i = 0; i < 32; i++) {
                CHECK(unary_entry_equal(&original[i], &stack->items[i]));
                unary_row(stack->items[i].rel, 1000 + i);
            }
            CHECK(wl_columnar_eval_stack_unary_finish(f,
                rc) == (active ? rc : EINVAL));
            CHECK(frame_finish(rc) == unary_hook_prefix(phases[stop - 1],
                progress[stop - 1]));
            CHECK(wl_columnar_eval_stack_cleanup_finish(&f) == 0);
            destroy_session(s);
        }
    frame_stop = 0; frame_hooks(false);
}

static void
test_unary_interrupted_aliases(void)
{
    /* Independent stable ordinals: begin three, commit valid one, head one,
     * then one event per paid row. Assert both named phase and progress. */
    const unsigned stops[] = { 4, 5, 12, 35 };
    const unsigned phases[] = {
        WL_COLUMNAR_EVAL_STACK_UNARY_COMMIT_VALID_PHASE,
        WL_COLUMNAR_EVAL_STACK_UNARY_COLLISION_PHASE,
        WL_COLUMNAR_EVAL_STACK_UNARY_COLLISION_PHASE,
        WL_COLUMNAR_EVAL_STACK_UNARY_COLLISION_PHASE
    };
    const uint64_t progresses[] = { 31, 0, 7, 30 };
    const uint64_t consumed[] = {
        544 + 56 + 192, 544 + 56 + 320,
        544 + 56 + 320 + 128 * 7,
        544 + 56 + 320 + 128 * 30
    };
    for (unsigned owned = 0; owned < 2; owned++)
        for (unsigned mode = 0; mode < 4; mode++)
            for (unsigned seam = 0; seam < (mode == 3 ? 1u : 4u); seam++) {
                wl_col_session_t *s = new_session();
                wl_columnar_eval_stack_cleanup_frame_t *f = NULL;
                (void)unary_frame(s, &f, 31, true);
                eval_stack_t *stack = wl_columnar_eval_stack_cleanup_stack(f);
                stack->items[29].owned = owned != 0;
                col_rel_t *candidate = stack->items[29].rel;
                eval_entry_t *result =
                    wl_columnar_eval_stack_cleanup_result(f);
                result->rel = unary_relation(s, 7000); result->owned = true;
                eval_entry_t original[COL_STACK_MAX];
                memcpy(original, stack->items, sizeof(original));
                eval_entry_t original_result = *result;
                uint64_t baseline = reserved(s);
                frame_hooks(true); frame_target = false;
                frame_stop = mode == 3 ? 0 : stops[seam];
                frame_mode = mode;
                frame_begin(mode == 3 ? 544 + 56 + 320 + 8 * 128 - 1 : 0);
                CHECK(unary_begin(f) == 0);
                *unary_output(f) = candidate;
                bool published = true;
                int rc = wl_columnar_eval_stack_unary_commit_attempt_controlled(
                    f, &published);
                int expected = mode == 0 && seam != 3
                    ? WL_EVALUATION_CONTROL_CANCELLED : mode == 1
                    ? EOVERFLOW : mode == 3
                    ? WL_EVALUATION_CONTROL_WORK_LIMIT : EINVAL;
                CHECK(rc == expected && !published);
                unsigned events = frame_event;
                if (mode != 3) {
                    CHECK(events == stops[seam]);
                    CHECK(frame_phases[events - 1] == phases[seam]);
                    CHECK(frame_progress[events - 1] == progresses[seam]);
                } else {
                    CHECK(events == 12);
                    CHECK(frame_phases[events - 1] ==
                        WL_COLUMNAR_EVAL_STACK_UNARY_COLLISION_PHASE);
                    CHECK(frame_progress[events - 1] == 7);
                }
                CHECK(wl_columnar_eval_stack_unary_finish(f, rc) == rc);
                CHECK(wl_columnar_eval_stack_unary_finish(f, ENOMEM) == rc);
                CHECK(frame_event == events && frame_later == 0);
                CHECK(stack->top == 31 && reserved(s) == baseline);
                for (unsigned i = 0; i < 31; i++) {
                    CHECK(unary_entry_equal(&original[i], &stack->items[i]));
                    unary_row(stack->items[i].rel, 1000 + i);
                }
                CHECK(unary_entry_equal(&original_result, result));
                unary_row(result->rel, 7000);
                CHECK(frame_finish(rc) == (mode == 3
                    ? 544 + 56 + 320 + 7 * 128 : consumed[seam]));
                CHECK(wl_columnar_eval_stack_unary_reset(f) == 0);
                frame_stop = 0; frame_hooks(false);
                CHECK(wl_columnar_eval_stack_cleanup_finish(&f) == 0);
                if (!owned) {
                    unary_row(candidate, 1029);
                    CHECK(col_rel_destroy_checked(candidate) == 0);
                }
                CHECK(reserved(s) == 0);
                destroy_session(s);
            }
    frame_stop = 0; frame_hooks(false);
}

static void
test_unary_contract_and_generic_cleanup(void)
{
    wl_col_session_t *s = new_session();
    wl_columnar_eval_stack_cleanup_frame_t *f = NULL;
    col_rel_t *input = unary_frame(s, &f, 2, true);
    eval_stack_t *stack = wl_columnar_eval_stack_cleanup_stack(f);
    frame_begin(0);
    uint64_t id = wl_evaluation_control_active_attempt_id(frame_control);
    CHECK(wl_columnar_eval_stack_unary_begin_attempt_controlled(f, NULL,
        id) == EINVAL);
    CHECK(wl_columnar_eval_stack_unary_begin_attempt_controlled(f,
        frame_control, id + 1) == EINVAL);
    CHECK(frame_finish(EINVAL) == 0);
    frame_begin(0); CHECK(unary_begin(f) == 0);
    col_rel_t *output = unary_relation(s, 9000); *unary_output(f) = output;
    uint32_t saved_top = stack->top;
    /* Controlled malformed-state injection; restore before legitimate end.
     * The refusal must neither clamp top nor touch candidate/original owners. */
    stack->top = COL_STACK_MAX + 1;
    CHECK(wl_columnar_eval_stack_unary_finish(f, 0) == EINVAL);
    CHECK(stack->top == COL_STACK_MAX + 1);
    wl_columnar_eval_stack_cleanup_frame_t *unchanged_handle = f;
    CHECK(wl_columnar_eval_stack_cleanup_finish(&unchanged_handle) == EINVAL
        && unchanged_handle == f);
    stack->top = saved_top;
    unary_row(input, 1001); unary_row(output, 9000);
    CHECK(wl_columnar_eval_stack_unary_finish(f, 0) == 0);
    CHECK(frame_finish(0) == 544 + 56);
    CHECK(wl_columnar_eval_stack_unary_finish(f, EIO) == 0);
    const col_rel_t *unchanged = input;
    CHECK(wl_columnar_eval_stack_unary_input(f,
        &unchanged) == EINVAL && unchanged == input);
    CHECK(wl_columnar_eval_stack_unary_reset(f) == 0);
    /* Pending cleanup must visit retired even when result refuses. */
    uint64_t frame_bytes = s->cleanup_reserved_bytes;
    uint64_t relation_bytes = (reserved(s) - frame_bytes) / 2;
    CHECK(relation_bytes > 0 &&
        reserved(s) == frame_bytes + 2 * relation_bytes);
    eval_entry_t *result = wl_columnar_eval_stack_cleanup_result(f);
    result->rel = unary_relation(s, 7000); result->owned = true;
    wl_columnar_source_access_reader_t result_reader = { 0 },
        input_reader = { 0 };
    CHECK(col_rel_source_reader_acquire(result->rel, &result_reader) == 0);
    CHECK(col_rel_source_reader_acquire(input, &input_reader) == 0);
    frame_begin(0); CHECK(unary_begin(f) == 0);
    *unary_output(f) = unary_relation(s, 9001);
    bool committed = false;
    CHECK(wl_columnar_eval_stack_unary_commit_attempt_controlled(f,
        &committed) == 0 && committed);
    CHECK(wl_columnar_eval_stack_unary_finish(f, 0) == EBUSY);
    CHECK(frame_finish(EBUSY) == 544 + 56 + 448 + 128 * 2);
    CHECK(wl_columnar_eval_stack_cleanup_finish(&f) == EBUSY && !f);
    CHECK(s->cleanup_pending && s->cleanup_pending_count == 1);
    CHECK(reserved(s) == frame_bytes + 2 * relation_bytes);
    CHECK(col_rel_source_reader_release(&input_reader) == 0);
    CHECK(wl_columnar_eval_stack_cleanup_retry(s) == EBUSY);
    CHECK(reserved(s) == frame_bytes + relation_bytes);
    CHECK(col_rel_source_reader_release(&result_reader) == 0);
    CHECK(wl_columnar_eval_stack_cleanup_retry(s) == 0);
    destroy_session(s);
}

static void
test_unary_snapshot_and_refusals(void)
{
    for (unsigned field = 0; field < 7; field++) {
        wl_col_session_t *s = new_session();
        wl_columnar_eval_stack_cleanup_frame_t *f = NULL;
        (void)unary_frame(s, &f, 2, true);
        eval_stack_t *stack = wl_columnar_eval_stack_cleanup_stack(f);
        stack->items[1].is_delta = true;
        stack->items[1].seg_boundaries = segments();
        stack->items[1].seg_count = 1;
        eval_entry_t original = stack->items[1];
        frame_begin(0); CHECK(unary_begin(f) == 0);
        col_rel_t *output = unary_relation(s, 9000); *unary_output(f) = output;
        /* Deliberate validation fault, restored before mandatory ownership
         * cleanup. No corruption repair or active raw mutation is supported. */
        if (field == 0) stack->items[1].rel = stack->items[0].rel;
        else if (field == 1) stack->items[1].owned = false;
        else if (field == 2) stack->items[1].is_delta = false;
        else if (field == 3) stack->items[1].seg_boundaries = NULL;
        else if (field == 4) stack->items[1].seg_count = 2;
        else if (field ==
            5) stack->items[1].kind = WL_COLUMNAR_EVAL_ENTRY_CONTINUATION;
        else stack->items[1].continuation =
                (wl_columnar_continuation_t *)&frame_owner;
        bool committed = true;
        CHECK(wl_columnar_eval_stack_unary_commit_attempt_controlled(f,
            &committed) == EINVAL && !committed);
        stack->items[1] = original;
        unary_row(original.rel, 1001); unary_row(output, 9000);
        CHECK(wl_columnar_eval_stack_unary_finish(f, EINVAL) == EINVAL);
        CHECK(frame_finish(EINVAL) == 544 + 56 + 192);
        CHECK(wl_columnar_eval_stack_cleanup_finish(&f) == 0);
        destroy_session(s);
    }
    /* Genuine continuation input is rejected without popping or destruction,
     * and an established typed verdict wins later same-ID cancellation. */
    wl_col_session_t *s = new_session();
    wl_columnar_eval_stack_cleanup_frame_t *f = NULL;
    CHECK(wl_columnar_eval_stack_cleanup_begin(s, &f) == 0);
    struct reader_context ctx = { 0 };
    col_rel_t *r = unary_relation(s, 777);
    CHECK(col_rel_source_reader_acquire(r, &ctx.reader) == 0);
    wl_columnar_continuation_producer_t producer = {
        .context = &ctx, .produce = unused_produce, .destroy = release_reader
    };
    wl_columnar_continuation_cursor_t cursor = { 0 };
    wl_columnar_continuation_t *cont =
        wl_columnar_continuation_create(&producer, &cursor);
    CHECK(cont &&
        eval_stack_push_continuation(wl_columnar_eval_stack_cleanup_stack(f),
        cont) == 0);
    frame_hooks(true); frame_target = true; frame_target_kind = FRAME_LOCAL;
    frame_target_phase = WL_COLUMNAR_EVAL_STACK_UNARY_BEGIN_VALID_PHASE;
    frame_stop = 0; frame_mode = 0; frame_begin(0);
    CHECK(unary_begin(f) == ENOTSUP);
    CHECK(ctx.destroyed == 0 &&
        wl_columnar_eval_stack_cleanup_stack(f)->top == 1);
    CHECK(frame_finish(ENOTSUP) == 160);
    frame_target = false; frame_stop = 0; frame_hooks(false);
    CHECK(wl_columnar_eval_stack_cleanup_finish(&f) == 0 && ctx.destroyed == 1);
    col_rel_destroy(r); destroy_session(s);
}

/* This fixture owns a real raw-JOIN result. It exercises the defensive
 * ledger-positive scalar bridge separately from automatic native cleanup,
 * whose current private result constructors leave mem_ledger NULL. */
static wl_evaluation_control_t *
scalar_control(uint64_t limit, const void *owner)
{
    wl_evaluation_control_t *control = NULL;
    CHECK(!wl_evaluation_control_create(limit, &control));
    CHECK(!wl_evaluation_control_attach(control, owner));
    CHECK(!wl_evaluation_control_begin(control, owner));
    return control;
}

static uint64_t
scalar_control_end(wl_evaluation_control_t *control, const void *owner,
    int result)
{
    CHECK(wl_evaluation_control_finish(control, owner,
        result > 0 ? result : 0, 0) == result);
    wl_evaluation_control_report_t report;
    CHECK(!wl_evaluation_control_report(control, &report));
    CHECK(!wl_evaluation_control_detach(control, owner));
    wl_evaluation_control_release(control);
    return report.consumed;
}

/* #2303: change the shared total between physical retirement and credit.
 * Only the freed frame's own bytes may leave the governor. */
static wl_col_session_t *refund_session;
static wl_columnar_memory_reservation_t *refund_token;
static wl_columnar_memory_reservation_t refund_peer;
static uint64_t refund_bytes;
static unsigned refund_claims, refund_credits;
static bool abort_reserved;
static unsigned abort_refunds;

void
wl_columnar_memory_test_hook(wl_columnar_memory_reservation_t *token,
    unsigned phase)
{
    if (!refund_session) return;
    if (frame_target)
        CHECK(frame_physical ==
            (frame_target_phase != WL_COLUMNAR_EVAL_STACK_RESERVE_PHASE));
    if (phase == WL_COLUMNAR_MEMORY_TEST_PRIVATE_REFUND) {
        CHECK(abort_reserved && !abort_refunds++ && !refund_token);
        CHECK(token->bytes == refund_bytes &&
            reserved(refund_session) == refund_bytes);
        wl_columnar_memory_reservation_init(&refund_peer);
        CHECK(wl_columnar_memory_reserve(token->governor, 17, &refund_peer));
    } else if (phase == WL_COLUMNAR_MEMORY_TEST_FRAME_REFUND) {
        CHECK(!abort_reserved);
        CHECK(!refund_token && !refund_session->cleanup_reserved_bytes);
        CHECK(token->bytes == refund_bytes &&
            reserved(refund_session) == refund_bytes);
        refund_token = token;
        wl_columnar_memory_reservation_init(&refund_peer);
        CHECK(wl_columnar_memory_reserve(token->governor, 17, &refund_peer));
    } else if (token == refund_token) {
        if (phase == WL_COLUMNAR_MEMORY_TEST_RELEASE_CLAIMED) {
            CHECK(!refund_claims++ &&
                reserved(refund_session) == refund_bytes + 17);
        } else if (phase == WL_COLUMNAR_MEMORY_TEST_RELEASE_CREDITED) {
            CHECK(refund_claims == 1 && !refund_credits++);
            CHECK(reserved(refund_session) == 17);
            refund_token = NULL;
        }
    }
}

static void
test_frame_abort_refund(void)
{
    wl_col_session_t *s = new_session();
    frame_governor = wl_columnar_memory_governor_ref_get(s->memory_governor);
    refund_bytes = wl_columnar_eval_stack_test_allocation_size();
    const unsigned phases[] = {
        WL_COLUMNAR_EVAL_STACK_RESERVE_PHASE,
        WL_COLUMNAR_EVAL_STACK_ALLOCATION_PHASE,
        WL_COLUMNAR_EVAL_STACK_MOVED_PHASE,
        WL_COLUMNAR_EVAL_STACK_COMMITTED_PHASE,
        WL_COLUMNAR_EVAL_STACK_EXTERNAL_PHASE
    };
    for (unsigned i = 0; i < sizeof(phases) / sizeof(phases[0]); ++i) {
        frame_hooks(true);
        frame_target = true;
        frame_target_kind = FRAME_LOCAL;
        frame_target_phase = phases[i];
        frame_mode = frame_stop = 0;
        abort_reserved = phases[i] != WL_COLUMNAR_EVAL_STACK_COMMITTED_PHASE
            && phases[i] != WL_COLUMNAR_EVAL_STACK_EXTERNAL_PHASE;
        abort_refunds = refund_claims = refund_credits = 0;
        refund_session = s;
        frame_begin(0);
        wl_columnar_eval_stack_cleanup_frame_t *out = NULL;
        CHECK(frame_admit(s, &out) == WL_EVALUATION_CONTROL_CANCELLED);
        CHECK(frame_stop && frame_event == frame_stop);
        CHECK(frame_physical ==
            (phases[i] != WL_COLUMNAR_EVAL_STACK_RESERVE_PHASE));
        CHECK(frame_finish(WL_EVALUATION_CONTROL_CANCELLED) > 0);
        CHECK(!out && !s->cleanup_active && !s->cleanup_active_count
            && !s->cleanup_pending && !s->cleanup_reserved_bytes);
        CHECK(abort_refunds == abort_reserved &&
            refund_claims == !abort_reserved
            && refund_credits == !abort_reserved && !refund_token);
        CHECK(wl_columnar_memory_governor_ref_is_sole(s->memory_governor));
        refund_session = NULL;
        CHECK(reserved(s) == 17 && wl_columnar_memory_rollback(&refund_peer)
            && !reserved(s));
        frame_target = false;
        frame_stop = 0;
        frame_hooks(false);
        frame_begin(frame_cost(true));
        CHECK(!frame_admit(s, &out) && out);
        CHECK(frame_finish(0) == frame_cost(true));
        CHECK(!wl_columnar_eval_stack_cleanup_finish(&out) && !reserved(s));
    }
    frame_governor = NULL;
    destroy_session(s);
}

static void
test_frame_refund(void)
{
    wl_col_session_t *s = new_session();
    for (unsigned cycle = 0; cycle < 4; ++cycle) {
        wl_evaluation_control_t *op = scalar_control(0, s);
        s->base.evaluation_control = op;
        uint64_t id = wl_evaluation_control_active_attempt_id(op);
        wl_columnar_eval_stack_cleanup_frame_t *frame = NULL;
        wl_columnar_eval_cleanup_receipt_key_t key;
        CHECK(
            !wl_columnar_eval_stack_cleanup_begin_receipted_attempt_controlled(
                s, &frame, op, id, cycle + 1, &key));
        refund_bytes = reserved(s);
        CHECK(refund_bytes && refund_bytes == s->cleanup_reserved_bytes);
        wl_columnar_source_access_reader_t reader = {0};
        bool held = cycle % 2 != 0;
        if (held) {
            col_rel_t *rel = col_rel_new_auto("held", 257);
            CHECK(rel && !col_rel_source_reader_acquire(rel, &reader));
            CHECK(!eval_stack_push(wl_columnar_eval_stack_cleanup_stack(frame),
                rel, true));
        }
        CHECK(!wl_columnar_eval_stack_cleanup_receipt_prepare(frame, &key,
            EOVERFLOW, false));
        refund_claims = refund_credits = 0;
        refund_session = s;
        wl_columnar_eval_cleanup_outcome_t outcome;
        CHECK(wl_columnar_eval_stack_cleanup_finish_receipted(&frame, &key,
            &outcome) == (held ? EBUSY : 0));
        CHECK(!frame);
        if (held) {
            CHECK(outcome ==
                WL_COLUMNAR_EVAL_CLEANUP_OUTCOME_TRANSFERRED_TO_PENDING);
            wl_plan_relation_t plan = {0};
            wl_columnar_eval_serial_framed_host_reply_t reply = {0};
            for (unsigned turn = 0; turn < 3; ++turn) {
                if (turn == 1) CHECK(!col_rel_source_reader_release(&reader));
                wl_evaluation_control_t *grant = frame_begin(turn ==
                        1 ? 383 : 384);
                wl_columnar_eval_serial_framed_host_request_t request = {
                    .funding = grant,
                    .funding_id =
                        wl_evaluation_control_active_attempt_id(grant),
                    .operation = op, .operation_id = id,
                    .operation_identity = cycle + 1,
                    .action = WL_COLUMNAR_EVAL_SERIAL_FRAMED_RECEIPT_RETRY,
                    .receipt_key = key, .reply = &reply
                };
                uint64_t samples = wl_evaluation_control_test_held_samples();
                int rc = wl_columnar_eval_serial_framed_relation(&plan, s,
                        false, &request);
                if (turn ==
                    2) CHECK(wl_evaluation_control_test_held_samples() -
                        samples >= 257);
                int stop = turn == 1 ? WL_EVALUATION_CONTROL_WORK_LIMIT : 0;
                CHECK(rc == (turn == 0 ? EBUSY : stop));
                CHECK(frame_finish(stop) == (stop ? 0 : 384));
                if (turn < 2)
                    CHECK(s->cleanup_pending_count == 1 && !refund_claims
                        && reserved(s) == refund_bytes);
            }
            CHECK(reply.kind == WL_COLUMNAR_EVAL_SERIAL_FRAMED_REPLY_TERMINAL
                && reply.execution_result == EOVERFLOW && !reply.committed);
        }
        refund_session = NULL;
        CHECK(!refund_token && refund_claims == 1 && refund_credits == 1);
        CHECK(!s->cleanup_pending && !s->cleanup_pending_count &&
            reserved(s) == 17);
        CHECK(!wl_columnar_eval_stack_cleanup_receipt_ack(s, &key));
        CHECK(wl_columnar_eval_stack_cleanup_receipt_ack(s, &key) == ENOENT);
        CHECK(wl_columnar_memory_rollback(&refund_peer) && !reserved(s));
        s->base.evaluation_control = NULL;
        scalar_control_end(op, s, 0);
    }
    destroy_session(s);
}

static void
test_scalar_finite_ledger_bridge(void)
{
    wl_col_session_t *s = new_session();
    col_rel_t *left = col_rel_new_auto("left", 1);
    col_rel_t *right = col_rel_new_auto("right", 1);
    int64_t value = 42;
    CHECK(left && right && !col_rel_append_row(left, &value)
        && !col_rel_append_row(right, &value));
    col_rel_t *registry[] = {right};
    s->rels = registry; s->nrels = 1;
    eval_stack_t stack = {0};
    CHECK(!eval_stack_push(&stack, left, false));
    wl_plan_op_t op = {.op = WL_PLAN_OP_JOIN, .right_relation = "right"};
    CHECK(!col_op_join(&op, &stack, s) && stack.top == 1);
    eval_entry_t result = eval_stack_pop(&stack);
    CHECK(result.owned && result.rel && result.rel->nrows == 1
        && result.rel->mem_ledger == &s->mem_ledger
        && col_rel_owned_ledger_bytes(result.rel) > 0);
    wl_columnar_relation_scalar_retirement_t receipt = {0};
    wl_columnar_relation_scalar_retirement_initializer_t initializer = {0};
    int owner = 0, peer_owner = 0;
    wl_evaluation_control_t *control = scalar_control(0, &owner);
    uint64_t id = wl_evaluation_control_active_attempt_id(control);
    CHECK(!wl_columnar_relation_scalar_retirement_init_begin(&initializer,
        &owner, &receipt, result.rel, control, id));
    bool done = false;
    for (unsigned turn = 0; !done && turn < 1000; ++turn) {
        int rc = wl_columnar_relation_scalar_retirement_init_step(&initializer,
                &owner, &receipt, result.rel, control, id, &done);
        CHECK(!rc || rc == EAGAIN);
    }
    CHECK(done && !wl_columnar_relation_scalar_retirement_init_reset(
            &initializer, &owner, control, id));
    for (unsigned turn = 0; !receipt.ready && turn < 1000; ++turn) {
        int rc = wl_columnar_relation_scalar_retirement_prepare_finite(
            &receipt, control, id);
        CHECK(!rc || rc == EAGAIN);
    }
    CHECK(receipt.ready
        && !wl_columnar_relation_scalar_retirement_commit(&receipt));
    for (unsigned turn = 0; receipt.phase != 12 && turn < 1000; ++turn)
        CHECK(wl_columnar_relation_scalar_retirement_step(&receipt,
            control, id) == EAGAIN);
    CHECK(receipt.phase == 12 && receipt.ledger == &s->mem_ledger
        && receipt.ledger_bytes > 0 && !receipt.ledger_timestamp_bytes);
    uint64_t debt = receipt.ledger_bytes;
    uint64_t before = atomic_load_explicit(
        &s->mem_ledger.subsys_bytes[WL_MEM_SUBSYS_RELATION],
        memory_order_relaxed);
    CHECK(before >= debt);
    scalar_control_end(control, &owner, 0);
    /* Each short admission preserves the authentic irreversible owner. */
    const uint64_t limits[] = {127, 128, 236, 237, 402, 403, 430};
    const uint64_t consumed[] = {0, 128, 128, 237, 237, 403, 403};
    for (unsigned i = 0; i < sizeof(limits) / sizeof(limits[0]); ++i) {
        control = scalar_control(limits[i], &owner);
        id = wl_evaluation_control_active_attempt_id(control);
        int rc = wl_evaluation_control_charge_attempt(control, id, 128);
        if (!rc) rc = wl_columnar_relation_scalar_retirement_ledger_step_finite(
                &receipt, control, id);
        CHECK(rc == WL_EVALUATION_CONTROL_WORK_LIMIT
            && receipt.phase == 12 && receipt.ledger_bytes == debt
            && !atomic_load_explicit(&s->mem_ledger.writer_gate,
            memory_order_acquire)
            && atomic_load_explicit(&s->mem_ledger.subsys_bytes[
                WL_MEM_SUBSYS_RELATION], memory_order_relaxed) == before);
        CHECK(scalar_control_end(control, &owner, rc) == consumed[i]);
    }
    wl_evaluation_control_t *peer = scalar_control(0, &peer_owner);
    wl_columnar_mem_ledger_publication_prepared_t held = {0};
    CHECK(!wl_columnar_mem_ledger_publication_prepare_controlled(
            &s->mem_ledger, NULL, 0, &held, peer)
        && !wl_columnar_mem_ledger_publication_try_acquire_controlled(&held));
    control = scalar_control(431, &owner);
    id = wl_evaluation_control_active_attempt_id(control);
    CHECK(!wl_evaluation_control_charge_attempt(control, id, 128)
        && wl_columnar_relation_scalar_retirement_ledger_step_finite(
            &receipt, control, id) == EAGAIN
        && receipt.phase == 12 && receipt.ledger_bytes == debt
        && atomic_load_explicit(&s->mem_ledger.writer_gate,
        memory_order_acquire) == 1
        && atomic_load_explicit(&s->mem_ledger.subsys_bytes[
            WL_MEM_SUBSYS_RELATION], memory_order_relaxed) == before);
    CHECK(scalar_control_end(control, &owner, 0) == 431);
    CHECK(!wl_columnar_mem_ledger_publication_cancel(&held));
    CHECK(scalar_control_end(peer, &peer_owner, 0) == 303);
    control = scalar_control(431, &owner);
    id = wl_evaluation_control_active_attempt_id(control);
    CHECK(!wl_evaluation_control_charge_attempt(control, id, 128)
        && wl_columnar_relation_scalar_retirement_ledger_step_finite(
            &receipt, control, id) == EAGAIN
        && receipt.phase == 10 && !receipt.ledger && !receipt.ledger_bytes
        && !result.rel->mem_ledger
        && !atomic_load_explicit(&s->mem_ledger.writer_gate,
        memory_order_acquire)
        && atomic_load_explicit(&s->mem_ledger.subsys_bytes[
            WL_MEM_SUBSYS_RELATION], memory_order_relaxed) == before - debt);
    CHECK(wl_columnar_relation_scalar_retirement_ledger_step_finite(
            &receipt, control, id) == EINVAL);
    CHECK(scalar_control_end(control, &owner, 0) == 431);
    control = scalar_control(0, &owner);
    id = wl_evaluation_control_active_attempt_id(control);
    int rc = EAGAIN;
    for (unsigned turn = 0; rc == EAGAIN && turn < 1000; ++turn)
        rc = wl_columnar_relation_scalar_retirement_step(&receipt, control, id);
    CHECK(!rc && receipt.storage.phase ==
        WL_COLUMNAR_RELATION_MANAGED_RETIREMENT_DONE);
    scalar_control_end(control, &owner, 0);
    /* Receipt freed the owned result. Only the two borrowed inputs remain. */
    CHECK(!stack.top && atomic_load_explicit(&s->mem_ledger.subsys_bytes[
            WL_MEM_SUBSYS_RELATION], memory_order_relaxed) == before - debt);
    col_rel_destroy(left); col_rel_destroy(right);
    s->rels = NULL; s->nrels = 0;
    session_rel_free_hash(s);
    destroy_session(s);
}

static void
test_raw_retirement(void)
{
    wl_col_session_t *s = new_session();
    for (unsigned cycle = 0; cycle < 3; cycle++) {
        col_rel_t *r = NULL;
        CHECK(!wl_columnar_relation_new_auto_governed("wide", 257, 1,
            true, s->memory_governor, &r));
        r->mem_ledger = &s->mem_ledger;
        col_rel_ledger_reconcile(r, 0);
        uint64_t bytes = col_rel_owned_ledger_bytes(r);
        uint64_t header = r->descriptor_reserved_bytes;
        uint64_t total = reserved(s);
        CHECK(bytes && header && total > header);
        CHECK(r->schema_ok && r->schema.n_children == 257);
        wl_columnar_relation_raw_t raw = {0};
        wl_columnar_source_access_reader_t reader = {0};
        CHECK(!col_rel_source_reader_acquire(r, &reader));
        CHECK(wl_columnar_relation_raw_step(&raw, &r) == EBUSY);
        CHECK(!raw.identity && reserved(s) == total);
        CHECK(!col_rel_source_reader_release(&reader));
        CHECK(wl_columnar_relation_raw_step(&raw, &r) == EAGAIN);
        wl_columnar_relation_raw_t copy = raw;
        col_rel_t *other = r;
        CHECK(wl_columnar_relation_raw_step(&copy, &r) == EINVAL);
        CHECK(wl_columnar_relation_raw_step(&raw, &other) == EINVAL);
        CHECK(col_rel_destroy_checked(r) == EBUSY);
        for (unsigned i = 0; i < 257; ++i) {
            CHECK(r->columns[i] && reserved(s) == total);
            CHECK(wl_columnar_relation_raw_step(&raw, &r) == EAGAIN);
            CHECK(raw.column == i + 1 && !r->columns[i]);
        }
        atomic_store_explicit(&s->mem_ledger.writer_gate, 1,
            memory_order_release);
        for (unsigned i = 0; r->timestamps; i++) {
            CHECK(i < 270);
            int64_t children = r->schema.n_children;
            CHECK(wl_columnar_relation_raw_step(&raw, &r) == EAGAIN);
            CHECK(children - r->schema.n_children <= 1);
        }
        unsigned phase = raw.phase;
        CHECK(!r->columns && raw.bytes == bytes);
        CHECK(wl_columnar_relation_raw_step(&raw, &r) == EAGAIN);
        CHECK(raw.phase == phase && reserved(s) == total);
        atomic_store_explicit(&s->mem_ledger.writer_gate, 0,
            memory_order_release);
        for (unsigned i = 0; r; i++) {
            CHECK(i < 12);
            CHECK(wl_columnar_relation_raw_step(&raw, &r) == EAGAIN);
        }
        CHECK(raw.identity && reserved(s) == header);
        CHECK(!wl_columnar_relation_raw_step(&raw, &r));
        CHECK(!wl_columnar_relation_raw_step(&raw, &r));
        CHECK(!raw.identity && !reserved(s));
        CHECK(!atomic_load_explicit(
                &s->mem_ledger.subsys_bytes[WL_MEM_SUBSYS_RELATION],
                memory_order_relaxed));
        CHECK(!atomic_load_explicit(
                &s->mem_ledger.subsys_bytes[WL_MEM_SUBSYS_TIMESTAMP],
                memory_order_relaxed));
    }
    destroy_session(s);
}

static void
test_pool_retirement(void)
{
    wl_col_session_t *s = new_session();
    delta_pool_t *pool = s->delta_pool;
    col_rel_t *root = col_rel_new_auto("root", 1);
    col_rel_t *local = col_rel_pool_new_auto(pool, NULL, "local", 1);
    col_rel_t *view = col_rel_pool_new_auto(pool, NULL, "view", 1);
    col_rel_t *peer = col_rel_pool_new_auto(pool, NULL, "peer", 1);
    int64_t value = 42;
    CHECK(root && local && view && peer && pool->slot_used == 3);
    CHECK(!col_rel_append_row(root, &value));
    CHECK(!col_rel_install_shared_view(view, root));
    CHECK(!col_rel_install_shared_view(peer, root));
    wl_columnar_source_access_reader_t reader = {0};
    CHECK(!col_rel_source_reader_acquire(view, &reader));
    CHECK(col_rel_pool_destroy_aliases_checked(pool, 0, 3) == EBUSY);
    CHECK(!peer->relation_identity &&
        col_rel_storage_alias_borrow_count(root) == 1);
    CHECK(col_rel_destroy_checked(root) == EBUSY);
    CHECK(root->columns[0][0] == value && view->columns[0][0] == value);
    CHECK(!col_rel_source_reader_release(&reader));
    CHECK(!col_rel_pool_destroy_aliases_checked(pool, 0, 3));
    CHECK(!col_rel_storage_alias_borrow_count(root) &&
        !view->relation_identity);
    CHECK(!col_rel_pool_destroy_roots_checked(pool, 0, 3));
    CHECK(!local->relation_identity && col_rel_destroy_checked(local) == EBUSY);
    CHECK(!col_rel_destroy_checked(root));
    CHECK(!col_rel_pool_destroy_roots_checked(pool, 0, 3));
    destroy_session(s);
}

int
main(void)
{
    test_raw_retirement();
    test_pool_retirement();
    test_frame_abort_refund();
    test_frame_refund();
    test_scalar_finite_ledger_bridge();
    test_admission_and_nesting();
    for (unsigned storage = 0; storage < 3; storage++)
        test_storage_refusal(storage);
    test_progress_past_refusal();
    test_continuation_reader_cleanup();
    test_deferred_publishing_cleanup();
    test_indexed_nested_retry();
    test_worker_pending_owner_copy();
    test_frame_literal_admissions();
    test_frame_all_interruptions();
    test_frame_faults_and_peer();
    test_frame_typed_precedence();
    test_frame_contract_and_retained_cleanup();
    test_frame_sole_pin();
    test_unary_frame_initialization();
    test_unary_literal_boundaries();
    test_unary_aliases();
    test_unary_retained_and_thread_lifetime();
    test_unary_all_interruptions();
    test_unary_interrupted_aliases();
    test_unary_contract_and_generic_cleanup();
    test_unary_snapshot_and_refusals();
    puts("eval cleanup: all ownership/admission cases passed");
    return 0;
}
