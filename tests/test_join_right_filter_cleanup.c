/*
 * test_join_right_filter_cleanup.c - Owned right-filter cleanup on early
 * exits of the join operators (Issue #1505)
 *
 * Copyright (C) CleverPlant
 * Licensed under LGPL-3.0
 *
 * When a join applies its right-side constant filter outside the session
 * cache (delta substitution, no relation name, or an unavailable cache),
 * the filtered relation is pool-allocated and owned by the operator in
 * right_filtered.  Every exit after that point must destroy it: the pool
 * only rewinds its slot counter on reset, so a slot whose column buffers
 * were never freed is a heap leak.
 *
 * The tests drive the operators directly on a mock session and force the
 * owned path with WL_DELTA_FORCE_DELTA plus a populated $d$right.  These
 * deterministic paths need no allocation injection:
 *   - ledger pressure no longer changes JOIN results; the same pressure
 *     used to push a successful but empty output before probing;
 *   - the key-type EINVAL return, reached with a FLOAT left key against an
 *     INT64 right key.
 * The leak check is independent of the sanitizer: the filtered relation
 * occupies the first pool slot taken by the call, and col_rel_destroy on
 * a pool relation zeroes its slot, so a leaked slot still carries its
 * name and column pointers after the call.  Under ASan/LSan the leak is
 * additionally reported at exit.
 */

#include "../wirelog/columnar/internal.h"
#include "../wirelog/exec_plan_gen.h"
#include "../wirelog/session.h"
#include "../wirelog/wirelog.h"
#include "../wirelog/columnar/columnar_nanoarrow.h"

#include <assert.h>
#include <stdint.h>
#include <errno.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#ifdef WL_TEST_JOIN_TIMESTAMP_HOOK
extern bool wl_columnar_join_test_enable_semijoin_timestamps;
#endif

#ifdef WL_TEST_ALLOC_WRAP
void *__real_malloc(size_t size);
void *__real_calloc(size_t count, size_t size);
static size_t fail_malloc_bytes;
static unsigned fail_malloc_hits;
static size_t fail_calloc_bytes;
static unsigned fail_calloc_hits;
void *__wrap_malloc(size_t size)
{
    if (fail_malloc_bytes != 0 && size == fail_malloc_bytes) {
        fail_malloc_bytes = 0;
        fail_malloc_hits++;
        return NULL;
    }
    return __real_malloc(size);
}

void *__wrap_calloc(size_t count, size_t size)
{
    if (fail_calloc_bytes != 0 && count > 0
        && count * size == fail_calloc_bytes) {
        fail_calloc_bytes = 0;
        fail_calloc_hits++;
        return NULL;
    }
    return __real_calloc(count, size);
}
#endif

static int tests_run = 0;
static int tests_passed = 0;
static int tests_failed = 0;

#define TEST(name)                                          \
        do {                                                    \
            tests_run++;                                        \
            printf("  [%d] %s ... ", tests_run, (name));         \
        } while (0)
#define PASS()            \
        do {                  \
            tests_passed++;   \
            printf("PASS\n"); \
        } while (0)
#define FAIL(msg)                    \
        do {                             \
            tests_failed++;              \
            printf("FAIL: %s\n", (msg)); \
        } while (0)

/* ------------------------------------------------------------------------
 * Fixture (mirrors tests/test_diff_join.c)
 * ------------------------------------------------------------------------ */

static wl_col_session_t *
make_mock_session(void)
{
    wl_col_session_t *s = calloc(1, sizeof(*s));
    if (!s)
        return NULL;
    s->frontier_ops = &col_frontier_epoch_ops;
    s->delta_pool = delta_pool_create(256, sizeof(col_rel_t),
            (size_t)1024 * 1024);
    wl_mem_ledger_init(&s->mem_ledger, 0);
    return s;
}

static void
destroy_mock_session(wl_col_session_t *s)
{
    wl_workqueue_destroy(s->wq);
    for (uint32_t i = 0; i < s->nrels; i++) {
        col_rel_destroy(s->rels[i]);
    }
    free((void *)s->rels);
    for (uint32_t i = 0; i < s->arr_count; i++) {
        free(s->arr_entries[i].rel_name);
        free(s->arr_entries[i].key_cols);
        arr_free_contents(&s->arr_entries[i].arr);
    }
    free(s->arr_entries);
    col_session_free_diff_arrangements(s);
    /* The owned path builds a delta arrangement over the filtered delta
     * (col_session_get_delta_arrangement); free its registry as the real
     * session teardown does. */
    col_session_free_delta_arrangements(s);
    col_session_free_filt_arrangements(s);
    col_mat_cache_clear(&s->mat_cache);
    /* The cached right-filter path owns its filtered relations and the entry
     * array itself; free them exactly as the real session teardown does in
     * wirelog/columnar/session.c.  Every lease must already be released, as
     * it asserts there -- this is a final teardown, not a per-relation
     * eviction, so it does not unwind pins. */
    assert(s->filt_cache_active_pins == 0);
    for (uint32_t i = 0; i < s->filt_cache_count; i++) {
        free(s->filt_cache[i].rel_name);
        free(s->filt_cache[i].filter_data);
        if (s->filt_cache[i].metadata_reservation) {
            (void)wl_columnar_memory_rollback(
                s->filt_cache[i].metadata_reservation);
            free(s->filt_cache[i].metadata_reservation);
        }
        if (s->filt_cache[i].filtered)
            col_rel_destroy(s->filt_cache[i].filtered);
    }
    free(s->filt_cache);
    if (s->filt_cache_array_reservation) {
        (void)wl_columnar_memory_rollback(s->filt_cache_array_reservation);
        free(s->filt_cache_array_reservation);
    }
    session_rel_free_hash(s);
    delta_pool_destroy(s->delta_pool);
    free(s);
}

static col_rel_t *
make_rel(const char *name, uint32_t ncols, const char *const *col_names)
{
    col_rel_t *r = col_rel_new_auto(name, ncols);
    if (r && col_names)
        col_rel_set_schema(r, ncols, col_names);
    return r;
}

/* right(k, r) with rows (k, 100 + k) and (k, 200 + k) for k < 4, registered
 * as both "right" and "$d$right" so FORCE_DELTA substitutes the delta and
 * the filter takes the owned (pool) path. */
static int
register_right(wl_col_session_t *sess)
{
    const char *cn[] = { "k", "r" };
    const char *names[] = { "right", "$d$right" };
    for (int n = 0; n < 2; n++) {
        col_rel_t *right = make_rel(names[n], 2, cn);
        if (!right)
            return -1;
        for (int64_t k = 0; k < 4; k++) {
            int64_t row1[] = { k, 100 + k };
            int64_t row2[] = { k, 200 + k };
            if (col_rel_append_row(right, row1) != 0
                || col_rel_append_row(right, row2) != 0) {
                col_rel_destroy(right);
                return -1;
            }
        }
        if (session_add_rel(sess, right) != 0) {
            col_rel_destroy(right);
            return -1;
        }
    }
    return 0;
}

/* left(k, v); when float_key is set the key column is typed FLOAT before
 * any row is appended (col_rel_set_column_types refuses a FLOAT type on a
 * populated untyped relation), which makes the join's key-type check fail
 * against the INT64 right key. */
static col_rel_t *
make_left(bool float_key)
{
    const char *cn[] = { "k", "v" };
    col_rel_t *left = make_rel("left", 2, cn);
    if (!left)
        return NULL;
    if (float_key) {
        wirelog_column_type_t types[] = { WIRELOG_TYPE_FLOAT,
                                          WIRELOG_TYPE_INT64 };
        if (col_rel_set_column_types(left, types, 2) != 0) {
            col_rel_destroy(left);
            return NULL;
        }
    }
    for (int64_t k = 0; k < 4; k++) {
        int64_t row[] = { k, 10 + k };
        if (col_rel_append_row(left, row) != 0) {
            col_rel_destroy(left);
            return NULL;
        }
    }
    return left;
}

/* VAR("col1") CONST_INT(150) CMP_GT: col1 is positional (column 1 = r), so
 * the filter keeps the (k, 200 + k) rows.  A simple compare needs no
 * intern table. */
static uint8_t filter_bytes[] = {
    WL_PLAN_EXPR_VAR, 4, 0, 'c', 'o', 'l', '1',
    WL_PLAN_EXPR_CONST_INT, 150, 0, 0, 0, 0, 0, 0, 0,
    WL_PLAN_EXPR_CMP_GT
};

static void
init_op(wl_plan_op_t *op, wl_plan_op_type_t type)
{
    static const char *const lkeys[] = { "k" };
    static const char *const rkeys[] = { "k" };
    memset(op, 0, sizeof(*op));
    op->op = type;
    op->right_relation = "right";
    op->key_count = 1;
    op->left_keys = lkeys;
    op->right_keys = rkeys;
    op->delta_mode = WL_DELTA_FORCE_DELTA;
    op->right_filter_expr.data = filter_bytes;
    op->right_filter_expr.size = sizeof(filter_bytes);
}

typedef int (*op_fn_t)(const wl_plan_op_t *, eval_stack_t *,
    wl_col_session_t *);

/* Pool slot `index` as the relation struct it holds. */
static const col_rel_t *
pool_slot(const wl_col_session_t *sess, uint32_t index)
{
    return (const col_rel_t *)(sess->delta_pool->slab
           + (size_t)index * sess->delta_pool->slot_size);
}

/* The filtered relation is the first pool slot the call takes.  After the
 * call it must be destroyed: a destroyed pool relation is zeroed in place,
 * a leaked one still carries its buffers.  `expected_slots` pins the number
 * of slots the call may take, so a heap fallback (which does not take a
 * slot) cannot make the walk vacuous. */
static int
filter_slot_released(const wl_col_session_t *sess, uint32_t before,
    uint32_t expected_slots, const char *label)
{
    const delta_pool_t *pool = sess->delta_pool;
    if (pool->slot_used != before + expected_slots) {
        printf("(%s: expected %u pool slots taken, got %u) ", label,
            expected_slots, pool->slot_used - before);
        return 0;
    }
    const col_rel_t *slot = pool_slot(sess, before);
    if (slot->columns || slot->name || slot->col_names) {
        printf("(%s: filtered relation slot %u still holds %s) ", label,
            before, slot->name ? slot->name : "buffers");
        return 0;
    }
    return 1;
}

/* Drive `fn` once with the owned filter path and `float_key`, returning the
 * operator's rc; *out_rel receives a pushed owned relation (or NULL). */
static int
run_op(wl_col_session_t *sess, op_fn_t fn, wl_plan_op_type_t type,
    bool float_key, col_rel_t **out_rel)
{
    *out_rel = NULL;
    col_rel_t *left = make_left(float_key);
    if (!left)
        return -1;
    wl_plan_op_t op;
    init_op(&op, type);
    eval_stack_t stack;
    eval_stack_init(&stack);
    eval_stack_push(&stack, left, false);
    int rc = fn(&op, &stack, sess);
    if (stack.top > 0) {
        eval_entry_t e = eval_stack_pop(&stack);
        if (e.owned)
            *out_rel = e.rel;
    }
    col_rel_destroy(left);
    return rc;
}

/* ------------------------------------------------------------------------
 * Cases
 * ------------------------------------------------------------------------ */

/* Observational ledger pressure must not replace the exact JOIN result with
 * an empty success.  Budget 1000 gives the RELATION subsystem a 500-byte cap;
 * the pre-set 400-byte gauge crosses the former 80% threshold.  The owned
 * filtered relation must still be destroyed on the successful path. */
static int
test_ledger_pressure_full_result(const char *name, op_fn_t fn,
    wl_plan_op_type_t type)
{
    TEST(name);
    wl_col_session_t *sess = make_mock_session();
    if (!sess || register_right(sess) != 0) {
        FAIL("fixture");
        if (sess)
            destroy_mock_session(sess);
        return 1;
    }
    wl_mem_ledger_init(&sess->mem_ledger, 1000);
    wl_mem_ledger_set_gauge(&sess->mem_ledger, WL_MEM_SUBSYS_RELATION, 400);
    uint32_t before = sess->delta_pool->slot_used;

    col_rel_t *out = NULL;
    int rc = run_op(sess, fn, type, false, &out);
    int ok = rc == 0 && out != NULL && out->nrows == 4;
    if (!ok)
        printf("(rc=%d out=%p) ", rc, (void *)out);
    if (out)
        col_rel_destroy(out);
    /* Two slots: the filtered relation, then the pool output. */
    if (ok)
        ok = filter_slot_released(sess, before, 2, name);

    destroy_mock_session(sess);
    if (!ok) {
        FAIL("ledger pressure changed the result or leaked the owned filter");
        return 1;
    }
    PASS();
    return 0;
}

/* Key-type mismatch: the operator returns EINVAL before allocating its
 * output; the owned filtered relation must not survive. */
static int
test_key_type_exit(const char *name, op_fn_t fn, wl_plan_op_type_t type)
{
    TEST(name);
    wl_col_session_t *sess = make_mock_session();
    if (!sess || register_right(sess) != 0) {
        FAIL("fixture");
        if (sess)
            destroy_mock_session(sess);
        return 1;
    }
    uint32_t before = sess->delta_pool->slot_used;

    col_rel_t *out = NULL;
    int rc = run_op(sess, fn, type, true, &out);
    int ok = rc == EINVAL && out == NULL;
    if (!ok)
        printf("(rc=%d out=%p) ", rc, (void *)out);
    if (out)
        col_rel_destroy(out);
    /* One slot: only the filtered relation was taken. */
    if (ok)
        ok = filter_slot_released(sess, before, 1, name);

    destroy_mock_session(sess);
    if (!ok) {
        FAIL("owned right filter leaked on the key-type exit");
        return 1;
    }
    PASS();
    return 0;
}

/* The fixture itself must reach the owned path: with no forced exit the
 * join succeeds, its output reflects the filter, and the filtered relation
 * was destroyed on the success path (which already cleaned up before this
 * issue).  Guards against a fixture that silently skips the filter. */
static int
test_success_path_uses_owned_filter(void)
{
    TEST("fixture reaches the owned filter path and joins");
    wl_col_session_t *sess = make_mock_session();
    if (!sess || register_right(sess) != 0) {
        FAIL("fixture");
        if (sess)
            destroy_mock_session(sess);
        return 1;
    }
    uint32_t before = sess->delta_pool->slot_used;
    col_rel_t *out = NULL;
    int rc = run_op(sess, wl_columnar_join_op, WL_PLAN_OP_JOIN, false, &out);
    /* 4 left rows x 1 surviving right row each (r = 200 + k > 150). */
    int ok = rc == 0 && out != NULL && out->nrows == 4;
    if (!ok)
        printf("(rc=%d rows=%u) ", rc, out ? out->nrows : 0);
    if (out)
        col_rel_destroy(out);
    if (ok)
        ok = filter_slot_released(sess, before, 2, "success");
    destroy_mock_session(sess);
    if (!ok) {
        FAIL("fixture did not take the owned filter path");
        return 1;
    }
    PASS();
    return 0;
}

static int
test_probe_error_releases_filter(void)
{
    TEST("join: probe overflow releases filter and permits retry");
    wl_col_session_t *sess = make_mock_session();
    if (!sess || register_right(sess) != 0) {
        FAIL("fixture");
        if (sess)
            destroy_mock_session(sess);
        return 1;
    }
    uint32_t before = sess->delta_pool->slot_used;
    sess->join_output_limit = 1;
    col_rel_t *out = NULL;
    int rc = run_op(sess, wl_columnar_join_op, WL_PLAN_OP_JOIN, false, &out);
    int ok = rc == EOVERFLOW && out == NULL;
    if (out)
        col_rel_destroy(out);
    if (!filter_slot_released(sess, before, 2, "probe overflow"))
        ok = 0;

    sess->join_output_limit = 0;
    before = sess->delta_pool->slot_used;
    rc = run_op(sess, wl_columnar_join_op, WL_PLAN_OP_JOIN, false, &out);
    if (rc != 0 || !out || out->nrows != 4 || out->ncols != 4) {
        ok = 0;
    } else {
        for (uint32_t k = 0; k < 4; k++) {
            if (out->columns[0][k] != (int64_t)k
                || out->columns[1][k] != 10 + (int64_t)k
                || out->columns[2][k] != (int64_t)k
                || out->columns[3][k] != 200 + (int64_t)k)
                ok = 0;
        }
    }
    if (out)
        col_rel_destroy(out);
    if (!filter_slot_released(sess, before, 2, "probe retry"))
        ok = 0;
    destroy_mock_session(sess);
    if (!ok) {
        FAIL("probe error retained filter or retry differed from oracle");
        return 1;
    }
    PASS();
    return 0;
}

static int
test_right_filter_preserves_timestamps(void)
{
    TEST("right FILTER preserves timestamps in cached and uncached paths");
    const char *names[] = { "k", "r" };
    col_rel_t *rel = make_rel("timestamp-right", 2, names);
    delta_pool_t *pool = delta_pool_create(32, sizeof(col_rel_t), 4096);
    wl_col_session_t *sess = make_mock_session();
    wl_plan_expr_buffer_t expr = { filter_bytes, sizeof(filter_bytes) };
    uint8_t empty_bytes[sizeof(filter_bytes)];
    memcpy(empty_bytes, filter_bytes, sizeof(empty_bytes));
    /* CONST_INT is little-endian at offset 8; make the predicate false. */
    empty_bytes[8] = (uint8_t)232;
    wl_plan_expr_buffer_t empty_expr = { empty_bytes, sizeof(empty_bytes) };
    static uint8_t fallback_bytes[] = {
        WL_PLAN_EXPR_VAR, 4, 0, 'c', 'o', 'l', '1',
        WL_PLAN_EXPR_CONST_INT, 1, 0, 0, 0, 0, 0, 0, 0,
        WL_PLAN_EXPR_ARITH_ADD,
        WL_PLAN_EXPR_CONST_INT, 0, 0, 0, 0, 0, 0, 0, 0,
        WL_PLAN_EXPR_CMP_GT
    };
    wl_plan_expr_buffer_t fallback_expr = {
        fallback_bytes, sizeof(fallback_bytes)
    };
    col_filt_cache_pin_t pin = { 0 };
    col_rel_t *uncached = NULL;
    col_rel_t *cached = NULL;
    int ok = rel && pool && sess && col_rel_enable_timestamps(rel) == 0;

    for (int64_t i = 0; ok && i < 6; i++) {
        int64_t row[] = { i, i < 3 ? 100 + i : 200 + i };
        ok = col_rel_append_row(rel, row) == 0;
        if (ok)
            rel->timestamps[i] = (col_delta_timestamp_t){
                .iteration = (uint32_t)(40 + i),
                .stratum = (uint32_t)(50 + i),
                .worker = (uint32_t)(60 + i),
                .multiplicity = i == 4 ? -7 : i + 1
            };
    }
    if (ok) {
        uncached = wl_columnar_filter_apply_right_filter(&expr, rel, pool,
                NULL);
        cached = wl_columnar_filter_apply_right_filter_cached_pin(sess, &expr,
                "timestamp-right", rel, &pin);
        ok = uncached && cached && uncached->timestamps && cached->timestamps
            && uncached->nrows == 3 && cached->nrows == 3;
    }
    for (col_rel_t *out = uncached; ok && out;
        out = out == uncached ? cached : NULL) {
        for (uint32_t i = 0; i < 3; i++) {
            uint32_t src = i + 3;
            ok = ok && out->columns[0][i] == (int64_t)src
                && out->columns[1][i] == (int64_t)(200 + src)
                && out->timestamps[i].iteration == 40 + src
                && out->timestamps[i].stratum == 50 + src
                && out->timestamps[i].worker == 60 + src
                && out->timestamps[i].multiplicity
                == (src == 4 ? -7 : (int64_t)src + 1);
        }
    }
#ifdef WL_TEST_ALLOC_WRAP
    if (ok) {
        /* Exercise timestamp allocation failure on cache creation and retry. */
        wl_col_session_t *fault_sess = make_mock_session();
        col_filt_cache_pin_t fault_pin = { 0 };
        size_t ts_bytes = (size_t)rel->capacity * sizeof(*rel->timestamps);
        fail_calloc_bytes = ts_bytes;
        fail_calloc_hits = 0;
        col_rel_t *failed = wl_columnar_filter_apply_right_filter_cached_pin(
            fault_sess, &expr, "fault-right", rel, &fault_pin);
        ok = failed == NULL && !fault_pin.active && fail_calloc_hits == 1;
        if (ok) {
            col_rel_t *retried = wl_columnar_filter_apply_right_filter_cached(
                fault_sess, &expr, "fault-right", rel);
            ok = retried && retried->timestamps && retried->nrows == 3
                && retried->timestamps[1].multiplicity == -7;
        }
        /* The pin is inactive on this path only because the call failed.
         * Release it unconditionally so a wrap that stops firing reports a
         * readable test failure instead of aborting in teardown. */
        col_filt_cache_pin_release(&fault_pin);
        if (fault_sess)
            destroy_mock_session(fault_sess);

        /* Force timestamp storage growth while materializing an uncached
         * output.  The failure must abort before a selected row can write
         * through a missing destination timestamp array, and retry must
         * preserve the final row's provenance. */
        const char *grow_names[] = { "grow-k", "grow-r" };
        col_rel_t *grow_rel = make_rel("timestamp-grow", 2, grow_names);
        col_rel_t *grow_out = NULL;
        const uint32_t grow_rows = COL_REL_INIT_CAP + 1;
        if (ok && grow_rel && col_rel_enable_timestamps(grow_rel) == 0) {
            for (uint32_t i = 0; i < grow_rows; i++) {
                int64_t row[] = { (int64_t)i, 200 + (int64_t)i };
                if (col_rel_append_row(grow_rel, row) != 0) {
                    ok = 0;
                    break;
                }
                grow_rel->timestamps[i] = (col_delta_timestamp_t){
                    .iteration = 700 + i, .stratum = 800 + i,
                    .worker = 900 + i, .multiplicity = -((int64_t)i + 1)
                };
            }
        } else {
            ok = 0;
        }
        if (ok) {
            fail_malloc_bytes = (size_t)COL_REL_INIT_CAP * 2
                * sizeof(*grow_rel->timestamps);
            fail_malloc_hits = 0;
            grow_out = wl_columnar_filter_apply_right_filter(&expr, grow_rel,
                    pool, NULL);
            ok = !grow_out && fail_malloc_hits == 1;
        }
        fail_malloc_bytes = 0;
        if (ok) {
            grow_out = wl_columnar_filter_apply_right_filter(&expr, grow_rel,
                    pool, NULL);
            ok = grow_out && grow_out->nrows == grow_rows
                && grow_out->timestamps[grow_rows - 1].iteration
                == 700 + grow_rows - 1
                && grow_out->timestamps[grow_rows - 1].multiplicity
                == -(int64_t)grow_rows;
        }
        if (grow_out)
            col_rel_destroy(grow_out);
        if (grow_rel)
            col_rel_destroy(grow_rel);
    }
#endif
    col_filt_cache_pin_release(&pin);
    if (ok) {
        /* A fresh lookup is a cache hit and must retain the same records. */
        col_rel_t *hit = wl_columnar_filter_apply_right_filter_cached(sess,
                &expr, "timestamp-right", rel);
        ok = hit && hit->timestamps && hit->nrows == 3
            && hit->timestamps[1].multiplicity == -7;
    }
    if (ok) {
        /* Source growth invalidates the entry and rebuilds it in place. */
        int64_t row[] = { 9, 209 };
        ok = col_rel_append_row(rel, row) == 0;
        if (ok) {
            rel->timestamps[6] = (col_delta_timestamp_t){
                .iteration = 99, .stratum = 98, .worker = 97,
                .multiplicity = -11
            };
            col_rel_t *rebuilt =
                wl_columnar_filter_apply_right_filter_cached(sess, &expr,
                    "timestamp-right", rel);
            ok = rebuilt && rebuilt->timestamps && rebuilt->nrows == 4
                && rebuilt->timestamps[3].iteration == 99
                && rebuilt->timestamps[3].multiplicity == -11;
        }
    }
#ifdef WL_TEST_ALLOC_WRAP
    if (ok) {
        /* The same fault during stale rebuild leaves a retryable cache entry. */
        int64_t row[] = { 11, 211 };
        ok = col_rel_append_row(rel, row) == 0;
        if (ok) {
            rel->timestamps[7] = (col_delta_timestamp_t){
                .iteration = 117, .stratum = 118, .worker = 119,
                .multiplicity = -13
            };
            size_t ts_bytes = (size_t)rel->capacity
                * sizeof(*rel->timestamps);
            fail_calloc_bytes = ts_bytes;
            fail_calloc_hits = 0;
            col_filt_cache_pin_t rebuild_pin = { 0 };
            col_rel_t *failed =
                wl_columnar_filter_apply_right_filter_cached_pin(
                sess, &expr, "timestamp-right", rel, &rebuild_pin);
            ok = failed == NULL && !rebuild_pin.active
                && fail_calloc_hits == 1;
            if (ok) {
                col_rel_t *retried =
                    wl_columnar_filter_apply_right_filter_cached(
                    sess, &expr, "timestamp-right", rel);
                ok = retried && retried->timestamps && retried->nrows == 5
                    && retried->timestamps[4].iteration == 117
                    && retried->timestamps[4].multiplicity == -13;
            }
            /* Same reason as fault_pin above. */
            col_filt_cache_pin_release(&rebuild_pin);
        }
    }
#endif
    if (ok) {
        /* A non-simple compiled predicate must copy timestamps as well. */
        col_rel_t *fallback = wl_columnar_filter_apply_right_filter(
            &fallback_expr, rel, pool, NULL);
        ok = fallback && fallback->timestamps && fallback->nrows == rel->nrows
            && fallback->timestamps[5].iteration == 45;
        if (fallback)
            col_rel_destroy(fallback);
    }
    if (ok) {
        /* An empty timestamp-enabled result remains timestamp-enabled. */
        col_rel_t *empty = wl_columnar_filter_apply_right_filter(
            &empty_expr, rel, pool, NULL);
        ok = empty && empty->timestamps && empty->nrows == 0;
        if (empty)
            col_rel_destroy(empty);
    }
    if (ok) {
        /* A held lease defers stale eviction until its final release. */
        col_filt_cache_pin_t held = { 0 };
        col_filt_cache_pin_t blocked = { 0 };
        col_rel_t *leased = wl_columnar_filter_apply_right_filter_cached_pin(
            sess, &expr, "timestamp-right", rel, &held);
        uint32_t held_src = rel->nrows;
        uint32_t held_expected = 1;
        for (uint32_t i = 0; i < rel->nrows; i++)
            if (rel->columns[1][i] > 150)
                held_expected++;
        int64_t row[] = { 10, 210 };
        ok = leased && col_rel_append_row(rel, row) == 0;
        if (ok) {
            rel->timestamps[held_src] = (col_delta_timestamp_t){
                .iteration = 107, .stratum = 108, .worker = 109,
                .multiplicity = -12
            };
            ok = wl_columnar_filter_apply_right_filter_cached_pin(
                sess, &expr, "timestamp-right", rel, &blocked) == NULL;
        }
        col_filt_cache_pin_release(&blocked);
        col_filt_cache_pin_release(&held);
        if (ok) {
            col_rel_t *retry = wl_columnar_filter_apply_right_filter_cached(
                sess, &expr, "timestamp-right", rel);
            ok = retry && retry->timestamps
                && retry->nrows == held_expected
                && retry->timestamps[held_expected - 1].iteration == 107
                && retry->timestamps[held_expected - 1].multiplicity == -12;
        }
    }
    if (uncached)
        col_rel_destroy(uncached);
    if (sess) {
        /* The cached result is owned by the session cache. */
        destroy_mock_session(sess);
    }
    if (rel)
        col_rel_destroy(rel);
    if (pool)
        delta_pool_destroy(pool);
    if (!ok) {
        FAIL("right FILTER timestamp correspondence mismatch");
        return 1;
    }
    PASS();
    return 0;
}

#ifdef WL_TEST_JOIN_TIMESTAMP_HOOK
static int
test_semijoin_timestamp_exact_resize(void)
{
    TEST("semijoin timestamp storage grows with exact reserve");
    const char *left_names[] = { "k" };
    const char *right_names[] = { "k" };
    const uint32_t rows = COL_REL_INIT_CAP + 1;
    wl_col_session_t *sess = make_mock_session();
    col_rel_t *left = make_rel("timestamp-left", 1, left_names);
    col_rel_t *right = make_rel("timestamp-right", 1, right_names);
    eval_stack_t stack;
    wl_plan_op_t op = { 0 };
    const char *keys[] = { "k" };
    bool ok = sess && left && right;
    bool left_owned = true;
    eval_stack_init(&stack);
    if (ok) {
        sess->num_workers = 2;
        sess->coordinator = false;
        ok = col_rel_enable_timestamps(left) == 0;
        for (uint32_t i = 0; ok && i < rows; i++) {
            int64_t value = (int64_t)i;
            ok = col_rel_append_row(left, &value) == 0
                && col_rel_append_row(right, &value) == 0;
            if (ok)
                left->timestamps[i] = (col_delta_timestamp_t){
                    .iteration = 100 + i, .stratum = 200 + i,
                    .worker = 300 + i, .multiplicity = -((int64_t)i + 1)
                };
        }
        ok = ok && session_add_rel(sess, right) == 0
            && eval_stack_push(&stack, left, true) == 0;
        if (ok)
            left_owned = false;
    }
    op.op = WL_PLAN_OP_SEMIJOIN;
    op.right_relation = "timestamp-right";
    op.left_keys = keys;
    op.right_keys = keys;
    op.key_count = 1;
    setenv("WIRELOG_JOIN_PAR_MIN_LEFT_ROWS", "1", 1);
    wl_columnar_join_test_enable_semijoin_timestamps = true;
    if (ok) {
        ok = wl_columnar_semijoin_op(&op, &stack, sess) == 0
            && stack.top == 1;
    }
    wl_columnar_join_test_enable_semijoin_timestamps = false;
    if (ok) {
        eval_entry_t result = eval_stack_pop(&stack);
        ok = result.rel->nrows == rows && result.rel->capacity >= rows
            && result.rel->timestamps
            && result.rel->timestamp_capacity >= result.rel->capacity;
        for (uint32_t i = 0; ok && i < rows; i++) {
            col_delta_timestamp_t zero = { 0 };
            ok = memcmp(&result.rel->timestamps[i], &zero, sizeof(zero)) == 0;
        }
        if (result.owned)
            col_rel_destroy(result.rel);
    }
    unsetenv("WIRELOG_JOIN_PAR_MIN_LEFT_ROWS");
    while (stack.top > 0) {
        eval_entry_t entry = eval_stack_pop(&stack);
        if (entry.owned)
            col_rel_destroy(entry.rel);
    }
    if (left_owned && left)
        col_rel_destroy(left);
    if (sess)
        destroy_mock_session(sess);
    if (ok) PASS(); else FAIL("timestamp reserve mismatch");
    return ok ? 0 : 1;
}
#endif

static wl_columnar_memory_governor_ref_t *
right_filter_governor(uint64_t bytes)
{
    wl_columnar_memory_resolution_t resolution = { 0 };
    resolution.budget_bytes = resolution.usable_bytes = bytes;
    resolution.mode = WL_COLUMNAR_MEMORY_MODE_ENFORCING;
    resolution.source = WL_COLUMNAR_MEMORY_SOURCE_ENV;
    resolution.status = WL_COLUMNAR_MEMORY_OK;
    return wl_columnar_memory_governor_ref_create(&resolution);
}

/* At the measured limit the compiled expression fits on its own. A wide
 * output and its row scratch leave too little room to compile it. */
static void
test_wide_filter_compile_denial(void)
{
    TEST("wide RHS refunds row scratch after predicate compilation denial");
    wl_col_session_t *sess = make_mock_session();
    wl_columnar_memory_governor_ref_t *ref = right_filter_governor(1u << 22);
    col_rel_t *source = make_rel("wide", COL_STACK_MAX + 1u, NULL);
    col_rel_t *out = NULL;
    int64_t row[COL_STACK_MAX + 1u] = {0};
    row[1] = 201;
    uint8_t code[4098] = {WL_PLAN_EXPR_BOOL, 1};
    memset(code + 2, WL_PLAN_EXPR_ARITH_BNOT, sizeof(code) - 2);
    wl_plan_expr_buffer_t expr = {code, sizeof(code)};
    wl_plan_expr_buffer_t simple = {filter_bytes, sizeof(filter_bytes)};
    int rc = 0;
    bool ok = sess && ref && source && !col_rel_append_row(source, row);
    if (!ok) goto done;
    wl_columnar_memory_governor_t *g = wl_columnar_memory_governor_ref_get(ref);
    wl_columnar_expr_compiled_t *compiled = wl_columnar_expr_compile_governed(
        code, sizeof(code), NULL, ref, sess, &rc);
    uint64_t limit = wl_columnar_memory_reserved(g);
    wl_columnar_expr_compiled_free(compiled);
    if (!(ok = !rc && limit && !wl_columnar_memory_reserved(g))) goto done;
    atomic_store_explicit(&g->usable_bytes, limit, memory_order_release);
    rc = wl_columnar_filter_apply_right_filter_governed_checked(&simple,
            source, NULL, NULL, ref, sess, &out);
    if (!(ok = !rc && out && out->nrows == 1)) goto done;
    col_rel_destroy(out);
    out = NULL;
    for (unsigned attempt = 0; attempt < 2; attempt++) {
        rc = wl_columnar_filter_apply_right_filter_governed_checked(&expr,
                source, NULL, NULL, ref, sess, &out);
        if (!(ok = rc == ENOSPC && sess->memory_budget_denied && !out &&
            !wl_columnar_memory_reserved(g))) goto done;
        sess->memory_budget_denied = false;
    }
    atomic_store_explicit(&g->usable_bytes, 1u << 22, memory_order_release);
    rc = wl_columnar_filter_apply_right_filter_governed_checked(&expr,
            source, NULL, NULL, ref, sess, &out);
    ok = !rc && out && out->nrows == 1 && out->ncols == COL_STACK_MAX + 1u
        && col_rel_get(out, 0, 1) == 201 && !sess->memory_budget_denied;
done:
    col_rel_destroy(out);
    col_rel_destroy(source);
    if (sess) destroy_mock_session(sess);
    if (ref) {
        ok = !wl_columnar_memory_reserved(
            wl_columnar_memory_governor_ref_get(ref)) && ok;
        wl_columnar_memory_governor_ref_release(ref);
    }
    if (ok) PASS(); else FAIL("wide filter compile denial or retry");
}

#ifdef WL_TEST_ALLOC_WRAP
typedef struct {
    unsigned mask, count;
} filter_snapshot_t;

static void
capture_filter_snapshot(const char *name, const int64_t *row, uint32_t width,
    void *data)
{
    filter_snapshot_t *image = data;
    if (strcmp(name, "out")) return;
    ++image->count;
    if (width == 1 && row[0] >= 1 && row[0] <= 3)
        image->mask |= 1u << (unsigned)row[0];
}

/* A literal in a right atom becomes an RHS predicate on the compiler's JOIN.
 * Its interpreted CONST_STR needs a temporary copy even for a known intern. */
static void
test_generated_string_filter_retry(void)
{
    TEST(
        "generated literal RHS reports allocation failure and retries snapshot");
    char literal[314], text[2048];
    memset(literal, 's', sizeof(literal) - 1);
    literal[sizeof(literal) - 1] = 0;
    snprintf(text, sizeof(text),
        ".decl left(k:int64)\n.decl right(k:int64,s:symbol)\n"
        ".decl out(k:int64)\nout(k):-left(k),right(k,\"%s\").\n", literal);
    wirelog_error_t error;
    wirelog_program_t *program = wirelog_parse_string(text, &error);
    wl_plan_t *plan = NULL;
    wl_session_t *session = NULL;
    bool ok = program && !wl_plan_from_program(program, &plan);
    if (!ok) goto done;
    unsigned joins = 0;
    for (uint32_t s = 0; s < plan->stratum_count; s++) {
        const wl_plan_stratum_t *st = &plan->strata[s];
        for (uint32_t r = 0; r < st->relation_count; r++) {
            const wl_plan_relation_t *rel = &st->relations[r];
            for (uint32_t o = 0; o < rel->op_count; o++) {
                const wl_plan_op_t *op = &rel->ops[o];
                if (op->op == WL_PLAN_OP_JOIN && !strcmp(op->right_relation,
                    "right")
                    && op->right_filter_expr.size >= sizeof(literal)) ++joins;
            }
        }
    }
    if (!(ok = joins == 1 && !wl_session_create(wl_backend_columnar(), plan, 1,
        &session))) goto done;
    wl_col_session_t *s = COL_SESSION(session);
    int64_t match = wl_intern_put(s->intern, literal);
    int64_t other = wl_intern_put(s->intern, "other");
    int64_t rows[] = {1, match, 2, other, 3, match};
    if (!(ok = match >= 0 && other >= 0 &&
        !wl_session_insert(session, "left", (int64_t[]){1, 2, 3}, 3, 1) &&
        !wl_session_insert(session, "right", rows, 3, 2))) goto done;
    filter_snapshot_t image = {0};
    fail_malloc_hits = 0;
    fail_malloc_bytes = sizeof(literal);
    int rc = wl_session_snapshot(session, capture_filter_snapshot, &image);
    fail_malloc_bytes = 0;
    if (!(ok = rc == ENOMEM && fail_malloc_hits == 1 && !image.count &&
        !s->filt_cache_active_pins)) goto done;
    for (unsigned pass = 0; pass < 2; ++pass) {
        image = (filter_snapshot_t){0};
        if (!(ok = !wl_session_snapshot(session, capture_filter_snapshot,
            &image)
            && image.count == 2 &&
            image.mask == ((1u << 1) | (1u << 3)))) goto done;
    }
    if (!(ok = !wl_session_remove(session, "right", rows, 1, 2))) goto done;
    image = (filter_snapshot_t){0};
    ok = !wl_session_snapshot(session, capture_filter_snapshot, &image) &&
        image.count == 1 && image.mask == (1u << 3);
done:
    if (session) wl_session_destroy(session);
    if (plan) wl_plan_free(plan);
    if (program) wirelog_program_free(program);
    if (ok) PASS(); else FAIL("generated RHS failure or future snapshot");
}
#endif

typedef enum {
    FILTER_MISS, FILTER_REBUILD, FILTER_OWNED_DELTA
} filter_destination_t;

static void
test_join_string_filter_retry(op_fn_t run, filter_destination_t destination)
{
    const char *route = run ==
        wl_columnar_join_op ? "ordinary" : "differential";
    const char *where = destination == FILTER_MISS ? "cache miss" :
        destination == FILTER_REBUILD ? "cache rebuild" : "owned delta";
    char title[96];
    snprintf(title, sizeof(title),
        "%s JOIN retries a refused string predicate on %s",
        route, where);
    TEST(title);
    /* strlen(cat(col1, "!")) == 2. Only "a!" exists before the failure.
     * "a" passes before "b!" needs a new intern entry; "zz" is rejected. */
    uint8_t predicate[] = {
        WL_PLAN_EXPR_VAR_STRING, 4, 0, 'c', 'o', 'l', '1',
        WL_PLAN_EXPR_CONST_STR, 1, 0, '!', WL_PLAN_EXPR_STR_FN_CAT,
        WL_PLAN_EXPR_STR_FN_STRLEN,
        WL_PLAN_EXPR_CONST_INT, 2, 0, 0, 0, 0, 0, 0, 0, WL_PLAN_EXPR_CMP_EQ
    };
    wl_col_session_t *s = make_mock_session();
    wl_intern_t *intern = wl_intern_create();
    wl_columnar_memory_governor_ref_t *ref = right_filter_governor(1u << 20);
    col_rel_t *left = make_left(false);
    eval_stack_t stack;
    eval_stack_init(&stack);
    bool owned = destination == FILTER_OWNED_DELTA;
    bool rebuild = destination == FILTER_REBUILD;
    bool ok = s && ref && intern && left;
    if (!ok) goto done;
    s->intern = intern;
    int64_t a = wl_intern_put(intern, "a"), b = wl_intern_put(intern, "b");
    int64_t zz = wl_intern_put(intern, "zz");
    if (!(ok = a >= 0 && b >= 0 && zz >= 0 && wl_intern_put(intern, "!") >= 0
        && wl_intern_put(intern, "a!") >= 0 &&
        !wl_intern_attach_memory_governor(intern, ref))) goto done;
    const char *columns[] = {"k", "s"};
    wirelog_column_type_t types[] = {WIRELOG_TYPE_INT64, WIRELOG_TYPE_STRING};
    col_rel_t *right = NULL;
    for (unsigned i = 0; i < (owned ? 2u : 1u); ++i) {
        right = make_rel(i ? "$d$right" : "right", 2, columns);
        if (!(ok = right && !session_add_rel(s, right))) {
            col_rel_destroy(right);
            goto done;
        }
        if (!(ok = !col_rel_set_column_types(right, types, 2))) goto done;
    }
    wl_plan_op_t op;
    init_op(&op, WL_PLAN_OP_JOIN);
    op.materialized = true;
    op.right_filter_expr = (wl_plan_expr_buffer_t){predicate,
                                                   sizeof(predicate)};
    op.delta_mode = owned ? WL_DELTA_FORCE_DELTA : WL_DELTA_FORCE_FULL;
    if (!(ok = !col_rel_append_row(right, (int64_t[]){0, a}))) goto done;
    if (rebuild) {
        if (!(ok = !eval_stack_push(&stack, left, false) && !run(&op, &stack, s)
            && stack.top == 1 && stack.items[0].rel->nrows == 1 &&
            s->mat_cache.count == 1 && s->filt_cache_count == 1 &&
            !eval_stack_drain(&stack))) goto done;
    }
    if (!(ok = !col_rel_append_row(right, (int64_t[]){1, b}) &&
        !col_rel_append_row(right, (int64_t[]){2, zz}))) goto done;
    wl_columnar_memory_governor_t *g = wl_columnar_memory_governor_ref_get(ref);
    uint64_t baseline = wl_columnar_memory_reserved(g);
    atomic_store_explicit(&g->usable_bytes, baseline, memory_order_release);
    if (!(ok = !eval_stack_push(&stack, left, false))) goto done;
    int rc = run(&op, &stack, s);
    if (!(ok = rc == ENOMEM && !stack.top && !s->memory_budget_denied &&
        wl_columnar_memory_denials(g) == 1 &&
        wl_columnar_memory_reserved(g) == baseline &&
        wl_intern_get(intern, "b!") < 0 && !s->filt_cache_active_pins &&
        !s->mat_cache.active_pins && s->mat_cache.count == (unsigned)rebuild &&
        s->filt_cache_count == (unsigned)rebuild &&
        (!rebuild || !s->filt_cache[0].filtered))) goto done;

    atomic_store_explicit(&g->usable_bytes, 1u << 20, memory_order_release);
    for (unsigned pass = 0; pass < 2; ++pass) {
        uint64_t hits = s->mat_cache.hits;
        if (!(ok = !eval_stack_push(&stack, left, false) && !run(&op, &stack, s)
            && stack.top == 1 && stack.items[0].owned &&
            s->mat_cache.hits == hits + (!owned && pass == 1) &&
            s->filt_cache_count == (unsigned)!owned &&
            !s->filt_cache_active_pins && !s->mat_cache.active_pins &&
            (!owned || !s->mat_cache.count))) goto done;
        col_rel_t *out = stack.items[0].rel;
        unsigned seen = 0;
        if (!(ok = out->nrows == 2 && out->ncols == 4)) goto done;
        for (unsigned r = 0; r < 2; ++r) {
            int64_t k = col_rel_get(out, r, 0);
            if (!(ok = (k == 0 || k == 1) && col_rel_get(out, r, 1) == 10+k &&
                col_rel_get(out, r, 2) == k && col_rel_get(out, r,
                3) == (k ? b : a)))
                goto done;
            seen |= 1u << (unsigned)k;
        }
        if (!(ok = seen == 3 && !eval_stack_drain(&stack))) goto done;
    }
done:
    (void)eval_stack_drain(&stack);
    col_rel_destroy(left);
    if (s) destroy_mock_session(s);
    wl_intern_free(intern);
    if (ref) {
        ok =
            !wl_columnar_memory_reserved(wl_columnar_memory_governor_ref_get(
                    ref)) && ok;
        wl_columnar_memory_governor_ref_release(ref);
    }
    if (ok) PASS(); else FAIL("string RHS refusal, retry or cache reuse");
}

static bool
exact_join_rows(const col_rel_t *out, bool filtered, bool semi)
{
    if (!out || out->nrows != (filtered || semi ? 4u : 8u)
        || out->ncols != (semi ? 2u : 4u)) return false;
    unsigned seen[4] = { 0 };
    for (uint32_t r = 0; r < out->nrows; r++) {
        int64_t k = col_rel_get(out, r, 0);
        if (k < 0 || k >= 4 || col_rel_get(out, r, 1) != 10 + k) return false;
        if (!semi) {
            int64_t v = col_rel_get(out, r, 3);
            if (col_rel_get(out, r, 2) != k
                || (v != 200 + k && (filtered || v != 100 + k))) return false;
            unsigned bit = v == 200 + k ? 2u : 1u;
            if (seen[k] & bit) return false;
            seen[k] |= bit;
        } else {
            if (seen[k]) return false;
            seen[k] = 1;
        }
    }
    for (unsigned k = 0; k < 4; k++)
        if (seen[k] != (semi ? 1u : filtered ? 2u : 3u)) return false;
    return true;
}

static void
test_terminal_cache_retry(op_fn_t fn, bool hit, bool differential_txn)
{
    TEST("JOIN terminal refusal preserves cache/transaction and retries");
    wl_col_session_t *sess = make_mock_session();
    col_rel_t *left = make_left(false);
    eval_stack_t stack;
    eval_stack_init(&stack);
    wl_columnar_source_access_reader_t reader = { 0 };
    bool held = false, local = true;
    int ok = sess && left && register_right(sess) == 0;
    if (!ok) goto cleanup;
    wl_plan_op_t op;
    init_op(&op, WL_PLAN_OP_JOIN);
    op.delta_mode = WL_DELTA_FORCE_FULL;
    op.materialized = !differential_txn;
    if (differential_txn) op.right_filter_expr.size = 0;
    if (hit) {
        ok = eval_stack_push(&stack, left, false) == 0
            && fn(&op, &stack, sess) == 0;
        if (!ok) goto cleanup;
        (void)eval_stack_drain(&stack);
        ok = sess->mat_cache.count > 0;
        if (!ok) goto cleanup;
    }
    uint32_t old_cache_count = sess->mat_cache.count;
    const col_rel_t *old_cached =
        hit ? sess->mat_cache.entries[0].result : NULL;
    ok = col_rel_source_reader_acquire(left, &reader) == 0;
    if (!ok) goto cleanup;
    held = true;
    ok = eval_stack_push(&stack, left, true) == 0;
    if (!ok) goto cleanup;
    local = false;
    stack.items[0].seg_boundaries = malloc(2 * sizeof(uint32_t));
    ok = stack.items[0].seg_boundaries != NULL;
    if (!ok) goto cleanup;
    uint32_t *segments = stack.items[0].seg_boundaries;
    segments[0] = 0; segments[1] = left->nrows;
    stack.items[0].seg_count = 1;
    uint64_t generation = left->view_generation;
    for (unsigned attempt = 0; attempt < 2 && ok; attempt++) {
        ok = fn(&op, &stack, sess) == EBUSY && stack.top == 1
            && stack.items[0].rel == left && stack.items[0].owned
            && stack.items[0].seg_boundaries == segments
            && stack.items[0].seg_count == 1 &&
            left->view_generation == generation
            && sess->mat_cache.count == old_cache_count;
        if (hit) ok = ok && sess->mat_cache.entries[0].result == old_cached;
        if (differential_txn)
            ok = ok && sess->diff_txn_count == 0 && sess->diff_arr_count == 0;
    }
    if (!ok) goto cleanup;
    ok = col_rel_source_reader_release(&reader) == 0;
    held = false;
    ok = ok && fn(&op, &stack, sess) == 0 && stack.top == 1
        && exact_join_rows(stack.items[0].rel, !differential_txn, false);
    if (differential_txn)
        ok = ok && sess->diff_txn_count == 0 && sess->diff_arr_count == 1;
cleanup:
    if (held) (void)col_rel_source_reader_release(&reader);
    (void)eval_stack_drain(&stack);
    if (local) col_rel_destroy(left);
    if (sess) destroy_mock_session(sess);
    if (ok) PASS(); else FAIL("cache/transaction terminal ownership");
}

static void
test_missing_right_entry(op_fn_t fn, wl_plan_op_type_t type, bool owned)
{
    TEST("missing-right passthrough preserves complete evaluator entry");
    wl_col_session_t *sess = make_mock_session();
    col_rel_t *left = make_left(false);
    eval_stack_t stack;
    eval_stack_init(&stack);
    int ok = sess && left;
    bool transferred = false;
    if (!ok) goto cleanup;
    wl_plan_op_t op;
    init_op(&op, type);
    ok = eval_stack_push_delta(&stack, left, owned, true) == 0;
    if (!ok) goto cleanup;
    transferred = owned;
    stack.items[0].seg_boundaries = malloc(2 * sizeof(uint32_t));
    ok = stack.items[0].seg_boundaries != NULL;
    if (!ok) goto cleanup;
    uint32_t *segments = stack.items[0].seg_boundaries;
    segments[0] = 0; segments[1] = left->nrows;
    stack.items[0].seg_count = 1;
    ok = fn(&op, &stack, sess) == 0 && stack.top == 1
        && stack.items[0].rel == left && stack.items[0].owned == owned
        && stack.items[0].is_delta && stack.items[0].seg_boundaries == segments
        && stack.items[0].seg_count == 1 && segments[1] == left->nrows;
cleanup:
    (void)eval_stack_drain(&stack);
    if (!transferred) col_rel_destroy(left);
    if (sess) destroy_mock_session(sess);
    if (ok) PASS(); else FAIL("passthrough lost metadata");
}

static void
test_managed_right_filter(op_fn_t fn, wl_plan_op_type_t type, bool grow,
    bool exhaust)
{
    TEST("right-filter denial preserves held JOIN input and retries");
    wl_col_session_t *sess = make_mock_session();
    wl_columnar_memory_governor_ref_t *ref = right_filter_governor(
        grow ? (uint64_t)COL_REL_INIT_CAP * 2 * sizeof(int64_t) : 0);
    col_rel_t *left = make_left(false);
    eval_stack_t stack;
    eval_stack_init(&stack);
    wl_columnar_source_access_reader_t reader = { 0 };
    bool held = false, local = true;
    uint32_t *segments = NULL;
    int ok = sess && ref && left && register_right(sess) == 0;
    if (!ok) goto cleanup;
    sess->memory_governor = ref;
    if (grow) {
        const char *names[] = { "right", "$d$right" };
        for (unsigned n = 0; n < 2 && ok; n++) {
            col_rel_t *r = session_find_rel(sess, names[n]);
            for (uint32_t i = 0; i < COL_REL_INIT_CAP + 1 && ok; i++) {
                int64_t row[] = { 100 + i, 200 + i };
                ok = col_rel_append_row(r, row) == 0;
            }
        }
        if (!ok) goto cleanup;
    }
    if (exhaust) {
        while (sess->delta_pool->slot_used < sess->delta_pool->slot_cap) {
            col_rel_t *filler = col_rel_pool_new_like(sess->delta_pool,
                    "fill", left);
            ok = filler && filler->pool_owned;
            col_rel_destroy(filler);
            if (!ok) goto cleanup;
        }
    }
    wl_plan_op_t op;

    init_op(&op, type);
    ok = eval_stack_push(&stack, left, false) == 0;
    if (!ok) goto cleanup;
    ok = fn(&op, &stack, sess) == ENOSPC && stack.top == 0
        && sess->memory_budget_denied;
    if (!ok) goto cleanup;
    ok = col_rel_source_reader_acquire(left, &reader) == 0;
    if (!ok) goto cleanup;
    held = true;
    for (uint32_t i = 0; i < COL_STACK_MAX - 1; i++) {
        ok = eval_stack_push(&stack, session_find_rel(sess, "right"),
                false) == 0;
        if (!ok) goto cleanup;
    }
    ok = eval_stack_push(&stack, left, true) == 0;
    if (!ok) goto cleanup;
    local = false;
    stack.items[COL_STACK_MAX - 1].seg_boundaries = malloc(2 *
            sizeof(uint32_t));
    ok = stack.items[COL_STACK_MAX - 1].seg_boundaries != NULL;
    if (!ok) goto cleanup;
    segments = stack.items[COL_STACK_MAX - 1].seg_boundaries;
    segments[0] = 0; segments[1] = left->nrows;
    stack.items[COL_STACK_MAX - 1].seg_count = 1;
    for (unsigned i = 0; i < 2 && ok; i++)
        ok = fn(&op, &stack, sess) == EBUSY && stack.top == COL_STACK_MAX
            && stack.items[COL_STACK_MAX - 1].rel == left &&
            stack.items[COL_STACK_MAX - 1].owned
            && stack.items[COL_STACK_MAX - 1].seg_boundaries == segments
            && wl_columnar_memory_reserved(wl_columnar_memory_governor_ref_get(
                    ref)) == 0;
    if (!ok) goto cleanup;
    /* With allocation allowed, refuse terminal cleanup after computing the
    * output. No result may replace the held entry or lose its metadata. */
    atomic_store_explicit(&wl_columnar_memory_governor_ref_get(
            ref)->usable_bytes,
        1u << 20, memory_order_release);
    for (unsigned i = 0; i < 2 && ok; i++)
        ok = fn(&op, &stack, sess) == EBUSY && stack.top == COL_STACK_MAX
            && stack.items[COL_STACK_MAX - 1].rel == left
            && stack.items[COL_STACK_MAX - 1].owned
            && stack.items[COL_STACK_MAX - 1].seg_boundaries == segments
            && stack.items[COL_STACK_MAX - 1].seg_count == 1;
    if (!ok) goto cleanup;
    ok = col_rel_source_reader_release(&reader) == 0;

    held = false;
    atomic_store_explicit(&wl_columnar_memory_governor_ref_get(
            ref)->usable_bytes,
        1u << 20, memory_order_release);
    ok = ok && fn(&op, &stack, sess) == 0 && stack.top == COL_STACK_MAX
        && (type == WL_PLAN_OP_ANTIJOIN
            ? stack.items[COL_STACK_MAX - 1].rel->nrows == 0
            : exact_join_rows(stack.items[COL_STACK_MAX - 1].rel, true,
        type == WL_PLAN_OP_SEMIJOIN));
cleanup:
    if (held) (void)col_rel_source_reader_release(&reader);
    (void)eval_stack_drain(&stack);
    if (local) col_rel_destroy(left);
    if (sess) {
        sess->memory_governor = NULL; destroy_mock_session(sess);
    }
    if (ref) {
        ok = ok &&
            wl_columnar_memory_reserved(wl_columnar_memory_governor_ref_get(
                    ref)) == 0;
        wl_columnar_memory_governor_ref_release(ref);
    }
    if (ok) PASS(); else FAIL("governed JOIN refusal/retry");
}

static void
test_managed_filter_cache(void)
{
    TEST("right-filter cache governor identity and pinned fallback");
    wl_col_session_t *sess = make_mock_session();
    wl_columnar_memory_governor_ref_t *a = right_filter_governor(1u << 20);
    wl_columnar_memory_governor_ref_t *b = right_filter_governor(1u << 20);
    col_filt_cache_pin_t pin = { 0 }, second = { 0 };
    col_rel_t *fallback = NULL;
    int ok = sess && a && b && register_right(sess) == 0;
    if (!ok) goto cleanup;
    col_rel_t *right = session_find_rel(sess, "right");
    wl_plan_expr_buffer_t expr = { filter_bytes, sizeof(filter_bytes) };
    ok = col_rel_attach_memory_governor(right, b) == 0;
    sess->memory_governor = a;
    col_rel_t *cached = wl_columnar_filter_apply_right_filter_cached_pin(
        sess, &expr, "right", right, &pin);
    ok = ok && cached && cached->memory_governor == a && cached->nrows == 4;
    if (!ok) goto cleanup;
    ok = wl_columnar_filter_apply_right_filter_cached_pin(sess, &expr,
            "right", right, &second) == cached;
    col_filt_cache_pin_release(&second);
    sess->memory_governor = NULL; /* source fallback changes effective governor */
    ok = ok && !wl_columnar_filter_apply_right_filter_cached_pin(sess, &expr,
            "right", right, &second) && pin.active && cached->nrows == 4;
    fallback = wl_columnar_filter_apply_right_filter_governed(&expr, right,
            sess->delta_pool, sess->intern, b);
    ok = ok && fallback && fallback->memory_governor == b &&
        fallback->nrows == 4;
    col_rel_destroy(fallback); fallback = NULL;
    col_filt_cache_pin_release(&pin);
    atomic_store_explicit(&wl_columnar_memory_governor_ref_get(b)->usable_bytes,
        0, memory_order_release);
    ok = ok && !wl_columnar_filter_apply_right_filter_cached_pin(sess, &expr,
            "right", right, &second) && !second.active;
    atomic_store_explicit(&wl_columnar_memory_governor_ref_get(b)->usable_bytes,
        1u << 20, memory_order_release);
    cached = wl_columnar_filter_apply_right_filter_cached_pin(sess, &expr,
            "right", right, &second);
    ok = ok && cached && cached->memory_governor == b && cached->nrows == 4;
cleanup:
    col_filt_cache_pin_release(&second);
    col_filt_cache_pin_release(&pin);
    col_rel_destroy(fallback);
    if (sess) {
        for (uint32_t i = 0; i < sess->filt_cache_count; i++) {
            col_rel_destroy(sess->filt_cache[i].filtered);
            free(sess->filt_cache[i].rel_name);
            free(sess->filt_cache[i].filter_data);
            if (sess->filt_cache[i].metadata_reservation) {
                (void)wl_columnar_memory_rollback(
                    sess->filt_cache[i].metadata_reservation);
                free(sess->filt_cache[i].metadata_reservation);
            }
        }
        free(sess->filt_cache);
        if (sess->filt_cache_array_reservation) {
            (void)wl_columnar_memory_rollback(
                sess->filt_cache_array_reservation);
            free(sess->filt_cache_array_reservation);
            sess->filt_cache_array_reservation = NULL;
        }
        sess->filt_cache = NULL; sess->filt_cache_count = 0;
        sess->memory_governor = NULL;
        destroy_mock_session(sess);
    }
    if (a) {
        ok = ok &&
            wl_columnar_memory_reserved(wl_columnar_memory_governor_ref_get(
                    a)) == 0;
        wl_columnar_memory_governor_ref_release(a);
    }
    if (b) {
        ok = ok &&
            wl_columnar_memory_reserved(wl_columnar_memory_governor_ref_get(
                    b)) == 0;
        wl_columnar_memory_governor_ref_release(b);
    }
    if (ok) PASS(); else FAIL("cache governor admission contract");
}

static void
test_filter_cache_admission_and_growth(void)
{
    TEST("right-filter admission refusal and pinned cache growth retry");
    wl_col_session_t *sess = make_mock_session();
    wl_columnar_memory_governor_ref_t *ref = right_filter_governor(1u);
    col_filt_cache_pin_t pin = { 0 }, held = { 0 };
    wl_plan_expr_buffer_t expr = { filter_bytes, sizeof(filter_bytes) };
    col_rel_t *right = NULL;
    col_rel_t *out = NULL;
    bool ok = sess && ref && register_right(sess) == 0;
    if (!ok)
        goto cleanup;
    sess->memory_governor = ref;
    right = session_find_rel(sess, "right");
    int uncached_rc = wl_columnar_filter_apply_right_filter_governed_checked(
        &expr, right, sess->delta_pool, sess->intern, ref, sess, &out);
    ok = uncached_rc == ENOSPC && !out && sess->memory_budget_denied
        && wl_columnar_memory_reserved(
        wl_columnar_memory_governor_ref_get(ref)) == 0;
    atomic_store_explicit(&wl_columnar_memory_governor_ref_get(ref)
        ->usable_bytes, 1u << 20, memory_order_release);
    uncached_rc = wl_columnar_filter_apply_right_filter_governed_checked(
        &expr, right, sess->delta_pool, sess->intern, ref, sess, &out);
    ok = ok && uncached_rc == 0 && out && out->nrows == 4;
    col_rel_destroy(out);
    out = NULL;
    if (!ok)
        goto cleanup;
    atomic_store_explicit(&wl_columnar_memory_governor_ref_get(ref)
        ->usable_bytes, 1u, memory_order_release);
    bool cache_unavailable = false;
    int cache_rc = wl_columnar_filter_apply_right_filter_cached_pin_checked(
        sess, &expr, "admission", right, &pin, &out,
        &cache_unavailable);
    ok = cache_rc == ENOSPC && !cache_unavailable && !out && !pin.active
        && sess->memory_budget_denied && sess->filt_cache_count == 0
        && sess->filt_cache_active_pins == 0
        && wl_columnar_memory_reserved(
        wl_columnar_memory_governor_ref_get(ref)) == 0;
    col_filt_cache_pin_release(&pin);
    atomic_store_explicit(&wl_columnar_memory_governor_ref_get(
            ref)->usable_bytes,
        1u << 20, memory_order_release);
    out = wl_columnar_filter_apply_right_filter_cached_pin(sess, &expr,
            "admission", right, &pin);
    ok = ok && out && out->nrows == 4 && pin.active;
    col_filt_cache_pin_release(&pin);

    /* Fill the cache to its initial capacity, then hold a lease while a
     * distinct miss would need to realloc the entry array. */
    for (unsigned i = 0; ok && i < 3; i++) {
        char name[32];
        snprintf(name, sizeof(name), "growth-%u", i);
        out = wl_columnar_filter_apply_right_filter_cached_pin(sess, &expr,
                name, right, &pin);
        ok = out && out->nrows == 4 && pin.active;
        col_filt_cache_pin_release(&pin);
    }
    ok = ok && sess->filt_cache_count == sess->filt_cache_cap
        && sess->filt_cache_cap == 4;
    out = wl_columnar_filter_apply_right_filter_cached_pin(sess, &expr,
            "growth-0", right, &held);
    uint32_t count_before = sess->filt_cache_count;
    uint32_t cap_before = sess->filt_cache_cap;
    ok = ok && out && held.active && sess->filt_cache_active_pins == 1;
    col_filt_cache_pin_t blocked = { 0 };
    cache_unavailable = false;
    cache_rc = wl_columnar_filter_apply_right_filter_cached_pin_checked(sess,
            &expr, "growth-new", right, &blocked, &out,
            &cache_unavailable);
    ok = ok && cache_rc == 0 && cache_unavailable && !out && !blocked.active
        && sess->filt_cache_count == count_before
        && sess->filt_cache_cap == cap_before
        && sess->filt_cache_active_pins == 1;
    col_filt_cache_pin_release(&blocked);
    col_filt_cache_pin_release(&held);
    out = wl_columnar_filter_apply_right_filter_cached_pin(sess, &expr,
            "growth-new", right, &pin);
    ok = ok && out && out->nrows == 4 && pin.active
        && sess->filt_cache_count == count_before + 1
        && sess->filt_cache_cap > cap_before;
    col_filt_cache_pin_release(&pin);
cleanup:
    col_filt_cache_pin_release(&pin);
    col_filt_cache_pin_release(&held);
    if (sess) {
        sess->memory_governor = NULL;
        destroy_mock_session(sess);
    }
    if (ref) {
        ok = ok && wl_columnar_memory_reserved(
            wl_columnar_memory_governor_ref_get(ref)) == 0;
        wl_columnar_memory_governor_ref_release(ref);
    }
    if (ok) PASS(); else FAIL("admission or pinned cache growth contract");
}

static void
test_join_cached_filter_admission(void)
{
    TEST("JOIN propagates cached filter denial and retries session");
    wl_col_session_t *sess = make_mock_session();
    wl_columnar_memory_governor_ref_t *ref = right_filter_governor(1u);
    col_rel_t *left = make_left(false);
    eval_stack_t stack;
    eval_stack_init(&stack);
    bool local = true;
    int ok = sess && ref && left && register_right(sess) == 0;
    if (!ok)
        goto cleanup;
    sess->memory_governor = ref;
    wl_plan_op_t op;
    init_op(&op, WL_PLAN_OP_JOIN);
    op.delta_mode = WL_DELTA_FORCE_FULL;
    op.materialized = false;
    ok = eval_stack_push(&stack, left, true) == 0;
    if (!ok)
        goto cleanup;
    local = false;
    int rc = wl_columnar_join_op(&op, &stack, sess);
    ok = rc == ENOSPC && stack.top == 0 && sess->memory_budget_denied
        && sess->filt_cache_count == 0
        && wl_columnar_memory_reserved(
        wl_columnar_memory_governor_ref_get(ref)) == 0;
    if (!ok)
        goto cleanup;

    atomic_store_explicit(&wl_columnar_memory_governor_ref_get(ref)
        ->usable_bytes, 1u << 20, memory_order_release);
    left = make_left(false);
    ok = left && eval_stack_push(&stack, left, true) == 0;
    if (!ok)
        goto cleanup;
    local = false;
    ok = wl_columnar_join_op(&op, &stack, sess) == 0 && stack.top == 1
        && exact_join_rows(stack.items[0].rel, true, false)
        && sess->filt_cache_count == 1;
cleanup:
    (void)eval_stack_drain(&stack);
    if (local)
        col_rel_destroy(left);
    if (sess) {
        sess->memory_governor = NULL;
        destroy_mock_session(sess);
    }
    if (ref) {
        ok = ok && wl_columnar_memory_reserved(
            wl_columnar_memory_governor_ref_get(ref)) == 0;
        wl_columnar_memory_governor_ref_release(ref);
    }
    if (ok) PASS(); else FAIL("cached filter denial/retry contract");
}

static void
test_join_filter_cache_unavailable_fallback(void)
{
    TEST("JOIN falls back only for leased stale filter cache");
    wl_col_session_t *sess = make_mock_session();
    wl_columnar_memory_governor_ref_t *ref = right_filter_governor(1u << 20);
    col_rel_t *left = make_left(false);
    eval_stack_t stack;
    eval_stack_init(&stack);
    col_filt_cache_pin_t held = { 0 };
    bool local = true;
    int ok = sess && ref && left && register_right(sess) == 0;
    if (!ok)
        goto cleanup;
    sess->memory_governor = ref;
    col_rel_t *right = session_find_rel(sess, "right");
    wl_plan_expr_buffer_t expr = { filter_bytes, sizeof(filter_bytes) };
    col_rel_t *cached = wl_columnar_filter_apply_right_filter_cached_pin(
        sess, &expr, "right", right, &held);
    ok = cached && held.active && !sess->memory_budget_denied;
    if (!ok)
        goto cleanup;
    int64_t extra[] = { 4, 204 };
    ok = col_rel_append_row(right, extra) == 0;
    if (!ok)
        goto cleanup;
    wl_plan_op_t op;
    init_op(&op, WL_PLAN_OP_JOIN);
    op.delta_mode = WL_DELTA_FORCE_FULL;
    op.materialized = false;
    ok = eval_stack_push(&stack, left, true) == 0;
    if (!ok)
        goto cleanup;
    local = false;
    ok = wl_columnar_join_op(&op, &stack, sess) == 0 && stack.top == 1
        && exact_join_rows(stack.items[0].rel, true, false)
        && !sess->memory_budget_denied && sess->filt_cache_count == 1
        && sess->filt_cache[0].evict_deferred;
cleanup:
    col_filt_cache_pin_release(&held);
    (void)eval_stack_drain(&stack);
    if (local)
        col_rel_destroy(left);
    if (sess) {
        sess->memory_governor = NULL;
        destroy_mock_session(sess);
    }
    if (ref) {
        ok = ok && wl_columnar_memory_reserved(
            wl_columnar_memory_governor_ref_get(ref)) == 0;
        wl_columnar_memory_governor_ref_release(ref);
    }
    if (ok) PASS(); else FAIL("filter cache fallback contract");
}

static bool consume_filtered_future(wl_col_session_t *session, unsigned mask,
    bool changed_three) {
    col_rel_t *left = make_left(false); eval_stack_t stack;
    eval_stack_init(&stack);
    bool transferred = false, ok = false;
    if (!left || col_rel_append_row(left, (int64_t[]){4, 14}))goto done;
    wl_plan_op_t op; init_op(&op, WL_PLAN_OP_JOIN);
    op.delta_mode = WL_DELTA_FORCE_FULL; op.materialized = false;
    if (eval_stack_push(&stack, left, true))goto done; transferred = true;
    if (wl_columnar_join_op(&op, &stack,
        session) || stack.top != 1 || !stack.items[0].owned) goto done;
    const col_rel_t *out = stack.items[0].rel;
    unsigned expected = 0;
    for (unsigned i = 0; i < 5; ++i) expected += (mask>>i)&1u;
    if (!out || out->nrows != expected || out->ncols != 4)goto done;
    unsigned seen = 0;
    for (uint32_t r = 0; r < out->nrows; ++r) {
        int64_t key = col_rel_get(out, r, 0);
        if (key < 0 || key > 4)goto done;
        unsigned bit = 1u<<(unsigned)key;
        if (!(mask&bit) || (seen&bit) || col_rel_get(out, r, 1) != 10+key ||
            col_rel_get(out, r, 2) != key || col_rel_get(out, r,
            3) != (key == 3 && changed_three?303:200+key)) goto done;
        seen |= bit;
    }
    ok = seen == mask;
done:
    (void)eval_stack_drain(&stack);
    if (!transferred) col_rel_destroy(left); return ok;
}
static void test_join_filter_cache_deferred_cycle(void) {
    TEST(
        "ordinary filtered two-pin hide, same-count fallback and future cache reuse");
    wl_col_session_t *session = make_mock_session();
    wl_columnar_memory_governor_ref_t *ref = right_filter_governor(1u<<20);
    col_filt_cache_pin_t first = {0}, second = {0}, blocked = {0};
    bool ok = session && ref && register_right(session) == 0;
    if (!ok) goto cleanup;
    session->memory_governor = ref;
    session->base.backend = wl_backend_columnar();
    col_rel_t *right = session_find_rel(session, "right");
    wl_plan_expr_buffer_t expression = {filter_bytes, sizeof(filter_bytes)};
    col_rel_t *cached =
        wl_columnar_filter_apply_right_filter_cached_pin(session, &expression,
            "right", right, &first);
    col_rel_t *same = wl_columnar_filter_apply_right_filter_cached_pin(session,
            &expression, "right", right, &second);
    if (!(ok = cached && same == cached && first.active && second.active &&
        first.entry == second.entry &&
        first.entry->pin_count == 2 && session->filt_cache_active_pins == 2 &&
        cached->nrows == 4)) goto cleanup;
    col_filt_cache_entry_t *entry = first.entry;
    col_relation_snapshot_t old_source = wl_columnar_relation_snapshot(right),
        old_filtered = wl_columnar_relation_snapshot(cached);
    const wl_compute_backend_t *backend = wl_backend_columnar();
    if (!(ok = backend->session_remove(&session->base, "right",
        (int64_t[]){3, 203}, 1, 2) == 0 &&
        backend->session_insert(&session->base, "right", (int64_t[]){4, 204}, 1,
        2) == 0 &&
        right->nrows == 8 && !wl_columnar_relation_snapshot_equal(old_source,
        wl_columnar_relation_snapshot(right)) &&
        session->filt_cache_count == 1 && entry == session->filt_cache &&
        entry->evict_deferred &&
        entry->pin_count == 2 && entry->filtered == cached &&
        cached->nrows == 4 &&
        wl_columnar_relation_snapshot_equal(old_filtered,
        wl_columnar_relation_snapshot(cached)))) goto cleanup;
    bool unavailable = false; col_rel_t *hidden = NULL;
    int rc = wl_columnar_filter_apply_right_filter_cached_pin_checked(session,
            &expression, "right", right, &blocked, &hidden, &unavailable);
    if (!(ok = !rc && unavailable && !hidden && !blocked.active &&
        !session->memory_budget_denied &&
        consume_filtered_future(session, 23,
        false) && entry->filtered == cached && entry->pin_count == 2 &&
        entry->evict_deferred && session->filt_cache_count == 1 &&
        !session->filt_arr_count)) goto cleanup;
    /* The held relation still has original keys0..3, never the replacement4. */
    unsigned stale = 0;
    for (uint32_t row = 0; row < cached->nrows; ++row) {
        int64_t key = col_rel_get(cached, row, 0);
        if (key < 0 || key > 3 || col_rel_get(cached, row, 1) != 200+key) {
            ok = false; goto cleanup;
        }
        stale |= 1u<<(unsigned)key;
    }
    if (!(ok = stale == 15))goto cleanup;
    col_filt_cache_pin_release(&first);
    if (!(ok = entry->pin_count == 1 && session->filt_cache_active_pins == 1 &&
        second.active &&
        second.rel == cached && entry->filtered == cached &&
        entry->evict_deferred &&
        wl_columnar_relation_snapshot_equal(old_filtered,
        wl_columnar_relation_snapshot(cached)) &&
        consume_filtered_future(session, 23, false)))goto cleanup;
    col_filt_cache_pin_release(&second);
    if (!(ok = !entry->pin_count && !session->filt_cache_active_pins &&
        !entry->filtered && !entry->evict_deferred &&
        !entry->source_nrows && !entry->source_snapshot.relation_identity &&
        !entry->source_snapshot.view_generation &&
        !entry->source_snapshot.storage_generation && entry->rel_name &&
        entry->filter_data &&
        consume_filtered_future(session, 23,
        false) && session->filt_cache_count == 1 &&
        session->filt_arr_count == 1 &&
        entry->filtered && entry->filtered->nrows == 4 &&
        entry->source_nrows == 8 &&
        wl_columnar_relation_snapshot_equal(entry->source_snapshot,
        wl_columnar_relation_snapshot(right)))) goto cleanup;
    col_rel_t *current = entry->filtered;
    col_filt_arr_entry_t *arr = &session->filt_arr_entries[0];
    uint64_t *heads = arr->arr.ht_head; uint32_t *next = arr->arr.ht_next;
    uint32_t generation = arr->arr.generation;
    col_relation_snapshot_t filtered_snapshot =
        wl_columnar_relation_snapshot(current);
    if (!(ok = arr->arr.indexed_rows == 4 && consume_filtered_future(session,
        23, false) && entry->filtered == current &&
        arr->arr.ht_head == heads && arr->arr.ht_next == next &&
        arr->arr.generation == generation &&
        wl_columnar_relation_snapshot_equal(filtered_snapshot,
        wl_columnar_relation_snapshot(current)) &&
        wl_columnar_relation_snapshot_equal(arr->source_snapshot,
        filtered_snapshot))) goto cleanup;
    if (!(ok = backend->session_insert(&session->base, "right",
        (int64_t[]){3, 303}, 1, 2) == 0 &&
        right->nrows == 9 && consume_filtered_future(session, 31, true) &&
        !session->filt_cache_active_pins && !session->memory_budget_denied &&
        !wl_columnar_memory_denials(wl_columnar_memory_governor_ref_get(
            ref)))) goto cleanup;
cleanup:
    col_filt_cache_pin_release(&blocked); col_filt_cache_pin_release(&second);
    col_filt_cache_pin_release(&first);
    if (session) {
        session->memory_governor = NULL; destroy_mock_session(session);
    }
    if (ref) {
        ok = ok &&
            !wl_columnar_memory_reserved(wl_columnar_memory_governor_ref_get(
                    ref)); wl_columnar_memory_governor_ref_release(ref);
    }
    if (ok) PASS(); else FAIL("filtered consuming deferred cycle contract");
}

int
main(void)
{
    test_terminal_cache_retry(wl_columnar_join_op, false, false);
    test_terminal_cache_retry(wl_columnar_join_op, true, false);
    test_terminal_cache_retry(wl_columnar_join_diff_op, false, false);
    test_terminal_cache_retry(wl_columnar_join_diff_op, true, false);
    test_terminal_cache_retry(wl_columnar_join_diff_op, false, true);
    for (unsigned owned = 0; owned < 2; owned++) {
        test_missing_right_entry(wl_columnar_antijoin_op, WL_PLAN_OP_ANTIJOIN,
            owned != 0);
        test_missing_right_entry(wl_columnar_semijoin_op, WL_PLAN_OP_SEMIJOIN,
            owned != 0);
    }
    for (unsigned dest = FILTER_MISS; dest <= FILTER_OWNED_DELTA; ++dest) {
        test_join_string_filter_retry(wl_columnar_join_op,
            (filter_destination_t)dest);
        test_join_string_filter_retry(wl_columnar_join_diff_op,
            (filter_destination_t)dest);
    }
#ifdef WL_TEST_ALLOC_WRAP
    test_generated_string_filter_retry();
#endif
    test_wide_filter_compile_denial();
    test_managed_filter_cache();
    test_filter_cache_admission_and_growth();
    test_join_cached_filter_admission();
    test_join_filter_cache_unavailable_fallback();
    test_join_filter_cache_deferred_cycle();
    for (unsigned grow = 0; grow < 2; grow++)
        for (unsigned exhaust = 0; exhaust < 2; exhaust++)
            test_managed_right_filter(wl_columnar_join_op, WL_PLAN_OP_JOIN,
                grow != 0, exhaust != 0);
    for (unsigned grow = 0; grow < 2; grow++)
        for (unsigned exhaust = 0; exhaust < 2; exhaust++)
            test_managed_right_filter(wl_columnar_join_diff_op, WL_PLAN_OP_JOIN,
                grow != 0, exhaust != 0);
    for (unsigned grow = 0; grow < 2; grow++)
        for (unsigned exhaust = 0; exhaust < 2; exhaust++)
            test_managed_right_filter(wl_columnar_antijoin_op,
                WL_PLAN_OP_ANTIJOIN, grow != 0, exhaust != 0);
    for (unsigned grow = 0; grow < 2; grow++)
        for (unsigned exhaust = 0; exhaust < 2; exhaust++)
            test_managed_right_filter(wl_columnar_semijoin_op,
                WL_PLAN_OP_SEMIJOIN, grow != 0, exhaust != 0);
    printf("Join right-filter cleanup tests (Issue #1505)\n");

    test_success_path_uses_owned_filter();
    test_probe_error_releases_filter();
    test_right_filter_preserves_timestamps();
#ifdef WL_TEST_JOIN_TIMESTAMP_HOOK
    test_semijoin_timestamp_exact_resize();
#endif
    test_ledger_pressure_full_result(
        "join: ledger pressure preserves rows and filter cleanup",
        wl_columnar_join_op, WL_PLAN_OP_JOIN);
    test_ledger_pressure_full_result(
        "join(diff): ledger pressure preserves rows and filter cleanup",
        wl_columnar_join_diff_op, WL_PLAN_OP_JOIN);
    test_ledger_pressure_full_result(
        "semijoin: ledger pressure preserves rows and filter cleanup",
        wl_columnar_semijoin_op, WL_PLAN_OP_SEMIJOIN);
    test_key_type_exit("join: key-type exit releases the filter (control)",
        wl_columnar_join_op, WL_PLAN_OP_JOIN);
    test_key_type_exit("join(diff): key-type exit releases the filter",
        wl_columnar_join_diff_op, WL_PLAN_OP_JOIN);
    test_key_type_exit("semijoin: key-type exit releases the filter",
        wl_columnar_semijoin_op, WL_PLAN_OP_SEMIJOIN);

    printf("\nPassed: %d/%d\n", tests_passed, tests_run);
    printf("Failed: %d/%d\n", tests_failed, tests_run);
    return tests_failed > 0 ? 1 : 0;
}
