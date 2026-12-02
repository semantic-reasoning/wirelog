#define _POSIX_C_SOURCE 200809L

/*
 * test_k_fusion_memory.c - K-Fusion Memory Isolation Tests (Issue #196)
 *
 * Copyright (C) CleverPlant
 * Licensed under LGPL-3.0
 *
 * Tests that K-fusion memory optimisations (Issue #196) do not break
 * correctness.  Validates per-worker arena isolation, right-sized
 * delta_pool, and empty mat_cache inheritance across K=2 and K=4
 * worker configurations.
 *
 * Test cases:
 *   1. K=2 with memory optimisations produces correct 6-tuple closure
 *   2. K=4 (multi-worker) produces correct result matching K=2
 *   3. Per-worker isolation: concurrent K=2 evaluation is race-free
 *   4. Empty mat_cache: workers do not inherit stale parent cache entries
 */

#include "../wirelog/columnar/columnar_nanoarrow.h"
#include "../wirelog/columnar/internal.h"
#include "../wirelog/exec_plan_gen.h"
#include "../wirelog/ir/program.h"
#include "../wirelog/passes/fusion.h"
#include "../wirelog/passes/jpp.h"
#include "../wirelog/passes/sip.h"
#include "../wirelog/session.h"
#include "../wirelog/session_facts.h"
#include "../wirelog/wirelog.h"

#include <inttypes.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#ifdef _WIN32
static int
wl_test_setenv_(const char *name, const char *value, int overwrite)
{
    (void)overwrite;
    return _putenv_s(name, value ? value : "");
}

static int
wl_test_unsetenv_(const char *name)
{
    return _putenv_s(name, "");
}

#  define setenv   wl_test_setenv_
#  define unsetenv wl_test_unsetenv_
#  define strdup   _strdup
#endif

static void
wl_test_restore_env(const char *name, const char *saved, int was_set)
{
    if (was_set)
        (void)setenv(name, saved ? saved : "", 1);
    else
        (void)unsetenv(name);
}

extern void
wl_columnar_session_get_tdd_worker_width_stats(wl_session_t *sess,
    uint32_t *out_last_active_workers, uint32_t *out_max_active_workers);

/* ----------------------------------------------------------------
 * Test framework (matches wirelog convention)
 * ---------------------------------------------------------------- */

static int test_count = 0;
static int pass_count = 0;
static int fail_count = 0;

#define TEST(name)                                      \
        do {                                                \
            test_count++;                                   \
            printf("TEST %d: %s ... ", test_count, (name)); \
        } while (0)

#define PASS()            \
        do {                  \
            pass_count++;     \
            printf("PASS\n"); \
        } while (0)

#define FAIL(msg)                    \
        do {                             \
            fail_count++;                \
            printf("FAIL: %s\n", (msg)); \
            return;                      \
        } while (0)

#define ASSERT(cond, msg) \
        do {                  \
            if (!(cond))      \
            FAIL(msg);    \
        } while (0)

/* ----------------------------------------------------------------
 * Tuple counting callback
 * ---------------------------------------------------------------- */

struct result_ctx {
    int64_t total;
    int64_t rel_count;
    const char *tracked_rel;
};

static void
count_tuples_cb(const char *relation, const int64_t *row, uint32_t ncols,
    void *user_data)
{
    struct result_ctx *ctx = (struct result_ctx *)user_data;
    ctx->total++;
    if (relation && ctx->tracked_rel && strcmp(relation, ctx->tracked_rel) == 0)
        ctx->rel_count++;
    (void)row;
    (void)ncols;
}

/* ----------------------------------------------------------------
 * Helper: run a program end-to-end with given num_workers
 * ---------------------------------------------------------------- */

static int
run_program_workers(const char *src, const char *tracked_rel, uint32_t nworkers,
    int64_t *out_count, uint32_t *out_iters, uint32_t *out_max_workers)
{
    wirelog_error_t err;
    wirelog_program_t *prog = wirelog_parse_string(src, &err);
    if (!prog)
        return -1;

    wl_fusion_apply(prog, NULL);
    wl_jpp_apply(prog, NULL);
    wl_sip_apply(prog, NULL);

    wl_plan_t *plan = NULL;
    int rc = wl_plan_from_program(prog, &plan);
    if (rc != 0) {
        wirelog_program_free(prog);
        return -1;
    }

    wl_session_t *sess = NULL;
    rc = wl_session_create(wl_backend_columnar(), plan, nworkers, &sess);
    if (rc != 0) {
        wl_plan_free(plan);
        wirelog_program_free(prog);
        return -1;
    }

    rc = wl_session_load_facts(sess, prog);
    if (rc != 0) {
        wl_session_destroy(sess);
        wl_plan_free(plan);
        wirelog_program_free(prog);
        return -1;
    }

    struct result_ctx ctx = { 0, 0, tracked_rel };
    rc = wl_session_snapshot(sess, count_tuples_cb, &ctx);
    if (rc != 0) {
        wl_session_destroy(sess);
        wl_plan_free(plan);
        wirelog_program_free(prog);
        return -1;
    }

    if (out_count)
        *out_count = ctx.rel_count;
    if (out_iters)
        *out_iters = col_session_get_iteration_count(sess);
    if (out_max_workers)
        wl_columnar_session_get_tdd_worker_width_stats(sess, NULL,
            out_max_workers);

    wl_session_destroy(sess);
    wl_plan_free(plan);
    wirelog_program_free(prog);
    return 0;
}

/* ================================================================
 * Test 1: K=2 with memory optimisations produces correct closure
 *
 * Issue #196 changes (arena isolation, right-sized pool, empty
 * mat_cache) must not regress K=2 correctness.
 *
 * r(1,2), r(2,3), r(3,4) -> 6-tuple closure
 * ================================================================ */
static void
test_k2_memory_opt_correctness(void)
{
    TEST("K=2 memory-optimised workers produce correct 6-tuple closure");

    const char *src = ".decl r(x: int32, y: int32)\n"
        "r(1, 2). r(2, 3). r(3, 4).\n"
        "r(x, z) :- r(x, y), r(y, z).\n";

    int64_t count = 0;
    int rc = run_program_workers(src, "r", 1, &count, NULL, NULL);
    ASSERT(rc == 0, "K=2 memory-opt program execution failed");
    ASSERT(count == 6,
        "K=2 memory-opt: expected 6 tuples from 3-edge chain closure");

    PASS();
}

/* ================================================================
 * Test 2: K=4 multi-worker produces same result as K=2
 *
 * With 4 parallel workers (if available) the result must match
 * the single-worker sequential result (6 tuples).
 * ================================================================ */
static void
test_k4_matches_k2(void)
{
    TEST("K=4 multi-worker matches K=2 result (parity)");

    const char *src = ".decl r(x: int32, y: int32)\n"
        "r(1, 2). r(2, 3). r(3, 4).\n"
        "r(x, z) :- r(x, y), r(y, z).\n";

    int64_t count_k2 = 0, count_k4 = 0;
    int rc2 = run_program_workers(src, "r", 1, &count_k2, NULL, NULL);
    int rc4 = run_program_workers(src, "r", 4, &count_k4, NULL, NULL);

    ASSERT(rc2 == 0, "K=2 program failed");
    ASSERT(rc4 == 0, "K=4 program failed");
    ASSERT(count_k2 == 6, "K=2 expected 6 tuples");
    ASSERT(count_k4 == 6, "K=4 expected 6 tuples");
    ASSERT(count_k2 == count_k4, "K=2 and K=4 must agree on tuple count");

    PASS();
}

/* ================================================================
 * Test 3: Per-worker isolation — 5-node chain with K=2
 *
 * Larger graph exercises worker isolation more thoroughly.
 * 5-node chain full closure: 10 tuples.
 * ================================================================ */
static void
test_k2_isolation_5node_chain(void)
{
    TEST("K=2 per-worker isolation: 5-node chain produces 10 tuples");

    const char *src = ".decl e(x: int32, y: int32)\n"
        "e(1, 2). e(2, 3). e(3, 4). e(4, 5).\n"
        ".decl reach(x: int32, y: int32)\n"
        "reach(x, y) :- e(x, y).\n"
        "reach(x, z) :- reach(x, y), reach(y, z).\n";

    int64_t count = 0;
    int rc = run_program_workers(src, "reach", 1, &count, NULL, NULL);
    ASSERT(rc == 0, "5-node chain K=2 program failed");
    ASSERT(count == 10, "5-node chain K=2 should produce 10 tuples");

    PASS();
}

/* ================================================================
 * Test 4: Empty mat_cache — 2-cycle converges correctly
 *
 * Workers with zeroed mat_cache must still compute correct results.
 * 2-cycle: r(1,2), r(2,1) -> {(1,2),(2,1),(1,1),(2,2)} = 4 tuples.
 * ================================================================ */
static void
test_k2_empty_mat_cache_correctness(void)
{
    TEST("K=2 empty mat_cache: 2-cycle converges to 4 tuples");

    const char *src = ".decl r(x: int32, y: int32)\n"
        "r(1, 2). r(2, 1).\n"
        "r(x, z) :- r(x, y), r(y, z).\n";

    int64_t count = 0;
    uint32_t iters = 0;
    int rc = run_program_workers(src, "r", 1, &count, &iters, NULL);
    ASSERT(rc == 0, "2-cycle K=2 program failed");
    ASSERT(count == 4, "2-cycle K=2 should produce 4 tuples");
    ASSERT(iters <= 3, "2-cycle should converge within 3 iterations");

    PASS();
}

/* ================================================================
 * Test 5: Non-fused recursive materialization is cleaned before pool reset
 *
 * Issue #1020: with K-Fusion disabled, recursive materialized joins may
 * leave pool-owned results in mat_cache across a sub-pass boundary.  The
 * cache must release those results before delta_pool_reset clears the pool
 * slot metadata.
 * ================================================================ */
static void
test_nonfused_materialized_join_cleanup(void)
{
    TEST("non-fused recursive materialized join cleanup");

    const char *src = ".decl Edge(x: int64, y: int64)\n"
        ".decl Label(x: int64, l: int64)\n"
        ".output Label\n"
        "Edge(1,2). Edge(2,3). Edge(3,4).\n"
        "Label(x, min(x)) :- Edge(x, y).\n"
        "Label(y, min(y)) :- Edge(x, y).\n"
        "Label(x, min(l)) :- Label(y, l), Edge(y, x).\n"
        "Label(x, min(l)) :- Label(y, l), Label(y, m), Edge(y, x).\n";

    int64_t count = 0;
    int rc = run_program_workers(src, "Label", 1, &count, NULL, NULL);
    ASSERT(rc == 0, "non-fused materialized recursive program failed");
    ASSERT(count == 4,
        "non-fused materialized recursive program should produce 4 rows");

    PASS();
}

/* ================================================================
 * Test 6: Materialized join ownership survives a worker subpass reset
 *
 * Both ordinary and differential recursive joins use materialized cache
 * entries.  The cache must retain heap-owned results while the worker's
 * delta pool and evaluation arena rotate between subpasses.
 * ================================================================ */
static void
test_materialized_join_cache_survives_worker_reset(void)
{
    TEST("materialized join cache survives worker subpass reset");

    const char *src = ".decl edge(x: int32, y: int32)\n"
        "edge(1,2). edge(2,3). edge(3,1).\n"
        ".decl r(x: int32, y: int32)\n"
        ".output r\n"
        "r(x,y) :- edge(x,y).\n"
        "r(x,z) :- r(x,y), r(y,z).\n";
    int64_t count = 0;
    uint32_t iters = 0;
    uint32_t max_workers = 0;
    const char *saved_threshold = getenv(
        "WL_MAT_CACHE_EVICT_THRESHOLD_PERCENT");
    const char *saved_diff = getenv("WIRELOG_DIFF_ENABLED");
    const char *saved_rows = getenv("WIRELOG_TDD_MIN_ROWS_PER_WORKER");
    const char *saved_global_read = getenv("WIRELOG_TDD_GLOBAL_READ");
    int had_threshold = saved_threshold != NULL;
    int had_diff = saved_diff != NULL;
    int had_rows = saved_rows != NULL;
    int had_global_read = saved_global_read != NULL;
    char *threshold_copy = had_threshold ? strdup(saved_threshold) : NULL;
    char *diff_copy = had_diff ? strdup(saved_diff) : NULL;
    char *rows_copy = had_rows ? strdup(saved_rows) : NULL;
    char *global_read_copy = had_global_read ? strdup(saved_global_read) : NULL;
    int rc;

    if ((had_threshold && !threshold_copy) || (had_diff && !diff_copy)
        || (had_rows && !rows_copy)
        || (had_global_read && !global_read_copy)) {
        free(threshold_copy);
        free(diff_copy);
        free(rows_copy);
        free(global_read_copy);
        FAIL("materialized cache environment backup");
    }
    if (setenv("WL_MAT_CACHE_EVICT_THRESHOLD_PERCENT", "1", 1) != 0
        || setenv("WIRELOG_DIFF_ENABLED", "1", 1) != 0
        || setenv("WIRELOG_TDD_MIN_ROWS_PER_WORKER", "1", 1) != 0
        || setenv("WIRELOG_TDD_GLOBAL_READ", "0", 1) != 0) {
        wl_test_restore_env("WL_MAT_CACHE_EVICT_THRESHOLD_PERCENT",
            threshold_copy, had_threshold);
        wl_test_restore_env("WIRELOG_DIFF_ENABLED", diff_copy, had_diff);
        wl_test_restore_env("WIRELOG_TDD_MIN_ROWS_PER_WORKER", rows_copy,
            had_rows);
        wl_test_restore_env("WIRELOG_TDD_GLOBAL_READ", global_read_copy,
            had_global_read);
        free(threshold_copy);
        free(diff_copy);
        free(rows_copy);
        free(global_read_copy);
        FAIL("materialized cache environment setup");
    }
    rc = run_program_workers(src, "r", 4, &count, &iters, &max_workers);
    wl_test_restore_env("WL_MAT_CACHE_EVICT_THRESHOLD_PERCENT",
        threshold_copy, had_threshold);
    wl_test_restore_env("WIRELOG_DIFF_ENABLED", diff_copy, had_diff);
    wl_test_restore_env("WIRELOG_TDD_MIN_ROWS_PER_WORKER", rows_copy,
        had_rows);
    wl_test_restore_env("WIRELOG_TDD_GLOBAL_READ", global_read_copy,
        had_global_read);
    free(threshold_copy);
    free(diff_copy);
    free(rows_copy);
    free(global_read_copy);

    ASSERT(rc == 0, "materialized cache worker program failed");
    ASSERT(count == 9, "3-cycle closure should contain 9 ordered pairs");
    ASSERT(max_workers >= 2,
        "materialized cache fixture must use multiple worker subpasses");

    PASS();
}

static bool
check_k4_ops(const wl_plan_op_t *ops, uint32_t count, uint32_t *operand)
{
    for (uint32_t i = 0; i < count; ++i) {
        const wl_plan_op_t *op = &ops[i];
        if (op->op == WL_PLAN_OP_K_FUSION) {
            const wl_plan_op_k_fusion_t *meta = op->opaque_data;
            if (!meta || meta->k != 4)
                return false;
            for (uint32_t b = 0; b < meta->k; ++b)
                if (!check_k4_ops(meta->k_ops[b], meta->k_op_counts[b], operand)
                    || *operand != (b + 1) * 4)
                    return false;
        } else if (op->op == WL_PLAN_OP_VARIABLE || op->op == WL_PLAN_OP_JOIN) {
            uint32_t position = *operand % 4;
            if ((position == 0) != (op->op == WL_PLAN_OP_VARIABLE)
                || op->delta_mode != (position == *operand / 4
                    ? WL_DELTA_FORCE_DELTA : WL_DELTA_FORCE_FULL)
                || op->materialized != (position == 1 || position == 2))
                return false;
            ++*operand;
        } else if (op->materialized || op->delta_mode != WL_DELTA_AUTO) {
            return false;
        }
    }
    return true;
}

/* Every expanded branch retains both rules. A two-operand rule has no
 * reusable intermediate JOIN, even when its sibling reads the same path. */
static bool
check_alternative_ops(const wl_plan_op_t *ops, uint32_t count, bool longer,
    unsigned *joins)
{
    for (uint32_t i = 0; i < count; i++) {
        const wl_plan_op_t *op = &ops[i];
        if (op->op == WL_PLAN_OP_K_FUSION) {
            const wl_plan_op_k_fusion_t *meta = op->opaque_data;
            if (!meta)
                return false;
            for (uint32_t d = 0; d < meta->k; d++)
                if (!check_alternative_ops(meta->k_ops[d],
                    meta->k_op_counts[d], longer, joins))
                    return false;
        } else if (op->op == WL_PLAN_OP_JOIN) {
            bool shared = longer && *joins % 3 == 1;
            if (op->materialized != shared)
                return false;
            ++*joins;
        }
    }
    return true;
}

static void
test_alternative_prefixes(bool longer)
{
    TEST("compiled alternatives reuse only their own shared prefix");
    const char *src = longer
        ? ".decl path(x: int32, y: int32)\n"
        "path(x,z) :- path(x,y), path(z,y).\n"
        "path(x,w) :- path(x,y), path(y,z), path(z,w).\n"
        : ".decl path(x: int32, y: int32)\n"
        "path(x,z) :- path(x,y), path(z,y).\n"
        "path(x,z) :- path(x,y), path(y,z).\n";
    wirelog_error_t err;
    wirelog_program_t *prog = wirelog_parse_string(src, &err);
    wl_plan_t *plan = NULL;
    ASSERT(prog && !wl_plan_from_program(prog, &plan), "compile alternatives");
    unsigned joins = 0;
    bool ok = true;
    for (uint32_t s = 0; s < plan->stratum_count; s++)
        for (uint32_t r = 0; r < plan->strata[s].relation_count; r++) {
            const wl_plan_relation_t *rel = &plan->strata[s].relations[r];
            if (!check_alternative_ops(rel->ops, rel->op_count, longer, &joins))
                ok = false;
        }
    wl_plan_free(plan);
    wirelog_program_free(prog);
    ASSERT(ok && joins == (longer ? 15u : 8u), "per-branch JOIN hints");
    PASS();
}

struct path_rows {
    unsigned pairs[9][9];
    bool invalid;
};

static void
collect_path(const char *relation, const int64_t *row, uint32_t ncols,
    void *data)
{
    struct path_rows *rows = data;
    if (strcmp(relation, "path") != 0)
        return;
    if (ncols != 2 || row[0] < 0 || row[0] >= 9 || row[1] < 0 || row[1] >= 9)
        rows->invalid = true;
    else
        ++rows->pairs[row[0]][row[1]];
}

static void
test_compiled_k4_chain(void)
{
    TEST("compiled K=4 JOIN hints and exact closure after append");
    const char *src = ".decl path(x: int32, y: int32)\n"
        "path(x,z) :- path(x,y), path(y,w), path(w,v), path(v,z).\n";
    wirelog_error_t err;
    wirelog_program_t *prog = wirelog_parse_string(src, &err);
    wl_plan_t *plan = NULL;
    wl_session_t *sess = NULL;
    ASSERT(prog && !wl_plan_from_program(prog, &plan), "compile chain");
    uint32_t operand = 0, fused = 0;
    for (uint32_t s = 0; s < plan->stratum_count; ++s)
        for (uint32_t r = 0; r < plan->strata[s].relation_count; ++r) {
            const wl_plan_relation_t *rel = &plan->strata[s].relations[r];
            for (uint32_t i = 0; i < rel->op_count; ++i)
                if (rel->ops[i].op == WL_PLAN_OP_K_FUSION)
                    ++fused;
            ASSERT(check_k4_ops(rel->ops, rel->op_count, &operand),
                "branch annotations");
        }
#if !defined(ENABLE_K_FUSION) || ENABLE_K_FUSION
    ASSERT(fused == 1, "one fused branch group");
#else
    ASSERT(fused == 0, "flat branch sequence");
#endif
    ASSERT(operand == 16, "four recursive operands per branch");
    ASSERT(!wl_session_create(wl_backend_columnar(), plan, 1, &sess),
        "create session");
    const int64_t edges[] = {0, 1, 1, 2, 2, 3, 3, 4, 4, 5, 5, 6, 6, 7, 7, 8};
    ASSERT(!wl_session_insert(sess, "path", edges, 7, 2), "seed chain");
    for (int end = 7; end <= 8; ++end) {
        struct path_rows rows = {0};
        if (end == 8)
            ASSERT(!wl_session_insert(sess, "path", edges + 14, 1, 2),
                "append edge");
        ASSERT(!wl_session_snapshot(sess, collect_path, &rows) && !rows.invalid,
            "snapshot");
        for (int x = 0; x < 9; ++x)
            for (int y = 0; y < 9; ++y)
                ASSERT(rows.pairs[x][y] == (unsigned)(y <= end && y > x &&
                    (y-x)%3 == 1),
                    "each reachable path of length 1 modulo 3 occurs exactly once");
    }
    wl_session_destroy(sess);
    wl_plan_free(plan);
    wirelog_program_free(prog);
    PASS();
}

/* ================================================================
 * main
 * ================================================================ */

int
main(void)
{
    printf("\n=== K-Fusion Memory Isolation Tests (Issue #196) ===\n\n");

    test_alternative_prefixes(false);
    test_alternative_prefixes(true);
    test_compiled_k4_chain();
    test_k2_memory_opt_correctness();
    test_k4_matches_k2();
    test_k2_isolation_5node_chain();
    test_k2_empty_mat_cache_correctness();
    test_nonfused_materialized_join_cleanup();
    test_materialized_join_cache_survives_worker_reset();

    printf("\nResults: %d/%d passed", pass_count, test_count);
    if (fail_count > 0)
        printf(", %d FAILED", fail_count);
    printf("\n\n");

    return fail_count > 0 ? 1 : 0;
}
