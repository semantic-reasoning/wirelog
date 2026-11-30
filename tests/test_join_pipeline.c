/* Conservative pipeline preflight for Issue #1475; expression MAPs #1777. */
#include "../wirelog/columnar/internal.h"
#include "../wirelog/columnar/join_batch.h"
#include "../wirelog/columnar/diff_join_batch.h"
#include "../wirelog/columnar/join_pipeline.h"
#include "../wirelog/exec_plan_gen.h"
#include "../wirelog/session.h"
#include "../wirelog/wirelog.h"

#include <errno.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#ifdef _WIN32
static int
wl_test_setenv_(const char *name, const char *value, int overwrite)
{
    (void)overwrite;
    return _putenv_s(name, (value && *value) ? value : "1");
}

static int
wl_test_unsetenv_(const char *name)
{
    return _putenv_s(name, "");
}

#define setenv wl_test_setenv_
#define unsetenv wl_test_unsetenv_
#endif

static int failures;

#define CHECK(condition, message) do { \
            if (!(condition)) { \
                fprintf(stderr, "FAIL: %s\n", (message)); \
                failures++; \
            } \
} while (0)

static wl_col_session_t *
pipeline_session(void)
{
    wl_col_session_t *sess = (wl_col_session_t *)calloc(1, sizeof(*sess));
    if (!sess)
        return NULL;
    sess->frontier_ops = &col_frontier_epoch_ops;
    sess->delta_pool = delta_pool_create(64, sizeof(col_rel_t), 1u << 20);
    wl_mem_ledger_init(&sess->mem_ledger, 0);
    if (!sess->delta_pool) {
        free(sess);
        return NULL;
    }
    sess->join_batch_bytes = 7u * 32u;
    return sess;
}

static void
pipeline_session_destroy(wl_col_session_t *sess)
{
    if (!sess)
        return;
    wl_workqueue_destroy(sess->wq);
    for (uint32_t i = 0; i < sess->nrels; i++) {
        col_rel_destroy(sess->rels[i]);
    }
    free(sess->rels);
    for (uint32_t i = 0; i < sess->arr_count; i++) {
        free(sess->arr_entries[i].rel_name);
        free(sess->arr_entries[i].key_cols);
        arr_free_contents(&sess->arr_entries[i].arr);
    }
    free(sess->arr_entries);
    /* The ordinary JOIN over a $d$ right operand builds a delta
     * arrangement. */
    col_session_free_delta_arrangements(sess);
    session_rel_free_hash(sess);
    delta_pool_destroy(sess->delta_pool);
    free(sess);
}

static col_rel_t *
pipeline_relation(const char *name, const char *const *columns,
    uint32_t ncols, const int64_t *rows, uint32_t nrows)
{
    col_rel_t *rel = col_rel_new_auto(name, ncols);
    if (!rel || col_rel_set_schema(rel, ncols, columns) != 0) {
        col_rel_destroy(rel);
        return NULL;
    }
    for (uint32_t i = 0; i < nrows; i++) {
        if (col_rel_append_row(rel, rows + i * ncols) != 0) {
            col_rel_destroy(rel);
            return NULL;
        }
    }
    return rel;
}

static void
test_projection_pipeline(void)
{
    static const char *const keys[] = { "col0" };
    static const uint32_t project[] = { 0, 2 };
    static uint8_t predicate[] = { WL_PLAN_EXPR_BOOL, 1 };
    wl_plan_op_t ops[] = {
        { .op = WL_PLAN_OP_JOIN, .right_relation = "right",
          .left_keys = keys, .right_keys = keys, .key_count = 1 },
        { .op = WL_PLAN_OP_FILTER,
          .filter_expr = { predicate, sizeof(predicate) } },
        { .op = WL_PLAN_OP_FILTER,
          .filter_expr = { predicate, sizeof(predicate) } },
        { .op = WL_PLAN_OP_MAP, .project_indices = project,
          .project_count = 2 },
        { .op = WL_PLAN_OP_CONSOLIDATE },
    };
    wl_plan_relation_t plan = { .ops = ops,
                                .op_count = sizeof(ops) / sizeof(ops[0]) };
    wl_col_session_t sess;
    uint32_t map_index = UINT32_MAX;

    memset(&sess, 0, sizeof(sess));
    sess.join_batch_bytes = 4096;
    CHECK(wl_columnar_join_pipeline_preflight(&plan, 0, &sess, &map_index)
        == WL_COLUMNAR_JOIN_PIPELINE_ELIGIBLE,
        "JOIN -> FILTER* -> projection MAP is eligible");
    CHECK(map_index == 3, "preflight returns the consuming MAP index");
    /* A worker session that resolves operands by name is no exclusion of
     * its own (#2201). */
    sess.coordinator = &sess;
    map_index = UINT32_MAX;
    CHECK(wl_columnar_join_pipeline_preflight(&plan, 0, &sess, &map_index)
        == WL_COLUMNAR_JOIN_PIPELINE_ELIGIBLE && map_index == 3,
        "worker session without input slots is eligible");
    sess.coordinator = NULL;
}

static void
test_conservative_exclusions(void)
{
    static const char *const keys[] = { "col0" };
    static const uint32_t project[] = { 0 };
    /* A string literal consults the session intern table, so this MAP
     * stays excluded even though numeric expression MAPs are admitted. */
    static uint8_t expr_data[] = { WL_PLAN_EXPR_CONST_STR, 1, 0, 's' };
    static uint8_t extension_filter[] = {
        WL_PLAN_EXPR_EXTENSION_CALL, 1, 0, 'f', 0, 0, 0, 0
    };
    static uint8_t predicate[] = { WL_PLAN_EXPR_BOOL, 1 };
    static uint8_t valid_cmp[] = {
        WL_PLAN_EXPR_VAR, 1, 0, 'x',
        WL_PLAN_EXPR_CONST_INT, 1, 0, 0, 0, 0, 0, 0, 0,
        WL_PLAN_EXPR_CMP_EQ,
    };
    static uint8_t truncated_var[] = { WL_PLAN_EXPR_VAR, 2, 0, 'x' };
    static uint8_t underflow[] = { WL_PLAN_EXPR_CMP_EQ };
    static uint8_t residual[] = { WL_PLAN_EXPR_BOOL, 1, WL_PLAN_EXPR_BOOL, 1 };
    wl_plan_expr_buffer_t exprs[] = {
        { expr_data, sizeof(expr_data) },
    };
    wl_plan_op_t ops[] = {
        { .op = WL_PLAN_OP_JOIN, .right_relation = "right",
          .left_keys = keys, .right_keys = keys, .key_count = 1 },
        { .op = WL_PLAN_OP_MAP, .project_indices = project,
          .project_count = 1 },
        { .op = WL_PLAN_OP_MAP, .project_indices = project,
          .project_count = 1 },
    };
    wl_plan_relation_t plan = { .ops = ops, .op_count = 2 };
    wl_col_session_t sess;

    memset(&sess, 0, sizeof(sess));
    CHECK(wl_columnar_join_pipeline_preflight(&plan, 0, &sess, NULL)
        == WL_COLUMNAR_JOIN_PIPELINE_EXCLUDED_OFF, "disabled knob is excluded");
    sess.join_batch_bytes = 4096;
    ops[1].map_exprs = exprs;
    ops[1].map_expr_count = 1;
    CHECK(wl_columnar_join_pipeline_preflight(&plan, 0, &sess, NULL)
        == WL_COLUMNAR_JOIN_PIPELINE_EXCLUDED_MAP,
        "intern-dependent string MAP is excluded");
    ops[1].map_exprs = NULL;
    ops[1].map_expr_count = 0;
    ops[1].op = WL_PLAN_OP_FILTER;
    ops[1].filter_expr.data = valid_cmp;
    ops[1].filter_expr.size = sizeof(valid_cmp);
    ops[1].materialized = false;
    plan.op_count = 2;
    CHECK(wl_columnar_join_pipeline_preflight(&plan, 0, &sess, NULL)
        == WL_COLUMNAR_JOIN_PIPELINE_ELIGIBLE,
        "a FILTER-only tail is eligible");
    ops[1].op = WL_PLAN_OP_MAP;
    ops[1].filter_expr.data = NULL;
    ops[1].filter_expr.size = 0;
    ops[1] = (wl_plan_op_t){ .op = WL_PLAN_OP_FILTER,
                             .filter_expr = { valid_cmp, sizeof(valid_cmp) } };
    ops[2] = (wl_plan_op_t){ .op = WL_PLAN_OP_MAP,
                             .project_indices = project, .project_count = 1 };
    plan.op_count = 3;
    CHECK(wl_columnar_join_pipeline_preflight(&plan, 0, &sess, NULL)
        == WL_COLUMNAR_JOIN_PIPELINE_ELIGIBLE,
        "numeric VAR/comparison FILTER is eligible");
    ops[0].materialized = false;
    ops[1].filter_expr = (wl_plan_expr_buffer_t){
        truncated_var, sizeof(truncated_var)
    };
    CHECK(wl_columnar_join_pipeline_preflight(&plan, 0, &sess, NULL)
        == WL_COLUMNAR_JOIN_PIPELINE_EXCLUDED_FILTER,
        "truncated VAR payload is excluded");
    ops[1].filter_expr = (wl_plan_expr_buffer_t){
        underflow, sizeof(underflow)
    };
    CHECK(wl_columnar_join_pipeline_preflight(&plan, 0, &sess, NULL)
        == WL_COLUMNAR_JOIN_PIPELINE_EXCLUDED_FILTER,
        "comparison stack underflow is excluded");
    ops[1].filter_expr = (wl_plan_expr_buffer_t){
        residual, sizeof(residual)
    };
    CHECK(wl_columnar_join_pipeline_preflight(&plan, 0, &sess, NULL)
        == WL_COLUMNAR_JOIN_PIPELINE_EXCLUDED_FILTER,
        "residual expression value is excluded");
    ops[1].filter_expr = (wl_plan_expr_buffer_t){ predicate,
                                                  sizeof(predicate) };
    ops[1].materialized = true;
    uint32_t rejected_index = 7;
    CHECK(wl_columnar_join_pipeline_preflight(&plan, 0, &sess, &rejected_index)
        == WL_COLUMNAR_JOIN_PIPELINE_EXCLUDED_FILTER
        && rejected_index == UINT32_MAX,
        "rejected preflight clears map index");
    ops[1].materialized = false;
    /* A worker run that resolves its operands by input slot is no
     * exclusion of its own (#2201); its tail ends before a probe stage,
     * which would resolve its operand by name.  Elsewhere the same stage
     * is consumed. */
    sess.tdd_input_run = (wl_columnar_eval_tdd_run_t *)1;
    rejected_index = 7;
    CHECK(wl_columnar_join_pipeline_preflight(&plan, 0, &sess, &rejected_index)
        == WL_COLUMNAR_JOIN_PIPELINE_ELIGIBLE && rejected_index == 2,
        "slot-resolved worker run is eligible");
    {
        wl_plan_op_t probe_ops[] = {
            ops[0],
            { .op = WL_PLAN_OP_FILTER,
              .filter_expr = { predicate, sizeof(predicate) } },
            { .op = WL_PLAN_OP_SEMIJOIN, .right_relation = "probe",
              .left_keys = keys, .right_keys = keys, .key_count = 1 },
        };
        wl_plan_relation_t probe_plan = { .ops = probe_ops, .op_count = 3 };
        rejected_index = 7;
        CHECK(wl_columnar_join_pipeline_preflight(&probe_plan, 0, &sess,
            &rejected_index) == WL_COLUMNAR_JOIN_PIPELINE_ELIGIBLE
            && rejected_index == 1,
            "slot-resolved tail ends before a probe stage");
        probe_ops[1] = probe_ops[2];
        probe_plan.op_count = 2;
        rejected_index = 7;
        CHECK(wl_columnar_join_pipeline_preflight(&probe_plan, 0, &sess,
            &rejected_index) == WL_COLUMNAR_JOIN_PIPELINE_EXCLUDED_SHAPE
            && rejected_index == UINT32_MAX,
            "slot-resolved JOIN followed by a probe stage is excluded");
        sess.tdd_input_run = NULL;
        rejected_index = 7;
        CHECK(wl_columnar_join_pipeline_preflight(&probe_plan, 0, &sess,
            &rejected_index) == WL_COLUMNAR_JOIN_PIPELINE_ELIGIBLE
            && rejected_index == 1,
            "a probe stage is consumed outside slot-resolved runs");
    }
    sess.tdd_input_run = NULL;

    plan.op_count = 2;
    sess.diff_operators_active = true;
    CHECK(wl_columnar_join_pipeline_preflight(&plan, 0, &sess, NULL)
        == WL_COLUMNAR_JOIN_PIPELINE_EXCLUDED_SESSION,
        "differential execution is excluded");
    sess.diff_operators_active = false;
    ops[1].op = WL_PLAN_OP_MAP;
    ops[1].filter_expr.data = NULL;
    ops[1].filter_expr.size = 0;
    ops[1].map_exprs = exprs;
    ops[1].map_expr_count = 1;
    CHECK(wl_columnar_join_pipeline_preflight(&plan, 0, &sess, NULL)
        == WL_COLUMNAR_JOIN_PIPELINE_EXCLUDED_MAP,
        "intern-dependent string MAP is excluded");
    ops[1].map_exprs = NULL;
    ops[1].map_expr_count = 0;
    ops[1].op = WL_PLAN_OP_FILTER;
    ops[1].filter_expr.data = extension_filter;
    ops[1].filter_expr.size = sizeof(extension_filter);
    CHECK(wl_columnar_join_pipeline_preflight(&plan, 0, &sess, NULL)
        == WL_COLUMNAR_JOIN_PIPELINE_EXCLUDED_FILTER,
        "extension FILTER is excluded before continuation activation");
    ops[1].op = WL_PLAN_OP_MAP;
    ops[1].filter_expr.data = NULL;
    ops[1].filter_expr.size = 0;
    ops[0].materialized = true;
    CHECK(wl_columnar_join_pipeline_preflight(&plan, 0, &sess, NULL)
        == WL_COLUMNAR_JOIN_PIPELINE_EXCLUDED_JOIN,
        "materialization-cache insertion is excluded");
    ops[0].materialized = false;
    ops[0].key_count = 0;
    CHECK(wl_columnar_join_pipeline_preflight(&plan, 0, &sess, NULL)
        == WL_COLUMNAR_JOIN_PIPELINE_EXCLUDED_JOIN, "cross join is excluded");
    ops[0].key_count = 1;
    ops[1].op = WL_PLAN_OP_FILTER;
    ops[1].filter_expr.data = predicate;
    ops[1].filter_expr.size = sizeof(predicate);
    ops[1].materialized = true;
    CHECK(wl_columnar_join_pipeline_preflight(&plan, 0, &sess, NULL)
        == WL_COLUMNAR_JOIN_PIPELINE_EXCLUDED_FILTER,
        "materialized FILTER is excluded");
    ops[1].materialized = false;
    ops[1].op = WL_PLAN_OP_REDUCE;
    CHECK(wl_columnar_join_pipeline_preflight(&plan, 0, &sess, NULL)
        == WL_COLUMNAR_JOIN_PIPELINE_EXCLUDED_SHAPE,
        "unsupported downstream operator is excluded");

    CHECK(strcmp(wl_columnar_join_pipeline_eligibility_name(
            WL_COLUMNAR_JOIN_PIPELINE_ELIGIBLE), "eligible") == 0,
        "eligible reason has a stable diagnostic name");
    CHECK(strcmp(wl_columnar_join_pipeline_eligibility_name(
            WL_COLUMNAR_JOIN_PIPELINE_EXCLUDED_MAP), "map-not-row-local") == 0,
        "MAP exclusion has a stable diagnostic name");
    CHECK(strcmp(wl_columnar_join_pipeline_eligibility_name(
            WL_COLUMNAR_JOIN_PIPELINE_EXCLUDED_FILTER),
        "filter-not-row-local") == 0,
        "FILTER exclusion has a stable diagnostic name");

    plan.ops = NULL;
    plan.op_count = 1;
    CHECK(wl_columnar_join_pipeline_preflight(&plan, 0, &sess, NULL)
        == WL_COLUMNAR_JOIN_PIPELINE_EXCLUDED_SHAPE,
        "missing plan storage is excluded safely");
}

static void
test_pipeline_consumes_batches(void)
{
    static const char *const left_names[] = { "k", "v" };
    static const char *const right_names[] = { "k", "r" };
    static const char *const keys[] = { "k" };
    static const uint32_t project[] = { 1, 3 };
    static uint8_t filter[] = {
        WL_PLAN_EXPR_VAR, 4, 0, 'c', 'o', 'l', '3',
        WL_PLAN_EXPR_CONST_INT, 0xe9, 0x03, 0, 0, 0, 0, 0, 0,
        WL_PLAN_EXPR_CMP_GTE,
    };
    static const int64_t left_rows[] = { 0, 10, 1, 20, 2, 30 };
    static const int64_t right_rows[] = {
        0, 0, 0, 1, 0, 2, 0, 3,
        1, 1000, 1, 1001, 1, 1002, 1, 1003,
        2, 2000, 2, 2001, 2, 2002, 2, 2003,
    };
    wl_col_session_t *sess = NULL;
    col_rel_t *left = NULL;
    col_rel_t *right = NULL;
    eval_stack_t stack;
    eval_entry_t result;
    wl_plan_op_t ops[3];
    wl_plan_relation_t plan;
    int rc;

    memset(ops, 0, sizeof(ops));
    ops[0].op = WL_PLAN_OP_JOIN;
    ops[0].right_relation = "right";
    ops[0].left_keys = keys;
    ops[0].right_keys = keys;
    ops[0].key_count = 1;
    ops[1].op = WL_PLAN_OP_FILTER;
    ops[1].filter_expr.data = filter;
    ops[1].filter_expr.size = sizeof(filter);
    ops[2].op = WL_PLAN_OP_MAP;
    ops[2].project_indices = project;
    ops[2].project_count = 2;
    plan.ops = ops;
    plan.op_count = 3;

    sess = pipeline_session();
    left = pipeline_relation("left", left_names, 2, left_rows, 3);
    right = pipeline_relation("right", right_names, 2, right_rows, 12);
    if (!sess || !left || !right) {
        CHECK(false, "pipeline fixture allocates");
        goto cleanup;
    }
    if (session_add_rel(sess, right) != 0) {
        CHECK(false, "pipeline right relation registration");
        right = NULL;
        goto cleanup;
    }
    right = NULL; /* session owns it */
    CHECK(col_session_get_arrangement(&sess->base, "right",
        (const uint32_t[]){ 0 }, 1) != NULL,
        "pipeline builds the persistent right arrangement");
    eval_stack_init(&stack);
    CHECK(eval_stack_push(&stack, left, true) == 0,
        "pipeline pushes owned left relation");
    left = NULL;
    rc = col_eval_relation_plan(&plan, &stack, sess);
    CHECK(rc == 0, "pipeline consumes the bounded continuation");
    result = eval_stack_pop(&stack);
    CHECK(result.rel && result.rel->ncols == 2 && result.rel->nrows == 7,
        "pipeline output contains only filtered projected rows");
    if (result.rel && result.rel->nrows == 7) {
        CHECK(result.rel->columns[0][0] == 20
            && result.rel->columns[1][0] == 1003,
            "pipeline preserves the first projected row");
        CHECK(result.rel->columns[0][6] == 30
            && result.rel->columns[1][6] == 2000,
            "pipeline preserves the last projected row");
    }
    (void)eval_entry_dispose(&result);
    (void)eval_stack_drain(&stack);

    {
        col_rel_t *limited_left = pipeline_relation("left", left_names, 2,
                left_rows, 3);
        eval_stack_t limited_stack;
        sess->join_output_limit = 5;
        eval_stack_init(&limited_stack);
        rc = limited_left ? eval_stack_push(&limited_stack, limited_left,
                true) : ENOMEM;
        CHECK(rc == 0, "pipeline limit fixture");
        if (rc == 0) {
            limited_left = NULL;
            rc = col_eval_relation_plan(&plan, &limited_stack, sess);
            CHECK(rc == EOVERFLOW && limited_stack.top == 1,
                "pipeline enforces the universal join output limit");
            (void)eval_stack_drain(&limited_stack);
        }
        if (limited_left)
            col_rel_destroy(limited_left);
    }

    {
        wl_plan_relation_t plain_plan = { .ops = &ops[0], .op_count = 1 };
        col_rel_t *plain_left = pipeline_relation("left", left_names, 2,
                left_rows, 3);
        eval_stack_t plain_stack;
        sess->join_output_limit = 0;
        sess->join_batch_strict = true;
        eval_stack_init(&plain_stack);
        rc = plain_left ? eval_stack_push(&plain_stack, plain_left, true)
                        : ENOMEM;
        CHECK(rc == 0, "plain JOIN strict fixture");
        if (rc == 0) {
            plain_left = NULL;
            rc = col_eval_relation_plan(&plain_plan, &plain_stack, sess);
            CHECK(rc == 0 && plain_stack.top == 1
                && plain_stack.items[0].rel
                && plain_stack.items[0].rel->nrows == 12,
                "strict bounded plain JOIN keeps the existing sink path");
            (void)eval_stack_drain(&plain_stack);
        }
        if (plain_left)
            col_rel_destroy(plain_left);
        sess->join_batch_strict = false;
    }

cleanup:
    if (left)
        col_rel_destroy(left);
    if (right)
        col_rel_destroy(right);
    pipeline_session_destroy(sess);
}

/* Issue #2173: JOIN -> MAP consumes 4096 join rows in 7-row batches.
 * Growing the pipeline output exactly to each batch reallocated it once per
 * batch; geometric growth needs a logarithmic number of storage
 * generations, so 24 = 2 * log2(4096) is a ceiling.  Every expected row
 * (10, r) for r in [0, 4096) must appear exactly once. */
#define PL_GROWTH_ROWS 4096u

static void
test_pipeline_sink_growth_is_geometric(void)
{
    static const char *const left_names[] = { "k", "v" };
    static const char *const right_names[] = { "k", "r" };
    static const char *const keys[] = { "k" };
    static const uint32_t project[] = { 1, 3 };
    static const int64_t left_rows[] = { 0, 10 };
    int64_t *right_rows = calloc(2u * PL_GROWTH_ROWS, sizeof(*right_rows));
    bool *seen = calloc(PL_GROWTH_ROWS, sizeof(*seen));
    wl_col_session_t *sess = pipeline_session();
    col_rel_t *left = NULL;
    col_rel_t *right = NULL;
    eval_stack_t stack;
    wl_plan_op_t ops[2];
    wl_plan_relation_t plan;
    const col_rel_t *out;
    bool rows_ok;
    int rc;

    memset(ops, 0, sizeof(ops));
    memset(&plan, 0, sizeof(plan));
    ops[0].op = WL_PLAN_OP_JOIN;
    ops[0].right_relation = "right";
    ops[0].left_keys = keys;
    ops[0].right_keys = keys;
    ops[0].key_count = 1;
    ops[1].op = WL_PLAN_OP_MAP;
    ops[1].project_indices = project;
    ops[1].project_count = 2;
    plan.ops = ops;
    plan.op_count = 2;

    if (!right_rows || !seen || !sess) {
        CHECK(false, "pipeline growth fixture allocates");
        goto cleanup;
    }
    for (uint32_t i = 0; i < PL_GROWTH_ROWS; i++) {
        right_rows[2u * i] = 0;
        right_rows[2u * i + 1u] = i;
    }
    left = pipeline_relation("left", left_names, 2, left_rows, 1);
    right = pipeline_relation("right", right_names, 2, right_rows,
            PL_GROWTH_ROWS);
    if (!left || !right || session_add_rel(sess, right) != 0) {
        CHECK(false, "pipeline growth relations");
        goto cleanup;
    }
    right = NULL; /* session owns it */
    CHECK(col_session_get_arrangement(&sess->base, "right",
        (const uint32_t[]){ 0 }, 1) != NULL,
        "pipeline growth builds the right arrangement");
    eval_stack_init(&stack);
    rc = eval_stack_push(&stack, left, true);
    CHECK(rc == 0, "pipeline growth pushes the left relation");
    if (rc != 0)
        goto cleanup;
    left = NULL;
    rc = col_eval_relation_plan(&plan, &stack, sess);
    out = rc == 0 && stack.top == 1 ? stack.items[0].rel : NULL;
    CHECK(out && out->name && strcmp(out->name, "$join_pipeline") == 0
        && out->ncols == 2 && out->nrows == PL_GROWTH_ROWS,
        "pipeline growth output comes from the consumed pipeline");
    if (out && out->storage_generation > 24u)
        fprintf(stderr, "pipeline output storage generation %llu\n",
            (unsigned long long)out->storage_generation);
    CHECK(out && out->storage_generation <= 24u,
        "pipeline sink grows its output geometrically across batches");
    rows_ok = out && out->ncols == 2 && out->nrows == PL_GROWTH_ROWS;
    for (uint32_t i = 0; rows_ok && i < out->nrows; i++) {
        int64_t r = out->columns[1][i];
        if (out->columns[0][i] != 10 || r < 0 || r >= PL_GROWTH_ROWS
            || seen[r])
            rows_ok = false;
        else
            seen[r] = true;
    }
    CHECK(rows_ok, "pipeline growth output holds every join row once");
    (void)eval_stack_drain(&stack);

cleanup:
    col_rel_destroy(left);
    col_rel_destroy(right);
    pipeline_session_destroy(sess);
    free(seen);
    free(right_rows);
}

/* ---- Issue #1777: row-local expression MAPs ---------------------------- */

#define PL_VAR(digit) WL_PLAN_EXPR_VAR, 4, 0, 'c', 'o', 'l', (digit)
#define PL_INT(byte) WL_PLAN_EXPR_CONST_INT, (byte), 0, 0, 0, 0, 0, 0, 0

static void
test_expression_map_preflight(void)
{
    static const char *const keys[] = { "col0" };
    static const uint32_t project[] = { 0, 1, 2 };
    static uint8_t sum[] = { PL_VAR('1'), PL_VAR('3'), WL_PLAN_EXPR_ARITH_ADD };
    static uint8_t bnot[] = { PL_VAR('0'), WL_PLAN_EXPR_ARITH_BNOT };
    static uint8_t float_div[] = {
        WL_PLAN_EXPR_VAR_FLOAT, 4, 0, 'c', 'o', 'l', '1',
        WL_PLAN_EXPR_CONST_FLOAT, 0, 0, 0, 0, 0, 0, 0xf0, 0x3f,
        WL_PLAN_EXPR_ARITH_FLOAT_DIV,
    };
    static uint8_t cmp[] = { PL_VAR('1'), PL_INT(2), WL_PLAN_EXPR_CMP_LT };
    static uint8_t var_string[] = {
        WL_PLAN_EXPR_VAR_STRING, 4, 0, 'c', 'o', 'l', '1'
    };
    static uint8_t extension[] = {
        WL_PLAN_EXPR_EXTENSION_CALL, 1, 0, 'f', 0, 0, 0, 0
    };
    static uint8_t hash[] = { PL_VAR('1'), WL_PLAN_EXPR_ARITH_HASH };
    static uint8_t uuid4[] = { WL_PLAN_EXPR_ARITH_UUID4 };
    /* Leading operator: only its own depth guard rejects this, since the
     * two trailing variables would otherwise end at depth one. */
    static uint8_t add_underflow[] = {
        WL_PLAN_EXPR_ARITH_ADD, PL_VAR('1'), PL_VAR('3')
    };
    /* The trailing literal restores the final depth to one, so only the
     * unary operator's own operand check can reject this. */
    static uint8_t bnot_underflow[] = { WL_PLAN_EXPR_ARITH_BNOT, PL_INT(1) };
    static uint8_t residual[] = { PL_INT(1), PL_INT(2) };
    static uint8_t truncated[] = { WL_PLAN_EXPR_CONST_INT, 1, 0, 0 };
    static uint8_t arith_filter[] = {
        PL_VAR('1'), PL_INT(1), WL_PLAN_EXPR_ARITH_ADD, PL_INT(2),
        WL_PLAN_EXPR_CMP_GT,
    };
    static const struct {
        uint8_t *data;
        uint32_t size;
        wl_columnar_join_pipeline_eligibility_t expected;
        const char *message;
    } cases[] = {
        { sum, sizeof(sum), WL_COLUMNAR_JOIN_PIPELINE_ELIGIBLE,
          "integer arithmetic MAP is eligible" },
        { bnot, sizeof(bnot), WL_COLUMNAR_JOIN_PIPELINE_ELIGIBLE,
          "unary integer MAP is eligible" },
        { float_div, sizeof(float_div), WL_COLUMNAR_JOIN_PIPELINE_ELIGIBLE,
          "float arithmetic MAP is eligible" },
        { cmp, sizeof(cmp), WL_COLUMNAR_JOIN_PIPELINE_ELIGIBLE,
          "comparison-valued MAP is eligible" },
        { var_string, sizeof(var_string),
          WL_COLUMNAR_JOIN_PIPELINE_EXCLUDED_MAP,
          "string variable MAP is excluded" },
        { extension, sizeof(extension), WL_COLUMNAR_JOIN_PIPELINE_EXCLUDED_MAP,
          "extension MAP is excluded" },
        { hash, sizeof(hash), WL_COLUMNAR_JOIN_PIPELINE_EXCLUDED_MAP,
          "digest MAP is excluded" },
        { uuid4, sizeof(uuid4), WL_COLUMNAR_JOIN_PIPELINE_EXCLUDED_MAP,
          "non-deterministic MAP is excluded" },
        { add_underflow, sizeof(add_underflow),
          WL_COLUMNAR_JOIN_PIPELINE_EXCLUDED_MAP,
          "binary operator stack underflow is excluded" },
        { bnot_underflow, sizeof(bnot_underflow),
          WL_COLUMNAR_JOIN_PIPELINE_EXCLUDED_MAP,
          "unary operator stack underflow is excluded" },
        { residual, sizeof(residual), WL_COLUMNAR_JOIN_PIPELINE_EXCLUDED_MAP,
          "residual MAP value is excluded" },
        { truncated, sizeof(truncated), WL_COLUMNAR_JOIN_PIPELINE_EXCLUDED_MAP,
          "truncated MAP literal is excluded" },
    };
    wl_plan_expr_buffer_t exprs[2];
    wl_plan_op_t ops[2];
    wl_plan_relation_t plan = { .ops = ops, .op_count = 2 };
    wl_col_session_t sess;
    uint32_t map_index;

    memset(&sess, 0, sizeof(sess));
    sess.join_batch_bytes = 4096;
    memset(ops, 0, sizeof(ops));
    ops[0] = (wl_plan_op_t){ .op = WL_PLAN_OP_JOIN, .right_relation = "right",
                             .left_keys = keys, .right_keys = keys,
                             .key_count = 1 };
    ops[1] = (wl_plan_op_t){ .op = WL_PLAN_OP_MAP, .map_exprs = exprs,
                             .map_expr_count = 1, .project_count = 3 };
    for (size_t i = 0; i < sizeof(cases) / sizeof(cases[0]); i++) {
        exprs[0] = (wl_plan_expr_buffer_t){ cases[i].data, cases[i].size };
        map_index = 7;
        CHECK(wl_columnar_join_pipeline_preflight(&plan, 0, &sess, &map_index)
            == cases[i].expected
            && map_index == (cases[i].expected
            == WL_COLUMNAR_JOIN_PIPELINE_ELIGIBLE ? 1u : UINT32_MAX),
            cases[i].message);
    }

    /* Columns without an expression fall back to projection, so a mixed
     * MAP is judged by its non-empty expressions only. */
    exprs[0] = (wl_plan_expr_buffer_t){ sum, sizeof(sum) };
    exprs[1] = (wl_plan_expr_buffer_t){ NULL, 0 };
    ops[1].map_expr_count = 2;
    ops[1].project_indices = project;
    CHECK(wl_columnar_join_pipeline_preflight(&plan, 0, &sess, NULL)
        == WL_COLUMNAR_JOIN_PIPELINE_ELIGIBLE,
        "mixed expression/projection MAP is eligible");
    exprs[1] = (wl_plan_expr_buffer_t){ hash, sizeof(hash) };
    CHECK(wl_columnar_join_pipeline_preflight(&plan, 0, &sess, NULL)
        == WL_COLUMNAR_JOIN_PIPELINE_EXCLUDED_MAP,
        "one excluded expression excludes the whole MAP");
    ops[1].map_expr_count = 1;
    ops[1].map_exprs = NULL;
    CHECK(wl_columnar_join_pipeline_preflight(&plan, 0, &sess, NULL)
        == WL_COLUMNAR_JOIN_PIPELINE_EXCLUDED_MAP,
        "expression count without storage is excluded");
    ops[1].map_exprs = exprs;
    ops[1].project_count = 0;
    CHECK(wl_columnar_join_pipeline_preflight(&plan, 0, &sess, NULL)
        == WL_COLUMNAR_JOIN_PIPELINE_EXCLUDED_MAP,
        "zero-width expression MAP is excluded");

    /* Admitting arithmetic in MAP must not widen the FILTER contract. */
    {
        wl_plan_op_t filtered[3];
        wl_plan_relation_t filtered_plan = { .ops = filtered, .op_count = 3 };
        exprs[0] = (wl_plan_expr_buffer_t){ sum, sizeof(sum) };
        filtered[0] = ops[0];
        filtered[1] = (wl_plan_op_t){ .op = WL_PLAN_OP_FILTER,
                                      .filter_expr = { arith_filter,
                                                       sizeof(arith_filter) } };
        filtered[2] = (wl_plan_op_t){ .op = WL_PLAN_OP_MAP, .map_exprs = exprs,
                                      .map_expr_count = 1,
                                      .project_count = 3 };
        CHECK(wl_columnar_join_pipeline_preflight(&filtered_plan, 0, &sess,
            NULL) == WL_COLUMNAR_JOIN_PIPELINE_EXCLUDED_FILTER,
            "arithmetic FILTER stays excluded");
    }
}

#define PL_KEYS 4u
#define PL_FANOUT 64u
#define PL_JOIN_ROWS (PL_KEYS * PL_FANOUT)
/* join_batch_bytes = 7 * 32 bytes over four int64 join columns. */
#define PL_BATCH_ROWS 7u
/* FILTER col3 >= 1002 drops key 0 and the first two rows of key 1. */
#define PL_FILTERED_ROWS (PL_JOIN_ROWS - PL_FANOUT - 2u)

static uint32_t pl_map_calls;
static uint32_t pl_map_max_rows;
static uint32_t pl_fail_map_call;
static col_rel_t *pl_touch_on_map;

static void
pl_map_observer(eval_stack_t *stack, eval_entry_t *entry)
{
    (void)stack;
    pl_map_calls++;
    if (entry && entry->rel && entry->rel->nrows > pl_map_max_rows)
        pl_map_max_rows = entry->rel->nrows;
    if (pl_fail_map_call != 0 && pl_map_calls == pl_fail_map_call)
        wl_columnar_ops_test_map_fail_output_alloc = true;
    if (pl_touch_on_map) {
        wl_columnar_relation_touch_view(pl_touch_on_map);
        pl_touch_on_map = NULL;
    }
}

static void
pl_observe_reset(void)
{
    pl_map_calls = 0;
    pl_map_max_rows = 0;
    pl_fail_map_call = 0;
    pl_touch_on_map = NULL;
    wl_columnar_ops_test_map_fail_output_alloc = false;
}

static wl_col_session_t *
expr_pipeline_session(void)
{
    static const char *const right_names[] = { "k", "r" };
    int64_t rows[PL_JOIN_ROWS * 2u];
    wl_col_session_t *sess;
    col_rel_t *right;

    for (uint32_t k = 0; k < PL_KEYS; k++) {
        for (uint32_t j = 0; j < PL_FANOUT; j++) {
            rows[2u * (k * PL_FANOUT + j)] = k;
            rows[2u * (k * PL_FANOUT + j) + 1u] = (int64_t)k * 1000 + j;
        }
    }
    sess = pipeline_session();
    right = pipeline_relation("right", right_names, 2, rows, PL_JOIN_ROWS);
    if (!sess || !right) {
        col_rel_destroy(right);
        pipeline_session_destroy(sess);
        return NULL;
    }
    if (session_add_rel(sess, right) != 0) {
        col_rel_destroy(right);
        pipeline_session_destroy(sess);
        return NULL;
    }
    if (!col_session_get_arrangement(&sess->base, "right",
        (const uint32_t[]){ 0 }, 1)) {
        pipeline_session_destroy(sess);
        return NULL;
    }
    return sess;
}

typedef struct {
    int rc;
    uint32_t stack_top;
    uint32_t restored_left_rows;
    uint32_t nrows;
    int64_t (*rows)[3];
} pl_run_t;

static int
pl_row_cmp(const void *a, const void *b)
{
    const int64_t *x = (const int64_t *)a;
    const int64_t *y = (const int64_t *)b;
    for (uint32_t c = 0; c < 3; c++) {
        if (x[c] != y[c])
            return x[c] < y[c] ? -1 : 1;
    }
    return 0;
}

/* Evaluate @plan over a fresh four-row left input.  batch_bytes == 0 runs
 * the one-shot oracle path; otherwise the bounded pipeline is offered. */
static pl_run_t
pl_run(wl_col_session_t *sess, const wl_plan_relation_t *plan,
    uint32_t batch_bytes)
{
    static const char *const left_names[] = { "k", "v" };
    int64_t left_rows[PL_KEYS * 2u];
    pl_run_t run = { .rc = ENOMEM };
    eval_stack_t stack;
    uint32_t saved = sess->join_batch_bytes;
    col_rel_t *left;

    for (uint32_t k = 0; k < PL_KEYS; k++) {
        left_rows[2u * k] = k;
        left_rows[2u * k + 1u] = ((int64_t)k + 1) * 10;
    }
    left = pipeline_relation("left", left_names, 2, left_rows, PL_KEYS);
    eval_stack_init(&stack);
    if (!left || eval_stack_push(&stack, left, true) != 0) {
        col_rel_destroy(left);
        return run;
    }
    sess->join_batch_bytes = batch_bytes;
    run.rc = col_eval_relation_plan(plan, &stack, sess);
    sess->join_batch_bytes = saved;
    run.stack_top = stack.top;
    if (run.rc != 0 && stack.top == 1 && stack.items[0].rel)
        run.restored_left_rows = stack.items[0].rel->nrows;
    if (run.rc == 0 && stack.top == 1 && stack.items[0].rel
        && stack.items[0].rel->ncols == 3) {
        const col_rel_t *out = stack.items[0].rel;
        run.nrows = out->nrows;
        run.rows = calloc(out->nrows ? out->nrows : 1u, sizeof(*run.rows));
        if (run.rows) {
            for (uint32_t r = 0; r < out->nrows; r++) {
                for (uint32_t c = 0; c < 3; c++)
                    run.rows[r][c] = out->columns[c][r];
            }
            qsort(run.rows, out->nrows, sizeof(*run.rows), pl_row_cmp);
        }
    }
    (void)eval_stack_drain(&stack);
    return run;
}

static bool
pl_same_rows(const pl_run_t *a, const pl_run_t *b)
{
    return a->rc == 0 && b->rc == 0 && a->rows && b->rows
           && a->nrows == b->nrows
           && memcmp(a->rows, b->rows, (size_t)a->nrows * sizeof(*a->rows))
           == 0;
}

/* JOIN(left.k = right.k) -> FILTER(col3 >= 1002) -> MAP(@exprs, 3 cols). */
typedef struct {
    wl_plan_op_t ops[3];
    wl_plan_relation_t plan;
} pl_plan_t;

static void
pl_plan_init(pl_plan_t *p, wl_plan_expr_buffer_t *exprs, uint32_t nexprs)
{
    static const char *const keys[] = { "k" };
    static const uint32_t project[] = { 0, 1, 0 };
    static uint8_t filter[] = {
        PL_VAR('3'), WL_PLAN_EXPR_CONST_INT, 0xea, 0x03, 0, 0, 0, 0, 0, 0,
        WL_PLAN_EXPR_CMP_GTE,
    };
    memset(p, 0, sizeof(*p));
    p->ops[0].op = WL_PLAN_OP_JOIN;
    p->ops[0].right_relation = "right";
    p->ops[0].left_keys = keys;
    p->ops[0].right_keys = keys;
    p->ops[0].key_count = 1;
    p->ops[1].op = WL_PLAN_OP_FILTER;
    p->ops[1].filter_expr = (wl_plan_expr_buffer_t){ filter, sizeof(filter) };
    p->ops[2].op = WL_PLAN_OP_MAP;
    p->ops[2].map_exprs = exprs;
    p->ops[2].map_expr_count = nexprs;
    p->ops[2].project_indices = project;
    p->ops[2].project_count = 3;
    p->plan.ops = p->ops;
    p->plan.op_count = 3;
}

/* col1 + col3, col3 * 3 - 1, col0 (projected) */
static uint8_t pl_sum[] = { PL_VAR('1'), PL_VAR('3'), WL_PLAN_EXPR_ARITH_ADD };
static uint8_t pl_scaled[] = {
    PL_VAR('3'), PL_INT(3), WL_PLAN_EXPR_ARITH_MUL, PL_INT(1),
    WL_PLAN_EXPR_ARITH_SUB,
};

static void
test_expression_pipeline_matches_oracle(void)
{
    wl_plan_expr_buffer_t exprs[] = {
        { pl_sum, sizeof(pl_sum) }, { pl_scaled, sizeof(pl_scaled) },
    };
    wl_col_session_t *sess = expr_pipeline_session();
    pl_plan_t p;
    pl_run_t got = { 0 };
    pl_run_t want = { 0 };
    uint32_t fallbacks;

    CHECK(sess != NULL, "expression pipeline fixture");
    if (!sess)
        return;
    pl_plan_init(&p, exprs, 2);
    pl_observe_reset();
    wl_columnar_ops_test_before_map_dispose = pl_map_observer;

    fallbacks = sess->join_batch_fallback_count;
    got = pl_run(sess, &p.plan, sess->join_batch_bytes);
    CHECK(got.rc == 0 && got.nrows == PL_FILTERED_ROWS,
        "expression pipeline produces every filtered row");
    CHECK(sess->join_batch_fallback_count == fallbacks,
        "expression pipeline is consumed without fallback");
    CHECK(pl_map_calls >= (PL_JOIN_ROWS + PL_BATCH_ROWS - 1u) / PL_BATCH_ROWS
        && pl_map_max_rows <= PL_BATCH_ROWS,
        "expression MAP only ever sees one bounded join batch");

    pl_observe_reset();
    want = pl_run(sess, &p.plan, 0);
    CHECK(want.rc == 0 && pl_map_calls == 1
        && pl_map_max_rows == PL_FILTERED_ROWS,
        "one-shot oracle materializes the filtered join for MAP");
    CHECK(pl_same_rows(&got, &want),
        "expression pipeline matches the one-shot multiset");
    if (got.rows && got.nrows == PL_FILTERED_ROWS) {
        /* Largest row: key 3, j 63 -> (40 + 3063, 3063 * 3 - 1, 3). */
        const int64_t *last = got.rows[got.nrows - 1u];
        CHECK(last[0] == 3103 && last[1] == 9188 && last[2] == 3,
            "expression values are computed per joined row");
    }

    free(got.rows);
    free(want.rows);
    wl_columnar_ops_test_before_map_dispose = NULL;
    pipeline_session_destroy(sess);
}

static void
test_pipeline_shared_row_accounting(void)
{
    wl_plan_expr_buffer_t exprs[] = {
        { pl_sum, sizeof(pl_sum) }, { pl_scaled, sizeof(pl_scaled) },
    };
    static uint8_t reject_all[] = { WL_PLAN_EXPR_BOOL, 0 };
    wl_col_session_t *sess = expr_pipeline_session();
    pl_plan_t p;
    atomic_uint_fast64_t count;
    atomic_init(&count, 0);
    CHECK(sess != NULL, "shared pipeline fixture");
    if (!sess)
        return;
    pl_plan_init(&p, exprs, 2);
    pl_run_t want = pl_run(sess, &p.plan, 0);
    sess->join_output_shared_count = &count;
    sess->join_output_shared_limit = UINT64_MAX;
    pl_observe_reset();
    wl_columnar_ops_test_before_map_dispose = pl_map_observer;
    uint32_t fallbacks = sess->join_batch_fallback_count;
    pl_run_t got = pl_run(sess, &p.plan, 7u * 32u);
    CHECK(pl_same_rows(&got, &want) && got.nrows == PL_FILTERED_ROWS
        && atomic_load_explicit(&count,
        memory_order_relaxed) == PL_FILTERED_ROWS,
        "shared pipeline counts every post-FILTER/MAP row exactly once");
    CHECK(pl_map_calls > 1 && pl_map_max_rows <= PL_BATCH_ROWS
        && sess->join_batch_fallback_count == fallbacks,
        "shared accounting runs across bounded batches without fallback");
    free(got.rows);
    free(want.rows);

    atomic_store_explicit(&count, 0, memory_order_relaxed);
    sess->join_output_shared_limit = 10;
    got = pl_run(sess, &p.plan, 7u * 32u);
    CHECK(got.rc == EOVERFLOW && got.stack_top == 1
        && got.restored_left_rows == PL_KEYS
        && atomic_load_explicit(&count,
        memory_order_relaxed) >= 10 && atomic_load_explicit(&count,
        memory_order_relaxed) <= 16,
        "shared pipeline overflow restores input within one output batch");
    free(got.rows);

    atomic_store_explicit(&count, 0, memory_order_relaxed);
    sess->join_output_shared_limit = 1;
    p.ops[1].filter_expr = (wl_plan_expr_buffer_t){ reject_all,
                                                    sizeof(reject_all) };
    pl_observe_reset();
    got = pl_run(sess, &p.plan, 7u * 32u);
    CHECK(got.rc == 0 && got.rows && got.nrows == 0
        && atomic_load_explicit(&count,
        memory_order_relaxed) == 0 && pl_map_calls > 1,
        "filtered-empty successful batches do not charge the shared cap");
    free(got.rows);
    wl_columnar_ops_test_before_map_dispose = NULL;
    pl_observe_reset();
    pipeline_session_destroy(sess);
}

static void
test_expression_pipeline_failures_roll_back(void)
{
    /* col1 / (col0 - 3): only key 3, the last left row, divides by zero. */
    static uint8_t late_div[] = {
        PL_VAR('1'), PL_VAR('0'), PL_INT(3), WL_PLAN_EXPR_ARITH_SUB,
        WL_PLAN_EXPR_ARITH_DIV,
    };
    wl_plan_expr_buffer_t div_exprs[] = { { late_div, sizeof(late_div) } };
    wl_plan_expr_buffer_t exprs[] = {
        { pl_sum, sizeof(pl_sum) }, { pl_scaled, sizeof(pl_scaled) },
    };
    wl_col_session_t *sess = expr_pipeline_session();
    pl_plan_t div_plan;
    pl_plan_t p;
    pl_run_t run;

    CHECK(sess != NULL, "expression failure fixture");
    if (!sess)
        return;
    pl_plan_init(&div_plan, div_exprs, 1);
    pl_plan_init(&p, exprs, 2);
    wl_columnar_ops_test_before_map_dispose = pl_map_observer;

    pl_observe_reset();
    run = pl_run(sess, &div_plan.plan, sess->join_batch_bytes);
    CHECK(run.rc == ERANGE,
        "expression error keeps the ordinary MAP ERANGE policy");
    CHECK(pl_map_calls > 1,
        "expression error arrives after earlier batches were committed");
    CHECK(run.stack_top == 1 && run.restored_left_rows == PL_KEYS,
        "expression error restores the left input and publishes nothing");
    free(run.rows);
    pl_observe_reset();
    run = pl_run(sess, &div_plan.plan, 0);
    CHECK(run.rc == ERANGE, "one-shot oracle reports the same ERANGE");
    free(run.rows);

    pl_observe_reset();
    pl_fail_map_call = 5;
    run = pl_run(sess, &p.plan, sess->join_batch_bytes);
    CHECK(run.rc == ENOMEM && pl_map_calls == 5,
        "mid-stream MAP allocation failure stops at the fifth batch");
    CHECK(run.stack_top == 1 && run.restored_left_rows == PL_KEYS,
        "mid-stream sink failure publishes nothing");
    free(run.rows);

    pl_observe_reset();
    sess->join_output_limit = 50;
    run = pl_run(sess, &p.plan, sess->join_batch_bytes);
    sess->join_output_limit = 0;
    CHECK(run.rc == EOVERFLOW && run.stack_top == 1
        && run.restored_left_rows == PL_KEYS,
        "expression pipeline enforces the join output limit");
    free(run.rows);

    {
        pl_run_t want;
        uint32_t fallbacks = sess->join_batch_fallback_count;
        pl_observe_reset();
        want = pl_run(sess, &p.plan, 0);
        pl_observe_reset();
        pl_touch_on_map = session_find_rel(sess, "right");
        run = pl_run(sess, &p.plan, sess->join_batch_bytes);
        CHECK(run.rc == 0 && pl_same_rows(&run, &want),
            "stale input abandons the pipeline for the ordinary path");
        CHECK(sess->join_batch_fallback_count == fallbacks + 1u
            && sess->join_batch_last_reason
            == COL_JOIN_BATCH_EXCLUDED_PIPELINE,
            "stale pipeline records a fallback");
        free(run.rows);
        free(want.rows);

        pl_observe_reset();
        sess->join_batch_strict = true;
        pl_touch_on_map = session_find_rel(sess, "right");
        run = pl_run(sess, &p.plan, sess->join_batch_bytes);
        sess->join_batch_strict = false;
        CHECK(run.rc == ENOTSUP, "strict mode rejects a stale pipeline");
        free(run.rows);
    }

    pl_observe_reset();
    wl_columnar_ops_test_before_map_dispose = NULL;
    pipeline_session_destroy(sess);
}

/* #1382: two mid-stream sink failures on one governed session, the second
 * on the retry, then a clean run.  Each failure publishes nothing, puts the
 * left input back and leaves the governor's reserved bytes at the warmed
 * baseline; the clean run equals the one-shot oracle. */
static void
test_pipeline_midstream_fault_retry_baseline(void)
{
    wl_plan_expr_buffer_t exprs[] = {
        { pl_sum, sizeof(pl_sum) }, { pl_scaled, sizeof(pl_scaled) },
    };
    wl_columnar_memory_resolution_t resolution = { 0 };
    wl_columnar_memory_governor_ref_t *ref = NULL;
    wl_columnar_memory_governor_t *governor = NULL;
    wl_col_session_t *sess = expr_pipeline_session();
    uint64_t baseline = 0;
    pl_plan_t p;
    pl_run_t want;
    pl_run_t run;

    CHECK(sess != NULL, "pipeline fault-retry fixture");
    if (!sess)
        return;
    pl_plan_init(&p, exprs, 2);
    pl_observe_reset();
    want = pl_run(sess, &p.plan, 0);
    CHECK(want.rc == 0, "pipeline fault-retry oracle");
    resolution.budget_bytes = UINT64_C(1) << 26;
    resolution.usable_bytes = resolution.budget_bytes;
    resolution.mode = WL_COLUMNAR_MEMORY_MODE_ENFORCING;
    resolution.source = WL_COLUMNAR_MEMORY_SOURCE_ENV;
    resolution.status = WL_COLUMNAR_MEMORY_OK;
    ref = wl_columnar_memory_governor_ref_create(&resolution);
    CHECK(ref != NULL, "pipeline fault-retry governor");
    if (!ref) {
        free(want.rows);
        pipeline_session_destroy(sess);
        return;
    }
    governor = wl_columnar_memory_governor_ref_get(ref);
    sess->memory_governor = ref;
    wl_columnar_ops_test_before_map_dispose = pl_map_observer;

    /* run 0 warms up, runs 1 and 2 fail at MAP calls 5 and 2, run 3 is
     * clean */
    for (int r = 0; r < 4; r++) {
        uint32_t fail_at = r == 1 ? 5u : r == 2 ? 2u : 0u;

        pl_observe_reset();
        pl_fail_map_call = fail_at;
        run = pl_run(sess, &p.plan, sess->join_batch_bytes);
        if (fail_at) {
            CHECK(run.rc == ENOMEM && pl_map_calls == fail_at,
                "mid-stream MAP failure stops at the chosen batch");
            CHECK(run.stack_top == 1 && run.restored_left_rows == PL_KEYS,
                "a failed run publishes nothing and restores the left");
        } else {
            CHECK(run.rc == 0 && pl_same_rows(&run, &want),
                "warm-up and clean runs match the one-shot oracle");
        }
        free(run.rows);
        if (r == 0)
            baseline = wl_columnar_memory_reserved(governor);
        else
            CHECK(wl_columnar_memory_reserved(governor) == baseline,
                "reserved bytes return to the warmed baseline");
    }
    pl_observe_reset();
    wl_columnar_ops_test_before_map_dispose = NULL;
    sess->memory_governor = NULL;
    wl_columnar_memory_governor_ref_release(ref);
    free(want.rows);
    pipeline_session_destroy(sess);
}

static void
test_expression_pipeline_budget_sweep(void)
{
    wl_plan_expr_buffer_t exprs[] = {
        { pl_sum, sizeof(pl_sum) }, { pl_scaled, sizeof(pl_scaled) },
    };
    wl_col_session_t *sess = expr_pipeline_session();
    pl_plan_t p;
    pl_run_t want;
    bool saw_mid_stream_denial = false;
    bool saw_success = false;

    CHECK(sess != NULL, "expression budget fixture");
    if (!sess)
        return;
    pl_plan_init(&p, exprs, 2);
    pl_observe_reset();
    want = pl_run(sess, &p.plan, 0);
    CHECK(want.rc == 0, "budget sweep oracle");
    wl_columnar_ops_test_before_map_dispose = pl_map_observer;

    for (uint64_t budget = 256; budget <= (1u << 20) && !saw_success;
        budget += 256) {
        wl_columnar_memory_resolution_t resolution = { 0 };
        wl_columnar_memory_governor_ref_t *ref;
        wl_columnar_memory_governor_t *governor;
        pl_run_t run;

        resolution.budget_bytes = budget;
        resolution.usable_bytes = budget;
        resolution.mode = WL_COLUMNAR_MEMORY_MODE_ENFORCING;
        resolution.source = WL_COLUMNAR_MEMORY_SOURCE_ENV;
        resolution.status = WL_COLUMNAR_MEMORY_OK;
        ref = wl_columnar_memory_governor_ref_create(&resolution);
        CHECK(ref != NULL, "budget sweep governor");
        if (!ref)
            break;
        governor = wl_columnar_memory_governor_ref_get(ref);
        sess->memory_governor = ref;
        sess->memory_budget_denied = false;
        pl_observe_reset();
        run = pl_run(sess, &p.plan, sess->join_batch_bytes);
        sess->memory_governor = NULL;
        if (run.rc == 0) {
            saw_success = true;
            CHECK(pl_same_rows(&run, &want),
                "governed expression pipeline matches the oracle");
        } else {
            CHECK(run.rc == ENOSPC && sess->memory_budget_denied,
                "budget denial reports ENOSPC and marks the session");
            CHECK(run.stack_top == 1 && run.restored_left_rows == PL_KEYS,
                "budget denial restores the left input");
            if (pl_map_calls > 1)
                saw_mid_stream_denial = true;
        }
        CHECK(wl_columnar_memory_reserved(governor) == 0,
            "every pipeline reservation is released");
        free(run.rows);
        wl_columnar_memory_governor_ref_release(ref);
    }
    CHECK(saw_mid_stream_denial,
        "budget sweep denies a reservation after committed batches");
    CHECK(saw_success, "budget sweep reaches a sufficient budget");

    free(want.rows);
    pl_observe_reset();
    wl_columnar_ops_test_before_map_dispose = NULL;
    pipeline_session_destroy(sess);
}

static void
test_excluded_map_is_diagnosed(void)
{
    static uint8_t hash[] = { PL_VAR('1'), WL_PLAN_EXPR_ARITH_HASH };
    wl_plan_expr_buffer_t exprs[] = { { hash, sizeof(hash) } };
    wl_col_session_t *sess = expr_pipeline_session();
    pl_plan_t p;
    pl_run_t run;
    pl_run_t want;
    uint32_t fallbacks;

    CHECK(sess != NULL, "excluded MAP fixture");
    if (!sess)
        return;
    pl_plan_init(&p, exprs, 1);
    wl_columnar_ops_test_before_map_dispose = pl_map_observer;

    pl_observe_reset();
    want = pl_run(sess, &p.plan, 0);
    fallbacks = sess->join_batch_fallback_count;
    pl_observe_reset();
    run = pl_run(sess, &p.plan, sess->join_batch_bytes);
    CHECK(run.rc == 0 && pl_same_rows(&run, &want) && pl_map_calls == 1,
        "an excluded MAP runs once on the consumed FILTER prefix's output");
    CHECK(sess->join_batch_fallback_count == fallbacks,
        "a consumed FILTER prefix ahead of an excluded MAP records nothing");
    free(run.rows);
    free(want.rows);

    /* Without the FILTER the MAP is the first operator after the JOIN,
     * so nothing is consumed and the old diagnosis holds. */
    p.ops[1] = p.ops[2];
    p.plan.op_count = 2;
    pl_observe_reset();
    want = pl_run(sess, &p.plan, 0);
    fallbacks = sess->join_batch_fallback_count;
    pl_observe_reset();
    run = pl_run(sess, &p.plan, sess->join_batch_bytes);
    CHECK(run.rc == 0 && pl_same_rows(&run, &want) && pl_map_calls == 1,
        "non-strict excluded MAP falls back to the one-shot path");
    CHECK(sess->join_batch_fallback_count == fallbacks + 1u
        && sess->join_batch_last_reason == COL_JOIN_BATCH_EXCLUDED_PIPELINE,
        "non-strict excluded MAP records a pipeline fallback");
    free(run.rows);
    free(want.rows);

    pl_observe_reset();
    sess->join_batch_strict = true;
    run = pl_run(sess, &p.plan, sess->join_batch_bytes);
    sess->join_batch_strict = false;
    CHECK(run.rc == ENOTSUP && pl_map_calls == 0,
        "strict excluded MAP returns ENOTSUP before evaluating it");
    free(run.rows);

    pl_observe_reset();
    wl_columnar_ops_test_before_map_dispose = NULL;
    pipeline_session_destroy(sess);
}

/* Right-operand selection, key-index range and key-type parity with the
 * ordinary JOIN.  Plan: JOIN(k) -> FILTER(true) -> MAP[v, r] over
 * right = {(0,100),(0,101),(1,200),(1,201)} and left = {(0,10),(1,20)}.
 * join_batch_bytes = 64 is two 32-byte join rows per batch, so a consumed
 * full-relation JOIN runs the MAP twice and a declined one runs it once. */
#define SEL_BATCH_BYTES 64u
#define SEL_MAX_ROWS 8u

typedef struct {
    int rc;
    uint32_t stack_top;
    bool left_kept;
    uint32_t nrows;
    int64_t rows[SEL_MAX_ROWS][2];
} sel_run_t;

static const char *const sel_names[] = { "k", "r" };

static int
sel_add(wl_col_session_t *sess, const char *name, const int64_t *rows,
    uint32_t nrows)
{
    col_rel_t *rel = pipeline_relation(name, sel_names, 2, rows, nrows);
    if (!rel)
        return ENOMEM;
    if (session_add_rel(sess, rel) != 0) {
        col_rel_destroy(rel);
        return ENOMEM;
    }
    return 0;
}

static wl_col_session_t *
sel_session(void)
{
    static const int64_t right[] = { 0, 100, 0, 101, 1, 200, 1, 201 };
    wl_col_session_t *sess = pipeline_session();
    if (!sess)
        return NULL;
    if (sel_add(sess, "right", right, 4) != 0
        || !col_session_get_arrangement(&sess->base, "right",
        (const uint32_t[]){ 0 }, 1)) {
        pipeline_session_destroy(sess);
        return NULL;
    }
    return sess;
}

static int
sel_row_cmp(const void *a, const void *b)
{
    const int64_t *x = (const int64_t *)a;
    const int64_t *y = (const int64_t *)b;
    for (uint32_t c = 0; c < 2; c++) {
        if (x[c] != y[c])
            return x[c] < y[c] ? -1 : 1;
    }
    return 0;
}

/* Evaluate @plan over @left (owned by the stack; NULL builds the default
 * two-row non-delta left) with the given batch budget. */
static sel_run_t
sel_eval(wl_col_session_t *sess, const wl_plan_relation_t *plan,
    uint32_t batch_bytes, col_rel_t *left)
{
    static const char *const left_names[] = { "k", "v" };
    static const int64_t left_rows[] = { 0, 10, 1, 20 };
    sel_run_t run;
    eval_stack_t stack;

    memset(&run, 0, sizeof(run));
    run.rc = ENOMEM;
    if (!left)
        left = pipeline_relation("left", left_names, 2, left_rows, 2);
    eval_stack_init(&stack);
    if (!left || eval_stack_push_delta(&stack, left, true, false) != 0) {
        col_rel_destroy(left);
        return run;
    }
    sess->join_batch_bytes = batch_bytes;
    run.rc = col_eval_relation_plan(plan, &stack, sess);
    run.stack_top = stack.top;
    run.left_kept = stack.top == 1 && stack.items[0].rel == left;
    if (run.rc == 0 && stack.top == 1 && stack.items[0].rel
        && stack.items[0].rel->ncols == 2
        && stack.items[0].rel->nrows <= SEL_MAX_ROWS) {
        const col_rel_t *out = stack.items[0].rel;
        run.nrows = out->nrows;
        for (uint32_t r = 0; r < out->nrows; r++) {
            run.rows[r][0] = out->columns[0][r];
            run.rows[r][1] = out->columns[1][r];
        }
        qsort(run.rows, run.nrows, sizeof(run.rows[0]), sel_row_cmp);
    } else if (run.rc == 0) {
        run.nrows = UINT32_MAX;
    }
    (void)eval_stack_drain(&stack);
    return run;
}

static bool
sel_rows_are(const sel_run_t *run, const int64_t (*want)[2], uint32_t n)
{
    if (run->rc != 0 || run->nrows != n)
        return false;
    for (uint32_t i = 0; i < n; i++) {
        if (run->rows[i][0] != want[i][0] || run->rows[i][1] != want[i][1])
            return false;
    }
    return true;
}

typedef struct {
    wl_plan_op_t ops[3];
    wl_plan_relation_t plan;
} sel_plan_t;

static void
sel_plan_init(sel_plan_t *p, wl_delta_mode_t mode)
{
    static const char *const keys[] = { "k" };
    static const uint32_t project[] = { 1, 3 };
    static uint8_t predicate[] = { WL_PLAN_EXPR_BOOL, 1 };
    memset(p, 0, sizeof(*p));
    p->ops[0].op = WL_PLAN_OP_JOIN;
    p->ops[0].right_relation = "right";
    p->ops[0].left_keys = keys;
    p->ops[0].right_keys = keys;
    p->ops[0].key_count = 1;
    p->ops[0].delta_mode = mode;
    p->ops[1].op = WL_PLAN_OP_FILTER;
    p->ops[1].filter_expr = (wl_plan_expr_buffer_t){ predicate,
                                                     sizeof(predicate) };
    p->ops[2].op = WL_PLAN_OP_MAP;
    p->ops[2].project_indices = project;
    p->ops[2].project_count = 2;
    p->plan.ops = p->ops;
    p->plan.op_count = 3;
}

typedef enum {
    SEL_FORCE_DELTA,
    SEL_FORCE_EMPTY,
    SEL_AUTO,
    SEL_RETRACTION,
    SEL_FULL,
} sel_case_t;

static wl_col_session_t *
sel_case_session(sel_case_t c)
{
    static const int64_t delta[] = { 0, 101 };
    static const int64_t retracted[] = { 1, 201 };
    wl_col_session_t *sess = sel_session();
    if (!sess)
        return NULL;
    sess->current_iteration = c == SEL_RETRACTION ? 0u : 1u;
    sess->retraction_right_pass = c == SEL_RETRACTION;
    if ((c == SEL_FORCE_DELTA || c == SEL_AUTO || c == SEL_FULL)
        && sel_add(sess, "$d$right", delta, 1) != 0) {
        pipeline_session_destroy(sess);
        return NULL;
    }
    if (c == SEL_RETRACTION && sel_add(sess, "$r$right", retracted, 1) != 0) {
        pipeline_session_destroy(sess);
        return NULL;
    }
    return sess;
}

static void
test_pipeline_right_selection_matches_join(void)
{
    static const int64_t want_delta[][2] = { { 10, 101 } };
    static const int64_t want_retracted[][2] = { { 20, 201 } };
    static const int64_t want_full[][2] = {
        { 10, 100 }, { 10, 101 }, { 20, 200 }, { 20, 201 },
    };
    static const struct {
        sel_case_t c;
        wl_delta_mode_t mode;
        const int64_t (*want)[2];
        uint32_t nwant;
        const char *name;
    } cases[] = {
        { SEL_FORCE_DELTA, WL_DELTA_FORCE_DELTA, want_delta, 1,
          "FORCE_DELTA reads $d$right" },
        { SEL_FORCE_EMPTY, WL_DELTA_FORCE_DELTA, NULL, 0,
          "FORCE_DELTA without $d$right is empty" },
        { SEL_AUTO, WL_DELTA_AUTO, want_delta, 1,
          "AUTO with a non-delta left reads the smaller $d$right" },
        { SEL_RETRACTION, WL_DELTA_FORCE_FULL, want_retracted, 1,
          "retraction right pass reads $r$right" },
        { SEL_FULL, WL_DELTA_FORCE_FULL, want_full, 4,
          "FORCE_FULL reads the persistent relation" },
    };

    wl_columnar_ops_test_before_map_dispose = pl_map_observer;
    for (size_t i = 0; i < sizeof(cases) / sizeof(cases[0]); i++) {
        sel_plan_t p;
        sel_run_t off;
        sel_run_t on;
        uint32_t on_map_calls;
        wl_col_session_t *off_sess = sel_case_session(cases[i].c);
        wl_col_session_t *on_sess = sel_case_session(cases[i].c);

        CHECK(off_sess && on_sess, cases[i].name);
        if (!off_sess || !on_sess) {
            pipeline_session_destroy(off_sess);
            pipeline_session_destroy(on_sess);
            continue;
        }
        sel_plan_init(&p, cases[i].mode);
        pl_observe_reset();
        off = sel_eval(off_sess, &p.plan, 0, NULL);
        pl_observe_reset();
        on = sel_eval(on_sess, &p.plan, SEL_BATCH_BYTES, NULL);
        on_map_calls = pl_map_calls;
        if (!sel_rows_are(&off, cases[i].want, cases[i].nwant)
            || !sel_rows_are(&on, cases[i].want, cases[i].nwant)) {
            fprintf(stderr, "  %s: off rc=%d rows=%u, on rc=%d rows=%u\n",
                cases[i].name, off.rc, off.nrows, on.rc, on.nrows);
            CHECK(false, "batched JOIN reads the right operand the ordinary "
                "JOIN selects");
        }
        if (cases[i].c == SEL_FULL) {
            CHECK(on_map_calls == 2,
                "a full-relation JOIN is consumed batch by batch");
        } else {
            if (on_map_calls != 1)
                fprintf(stderr, "  %s: %u MAP calls\n", cases[i].name,
                    on_map_calls);
            CHECK(on_map_calls == 1,
                "a delta or empty right operand is left to the ordinary JOIN");
        }
        if (cases[i].c != SEL_FORCE_EMPTY && cases[i].c != SEL_FULL) {
            CHECK(on_sess->join_batch_last_reason
                == COL_JOIN_BATCH_EXCLUDED_DELTA_RIGHT,
                "a delta right operand records the delta-right fallback");
        }
        pipeline_session_destroy(off_sess);
        pipeline_session_destroy(on_sess);
    }

    {
        sel_plan_t p;
        sel_run_t on;
        wl_col_session_t *sess = sel_case_session(SEL_FORCE_DELTA);
        CHECK(sess != NULL, "strict delta-right fixture");
        if (sess) {
            sel_plan_init(&p, WL_DELTA_FORCE_DELTA);
            sess->join_batch_strict = true;
            pl_observe_reset();
            on = sel_eval(sess, &p.plan, SEL_BATCH_BYTES, NULL);
            CHECK(on.rc == ENOTSUP && on.left_kept && pl_map_calls == 0,
                "strict mode rejects a delta right operand with a tail and "
                "keeps the left input");
            pipeline_session_destroy(sess);
        }
    }
    pl_observe_reset();
    wl_columnar_ops_test_before_map_dispose = NULL;
}

static void
test_pipeline_key_types_match_join(void)
{
    static const char *const left_names[] = { "k", "v" };
    static const wirelog_column_type_t left_types[] = {
        WIRELOG_TYPE_FLOAT, WIRELOG_TYPE_INT64,
    };
    static const int64_t left_rows[] = { 0, 10, 1, 20 };
    static const uint32_t budgets[] = { 0, SEL_BATCH_BYTES };

    wl_columnar_ops_test_before_map_dispose = pl_map_observer;
    for (size_t b = 0; b < sizeof(budgets) / sizeof(budgets[0]); b++) {
        sel_plan_t p;
        sel_run_t run;
        wl_col_session_t *sess = sel_session();
        col_rel_t *left = col_rel_new_auto("left", 2);
        int rc = !left ? ENOMEM : col_rel_set_schema(left, 2, left_names);
        if (rc == 0)
            rc = col_rel_set_column_types(left, left_types, 2);
        for (uint32_t r = 0; rc == 0 && r < 2; r++)
            rc = col_rel_append_row(left, left_rows + 2u * r);
        CHECK(sess && rc == 0, "key-type fixture");
        if (!sess || rc != 0) {
            col_rel_destroy(left);
            pipeline_session_destroy(sess);
            continue;
        }
        sel_plan_init(&p, WL_DELTA_FORCE_FULL);
        pl_observe_reset();
        run = sel_eval(sess, &p.plan, budgets[b], left);
        if (run.rc != EINVAL)
            fprintf(stderr, "  budget %u: rc=%d rows=%u\n", budgets[b],
                run.rc, run.nrows);
        CHECK(run.rc == EINVAL && pl_map_calls == 0,
            "a FLOAT key against an INT64 key is EINVAL");
        /* The ordinary JOIN disposes its left input on failure; the
         * pipeline fails before popping it. */
        CHECK(budgets[b] == 0 || run.left_kept,
            "the batched key-type failure keeps the left input");
        pipeline_session_destroy(sess);
    }
    pl_observe_reset();
    wl_columnar_ops_test_before_map_dispose = NULL;
}

/* Call the pipeline directly and require that it leaves the stack alone. */
static void
sel_expect_decline(wl_col_session_t *sess, col_rel_t *left,
    const char *message)
{
    sel_plan_t p;
    eval_stack_t stack;
    uint32_t next_index = UINT32_MAX;
    wl_columnar_join_pipeline_decline_t decline
        = WL_COLUMNAR_JOIN_PIPELINE_DECLINE_NONE;
    int rc;

    sel_plan_init(&p, WL_DELTA_FORCE_FULL);
    eval_stack_init(&stack);
    if (eval_stack_push_delta(&stack, left, true, false) != 0) {
        col_rel_destroy(left);
        CHECK(false, message);
        return;
    }
    sess->join_batch_bytes = SEL_BATCH_BYTES;
    rc = wl_columnar_join_pipeline_try_eval(&p.plan, 0, &stack, sess,
            &next_index, &decline);
    if (rc != 0)
        fprintf(stderr, "  %s: try_eval rc=%d\n", message, rc);
    CHECK(rc == 0 && stack.top == 1 && stack.items[0].rel == left
        && next_index == 0, message);
    CHECK(rc != 0 || decline == WL_COLUMNAR_JOIN_PIPELINE_DECLINE_ORDINARY,
        "a zero-column input is left to the ordinary JOIN");
    (void)eval_stack_drain(&stack);
}

/* A session whose "right" relation has no columns, and one row when
 * @with_row is set. */
static wl_col_session_t *
sel_zero_column_session(bool with_row)
{
    static const int64_t no_columns[1] = { 0 };
    wl_col_session_t *sess = pipeline_session();
    col_rel_t *right = col_rel_new_auto("right", 0);
    if (!sess || !right
        || (with_row && col_rel_append_row(right, no_columns) != 0)
        || session_add_rel(sess, right) != 0) {
        col_rel_destroy(right);
        pipeline_session_destroy(sess);
        return NULL;
    }
    return sess;
}

/* #2201: the pipeline holds a source reader on the right operand while it
 * drains the producer, so a right operand under a writer fails with EBUSY
 * before the left input leaves the stack, and the reader is released once
 * the pipeline has run. */
static void
test_pipeline_holds_right_reader(void)
{
    static const char *const left_names[] = { "k", "v" };
    static const int64_t left_rows[] = { 0, 10, 1, 20 };
    wl_columnar_source_access_writer_t writer = { 0 };
    wl_col_session_t *sess = sel_session();
    col_rel_t *right = sess ? session_find_rel(sess, "right") : NULL;
    col_rel_t *left = pipeline_relation("left", left_names, 2, left_rows, 2);
    uint32_t next_index = UINT32_MAX;
    eval_stack_t stack;
    sel_plan_t p;
    int rc;

    CHECK(sess && right && left, "reader fixture");
    if (!sess || !right || !left) {
        col_rel_destroy(left);
        pipeline_session_destroy(sess);
        return;
    }
    sel_plan_init(&p, WL_DELTA_FORCE_FULL);
    eval_stack_init(&stack);
    if (eval_stack_push_delta(&stack, left, true, false) != 0) {
        col_rel_destroy(left);
        pipeline_session_destroy(sess);
        CHECK(false, "reader fixture stack");
        return;
    }
    sess->join_batch_bytes = SEL_BATCH_BYTES;
    CHECK(col_rel_source_writer_acquire(right, &writer) == 0,
        "the right operand can be write-locked");
    rc = wl_columnar_join_pipeline_try_eval(&p.plan, 0, &stack, sess,
            &next_index, NULL);
    CHECK(rc == EBUSY && stack.top == 1 && stack.items[0].rel == left,
        "a write-locked right operand is EBUSY and keeps the left input");
    CHECK(wl_columnar_source_access_writer_release(&writer) == 0,
        "the writer is released");
    rc = wl_columnar_join_pipeline_try_eval(&p.plan, 0, &stack, sess,
            &next_index, NULL);
    CHECK(rc == 1 && stack.top == 1 && stack.items[0].rel != left,
        "the pipeline runs once the writer is gone");
    memset(&writer, 0, sizeof(writer));
    rc = col_rel_source_writer_acquire(right, &writer);
    CHECK(rc == 0, "the pipeline released its reader on the right operand");
    if (rc == 0)
        (void)wl_columnar_source_access_writer_release(&writer);
    (void)eval_stack_drain(&stack);
    pipeline_session_destroy(sess);
}

static void
test_pipeline_zero_column_right_declines(void)
{
    static const char *const left_names[] = { "k", "v" };
    static const int64_t left_rows[] = { 0, 10, 1, 20 };
    static const uint32_t budgets[] = { 0, SEL_BATCH_BYTES };

    for (size_t b = 0; b < sizeof(budgets) / sizeof(budgets[0]); b++) {
        sel_plan_t p;
        sel_run_t run;
        wl_col_session_t *sess = sel_zero_column_session(false);
        CHECK(sess != NULL, "zero-column right fixture");
        if (!sess)
            continue;
        sel_plan_init(&p, WL_DELTA_FORCE_FULL);
        run = sel_eval(sess, &p.plan, budgets[b], NULL);
        if (run.rc != 0 || run.nrows != 0)
            fprintf(stderr, "  budget %u: rc=%d rows=%u\n", budgets[b],
                run.rc, run.nrows);
        CHECK(run.rc == 0 && run.nrows == 0,
            "an empty zero-column right side joins to an empty result");
        pipeline_session_destroy(sess);
    }

    for (int with_row = 0; with_row < 2; with_row++) {
        wl_col_session_t *sess = sel_zero_column_session(with_row != 0);
        col_rel_t *left = pipeline_relation("left", left_names, 2,
                left_rows, 2);
        CHECK(sess && left, "zero-column right decline fixture");
        if (sess && left)
            sel_expect_decline(sess, left,
                "the pipeline declines a zero-column right side");
        else
            col_rel_destroy(left);
        pipeline_session_destroy(sess);
    }

    /* A zero-column right that holds a row has no key column: the ordinary
     * JOIN the pipeline declines to refuses it with EINVAL and records
     * nothing, with or without strict mode (#2209). */
    for (size_t b = 0; b < sizeof(budgets) / sizeof(budgets[0]); b++) {
        for (int strict = 0; strict < 2; strict++) {
            sel_plan_t p;
            sel_run_t run;
            wl_col_session_t *sess = sel_zero_column_session(true);
            CHECK(sess != NULL, "nonempty zero-column right fixture");
            if (!sess)
                continue;
            sel_plan_init(&p, WL_DELTA_FORCE_FULL);
            sess->join_batch_strict = strict != 0;
            run = sel_eval(sess, &p.plan, budgets[b], NULL);
            if (run.rc != EINVAL || sess->join_batch_fallback_count != 0)
                fprintf(stderr, "  budget %u strict %d: rc=%d fb=%u\n",
                    budgets[b], strict, run.rc,
                    sess->join_batch_fallback_count);
            CHECK(run.rc == EINVAL && sess->join_batch_fallback_count == 0,
                "a nonempty zero-column right side is refused");
            pipeline_session_destroy(sess);
        }
    }
}

static void
test_pipeline_zero_column_left_declines(void)
{
    /* Only the pipeline's own decision is asserted here; the ordinary JOIN
     * then joins the empty input without a producer (issue #2170). */
    wl_col_session_t *sess = sel_session();
    col_rel_t *left = col_rel_new_auto("left", 0);
    CHECK(sess && left, "zero-column left fixture");
    if (sess && left)
        sel_expect_decline(sess, left,
            "the pipeline declines a zero-column left side");
    else
        col_rel_destroy(left);
    pipeline_session_destroy(sess);
}

/* ---- Successor classification and decline kinds (#1370 unit a1) ---- */

#define A1_MAX_ROWS 16u
#define A1_MAX_COLS 6u

typedef struct {
    int rc;
    uint32_t stack_top;
    bool left_kept;
    uint32_t ncols;
    uint32_t nrows;
    int64_t rows[A1_MAX_ROWS][A1_MAX_COLS];
} a1_run_t;

static uint32_t a1_reduce_calls;

static void
a1_reduce_observer(eval_stack_t *stack, eval_entry_t *entry)
{
    (void)stack;
    (void)entry;
    a1_reduce_calls++;
}

static int
a1_row_cmp(const void *a, const void *b)
{
    const int64_t *x = (const int64_t *)a;
    const int64_t *y = (const int64_t *)b;
    for (uint32_t c = 0; c < A1_MAX_COLS; c++) {
        if (x[c] != y[c])
            return x[c] < y[c] ? -1 : 1;
    }
    return 0;
}

/* Evaluate @plan over @left (NULL: the two-row sel left) with @below, when
 * non-NULL, pushed underneath it.  The stack owns both. */
static a1_run_t
a1_eval(wl_col_session_t *sess, const wl_plan_relation_t *plan,
    uint32_t batch_bytes, col_rel_t *below, col_rel_t *left)
{
    static const char *const left_names[] = { "k", "v" };
    static const int64_t left_rows[] = { 0, 10, 1, 20 };
    a1_run_t run;
    eval_stack_t stack;
    uint32_t base_top;

    memset(&run, 0, sizeof(run));
    run.rc = ENOMEM;
    eval_stack_init(&stack);
    if (below && eval_stack_push(&stack, below, true) != 0) {
        col_rel_destroy(below);
        col_rel_destroy(left);
        return run;
    }
    if (!left)
        left = pipeline_relation("left", left_names, 2, left_rows, 2);
    if (!left || eval_stack_push_delta(&stack, left, true, false) != 0) {
        col_rel_destroy(left);
        (void)eval_stack_drain(&stack);
        return run;
    }
    base_top = stack.top;
    a1_reduce_calls = 0;
    sess->join_batch_bytes = batch_bytes;
    run.rc = col_eval_relation_plan(plan, &stack, sess);
    run.stack_top = stack.top;
    run.left_kept = stack.top == base_top
        && stack.items[stack.top - 1].rel == left;
    if (run.rc == 0 && stack.top >= 1 && stack.items[stack.top - 1].rel) {
        const col_rel_t *out = stack.items[stack.top - 1].rel;
        run.ncols = out->ncols;
        if (out->ncols > A1_MAX_COLS || out->nrows > A1_MAX_ROWS) {
            run.nrows = UINT32_MAX;
        } else {
            run.nrows = out->nrows;
            for (uint32_t r = 0; r < out->nrows; r++) {
                for (uint32_t c = 0; c < out->ncols; c++)
                    run.rows[r][c] = out->columns[c][r];
            }
            qsort(run.rows, run.nrows, sizeof(run.rows[0]), a1_row_cmp);
        }
    }
    (void)eval_stack_drain(&stack);
    return run;
}

/* @want holds @n rows of @ncols values, already sorted. */
static bool
a1_rows_are(const a1_run_t *run, uint32_t ncols, const int64_t *want,
    uint32_t n)
{
    if (run->rc != 0 || run->ncols != ncols || run->nrows != n)
        return false;
    for (uint32_t r = 0; r < n; r++) {
        for (uint32_t c = 0; c < ncols; c++) {
            if (run->rows[r][c] != want[r * ncols + c])
                return false;
        }
    }
    return true;
}

static void
a1_report(const char *name, const a1_run_t *run)
{
    fprintf(stderr, "  %s: rc=%d top=%u ncols=%u nrows=%u\n", name, run->rc,
        run->stack_top, run->ncols, run->nrows);
}

static const char *const a1_keys[] = { "k" };
static const uint32_t a1_group_k[] = { 0 };

static void
a1_join(wl_plan_op_t *op, const char *right, wl_delta_mode_t mode)
{
    memset(op, 0, sizeof(*op));
    op->op = WL_PLAN_OP_JOIN;
    op->right_relation = right;
    op->left_keys = a1_keys;
    op->right_keys = a1_keys;
    op->key_count = 1;
    op->delta_mode = mode;
}

/* COUNT(*) grouped by column 0. */
static void
a1_count_by_k(wl_plan_op_t *op)
{
    memset(op, 0, sizeof(*op));
    op->op = WL_PLAN_OP_REDUCE;
    op->agg_fn = WIRELOG_AGG_COUNT;
    op->group_by_indices = a1_group_k;
    op->group_by_count = 1;
    op->aggregate_index = 1;
}

/* Codes for the classifier table: plain op values, plus these. */
#define A1_EXCHANGE_W1 101
#define A1_EXCHANGE_W4 104
#define A1_EXCHANGE_NULL 110
#define A1_UNKNOWN_OP 99

static void
test_successor_classifier_table(void)
{
    enum { SINK = WL_COLUMNAR_JOIN_SUCCESSOR_RELATION_SINK,
           MAT = WL_COLUMNAR_JOIN_SUCCESSOR_MATERIALIZING };
    static const struct {
        int ops[6];
        uint32_t n;
        int want;
        const char *name;
    } rows[] = {
        { { 0 }, 0, SINK, "end of plan" },
        { { WL_PLAN_OP_CONCAT }, 1, SINK, "CONCAT" },
        { { WL_PLAN_OP_CONSOLIDATE }, 1, SINK, "CONSOLIDATE" },
        { { WL_PLAN_OP_CONCAT, WL_PLAN_OP_CONSOLIDATE, A1_EXCHANGE_W1 }, 3,
          SINK, "CONCAT CONSOLIDATE EXCHANGE(W=1)" },
        { { WL_PLAN_OP_CONCAT, WL_PLAN_OP_CONSOLIDATE, A1_EXCHANGE_W4 }, 3,
          SINK, "CONCAT CONSOLIDATE EXCHANGE(W=4)" },
        { { WL_PLAN_OP_CONCAT, WL_PLAN_OP_CONSOLIDATE,
            WL_PLAN_OP_CONSOLIDATE }, 3, SINK,
          "CONCAT CONSOLIDATE CONSOLIDATE" },
        { { WL_PLAN_OP_VARIABLE, WL_PLAN_OP_JOIN, WL_PLAN_OP_CONCAT }, 3,
          SINK, "VAR JOIN CONCAT" },
        { { WL_PLAN_OP_VARIABLE, WL_PLAN_OP_JOIN, WL_PLAN_OP_SEMIJOIN,
            WL_PLAN_OP_CONCAT }, 4, SINK, "VAR JOIN SEMIJOIN CONCAT" },
        { { WL_PLAN_OP_K_FUSION, WL_PLAN_OP_CONCAT }, 2, SINK,
          "K_FUSION CONCAT" },
        { { WL_PLAN_OP_LFTJ, WL_PLAN_OP_CONCAT, WL_PLAN_OP_CONCAT }, 3, SINK,
          "LFTJ CONCAT CONCAT" },
        { { WL_PLAN_OP_REDUCE }, 1, MAT, "REDUCE" },
        { { WL_PLAN_OP_REDUCE, A1_EXCHANGE_W1 }, 2, MAT,
          "REDUCE EXCHANGE(W=1)" },
        { { WL_PLAN_OP_JOIN }, 1, MAT, "JOIN" },
        { { WL_PLAN_OP_CONCAT, WL_PLAN_OP_REDUCE }, 2, MAT, "CONCAT REDUCE" },
        { { WL_PLAN_OP_FILTER, WL_PLAN_OP_CONCAT }, 2, MAT, "FILTER CONCAT" },
        { { WL_PLAN_OP_VARIABLE, WL_PLAN_OP_VARIABLE, WL_PLAN_OP_CONCAT,
            WL_PLAN_OP_CONCAT, WL_PLAN_OP_REDUCE }, 5, MAT,
          "VAR VAR CONCAT CONCAT REDUCE" },
        { { A1_EXCHANGE_W4, WL_PLAN_OP_REDUCE }, 2, SINK,
          "EXCHANGE(W=4) REDUCE" },
        { { A1_EXCHANGE_NULL }, 1, MAT, "EXCHANGE without metadata" },
        { { A1_UNKNOWN_OP }, 1, MAT, "unknown op" },
    };
    wl_plan_op_exchange_t w1;
    wl_plan_op_exchange_t w4;

    memset(&w1, 0, sizeof(w1));
    memset(&w4, 0, sizeof(w4));
    w1.num_workers = 1;
    w4.num_workers = 4;
    for (size_t r = 0; r < sizeof(rows) / sizeof(rows[0]); r++) {
        wl_plan_op_t ops[7];
        wl_plan_relation_t plan;
        int got;

        memset(ops, 0, sizeof(ops));
        memset(&plan, 0, sizeof(plan));
        ops[0].op = WL_PLAN_OP_JOIN;
        for (uint32_t i = 0; i < rows[r].n; i++) {
            int code = rows[r].ops[i];
            wl_plan_op_t *op = &ops[i + 1u];
            if (code == A1_EXCHANGE_W1 || code == A1_EXCHANGE_W4
                || code == A1_EXCHANGE_NULL) {
                op->op = WL_PLAN_OP_EXCHANGE;
                op->opaque_data = code == A1_EXCHANGE_W1 ? (void *)&w1
                    : code == A1_EXCHANGE_W4 ? (void *)&w4 : NULL;
            } else {
                op->op = (wl_plan_op_type_t)code;
            }
        }
        plan.ops = ops;
        plan.op_count = rows[r].n + 1u;
        got = (int)wl_columnar_join_pipeline_successor(&plan, 1);
        if (got != rows[r].want)
            fprintf(stderr, "  JOIN %s: got %d, want %d\n", rows[r].name,
                got, rows[r].want);
        CHECK(got == rows[r].want,
            "the successor classifier follows the JOIN's stack entry");
    }
}

static col_rel_t *
a1_empty(const char *name, uint32_t ncols)
{
    static const char *const names[] = { "a", "b", "c", "d", "e", "f" };
    return pipeline_relation(name, names, ncols, NULL, 0);
}

static void
test_relation_sink_successor_is_not_a_fallback(void)
{
    static const int64_t want[] = {
        0, 10, 0, 100, 0, 10, 0, 101, 1, 20, 1, 200, 1, 20, 1, 201,
    };
    wl_plan_op_exchange_t w1;

    memset(&w1, 0, sizeof(w1));
    w1.num_workers = 1;
    for (int shape = 0; shape < 2; shape++) {
        for (int strict = 0; strict < 2; strict++) {
            wl_plan_op_t ops[4];
            wl_plan_relation_t plan;
            a1_run_t run;
            wl_col_session_t *sess = sel_session();

            CHECK(sess != NULL, "relation-sink fixture");
            if (!sess)
                continue;
            memset(&plan, 0, sizeof(plan));
            a1_join(&ops[0], "right", WL_DELTA_AUTO);
            memset(&ops[1], 0, sizeof(ops) - sizeof(ops[0]));
            ops[1].op = WL_PLAN_OP_CONCAT;
            ops[2].op = WL_PLAN_OP_CONSOLIDATE;
            ops[3].op = WL_PLAN_OP_EXCHANGE;
            ops[3].opaque_data = &w1;
            plan.ops = ops;
            plan.op_count = shape == 0 ? 2u : 4u;
            sess->join_batch_strict = strict != 0;
            run = a1_eval(sess, &plan, SEL_BATCH_BYTES, a1_empty("base", 4),
                    NULL);
            if (!a1_rows_are(&run, 4, want, 4)
                || sess->join_batch_fallback_count != 0) {
                a1_report(shape == 0 ? "JOIN CONCAT"
                    : "JOIN CONCAT CONSOLIDATE EXCHANGE", &run);
                fprintf(stderr, "  strict=%d fallbacks=%u\n", strict,
                    sess->join_batch_fallback_count);
            }
            CHECK(a1_rows_are(&run, 4, want, 4),
                "a JOIN feeding a relation sink returns the join rows");
            CHECK(sess->join_batch_fallback_count == 0,
                "a JOIN feeding a relation sink records no fallback");
            pipeline_session_destroy(sess);
        }
    }
}

static wl_col_session_t *
a1_boundary_session(void)
{
    static const char *const right2_names[] = { "k", "s" };
    static const int64_t right2[] = { 0, 7 };
    static const int64_t negated[] = { 1, 0 };
    wl_col_session_t *sess = sel_session();
    col_rel_t *r2;
    col_rel_t *neg;

    if (!sess)
        return NULL;
    r2 = pipeline_relation("right2", right2_names, 2, right2, 1);
    neg = pipeline_relation("$d$x", right2_names, 2, negated, 1);
    if (!r2 || session_add_rel(sess, r2) != 0) {
        col_rel_destroy(r2);
        col_rel_destroy(neg);
        pipeline_session_destroy(sess);
        return NULL;
    }
    if (!neg || session_add_rel(sess, neg) != 0) {
        col_rel_destroy(neg);
        pipeline_session_destroy(sess);
        return NULL;
    }
    if (!col_session_get_arrangement(&sess->base, "right2",
        (const uint32_t[]){ 0 }, 1)) {
        pipeline_session_destroy(sess);
        return NULL;
    }
    return sess;
}

static void
test_materializing_boundaries_are_explicit(void)
{
    static const int64_t want_count[] = { 0, 2, 1, 2 };
    static const int64_t want_join2[] = {
        0, 10, 0, 100, 0, 7, 0, 10, 0, 101, 0, 7,
    };
    static const int64_t want_anti[] = { 0, 10, 0, 100, 0, 10, 0, 101 };
    static const struct {
        const char *name;
        uint32_t ncols;
        const int64_t *want;
        uint32_t nwant;
    } cases[] = {
        { "JOIN -> REDUCE", 2, want_count, 2 },
        { "JOIN -> JOIN", 6, want_join2, 2 },
        { "JOIN -> ANTIJOIN($d$x)", 4, want_anti, 2 },
    };

    wl_columnar_ops_test_before_reduce_dispose = a1_reduce_observer;
    for (size_t c = 0; c < sizeof(cases) / sizeof(cases[0]); c++) {
        for (int strict = 0; strict < 2; strict++) {
            wl_plan_op_t ops[2];
            wl_plan_relation_t plan;
            a1_run_t run;
            wl_col_session_t *sess = a1_boundary_session();

            CHECK(sess != NULL, "materializing-boundary fixture");
            if (!sess)
                continue;
            memset(&plan, 0, sizeof(plan));
            a1_join(&ops[0], "right", WL_DELTA_AUTO);
            if (c == 0) {
                a1_count_by_k(&ops[1]);
            } else if (c == 1) {
                a1_join(&ops[1], "right2", WL_DELTA_AUTO);
            } else {
                a1_join(&ops[1], "$d$x", WL_DELTA_AUTO);
                ops[1].op = WL_PLAN_OP_ANTIJOIN;
            }
            plan.ops = ops;
            plan.op_count = 2;
            sess->join_batch_strict = strict != 0;
            run = a1_eval(sess, &plan, SEL_BATCH_BYTES, NULL, NULL);
            if (!strict) {
                if (!a1_rows_are(&run, cases[c].ncols, cases[c].want,
                    cases[c].nwant))
                    a1_report(cases[c].name, &run);
                CHECK(a1_rows_are(&run, cases[c].ncols, cases[c].want,
                    cases[c].nwant),
                    "a materializing successor still gets the join rows");
                CHECK(sess->join_batch_fallback_count == 1
                    && sess->join_batch_last_reason
                    == COL_JOIN_BATCH_EXCLUDED_PIPELINE,
                    "a materializing successor records pipeline-not-"
                    "consumable once");
                CHECK(c != 0 || a1_reduce_calls == 1,
                    "the REDUCE runs on the materialized join output");
            } else {
                if (run.rc != ENOTSUP || !run.left_kept)
                    a1_report(cases[c].name, &run);
                CHECK(run.rc == ENOTSUP && run.left_kept
                    && a1_reduce_calls == 0,
                    "strict mode refuses a materializing successor before "
                    "the JOIN runs");
            }
            pipeline_session_destroy(sess);
        }
    }
    wl_columnar_ops_test_before_reduce_dispose = NULL;
}

typedef enum {
    A1_NB_FORCE_EMPTY,
    A1_NB_MISSING_RIGHT,
    A1_NB_ZERO_COLUMN_RIGHT,
} a1_nothing_case_t;

static void
test_nothing_to_bound_follows_the_ordinary_join(void)
{
    static const char *const names[] = {
        "forced-empty right operand", "missing right relation",
        "zero-column empty right relation",
    };

    wl_columnar_ops_test_before_reduce_dispose = a1_reduce_observer;
    for (int c = A1_NB_FORCE_EMPTY; c <= A1_NB_ZERO_COLUMN_RIGHT; c++) {
        for (int strict = 0; strict < 2; strict++) {
            wl_plan_op_t ops[2];
            wl_plan_relation_t plan;
            a1_run_t run;
            wl_col_session_t *sess = c == A1_NB_FORCE_EMPTY
                ? sel_case_session(SEL_FORCE_EMPTY)
                : c == A1_NB_MISSING_RIGHT ? pipeline_session()
                : sel_zero_column_session(false);

            CHECK(sess != NULL, "nothing-to-bound fixture");
            if (!sess)
                continue;
            memset(&plan, 0, sizeof(plan));
            a1_join(&ops[0], "right", c == A1_NB_FORCE_EMPTY
                ? WL_DELTA_FORCE_DELTA : WL_DELTA_AUTO);
            a1_count_by_k(&ops[1]);
            plan.ops = ops;
            plan.op_count = 2;
            sess->join_batch_strict = strict != 0;
            run = a1_eval(sess, &plan, SEL_BATCH_BYTES, NULL, NULL);
            if (run.rc != 0 || run.nrows != 0
                || sess->join_batch_fallback_count != 0) {
                a1_report(names[c], &run);
                fprintf(stderr, "  strict=%d fallbacks=%u\n", strict,
                    sess->join_batch_fallback_count);
            }
            CHECK(run.rc == 0 && run.nrows == 0 && a1_reduce_calls == 1,
                "a JOIN with nothing to bound returns the ordinary empty "
                "result in both modes");
            CHECK(sess->join_batch_fallback_count == 0,
                "a JOIN with nothing to bound records no fallback");
            pipeline_session_destroy(sess);
        }
    }
    wl_columnar_ops_test_before_reduce_dispose = NULL;

    /* A zero-column empty left is joined by the ordinary JOIN without a
     * producer and yields the empty result in both modes (#2170). */
    for (int strict = 0; strict < 2; strict++) {
        sel_plan_t p;
        sel_run_t run;
        wl_col_session_t *sess = sel_session();
        col_rel_t *left = col_rel_new_auto("left", 0);

        CHECK(sess && left, "zero-column left fixture");
        if (!sess || !left) {
            col_rel_destroy(left);
            pipeline_session_destroy(sess);
            continue;
        }
        sel_plan_init(&p, WL_DELTA_FORCE_FULL);
        sess->join_batch_strict = strict != 0;
        run = sel_eval(sess, &p.plan, SEL_BATCH_BYTES, left);
        if (run.rc != 0 || run.stack_top != 1 || run.nrows != 0
            || sess->join_batch_fallback_count != 0)
            fprintf(stderr, "  zero-column left, strict=%d: rc=%d top=%u "
                "rows=%u fallbacks=%u\n", strict, run.rc, run.stack_top,
                run.nrows, sess->join_batch_fallback_count);
        CHECK(run.rc == 0 && run.stack_top == 1 && run.nrows == 0
            && sess->join_batch_fallback_count == 0,
            "a zero-column empty left joins to the empty result");
        pipeline_session_destroy(sess);
    }
}

static void
test_delta_right_decline_records_one_reason(void)
{
    static const int64_t want[][2] = { { 10, 101 } };
    sel_plan_t p;
    sel_run_t run;
    wl_col_session_t *sess = sel_case_session(SEL_FORCE_DELTA);

    CHECK(sess != NULL, "delta-right fixture");
    if (!sess)
        return;
    sel_plan_init(&p, WL_DELTA_FORCE_DELTA);
    run = sel_eval(sess, &p.plan, SEL_BATCH_BYTES, NULL);
    CHECK(sel_rows_are(&run, want, 1), "a delta right operand joins $d$");
    if (sess->join_batch_fallback_count != 1)
        fprintf(stderr, "  non-strict delta right: %u fallbacks\n",
            sess->join_batch_fallback_count);
    CHECK(sess->join_batch_fallback_count == 1
        && sess->join_batch_last_reason
        == COL_JOIN_BATCH_EXCLUDED_DELTA_RIGHT,
        "a delta right operand records delta-right once");
    pipeline_session_destroy(sess);

    sess = sel_case_session(SEL_FORCE_DELTA);
    CHECK(sess != NULL, "strict delta-right fixture");
    if (sess) {
        sess->join_batch_strict = true;
        run = sel_eval(sess, &p.plan, SEL_BATCH_BYTES, NULL);
        CHECK(run.rc == ENOTSUP && run.left_kept
            && sess->join_batch_fallback_count == 1
            && sess->join_batch_last_reason
            == COL_JOIN_BATCH_EXCLUDED_DELTA_RIGHT,
            "strict mode refuses a delta right operand as delta-right");
        pipeline_session_destroy(sess);
    }

    /* The operand decides before the shape: a delta right operand feeding
     * a REDUCE is a delta-right refusal, not pipeline-not-consumable. */
    sess = sel_case_session(SEL_FORCE_DELTA);
    CHECK(sess != NULL, "strict delta-right REDUCE fixture");
    if (sess) {
        wl_plan_op_t ops[2];
        wl_plan_relation_t plan;
        a1_run_t a1;

        memset(&plan, 0, sizeof(plan));
        a1_join(&ops[0], "right", WL_DELTA_FORCE_DELTA);
        a1_count_by_k(&ops[1]);
        plan.ops = ops;
        plan.op_count = 2;
        sess->join_batch_strict = true;
        a1 = a1_eval(sess, &plan, SEL_BATCH_BYTES, NULL, NULL);
        if (sess->join_batch_last_reason
            != COL_JOIN_BATCH_EXCLUDED_DELTA_RIGHT)
            fprintf(stderr, "  delta right -> REDUCE: rc=%d reason=%d\n",
                a1.rc, (int)sess->join_batch_last_reason);
        CHECK(a1.rc == ENOTSUP && a1.left_kept
            && sess->join_batch_last_reason
            == COL_JOIN_BATCH_EXCLUDED_DELTA_RIGHT,
            "a delta right operand is refused as delta-right whatever "
            "follows the JOIN");
        pipeline_session_destroy(sess);
    }
}

static wl_columnar_memory_governor_ref_t *
a1_governor(uint64_t budget)
{
    wl_columnar_memory_resolution_t resolution;
    memset(&resolution, 0, sizeof(resolution));
    resolution.budget_bytes = budget;
    resolution.usable_bytes = budget;
    resolution.mode = WL_COLUMNAR_MEMORY_MODE_ENFORCING;
    resolution.source = WL_COLUMNAR_MEMORY_SOURCE_ENV;
    resolution.status = WL_COLUMNAR_MEMORY_OK;
    return wl_columnar_memory_governor_ref_create(&resolution);
}

static uint64_t
a1_reserved(wl_columnar_memory_governor_ref_t *governor)
{
    return wl_columnar_memory_reserved(
        wl_columnar_memory_governor_ref_get(governor));
}

#define A1_FANOUT 300u

/* One left row against A1_FANOUT right rows on the same key, with the
 * arrangement built before @governor is attached. */
static wl_col_session_t *
a1_fanout_session(wl_columnar_memory_governor_ref_t *governor,
    uint64_t batch_bytes)
{
    static const char *const right_names[] = { "k", "r" };
    int64_t rows[A1_FANOUT * 2u];
    wl_col_session_t *sess = pipeline_session();
    col_rel_t *right;

    for (uint32_t i = 0; i < A1_FANOUT; i++) {
        rows[2u * i] = 0;
        rows[2u * i + 1u] = i;
    }
    right = pipeline_relation("right", right_names, 2, rows, A1_FANOUT);
    if (!sess || !right || session_add_rel(sess, right) != 0) {
        col_rel_destroy(right);
        pipeline_session_destroy(sess);
        return NULL;
    }
    if (!col_session_get_arrangement(&sess->base, "right",
        (const uint32_t[]){ 0 }, 1)) {
        pipeline_session_destroy(sess);
        return NULL;
    }
    sess->memory_governor = governor;
    sess->join_batch_bytes = (uint32_t)batch_bytes;
    return sess;
}

static void
a1_fanout_session_destroy(wl_col_session_t *sess)
{
    if (sess)
        sess->memory_governor = NULL;
    pipeline_session_destroy(sess);
}

static a1_run_t
a1_fanout_reduce(uint64_t budget, uint64_t batch_bytes)
{
    static const char *const left_names[] = { "k", "v" };
    static const int64_t left_rows[] = { 0, 1 };
    wl_columnar_memory_governor_ref_t *governor = a1_governor(budget);
    wl_col_session_t *sess = governor
        ? a1_fanout_session(governor, batch_bytes) : NULL;
    wl_plan_op_t ops[2];
    wl_plan_relation_t plan;
    a1_run_t run;

    memset(&run, 0, sizeof(run));
    run.rc = ENOMEM;
    if (sess) {
        memset(&plan, 0, sizeof(plan));
        a1_join(&ops[0], "right", WL_DELTA_AUTO);
        a1_count_by_k(&ops[1]);
        plan.ops = ops;
        plan.op_count = 2;
        run = a1_eval(sess, &plan, (uint32_t)batch_bytes, NULL,
                pipeline_relation("left", left_names, 2, left_rows, 1));
    }
    a1_fanout_session_destroy(sess);
    if (governor)
        wl_columnar_memory_governor_ref_release(governor);
    return run;
}

static void
test_bounded_join_growth_denial_before_reduce(void)
{
    static const char *const probe_names[] = { "a", "b", "c", "d" };
    static const char *const left_names[] = { "k", "v" };
    static const int64_t left_rows[] = { 0, 1 };
    static const int64_t want_count[] = { 0, A1_FANOUT };
    col_rel_t *probe = pipeline_relation("probe", probe_names, 4, NULL, 0);
    wl_columnar_memory_governor_ref_t *governor = a1_governor(1u << 20);
    wl_col_session_t *sess = NULL;
    col_rel_t *left = NULL;
    wl_columnar_continuation_t *producer = NULL;
    uint64_t row_bytes = 0;
    uint64_t initial = 0;
    uint64_t grown = 0;
    uint64_t base = 0;
    uint64_t producer_bytes = 0;
    uint64_t batch_bytes;
    uint64_t budget;
    uint32_t lk = 0;
    uint32_t rk = 0;
    wl_plan_op_t join;
    a1_run_t run;

    CHECK(probe && governor, "growth-denial fixture");
    if (!probe || !governor
        || !col_rel_retained_bytes_for(probe, 1, &row_bytes)
        || !col_rel_retained_bytes_for(probe, COL_REL_INIT_CAP, &initial)
        || !col_rel_retained_bytes_for(probe, 2u * COL_REL_INIT_CAP,
        &grown)) {
        CHECK(false, "growth-denial sizes");
        col_rel_destroy(probe);
        if (governor)
            wl_columnar_memory_governor_ref_release(governor);
        return;
    }
    col_rel_destroy(probe);
    /* 64 rows per batch is the relation's initial capacity, so the
     * producer's scratch never grows. */
    batch_bytes = (uint64_t)COL_REL_INIT_CAP * row_bytes;

    /* Measure the producer's admission on the same fixture. */
    sess = a1_fanout_session(governor, batch_bytes);
    left = pipeline_relation("left", left_names, 2, left_rows, 1);
    a1_join(&join, "right", WL_DELTA_AUTO);
    if (sess && left) {
        base = a1_reserved(governor);
        if (col_join_batch_producer_create(sess, &join, left, false, &lk,
            &rk, 1, (uint32_t)batch_bytes, &producer) == 0)
            producer_bytes = a1_reserved(governor) - base;
        wl_columnar_continuation_destroy(producer);
    }
    col_rel_destroy(left);
    a1_fanout_session_destroy(sess);
    wl_columnar_memory_governor_ref_release(governor);
    CHECK(producer_bytes > 0 && grown > initial,
        "growth-denial premises: the producer is admitted and the output "
        "grows");

    /* The producer and the initial output fit; a later growth of the
     * bounded output is denied.  A budget this far above the producer
     * stays clear of the earlier denials that set memory_budget_denied. */
    budget = base + producer_bytes + initial + grown / 2u;
    wl_columnar_ops_test_before_reduce_dispose = a1_reduce_observer;
    run = a1_fanout_reduce(budget, batch_bytes);
    if (run.rc != ENOSPC || run.stack_top != 0 || a1_reduce_calls != 0) {
        a1_report("growth denial", &run);
        fprintf(stderr, "  budget=%llu reduce_calls=%u\n",
            (unsigned long long)budget, a1_reduce_calls);
    }
    CHECK(run.rc == ENOSPC && run.stack_top == 0 && a1_reduce_calls == 0,
        "a denied growth of the bounded join output fails with ENOSPC "
        "before the REDUCE runs");

    run = a1_fanout_reduce(1u << 20, batch_bytes);
    CHECK(a1_rows_are(&run, 2, want_count, 1) && a1_reduce_calls == 1,
        "the same JOIN -> REDUCE completes under a large budget");
    wl_columnar_ops_test_before_reduce_dispose = NULL;
}

/* Walk every relation plan, and the K-Fusion copies inside it, calling
 * @check on each operator list. */
typedef void (*a1_ops_check_t)(const wl_plan_op_t *ops, uint32_t n,
    void *context);

static void
a1_walk_plan(const wl_plan_t *plan, a1_ops_check_t check, void *context)
{
    for (uint32_t s = 0; s < plan->stratum_count; s++) {
        const wl_plan_stratum_t *st = &plan->strata[s];
        for (uint32_t r = 0; r < st->relation_count; r++) {
            const wl_plan_relation_t *rel = &st->relations[r];
            check(rel->ops, rel->op_count, context);
            for (uint32_t i = 0; i < rel->op_count; i++) {
                const wl_plan_op_k_fusion_t *kf;
                if (rel->ops[i].op != WL_PLAN_OP_K_FUSION
                    || !rel->ops[i].opaque_data)
                    continue;
                kf = (const wl_plan_op_k_fusion_t *)rel->ops[i].opaque_data;
                for (uint32_t d = 0; d < kf->k; d++)
                    check(kf->k_ops[d], kf->k_op_counts[d], context);
            }
        }
    }
}

typedef struct {
    uint32_t joins;
    uint32_t sinks;
    uint32_t reduce_successors;
    uint32_t unknown_ops;
    uint32_t tail_sinks;
    uint32_t tails;
} a1_census_t;

static void
a1_census_ops(const wl_plan_op_t *ops, uint32_t n, void *context)
{
    a1_census_t *census = (a1_census_t *)context;
    wl_plan_relation_t plan;

    memset(&plan, 0, sizeof(plan));
    plan.ops = ops;
    plan.op_count = n;
    for (uint32_t i = 0; i < n; i++) {
        uint32_t t;
        if ((uint32_t)ops[i].op > (uint32_t)WL_PLAN_OP_EXCHANGE)
            census->unknown_ops++;
        if (ops[i].op != WL_PLAN_OP_JOIN)
            continue;
        census->joins++;
        if (wl_columnar_join_pipeline_successor(&plan, i + 1u)
            == WL_COLUMNAR_JOIN_SUCCESSOR_RELATION_SINK)
            census->sinks++;
        else if (i + 1u < n && ops[i + 1u].op == WL_PLAN_OP_REDUCE)
            census->reduce_successors++;
        t = i + 1u;
        while (t < n && ops[t].op == WL_PLAN_OP_FILTER)
            t++;
        if (t < n && ops[t].op == WL_PLAN_OP_MAP) {
            census->tails++;
            if (wl_columnar_join_pipeline_successor(&plan, t + 1u)
                == WL_COLUMNAR_JOIN_SUCCESSOR_RELATION_SINK)
                census->tail_sinks++;
        }
    }
}

static void
a1_census_dump(const wl_plan_op_t *ops, uint32_t n, void *context)
{
    (void)context;
    fprintf(stderr, "   ");
    for (uint32_t i = 0; i < n; i++)
        fprintf(stderr, " %d", (int)ops[i].op);
    fprintf(stderr, "\n");
}

static bool
a1_census(const char *source, a1_census_t *census)
{
    wirelog_error_t error = WIRELOG_OK;
    wirelog_program_t *program = wirelog_parse_string(source, &error);
    wl_plan_t *plan = NULL;
    bool ok;

    memset(census, 0, sizeof(*census));
    ok = program && wirelog_optimize(program, &error)
        && wl_plan_from_program(program, &plan) == 0 && plan;
    if (ok)
        a1_walk_plan(plan, a1_census_ops, census);
    if (ok && census->unknown_ops != 0)
        a1_walk_plan(plan, a1_census_dump, NULL);
    wl_plan_free(plan);
    wirelog_program_free(program);
    return ok;
}

static void
test_successor_census_programs(void)
{
    static const char tc[] =
        ".decl e(x: int32, y: int32)\n"
        ".decl p(x: int32, y: int32)\n"
        "p(x, y) :- e(x, y).\n"
        "p(x, z) :- e(x, y), p(y, z).\n";
    static const char counted[] =
        ".decl e(x: int32, z: int32)\n"
        ".decl f(z: int32, y: int32)\n"
        ".decl c(x: int32, n: int32)\n"
        "c(x, count(y)) :- e(x, z), f(z, y).\n";
    static const char sg[] =
        ".decl par(x: int32, y: int32)\n"
        ".decl sg(x: int32, y: int32, d: int32)\n"
        "sg(x, y, 0) :- par(p, x), par(p, y), x != y.\n"
        "sg(x, y, d + 1) :- par(a, x), sg(a, b, d), par(b, y), d < 5.\n";
    a1_census_t census;

    CHECK(a1_census(tc, &census), "census: tc lowers");
    if (census.joins == 0 || census.sinks != census.joins
        || census.unknown_ops != 0)
        fprintf(stderr, "  tc: joins=%u sinks=%u unknown=%u\n",
            census.joins, census.sinks, census.unknown_ops);
    CHECK(census.joins > 0 && census.sinks == census.joins
        && census.unknown_ops == 0,
        "census: every tc JOIN feeds a relation sink");

    CHECK(a1_census(counted, &census), "census: count rule lowers");
    if (census.reduce_successors == 0 || census.unknown_ops != 0)
        fprintf(stderr, "  count: joins=%u sinks=%u reduce=%u\n",
            census.joins, census.sinks, census.reduce_successors);
    CHECK(census.reduce_successors > 0 && census.unknown_ops == 0,
        "census: a JOIN feeding a REDUCE is materializing");

    CHECK(a1_census(sg, &census), "census: sg lowers");
    if (census.tails == 0 || census.tail_sinks != census.tails
        || census.unknown_ops != 0)
        fprintf(stderr, "  sg: joins=%u tails=%u tail_sinks=%u\n",
            census.joins, census.tails, census.tail_sinks);
    CHECK(census.tails > 0 && census.tail_sinks == census.tails
        && census.unknown_ops == 0,
        "census: a JOIN -> FILTER* -> MAP tail feeds a relation sink");
}

/* A consumed tail whose output another operator reads (#1370 unit a1b). */
static void
test_consumed_tail_then_materializing_successor(void)
{
    static const uint32_t project[] = { 0, 3 };
    static uint8_t predicate[] = { WL_PLAN_EXPR_BOOL, 1 };
    static const int64_t want[] = { 0, 2, 1, 2 };

    wl_columnar_ops_test_before_map_dispose = pl_map_observer;
    wl_columnar_ops_test_before_reduce_dispose = a1_reduce_observer;
    for (int strict = 0; strict < 2; strict++) {
        wl_plan_op_t ops[4];
        wl_plan_relation_t plan;
        a1_run_t run;
        wl_col_session_t *sess = sel_session();

        CHECK(sess != NULL, "consumed-tail fixture");
        if (!sess)
            continue;
        memset(&plan, 0, sizeof(plan));
        memset(ops, 0, sizeof(ops));
        a1_join(&ops[0], "right", WL_DELTA_AUTO);
        ops[1].op = WL_PLAN_OP_FILTER;
        ops[1].filter_expr = (wl_plan_expr_buffer_t){ predicate,
                                                      sizeof(predicate) };
        ops[2].op = WL_PLAN_OP_MAP;
        ops[2].project_indices = project;
        ops[2].project_count = 2;
        a1_count_by_k(&ops[3]);
        plan.ops = ops;
        plan.op_count = 4;
        sess->join_batch_strict = strict != 0;
        pl_observe_reset();
        run = a1_eval(sess, &plan, SEL_BATCH_BYTES, NULL, NULL);
        if (!strict) {
            if (!a1_rows_are(&run, 2, want, 2) || pl_map_calls != 2)
                a1_report("consumed tail -> REDUCE", &run);
            CHECK(a1_rows_are(&run, 2, want, 2) && pl_map_calls == 2
                && a1_reduce_calls == 1,
                "without strict mode a consumed tail feeds the REDUCE");
            CHECK(sess->join_batch_fallback_count == 0,
                "without strict mode a consumed tail records nothing");
        } else {
            if (run.rc != ENOTSUP || pl_map_calls != 0)
                fprintf(stderr, "  strict consumed tail: rc=%d maps=%u\n",
                    run.rc, pl_map_calls);
            CHECK(run.rc == ENOTSUP && run.left_kept && pl_map_calls == 0
                && a1_reduce_calls == 0,
                "strict mode refuses a consumed tail that feeds a REDUCE "
                "before the JOIN runs");
            CHECK(sess->join_batch_fallback_count == 1
                && sess->join_batch_last_reason
                == COL_JOIN_BATCH_EXCLUDED_PIPELINE,
                "the strict refusal records pipeline-not-consumable once");
        }
        pipeline_session_destroy(sess);
    }

    /* The same tail at the end of the plan is still consumed under strict
     * mode: the check follows the tail's output, not its first operator. */
    {
        static const int64_t want_rows[] = {
            0, 100, 0, 101, 1, 200, 1, 201,
        };
        wl_plan_op_t ops[3];
        wl_plan_relation_t plan;
        a1_run_t run;
        wl_col_session_t *sess = sel_session();

        CHECK(sess != NULL, "strict consumed-tail sink fixture");
        if (sess) {
            memset(&plan, 0, sizeof(plan));
            memset(ops, 0, sizeof(ops));
            a1_join(&ops[0], "right", WL_DELTA_AUTO);
            ops[1].op = WL_PLAN_OP_FILTER;
            ops[1].filter_expr = (wl_plan_expr_buffer_t){ predicate,
                                                          sizeof(predicate) };
            ops[2].op = WL_PLAN_OP_MAP;
            ops[2].project_indices = project;
            ops[2].project_count = 2;
            plan.ops = ops;
            plan.op_count = 3;
            sess->join_batch_strict = true;
            pl_observe_reset();
            run = a1_eval(sess, &plan, SEL_BATCH_BYTES, NULL, NULL);
            if (!a1_rows_are(&run, 2, want_rows, 4) || pl_map_calls != 2)
                a1_report("strict consumed tail at the end", &run);
            CHECK(a1_rows_are(&run, 2, want_rows, 4) && pl_map_calls == 2
                && sess->join_batch_fallback_count == 0,
                "strict mode still consumes a tail whose output reaches "
                "the end of the plan");
            pipeline_session_destroy(sess);
        }
    }
    pl_observe_reset();
    wl_columnar_ops_test_before_map_dispose = NULL;
    wl_columnar_ops_test_before_reduce_dispose = NULL;
}

/* ---- FILTER-only tails and the longest consumable prefix (a2b1) ------- */

static uint32_t a2_filter_calls;
static uint32_t a2_filter_max_rows;

static void
a2_filter_observer(eval_stack_t *stack, eval_entry_t *entry)
{
    (void)stack;
    a2_filter_calls++;
    if (entry && entry->rel && entry->rel->nrows > a2_filter_max_rows)
        a2_filter_max_rows = entry->rel->nrows;
}

static void
a2_observe_reset(void)
{
    a2_filter_calls = 0;
    a2_filter_max_rows = 0;
    pl_observe_reset();
}

/* col3 >= 101 over the JOIN output (k, v, k, r). */
static uint8_t a2_r_ge_101[] = {
    PL_VAR('3'), PL_INT(101), WL_PLAN_EXPR_CMP_GTE,
};
/* col1 >= 101 over MAP[1,3] output (v, r). */
static uint8_t a2_mapped_r_ge_101[] = {
    PL_VAR('1'), PL_INT(101), WL_PLAN_EXPR_CMP_GTE,
};

static void
test_tail_grammar_preflight(void)
{
    enum { F_NUM = 1, F_EXT, F_MAT, M_PROJ, M_STR, R_OP };
    static const char *const keys[] = { "col0" };
    static const uint32_t project[] = { 0 };
    static uint8_t ext[] = {
        WL_PLAN_EXPR_EXTENSION_CALL, 1, 0, 'f', 0, 0, 0, 0
    };
    static uint8_t str[] = { WL_PLAN_EXPR_CONST_STR, 1, 0, 's' };
    static const struct {
        int ops[3];
        uint32_t n;
        wl_columnar_join_pipeline_eligibility_t want;
        uint32_t want_end;
        const char *name;
    } rows[] = {
        { { F_NUM }, 1, WL_COLUMNAR_JOIN_PIPELINE_ELIGIBLE, 1, "FILTER" },
        { { F_NUM, F_NUM }, 2, WL_COLUMNAR_JOIN_PIPELINE_ELIGIBLE, 2,
          "FILTER FILTER" },
        { { F_NUM, M_PROJ }, 2, WL_COLUMNAR_JOIN_PIPELINE_ELIGIBLE, 2,
          "FILTER MAP" },
        { { M_PROJ, F_NUM }, 2, WL_COLUMNAR_JOIN_PIPELINE_ELIGIBLE, 1,
          "MAP FILTER" },
        { { F_NUM, F_EXT, M_PROJ }, 3, WL_COLUMNAR_JOIN_PIPELINE_ELIGIBLE, 1,
          "FILTER FILTER(ext) MAP" },
        { { F_NUM, M_STR }, 2, WL_COLUMNAR_JOIN_PIPELINE_ELIGIBLE, 1,
          "FILTER MAP(string)" },
        { { F_NUM, R_OP }, 2, WL_COLUMNAR_JOIN_PIPELINE_ELIGIBLE, 1,
          "FILTER REDUCE" },
        { { F_EXT }, 1, WL_COLUMNAR_JOIN_PIPELINE_EXCLUDED_FILTER,
          UINT32_MAX, "FILTER(ext)" },
        { { F_MAT }, 1, WL_COLUMNAR_JOIN_PIPELINE_EXCLUDED_FILTER,
          UINT32_MAX, "FILTER(materialized)" },
        { { M_STR }, 1, WL_COLUMNAR_JOIN_PIPELINE_EXCLUDED_MAP, UINT32_MAX,
          "MAP(string)" },
        { { R_OP }, 1, WL_COLUMNAR_JOIN_PIPELINE_EXCLUDED_SHAPE, UINT32_MAX,
          "REDUCE" },
        { { 0 }, 0, WL_COLUMNAR_JOIN_PIPELINE_EXCLUDED_SHAPE, UINT32_MAX,
          "end of plan" },
    };
    wl_plan_expr_buffer_t str_exprs[] = { { str, sizeof(str) } };
    wl_col_session_t sess;

    memset(&sess, 0, sizeof(sess));
    sess.join_batch_bytes = 4096;
    for (size_t r = 0; r < sizeof(rows) / sizeof(rows[0]); r++) {
        wl_plan_op_t ops[4];
        wl_plan_relation_t plan;
        uint32_t tail_end = 0;
        wl_columnar_join_pipeline_eligibility_t got;

        memset(ops, 0, sizeof(ops));
        memset(&plan, 0, sizeof(plan));
        ops[0].op = WL_PLAN_OP_JOIN;
        ops[0].right_relation = "right";
        ops[0].left_keys = keys;
        ops[0].right_keys = keys;
        ops[0].key_count = 1;
        for (uint32_t i = 0; i < rows[r].n; i++) {
            wl_plan_op_t *op = &ops[i + 1u];
            switch (rows[r].ops[i]) {
            case F_NUM:
            case F_MAT:
                op->op = WL_PLAN_OP_FILTER;
                op->filter_expr = (wl_plan_expr_buffer_t){
                    a2_r_ge_101, sizeof(a2_r_ge_101)
                };
                op->materialized = rows[r].ops[i] == F_MAT;
                break;
            case F_EXT:
                op->op = WL_PLAN_OP_FILTER;
                op->filter_expr = (wl_plan_expr_buffer_t){ ext, sizeof(ext) };
                break;
            case M_PROJ:
            case M_STR:
                op->op = WL_PLAN_OP_MAP;
                op->project_indices = project;
                op->project_count = 1;
                if (rows[r].ops[i] == M_STR) {
                    op->map_exprs = str_exprs;
                    op->map_expr_count = 1;
                }
                break;
            default:
                op->op = WL_PLAN_OP_REDUCE;
                break;
            }
        }
        plan.ops = ops;
        plan.op_count = rows[r].n + 1u;
        got = wl_columnar_join_pipeline_preflight(&plan, 0, &sess,
                &tail_end);
        if (got != rows[r].want || tail_end != rows[r].want_end)
            fprintf(stderr, "  JOIN %s: verdict %d end %u, want %d end %u\n",
                rows[r].name, (int)got, tail_end, (int)rows[r].want,
                rows[r].want_end);
        CHECK(got == rows[r].want && tail_end == rows[r].want_end,
            "the tail is the longest consumable prefix after the JOIN");
    }
}

/* JOIN -> FILTER(col3 >= 101) -> CONCAT over an empty 4-column base, or
 * JOIN -> FILTER(col3 >= 101) at the end of the plan. */
static void
a2_filter_plan(wl_plan_op_t ops[3], wl_plan_relation_t *plan, bool concat)
{
    memset(ops, 0, 3u * sizeof(ops[0]));
    memset(plan, 0, sizeof(*plan));
    a1_join(&ops[0], "right", WL_DELTA_AUTO);
    ops[1].op = WL_PLAN_OP_FILTER;
    ops[1].filter_expr = (wl_plan_expr_buffer_t){ a2_r_ge_101,
                                                  sizeof(a2_r_ge_101) };
    ops[2].op = WL_PLAN_OP_CONCAT;
    plan->ops = ops;
    plan->op_count = concat ? 3u : 2u;
}

static const int64_t a2_filter_want[] = {
    0, 10, 0, 101, 1, 20, 1, 200, 1, 20, 1, 201,
};

static void
test_filter_only_tail_matches_oracle(void)
{
    wl_columnar_filter_test_before_filter_dispose = a2_filter_observer;
    for (int concat = 0; concat < 2; concat++) {
        for (int knob = 0; knob < 2; knob++) {
            for (int strict = 0; strict < 2; strict++) {
                wl_plan_op_t ops[3];
                wl_plan_relation_t plan;
                a1_run_t run;
                wl_col_session_t *sess = sel_session();

                CHECK(sess != NULL, "FILTER-only tail fixture");
                if (!sess)
                    continue;
                a2_filter_plan(ops, &plan, concat != 0);
                sess->join_batch_strict = strict != 0;
                a2_observe_reset();
                run = a1_eval(sess, &plan, knob ? SEL_BATCH_BYTES : 0,
                        concat ? a1_empty("base", 4) : NULL, NULL);
                if (!a1_rows_are(&run, 4, a2_filter_want, 3)
                    || (knob && (a2_filter_calls != 2
                    || a2_filter_max_rows > 2))
                    || sess->join_batch_fallback_count != 0) {
                    a1_report(concat ? "JOIN FILTER CONCAT" : "JOIN FILTER",
                        &run);
                    fprintf(stderr, "  knob=%d strict=%d filters=%u max=%u "
                        "fallbacks=%u\n", knob, strict, a2_filter_calls,
                        a2_filter_max_rows, sess->join_batch_fallback_count);
                }
                CHECK(a1_rows_are(&run, 4, a2_filter_want, 3),
                    "a FILTER-only tail returns the filtered join rows");
                CHECK(!knob || (a2_filter_calls == 2
                    && a2_filter_max_rows <= 2),
                    "a FILTER-only tail is filtered batch by batch");
                CHECK(sess->join_batch_fallback_count == 0,
                    "a FILTER-only tail feeding a relation sink records "
                    "nothing");
                pipeline_session_destroy(sess);
            }
        }
    }
    wl_columnar_filter_test_before_filter_dispose = NULL;
    a2_observe_reset();
}

static void
test_map_ends_the_tail_before_a_filter(void)
{
    static const uint32_t project[] = { 1, 3 };
    static const int64_t want[] = { 10, 101, 20, 200, 20, 201 };

    wl_columnar_filter_test_before_filter_dispose = a2_filter_observer;
    wl_columnar_ops_test_before_map_dispose = pl_map_observer;
    for (int strict = 0; strict < 2; strict++) {
        wl_plan_op_t ops[4];
        wl_plan_relation_t plan;
        a1_run_t run;
        wl_col_session_t *sess = sel_session();

        CHECK(sess != NULL, "MAP-then-FILTER fixture");
        if (!sess)
            continue;
        memset(ops, 0, sizeof(ops));
        memset(&plan, 0, sizeof(plan));
        a1_join(&ops[0], "right", WL_DELTA_AUTO);
        ops[1].op = WL_PLAN_OP_MAP;
        ops[1].project_indices = project;
        ops[1].project_count = 2;
        ops[2].op = WL_PLAN_OP_FILTER;
        ops[2].filter_expr = (wl_plan_expr_buffer_t){
            a2_mapped_r_ge_101, sizeof(a2_mapped_r_ge_101)
        };
        ops[3].op = WL_PLAN_OP_CONCAT;
        plan.ops = ops;
        plan.op_count = 4;
        sess->join_batch_strict = strict != 0;
        a2_observe_reset();
        run = a1_eval(sess, &plan, SEL_BATCH_BYTES, a1_empty("base", 2),
                NULL);
        if (!strict) {
            if (!a1_rows_are(&run, 2, want, 3) || pl_map_calls != 2
                || a2_filter_calls != 1)
                fprintf(stderr, "  MAP then FILTER: rc=%d maps=%u "
                    "filters=%u\n", run.rc, pl_map_calls, a2_filter_calls);
            CHECK(a1_rows_are(&run, 2, want, 3) && pl_map_calls == 2
                && a2_filter_calls == 1,
                "a MAP ends the tail and the FILTER after it runs once");
        } else {
            CHECK(run.rc == ENOTSUP && run.left_kept,
                "strict mode refuses a MAP tail whose output a FILTER reads");
        }
        pipeline_session_destroy(sess);
    }
    wl_columnar_ops_test_before_map_dispose = NULL;
    wl_columnar_filter_test_before_filter_dispose = NULL;
    a2_observe_reset();
}

#define A2_SCHEMA_COLS 8u

/* The published relation's schema, copied before its session goes. */
typedef struct {
    uint32_t ncols;
    bool timestamps;
    bool typed;
    char names[A2_SCHEMA_COLS][16];
    wirelog_column_type_t types[A2_SCHEMA_COLS];
} a2_schema_t;

static bool
a2_same_schema(const a2_schema_t *a, const a2_schema_t *b)
{
    if (a->ncols != b->ncols || a->ncols > A2_SCHEMA_COLS
        || a->timestamps != b->timestamps || a->typed != b->typed)
        return false;
    for (uint32_t c = 0; c < a->ncols; c++) {
        if (strcmp(a->names[c], b->names[c]) != 0)
            return false;
        if (a->typed && a->types[c] != b->types[c])
            return false;
    }
    return true;
}

/* Evaluate JOIN -> FILTER and record the published relation's schema. */
static int
a2_filter_output(uint32_t batch_bytes, bool timestamped_left,
    a2_schema_t *schema)
{
    static const char *const left_names[] = { "k", "v" };
    static const int64_t left_rows[] = { 0, 10, 1, 20 };
    wl_plan_op_t ops[3];
    wl_plan_relation_t plan;
    eval_stack_t stack;
    wl_col_session_t *sess = sel_session();
    col_rel_t *left = pipeline_relation("left", left_names, 2, left_rows, 2);
    int rc = ENOMEM;

    memset(schema, 0, sizeof(*schema));
    eval_stack_init(&stack);
    if (sess && left)
        rc = timestamped_left ? col_rel_enable_timestamps(left) : 0;
    if (rc == 0)
        rc = eval_stack_push_delta(&stack, left, true, false);
    if (rc != 0) {
        col_rel_destroy(left);
        pipeline_session_destroy(sess);
        return rc;
    }
    a2_filter_plan(ops, &plan, false);
    sess->join_batch_bytes = batch_bytes;
    rc = col_eval_relation_plan(&plan, &stack, sess);
    if (rc == 0 && stack.top == 1 && stack.items[0].rel
        && stack.items[0].rel->ncols <= A2_SCHEMA_COLS) {
        const col_rel_t *out = stack.items[0].rel;
        schema->ncols = out->ncols;
        schema->timestamps = out->timestamps != NULL;
        schema->typed = out->column_types != NULL;
        for (uint32_t c = 0; c < out->ncols; c++) {
            if (out->col_names && out->col_names[c])
                snprintf(schema->names[c], sizeof(schema->names[c]), "%s",
                    out->col_names[c]);
            if (out->column_types)
                schema->types[c] = out->column_types[c];
        }
    } else if (rc == 0) {
        rc = EINVAL;
    }
    (void)eval_stack_drain(&stack);
    pipeline_session_destroy(sess);
    return rc;
}

static void
test_filter_tail_output_parity(void)
{
    wl_columnar_filter_test_before_filter_dispose = a2_filter_observer;
    for (int ts = 0; ts < 2; ts++) {
        a2_schema_t off;
        a2_schema_t on;
        int off_rc = a2_filter_output(0, ts != 0, &off);
        int on_rc;

        a2_observe_reset();
        on_rc = a2_filter_output(SEL_BATCH_BYTES, ts != 0, &on);
        if (off_rc != 0 || on_rc != 0 || !a2_same_schema(&off, &on)
            || a2_filter_calls < 2)
            fprintf(stderr, "  parity ts=%d: rc %d/%d ncols %u/%u "
                "filters=%u\n", ts, off_rc, on_rc, off.ncols, on.ncols,
                a2_filter_calls);
        CHECK(off_rc == 0 && on_rc == 0 && off.ncols == 4
            && a2_same_schema(&off, &on),
            "a FILTER-ending tail publishes the sequential FILTER's schema");
        /* A timestamped left widens the join row, so 64 bytes hold one
         * row per batch there; either way the tail ran per batch. */
        CHECK(a2_filter_calls >= 2,
            "the parity run consumed the FILTER tail");
    }
    wl_columnar_filter_test_before_filter_dispose = NULL;
    a2_observe_reset();
}

/* ---- MAP-ending tail schema (knob gate, c2ca4fb8) ---------------------
 * The sequential MAP publishes the column types its expressions and
 * projections give its input.  A MAP-ending pipeline must publish the same
 * schema: an untyped FLOAT result cannot be merged into a FLOAT head. */

typedef enum {
    M4_PROJECT,     /* JOIN -> MAP[3]: one FLOAT projection */
    M4_EXPRESSION,  /* JOIN -> MAP[col1 + 1, 3]: an INT64 expression */
    M4_STAGE,       /* JOIN -> SEMIJOIN[1, 3] -> MAP[1]: a reordering stage */
    M4_NO_MATCH,    /* as M4_PROJECT with no matching key: no batch */
    M4_UNTYPED,     /* as M4_PROJECT over untyped inputs */
    M4_SHAPES
} m4_shape_t;

#define M4_MAX_ROWS 8u

typedef struct {
    int rc;
    a2_schema_t schema;
    char name[32];
    uint32_t nrows;
    int64_t rows[M4_MAX_ROWS][2];
    int append_rc;
} m4_run_t;

static uint8_t m4_v_plus_one[] = {
    PL_VAR('1'), PL_INT(1), WL_PLAN_EXPR_ARITH_ADD
};

static col_rel_t *
m4_relation(const char *name, const char *const *columns, uint32_t ncols,
    const int64_t *rows, uint32_t nrows, const wirelog_column_type_t *types)
{
    col_rel_t *rel = pipeline_relation(name, columns, ncols, NULL, 0);
    if (rel && types && col_rel_set_column_types(rel, types, ncols) != 0) {
        col_rel_destroy(rel);
        return NULL;
    }
    for (uint32_t i = 0; rel && i < nrows; i++) {
        if (col_rel_append_row(rel, rows + i * ncols) != 0) {
            col_rel_destroy(rel);
            return NULL;
        }
    }
    return rel;
}

static int
m4_row_cmp(const void *a, const void *b)
{
    const int64_t *x = (const int64_t *)a;
    const int64_t *y = (const int64_t *)b;
    for (uint32_t c = 0; c < 2; c++) {
        if (x[c] != y[c])
            return x[c] < y[c] ? -1 : 1;
    }
    return 0;
}

/* Evaluate the @shape plan with @batch_bytes and copy what it published. */
static m4_run_t
m4_map_output(m4_shape_t shape, uint32_t batch_bytes)
{
    static const char *const kv[] = { "k", "v" };
    static const char *const kr[] = { "k", "r" };
    static const char *const k_only[] = { "k" };
    static const char *const join_key[] = { "k" };
    static const char *const stage_key[] = { "col0" };
    static const uint32_t map_project[] = { 3 };
    static const uint32_t mixed_project[] = { 0, 3 };
    static const uint32_t stage_project[] = { 1, 3 };
    static const uint32_t after_stage[] = { 1 };
    static const wirelog_column_type_t float_int[] = {
        WIRELOG_TYPE_FLOAT, WIRELOG_TYPE_INT64
    };
    static const wirelog_column_type_t float_float[] = {
        WIRELOG_TYPE_FLOAT, WIRELOG_TYPE_FLOAT
    };
    static const wirelog_column_type_t float_one[] = { WIRELOG_TYPE_FLOAT };
    bool typed = shape != M4_UNTYPED;
    int64_t half = wl_columnar_float_to_bits(0.5);
    int64_t one_half = wl_columnar_float_to_bits(1.5);
    int64_t miss = wl_columnar_float_to_bits(9.5);
    int64_t right_rows[] = {
        half, wl_columnar_float_to_bits(10.5),
        half, wl_columnar_float_to_bits(11.5),
        half, wl_columnar_float_to_bits(12.5),
        one_half, wl_columnar_float_to_bits(20.5)
    };
    int64_t left_rows[] = {
        shape == M4_NO_MATCH ? miss : half, 7,
        shape == M4_NO_MATCH ? miss : one_half, 8
    };
    int64_t stage_rows[] = { half };
    wl_plan_expr_buffer_t exprs[2] = {
        { m4_v_plus_one, sizeof(m4_v_plus_one) }, { NULL, 0 }
    };
    wl_plan_op_t ops[3];
    wl_plan_relation_t plan = { .ops = ops, .op_count = 2 };
    wl_col_session_t *sess = pipeline_session();
    col_rel_t *right = m4_relation("right", kr, 2, right_rows, 4,
            typed ? float_float : NULL);
    col_rel_t *stage = m4_relation("S", k_only, 1, stage_rows, 1,
            typed ? float_one : NULL);
    col_rel_t *left = m4_relation("left", kv, 2, left_rows, 2,
            typed ? float_int : NULL);
    eval_stack_t stack;
    m4_run_t run;

    memset(&run, 0, sizeof(run));
    run.rc = ENOMEM;
    run.append_rc = -1;
    eval_stack_init(&stack);
    if (!sess || !right || !stage || !left
        || session_add_rel(sess, right) != 0) {
        col_rel_destroy(right);
        col_rel_destroy(stage);
        col_rel_destroy(left);
        pipeline_session_destroy(sess);
        return run;
    }
    if (session_add_rel(sess, stage) != 0) {
        col_rel_destroy(stage);
        col_rel_destroy(left);
        pipeline_session_destroy(sess);
        return run;
    }
    if (!col_session_get_arrangement(&sess->base, "right",
        (const uint32_t[]){ 0 }, 1)
        || eval_stack_push_delta(&stack, left, true, false) != 0) {
        col_rel_destroy(left);
        pipeline_session_destroy(sess);
        return run;
    }
    memset(ops, 0, sizeof(ops));
    ops[0] = (wl_plan_op_t){ .op = WL_PLAN_OP_JOIN, .right_relation = "right",
                             .left_keys = join_key, .right_keys = join_key,
                             .key_count = 1 };
    ops[1] = (wl_plan_op_t){ .op = WL_PLAN_OP_MAP, .project_count = 1,
                             .project_indices = map_project };
    if (shape == M4_EXPRESSION) {
        ops[1].map_exprs = exprs;
        ops[1].map_expr_count = 2;
        ops[1].project_count = 2;
        ops[1].project_indices = mixed_project;
    } else if (shape == M4_STAGE) {
        ops[1] = (wl_plan_op_t){ .op = WL_PLAN_OP_SEMIJOIN,
                                 .right_relation = "S",
                                 .left_keys = stage_key,
                                 .right_keys = k_only, .key_count = 1,
                                 .project_count = 2,
                                 .project_indices = stage_project };
        ops[2] = (wl_plan_op_t){ .op = WL_PLAN_OP_MAP, .project_count = 1,
                                 .project_indices = after_stage };
        plan.op_count = 3;
    }
    sess->join_batch_bytes = batch_bytes;
    run.rc = col_eval_relation_plan(&plan, &stack, sess);
    if (run.rc == 0 && stack.top == 1 && stack.items[0].rel
        && stack.items[0].rel->ncols <= 2
        && stack.items[0].rel->nrows <= M4_MAX_ROWS) {
        const col_rel_t *out = stack.items[0].rel;
        run.schema.ncols = out->ncols;
        run.schema.timestamps = out->timestamps != NULL;
        run.schema.typed = out->column_types != NULL;
        for (uint32_t c = 0; c < out->ncols; c++) {
            if (out->col_names && out->col_names[c])
                snprintf(run.schema.names[c], sizeof(run.schema.names[c]),
                    "%s", out->col_names[c]);
            if (out->column_types)
                run.schema.types[c] = out->column_types[c];
        }
        snprintf(run.name, sizeof(run.name), "%s",
            out->name ? out->name : "");
        run.nrows = out->nrows;
        for (uint32_t r = 0; r < out->nrows; r++)
            for (uint32_t c = 0; c < out->ncols; c++)
                run.rows[r][c] = out->columns[c][r];
        qsort(run.rows, run.nrows, sizeof(run.rows[0]), m4_row_cmp);
        if (shape == M4_PROJECT) {
            /* The published relation must merge into a FLOAT head. */
            col_rel_t *head = m4_relation("head", k_only, 1, NULL, 0,
                    float_one);
            run.append_rc = head ? col_rel_append_all(head, out, NULL)
                : ENOMEM;
            col_rel_destroy(head);
        }
    } else if (run.rc == 0) {
        run.rc = EINVAL;
    }
    (void)eval_stack_drain(&stack);
    pipeline_session_destroy(sess);
    return run;
}

static void
test_map_tail_output_parity(void)
{
    static const wirelog_column_type_t want_first[M4_SHAPES] = {
        WIRELOG_TYPE_FLOAT, WIRELOG_TYPE_INT64, WIRELOG_TYPE_FLOAT,
        WIRELOG_TYPE_FLOAT, WIRELOG_TYPE_INT64
    };
    static const uint32_t want_rows[M4_SHAPES] = { 4, 4, 3, 0, 4 };

    wl_columnar_ops_test_before_map_dispose = pl_map_observer;
    for (int shape = 0; shape < M4_SHAPES; shape++) {
        m4_run_t off;
        m4_run_t on;
        bool same_rows;

        pl_observe_reset();
        off = m4_map_output((m4_shape_t)shape, 0);
        pl_observe_reset();
        on = m4_map_output((m4_shape_t)shape, SEL_BATCH_BYTES);
        same_rows = on.nrows == off.nrows
            && memcmp(on.rows, off.rows, sizeof(on.rows)) == 0;
        if (off.rc != 0 || on.rc != 0 || !a2_same_schema(&off.schema,
            &on.schema) || !off.schema.typed || !same_rows
            || strcmp(on.name, "$join_pipeline") != 0)
            fprintf(stderr, "  map parity shape %d: rc %d/%d typed %d/%d "
                "type0 %d/%d rows %u/%u name %s maps=%u\n", shape, off.rc,
                on.rc, off.schema.typed, on.schema.typed,
                (int)off.schema.types[0], (int)on.schema.types[0],
                off.nrows, on.nrows, on.name, pl_map_calls);
        CHECK(off.rc == 0 && on.rc == 0 && off.schema.typed
            && off.schema.types[0] == want_first[shape]
            && a2_same_schema(&off.schema, &on.schema),
            "a MAP-ending tail publishes the sequential MAP's schema");
        CHECK(same_rows && on.nrows == want_rows[shape],
            "a MAP-ending tail publishes the sequential MAP's rows");
        /* The sequential path publishes $map; with no batch the MAP never
        * runs, so the name alone shows the pipeline consumed the tail. */
        CHECK(strcmp(on.name, "$join_pipeline") == 0
            && (shape == M4_NO_MATCH || pl_map_calls >= 2),
            "the parity run consumed the MAP tail");
        if (shape == M4_PROJECT)
            CHECK(on.append_rc == 0 && off.append_rc == 0,
                "a FLOAT MAP-ending tail merges into a FLOAT relation");
    }
    wl_columnar_ops_test_before_map_dispose = NULL;
    pl_observe_reset();
}

static void
test_filter_tail_budget_sweep(void)
{
    uint32_t denied = 0;
    uint32_t completed = 0;

    for (uint64_t budget = 512; budget <= 24u * 1024u; budget += 512) {
        wl_columnar_memory_governor_ref_t *governor = a1_governor(budget);
        wl_col_session_t *sess = governor ? sel_session() : NULL;
        wl_plan_op_t ops[3];
        wl_plan_relation_t plan;
        a1_run_t run;

        if (!sess) {
            CHECK(false, "FILTER tail budget fixture");
            if (governor)
                wl_columnar_memory_governor_ref_release(governor);
            continue;
        }
        sess->memory_governor = governor;
        a2_filter_plan(ops, &plan, false);
        run = a1_eval(sess, &plan, SEL_BATCH_BYTES, NULL, NULL);
        if (run.rc == ENOSPC) {
            denied++;
            if (!run.left_kept || a1_reserved(governor) != 0)
                fprintf(stderr, "  budget %llu: top=%u kept=%d reserved=%llu\n",
                    (unsigned long long)budget, run.stack_top,
                    (int)run.left_kept,
                    (unsigned long long)a1_reserved(governor));
            CHECK(run.left_kept && a1_reserved(governor) == 0,
                "a denied FILTER tail keeps the left input and leaks nothing");
        } else {
            completed++;
            CHECK(a1_rows_are(&run, 4, a2_filter_want, 3),
                "a FILTER tail that fits its budget returns the oracle");
        }
        a1_fanout_session_destroy(sess);
        wl_columnar_memory_governor_ref_release(governor);
    }
    CHECK(denied > 0 && completed > 0,
        "the FILTER tail budget sweep sees both denial and completion");
}

/* ---- SEMIJOIN/ANTIJOIN probe stages in the tail (#1370 unit a2b2) ----- */

/* testlib_prod defines this under WL_TEST_JOIN_CACHE_HOOK, which this test
 * is not compiled with. */
extern bool wl_columnar_join_test_last_semijoin_parallel_admitted;

static const char *const a3_stage_names[] = { "a", "b" };
static const char *const a3_col3[] = { "col3" };
static const char *const a3_col1[] = { "col1" };
static const char *const a3_a[] = { "a" };

/* sel_session plus S(a,b) = {(101,0),(200,0)} and N(a,b) = {(101,0)}. */
static wl_col_session_t *
a3_session(bool with_s)
{
    static const int64_t s_rows[] = { 101, 0, 200, 0 };
    static const int64_t n_rows[] = { 101, 0 };
    wl_col_session_t *sess = sel_session();
    col_rel_t *s = with_s
        ? pipeline_relation("S", a3_stage_names, 2, s_rows, 2) : NULL;
    col_rel_t *n = pipeline_relation("N", a3_stage_names, 2, n_rows, 1);

    if (!sess || (with_s && (!s || session_add_rel(sess, s) != 0))) {
        if (!sess || s)
            col_rel_destroy(s);
        col_rel_destroy(n);
        pipeline_session_destroy(sess);
        return NULL;
    }
    if (!n || session_add_rel(sess, n) != 0) {
        col_rel_destroy(n);
        pipeline_session_destroy(sess);
        return NULL;
    }
    return sess;
}

/* sel_session plus S(a,b) = {(101,0),(200,0)}, with no N. */
static wl_col_session_t *
a3_session_s_only(void)
{
    static const int64_t s_rows[] = { 101, 0, 200, 0 };
    wl_col_session_t *sess = sel_session();
    col_rel_t *s = pipeline_relation("S", a3_stage_names, 2, s_rows, 2);
    if (!sess || !s || session_add_rel(sess, s) != 0) {
        col_rel_destroy(s);
        pipeline_session_destroy(sess);
        return NULL;
    }
    return sess;
}

static void
a3_stage(wl_plan_op_t *op, wl_plan_op_type_t type, const char *right,
    const char *const *left_key)
{
    memset(op, 0, sizeof(*op));
    op->op = type;
    op->right_relation = right;
    op->left_keys = left_key;
    op->right_keys = a3_a;
    op->key_count = 1;
}

static unsigned pipeline_filter_calls;
static bool fail_filter_allocation;
extern void wl_columnar_relation_test_fail_next_metadata_alloc(void);

static void
pipeline_pressure_filter(eval_stack_t *stack, eval_entry_t *entry)
{
    (void)stack;
    (void)entry;
    ++pipeline_filter_calls;
    if (fail_filter_allocation) {
        fail_filter_allocation = false;
        wl_columnar_relation_test_fail_next_metadata_alloc();
    }
}

static void
test_pipeline_output_pressure(void)
{
    const char *const names[] = {"k", "v"};
    const int64_t row[] = {0, 10};
    const uint64_t budget = 1u << 20;
    wl_columnar_memory_governor_ref_t *g = a1_governor(budget);
    wl_col_session_t *sess = a1_fanout_session(NULL, 64);
    col_rel_t *left = pipeline_relation("left", names, 2, row, 1);
    sel_plan_t p;
    sel_plan_init(&p, WL_DELTA_FORCE_FULL);
    p.plan.op_count = 2;
    eval_stack_t stack;
    eval_stack_init(&stack);
    CHECK(g && sess && left, "pressure fixture");
    if (!g || !sess || !left) goto done;
    CHECK(!col_rel_attach_memory_governor(left, g) && !eval_stack_push(&stack,
        left, false), "attach and borrow");
    uint64_t baseline = a1_reserved(g);
    wl_columnar_filter_test_before_filter_dispose = pipeline_pressure_filter;
    bool denied_during_stream = false;
    for (uint64_t allowance = 2048; allowance <= 65536 && !denied_during_stream;
        allowance += 1024) {
        wl_columnar_memory_reservation_t peer;
        wl_columnar_memory_reservation_init(&peer);
        uint64_t bytes = budget-baseline-allowance;
        CHECK(wl_columnar_memory_reserve_checked(
                wl_columnar_memory_governor_ref_get(g), bytes,
                &peer) == WL_COLUMNAR_MEMORY_ADMISSION_OK, "hold peer");
        uint32_t next = 0;
        pipeline_filter_calls = 0;
        int rc = wl_columnar_join_pipeline_try_eval(&p.plan, 0, &stack, sess,
                &next, NULL);
        CHECK(rc == ENOSPC && sess->memory_budget_denied && next == 0
            && stack.top == 1 && stack.items[0].rel == left,
            "denial restores exact left");
        CHECK(a1_reserved(g) == baseline+bytes,
            "peer remains live after full cleanup");
        CHECK(wl_columnar_memory_rollback(&peer), "release peer");
        if (rc != ENOSPC) goto done;
        denied_during_stream = pipeline_filter_calls > 1;
    }
    CHECK(denied_during_stream, "deny after a completed batch");
    sess->memory_budget_denied = false;
    fail_filter_allocation = true;
    int rc = wl_columnar_join_pipeline_try_eval(&p.plan, 0, &stack, sess, NULL,
            NULL);
    CHECK(rc == ENOMEM && !fail_filter_allocation && !sess->memory_budget_denied
        && stack.top == 1 && stack.items[0].rel == left &&
        a1_reserved(g) == baseline,
        "physical failure retains input and refunds before retry");
    rc = wl_columnar_join_pipeline_try_eval(&p.plan, 0, &stack, sess, NULL,
            NULL);
    CHECK(rc == 1 && stack.top == 1 && stack.items[0].rel->nrows == A1_FANOUT,
        "same-input retry");
    if (rc == 1) {
        bool seen[A1_FANOUT] = {false};
        col_rel_t *out = stack.items[0].rel;
        for (uint32_t i = 0; i < out->nrows; ++i) {
            int64_t value = col_rel_get(out, i, 3);
            CHECK(value >= 0 && value < A1_FANOUT && !seen[value]
                && col_rel_get(out, i, 0) == 0 && col_rel_get(out, i, 1) == 10
                && col_rel_get(out, i, 2) == 0, "retry fanout pairs");
            if (value >= 0 && value < A1_FANOUT)seen[value] = true;
        }
    }
done:
    wl_columnar_filter_test_before_filter_dispose = NULL;
    fail_filter_allocation = false;
    (void)eval_stack_drain(&stack);
    col_rel_destroy(left);
    a1_fanout_session_destroy(sess);
    if (g)CHECK(!a1_reserved(g), "all pipeline pressure credit refunded");
    wl_columnar_memory_governor_ref_release(g);
}

enum pipeline_tail_case { FILTER_TAIL, MAP_TAIL, PROBE_TAIL, PROBE_MAP_TAIL,
                          TWO_PROBES, MISSING_PROBE };
enum pipeline_budget_case { SESSION_BUDGET, LEFT_BUDGET, RIGHT_BUDGET,
                            PROBE_BUDGET };

static void
test_pipeline_output_governor(enum pipeline_tail_case tail,
    enum pipeline_budget_case owner)
{
    const char *const names[] = {"k", "v"};
    const int64_t values[] = {0, 10, 1, 20};
    wl_col_session_t *sess = a3_session(true);
    col_rel_t *left = pipeline_relation("left", names, 2, values, 2);
    wl_columnar_memory_governor_ref_t *g = a1_governor(1u << 24);
    wl_columnar_memory_governor_ref_t *other = a1_governor(1u << 24);
    sel_plan_t p;
    sel_plan_init(&p, WL_DELTA_FORCE_FULL);
    if (tail == FILTER_TAIL) p.plan.op_count = 2;
    if (tail >= PROBE_TAIL) {
        a3_stage(&p.ops[1], WL_PLAN_OP_SEMIJOIN, "S", a3_col3);
        if (tail == PROBE_TAIL) p.plan.op_count = 2;
    }
    if (tail == TWO_PROBES) a3_stage(&p.ops[2], WL_PLAN_OP_ANTIJOIN, "N",
            a3_col3);
    if (tail == MISSING_PROBE) {
        sel_plan_init(&p, WL_DELTA_FORCE_FULL);
        a3_stage(&p.ops[2], WL_PLAN_OP_SEMIJOIN, "missing", a3_col3);
    }
    CHECK(sess && left && g && other, "pipeline governor fixture");
    if (!sess || !left || !g || !other) goto done;
    col_rel_t *src = owner == LEFT_BUDGET ? left : session_find_rel(sess,
            owner == RIGHT_BUDGET ? "right" : "S");
    if (owner == SESSION_BUDGET) sess->memory_governor = g;
    else CHECK(!col_rel_attach_memory_governor(src, g), "attach input budget");
    if (owner == SESSION_BUDGET || owner == LEFT_BUDGET)
        CHECK(!col_rel_attach_memory_governor(session_find_rel(sess, "right"),
            other),
            "lower priority right budget");
    if (owner < PROBE_BUDGET)
        CHECK(!col_rel_attach_memory_governor(session_find_rel(sess, "S"),
            other),
            "lower priority or unused stage budget");
    sess->join_batch_bytes = 32;
    eval_stack_t stack;
    eval_stack_init(&stack);
    CHECK(!eval_stack_push(&stack, left, false), "borrow left");
    uint32_t next = 0;
    if (owner == PROBE_BUDGET && tail == PROBE_MAP_TAIL) {
        wl_columnar_memory_reservation_t peer;
        wl_columnar_memory_reservation_init(&peer);
        uint64_t base = a1_reserved(g), bytes = (1u << 24) - base - 1;
        CHECK(wl_columnar_memory_reserve_checked(
                wl_columnar_memory_governor_ref_get(g),
                bytes, &peer) == WL_COLUMNAR_MEMORY_ADMISSION_OK,
            "hold later probe budget");
        /* A strict materializing successor is authoritative even when the
         * probe's governor cannot admit a stage descriptor. */
        wl_plan_op_t saved = p.ops[2];
        p.ops[2].op = WL_PLAN_OP_REDUCE;
        sess->join_batch_strict = true;
        int refused = wl_columnar_join_pipeline_try_eval(&p.plan, 0, &stack,
                sess, &next, NULL);
        CHECK(refused == ENOTSUP && !sess->memory_budget_denied && !next
            && stack.top == 1 && stack.items[0].rel == left
            && a1_reserved(g) == base + bytes,
            "strict refusal precedes stage allocation");
        sess->join_batch_strict = false;
        p.ops[2] = saved;
        int denied = wl_columnar_join_pipeline_try_eval(&p.plan, 0, &stack,
                sess, &next, NULL);
        CHECK(denied == ENOSPC && sess->memory_budget_denied && !next &&
            stack.top == 1 && stack.items[0].rel == left &&
            a1_reserved(g) == base + bytes,
            "later probe denial restores input with peer held");
        CHECK(wl_columnar_memory_rollback(&peer), "restore later probe budget");
    }
    if ((owner == LEFT_BUDGET && tail == FILTER_TAIL)
        || (owner == PROBE_BUDGET && tail == PROBE_MAP_TAIL)) {
        uint64_t base = a1_reserved(g);
        extern bool wl_columnar_join_test_fail_next_key_scratch_alloc;
        sess->memory_budget_denied = false;
        wl_columnar_join_test_fail_next_key_scratch_alloc = true;
        int failed = wl_columnar_join_pipeline_try_eval(&p.plan, 0, &stack,
                sess, &next, NULL);
        CHECK(failed == ENOMEM &&
            !wl_columnar_join_test_fail_next_key_scratch_alloc
            && !sess->memory_budget_denied && !next && stack.top == 1
            && stack.items[0].rel == left && a1_reserved(g) == base,
            "scoped key allocation failure refunds admitted setup");
        wl_columnar_join_test_fail_next_key_scratch_alloc = false;
    }
    int rc = wl_columnar_join_pipeline_try_eval(&p.plan, 0, &stack, sess, &next,
            NULL);
    CHECK(rc == 1 && next == (tail == MISSING_PROBE ? 1u : p.plan.op_count-1) &&
        stack.top == 1, "actual pipeline completion");
    if (rc == 1 && next) {
        col_rel_t *out = stack.items[0].rel;
        CHECK(out->memory_governor == g && out->retained_reserved_bytes,
            "published pipeline output uses operand budget");
        bool map = tail == MAP_TAIL || tail == PROBE_MAP_TAIL;
        bool probe = tail >= PROBE_TAIL && tail != MISSING_PROBE;
        CHECK(out->nrows == (tail == TWO_PROBES ? 1u : probe ? 2u : 4u) &&
            out->ncols == (map ? 2u : 4u) && !out->timestamps,
            "pipeline output shape");
        unsigned seen = 0;
        for (uint32_t i = 0; i < out->nrows; ++i) {
            int64_t v = col_rel_get(out, i, map ? 0 : 1),
                r = col_rel_get(out, i, map ? 1 : 3);
            unsigned bit = r == 100 ? 1u : r == 101 ? 2u : r == 200 ? 4u : r ==
                201 ? 8u : 0;
            CHECK(bit && !(seen & bit) && v == (r < 200 ? 10 : 20),
                "each qualified pair once");
            if (!map) CHECK(col_rel_get(out, i,
                    0) == (v == 20) && col_rel_get(out, i, 2) == (v == 20),
                    "both keys");
            seen |= bit;
        }
        CHECK(seen == (tail == TWO_PROBES ? 4u : probe ? 6u : 15u),
            "complete filtered or projected rows");
    }
    CHECK(!eval_stack_drain(&stack), "release result");
done:
    if (sess) sess->memory_governor = NULL;
    col_rel_destroy(left);
    pipeline_session_destroy(sess);
    if (g) CHECK(!a1_reserved(g), "complete credit refund");
    if (other) CHECK(!a1_reserved(other), "second governor refund");
    wl_columnar_memory_governor_ref_release(other);
    wl_columnar_memory_governor_ref_release(g);
}

static uint8_t a3_true[] = { WL_PLAN_EXPR_BOOL, 1 };

static void
test_stage_grammar_preflight(void)
{
    enum { SEMI_S = 1, ANTI_N, SEMI_S_PROJ, SEMI_TMP, SEMI_FILTERED,
           SEMI_NOKEY, SEMI_MAT, ANTI_NULL, F_NUM, M_PROJ, J_OP, C_OP };
    static const uint32_t project[] = { 0, 3 };
    static const struct {
        int ops[4];
        uint32_t n;
        wl_columnar_join_pipeline_eligibility_t want;
        uint32_t want_end;
        const char *name;
    } rows[] = {
        { { SEMI_S, C_OP }, 2, WL_COLUMNAR_JOIN_PIPELINE_ELIGIBLE, 1,
          "SEMI CONCAT" },
        { { ANTI_N, M_PROJ }, 2, WL_COLUMNAR_JOIN_PIPELINE_ELIGIBLE, 2,
          "ANTI MAP" },
        { { F_NUM, SEMI_S_PROJ, ANTI_N, M_PROJ }, 4,
          WL_COLUMNAR_JOIN_PIPELINE_ELIGIBLE, 4, "FILTER SEMI ANTI MAP" },
        { { SEMI_S, J_OP }, 2, WL_COLUMNAR_JOIN_PIPELINE_ELIGIBLE, 1,
          "SEMI JOIN" },
        /* Same as before a2b2: the FILTER is consumed, the SEMI is not. */
        { { F_NUM, SEMI_TMP }, 2, WL_COLUMNAR_JOIN_PIPELINE_ELIGIBLE, 1,
          "FILTER SEMI($d$S)" },
        { { SEMI_TMP }, 1, WL_COLUMNAR_JOIN_PIPELINE_EXCLUDED_SHAPE,
          UINT32_MAX, "SEMI($d$S)" },
        { { SEMI_FILTERED }, 1, WL_COLUMNAR_JOIN_PIPELINE_EXCLUDED_SHAPE,
          UINT32_MAX, "SEMI with a right filter" },
        { { SEMI_NOKEY }, 1, WL_COLUMNAR_JOIN_PIPELINE_EXCLUDED_SHAPE,
          UINT32_MAX, "SEMI without keys" },
        { { SEMI_MAT }, 1, WL_COLUMNAR_JOIN_PIPELINE_EXCLUDED_SHAPE,
          UINT32_MAX, "materialized SEMI" },
        { { ANTI_NULL }, 1, WL_COLUMNAR_JOIN_PIPELINE_EXCLUDED_SHAPE,
          UINT32_MAX, "ANTI without a relation" },
    };
    wl_col_session_t sess;

    memset(&sess, 0, sizeof(sess));
    sess.join_batch_bytes = 4096;
    for (size_t r = 0; r < sizeof(rows) / sizeof(rows[0]); r++) {
        wl_plan_op_t ops[5];
        wl_plan_relation_t plan;
        uint32_t tail_end = 0;
        wl_columnar_join_pipeline_eligibility_t got;

        memset(ops, 0, sizeof(ops));
        memset(&plan, 0, sizeof(plan));
        a1_join(&ops[0], "right", WL_DELTA_AUTO);
        for (uint32_t i = 0; i < rows[r].n; i++) {
            wl_plan_op_t *op = &ops[i + 1u];
            switch (rows[r].ops[i]) {
            case SEMI_S:
            case SEMI_S_PROJ:
            case SEMI_FILTERED:
            case SEMI_NOKEY:
            case SEMI_MAT:
                a3_stage(op, WL_PLAN_OP_SEMIJOIN, "S", a3_col3);
                if (rows[r].ops[i] == SEMI_S_PROJ) {
                    op->project_indices = project;
                    op->project_count = 2;
                } else if (rows[r].ops[i] == SEMI_FILTERED) {
                    op->right_filter_expr = (wl_plan_expr_buffer_t){
                        a3_true, sizeof(a3_true)
                    };
                } else if (rows[r].ops[i] == SEMI_NOKEY) {
                    op->key_count = 0;
                } else if (rows[r].ops[i] == SEMI_MAT) {
                    op->materialized = true;
                }
                break;
            case SEMI_TMP:
                a3_stage(op, WL_PLAN_OP_SEMIJOIN, "$d$S", a3_col3);
                break;
            case ANTI_N:
                a3_stage(op, WL_PLAN_OP_ANTIJOIN, "N", a3_col3);
                break;
            case ANTI_NULL:
                a3_stage(op, WL_PLAN_OP_ANTIJOIN, NULL, a3_col3);
                break;
            case F_NUM:
                op->op = WL_PLAN_OP_FILTER;
                op->filter_expr = (wl_plan_expr_buffer_t){ a3_true,
                                                           sizeof(a3_true) };
                break;
            case M_PROJ:
                op->op = WL_PLAN_OP_MAP;
                op->project_indices = project;
                op->project_count = 2;
                break;
            case J_OP:
                a1_join(op, "right", WL_DELTA_AUTO);
                break;
            default:
                op->op = WL_PLAN_OP_CONCAT;
                break;
            }
        }
        plan.ops = ops;
        plan.op_count = rows[r].n + 1u;
        got = wl_columnar_join_pipeline_preflight(&plan, 0, &sess,
                &tail_end);
        if (got != rows[r].want || tail_end != rows[r].want_end)
            fprintf(stderr, "  JOIN %s: verdict %d end %u, want %d end %u\n",
                rows[r].name, (int)got, tail_end, (int)rows[r].want,
                rows[r].want_end);
        CHECK(got == rows[r].want && tail_end == rows[r].want_end,
            "a consumable SEMIJOIN/ANTIJOIN stage extends the tail");
    }
}

typedef enum {
    A3_SEMI_CONCAT,     /* JOIN -> SEMI(S) -> CONCAT */
    A3_ANTI_MAP,        /* JOIN -> ANTI(N) -> MAP[0,3] */
    A3_CHAIN,           /* JOIN -> FILTER -> SEMI(S,[0,3]) -> ANTI(N,col1) */
    A3_FILTER_AFTER,    /* JOIN -> SEMI(S) -> FILTER(true) */
    A3_SEMI_PROJ_END,   /* JOIN -> SEMI(S,[0,3]) */
    A3_ANTI_END,        /* JOIN -> ANTI(N) */
} a3_shape_t;

typedef struct {
    wl_plan_op_t ops[5];
    wl_plan_relation_t plan;
    uint32_t stages;
} a3_plan_t;

static void
a3_plan_init(a3_plan_t *p, a3_shape_t shape)
{
    static const uint32_t project[] = { 0, 3 };
    uint32_t n = 0;

    memset(p, 0, sizeof(*p));
    a1_join(&p->ops[n++], "right", WL_DELTA_AUTO);
    switch (shape) {
    case A3_SEMI_CONCAT:
        a3_stage(&p->ops[n++], WL_PLAN_OP_SEMIJOIN, "S", a3_col3);
        p->ops[n++].op = WL_PLAN_OP_CONCAT;
        p->stages = 1;
        break;
    case A3_ANTI_MAP:
        a3_stage(&p->ops[n++], WL_PLAN_OP_ANTIJOIN, "N", a3_col3);
        p->ops[n].op = WL_PLAN_OP_MAP;
        p->ops[n].project_indices = project;
        p->ops[n++].project_count = 2;
        p->stages = 1;
        break;
    case A3_CHAIN:
        p->ops[n].op = WL_PLAN_OP_FILTER;
        p->ops[n++].filter_expr = (wl_plan_expr_buffer_t){ a3_true,
                                                           sizeof(a3_true) };
        a3_stage(&p->ops[n], WL_PLAN_OP_SEMIJOIN, "S", a3_col3);
        p->ops[n].project_indices = project;
        p->ops[n++].project_count = 2;
        a3_stage(&p->ops[n++], WL_PLAN_OP_ANTIJOIN, "N", a3_col1);
        p->stages = 2;
        break;
    case A3_FILTER_AFTER:
        a3_stage(&p->ops[n++], WL_PLAN_OP_SEMIJOIN, "S", a3_col3);
        p->ops[n].op = WL_PLAN_OP_FILTER;
        p->ops[n++].filter_expr = (wl_plan_expr_buffer_t){ a3_true,
                                                           sizeof(a3_true) };
        p->stages = 1;
        break;
    case A3_SEMI_PROJ_END:
        a3_stage(&p->ops[n], WL_PLAN_OP_SEMIJOIN, "S", a3_col3);
        p->ops[n].project_indices = project;
        p->ops[n++].project_count = 2;
        p->stages = 1;
        break;
    default:
        a3_stage(&p->ops[n++], WL_PLAN_OP_ANTIJOIN, "N", a3_col3);
        p->stages = 1;
        break;
    }
    p->plan.ops = p->ops;
    p->plan.op_count = n;
}

/* #2209: a probe stage whose right relation has rows but no columns fails
 * the pipeline's run-time key range check, so the tail ends before it and
 * the standalone operator refuses that right with EINVAL.  When the stage
 * directly follows the JOIN, a batch budget makes the pipeline record
 * pipeline-not-consumable first; behind a FILTER or a consumed stage the
 * pipeline consumes the shorter tail and records nothing.  Under strict
 * mode the pipeline refuses with ENOTSUP and keeps the left input, as
 * before. */
static void
test_probe_stage_nullary_right_refused(void)
{
    static const int64_t no_columns[1] = { 0 };
    static const struct {
        /* The failing stage comes first (A3_ANTI_END), behind a FILTER
         * (S in A3_CHAIN) or behind a consumed stage (N in A3_CHAIN). */
        a3_shape_t shape;
        const char *nullary;
        uint32_t budget;
        bool strict;
        int rc;
        uint32_t fallbacks;
    } cases[] = {
        { A3_ANTI_END, "N", 0, false, EINVAL, 0 },
        { A3_ANTI_END, "N", SEL_BATCH_BYTES, false, EINVAL, 1 },
        { A3_ANTI_END, "N", SEL_BATCH_BYTES, true, ENOTSUP, 1 },
        { A3_CHAIN, "S", SEL_BATCH_BYTES, false, EINVAL, 0 },
        { A3_CHAIN, "S", SEL_BATCH_BYTES, true, ENOTSUP, 1 },
        { A3_CHAIN, "N", SEL_BATCH_BYTES, false, EINVAL, 0 },
        { A3_CHAIN, "N", SEL_BATCH_BYTES, true, ENOTSUP, 1 },
    };

    for (size_t c = 0; c < sizeof(cases) / sizeof(cases[0]); c++) {
        a3_plan_t p;
        a1_run_t run;
        wl_col_session_t *sess = cases[c].shape == A3_CHAIN
            && cases[c].nullary[0] == 'S' ? a3_session(false)
            : cases[c].shape == A3_CHAIN ? a3_session_s_only()
            : sel_session();
        col_rel_t *n = col_rel_new_auto(cases[c].nullary, 0);
        if (!sess || !n || col_rel_append_row(n, no_columns) != 0
            || session_add_rel(sess, n) != 0) {
            CHECK(false, "nullary stage right fixture");
            col_rel_destroy(n);
            pipeline_session_destroy(sess);
            continue;
        }
        a3_plan_init(&p, cases[c].shape);
        sess->join_batch_strict = cases[c].strict;
        run = a1_eval(sess, &p.plan, cases[c].budget, NULL, NULL);
        if (run.rc != cases[c].rc
            || sess->join_batch_fallback_count != cases[c].fallbacks)
            fprintf(stderr, "  shape %d budget %u strict %d: rc=%d fb=%u\n",
                (int)cases[c].shape, cases[c].budget, cases[c].strict,
                run.rc, sess->join_batch_fallback_count);
        CHECK(run.rc == cases[c].rc
            && sess->join_batch_fallback_count == cases[c].fallbacks,
            "a nonempty nullary stage right is refused after the tail");
        CHECK(!cases[c].strict || run.left_kept,
            "strict mode keeps the left input");
        pipeline_session_destroy(sess);
    }
}

static void
test_probe_stage_pipeline_matches_oracle(void)
{
    static const int64_t want_semi[] = { 0, 10, 0, 101, 1, 20, 1, 200 };
    static const int64_t want_anti[] = { 0, 100, 1, 200, 1, 201 };
    static const int64_t want_chain[] = { 1, 200 };
    static const struct {
        a3_shape_t shape;
        uint32_t ncols;
        const int64_t *want;
        uint32_t nwant;
        const char *name;
    } cases[] = {
        { A3_SEMI_CONCAT, 4, want_semi, 2, "JOIN SEMI CONCAT" },
        { A3_ANTI_MAP, 2, want_anti, 3, "JOIN ANTI MAP" },
        { A3_CHAIN, 2, want_chain, 1, "JOIN FILTER SEMI ANTI" },
    };

    for (size_t c = 0; c < sizeof(cases) / sizeof(cases[0]); c++) {
        for (int knob = 0; knob < 2; knob++) {
            for (int strict = 0; strict < 2; strict++) {
                a3_plan_t p;
                a1_run_t run;
                uint32_t builds;
                uint32_t emits;
                wl_col_session_t *sess = a3_session(true);

                CHECK(sess != NULL, "probe stage fixture");
                if (!sess)
                    continue;
                a3_plan_init(&p, cases[c].shape);
                sess->join_batch_strict = strict != 0;
                builds = wl_columnar_join_test_probe_set_build_calls;
                emits = wl_columnar_join_test_probe_emits;
                run = a1_eval(sess, &p.plan, knob ? SEL_BATCH_BYTES : 0,
                        cases[c].shape == A3_SEMI_CONCAT
                        ? a1_empty("base", 4) : NULL, NULL);
                builds = wl_columnar_join_test_probe_set_build_calls - builds;
                emits = wl_columnar_join_test_probe_emits - emits;
                if (!a1_rows_are(&run, cases[c].ncols, cases[c].want,
                    cases[c].nwant)
                    || (knob && (builds != p.stages
                    || emits != 2u * p.stages))
                    || sess->join_batch_fallback_count != 0) {
                    a1_report(cases[c].name, &run);
                    fprintf(stderr, "  knob=%d strict=%d builds=%u emits=%u "
                        "fallbacks=%u\n", knob, strict, builds, emits,
                        sess->join_batch_fallback_count);
                }
                CHECK(a1_rows_are(&run, cases[c].ncols, cases[c].want,
                    cases[c].nwant),
                    "a probe-stage tail returns the oracle rows");
                CHECK(!knob || (builds == p.stages
                    && emits == 2u * p.stages),
                    "each stage builds its set once and probes every batch");
                CHECK(sess->join_batch_fallback_count == 0,
                    "a probe-stage tail feeding a relation sink records "
                    "nothing");
                pipeline_session_destroy(sess);
            }
        }
    }

    /* Two rows per worker over two workers inside one batch take the
     * parallel SEMIJOIN path, which a governed session reports. */
    {
        a3_plan_t p;
        a1_run_t run;
        wl_columnar_memory_governor_ref_t *governor = a1_governor(1u << 20);
        wl_col_session_t *sess = governor ? a3_session(true) : NULL;
        int env_rc = setenv("WIRELOG_JOIN_PAR_MIN_LEFT_ROWS", "1", 1);

        CHECK(sess && env_rc == 0, "parallel probe stage fixture");
        if (sess && env_rc == 0) {
            sess->memory_governor = governor;
            sess->num_workers = 2;
            a3_plan_init(&p, A3_SEMI_CONCAT);
            wl_columnar_join_test_last_semijoin_parallel_admitted = false;
            run = a1_eval(sess, &p.plan, 4u * 32u, a1_empty("base", 4),
                    NULL);
            CHECK(a1_rows_are(&run, 4, want_semi, 2)
                && wl_columnar_join_test_last_semijoin_parallel_admitted,
                "a parallel SEMIJOIN stage returns the oracle rows");
        }
        (void)unsetenv("WIRELOG_JOIN_PAR_MIN_LEFT_ROWS");
        a1_fanout_session_destroy(sess);
        if (governor)
            wl_columnar_memory_governor_ref_release(governor);
    }
}

/* Evaluate @shape and record the published relation's schema. */
static int
a3_stage_output(a3_shape_t shape, uint32_t batch_bytes, bool timestamped,
    a2_schema_t *schema)
{
    static const char *const left_names[] = { "k", "v" };
    static const int64_t left_rows[] = { 0, 10, 1, 20 };
    a3_plan_t p;
    eval_stack_t stack;
    wl_col_session_t *sess = a3_session(true);
    col_rel_t *left = pipeline_relation("left", left_names, 2, left_rows, 2);
    int rc = ENOMEM;

    memset(schema, 0, sizeof(*schema));
    eval_stack_init(&stack);
    if (sess && left)
        rc = timestamped ? col_rel_enable_timestamps(left) : 0;
    if (rc == 0)
        rc = eval_stack_push_delta(&stack, left, true, false);
    if (rc != 0) {
        col_rel_destroy(left);
        pipeline_session_destroy(sess);
        return rc;
    }
    a3_plan_init(&p, shape);
    sess->join_batch_bytes = batch_bytes;
    rc = col_eval_relation_plan(&p.plan, &stack, sess);
    if (rc == 0 && stack.top == 1 && stack.items[0].rel
        && stack.items[0].rel->ncols <= A2_SCHEMA_COLS) {
        const col_rel_t *out = stack.items[0].rel;
        schema->ncols = out->ncols;
        schema->timestamps = out->timestamps != NULL;
        schema->typed = out->column_types != NULL;
        for (uint32_t c = 0; c < out->ncols; c++) {
            if (out->col_names && out->col_names[c])
                snprintf(schema->names[c], sizeof(schema->names[c]), "%s",
                    out->col_names[c]);
            if (out->column_types)
                schema->types[c] = out->column_types[c];
        }
    } else if (rc == 0) {
        rc = EINVAL;
    }
    (void)eval_stack_drain(&stack);
    pipeline_session_destroy(sess);
    return rc;
}

static void
test_stage_output_parity(void)
{
    static const a3_shape_t shapes[] = {
        A3_SEMI_PROJ_END, A3_ANTI_END, A3_FILTER_AFTER,
    };

    for (size_t s = 0; s < sizeof(shapes) / sizeof(shapes[0]); s++) {
        for (int ts = 0; ts < 2; ts++) {
            a2_schema_t off;
            a2_schema_t on;
            int off_rc = a3_stage_output(shapes[s], 0, ts != 0, &off);
            uint32_t emits = wl_columnar_join_test_probe_emits;
            int on_rc = a3_stage_output(shapes[s], SEL_BATCH_BYTES, ts != 0,
                    &on);

            emits = wl_columnar_join_test_probe_emits - emits;
            if (off_rc != 0 || on_rc != 0 || !a2_same_schema(&off, &on)
                || emits < 2)
                fprintf(stderr, "  stage parity %zu ts=%d: rc %d/%d "
                    "ncols %u/%u emits=%u\n", s, ts, off_rc, on_rc,
                    off.ncols, on.ncols, emits);
            CHECK(off_rc == 0 && on_rc == 0 && a2_same_schema(&off, &on),
                "a probe-stage tail publishes the sequential schema");
            CHECK(emits >= 2, "the parity run consumed the probe stage");
        }
    }
}

static void
test_probe_stage_runtime_truncation(void)
{
    static const int64_t all_rows[] = {
        0, 10, 0, 100, 0, 10, 0, 101, 1, 20, 1, 200, 1, 20, 1, 201,
    };

    for (int with_filter = 0; with_filter < 2; with_filter++) {
        for (int strict = 0; strict < 2; strict++) {
            wl_plan_op_t ops[4];
            wl_plan_relation_t plan;
            a1_run_t run;
            uint32_t n = 0;
            uint32_t builds = wl_columnar_join_test_probe_set_build_calls;
            /* No S: the stage cannot be consumed at run time. */
            wl_col_session_t *sess = a3_session(false);

            CHECK(sess != NULL, "truncation fixture");
            if (!sess)
                continue;
            memset(ops, 0, sizeof(ops));
            memset(&plan, 0, sizeof(plan));
            a1_join(&ops[n++], "right", WL_DELTA_AUTO);
            if (with_filter) {
                ops[n].op = WL_PLAN_OP_FILTER;
                ops[n++].filter_expr = (wl_plan_expr_buffer_t){
                    a3_true, sizeof(a3_true)
                };
            }
            a3_stage(&ops[n++], WL_PLAN_OP_SEMIJOIN, "S", a3_col3);
            ops[n++].op = WL_PLAN_OP_CONCAT;
            plan.ops = ops;
            plan.op_count = n;
            sess->join_batch_strict = strict != 0;
            run = a1_eval(sess, &plan, SEL_BATCH_BYTES, a1_empty("base", 4),
                    NULL);
            builds = wl_columnar_join_test_probe_set_build_calls - builds;
            if (!strict) {
                /* A missing right keeps every row, as the standalone
                 * SEMIJOIN does. */
                CHECK(a1_rows_are(&run, 4, all_rows, 4) && builds == 0,
                    "a stage over a missing relation is left to the "
                    "standalone SEMIJOIN");
                CHECK(sess->join_batch_fallback_count
                    == (with_filter ? 0u : 1u),
                    "a truncated tail records what its successor decides");
            } else {
                CHECK(run.rc == ENOTSUP && run.left_kept,
                    "strict mode refuses a tail whose output the truncated "
                    "stage reads");
            }
            pipeline_session_destroy(sess);
        }
    }
}

static col_rel_t *a3_touch_target;
static bool a3_touch_storage;
static uint32_t a3_emit_calls;

static void
a3_touch_on_first_emit(const col_rel_t *left)
{
    (void)left;
    if (a3_emit_calls++ == 0 && a3_touch_target) {
        if (a3_touch_storage)
            wl_columnar_relation_touch_storage(a3_touch_target);
        else
            wl_columnar_relation_touch_view(a3_touch_target);
    }
}

static void
test_probe_stage_staleness(void)
{
    static const int64_t want_semi[] = { 0, 10, 0, 101, 1, 20, 1, 200 };

    for (int storage = 0; storage < 2; storage++) {
        for (int strict = 0; strict < 2; strict++) {
            a3_plan_t p;
            a1_run_t run;
            uint32_t builds = wl_columnar_join_test_probe_set_build_calls;
            uint32_t emits = wl_columnar_join_test_probe_emits;
            wl_col_session_t *sess = a3_session(true);

            CHECK(sess != NULL, "staleness fixture");
            if (!sess)
                continue;
            a3_plan_init(&p, A3_SEMI_CONCAT);
            sess->join_batch_strict = strict != 0;
            a3_touch_target = session_find_rel(sess, "S");
            a3_touch_storage = storage != 0;
            a3_emit_calls = 0;
            wl_columnar_join_test_before_probe_emit = a3_touch_on_first_emit;
            run = a1_eval(sess, &p.plan, SEL_BATCH_BYTES, a1_empty("base", 4),
                    NULL);
            wl_columnar_join_test_before_probe_emit = NULL;
            a3_touch_target = NULL;
            builds = wl_columnar_join_test_probe_set_build_calls - builds;
            emits = wl_columnar_join_test_probe_emits - emits;
            if (!strict) {
                if (!a1_rows_are(&run, 4, want_semi, 2) || builds != 2
                    || emits != 2 || sess->join_batch_fallback_count != 1)
                    fprintf(stderr, "  stale storage=%d: rc=%d builds=%u "
                        "emits=%u fallbacks=%u\n", storage, run.rc, builds,
                        emits, sess->join_batch_fallback_count);
                CHECK(a1_rows_are(&run, 4, want_semi, 2) && builds == 2
                    && emits == 2,
                    "a stage right changed mid-pipeline re-runs on the "
                    "ordinary path");
                CHECK(sess->join_batch_fallback_count == 1
                    && sess->join_batch_last_reason
                    == COL_JOIN_BATCH_EXCLUDED_PIPELINE,
                    "a stale stage right records pipeline-not-consumable");
            } else {
                CHECK(run.rc == ENOTSUP && run.left_kept,
                    "strict mode refuses a stale stage right");
            }
            pipeline_session_destroy(sess);
        }
    }
}

/* S grows by 300 rows so that the probe set dominates the budget. */
static wl_col_session_t *
a3_big_s_session(wl_columnar_memory_governor_ref_t *governor)
{
    wl_col_session_t *sess = a3_session(true);
    col_rel_t *s = sess ? session_find_rel(sess, "S") : NULL;

    for (int64_t k = 1000; s && k < 1300; k++) {
        int64_t row[] = { k, 0 };
        if (col_rel_append_row(s, row) != 0) {
            pipeline_session_destroy(sess);
            return NULL;
        }
    }
    if (!s) {
        pipeline_session_destroy(sess);
        return NULL;
    }
    sess->memory_governor = governor;
    return sess;
}

static void
test_probe_set_denial_keeps_left(void)
{
    a3_plan_t p;
    a1_run_t run;
    wl_columnar_memory_governor_ref_t *governor = a1_governor(1u << 20);
    wl_col_session_t *sess = governor ? a3_big_s_session(governor) : NULL;
    uint64_t at_entry = 0;
    uint64_t admitted = 0;
    uint32_t builds;
    uint32_t denials;
    uint32_t emits;

    CHECK(sess != NULL, "probe-set denial calibration fixture");
    if (!sess) {
        if (governor)
            wl_columnar_memory_governor_ref_release(governor);
        return;
    }
    /* Calibrate: the reserved bytes when the set is built, and its size. */
    a3_plan_init(&p, A3_SEMI_CONCAT);
    run = a1_eval(sess, &p.plan, SEL_BATCH_BYTES, a1_empty("base", 4), NULL);
    at_entry = wl_columnar_join_test_probe_set_reserved_at_entry;
    admitted = wl_columnar_join_test_probe_set_admitted_bytes;
    CHECK(run.rc == 0 && admitted > 0, "probe-set denial calibration");
    {
        /* A SEMIJOIN stage sizes its set as the standalone SEMIJOIN does. */
        col_rel_t *s = session_find_rel(sess, "S");
        uint64_t want = 0;
        CHECK(s && wl_columnar_join_probe_set_bytes(s->nrows,
            WL_COLUMNAR_JOIN_PROBE_NEXT_ROWS, &want) == 0
            && admitted == want,
            "a SEMIJOIN stage admits the SEMIJOIN probe-set size");
    }
    a1_fanout_session_destroy(sess);
    wl_columnar_memory_governor_ref_release(governor);
    if (run.rc != 0 || admitted == 0)
        return;

    governor = a1_governor(at_entry + admitted - 1u);
    sess = governor ? a3_big_s_session(governor) : NULL;
    CHECK(sess != NULL, "probe-set denial fixture");
    if (!sess) {
        if (governor)
            wl_columnar_memory_governor_ref_release(governor);
        return;
    }
    builds = wl_columnar_join_test_probe_set_build_calls;
    denials = wl_columnar_join_test_probe_set_build_denials;
    emits = wl_columnar_join_test_probe_emits;
    run = a1_eval(sess, &p.plan, SEL_BATCH_BYTES, a1_empty("base", 4), NULL);
    builds = wl_columnar_join_test_probe_set_build_calls - builds;
    denials = wl_columnar_join_test_probe_set_build_denials - denials;
    emits = wl_columnar_join_test_probe_emits - emits;
    if (run.rc != ENOSPC || !run.left_kept || builds != 1 || denials != 1
        || emits != 0)
        fprintf(stderr, "  probe-set denial: rc=%d top=%u kept=%d builds=%u "
            "denials=%u emits=%u\n", run.rc, run.stack_top,
            (int)run.left_kept, builds, denials, emits);
    CHECK(run.rc == ENOSPC && run.left_kept && builds == 1 && denials == 1
        && emits == 0,
        "a denied probe set fails the pipeline with the left input kept");
    CHECK(a1_reserved(governor) == 0,
        "a denied probe set leaves nothing reserved");
    a1_fanout_session_destroy(sess);
    wl_columnar_memory_governor_ref_release(governor);
}

static void
test_emit_rejects_set_for_other_keys(void)
{
    static const wl_plan_op_type_t types[] = {
        WL_PLAN_OP_SEMIJOIN, WL_PLAN_OP_ANTIJOIN,
    };
    wl_col_session_t *sess = a3_session(true);
    col_rel_t *s = sess ? session_find_rel(sess, "S") : NULL;
    col_rel_t *probe = s ? col_rel_new_auto("probe", 2) : NULL;
    const uint32_t key0[] = { 0 };
    const uint32_t key1[] = { 1 };
    const uint32_t key01[] = { 0, 1 };
    wl_columnar_join_probe_set_t set;

    memset(&set, 0, sizeof(set));
    CHECK(probe && wl_columnar_join_probe_set_build(sess, NULL, s, key0, 1,
        WL_COLUMNAR_JOIN_PROBE_NEXT_ROWS, &set) == 0,
        "other-keys emit fixture");
    for (size_t t = 0; probe && set.built && t < 2; t++) {
        wl_plan_op_t op;
        col_rel_t *out = NULL;
        int rc_key;
        int rc_count;

        memset(&op, 0, sizeof(op));
        op.op = types[t];
        op.key_count = 1;
        rc_key = t == 0
            ? wl_columnar_semijoin_emit(&op, sess, probe, s, key0, key1,
                &set, &out)
            : wl_columnar_antijoin_emit(&op, sess, probe, s, key0, key1,
                &set, &out);
        CHECK(rc_key == EINVAL && out == NULL && set.built,
            "an emit refuses a set built over another key column");
        op.key_count = 2;
        rc_count = t == 0
            ? wl_columnar_semijoin_emit(&op, sess, probe, s, key01, key01,
                &set, &out)
            : wl_columnar_antijoin_emit(&op, sess, probe, s, key01, key01,
                &set, &out);
        CHECK(rc_count == EINVAL && out == NULL && set.built,
            "an emit refuses a set built over another key count");
    }
    wl_columnar_join_probe_set_release(&set);
    col_rel_destroy(probe);
    pipeline_session_destroy(sess);
}

typedef struct {
    uint32_t stage_joins;
    uint32_t mismatches;
} a3_census_t;

static bool
a3_stage_static_ok(const wl_plan_op_t *op)
{
    return op->key_count > 0 && op->right_filter_expr.size == 0
           && !op->materialized && op->right_relation
           && op->right_relation[0] != '$';
}

static void
a3_census_ops(const wl_plan_op_t *ops, uint32_t n, void *context)
{
    a3_census_t *census = (a3_census_t *)context;
    wl_col_session_t sess;

    memset(&sess, 0, sizeof(sess));
    sess.join_batch_bytes = 4096;
    for (uint32_t i = 0; i + 1u < n; i++) {
        const wl_plan_op_t *join = &ops[i];
        const wl_plan_op_t *next = &ops[i + 1u];
        wl_plan_relation_t slice;
        wl_columnar_join_pipeline_eligibility_t got;
        bool want;

        if (join->op != WL_PLAN_OP_JOIN || join->key_count == 0
            || join->right_filter_expr.size != 0 || join->materialized
            || (next->op != WL_PLAN_OP_SEMIJOIN
            && next->op != WL_PLAN_OP_ANTIJOIN))
            continue;
        census->stage_joins++;
        memset(&slice, 0, sizeof(slice));
        slice.ops = ops;
        slice.op_count = i + 2u;
        got = wl_columnar_join_pipeline_preflight(&slice, i, &sess, NULL);
        want = a3_stage_static_ok(next);
        if ((got == WL_COLUMNAR_JOIN_PIPELINE_ELIGIBLE) != want)
            census->mismatches++;
    }
}

static void
test_stage_census(void)
{
    static const char sip[] =
        ".decl a(x: int32, y: int32)\n"
        ".decl b(y: int32, z: int32)\n"
        ".decl c(z: int32, w: int32)\n"
        ".decl r(x: int32, w: int32)\n"
        "r(x, w) :- a(x, y), b(y, z), c(z, w).\n";
    static const char negated[] =
        ".decl e(x: int32, y: int32)\n"
        ".decl f(y: int32, z: int32)\n"
        ".decl g(z: int32)\n"
        ".decl r(x: int32, z: int32)\n"
        "r(x, z) :- e(x, y), f(y, z), !g(z).\n";
    const char *const programs[] = { sip, negated };
    a3_census_t census;

    memset(&census, 0, sizeof(census));
    for (size_t p = 0; p < sizeof(programs) / sizeof(programs[0]); p++) {
        wirelog_error_t error = WIRELOG_OK;
        wirelog_program_t *program = wirelog_parse_string(programs[p],
                &error);
        wl_plan_t *plan = NULL;
        bool ok = program && wirelog_optimize(program, &error)
            && wl_plan_from_program(program, &plan) == 0 && plan;

        CHECK(ok, "stage census program lowers");
        if (ok)
            a1_walk_plan(plan, a3_census_ops, &census);
        wl_plan_free(plan);
        wirelog_program_free(program);
    }
    if (census.stage_joins == 0 || census.mismatches != 0)
        fprintf(stderr, "  stage census: joins=%u mismatches=%u\n",
            census.stage_joins, census.mismatches);
    CHECK(census.stage_joins > 0,
        "the census lowers at least one JOIN followed by a probe stage");
    CHECK(census.mismatches == 0,
        "a lowered JOIN followed by a probe stage is eligible exactly when "
        "the stage is statically consumable");
}

/* ---- Issue #1370 unit P: keep-all SEMIJOIN pass-through in a plan ------ */

static const char *const p_canon_names[] = { "col0", "col1" };
static const char *const p_col0[] = { "col0" };
static const char *const p_col3[] = { "col3" };

/* Register @name(col0, col1) typed INT64 with @rows. */
static col_rel_t *
p_add_canon(wl_col_session_t *sess, const char *name, const int64_t *rows,
    uint32_t nrows)
{
    static const wirelog_column_type_t types[] = { WIRELOG_TYPE_INT64,
                                                   WIRELOG_TYPE_INT64 };
    col_rel_t *rel = pipeline_relation(name, p_canon_names, 2, rows, nrows);

    if (!rel || col_rel_set_column_types(rel, types, 2) != 0
        || session_add_rel(sess, rel) != 0) {
        col_rel_destroy(rel);
        return NULL;
    }
    return rel;
}

/* ALL(a, b): a holds every col3 value the sel JOIN produces, and the col0
 * values 0 and 1, so a SEMIJOIN on either column keeps every row. */
static int
p_add_all(wl_col_session_t *sess)
{
    static const int64_t rows[] = { 0, 0, 1, 0, 100, 0, 101, 0, 200, 0,
                                    201, 0 };
    col_rel_t *rel = pipeline_relation("ALL", a3_stage_names, 2, rows, 6);

    if (!rel || session_add_rel(sess, rel) != 0) {
        col_rel_destroy(rel);
        return ENOMEM;
    }
    return 0;
}

static void
p_semijoin(wl_plan_op_t *op, const char *const *left_key)
{
    a3_stage(op, WL_PLAN_OP_SEMIJOIN, "ALL", left_key);
}

/* P4: VARIABLE(R) -> SEMIJOIN(ALL) -> CONSOLIDATE over a borrowed session
 * relation.  The result is R's rows, and R itself is untouched: same
 * rows, same storage generation, still registered. */
static void
test_semijoin_pass_through_borrowed_variable(void)
{
    static const int64_t r_rows[] = { 1, 7, 0, 5, 1, 7 };
    static const int64_t want[] = { 0, 5, 1, 7 };
    wl_col_session_t *sess = sel_session();
    col_rel_t *r = NULL;
    wl_plan_op_t ops[3];
    wl_plan_relation_t plan;
    a1_run_t run;
    uint64_t storage_generation = 0;

    if (sess && p_add_all(sess) == 0)
        r = p_add_canon(sess, "R", r_rows, 3);
    CHECK(sess && r, "P4 fixture");
    if (!sess || !r) {
        pipeline_session_destroy(sess);
        return;
    }
    storage_generation = r->storage_generation;
    memset(ops, 0, sizeof(ops));
    ops[0].op = WL_PLAN_OP_VARIABLE;
    ops[0].relation_name = "R";
    p_semijoin(&ops[1], p_col0);
    ops[2].op = WL_PLAN_OP_CONSOLIDATE;
    plan.ops = ops;
    plan.op_count = 3;
    run = a1_eval(sess, &plan, 0, NULL, a1_empty("unused", 2));
    /* a1_eval pushes its own left; the VARIABLE result sits above it. */
    CHECK(run.rc == 0 && run.ncols == 2 && run.nrows == 2
        && run.rows[0][0] == want[0] && run.rows[0][1] == want[1]
        && run.rows[1][0] == want[2] && run.rows[1][1] == want[3],
        "P4 borrowed VARIABLE -> SEMIJOIN -> CONSOLIDATE equals the oracle");
    CHECK(session_find_rel(sess, "R") == r && r->nrows == 3
        && r->storage_generation == storage_generation
        && r->columns[0][0] == 1 && r->columns[1][1] == 5
        && r->columns[0][2] == 1 && r->columns[1][2] == 7,
        "P4 the borrowed session relation is unmodified");
    pipeline_session_destroy(sess);
}

/* P5: VARIABLE(A) VARIABLE(B) CONCAT -> SEMIJOIN(ALL) carries no segment
 * boundaries, and with a CONSOLIDATE after it the result is the sorted
 * distinct union. */
static void
test_semijoin_pass_through_drops_segments(void)
{
    static const int64_t a_rows[] = { 1, 9, 0, 3 };
    static const int64_t b_rows[] = { 0, 3, 1, 2 };
    static const int64_t want[] = { 0, 3, 1, 2, 1, 9 };

    for (int consolidate = 0; consolidate < 2; consolidate++) {
        wl_col_session_t *sess = sel_session();
        wl_plan_op_t ops[5];
        wl_plan_relation_t plan;
        eval_stack_t stack;
        bool ok = sess && p_add_all(sess) == 0
            && p_add_canon(sess, "A", a_rows, 2)
            && p_add_canon(sess, "B", b_rows, 2);
        int rc;

        CHECK(ok, "P5 fixture");
        if (!ok) {
            pipeline_session_destroy(sess);
            continue;
        }
        memset(ops, 0, sizeof(ops));
        ops[0].op = WL_PLAN_OP_VARIABLE;
        ops[0].relation_name = "A";
        ops[1].op = WL_PLAN_OP_VARIABLE;
        ops[1].relation_name = "B";
        ops[2].op = WL_PLAN_OP_CONCAT;
        p_semijoin(&ops[3], p_col0);
        ops[4].op = WL_PLAN_OP_CONSOLIDATE;
        plan.ops = ops;
        plan.op_count = consolidate ? 5u : 4u;
        sess->join_batch_bytes = 0;
        eval_stack_init(&stack);
        rc = col_eval_relation_plan(&plan, &stack, sess);
        if (!consolidate) {
            CHECK(rc == 0 && stack.top == 1 && stack.items[0].rel
                && stack.items[0].rel->nrows == 4
                && stack.items[0].seg_count == 0
                && stack.items[0].seg_boundaries == NULL,
                "P5 keep-all SEMIJOIN over a CONCAT has no segments");
        } else {
            const col_rel_t *out = rc == 0 && stack.top == 1
                ? stack.items[0].rel : NULL;
            ok = out && out->ncols == 2 && out->nrows == 3;
            for (uint32_t i = 0; ok && i < 3; i++)
                ok = out->columns[0][i] == want[2u * i]
                    && out->columns[1][i] == want[2u * i + 1u];
            CHECK(ok, "P5 CONCAT -> SEMIJOIN -> CONSOLIDATE equals the "
                "oracle");
        }
        (void)eval_stack_drain(&stack);
        pipeline_session_destroy(sess);
    }
}

/* P12: the bounded pipeline's probe stages are unchanged.  JOIN ->
 * SEMIJOIN(ALL, col3) -> MAP[0,3] keeps every join row; with the knob on
 * the tail is still consumed into $join_pipeline, its set is built once and
 * every batch is probed (two 2-row batches at SEL_BATCH_BYTES), and with
 * the knob off the rows are the same. */
static void
test_semijoin_keep_all_stage_unchanged(void)
{
    static const uint32_t project[] = { 0, 3 };
    static const int64_t want[] = { 0, 100, 0, 101, 1, 200, 1, 201 };

    for (int knob = 0; knob < 2; knob++) {
        wl_col_session_t *sess = sel_session();
        wl_plan_op_t ops[3];
        wl_plan_relation_t plan;
        eval_stack_t stack;
        static const char *const left_names[] = { "k", "v" };
        static const int64_t left_rows[] = { 0, 10, 1, 20 };
        col_rel_t *left = pipeline_relation("left", left_names, 2,
                left_rows, 2);
        uint32_t builds;
        uint32_t emits;
        bool ok = sess && left && p_add_all(sess) == 0;
        int rc;

        CHECK(ok, "P12 fixture");
        if (!ok) {
            col_rel_destroy(left);
            pipeline_session_destroy(sess);
            continue;
        }
        memset(ops, 0, sizeof(ops));
        a1_join(&ops[0], "right", WL_DELTA_AUTO);
        p_semijoin(&ops[1], p_col3);
        ops[2].op = WL_PLAN_OP_MAP;
        ops[2].project_indices = project;
        ops[2].project_count = 2;
        plan.ops = ops;
        plan.op_count = 3;
        eval_stack_init(&stack);
        rc = eval_stack_push(&stack, left, true);
        CHECK(rc == 0, "P12 push");
        if (rc != 0) {
            col_rel_destroy(left);
            pipeline_session_destroy(sess);
            continue;
        }
        sess->join_batch_bytes = knob ? SEL_BATCH_BYTES : 0;
        builds = wl_columnar_join_test_probe_set_build_calls;
        emits = wl_columnar_join_test_probe_emits;
        rc = col_eval_relation_plan(&plan, &stack, sess);
        builds = wl_columnar_join_test_probe_set_build_calls - builds;
        emits = wl_columnar_join_test_probe_emits - emits;
        {
            const col_rel_t *out = rc == 0 && stack.top == 1
                ? stack.items[0].rel : NULL;
            int64_t got[8];
            ok = out && out->ncols == 2 && out->nrows == 4;
            for (uint32_t i = 0; ok && i < 4; i++) {
                got[2u * i] = out->columns[0][i];
                got[2u * i + 1u] = out->columns[1][i];
            }
            if (ok)
                qsort(got, 4, 2u * sizeof(int64_t), sel_row_cmp);
            ok = ok && memcmp(got, want, sizeof(want)) == 0;
            if (knob)
                ok = ok && out->name
                    && strcmp(out->name, "$join_pipeline") == 0
                    && builds == 1u && emits == 2u;
            if (!ok)
                fprintf(stderr, "  P12 knob=%d rc=%d builds=%u emits=%u\n",
                    knob, rc, builds, emits);
        }
        CHECK(ok, knob
            ? "P12 a keep-all SEMIJOIN stage still probes every batch"
            : "P12 a keep-all sequential SEMIJOIN returns the join rows");
        (void)eval_stack_drain(&stack);
        pipeline_session_destroy(sess);
    }
}

/* ---- Issue #2185: bounded JOIN budget denials are reported ------------- */

/* A budget denial on the bounded JOIN paths returns ENOSPC and is visible
 * through wl_columnar_session_budget_denied().  Each case uses one budget
 * derived from admissions measured in the same binary:
 *   - T(ops, match): the smallest budget a run fits, found by bisection on
 *     whether the run succeeds (the classification under test plays no
 *     part).  One byte below T(ops, false) denies the largest admission of
 *     a run whose left row matches nothing: the pipeline output's governor
 *     attachment, or the operator's scratch column types.  Between
 *     T(ops, false) and T(ops, true) only the output's growth (and, for the
 *     pipeline, its MAP batches) is left to deny; the midpoint is used,
 *     because just below T(ops, true) the sink's exact retry after a
 *     denied doubling can still fit;
 *   - the footprint of a relation created standalone the way the path
 *     creates it, under a measuring governor. */
#define D2_RIGHT_ROWS PL_GROWTH_ROWS

void wl_columnar_relation_test_fail_next_prepare_resize(void);
void wl_columnar_relation_test_clear_prepare_resize(void);

typedef struct {
    int rc;
    bool denied; /* wl_columnar_session_budget_denied() before teardown */
} d2_run_t;

/* One run on a fresh session: left(k, v) = {(@match ? 0 : 1, 10)} against
 * right(k, r) with D2_RIGHT_ROWS rows of k = 0, at join_batch_bytes = 224
 * (7 rows per batch), under an enforcing governor of @budget attached after
 * the inputs and the arrangement exist.  @ops == 2 evaluates JOIN -> MAP,
 * which the bounded pipeline consumes; @ops == 1 evaluates the JOIN alone,
 * which runs the bounded operator.  @fail_resize injects one non-budget
 * resize-preparation failure. */
static d2_run_t
d2_run(uint64_t budget, uint32_t ops, bool match, bool fail_resize)
{
    static const char *const left_names[] = { "k", "v" };
    static const char *const right_names[] = { "k", "r" };
    static const char *const keys[] = { "k" };
    static const uint32_t project[] = { 1, 3 };
    const int64_t left_rows[] = { match ? 0 : 1, 10 };
    d2_run_t run = { .rc = ENOMEM, .denied = false };
    int64_t *right_rows = calloc(2u * D2_RIGHT_ROWS, sizeof(*right_rows));
    wl_col_session_t *sess = pipeline_session();
    wl_columnar_memory_governor_ref_t *governor = a1_governor(budget);
    col_rel_t *left = NULL;
    col_rel_t *right = NULL;
    wl_plan_op_t plan_ops[2];
    wl_plan_relation_t plan;
    eval_stack_t stack;

    if (!right_rows || !sess || !governor)
        goto out;
    for (uint32_t i = 0; i < D2_RIGHT_ROWS; i++)
        right_rows[2u * i + 1u] = i;
    left = pipeline_relation("left", left_names, 2, left_rows, 1);
    right = pipeline_relation("right", right_names, 2, right_rows,
            D2_RIGHT_ROWS);
    if (!left || !right || session_add_rel(sess, right) != 0)
        goto out;
    right = NULL; /* session owns it */
    if (!col_session_get_arrangement(&sess->base, "right",
        (const uint32_t[]){ 0 }, 1))
        goto out;
    memset(plan_ops, 0, sizeof(plan_ops));
    memset(&plan, 0, sizeof(plan));
    plan_ops[0].op = WL_PLAN_OP_JOIN;
    plan_ops[0].right_relation = "right";
    plan_ops[0].left_keys = keys;
    plan_ops[0].right_keys = keys;
    plan_ops[0].key_count = 1;
    plan_ops[1].op = WL_PLAN_OP_MAP;
    plan_ops[1].project_indices = project;
    plan_ops[1].project_count = 2;
    plan.ops = plan_ops;
    plan.op_count = ops;
    sess->memory_governor = governor;
    eval_stack_init(&stack);
    if (eval_stack_push(&stack, left, true) != 0)
        goto out;
    left = NULL;
    if (fail_resize)
        wl_columnar_relation_test_fail_next_prepare_resize();
    run.rc = col_eval_relation_plan(&plan, &stack, sess);
    wl_columnar_relation_test_clear_prepare_resize();
    run.denied = wl_columnar_session_budget_denied(sess);
    (void)eval_stack_drain(&stack);
out:
    col_rel_destroy(left);
    col_rel_destroy(right);
    if (sess)
        sess->memory_governor = NULL;
    pipeline_session_destroy(sess);
    if (governor)
        wl_columnar_memory_governor_ref_release(governor);
    free(right_rows);
    return run;
}

/* The smallest budget d2_run(@ops, @match) succeeds at, or 0. */
static uint64_t
d2_threshold(uint32_t ops, bool match)
{
    uint64_t lo = 0;
    uint64_t hi = UINT64_C(1) << 24;

    if (d2_run(hi, ops, match, false).rc != 0)
        return 0;
    while (hi - lo > 1u) {
        uint64_t mid = lo + (hi - lo) / 2u;
        if (d2_run(mid, ops, match, false).rc == 0)
            hi = mid;
        else
            lo = mid;
    }
    return hi;
}

/* Bytes a governed relation admits at creation, measured on its own
 * governor: what wl_columnar_relation_new_auto_governed(@name, @ncols,
 * @capacity) reserves. */
static uint64_t
d2_created_bytes(const char *name, uint32_t ncols, uint32_t capacity)
{
    wl_columnar_memory_governor_ref_t *governor = a1_governor(1u << 24);
    col_rel_t *rel = NULL;
    uint64_t bytes = 0;

    if (governor && wl_columnar_relation_new_auto_governed(name, ncols,
        capacity, false, governor, &rel) == 0)
        bytes = a1_reserved(governor);
    col_rel_destroy(rel);
    if (governor)
        wl_columnar_memory_governor_ref_release(governor);
    return bytes;
}

/* Bytes the pipeline admits when it attaches its two-column output
 * ($join_pipeline, a MAP ending) to the session governor. */
static uint64_t
d2_attached_bytes(void)
{
    wl_columnar_memory_governor_ref_t *governor = a1_governor(1u << 24);
    col_rel_t *rel = col_rel_new_auto("$join_pipeline", 2);
    uint64_t bytes = 0;

    if (governor && rel && col_rel_attach_memory_governor(rel, governor) == 0
        && col_rel_reserve_capacity_admitted(rel, rel->capacity, NULL) == 0)
        bytes = a1_reserved(governor);
    col_rel_destroy(rel);
    if (governor)
        wl_columnar_memory_governor_ref_release(governor);
    return bytes;
}

static void
d2_check(const char *what, uint64_t budget, uint32_t ops, bool match,
    bool fail_resize, int want_rc, bool want_denied)
{
    d2_run_t run = d2_run(budget, ops, match, fail_resize);
    bool ok = budget > 0 && run.rc == want_rc && run.denied == want_denied;

    if (!ok)
        fprintf(stderr, "  %s: budget=%llu rc=%d denied=%d (want %d/%d)\n",
            what, (unsigned long long)budget, run.rc, (int)run.denied,
            want_rc, (int)want_denied);
    CHECK(ok, what);
}

static void
test_bounded_join_budget_denials_reported(void)
{
    const uint64_t key_scratch = 2u * sizeof(uint32_t); /* one key */
    const uint64_t map_scratch = 2u * sizeof(int64_t);  /* one 2-col row */
    /* The pipeline's and the operator's thresholds, matching and not. */
    uint64_t pipe_match = d2_threshold(2, true);
    uint64_t pipe_none = d2_threshold(2, false);
    uint64_t op_match = d2_threshold(1, true);
    uint64_t op_none = d2_threshold(1, false);
    /* The producer's scratch ($join_batch) and the operator's output
     * ($join) are four-column relations of COL_REL_INIT_CAP rows. */
    uint64_t scratch = d2_created_bytes("$join_batch", 4, COL_REL_INIT_CAP);
    uint64_t op_out = d2_created_bytes("$join", 4, COL_REL_INIT_CAP);
    /* A 7-row batch's MAP output. */
    uint64_t map_out = d2_created_bytes("$map", 2, 7);
    uint64_t attach = d2_attached_bytes();

    CHECK(pipe_match && pipe_none && op_match && op_none && scratch
        && op_out && map_out && attach && pipe_none > attach + scratch
        && pipe_match > pipe_none && op_match > op_none,
        "#2185 fixture measurements");
    /* Row 1: the pipeline producer's scratch constructor.  Below the
     * output attachment and the scratch types, half the scratch. */
    d2_check("#2185 row 1: pipeline scratch denial is a budget denial",
        pipe_none - attach - scratch / 2u, 2, false, false, ENOSPC, true);
    /* Row 2: the pipeline output's governor attachment, the last setup
     * admission of a run that emits nothing. */
    d2_check("#2185 row 2: pipeline output attachment denial is a budget "
        "denial", pipe_none - 1u, 2, false, false, ENOSPC, true);
    /* Row 3: the pipeline output's growth. */
    d2_check("#2185 row 3: pipeline output growth denial is a budget denial",
        pipe_none + (pipe_match - pipe_none) / 2u, 2, true, false, ENOSPC,
        true);
    /* Row 4: the operator producer's scratch constructor, half the scratch
     * below the run's scratch-types peak. */
    d2_check("#2185 row 4: operator scratch denial is a budget denial",
        op_none - scratch / 2u, 1, false, false, ENOSPC, true);
    /* Row 5: the operator producer's scratch column types, the last setup
     * admission of an operator run that emits nothing. */
    d2_check("#2185 row 5: operator scratch types denial is a budget denial",
        op_none - 1u, 1, false, false, ENOSPC, true);
    /* Guards: bands reported correctly before #2185 stay correct. */
    d2_check("#2185 guard: operator output creation denial",
        key_scratch + op_out / 2u, 1, true, false, ENOSPC, true);
    d2_check("#2185 guard: operator output growth denial (#2177)",
        op_none + (op_match - op_none) / 2u, 1, true, false, ENOSPC, true);
    d2_check("#2185 guard: pipeline MAP output denial",
        pipe_none + map_scratch + map_out / 2u, 2, true, false, ENOSPC,
        true);
    /* Guard: a non-budget failure of the pipeline output's growth stays
     * unclassified. */
    d2_check("#2185 guard: pipeline resize-preparation failure is not a "
        "budget denial", UINT64_C(1) << 24, 2, true, true, ENOMEM, false);
}

/* ---- #1370 d5: the per-producer memory bound of MEMORY.md section 10a ---
 *
 * Guards, not fail-first tests: each run records the governor's high-water
 * total through wl_columnar_memory_governor_test_admitted and compares it
 * with the section 10a terms, computed at runtime from the code under test:
 *   - D, the producer's descriptor admission (its accessor);
 *   - S_end and S_peak, a relation created exactly as the producer creates
 *     its scratch, measured on its own governor after creation and at its
 *     high-water mark; S = S_end - P(64), and S_peak - S_end is the column
 *     type transient at create;
 *   - P(n) = col_rel_retained_bytes_for(scratch, n), and R = ncols * 8;
 *   - the scratch and output capacities, replayed from the documented
 *     growth rules.
 * The sessions are single-threaded while the hook is set. */
static uint64_t d5_high;
static wl_columnar_memory_governor_t *d5_watch;

static void
d5_admitted(wl_columnar_memory_governor_t *governor, uint64_t total)
{
    if (governor == d5_watch && total > d5_high)
        d5_high = total;
}

static void
d5_watch_governor(wl_columnar_memory_governor_ref_t *governor)
{
    d5_watch = governor ? wl_columnar_memory_governor_ref_get(governor) : NULL;
    d5_high = governor ? a1_reserved(governor) : 0;
    wl_columnar_memory_governor_test_admitted = governor ? d5_admitted : NULL;
}

/* A sink that keeps nothing: the producer's reservations are the only ones
 * the run makes. */
static wl_columnar_continuation_status_t
d5_sink_ok(void *context, const wl_columnar_continuation_batch_t *batch)
{
    (void)context;
    (void)batch;
    return WL_COLUMNAR_CONTINUATION_OK;
}

static wl_columnar_continuation_status_t
d5_sink_reserve(void *context, uint64_t bytes, uint32_t rows)
{
    (void)context;
    (void)bytes;
    (void)rows;
    return WL_COLUMNAR_CONTINUATION_OK;
}

static wl_columnar_continuation_status_t
d5_sink_commit(void *context, bool *committed)
{
    (void)context;
    if (committed)
        *committed = true;
    return WL_COLUMNAR_CONTINUATION_OK;
}

static void
d5_sink_abort(void *context)
{
    (void)context;
}

static bool
d5_drain(wl_columnar_continuation_t *cont,
    wl_columnar_continuation_sink_t *sink)
{
    for (;;) {
        wl_columnar_continuation_status_t status
            = wl_columnar_continuation_publish(cont, sink);
        if (status == WL_COLUMNAR_CONTINUATION_DONE)
            return true;
        if (status != WL_COLUMNAR_CONTINUATION_OK)
            return false;
    }
}

typedef struct {
    wl_col_session_t *sess;
    wl_columnar_memory_governor_ref_t *governor;
    col_rel_t *left;
    wl_plan_op_t join;
    uint32_t lk;
    uint32_t rk;
} d5_fixture_t;

/* left(k, v) = {(0, 10)}, optionally timestamped, against right(k, r) with
 * @fanout rows of k = 0 and its primary arrangement, then an enforcing
 * governor with an ample budget attached to the session. */
static bool
d5_fixture_init(d5_fixture_t *f, uint32_t fanout, bool timestamped)
{
    static const char *const left_names[] = { "k", "v" };
    static const char *const right_names[] = { "k", "r" };
    static const int64_t left_rows[] = { 0, 10 };
    int64_t *right_rows = calloc(2u * fanout, sizeof(*right_rows));
    col_rel_t *right = NULL;
    bool ok;

    memset(f, 0, sizeof(*f));
    f->sess = pipeline_session();
    f->governor = a1_governor(UINT64_C(1) << 28);
    f->left = pipeline_relation("left", left_names, 2, left_rows, 1);
    ok = right_rows && f->sess && f->governor && f->left
        && (!timestamped || col_rel_enable_timestamps(f->left) == 0);
    for (uint32_t i = 0; ok && i < fanout; i++)
        right_rows[2u * i + 1u] = i;
    if (ok)
        right = pipeline_relation("right", right_names, 2, right_rows,
                fanout);
    ok = ok && right && session_add_rel(f->sess, right) == 0;
    if (!ok)
        col_rel_destroy(right);
    ok = ok && col_session_get_arrangement(&f->sess->base, "right",
            (const uint32_t[]){ 0 }, 1) != NULL;
    free(right_rows);
    a1_join(&f->join, "right", WL_DELTA_AUTO);
    if (ok)
        f->sess->memory_governor = f->governor;
    return ok;
}

static void
d5_fixture_fini(d5_fixture_t *f)
{
    d5_watch_governor(NULL);
    col_rel_destroy(f->left);
    if (f->sess) {
        /* pipeline_session_destroy does not free differential
         * arrangements; the differential guards leave one behind. */
        col_session_free_diff_arrangements(f->sess);
        f->sess->memory_governor = NULL;
    }
    pipeline_session_destroy(f->sess);
    if (f->governor)
        wl_columnar_memory_governor_ref_release(f->governor);
    memset(f, 0, sizeof(*f));
}

/* The scratch relation's terms, from a relation created exactly as the
 * producer creates its scratch (@name, the output width, COL_REL_INIT_CAP,
 * the timestamp flag, the join's column types) on its own governor.  The
 * relation is kept for P(n). */
typedef struct {
    col_rel_t *rel;
    wl_columnar_memory_governor_ref_t *governor;
    uint64_t s_end;
    uint64_t s_peak;
    uint64_t r;
} d5_scratch_t;

static bool
d5_scratch_init(d5_scratch_t *s, const d5_fixture_t *f, const char *name,
    bool timestamped)
{
    col_rel_t *right = session_find_rel(f->sess, "right");
    uint32_t ocols = right ? col_join_output_width(f->left, right, &f->join)
        : 0;
    bool ok;

    memset(s, 0, sizeof(*s));
    s->governor = a1_governor(UINT64_C(1) << 28);
    if (!s->governor || !right)
        return false;
    d5_watch_governor(s->governor);
    ok = wl_columnar_relation_new_auto_governed(name, ocols,
            COL_REL_INIT_CAP, timestamped, s->governor, &s->rel) == 0
        && col_join_set_output_types(s->rel, f->left, right, &f->join) == 0
        && (!timestamped || s->rel->timestamps
        || col_rel_enable_timestamps(s->rel) == 0);
    s->s_peak = d5_high;
    s->s_end = a1_reserved(s->governor);
    d5_watch_governor(NULL);
    s->r = (uint64_t)ocols * sizeof(int64_t);
    return ok;
}

static void
d5_scratch_fini(d5_scratch_t *s)
{
    col_rel_destroy(s->rel);
    if (s->governor)
        wl_columnar_memory_governor_ref_release(s->governor);
    memset(s, 0, sizeof(*s));
}

static uint64_t
d5_p(const col_rel_t *rel, uint32_t rows)
{
    uint64_t bytes = 0;
    return col_rel_retained_bytes_for(rel, rows, &bytes) ? bytes : 0;
}

/* Replay the scratch rule from COL_REL_INIT_CAP up to @limit rows:
 * cap < rpb / 2 ? 2 * cap : rpb.  Returns the final capacity and stores the
 * largest P(old) + P(new) + R of any step in *@transient (0 if none). */
static uint32_t
d5_replay_scratch(const d5_scratch_t *s, uint32_t rpb, uint32_t limit,
    uint64_t *transient)
{
    uint32_t cap = COL_REL_INIT_CAP;

    *transient = 0;
    while (cap < limit && cap < rpb) {
        uint32_t next = cap < rpb / 2u ? cap * 2u : rpb;
        uint64_t t = d5_p(s->rel, cap) + d5_p(s->rel, next) + s->r;
        if (t > *transient)
            *transient = t;
        cap = next;
    }
    return cap;
}

typedef struct {
    uint64_t base;
    uint64_t create_peak;
    uint64_t after_create;
    uint64_t run_peak;
    uint64_t end;
    uint64_t descriptor;
    uint32_t rpb;
    uint32_t scratch_cap;
} d5_run_t;

/* Create a producer (@diff selects col_diff_join_batch_producer_create)
 * with batch bytes for @rpb rows of @s, drain it into a sink that keeps
 * nothing, and record the governor totals. */
static bool
d5_run_producer(d5_fixture_t *f, const d5_scratch_t *s, bool diff,
    uint32_t rpb, d5_run_t *run)
{
    wl_columnar_continuation_t *cont = NULL;
    wl_columnar_continuation_sink_t sink = { 0 };
    uint64_t batch_bytes = (uint64_t)rpb * d5_p(s->rel, 1);
    int rc;

    memset(run, 0, sizeof(*run));
    sink.begin = d5_sink_ok;
    sink.reserve = d5_sink_reserve;
    sink.append = d5_sink_ok;
    sink.commit = d5_sink_commit;
    sink.abort = d5_sink_abort;
    run->base = a1_reserved(f->governor);
    d5_watch_governor(f->governor);
    rc = diff ? col_diff_join_batch_producer_create(f->sess, &f->join,
            f->left, false, &f->lk, &f->rk, 1, batch_bytes, &cont)
        : col_join_batch_producer_create(f->sess, &f->join, f->left, false,
            &f->lk, &f->rk, 1, (uint32_t)batch_bytes, &cont);
    run->create_peak = d5_high;
    run->after_create = a1_reserved(f->governor);
    if (rc != 0) {
        d5_watch_governor(NULL);
        return false;
    }
    run->descriptor = diff ? col_diff_join_batch_descriptor_bytes(cont)
        : col_join_batch_descriptor_bytes(cont);
    run->rpb = diff ? col_diff_join_batch_rows_per_batch(cont)
        : col_join_batch_rows_per_batch(cont);
    d5_high = run->after_create;
    if (!d5_drain(cont, &sink)) {
        d5_watch_governor(NULL);
        wl_columnar_continuation_destroy(cont);
        return false;
    }
    run->run_peak = d5_high;
    run->end = a1_reserved(f->governor);
    run->scratch_cap = diff ? col_diff_join_batch_scratch_capacity(cont)
        : col_join_batch_scratch_capacity(cont);
    d5_watch_governor(NULL);
    wl_columnar_continuation_destroy(cont);
    return true;
}

/* The section 10a equalities for one producer run. */
static bool
d5_producer_equalities(const char *what, const d5_run_t *run,
    const d5_scratch_t *s, uint32_t rpb, uint32_t fanout, bool check_create)
{
    uint64_t p64 = d5_p(s->rel, COL_REL_INIT_CAP);
    uint64_t steady = s->s_end - p64; /* S */
    uint64_t transient;
    uint32_t cap = d5_replay_scratch(s, rpb, fanout, &transient);
    uint64_t want_peak = transient
        ? run->descriptor + steady + transient : run->after_create - run->base;
    bool ok = run->descriptor > 0 && run->rpb == rpb
        && (!check_create || run->create_peak - run->base
        == run->descriptor + s->s_peak)
        && run->after_create - run->base == run->descriptor + s->s_end
        && run->run_peak - run->base == want_peak
        && run->end - run->base == run->descriptor + steady + d5_p(s->rel, cap)
        && run->scratch_cap == cap;

    if (!ok)
        fprintf(stderr, "  %s: D=%llu S_end=%llu S_peak=%llu P64=%llu "
            "base=%llu create_peak=%llu after_create=%llu run_peak=%llu "
            "(want %llu) end=%llu cap=%u (want %u) rpb=%u\n", what,
            (unsigned long long)run->descriptor,
            (unsigned long long)s->s_end, (unsigned long long)s->s_peak,
            (unsigned long long)p64, (unsigned long long)run->base,
            (unsigned long long)run->create_peak,
            (unsigned long long)run->after_create,
            (unsigned long long)run->run_peak,
            (unsigned long long)(run->base + want_peak),
            (unsigned long long)run->end, run->scratch_cap, cap, run->rpb);
    return ok;
}

#define D5_FANOUT 4096u

/* G1 (rpb 100 and 1000, untimestamped and timestamped left) and G2 (rpb 7,
 * the 64-row floor): the non-differential producer. */
static void
test_producer_bound_nondiff(void)
{
    static const uint32_t rpbs[] = { 100u, 1000u, 7u };

    for (int timestamped = 0; timestamped < 2; timestamped++) {
        for (size_t i = 0; i < sizeof(rpbs) / sizeof(rpbs[0]); i++) {
            d5_fixture_t f;
            d5_scratch_t s;
            d5_run_t run;
            char what[96];
            bool ok;

            snprintf(what, sizeof(what), "G%s non-differential producer "
                "bound, rpb %u%s", rpbs[i] < COL_REL_INIT_CAP ? "2" : "1",
                rpbs[i], timestamped ? ", timestamped left" : "");
            ok = d5_fixture_init(&f, D5_FANOUT, timestamped != 0)
                && d5_scratch_init(&s, &f, "$join_batch", timestamped != 0);
            ok = ok && d5_run_producer(&f, &s, false, rpbs[i], &run)
                && d5_producer_equalities(what, &run, &s, rpbs[i],
                    D5_FANOUT, true);
            CHECK(ok, what);
            d5_scratch_fini(&s);
            d5_fixture_fini(&f);
        }
    }
}

/* G3: the non-differential producer into a relation sink, rpb 100.  The
 * run peak is checked as an upper bound (the larger of the producer's and
 * the output's growth transients, each with the other's footprint); the
 * output's growth rule is pinned by its final capacity, which for
 * D5_SINK_ROWS (between 1024 and 2048) is 2048 under doubling but 4096 under
 * a 4x rule. */
#define D5_SINK_ROWS 1500u

static void
test_producer_bound_relation_sink(void)
{
    const uint32_t rpb = 100u;
    d5_fixture_t f;
    d5_scratch_t s;
    col_rel_t *out = NULL;
    col_join_batch_relation_sink_t sctx;
    wl_columnar_continuation_sink_t sink;
    wl_columnar_continuation_t *cont = NULL;
    uint64_t base = 0;
    uint64_t attached = 0;
    uint64_t peak = 0;
    uint64_t end = 0;
    uint64_t descriptor = 0;
    uint32_t out_cap0 = 0;
    bool ok = d5_fixture_init(&f, D5_SINK_ROWS, false)
        && d5_scratch_init(&s, &f, "$join_batch", false);
    col_rel_t *right = ok ? session_find_rel(f.sess, "right") : NULL;

    ok = ok && right;
    if (ok) {
        out = col_rel_new_auto("out", col_join_output_width(f.left, right,
                &f.join));
        ok = out && col_join_set_output_types(out, f.left, right, &f.join)
            == 0;
    }
    if (ok) {
        base = a1_reserved(f.governor);
        ok = col_join_batch_relation_sink_init(&sctx, &sink, f.sess, out)
            == 0;
        attached = a1_reserved(f.governor) - base;
        out_cap0 = out->capacity;
    }
    if (ok) {
        d5_watch_governor(f.governor);
        ok = col_join_batch_producer_create(f.sess, &f.join, f.left, false,
                &f.lk, &f.rk, 1, (uint32_t)(rpb * d5_p(s.rel, 1)),
                &cont) == 0;
        descriptor = ok ? col_join_batch_descriptor_bytes(cont) : 0;
        ok = ok && d5_drain(cont, &sink);
        peak = d5_high;
        end = a1_reserved(f.governor);
        d5_watch_governor(NULL);
    }
    if (ok) {
        uint64_t steady = s.s_end - d5_p(s.rel, COL_REL_INIT_CAP);
        uint64_t transient;
        uint32_t cap = d5_replay_scratch(&s, rpb, D5_SINK_ROWS, &transient);
        uint64_t o_fixed = attached - d5_p(out, out_cap0);
        uint64_t out_transient = 0;
        uint32_t out_cap = out_cap0;
        uint64_t rows = 0;
        uint64_t producer_steady = descriptor + steady + d5_p(s.rel, cap);
        uint64_t bound;

        /* Replay the sink: new = max(2 * old, need) whenever a batch of
         * rpb rows (the last one shorter) does not fit. */
        while (rows < D5_SINK_ROWS) {
            uint64_t batch = D5_SINK_ROWS - rows < rpb
                ? D5_SINK_ROWS - rows : rpb;
            uint64_t need = rows + batch;
            if (need > out_cap) {
                uint32_t next = 2u * out_cap > need ? 2u * out_cap
                    : (uint32_t)need;
                uint64_t t = d5_p(out, out_cap) + d5_p(out, next) + s.r;
                if (t > out_transient)
                    out_transient = t;
                out_cap = next;
            }
            rows = need;
        }
        bound = descriptor + steady + transient + o_fixed
            + d5_p(out, out_cap0);
        if (producer_steady + o_fixed + out_transient > bound)
            bound = producer_steady + o_fixed + out_transient;
        ok = descriptor > 0 && out->nrows == D5_SINK_ROWS
            && out->capacity == out_cap && peak - base <= bound
            && end - base == producer_steady + o_fixed
            + d5_p(out, out->capacity);
        if (!ok)
            fprintf(stderr, "  G3: D=%llu peak=%llu bound=%llu end=%llu "
                "out_cap=%u (want %u) O=%llu\n",
                (unsigned long long)descriptor,
                (unsigned long long)(peak - base),
                (unsigned long long)bound, (unsigned long long)(end - base),
                out->capacity, out_cap, (unsigned long long)o_fixed);
    }
    CHECK(ok, "G3 producer and relation sink stay within the bound");
    if (cont)
        wl_columnar_continuation_destroy(cont);
    col_rel_destroy(out);
    d5_scratch_fini(&s);
    d5_fixture_fini(&f);
}

/* G4 and G5: the differential producer, isolated from the right relation's
 * arrangement by a first create that indexes and commits it. */
static void
test_producer_bound_diff(void)
{
    const uint32_t rpb = 100u;
    d5_fixture_t f;
    d5_scratch_t s;
    d5_run_t first;
    d5_run_t run;
    uint64_t before = 0;
    uint64_t arrangement = 0;
    bool ok = d5_fixture_init(&f, D5_FANOUT, false)
        && d5_scratch_init(&s, &f, "$diff_join_batch", false);

    if (ok) {
        before = a1_reserved(f.governor);
        ok = d5_run_producer(&f, &s, true, rpb, &first);
        arrangement = a1_reserved(f.governor) - before;
    }
    ok = ok && arrangement > 0 && d5_run_producer(&f, &s, true, rpb, &run);
    CHECK(ok && d5_producer_equalities("G4 differential producer bound",
        &run, &s, rpb, D5_FANOUT, false),
        "G4 differential producer bound, rpb 100");
    /* G5: the second create deep-copies the committed arrangement while
     * the governor still holds it; there is no new row, so the copy's hash
     * table does not grow. */
    if (ok && (run.create_peak - run.base < arrangement
        || run.create_peak - run.base
        > run.descriptor + arrangement + s.s_peak))
        fprintf(stderr, "  G5: create peak %llu, arrangement %llu, D %llu, "
            "S_peak %llu\n", (unsigned long long)(run.create_peak - run.base),
            (unsigned long long)arrangement,
            (unsigned long long)run.descriptor, (unsigned long long)s.s_peak);
    CHECK(ok && run.create_peak - run.base >= arrangement
        && run.create_peak - run.base
        <= run.descriptor + arrangement + s.s_peak,
        "G5 a later differential create holds the arrangement twice");
    d5_scratch_fini(&s);
    d5_fixture_fini(&f);
}

int
main(void)
{
    test_projection_pipeline();
    test_conservative_exclusions();
    test_pipeline_consumes_batches();
    test_pipeline_sink_growth_is_geometric();
    test_expression_map_preflight();
    test_expression_pipeline_matches_oracle();
    test_pipeline_shared_row_accounting();
    test_expression_pipeline_failures_roll_back();
    test_pipeline_midstream_fault_retry_baseline();
    test_expression_pipeline_budget_sweep();
    test_excluded_map_is_diagnosed();
    test_pipeline_right_selection_matches_join();
    test_pipeline_key_types_match_join();
    test_pipeline_zero_column_right_declines();
    test_pipeline_holds_right_reader();
    test_pipeline_zero_column_left_declines();
    test_successor_classifier_table();
    test_relation_sink_successor_is_not_a_fallback();
    test_materializing_boundaries_are_explicit();
    test_nothing_to_bound_follows_the_ordinary_join();
    test_delta_right_decline_records_one_reason();
    test_bounded_join_growth_denial_before_reduce();
    test_successor_census_programs();
    test_consumed_tail_then_materializing_successor();
    test_tail_grammar_preflight();
    test_filter_only_tail_matches_oracle();
    test_map_ends_the_tail_before_a_filter();
    for (unsigned tail = 0; tail <= MISSING_PROBE; ++tail)
        for (unsigned owner = 0;
            owner <= (tail >= PROBE_TAIL &&
            tail != MISSING_PROBE ? PROBE_BUDGET : RIGHT_BUDGET); ++owner)
            test_pipeline_output_governor(tail, owner);
    test_pipeline_output_pressure();
    test_filter_tail_output_parity();
    test_map_tail_output_parity();
    test_filter_tail_budget_sweep();
    test_stage_grammar_preflight();
    test_probe_stage_pipeline_matches_oracle();
    test_probe_stage_nullary_right_refused();
    test_stage_output_parity();
    test_probe_stage_runtime_truncation();
    test_probe_stage_staleness();
    test_probe_set_denial_keeps_left();
    test_emit_rejects_set_for_other_keys();
    test_stage_census();
    test_bounded_join_budget_denials_reported();
    test_producer_bound_nondiff();
    test_producer_bound_relation_sink();
    test_producer_bound_diff();
    test_semijoin_pass_through_borrowed_variable();
    test_semijoin_pass_through_drops_segments();
    test_semijoin_keep_all_stage_unchanged();
    if (failures)
        fprintf(stderr, "%d join pipeline preflight checks failed\n",
            failures);
    return failures ? 1 : 0;
}
