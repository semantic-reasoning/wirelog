/*
 * test_plan_gen.c - Unit tests for wl_plan_from_program() and wl_plan_free()
 *
 * Copyright (C) CleverPlant
 * Licensed under LGPL-3.0
 */

#include "../wirelog/exec_plan_gen.h"
#include "../wirelog/backend.h"
#include "../wirelog/columnar/columnar_nanoarrow.h"
#include "../wirelog/intern.h"
#include "../wirelog/ir/ir.h"
#include "../wirelog/ir/program.h"
#include "../wirelog/passes/fusion.h"
#include "../wirelog/passes/jpp.h"
#include "../wirelog/passes/sip.h"
#include "../wirelog/session.h"
#include "../wirelog/session_facts.h"
#include "../wirelog/wirelog.h"

#include <errno.h>
#include <inttypes.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

bool wl_plan_test_expanded_count(uint32_t, uint32_t, bool, uint32_t *);
char *wl_test_make_delta_name(const char *name);
bool wl_plan_test_delta_alternatives_linear(const wl_plan_op_t *, uint32_t,
    const uint32_t *, uint32_t);

static const char *k_semijoin_chain_src;
static wirelog_ir_node_t *find_composite_left_joinlike(
    wirelog_ir_node_t *node, wirelog_ir_node_type_t type);

static int
test_extension_invoke(const wirelog_extension_value_t *args, uint32_t nargs,
    wirelog_extension_value_t *result, void *user_data)
{
    (void)args;
    (void)nargs;
    (void)result;
    (void)user_data;
    return 0;
}

/* ----------------------------------------------------------------
 * Test framework
 * ---------------------------------------------------------------- */

static int test_count = 0;
static int pass_count = 0;
static int fail_count = 0;

#define TEST(name)                                    \
        do {                                              \
            test_count++;                                 \
            printf("TEST %d: %s ... ", test_count, name); \
        } while (0)

#define PASS()            \
        do {                  \
            pass_count++;     \
            printf("PASS\n"); \
        } while (0)

#define FAIL(msg)                  \
        do {                           \
            fail_count++;              \
            printf("FAIL: %s\n", msg); \
        } while (0)

#define ASSERT(cond, msg) \
        do {                  \
            if (!(cond)) {    \
                FAIL(msg);    \
                return;       \
            }                 \
        } while (0)

static bool
expr_contains_float_constant(const wl_ir_expr_t *expr)
{
    if (!expr)
        return false;
    if (expr->type == WL_IR_EXPR_CONST_FLOAT)
        return true;
    for (uint32_t i = 0; i < expr->child_count; i++) {
        if (expr_contains_float_constant(expr->children[i]))
            return true;
    }
    return false;
}

static bool
node_contains_float_constant(const wirelog_ir_node_t *node)
{
    if (!node)
        return false;
    if (expr_contains_float_constant(node->filter_expr)
        || expr_contains_float_constant(node->agg_expr))
        return true;
    for (uint32_t i = 0; node->project_exprs
        && i < node->project_count; i++) {
        if (expr_contains_float_constant(node->project_exprs[i]))
            return true;
    }
    for (uint32_t i = 0; i < node->child_count; i++) {
        if (node_contains_float_constant(node->children[i]))
            return true;
    }
    return false;
}

static wl_ir_expr_t *
find_expr_type(const wirelog_ir_node_t *node, wl_ir_expr_type_t type)
{
    if (!node)
        return NULL;
    const wl_ir_expr_t *exprs[] = {
        node->filter_expr, node->agg_expr
    };
    for (size_t i = 0; i < sizeof(exprs) / sizeof(exprs[0]); i++) {
        if (exprs[i] && exprs[i]->type == type)
            return (wl_ir_expr_t *)exprs[i];
        if (exprs[i]) {
            for (uint32_t c = 0; c < exprs[i]->child_count; c++) {
                if (exprs[i]->children[c]->type == type)
                    return exprs[i]->children[c];
            }
        }
    }
    for (uint32_t i = 0; node->project_exprs
        && i < node->project_count; i++) {
        if (node->project_exprs[i]
            && node->project_exprs[i]->type == type)
            return node->project_exprs[i];
    }
    for (uint32_t i = 0; i < node->child_count; i++) {
        wl_ir_expr_t *found = find_expr_type(node->children[i], type);
        if (found)
            return found;
    }
    return NULL;
}

static const wl_plan_op_t *
find_plan_op(const wl_plan_t *plan, wl_plan_op_type_t type)
{
    if (!plan)
        return NULL;
    for (uint32_t s = 0; s < plan->stratum_count; s++) {
        for (uint32_t r = 0; r < plan->strata[s].relation_count; r++) {
            const wl_plan_relation_t *rel = &plan->strata[s].relations[r];
            for (uint32_t o = 0; o < rel->op_count; o++) {
                if (rel->ops[o].op == type)
                    return &rel->ops[o];
            }
        }
    }
    return NULL;
}

static void
test_extension_call_ir_and_plan(void)
{
    TEST("scalar extension call lowers to IR and postfix plan");
    const char *src = ".decl src(x: int64)\n"
        ".decl out(x: int64)\n"
        "out(x) :- src(x), @call(\"math.is_even\", x).\n";
    wirelog_error_t err;
    wirelog_program_t *prog = wirelog_parse_string(src, &err);
    ASSERT(prog != NULL, "extension filter failed to parse and lower");
    wl_ir_expr_t *call = find_expr_type(prog->rules[0].ir_root,
            WL_IR_EXPR_EXTENSION_CALL);
    ASSERT(call != NULL, "extension call missing from IR");
    ASSERT(strcmp(call->extension_name, "math.is_even") == 0,
        "extension name missing from IR");
    ASSERT(call->child_count == 1 && call->children[0]->type == WL_IR_EXPR_VAR,
        "extension arguments missing from IR");

    wl_ir_expr_t *clone = wl_ir_expr_clone(call);
    ASSERT(clone != NULL && clone != call, "extension IR clone failed");
    ASSERT(clone->extension_name != call->extension_name
        && strcmp(clone->extension_name, call->extension_name) == 0,
        "extension name was not deep-cloned");
    wl_ir_expr_free(clone);

    wl_plan_t *plan = NULL;
    ASSERT(wl_plan_from_program(prog, &plan) == 0 && plan != NULL,
        "direct extension filter failed to generate a plan");
    ASSERT(find_plan_op(plan, WL_PLAN_OP_FILTER) != NULL,
        "direct extension filter plan is missing");
    wl_plan_free(plan);

    wl_plan_expr_buffer_t serialized = { 0 };
    ASSERT(wl_exec_plan_gen_serialize_expr_for_test(call, &serialized) == 0,
        "extension serialization helper failed");
    const uint8_t expected[] = {
        WL_PLAN_EXPR_VAR, 1, 0, 'x',
        WL_PLAN_EXPR_EXTENSION_CALL, 12, 0,
        'm', 'a', 't', 'h', '.', 'i', 's', '_', 'e', 'v', 'e', 'n',
        1, 0, 0, 0
    };
    ASSERT(serialized.size == sizeof(expected),
        "extension postfix plan has unexpected size");
    ASSERT(memcmp(serialized.data, expected, sizeof(expected)) == 0,
        "extension postfix bytes are not stable");
    free(serialized.data);

    {
        static const uint32_t argument_types[] = {
            WIRELOG_EXTENSION_VALUE_INT64
        };
        wirelog_extension_registry_t *registry
            = wirelog_extension_registry_create();
        wirelog_extension_descriptor_t descriptor = {
            WIRELOG_EXTENSION_ABI_VERSION,
            sizeof(descriptor),
            "math.is_even",
            1,
            argument_types,
            WIRELOG_EXTENSION_VALUE_BOOL,
            test_extension_invoke,
            NULL,
            NULL,
            UINT64_C(0x0102030405060708),
            7
        };
        wirelog_extension_snapshot_t *snapshot = NULL;
        ASSERT(registry != NULL
            && wirelog_extension_register(registry, &descriptor) == 0,
            "metadata descriptor registration failed");
        snapshot = wirelog_extension_snapshot_acquire(registry);
        ASSERT(snapshot != NULL, "metadata snapshot acquire failed");
        wl_plan_expr_buffer_t versioned = { 0 };
        ASSERT(wl_exec_plan_gen_serialize_expr_with_snapshot_for_test(
                call, snapshot, &versioned) == 0,
            "versioned extension serialization failed");
        const uint8_t expected_versioned[] = {
            WL_PLAN_EXPR_VAR, 1, 0, 'x',
            WL_PLAN_EXPR_EXTENSION_CALL_ABI, 12, 0,
            'm', 'a', 't', 'h', '.', 'i', 's', '_', 'e', 'v', 'e', 'n',
            1, 0, 0, 0,
            0x08, 0x07, 0x06, 0x05, 0x04, 0x03, 0x02, 0x01,
            7, 0, 0, 0
        };
        ASSERT(versioned.size == sizeof(expected_versioned)
            && memcmp(versioned.data, expected_versioned,
            sizeof(expected_versioned)) == 0,
            "versioned extension postfix bytes are not stable");
        free(versioned.data);
        wirelog_extension_snapshot_release(snapshot);
        ASSERT(wirelog_extension_unregister(registry, "math.is_even") == 0
            && wirelog_extension_registry_destroy(registry) == 0,
            "metadata registry destroy failed");
    }

    {
        wirelog_extension_registry_t *empty_registry
            = wirelog_extension_registry_create();
        wirelog_extension_snapshot_t *empty_snapshot
            = empty_registry
            ? wirelog_extension_snapshot_acquire(empty_registry) : NULL;
        wl_plan_t *missing_plan = NULL;
        ASSERT(empty_registry != NULL && empty_snapshot != NULL,
            "empty snapshot setup failed");
        ASSERT(wl_plan_from_program_with_snapshot(prog, empty_snapshot,
            &missing_plan) != 0 && missing_plan == NULL
            && strstr(wirelog_program_get_plan_error(prog),
            "absent from the pinned snapshot") != NULL,
            "missing snapshot descriptor did not fail with a diagnostic");
        wirelog_extension_snapshot_release(empty_snapshot);
        ASSERT(wirelog_extension_registry_destroy(empty_registry) == 0,
            "empty snapshot registry destroy failed");
    }

    {
        const char *string_src = ".decl src(x: string)\n"
            ".decl out(x: string)\n"
            "out(@call(\"text.keep\", x)) :- src(x).\n";
        wirelog_program_t *string_prog = wirelog_parse_string(string_src,
                &err);
        ASSERT(string_prog != NULL, "string MAP extension failed to parse");
        wl_plan_t *string_plan = NULL;
        ASSERT(wl_plan_from_program(string_prog, &string_plan) == 0
            && string_plan != NULL, "string MAP extension plan failed");
        const wl_plan_op_t *map = find_plan_op(string_plan, WL_PLAN_OP_MAP);
        const uint8_t string_var[] = {
            WL_PLAN_EXPR_VAR_STRING, 4, 0, 'c', 'o', 'l', '0',
            WL_PLAN_EXPR_EXTENSION_CALL, 9, 0,
            't', 'e', 'x', 't', '.', 'k', 'e', 'e', 'p',
            1, 0, 0, 0
        };
        ASSERT(map != NULL && map->map_exprs != NULL
            && map->map_exprs[0].size == sizeof(string_var)
            && memcmp(map->map_exprs[0].data, string_var,
            sizeof(string_var)) == 0,
            "string variable postfix encoding is not stable");
        wl_plan_free(string_plan);
        wirelog_program_free(string_prog);
    }

    wirelog_program_free(prog);
    PASS();
}

static void
test_existing_expression_plan_encoding_unchanged(void)
{
    TEST("ordinary expression plan encoding remains unchanged");
    const char *src = ".decl src(x: int64)\n"
        ".decl out(x: int64)\n"
        "out(x) :- src(x), x = 7.\n";
    wirelog_error_t err;
    wirelog_program_t *prog = wirelog_parse_string(src, &err);
    ASSERT(prog != NULL, "ordinary expression failed to parse");
    wl_plan_t *plan = NULL;
    ASSERT(wl_plan_from_program(prog, &plan) == 0 && plan != NULL,
        "ordinary expression failed to generate a plan");
    const wl_plan_op_t *filter = find_plan_op(plan, WL_PLAN_OP_FILTER);
    const uint8_t expected[] = {
        WL_PLAN_EXPR_VAR, 4, 0, 'c', 'o', 'l', '0',
        WL_PLAN_EXPR_CONST_INT, 7, 0, 0, 0, 0, 0, 0, 0,
        WL_PLAN_EXPR_CMP_EQ
    };
    ASSERT(filter != NULL && filter->filter_expr.size == sizeof(expected),
        "ordinary filter encoding changed size");
    ASSERT(memcmp(filter->filter_expr.data, expected, sizeof(expected)) == 0,
        "ordinary filter encoding changed");
    wl_plan_free(plan);
    wirelog_program_free(prog);
    PASS();
}

static void
test_extension_call_unsupported_contexts_rejected(void)
{
    TEST("extension calls reject unsupported contexts deterministically");
    const char *sources[] = {
        ".decl src(x: int64)\n.decl out(x: int64)\n"
        "out(x) :- @call(\"math.answer\", x), src(x).\n",
        ".decl src(x: int64)\n.decl out(x: int64)\n"
        "out(@call(\"math.answer\", x)) :- src(x).\n",
        ".decl src(x: int64)\n.decl out(x: int64)\n"
        "out(x) :- src(x), !@call(\"math.answer\", x).\n",
        ".decl src(x: int64)\n.decl out(x: int64)\n"
        "out(x) :- src(x), @call(\"math.outer\", "
        "@call(\"math.inner\", x)).\n"
    };
    for (size_t i = 0; i < sizeof(sources) / sizeof(sources[0]); i++) {
        wirelog_error_t err;
        char diagnostic[512] = { 0 };
        wirelog_program_t *prog = wl_ir_parse_string_err(sources[i], &err,
                diagnostic, sizeof(diagnostic));
        if (i == 0) {
            ASSERT(prog == NULL, "leading extension call was silently kept");
            ASSERT(strstr(diagnostic, "before any relation scan") != NULL,
                "leading extension call lacks an IR diagnostic");
            continue;
        }
        if (i == 1) {
            wl_plan_t *plan = NULL;
            ASSERT(prog != NULL, "direct MAP extension call failed to parse");
            ASSERT(wl_plan_from_program(prog, &plan) == 0 && plan != NULL,
                "direct MAP extension call failed to generate a plan");
            ASSERT(find_plan_op(plan, WL_PLAN_OP_MAP) != NULL,
                "direct MAP extension call has no MAP operator");
            wl_plan_free(plan);
            wirelog_program_free(prog);
            continue;
        }
        if (prog) {
            wl_plan_t *plan = NULL;
            ASSERT(wl_plan_from_program(prog, &plan) != 0 && plan == NULL,
                "unsupported extension context generated a plan");
            ASSERT(wirelog_program_get_plan_error(prog)[0] != '\0',
                "unsupported extension context lacks a diagnostic");
            wirelog_program_free(prog);
        } else {
            ASSERT(err == WIRELOG_ERR_PARSE,
                "unsupported extension context returned wrong parse error");
        }
    }

    {
        const char *src = ".decl src(x: int64)\n"
            ".decl out(x: int64)\n"
            "out(x) :- src(x), @call(\"math.answer\", x).\n";
        wirelog_error_t err;
        wirelog_program_t *prog = wirelog_parse_string(src, &err);
        ASSERT(prog != NULL, "length-validation fixture failed to parse");
        wl_ir_expr_t *call = find_expr_type(prog->rules[0].ir_root,
                WL_IR_EXPR_EXTENSION_CALL);
        ASSERT(call != NULL, "length-validation call missing from IR");
        char *long_name = (char *)malloc(UINT16_MAX + 2u);
        ASSERT(long_name != NULL, "length-validation allocation failed");
        memset(long_name, 'a', UINT16_MAX + 1u);
        long_name[UINT16_MAX + 1u] = '\0';
        free(call->extension_name);
        call->extension_name = long_name;
        wl_plan_t *plan = NULL;
        ASSERT(wl_plan_from_program(prog, &plan) != 0 && plan == NULL,
            "overlong extension name was serialized");
        wirelog_program_free(prog);
    }
    PASS();
}

static void
test_optimized_flatmap_extension_filter_rejected(void)
{
    TEST("optimized FLATMAP extension filter is rejected");
    const char *src = ".decl src(x: int64)\n"
        ".decl out(x: int64)\n"
        "out(x) :- src(x), @call(\"math.answer\", x).\n";
    wirelog_error_t err;
    wirelog_program_t *prog = wirelog_parse_string(src, &err);
    ASSERT(prog != NULL, "optimized FLATMAP fixture failed to parse");
    ASSERT(wirelog_optimize(prog, &err),
        "optimized FLATMAP fixture failed to optimize");
    ASSERT(prog->rules[0].ir_root != NULL
        && prog->rules[0].ir_root->type == WIRELOG_IR_FLATMAP,
        "optimizer did not produce the FLATMAP regression shape");
    wl_plan_t *plan = NULL;
    ASSERT(wl_plan_from_program(prog, &plan) != 0 && plan == NULL,
        "optimized FLATMAP extension filter generated a plan");
    ASSERT(strstr(wirelog_program_get_plan_error(prog),
        "MAP/FLATMAP") != NULL,
        "optimized FLATMAP rejection lacks a deterministic diagnostic");
    wirelog_program_free(prog);
    PASS();
}

static char *
test_copy_string(const char *value)
{
    size_t length = strlen(value) + 1;
    char *copy = (char *)malloc(length);
    if (copy)
        memcpy(copy, value, length);
    return copy;
}

static wirelog_ir_node_t *
test_wrap_right_filter(wirelog_ir_node_t *right)
{
    wirelog_ir_node_t *filter = wl_ir_node_create(WIRELOG_IR_FILTER);
    wl_ir_expr_t *call = wl_ir_expr_create(WL_IR_EXPR_EXTENSION_CALL);
    if (!filter || !call) {
        wl_ir_node_free(filter);
        wl_ir_expr_free(call);
        return NULL;
    }
    filter->filter_expr = call;
    call->extension_name = test_copy_string("test.right");
    if (!call->extension_name || wl_ir_node_add_child(filter, right) != 0) {
        wl_ir_node_free(filter);
        return NULL;
    }
    return filter;
}

static void
test_extension_right_filters_rejected(void)
{
    TEST("extension right-filters reject deterministically");
    const char *sources[] = {
        ".decl a(x: int64, y: int64)\n.decl b(y: int64, z: int64)\n"
        ".decl blocked(z: int64)\n.decl out(x: int64)\n"
        "out(x) :- a(x, y), b(y, z), !blocked(z).\n",
        k_semijoin_chain_src
    };
    const wirelog_ir_node_type_t types[] = {
        WIRELOG_IR_ANTIJOIN, WIRELOG_IR_SEMIJOIN
    };
    for (size_t i = 0; i < sizeof(sources) / sizeof(sources[0]); i++) {
        wirelog_error_t err;
        wirelog_program_t *prog = wirelog_parse_string(
            i == 1 ? k_semijoin_chain_src : sources[i], &err);
        ASSERT(prog != NULL, "right-filter fixture failed to parse");
        if (i == 1) {
            wl_fusion_apply(prog, NULL);
            wl_jpp_apply(prog, NULL);
            wl_sip_apply(prog, NULL);
        }
        wirelog_ir_node_t *joinlike = NULL;
        for (uint32_t r = 0; r < prog->rule_count && !joinlike; r++)
            joinlike = find_composite_left_joinlike(prog->rules[r].ir_root,
                    types[i]);
        ASSERT(joinlike != NULL, "right-filter joinlike node missing");
        wirelog_ir_node_t *right = joinlike->children[1];
        joinlike->children[1] = test_wrap_right_filter(right);
        ASSERT(joinlike->children[1] != NULL, "right-filter wrapper failed");
        ASSERT(wl_ir_program_rebuild_relation_irs(prog) == 0,
            "right-filter IR rebuild failed");
        wl_plan_t *plan = NULL;
        ASSERT(wl_plan_from_program(prog, &plan) != 0 && plan == NULL,
            "extension right-filter generated a plan");
        ASSERT(strstr(wirelog_program_get_plan_error(prog), "right-filter")
            != NULL, "right-filter rejection lacks a deterministic diagnostic");
        wirelog_program_free(prog);
    }
    PASS();
}

static wirelog_ir_node_t *find_wide_join(wirelog_ir_node_t *node) {
    if (!node) return NULL;
    if (node->type == WIRELOG_IR_JOIN) return node;
    for (uint32_t i = 0; i < node->child_count; ++i) {
        wirelog_ir_node_t *got = find_wide_join(node->children[i]);
        if (got) return got;
    }
    return NULL;
}
static void test_wide_right_filter_guards(void) {
    TEST("full RHS chain checks deep extensions and skips null predicates");
    for (unsigned mode = 0; mode < 2; ++mode) {
        char source[4096];
        size_t at = (size_t)snprintf(source, sizeof(source),
                ".decl left(k:int64)\n.decl right(k:int64");
        for (unsigned i = 0; i < 33; ++i)
            at += (size_t)snprintf(source+at, sizeof(source)-at,
                    ",c%u:int64", i);
        at += (size_t)snprintf(source+at, sizeof(source)-at,
                ")\n.decl out(k:int64)\nout(k):-left(k),right(k");
        for (unsigned i = 0; i < 33; ++i)
            at += (size_t)snprintf(source+at, sizeof(source)-at, ",1");
        at += (size_t)snprintf(source+at, sizeof(source)-at, ").\n");
        ASSERT(at < sizeof(source), "fixture text overflow");
        wirelog_error_t err;
        wirelog_program_t *prog = wirelog_parse_string(source, &err);
        ASSERT(prog, "wide filter parse");
        wirelog_ir_node_t *join = find_wide_join(prog->rules[0].ir_root);
        ASSERT(join && join->child_count == 2, "wide JOIN missing");
        wirelog_ir_node_t **base = &join->children[1];
        unsigned count = 0;
        while ((*base)->type == WIRELOG_IR_FILTER) {
            if (mode) {
                wl_ir_expr_free((*base)->filter_expr);
                (*base)->filter_expr = NULL;
            }
            count++; base = &(*base)->children[0];
        }
        ASSERT(count == 33, "not a genuine33-predicate RHS chain");
        if (!mode) {
            *base = test_wrap_right_filter(*base);
            ASSERT(*base, "deep extension wrapper");
        }
        ASSERT(!wl_ir_program_rebuild_relation_irs(prog), "IR rebuild");
        wl_plan_t *plan = NULL;
        int rc = wl_plan_from_program(prog, &plan);
        if (!mode) {
            ASSERT(rc && !plan, "deep extension escaped full-chain guard");
        } else {
            ASSERT(!rc && plan, "null predicates rejected");
            unsigned joins = 0;
            for (uint32_t st = 0; st < plan->stratum_count; ++st)
                for (uint32_t r = 0; r < plan->strata[st].relation_count; ++r)
                    for (uint32_t o = 0;
                        o < plan->strata[st].relations[r].op_count; ++o) {
                        const wl_plan_op_t *op =
                            &plan->strata[st].relations[r].ops[o];
                        if (op->op == WL_PLAN_OP_JOIN) {
                            joins++;
                            ASSERT(!op->right_filter_expr.data &&
                                !op->right_filter_expr.size,
                                "null chain emitted bytes");
                        }
                    }
            ASSERT(joins == 1, "expected actual JOIN occurrence");
        }
        wl_plan_free(plan); wirelog_program_free(prog);
    }
    PASS();
}

/* ----------------------------------------------------------------
 * Snapshot counting callback
 * ---------------------------------------------------------------- */

struct count_ctx {
    int64_t count;
};

static void
count_cb(const char *relation, const int64_t *row, uint32_t ncols,
    void *user_data)
{
    struct count_ctx *ctx = (struct count_ctx *)user_data;
    ctx->count++;
    (void)relation;
    (void)row;
    (void)ncols;
}

/* ----------------------------------------------------------------
 * Test: Simple TC program generates valid plan
 * ---------------------------------------------------------------- */

static void
test_tc_plan_generation(void)
{
    TEST("TC plan generation");

    const char *src = ".decl edge(x: int32, y: int32)\n"
        "edge(1, 2). edge(2, 3). edge(3, 4).\n"
        ".decl tc(x: int32, y: int32)\n"
        "tc(x, y) :- edge(x, y).\n"
        "tc(x, z) :- tc(x, y), edge(y, z).\n";

    wirelog_error_t err;
    wirelog_program_t *prog = wirelog_parse_string(src, &err);
    ASSERT(prog != NULL, "parse failed");

    wl_fusion_apply(prog, NULL);
    wl_jpp_apply(prog, NULL);
    wl_sip_apply(prog, NULL);

    wl_plan_t *plan = NULL;
    int rc = wl_plan_from_program(prog, &plan);
    ASSERT(rc == 0, "wl_plan_from_program failed");
    ASSERT(plan != NULL, "plan is NULL");

    /* Should have at least 1 stratum */
    ASSERT(plan->stratum_count >= 1, "no strata");

    /* Should have at least 1 relation (tc) in some stratum */
    int found_tc = 0;
    int checked_delta_names = 0;
    for (uint32_t s = 0; s < plan->stratum_count; s++) {
        for (uint32_t r = 0; r < plan->strata[s].relation_count; r++) {
            const wl_plan_relation_t *relation
                = &plan->strata[s].relations[r];
            if (relation->name) {
                ASSERT(relation->delta_name != NULL,
                    "plan relation delta name is missing");
                char expected[256];
                int written = snprintf(expected, sizeof(expected), "$d$%s",
                        relation->name);
                ASSERT(written >= 0 && (size_t)written < sizeof(expected),
                    "delta name fixture unexpectedly too long");
                ASSERT(strcmp(relation->delta_name, expected) == 0,
                    "plan relation delta name mismatch");
                ASSERT(relation->delta_name[written] == '\0',
                    "plan relation delta name not terminated");
                checked_delta_names++;
            }
            if (relation->name && strcmp(relation->name, "tc") == 0) {
                found_tc = 1;
                ASSERT(relation->op_count > 0,
                    "tc has no ops");
            }
        }
    }
    ASSERT(found_tc, "tc relation not found in plan");
    ASSERT(checked_delta_names > 0, "no plan delta names were checked");

    /* edge should be an EDB */
    int found_edge_edb = 0;
    for (uint32_t i = 0; i < plan->edb_count; i++) {
        if (plan->edb_relations[i]
            && strcmp(plan->edb_relations[i], "edge") == 0)
            found_edge_edb = 1;
    }
    ASSERT(found_edge_edb, "edge not in EDB list");

    wl_plan_free(plan);
    wirelog_program_free(prog);
    PASS();
}

static void
test_delta_name_invariant(void)
{
    TEST("delta name prefix and termination invariant");
    char *name = wl_test_make_delta_name("edge");
    ASSERT(name != NULL, "non-empty delta name allocation failed");
    ASSERT(strcmp(name, "$d$edge") == 0, "delta name content mismatch");
    ASSERT(name[strlen("$d$edge")] == '\0', "delta name not terminated");
    free(name);

    char *empty = wl_test_make_delta_name("");
    ASSERT(empty != NULL, "empty delta name allocation failed");
    ASSERT(strcmp(empty, "$d$") == 0, "empty delta name mismatch");
    ASSERT(empty[3] == '\0', "empty delta name not terminated");
    free(empty);
    PASS();
}

static void
test_plan_generation_preinterns_static_string_literals(void)
{
    TEST("plan generation pre-interns static string literals");

    const char *src = ".decl trigger(value: symbol)\n"
        ".decl unused(value: symbol, plane: symbol)\n"
        "unused(X, \"data\") :- trigger(X).\n";

    wirelog_error_t err;
    wirelog_program_t *prog = wirelog_parse_string(src, &err);
    ASSERT(prog != NULL, "parse failed");
    ASSERT(wl_intern_get(prog->intern, "data") < 0,
        "parser unexpectedly interned projection literal");

    ASSERT(wl_fusion_apply(prog, NULL) == 0, "fusion failed");
    ASSERT(wl_jpp_apply(prog, NULL) == 0, "JPP failed");
    ASSERT(wl_sip_apply(prog, NULL) == 0, "SIP failed");

    wl_plan_t *plan = NULL;
    int rc = wl_plan_from_program(prog, &plan);
    ASSERT(rc == 0, "plan generation failed");
    ASSERT(wl_intern_get(prog->intern, "data") >= 0,
        "plan generation did not intern projection literal");

    wl_plan_free(plan);
    wirelog_program_free(prog);
    PASS();
}

/* ----------------------------------------------------------------
 * Test: TC end-to-end via columnar session
 * ---------------------------------------------------------------- */

static void
test_tc_end_to_end(void)
{
    TEST("TC end-to-end columnar session");

    const char *src = ".decl edge(x: int32, y: int32)\n"
        "edge(1, 2). edge(2, 3). edge(3, 4).\n"
        ".decl tc(x: int32, y: int32)\n"
        "tc(x, y) :- edge(x, y).\n"
        "tc(x, z) :- tc(x, y), edge(y, z).\n";

    wirelog_error_t err;
    wirelog_program_t *prog = wirelog_parse_string(src, &err);
    ASSERT(prog != NULL, "parse failed");

    wl_fusion_apply(prog, NULL);
    wl_jpp_apply(prog, NULL);
    wl_sip_apply(prog, NULL);

    wl_plan_t *plan = NULL;
    int rc = wl_plan_from_program(prog, &plan);
    ASSERT(rc == 0, "plan generation failed");

    wl_session_t *sess = NULL;
    rc = wl_session_create(wl_backend_columnar(), plan, 1, &sess);
    ASSERT(rc == 0, "session create failed");

    rc = wl_session_load_facts(sess, prog);
    ASSERT(rc == 0, "load facts failed");

    struct count_ctx ctx = { 0 };
    rc = wl_session_snapshot(sess, count_cb, &ctx);
    ASSERT(rc == 0, "snapshot failed");
    ASSERT(ctx.count > 0, "no tuples produced");

    /* TC on 1->2->3->4 should produce 6 tuples:
     * tc(1,2), tc(2,3), tc(3,4), tc(1,3), tc(2,4), tc(1,4) */
    ASSERT(ctx.count == 6, "expected 6 TC tuples");

    wl_session_destroy(sess);
    wl_plan_free(plan);
    wirelog_program_free(prog);
    PASS();
}

static void
test_join_project_fusion_plan_shape(void)
{
    TEST("JOIN project fusion plan shape");

    const char *src = ".decl a(x: int32, y: int32)\n"
        ".decl b(y: int32, z: int32)\n"
        ".decl r(x: int32, z: int32)\n"
        "r(x, z) :- a(x, y), b(y, z).\n";

    wirelog_error_t err;
    wirelog_program_t *prog = wirelog_parse_string(src, &err);
    ASSERT(prog != NULL, "parse failed");

    wl_fusion_apply(prog, NULL);
    wl_jpp_apply(prog, NULL);
    wl_sip_apply(prog, NULL);

    wl_plan_t *plan = NULL;
    int rc = wl_plan_from_program(prog, &plan);
    ASSERT(rc == 0, "plan generation failed");

    const wl_plan_relation_t *rp = NULL;
    for (uint32_t s = 0; s < plan->stratum_count && !rp; s++) {
        for (uint32_t r = 0; r < plan->strata[s].relation_count; r++) {
            const wl_plan_relation_t *cand = &plan->strata[s].relations[r];
            if (cand->name && strcmp(cand->name, "r") == 0) {
                rp = cand;
                break;
            }
        }
    }
    ASSERT(rp != NULL, "relation r not found");

    const wl_plan_op_t *join = NULL;
    for (uint32_t i = 0; i < rp->op_count; i++) {
        ASSERT(rp->ops[i].op != WL_PLAN_OP_MAP,
            "pure join projection should not leave MAP");
        if (rp->ops[i].op == WL_PLAN_OP_JOIN)
            join = &rp->ops[i];
    }
    ASSERT(join != NULL, "JOIN not found");
    ASSERT(join->project_count == 2, "JOIN should carry projection width");
    ASSERT(join->project_indices != NULL, "JOIN projection indices missing");
    ASSERT(join->project_indices[0] == 0, "first projected column should be x");
    ASSERT(join->project_indices[1] == 3,
        "second projected column should be z");

    wl_plan_free(plan);
    wirelog_program_free(prog);
    PASS();
}

static void
test_join_project_fusion_keeps_computed_map(void)
{
    TEST("JOIN project fusion keeps computed MAP");

    const char *src = ".decl a(x: int32, y: int32)\n"
        ".decl b(y: int32, z: int32)\n"
        ".decl r(x: int32, z: int32)\n"
        "r(x + 1, z) :- a(x, y), b(y, z).\n";

    wirelog_error_t err;
    wirelog_program_t *prog = wirelog_parse_string(src, &err);
    ASSERT(prog != NULL, "parse failed");

    wl_fusion_apply(prog, NULL);
    wl_jpp_apply(prog, NULL);
    wl_sip_apply(prog, NULL);

    wl_plan_t *plan = NULL;
    int rc = wl_plan_from_program(prog, &plan);
    ASSERT(rc == 0, "plan generation failed");

    bool found_map = false;
    for (uint32_t s = 0; s < plan->stratum_count; s++) {
        for (uint32_t r = 0; r < plan->strata[s].relation_count; r++) {
            const wl_plan_relation_t *rp = &plan->strata[s].relations[r];
            if (!rp->name || strcmp(rp->name, "r") != 0)
                continue;
            for (uint32_t i = 0; i < rp->op_count; i++)
                if (rp->ops[i].op == WL_PLAN_OP_MAP)
                    found_map = true;
        }
    }
    ASSERT(found_map, "computed projection should keep MAP");

    wl_plan_free(plan);
    wirelog_program_free(prog);
    PASS();
}

static void
test_multiway_expanded_count(void)
{
    TEST("recursive expansion bounds for flat and fused layouts");
    uint32_t count = 99;
    ASSERT(!wl_plan_test_expanded_count(65536, 65536, false, &count)
        && count == 99, "flat branch product exceeds the plan count");
    ASSERT(!wl_plan_test_expanded_count(UINT32_MAX, 2, true, &count)
        && count == 99, "fused branch terminator exceeds the plan count");
    ASSERT(wl_plan_test_expanded_count(65536, 65536, true, &count)
        && count == 65537, "fused arrays have independent counts");
    ASSERT(wl_plan_test_expanded_count(7, 4, false, &count)
        && count == 33, "four copies with CONCAT and final CONSOLIDATE");
    PASS();
}

static void
test_linear_union_degree(void)
{
    TEST(
        "UNION alternatives preserve linear degree, but a later recursive JOIN adds degree");
    wl_plan_op_t ops[8] = {0};
    uint32_t positions[] = {0, 3};
    ops[0].op = WL_PLAN_OP_VARIABLE;
    ops[1].op = WL_PLAN_OP_VARIABLE;
    ops[2].op = WL_PLAN_OP_CONCAT;
    ops[3].op = WL_PLAN_OP_JOIN;
    ops[4].op = WL_PLAN_OP_CONSOLIDATE;
    ASSERT(!wl_plan_test_delta_alternatives_linear(ops, 5, positions, 2),
        "(recursive UNION seed) JOIN recursive remains nonlinear");
    ops[3].op = WL_PLAN_OP_VARIABLE;
    ops[4].op = WL_PLAN_OP_FILTER;
    ops[5].op = WL_PLAN_OP_MAP;
    ops[6].op = WL_PLAN_OP_CONCAT;
    ops[7].op = WL_PLAN_OP_CONSOLIDATE;
    ASSERT(wl_plan_test_delta_alternatives_linear(ops, 8, positions, 2),
        "separate recursive alternatives with row-local operations are linear");
    ops[4].opaque_data = &positions;
    ASSERT(!wl_plan_test_delta_alternatives_linear(ops, 8, positions, 2),
        "opaque operations retain established rewriting");
    ops[4].opaque_data = NULL; ops[4].op = WL_PLAN_OP_REDUCE;
    ASSERT(!wl_plan_test_delta_alternatives_linear(ops, 8, positions, 2),
        "aggregates retain established rewriting");
    ops[0].op = WL_PLAN_OP_CONCAT;
    ASSERT(!wl_plan_test_delta_alternatives_linear(ops, 8, positions, 2),
        "stack underflow does not qualify");
    ops[0].op = ops[1].op = WL_PLAN_OP_VARIABLE;
    ASSERT(!wl_plan_test_delta_alternatives_linear(ops, 2, positions, 1),
        "multiple final stack values do not qualify");
    PASS();
}

static void
test_default_linear_union_plan(void)
{
    TEST("default compiler keeps linear recursive UNION alternatives ordinary");
    const char *src = ".decl seed(x:int64,y:int64)\n"
        ".decl edge(x:int64,y:int64)\n.decl reverse(x:int64,y:int64)\n"
        ".decl reach(x:int64,y:int64)\n.decl back(x:int64,y:int64)\n"
        ".decl mirror(x:int64,y:int64)\nreach(x,y) :- seed(x,y).\n"
        "reach(x,z) :- back(x,y), edge(y,z).\n"
        "reach(x,z) :- reverse(x,y), mirror(y,z).\n"
        "back(y,x) :- reach(x,y).\nmirror(x,y) :- reach(x,y), x > 5.\n";
    wirelog_error_t error;
    wirelog_program_t *program = wirelog_parse_string(src, &error);
    ASSERT(program, "linear UNION program parses");
    wl_plan_t *plan = NULL;
    ASSERT(!wl_plan_from_program(program, &plan), "linear UNION plan builds");
    bool found = false; unsigned joins = 0;
    for (uint32_t s = 0; s < plan->stratum_count; ++s)
        for (uint32_t r = 0; r < plan->strata[s].relation_count; ++r) {
            const wl_plan_relation_t *rel = &plan->strata[s].relations[r];
            for (uint32_t i = 0; i < rel->op_count; ++i) {
                ASSERT(rel->ops[i].op != WL_PLAN_OP_K_FUSION,
                    "linear alternatives do not acquire K_FUSION");
                if (!strcmp(rel->name, "reach")) {
                    found = true;
                    joins += rel->ops[i].op == WL_PLAN_OP_JOIN;
                }
            }
        }
    ASSERT(found && joins == 2, "both recursive JOIN branches remain visible");
    wl_plan_free(plan); wirelog_program_free(program);
    PASS();
}

static void
test_k_fusion_sequences_fuse_join_project(void)
{
    TEST("K_FUSION sequences fuse JOIN project");

    const char *src = ".decl p(x: int32, y: int32)\n"
        "p(1, 2).\n"
        "p(x, z) :- p(x, y), p(y, z).\n";

    wirelog_error_t err;
    wirelog_program_t *prog = wirelog_parse_string(src, &err);
    ASSERT(prog != NULL, "parse failed");

    wl_fusion_apply(prog, NULL);
    wl_jpp_apply(prog, NULL);
    wl_sip_apply(prog, NULL);

    wl_plan_t *plan = NULL;
    int rc = wl_plan_from_program(prog, &plan);
    ASSERT(rc == 0, "plan generation failed");

    const wl_plan_op_k_fusion_t *kf = NULL;
    for (uint32_t s = 0; s < plan->stratum_count && !kf; s++) {
        for (uint32_t r = 0; r < plan->strata[s].relation_count && !kf; r++) {
            const wl_plan_relation_t *rel = &plan->strata[s].relations[r];
            if (!rel->name || strcmp(rel->name, "p") != 0)
                continue;
            for (uint32_t i = 0; i < rel->op_count; i++) {
                if (rel->ops[i].op == WL_PLAN_OP_K_FUSION) {
                    ASSERT(rel->ops[i].relation_name
                        && !strcmp(rel->ops[i].relation_name, rel->name),
                        "compiler K_FUSION owns its target binding");
                    kf = (const wl_plan_op_k_fusion_t *)
                        rel->ops[i].opaque_data;
                    break;
                }
            }
        }
    }
    ASSERT(kf != NULL, "K_FUSION not found");
    ASSERT(kf->k >= 2, "K_FUSION should contain delta copies");

    for (uint32_t d = 0; d < kf->k; d++) {
        bool projected_join = false;
        for (uint32_t i = 0; i < kf->k_op_counts[d]; i++) {
            const wl_plan_op_t *op = &kf->k_ops[d][i];
            ASSERT(op->op != WL_PLAN_OP_MAP,
                "pure projection MAP should be fused inside K_FUSION");
            if (op->op == WL_PLAN_OP_JOIN && op->project_count == 2
                && op->project_indices)
                projected_join = true;
        }
        ASSERT(projected_join, "projected JOIN not found in K_FUSION copy");
    }

    wl_plan_free(plan);
    wirelog_program_free(prog);
    PASS();
}

/* ----------------------------------------------------------------
 * Test: SIP-inserted SEMIJOINs must not shift column indices (#955)
 *
 * A SEMIJOIN filters its left input and emits the left columns only.
 * When the plan generator resolved join keys and projections against a
 * column layout that also counted the SEMIJOIN's right side, every index
 * past the first SEMIJOIN was shifted; out-of-range "colN" names then fell
 * back to column 0 in the evaluator, silently dropping derivations.
 *
 * The chain below is the smallest shape that exposes it: five atoms, all
 * variables live in the head (so no projection re-bases the layout), each
 * atom introducing a fresh variable.
 * ---------------------------------------------------------------- */

static const char *k_semijoin_chain_src
    = ".decl a(p1: int64, p2: int64)\n"
    "a(1, 2).\n"
    ".decl b(q1: int64, q2: int64)\n"
    "b(2, 3).\n"
    ".decl c(r1: int64, r2: int64)\n"
    "c(3, 4).\n"
    ".decl d(s1: int64, s2: int64)\n"
    "d(4, 5).\n"
    ".decl e(t1: int64, t2: int64)\n"
    "e(5, 6).\n"
    ".decl chain(c1: int64, c2: int64, c3: int64, c4: int64, c5: int64,"
    " c6: int64)\n"
    "chain(v1, v2, v3, v4, v5, v6) :- a(v1, v2), b(v2, v3), c(v3, v4),"
    " d(v4, v5), e(v5, v6).\n";

/* Declared arity of the relations in k_semijoin_chain_src. */
static uint32_t
chain_rel_width(const char *name)
{
    if (!name)
        return 0;
    if (strcmp(name, "chain") == 0)
        return 6;
    return 2; /* a, b, c, d, e are all binary */
}

static void
test_semijoin_does_not_shift_column_indices(void)
{
    TEST("SEMIJOIN does not shift join key/projection indices");

    wirelog_error_t err;
    wirelog_program_t *prog = wirelog_parse_string(k_semijoin_chain_src, &err);
    ASSERT(prog != NULL, "parse failed");

    wl_fusion_apply(prog, NULL);
    wl_jpp_apply(prog, NULL);
    wl_sip_apply(prog, NULL);

    wl_plan_t *plan = NULL;
    int rc = wl_plan_from_program(prog, &plan);
    ASSERT(rc == 0, "plan generation failed");

    const wl_plan_relation_t *rp = NULL;
    for (uint32_t s = 0; s < plan->stratum_count && !rp; s++) {
        for (uint32_t r = 0; r < plan->strata[s].relation_count; r++) {
            const wl_plan_relation_t *cand = &plan->strata[s].relations[r];
            if (cand->name && strcmp(cand->name, "chain") == 0) {
                rp = cand;
                break;
            }
        }
    }
    ASSERT(rp != NULL, "relation chain not found");

    /* Replay the operator sequence, tracking the width of the relation on
     * top of the evaluator stack, and check every resolved index against
     * the operand widths it will actually see at run time. */
    uint32_t width = 0;
    int saw_semijoin = 0;
    for (uint32_t i = 0; i < rp->op_count; i++) {
        const wl_plan_op_t *op = &rp->ops[i];
        uint32_t rw = op->right_relation ? chain_rel_width(op->right_relation)
                                         : 0;
        if (op->op == WL_PLAN_OP_SEMIJOIN)
            saw_semijoin = 1;
        if (op->op == WL_PLAN_OP_JOIN || op->op == WL_PLAN_OP_SEMIJOIN
            || op->op == WL_PLAN_OP_ANTIJOIN) {
            for (uint32_t k = 0; k < op->key_count; k++) {
                const char *lk = op->left_keys ? op->left_keys[k] : NULL;
                ASSERT(lk != NULL, "missing left key");
                ASSERT(strncmp(lk, "col", 3) == 0, "left key is not colN");
                ASSERT((uint32_t)atoi(lk + 3) < width,
                    "left join key column index out of range");
            }
            uint32_t concat = (op->op == WL_PLAN_OP_JOIN) ? width + rw : width;
            for (uint32_t p = 0; p < op->project_count; p++) {
                if (!op->project_indices)
                    break;
                ASSERT(op->project_indices[p] < concat,
                    "projection index out of range");
            }
        }
        switch (op->op) {
        case WL_PLAN_OP_VARIABLE:
            width = chain_rel_width(op->relation_name);
            break;
        case WL_PLAN_OP_JOIN:
            width = op->project_count ? op->project_count : width + rw;
            break;
        case WL_PLAN_OP_MAP:
        case WL_PLAN_OP_SEMIJOIN:
        case WL_PLAN_OP_ANTIJOIN:
            if (op->project_count)
                width = op->project_count;
            break;
        default:
            break;
        }
    }
    ASSERT(saw_semijoin, "SIP inserted no SEMIJOIN -- test no longer covers "
        "the regression");

    wl_plan_free(plan);
    wirelog_program_free(prog);
    PASS();
}

struct chain_ctx {
    int64_t count;
    int64_t row[8];
    uint32_t ncols;
};

static void
chain_cb(const char *relation, const int64_t *row, uint32_t ncols,
    void *user_data)
{
    struct chain_ctx *ctx = (struct chain_ctx *)user_data;
    if (!relation || strcmp(relation, "chain") != 0)
        return;
    ctx->count++;
    if (ctx->count == 1) {
        ctx->ncols = ncols < 8 ? ncols : 8;
        for (uint32_t i = 0; i < ctx->ncols; i++)
            ctx->row[i] = row[i];
    }
}

static void
test_semijoin_chain_end_to_end(void)
{
    TEST("five-atom chain with SEMIJOINs derives its one tuple");

    wirelog_error_t err;
    wirelog_program_t *prog = wirelog_parse_string(k_semijoin_chain_src, &err);
    ASSERT(prog != NULL, "parse failed");

    wl_fusion_apply(prog, NULL);
    wl_jpp_apply(prog, NULL);
    wl_sip_apply(prog, NULL);

    wl_plan_t *plan = NULL;
    int rc = wl_plan_from_program(prog, &plan);
    ASSERT(rc == 0, "plan generation failed");

    wl_session_t *sess = NULL;
    rc = wl_session_create(wl_backend_columnar(), plan, 1, &sess);
    ASSERT(rc == 0, "session create failed");

    rc = wl_session_load_facts(sess, prog);
    ASSERT(rc == 0, "load facts failed");

    struct chain_ctx ctx = { 0, { 0 }, 0 };
    rc = wl_session_snapshot(sess, chain_cb, &ctx);
    ASSERT(rc == 0, "snapshot failed");

    ASSERT(ctx.count == 1, "expected exactly one chain tuple");
    ASSERT(ctx.ncols == 6, "expected six columns");
    for (uint32_t i = 0; i < 6; i++)
        ASSERT(ctx.row[i] == (int64_t)(i + 1), "unexpected chain tuple value");

    wl_session_destroy(sess);
    wl_plan_free(plan);
    wirelog_program_free(prog);
    PASS();
}

/* Same chain shape, but with a negated atom so the head projection stays a
 * separate MAP instead of being fused into the last JOIN.  The shifted
 * layout corrupted that projection too: the tuple was still derived, with
 * an out-of-range index silently yielding 0 in the last column. */
static const char *k_semijoin_negation_src
    = ".decl a(p1: int64, p2: int64)\n"
    "a(1, 2).\n"
    ".decl b(q1: int64, q2: int64)\n"
    "b(2, 3).\n"
    ".decl n(z1: int64)\n"
    "n(99).\n"
    ".decl c(r1: int64, r2: int64)\n"
    "c(3, 4).\n"
    ".decl d(s1: int64, s2: int64)\n"
    "d(4, 5).\n"
    ".decl chain(c1: int64, c2: int64, c3: int64, c4: int64, c5: int64)\n"
    "chain(v1, v2, v3, v4, v5) :- a(v1, v2), b(v2, v3), !n(v3),"
    " c(v3, v4), d(v4, v5).\n";

static void
test_semijoin_head_projection_values(void)
{
    TEST("SEMIJOIN chain keeps head projection values intact");

    wirelog_error_t err;
    wirelog_program_t *prog
        = wirelog_parse_string(k_semijoin_negation_src, &err);
    ASSERT(prog != NULL, "parse failed");

    wl_fusion_apply(prog, NULL);
    wl_jpp_apply(prog, NULL);
    wl_sip_apply(prog, NULL);

    wl_plan_t *plan = NULL;
    int rc = wl_plan_from_program(prog, &plan);
    ASSERT(rc == 0, "plan generation failed");

    wl_session_t *sess = NULL;
    rc = wl_session_create(wl_backend_columnar(), plan, 1, &sess);
    ASSERT(rc == 0, "session create failed");

    rc = wl_session_load_facts(sess, prog);
    ASSERT(rc == 0, "load facts failed");

    struct chain_ctx ctx = { 0, { 0 }, 0 };
    rc = wl_session_snapshot(sess, chain_cb, &ctx);
    ASSERT(rc == 0, "snapshot failed");

    ASSERT(ctx.count == 1, "expected exactly one chain tuple");
    ASSERT(ctx.ncols == 5, "expected five columns");
    for (uint32_t i = 0; i < 5; i++)
        ASSERT(ctx.row[i] == (int64_t)(i + 1), "unexpected chain tuple value");

    wl_session_destroy(sess);
    wl_plan_free(plan);
    wirelog_program_free(prog);
    PASS();
}

/* ----------------------------------------------------------------
 * Test: a JOIN whose right child is not a relation is rejected
 *
 * wl_plan_op_t.right_relation is a relation name, not a subtree.  A JOIN
 * whose right child is itself a composite node cannot be represented; if
 * plan generation emits it anyway the operator silently matches nothing
 * (Issue #989).
 * ---------------------------------------------------------------- */

static wirelog_ir_node_t *
find_right_deep_candidate(wirelog_ir_node_t *node)
{
    if (!node)
        return NULL;
    if (node->type == WIRELOG_IR_JOIN && node->child_count == 2
        && node->children[0]
        && node->children[0]->type == WIRELOG_IR_JOIN)
        return node;
    for (uint32_t i = 0; i < node->child_count; i++) {
        wirelog_ir_node_t *hit = find_right_deep_candidate(node->children[i]);
        if (hit)
            return hit;
    }
    return NULL;
}

static wirelog_ir_node_t *
find_composite_left_joinlike(wirelog_ir_node_t *node,
    wirelog_ir_node_type_t type)
{
    if (!node)
        return NULL;
    if (node->type == type && node->child_count == 2
        && node->children[0]
        && node->children[0]->type == WIRELOG_IR_JOIN
        && node->children[1] && node->children[1]->relation_name)
        return node;
    for (uint32_t i = 0; i < node->child_count; i++) {
        wirelog_ir_node_t *hit
            = find_composite_left_joinlike(node->children[i], type);
        if (hit)
            return hit;
    }
    return NULL;
}

static void
test_join_with_composite_right_child_rejected(void)
{
    TEST("JOIN with composite right child is rejected");

    const char *src = ".decl a(x: int32, y: int32)\n"
        ".decl b(y: int32, z: int32)\n"
        ".decl c(z: int32, w: int32)\n"
        ".decl out(x: int32, w: int32)\n"
        "a(1, 2). b(2, 3). c(3, 4).\n"
        "out(x, w) :- a(x, y), b(y, z), c(z, w).\n";

    wirelog_error_t err;
    wirelog_program_t *prog = wirelog_parse_string(src, &err);
    ASSERT(prog != NULL, "parse failed");

    /* The parser builds JOIN(JOIN(a, b), c).  Swap the outer JOIN's
     * children to obtain the right-deep JOIN(c, JOIN(a, b)). */
    wirelog_ir_node_t *outer = NULL;
    for (uint32_t r = 0; r < prog->rule_count && !outer; r++) {
        if (prog->rules[r].head_relation
            && strcmp(prog->rules[r].head_relation, "out") == 0)
            outer = find_right_deep_candidate(prog->rules[r].ir_root);
    }
    if (!outer) {
        wirelog_program_free(prog);
        FAIL("no left-deep JOIN chain to invert");
        return;
    }

    wirelog_ir_node_t *tmp = outer->children[0];
    outer->children[0] = outer->children[1];
    outer->children[1] = tmp;

    if (wl_ir_program_rebuild_relation_irs(prog) != 0) {
        wirelog_program_free(prog);
        FAIL("rebuild_relation_irs failed");
        return;
    }

    wl_plan_t *plan = NULL;
    int rc = wl_plan_from_program(prog, &plan);
    if (rc == 0) {
        wl_plan_free(plan);
        wirelog_program_free(prog);
        FAIL("plan generation accepted an unrepresentable JOIN right child");
        return;
    }
    ASSERT(plan == NULL, "plan must not be returned on error");

    wirelog_program_free(prog);
    PASS();
}

static void
test_antijoin_with_composite_right_child_rejected(void)
{
    TEST("ANTIJOIN with composite right child is rejected (#993)");

    const char *src = ".decl a(x: int32, y: int32)\n"
        ".decl b(y: int32, z: int32)\n"
        ".decl blocked(z: int32)\n"
        ".decl out(x: int32)\n"
        "out(x) :- a(x, y), b(y, z), !blocked(z).\n";
    wirelog_error_t err;
    wirelog_program_t *prog = wirelog_parse_string(src, &err);
    ASSERT(prog != NULL, "parse failed");

    wl_plan_t *control = NULL;
    int rc = wl_plan_from_program(prog, &control);
    ASSERT(rc == 0 && control != NULL,
        "unmodified ANTIJOIN plan should be valid");
    wl_plan_free(control);

    wirelog_ir_node_t *anti = NULL;
    for (uint32_t r = 0; r < prog->rule_count && !anti; r++) {
        if (prog->rules[r].head_relation
            && strcmp(prog->rules[r].head_relation, "out") == 0)
            anti = find_composite_left_joinlike(prog->rules[r].ir_root,
                    WIRELOG_IR_ANTIJOIN);
    }
    ASSERT(anti != NULL, "no composite-left ANTIJOIN candidate found");

    uint32_t saved_child_count = anti->child_count;
    anti->child_count = 1;
    ASSERT(wl_ir_program_rebuild_relation_irs(prog) == 0,
        "rebuild_relation_irs failed for missing child");
    wl_plan_t *missing_plan = NULL;
    rc = wl_plan_from_program(prog, &missing_plan);
    ASSERT(rc != 0 && missing_plan == NULL,
        "plan generation accepted a missing ANTIJOIN child");
    anti->child_count = saved_child_count;

    wirelog_ir_node_t *tmp = anti->children[0];
    anti->children[0] = anti->children[1];
    anti->children[1] = tmp;
    ASSERT(wl_ir_program_rebuild_relation_irs(prog) == 0,
        "rebuild_relation_irs failed");

    wl_plan_t *plan = NULL;
    rc = wl_plan_from_program(prog, &plan);
    ASSERT(rc != 0 && plan == NULL,
        "plan generation accepted an unrepresentable ANTIJOIN");
    wirelog_program_free(prog);
    PASS();
}

static void
test_semijoin_with_composite_right_child_rejected(void)
{
    TEST("SEMIJOIN with composite right child is rejected (#993)");

    wirelog_error_t err;
    wirelog_program_t *prog = wirelog_parse_string(k_semijoin_chain_src, &err);
    ASSERT(prog != NULL, "parse failed");
    wl_fusion_apply(prog, NULL);
    wl_jpp_apply(prog, NULL);
    wl_sip_apply(prog, NULL);

    wl_plan_t *control = NULL;
    int rc = wl_plan_from_program(prog, &control);
    ASSERT(rc == 0 && control != NULL,
        "unmodified SEMIJOIN plan should be valid");
    wl_plan_free(control);

    wirelog_ir_node_t *semi = NULL;
    for (uint32_t r = 0; r < prog->rule_count && !semi; r++) {
        if (prog->rules[r].head_relation
            && strcmp(prog->rules[r].head_relation, "chain") == 0)
            semi = find_composite_left_joinlike(prog->rules[r].ir_root,
                    WIRELOG_IR_SEMIJOIN);
    }
    ASSERT(semi != NULL, "no composite-left SEMIJOIN candidate found");

    wirelog_ir_node_t *tmp = semi->children[0];
    semi->children[0] = semi->children[1];
    semi->children[1] = tmp;
    ASSERT(wl_ir_program_rebuild_relation_irs(prog) == 0,
        "rebuild_relation_irs failed");

    wl_plan_t *plan = NULL;
    rc = wl_plan_from_program(prog, &plan);
    ASSERT(rc != 0 && plan == NULL,
        "plan generation accepted an unrepresentable SEMIJOIN");
    wirelog_program_free(prog);
    PASS();
}

static const wl_plan_relation_t *
find_plan_relation(const wl_plan_t *plan, const char *name)
{
    for (uint32_t s = 0; s < plan->stratum_count; s++) {
        for (uint32_t r = 0; r < plan->strata[s].relation_count; r++) {
            const wl_plan_relation_t *rel = &plan->strata[s].relations[r];
            if (rel->name && strcmp(rel->name, name) == 0)
                return rel;
        }
    }
    return NULL;
}

static void
test_generated_ordinary_join_retains_right_filter(void)
{
    TEST("generated ordinary JOIN retains pushed-down right predicates");
    static const struct {
        const char *source;
        uint32_t keys;
    } cases[] = {
        {".decl input(x:int64)\n"
         ".decl right(y:int64,flag:int64)\n"
         ".decl output(x:int64,y:int64)\n"
         "output(x,y) :- input(x), right(y,1).\n", 0},
        {".decl input(k:int64)\n"
         ".decl right(k:int64,flag:int64)\n"
         ".decl output(k:int64)\n"
         "output(k) :- input(k), right(k,1).\n", 1}
    };
    for (unsigned c = 0; c < sizeof(cases) / sizeof(cases[0]); ++c) {
        wirelog_error_t error;
        wirelog_program_t *program = wirelog_parse_string(cases[c].source,
                &error);
        ASSERT(program != NULL, "right-filter program parse failed");
        wl_plan_t *plan = NULL;
        ASSERT(!wl_plan_from_program(program, &plan) && plan,
            "right-filter program must generate an execution plan");
        const wl_plan_relation_t *output = find_plan_relation(plan, "output");
        ASSERT(output && output->op_count >= 2,
            "generated output relation is missing");
        ASSERT(output->ops[0].op == WL_PLAN_OP_VARIABLE
            && output->ops[output->op_count - 1].op ==
            WL_PLAN_OP_CONSOLIDATE,
            "generated body must retain VARIABLE and terminal CONSOLIDATE");
        const wl_plan_op_t *join = NULL;
        for (uint32_t i = 0; i < output->op_count; ++i) {
            const wl_plan_op_t *op = &output->ops[i];
            if (op->op == WL_PLAN_OP_JOIN && op->right_relation
                && !strcmp(op->right_relation, "right")) {
                ASSERT(!join, "generated body has duplicate right JOINs");
                join = op;
            }
        }
        ASSERT(join && join->key_count == cases[c].keys,
            "generated ordinary JOIN has the expected key shape");
        ASSERT(join->right_filter_expr.data
            && join->right_filter_expr.size,
            "right constant must lower to a nonempty JOIN predicate");
        wl_plan_free(plan);
        wirelog_program_free(program);
    }
    PASS();
}

/* Issue #994: side-compound joins must lower from either atom position. */
static void
test_side_compound_lowers_in_either_atom_position(void)
{
    TEST("side compound lowers from any body-atom position (#994)");

    const char *src = ".decl event(id: int64, payload: metadata/4 side)\n"
        ".decl gate(id: int64)\n"
        ".decl hot(id: int64, r: int64)\n"
        "hot(ID, R) :- gate(ID), event(ID, metadata(_, _, _, R)).\n";

    wirelog_error_t err;
    wirelog_program_t *prog = wirelog_parse_string(src, &err);
    ASSERT(prog != NULL, "parse failed");

    wl_plan_t *plan = NULL;
    if (wl_plan_from_program(prog, &plan) != 0 || !plan) {
        wl_plan_free(plan);
        wirelog_program_free(prog);
        FAIL("side compound in a non-first atom must lower");
        return;
    }
    const wl_plan_relation_t *hot = find_plan_relation(plan, "hot");
    ASSERT(hot != NULL, "hot relation plan not found");

    const wl_plan_op_t *chain = NULL;
    const wl_plan_op_t *side = NULL;
    for (uint32_t i = 0; i < hot->op_count; i++) {
        const wl_plan_op_t *op = &hot->ops[i];
        if (op->op != WL_PLAN_OP_JOIN || !op->right_relation)
            continue;
        if (strcmp(op->right_relation, "event") == 0)
            chain = op;
        if (strcmp(op->right_relation, "__compound_metadata_4") == 0)
            side = op;
    }
    ASSERT(chain != NULL, "event join not found");
    ASSERT(side != NULL, "side-compound join not found");
    ASSERT(side > chain, "side join must follow the chain join");
    ASSERT(side->key_count == 1, "side join must have one key");
    ASSERT(strcmp(side->right_keys[0], "col0") == 0,
        "side join must use side handle column");
    wirelog_program_free(prog);
    wl_plan_free(plan);

    /* Control: the same rule with the compound atom first must also lower;
     * both spellings are accepted. */
    const char *ok_src = ".decl event(id: int64, payload: metadata/4 side)\n"
        ".decl gate(id: int64)\n"
        ".decl hot(id: int64, r: int64)\n"
        "hot(ID, R) :- event(ID, metadata(_, _, _, R)), gate(ID).\n";

    wirelog_program_t *ok = wirelog_parse_string(ok_src, &err);
    ASSERT(ok != NULL, "control parse failed");

    wl_plan_t *ok_plan = NULL;
    if (wl_plan_from_program(ok, &ok_plan) != 0) {
        wirelog_program_free(ok);
        FAIL("control: compound-first rule must still lower");
        return;
    }
    wl_plan_free(ok_plan);
    wirelog_program_free(ok);

    PASS();
}

/* ----------------------------------------------------------------
 * Test: wl_plan_free NULL-safe
 * ---------------------------------------------------------------- */

static void
test_plan_free_null(void)
{
    TEST("wl_plan_free NULL-safe");
    wl_plan_free(NULL); /* should not crash */
    PASS();
}

static void
test_plan_generation_diagnostics(void)
{
    TEST("plan-generation diagnostics are retained on the public program");

    ASSERT(wirelog_program_get_plan_error(NULL)[0] == '\0',
        "NULL program must have an empty plan diagnostic");

    const char *src =
        ".decl plan_edge(x: int64, y: int64)\n"
        "plan_edge(1, 2).\n"
        ".decl plan_count(x: int64, n: int64)\n"
        "plan_count(1, 1).\n"
        "plan_count(y, count(n)) :- plan_count(x, n), plan_edge(x, y).\n";
    wirelog_error_t err;
    wirelog_program_t *prog = wirelog_parse_string(src, &err);
    ASSERT(prog != NULL, "diagnostic fixture failed to parse");

    wl_plan_t *plan = NULL;
    ASSERT(wl_plan_from_program(prog, &plan) != 0,
        "recursive count fixture unexpectedly generated a plan");
    ASSERT(plan == NULL, "failed plan generation must leave plan NULL");
    const char *detail = wirelog_program_get_plan_error(prog);
    ASSERT(detail && strstr(detail, "recursive aggregate") != NULL,
        "plan diagnostic must identify recursive aggregate rejection");
    ASSERT(strstr(detail, "plan_count") != NULL,
        "plan diagnostic must identify the rejected relation");

    ASSERT(wl_plan_from_program(prog, NULL) != 0,
        "NULL output must be rejected");
    detail = wirelog_program_get_plan_error(prog);
    ASSERT(strcmp(detail, "execution plan generation failed") == 0,
        "NULL output must retain the generic plan diagnostic");

    wirelog_program_free(prog);

    wirelog_program_t *ok = wirelog_parse_string(
        ".decl plan_ok(x: int64)\nplan_ok(1).\n", &err);
    ASSERT(ok != NULL, "control fixture failed to parse");
    wl_plan_t *ok_plan = NULL;
    ASSERT(wl_plan_from_program(ok, &ok_plan) == 0 && ok_plan != NULL,
        "valid control unexpectedly failed plan generation");
    ASSERT(wirelog_program_get_plan_error(ok)[0] == '\0',
        "successful plan generation must clear its previous diagnostic");
    wl_plan_free(ok_plan);
    wirelog_program_free(ok);
    PASS();
}

static void
test_float_plan_lowering(void)
{
    TEST("float plans lower with typed columnar support");
    wirelog_error_t err;
    const char *sources[] = {
        ".decl value(x: float)\nvalue(1.5).\n",
        ".decl value(x: int64)\nvalue(1.5).\n",
        ".decl value(x: box(float))\nvalue(1.5).\n",
        ".decl value(x: box(float))\n",
        ".decl value(x: box(float) inline)\n",
        ".decl src(x: int64)\nsrc(1).\n"
        ".decl out(x: int64)\nout(1.5) :- src(x).\n",
        ".decl src(x: int64)\nsrc(1).\n"
        ".decl out(x: float)\nout(1.5) :- src(x).\n",
    };
    for (size_t i = 0; i < sizeof(sources) / sizeof(sources[0]); i++) {
        wirelog_program_t *prog = wirelog_parse_string(sources[i], &err);
        if (i == 1 || i == 2) {
            /* #2231: a side compound column holds an integer handle, so a
             * float fact is rejected there as in an integer column. */
            ASSERT(prog == NULL,
                "decimal float fact must not enter integer column");
            continue;
        }
        if (i == 5) {
            /* #2231: a float constant in an int64 head is rejected at load,
             * as a float fact in an int64 column is. */
            ASSERT(prog == NULL,
                "float rule constant must not enter integer column");
            continue;
        }
        ASSERT(prog != NULL, "float fixture failed to parse");
        if (i == 6) {
            ASSERT(prog->rule_count == 1 && prog->rules[0].ir_root != NULL,
                "float rule was not converted to IR");
            ASSERT(node_contains_float_constant(prog->rules[0].ir_root),
                "float rule literal was not preserved in the IR");
        }
        wl_plan_t *plan = NULL;
        int plan_rc = wl_plan_from_program(prog, &plan);
        if (i == 0) {
            ASSERT(plan_rc == 0 && plan != NULL,
                "declared float relation should lower");
            wl_plan_free(plan);
            wirelog_program_free(prog);
            continue;
        }
        if (plan_rc == 0) {
            wl_plan_free(plan);
            wirelog_program_free(prog);
            continue;
        }
        ASSERT(plan == NULL, "rejected float plan must remain NULL");
        const char *detail = wirelog_program_get_plan_error(prog);
        if (i < 3) {
            ASSERT(detail && strstr(detail, "float") != NULL,
                "float rejection must explain the unsupported execution path");
        }
        wirelog_program_free(prog);
    }
    PASS();
}

static void
test_float_compound_metadata_resets_on_redeclaration(void)
{
    TEST("float compound metadata resets on redeclaration");
    wirelog_error_t err;
    wirelog_program_t *prog = wirelog_parse_string(
        ".decl redecl(x: box(float))\n"
        ".decl redecl(x: int64)\n"
        "redecl(1).\n", &err);
    ASSERT(prog != NULL, "redeclaration fixture failed to parse");
    wl_plan_t *plan = NULL;
    ASSERT(wl_plan_from_program(prog, &plan) == 0 && plan != NULL,
        "integer redeclaration retained stale float metadata");
    wl_plan_free(plan);
    wirelog_program_free(prog);
    PASS();
}

/* ----------------------------------------------------------------
 * Test: wl_session_load_facts NULL-safe
 * ---------------------------------------------------------------- */

static void
test_load_facts_null_safe(void)
{
    TEST("wl_session_load_facts NULL-safe");
    int rc = wl_session_load_facts(NULL, NULL);
    ASSERT(rc == -1, "expected -1 for NULL args");
    PASS();
}

/* ----------------------------------------------------------------
 * Main
 * ---------------------------------------------------------------- */

static void
test_inline_declaration_provenance(void)
{
    TEST("owned INLINE declarations and original consumer provenance");
    const char *patterns[] = {"pair(s,n)", "pair(nested(s),n)", "whole", "_",
                              "wrong(s,n)", "pair(s)"};
    for (unsigned shape = 0; shape < 6; shape++) {
        char text[1024];
        snprintf(text, sizeof(text),
            ".decl a(id:int64,p:pair(symbol,int64) inline,m:int64,q:box/1 inline)\n"
            ".decl out(id:int64)\n.decl safe(id:int64)\n"
            "out(i) :- a(i,%s,m,box(z)).\n"
            "safe(i) :- a(i,pair(s,n),m,box(z)).\n", patterns[shape]);
        wirelog_error_t err;
        wirelog_program_t *prog = wirelog_parse_string(text, &err);
        /* A variable or `_` for a whole inline column is a body atom of the
         * wrong width and is rejected at load (#2231). */
        if (shape == 2 || shape == 3) {
            ASSERT(!prog && err == WIRELOG_ERR_PARSE,
                "a whole-column variable at an INLINE column must be rejected");
            continue;
        }
        ASSERT(prog, "INLINE provenance fixture must parse");
        const wirelog_schema_t *decl = wirelog_program_get_schema(prog, "a");
        ASSERT(decl && decl->column_count == 4, "logical declaration width");
        wl_plan_t *plan = NULL;
        ASSERT(wl_plan_from_program(prog, &plan) == 0 && plan,
            "plan generation");
        uint32_t edb = 0;
        while (edb < plan->edb_count && strcmp(plan->edb_relations[edb],
            "a")) edb++;
        ASSERT(edb < plan->edb_count && plan->edb_schemas,
            "owned EDB declaration");
        const wl_plan_edb_schema_t *schema = &plan->edb_schemas[edb];
        ASSERT(schema->column_count == 4 && schema->columns != decl->columns,
            "logical schema copy");
        ASSERT(schema->has_unsupported_inline_cold_use == (shape != 0),
            "unsupported summary survives later safe use");
        ASSERT(plan->edb_column_type_counts[edb] == 5 &&
            plan->edb_column_types[edb][1] == WIRELOG_TYPE_STRING &&
            plan->edb_column_types[edb][2] == WIRELOG_TYPE_INT64 &&
            plan->edb_column_types[edb][4] == WIRELOG_TYPE_INT64,
            "packed physical types use logical stride");
        for (unsigned i = 0; i < 4; i++) {
            ASSERT(schema->columns[i].name == NULL, "name-less copy");
            ASSERT(schema->columns[i].compound_kind ==
                decl->columns[i].compound_kind &&
                schema->columns[i].compound_arity ==
                decl->columns[i].compound_arity &&
                schema->columns[i].compound_functor_id ==
                decl->columns[i].compound_functor_id &&
                schema->columns[i].compound_inline_col_offset ==
                decl->columns[i].compound_inline_col_offset,
                "semantic declaration metadata preserved");
        }
        ASSERT(schema->columns[1].compound_inline_col_offset == 1 &&
            schema->columns[3].compound_inline_col_offset == 4,
            "multiple groups with intervening scalar");
        wl_plan_free(plan); wirelog_program_free(prog);
    }
    PASS();
}

/* Real default compiler metadata; no unwrapping or rewritten eligibility. */
static const char scalar_view_source[] =
    ".decl edge(x:int64,y:int64)\n.decl path(x:int64,y:int64)\n"
    ".decl plain(x:int64,y:int64)\nplain(x,y) :- edge(x,y).\n"
    "path(x,y) :- edge(x,y).\n"
    "path(x,z) :- path(x,y),path(y,w),path(w,z).\n";

typedef struct {
    void *storage;
    size_t bytes;
    unsigned allocations, releases;
    bool fail, misalign, null_success;
} scalar_view_storage_t;

static int
scalar_view_allocate(void *data, size_t bytes, void **out)
{
    scalar_view_storage_t *storage = data;
    ++storage->allocations;
    *out = NULL;
    if (storage->fail) return ENOMEM;
    if (storage->null_success) return 0;
    if (bytes == SIZE_MAX) return EOVERFLOW;
    storage->storage = malloc(bytes + 1);
    if (!storage->storage) return ENOMEM;
    storage->bytes = bytes;
    *out = (unsigned char *)storage->storage + (storage->misalign ? 1 : 0);
    return 0;
}

static void
scalar_view_release(void *data, void *arena, size_t bytes)
{
    scalar_view_storage_t *storage = data;
    if (bytes != storage->bytes || arena != (unsigned char *)storage->storage
        + (storage->misalign ? 1 : 0)) abort();
    ++storage->releases;
    free(storage->storage);
    storage->storage = NULL;
}

static bool
scalar_view_op_equal(const wl_plan_op_t *a, const wl_plan_op_t *b)
{
    return a->op == b->op && a->relation_name == b->relation_name
           && a->right_relation == b->right_relation &&
           a->left_keys == b->left_keys
           && a->right_keys == b->right_keys && a->key_count == b->key_count
           && a->project_indices == b->project_indices
           && a->project_count == b->project_count
           && a->filter_expr.data == b->filter_expr.data
           && a->filter_expr.size == b->filter_expr.size &&
           a->agg_fn == b->agg_fn
           && a->agg_expr.data == b->agg_expr.data
           && a->agg_expr.size == b->agg_expr.size
           && a->group_by_indices == b->group_by_indices
           && a->group_by_count == b->group_by_count
           && a->aggregate_index == b->aggregate_index &&
           a->map_exprs == b->map_exprs
           && a->map_expr_count == b->map_expr_count &&
           a->delta_mode == b->delta_mode
           && a->materialized == b->materialized &&
           a->opaque_data == b->opaque_data
           && a->right_filter_expr.data == b->right_filter_expr.data
           && a->right_filter_expr.size == b->right_filter_expr.size
           && a->agg_operand_type == b->agg_operand_type
           && a->agg_result_type == b->agg_result_type;
}

/* Snapshot original descriptors AND their borrowed payload bytes. Comparing
 * copied fields alone could miss a builder that modified both copies. */
static uint64_t
scalar_view_hash_bytes(uint64_t value, const void *data, size_t bytes)
{
    const unsigned char *p = data;
    for (size_t i = 0; i < bytes;
        ++i) value = (value ^ p[i]) * UINT64_C(1099511628211);
    return value;
}

static uint64_t
scalar_view_hash_ops(uint64_t value, const wl_plan_op_t *ops, uint32_t count)
{
    value = scalar_view_hash_bytes(value, ops, (size_t)count * sizeof(*ops));
    for (uint32_t i = 0; i < count; ++i) {
        const wl_plan_op_t *op = &ops[i];
        const char *names[] = {op->relation_name, op->right_relation};
        for (unsigned n = 0; n < 2; ++n)
            if (names[n]) value = scalar_view_hash_bytes(value, names[n],
                        strlen(names[n]) + 1);
        for (uint32_t k = 0; k < op->key_count; ++k) {
            value = scalar_view_hash_bytes(value, op->left_keys[k],
                    strlen(op->left_keys[k]) + 1);
            value = scalar_view_hash_bytes(value, op->right_keys[k],
                    strlen(op->right_keys[k]) + 1);
        }
        if (op->project_indices) value = scalar_view_hash_bytes(value,
                    op->project_indices,
                    (size_t)op->project_count * sizeof(*op->project_indices));
        if (op->group_by_indices) value = scalar_view_hash_bytes(value,
                    op->group_by_indices,
                    (size_t)op->group_by_count * sizeof(*op->group_by_indices));
        const wl_plan_expr_buffer_t exprs[] = {op->filter_expr, op->agg_expr,
                                               op->right_filter_expr};
        for (unsigned e = 0; e < 3; ++e)
            if (exprs[e].data) value = scalar_view_hash_bytes(value,
                        exprs[e].data, exprs[e].size);
        for (uint32_t m = 0; m < op->map_expr_count; ++m)
            value = scalar_view_hash_bytes(value, op->map_exprs[m].data,
                    op->map_exprs[m].size);
        if (op->op == WL_PLAN_OP_K_FUSION) {
            const wl_plan_op_k_fusion_t *meta = op->opaque_data;
            value = scalar_view_hash_bytes(value, meta, sizeof(*meta));
            value = scalar_view_hash_bytes(value, meta->k_op_counts,
                    (size_t)meta->k * sizeof(*meta->k_op_counts));
            for (uint32_t d = 0; d < meta->k; ++d)
                value = scalar_view_hash_ops(value, meta->k_ops[d],
                        meta->k_op_counts[d]);
        } else if (op->op == WL_PLAN_OP_EXCHANGE) {
            const wl_plan_op_exchange_t *exchange = op->opaque_data;
            value = scalar_view_hash_bytes(value, exchange, sizeof(*exchange));
            value = scalar_view_hash_bytes(value, exchange->key_col_idxs,
                    (size_t)exchange->key_col_count *
                    sizeof(*exchange->key_col_idxs));
        }
    }
    return value;
}

static uint64_t
scalar_view_origin_hash(const wl_plan_t *plan)
{
    uint64_t value = scalar_view_hash_bytes(UINT64_C(14695981039346656037),
            plan, sizeof(*plan));
    for (uint32_t s = 0; s < plan->stratum_count; ++s)
        for (uint32_t r = 0; r < plan->strata[s].relation_count; ++r) {
            const wl_plan_relation_t *relation = &plan->strata[s].relations[r];
            value = scalar_view_hash_bytes(value, relation, sizeof(*relation));
            value = scalar_view_hash_ops(value, relation->ops,
                    relation->op_count);
        }
    return value;
}

static void
test_scalar_view_owned_branches(void)
{
    TEST(
        "default K_FUSION scalar view owns ordered descriptors, borrows payloads");
    wirelog_error_t error;
    wirelog_program_t *program = wirelog_parse_string(scalar_view_source,
            &error);
    wl_plan_t *plan = NULL;
    ASSERT(program && !wl_plan_from_program(program, &plan), "parse/compile");
    uint64_t original_hash = scalar_view_origin_hash(plan);
    scalar_view_storage_t storage = {0};
    wl_plan_scalar_view_allocator_t allocator = {
        &storage, scalar_view_allocate, scalar_view_release
    };
    wl_plan_scalar_view_t *view = NULL;
    ASSERT(!wl_plan_scalar_view_create(plan, &allocator, &view) && view,
        "create real view");
    ASSERT(scalar_view_origin_hash(plan) == original_hash,
        "original descriptors/payload bytes unchanged");
    ASSERT(storage.allocations == 1 && !storage.releases
        && view->storage_bytes == storage.bytes && view->origin == plan
        && view->group_count == 1 && view->branch_count == 3
        && view->op_count == 24, "actual default group geometry");
    uint32_t relation_index = 0, untouched = 0;
    unsigned materialized = 0, forced_delta = 0, forced_full = 0, skipped = 0;
    for (uint32_t s = 0; s < plan->stratum_count; ++s) {
        ASSERT(view->stratum_offsets[s] == relation_index, "stratum span");
        for (uint32_t r = 0; r < plan->strata[s].relation_count; ++r) {
            const wl_plan_relation_t *origin = &plan->strata[s].relations[r];
            const wl_plan_scalar_relation_t *mapping =
                &view->relations[relation_index++];
            ASSERT(mapping->origin_relation == origin,
                "original relation association");
            if (mapping->group_index == UINT32_MAX) {
                ++untouched; continue;
            }
            const wl_plan_scalar_group_t *group =
                &view->groups[mapping->group_index];
            ASSERT(group->stratum_index == s && group->relation_index == r
                && !group->original_op_index && !group->first_branch
                && group->branch_count == 3 && origin->op_count == 2
                && group->origin_fused == &origin->ops[0]
                && group->terminal_exchange == &origin->ops[1]
                && origin->ops[0].op == WL_PLAN_OP_K_FUSION
                && origin->ops[1].op == WL_PLAN_OP_EXCHANGE
                && group->merge == WL_PLAN_SCALAR_MERGE_SORTED_UNION_AFTER_ALL,
                "preserve fused group/after-all boundary");
            const wl_plan_op_k_fusion_t *meta = origin->ops[0].opaque_data;
            uint32_t offset = 0;
            for (uint32_t d = 0; d < meta->k; ++d) {
                const wl_plan_scalar_branch_t *branch = &view->branches[d];
                ASSERT(!branch->group_index && branch->branch_index == d
                    && branch->first_op == offset
                    && branch->op_count == meta->k_op_counts[d]
                    && branch->origin_ops == meta->k_ops[d]
                    && branch->scalar_relation.ops == view->ops + offset
                    && branch->scalar_relation.ops != meta->k_ops[d]
                    && !strcmp(branch->scalar_relation.name, "<k_fusion_copy>")
                    && !branch->scalar_relation.delta_name
                    && !branch->scalar_relation.recursive_agg.has_spec,
                    "independent scalar branch span");
                for (uint32_t i = 0; i < branch->op_count; ++i) {
                    const wl_plan_op_t *op = &view->ops[offset + i];
                    ASSERT(scalar_view_op_equal(op, &meta->k_ops[d][i]),
                        "every descriptor field and payload pointer preserved");
                    materialized += op->op == WL_PLAN_OP_JOIN &&
                        op->materialized;
                    forced_delta += op->delta_mode == WL_DELTA_FORCE_DELTA;
                    forced_full += op->delta_mode == WL_DELTA_FORCE_FULL;
                    skipped += op->delta_mode ==
                        WL_DELTA_FORCE_EMPTY_AFTER_SEED;
                }
                ASSERT(branch->op_count >= 2
                    && branch->scalar_relation.ops[branch->op_count - 1].op
                    == WL_PLAN_OP_CONSOLIDATE
                    && branch->scalar_relation.ops[branch->op_count - 2].op
                    == WL_PLAN_OP_CONSOLIDATE, "both emitted consolidates");
                offset += branch->op_count;
            }
        }
    }
    ASSERT(untouched && materialized && forced_delta && forced_full && skipped
        && view->stratum_offsets[plan->stratum_count] == relation_index
        && relation_index == view->relation_count,
        "real mixed mapping/delta hints");
    wl_plan_scalar_view_destroy(view);
    ASSERT(storage.releases == 1 && !storage.storage, "one arena release");
    /* Destroying a view must not free the original payloads. */
    view = NULL;
    ASSERT(!wl_plan_scalar_view_create(plan, &allocator, &view) && view,
        "reuse immutable original after release");
    wl_plan_scalar_view_destroy(view);
    ASSERT(scalar_view_origin_hash(plan) == original_hash,
        "release preserves original descriptors/payloads");
    ASSERT(storage.releases == 2, "second independent view released");
    wl_plan_free(plan); wirelog_program_free(program);
    PASS();
}

static void
test_scalar_view_failures(void)
{
    TEST("scalar view allocator refusal/misalignment and pre-read overflow");
    wirelog_error_t error;
    wirelog_program_t *program = wirelog_parse_string(scalar_view_source,
            &error);
    wl_plan_t *plan = NULL;
    ASSERT(program && !wl_plan_from_program(program, &plan), "parse/compile");
    scalar_view_storage_t storage = {.fail = true};
    wl_plan_scalar_view_allocator_t allocator = {
        &storage, scalar_view_allocate, scalar_view_release
    };
    wl_plan_scalar_view_t *view = NULL;
    ASSERT(wl_plan_scalar_view_create(plan, &allocator, &view) == ENOMEM
        && !view && storage.allocations == 1 && !storage.releases,
        "failed allocator publishes no view");
    storage.fail = false; storage.misalign = true;
    ASSERT(wl_plan_scalar_view_create(plan, &allocator, &view) == EINVAL
        && !view && storage.allocations == 2 && storage.releases == 1,
        "misaligned successful allocation released once");
    wl_plan_free(plan); wirelog_program_free(program);

    /* Negative metadata only: two backed counts overflow BEFORE any branch
     * descriptor read. Each pointer really backs one op, never a huge array. */
    wl_plan_op_t dummy = {.op = WL_PLAN_OP_VARIABLE};
    wl_plan_op_t *pointers[] = {&dummy, &dummy};
    uint32_t counts[] = {UINT32_MAX, 1};
    wl_plan_op_k_fusion_t meta = {.k = 2, .k_ops = pointers,
                                  .k_op_counts = counts};
    wl_plan_op_exchange_t exchange = {0};
    wl_plan_op_t top[] = {{.op = WL_PLAN_OP_K_FUSION, .opaque_data = &meta},
                          {.op = WL_PLAN_OP_EXCHANGE,
                           .opaque_data = &exchange}};
    wl_plan_relation_t relation = {.name = "invalid", .ops = top,
                                   .op_count = 2};
    wl_plan_stratum_t stratum = {.is_recursive = true, .relations = &relation,
                                 .relation_count = 1};
    wl_plan_t invalid = {.strata = &stratum, .stratum_count = 1};
    storage = (scalar_view_storage_t){0};
    ASSERT(wl_plan_scalar_view_create(&invalid, &allocator, &view) == EOVERFLOW
        && !view && !storage.allocations, "count overflow before branch read");
    counts[0] = 0;
    ASSERT(wl_plan_scalar_view_create(&invalid, &allocator, &view) == EINVAL
        && !view && !storage.allocations, "zero-count invalid branch");
    counts[0] = 1; dummy.op = WL_PLAN_OP_REDUCE;
    ASSERT(!wl_plan_scalar_view_create(&invalid, &allocator, &view)
        && !view && !storage.allocations, "known unsupported group unchanged");
    wl_plan_scalar_view_destroy(NULL);
    PASS();
}

static void
test_scalar_view_no_group(void)
{
    TEST("ordinary generated plan has no scalar view allocation");
    wirelog_error_t error;
    wirelog_program_t *program = wirelog_parse_string(
        ".decl a(x:int64)\n.decl out(x:int64)\nout(x):-a(x).\n", &error);
    wl_plan_t *plan = NULL;
    ASSERT(program && !wl_plan_from_program(program, &plan), "parse/compile");
    scalar_view_storage_t storage = {0};
    wl_plan_scalar_view_allocator_t allocator = {
        &storage, scalar_view_allocate, scalar_view_release
    };
    wl_plan_scalar_view_t *view = NULL;
    ASSERT(!wl_plan_scalar_view_create(plan, &allocator, &view)
        && !view && !storage.allocations,
        "no eligible group is allocation-free");
    wl_plan_free(plan); wirelog_program_free(program); PASS();
}

static const char scalar_serial_source[] =
    ".decl input(x:int64)\n.decl reach(x:int64)\n"
    "reach(x):-input(x).\n"
    "reach(x+1):-reach(x),reach(y),x<3,y<3.\n";
static void
test_scalar_serial_view(void)
{
    TEST("actual serial K view preserves tapes without execution authority");
    wirelog_error_t error;
    wirelog_program_t *program = wirelog_parse_string(scalar_serial_source,
            &error);
    wl_plan_t *plan = NULL;
    ASSERT(program && !wl_plan_from_program(program, &plan), "actual compiler");
    const wl_plan_relation_t *origin = NULL;
    for (uint32_t s = 0; s < plan->stratum_count; ++s)
        for (uint32_t r = 0; r < plan->strata[s].relation_count; ++r)
            if (plan->strata[s].is_recursive)origin =
                    &plan->strata[s].relations[r];
    ASSERT(origin && origin->op_count == 1 &&
        origin->ops[0].op == WL_PLAN_OP_K_FUSION, "actual single K tape");
    const wl_plan_op_k_fusion_t *meta = origin->ops[0].opaque_data;
    ASSERT(meta && meta->k == 2, "two actual alternatives");
    unsigned hints[4] = {0}; uint32_t total = 0;
    for (uint32_t d = 0; d < meta->k; ++d) {
        ASSERT(meta->k_op_counts[d] >= 2, "actual backed branch");
        total += meta->k_op_counts[d];
        for (uint32_t i = 0; i < meta->k_op_counts[d]; ++i) {
            const wl_plan_op_t *op = &meta->k_ops[d][i];
            ASSERT(!op->materialized && !op->opaque_data,
                "ordinary nonmaterialized scalar descriptors");
            if (op->delta_mode == WL_DELTA_FORCE_DELTA)++hints[0];
            if (op->delta_mode == WL_DELTA_FORCE_FULL)++hints[1];
            if (op->delta_mode == WL_DELTA_FORCE_EMPTY_AFTER_SEED)++hints[2];
            if (op->op == WL_PLAN_OP_CONSOLIDATE)++hints[3];
        }
    }
    ASSERT(hints[0] && hints[1] && hints[2] && hints[3] >= 4,
        "actual compiler modes and repeated consolidates");
    uint64_t hash = scalar_view_origin_hash(plan);
    scalar_view_storage_t storage = {0};
    wl_plan_scalar_view_allocator_t allocator = {
        &storage, scalar_view_allocate, scalar_view_release
    };
    for (unsigned pass = 0; pass < 2; ++pass) {
        wl_plan_scalar_view_t *view = NULL;
        ASSERT(!wl_plan_scalar_view_create(plan, &allocator, &view) && view &&
            view->group_count == 1 && view->branch_count == 2 &&
            view->op_count == total && view->storage_bytes == storage.bytes,
            "one checked arena");
        const wl_plan_scalar_group_t *group = &view->groups[0];
        ASSERT(group->origin_fused == &origin->ops[0] &&
            !group->terminal_exchange && !group->original_op_index &&
            group->merge == WL_PLAN_SCALAR_MERGE_SORTED_UNION_AFTER_ALL,
            "actual absent exchange, unchanged after-all boundary");
        uint32_t offset = 0;
        for (uint32_t d = 0; d < meta->k; ++d) {
            const wl_plan_scalar_branch_t *branch = &view->branches[d];
            ASSERT(branch->branch_index == d && !branch->group_index &&
                branch->origin_ops == meta->k_ops[d] &&
                branch->op_count == meta->k_op_counts[d] &&
                branch->first_op == offset &&
                branch->scalar_relation.ops == view->ops+offset,
                "actual origin/order/range");
            for (uint32_t i = 0; i < branch->op_count; ++i)
                ASSERT(scalar_view_op_equal(&branch->scalar_relation.ops[i],
                    &meta->k_ops[d][i]),
                    "all descriptor fields/payload pointers");
            offset += branch->op_count;
        }
        wl_plan_scalar_view_destroy(view);
        ASSERT(scalar_view_origin_hash(plan) == hash && !storage.storage &&
            storage.allocations == pass+1 && storage.releases == pass+1,
            "one release, origin remains valid");
    }
    wl_plan_scalar_view_t *view = NULL;
    storage.fail = true;
    ASSERT(wl_plan_scalar_view_create(plan, &allocator, &view) == ENOMEM &&
        !view && storage.allocations == 3 && storage.releases == 2,
        "serial allocation failure");
    storage.fail = false; storage.null_success = true;
    ASSERT(wl_plan_scalar_view_create(plan, &allocator, &view) == ENOMEM &&
        !view && storage.allocations == 4 && storage.releases == 2,
        "successful NULL has no owned arena");
    storage.null_success = false; storage.misalign = true;
    ASSERT(wl_plan_scalar_view_create(plan, &allocator, &view) == EINVAL &&
        !view && storage.allocations == 5 && storage.releases == 3,
        "misalignment releases actual arena");
    ASSERT(scalar_view_origin_hash(plan) == hash, "failure preserves origin");
    wl_plan_free(plan); wirelog_program_free(program); PASS();
}

static void test_scalar_serial_view_negatives(void) {
    TEST("single K malformed and unsupported metadata stay allocation-free");
    wl_plan_op_t dummy = {.op = WL_PLAN_OP_VARIABLE};
    wl_plan_op_t *pointers[] = {&dummy, &dummy};
    uint32_t counts[] = {1, 1};
    wl_plan_op_k_fusion_t meta = {.k = 2, .k_ops = pointers,
                                  .k_op_counts = counts};
    wl_plan_op_exchange_t exchange = {0};
    wl_plan_op_t top[] = {{.op = WL_PLAN_OP_K_FUSION, .opaque_data = &meta},
                          {.op = WL_PLAN_OP_EXCHANGE, .opaque_data = &exchange},
                          {0}};
    wl_plan_relation_t relation = {.name = "backed", .ops = top, .op_count = 1};
    wl_plan_stratum_t stratum = {.is_recursive = true, .relations = &relation,
                                 .relation_count = 1};
    wl_plan_t plan = {.strata = &stratum, .stratum_count = 1};
    scalar_view_storage_t storage = {0};
    wl_plan_scalar_view_allocator_t allocator = {
        &storage, scalar_view_allocate, scalar_view_release
    };
    wl_plan_scalar_view_t *view = NULL;
#define NO_VIEW(rc) ASSERT(wl_plan_scalar_view_create(&plan, &allocator, \
            &view) == (rc) && !view && !storage.allocations && \
            !storage.releases, \
            "unselected/invalid before allocation")
    relation.op_count = 0; NO_VIEW(0);
    relation.op_count = 3; NO_VIEW(0);
    relation.op_count = 1; relation.ops = NULL; NO_VIEW(0);
    relation.ops = top; top[0].op = WL_PLAN_OP_MAP; NO_VIEW(0);
    top[0].op = WL_PLAN_OP_K_FUSION; top[0].opaque_data = NULL; NO_VIEW(EINVAL);
    top[0].opaque_data = &meta; meta.k = 1; NO_VIEW(EINVAL);
    meta.k = 2; meta.k_ops = NULL; NO_VIEW(EINVAL);
    meta.k_ops = pointers; meta.k_op_counts = NULL; NO_VIEW(EINVAL);
    meta.k_op_counts = counts; counts[0] = 0; NO_VIEW(EINVAL);
    counts[0] = UINT32_MAX; NO_VIEW(EOVERFLOW);
    counts[0] = 1; pointers[0] = NULL; NO_VIEW(EINVAL);
    pointers[0] = &dummy;
    const wl_plan_op_type_t unsupported[] = {WL_PLAN_OP_K_FUSION,
                                             WL_PLAN_OP_EXCHANGE,
                                             WL_PLAN_OP_REDUCE,
                                             WL_PLAN_OP_LFTJ};
    for (unsigned i = 0; i < sizeof(unsupported)/sizeof(*unsupported); ++i) {
        dummy.op = unsupported[i]; NO_VIEW(0);
    }
    dummy.op = WL_PLAN_OP_VARIABLE; dummy.opaque_data = &meta; NO_VIEW(0);
    dummy.opaque_data = NULL;
    relation.op_count = 2; NO_VIEW(0); /* legacy nonmaterialized gate */
    exchange.num_workers = 2; NO_VIEW(0);
    exchange.num_workers = 0; top[1].opaque_data = NULL; NO_VIEW(EINVAL);
    top[1].opaque_data = &exchange; top[1].op = WL_PLAN_OP_MAP; NO_VIEW(0);
#undef NO_VIEW
    PASS();
}

int
main(void)
{
    test_inline_declaration_provenance();
    printf("=== Plan Generator Tests ===\n");

    test_delta_name_invariant();
    test_tc_plan_generation();
    test_plan_generation_preinterns_static_string_literals();
    test_tc_end_to_end();
    test_join_project_fusion_plan_shape();
    test_join_project_fusion_keeps_computed_map();
    test_multiway_expanded_count();
    test_linear_union_degree();
    test_default_linear_union_plan();
    test_k_fusion_sequences_fuse_join_project();
    test_semijoin_does_not_shift_column_indices();
    test_semijoin_chain_end_to_end();
    test_semijoin_head_projection_values();
    test_join_with_composite_right_child_rejected();
    test_antijoin_with_composite_right_child_rejected();
    test_semijoin_with_composite_right_child_rejected();
    test_generated_ordinary_join_retains_right_filter();
    test_side_compound_lowers_in_either_atom_position();
    test_plan_generation_diagnostics();
    test_float_plan_lowering();
    test_float_compound_metadata_resets_on_redeclaration();
    test_extension_call_ir_and_plan();
    test_existing_expression_plan_encoding_unchanged();
    test_extension_call_unsupported_contexts_rejected();
    test_optimized_flatmap_extension_filter_rejected();
    test_extension_right_filters_rejected();
    test_wide_right_filter_guards();
    test_scalar_serial_view_negatives();
    test_scalar_serial_view();
    test_scalar_view_owned_branches();
    test_scalar_view_failures();
    test_scalar_view_no_group();
    test_plan_free_null();
    test_load_facts_null_safe();

    printf("\n%d tests: %d passed, %d failed\n", test_count, pass_count,
        fail_count);
    return fail_count > 0 ? 1 : 0;
}
