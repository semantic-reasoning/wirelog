/*
 * test_tdd_partition_metadata.c - Recursive strata keep their model at
 * every worker count, with and without the planning passes (Issue #2118)
 *
 * Copyright (C) CleverPlant
 * Licensed under LGPL-3.0
 *
 * Each case evaluates one program over fixed data at W=1, 2 and 4, once
 * from a plan built without the fusion, JPP and SIP passes and once with
 * them. Compare exact tuples with independent least fixed points or literal
 * models (#2239). Every original case except antijoin_negated_edb and
 * bdx_joined_base_rule failed on the planner before Issue #2118, with
 * EINVAL or with a model that differed from W=1.  Those two, and
 * bdx_filtered_base_rule, guard against partitioning rules that were
 * tried while fixing it and lost rows.  A case marked `parallel` also
 * checks that the stratum really ran on more than one worker through
 * hybrid initialisation, so a sequential fallback cannot make it pass.
 * With the passes, most of these plans are evaluated sequentially at any
 * worker count. The parallel mask identifies exceptions.
 */

#define _POSIX_C_SOURCE 200809L

#include "../wirelog/backend.h"
#include "../wirelog/columnar/internal.h"
#include "../wirelog/exec_plan_gen.h"
#include "../wirelog/passes/fusion.h"
#include "../wirelog/passes/jpp.h"
#include "../wirelog/passes/sip.h"
#include "../wirelog/session.h"
#include "../wirelog/session_facts.h"
#include "../wirelog/wirelog.h"
#include "plan_fixture.h"
#include "test_tdd_knobs.h"

#include <stdbool.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

/* Records the strategy without the stratum profile (#2244). */
extern bool wl_columnar_session_test_force_tdd_audit;

/* The largest fixture has fewer than 2 * 40 * 40 output rows. */
struct tuple {
    char name[16];
    uint32_t width;
    int64_t values[3];
};

struct model {
    struct tuple tuples[3200];
    size_t count;
    bool invalid;
};

static void
add_tuple(struct model *m, const char *name, uint32_t width,
    int64_t x, int64_t y, int64_t z)
{
    if (strlen(name) >= sizeof(m->tuples[0].name)
        || m->count >= sizeof(m->tuples) / sizeof(m->tuples[0])) {
        m->invalid = true;
        return;
    }
    struct tuple *t = &m->tuples[m->count++];
    memcpy(t->name, name, strlen(name) + 1);
    t->width = width;
    t->values[0] = x;
    t->values[1] = y;
    t->values[2] = z;
}

static void
capture(const char *name, const int64_t *row, uint32_t width, void *data)
{
    struct model *m = data;
    if (!name || !row || width < 1 || width > 3) {
        m->invalid = true;
        return;
    }
    add_tuple(m, name, width, row[0], width > 1 ? row[1] : 0,
        width > 2 ? row[2] : 0);
}

static int
compare_tuple(const void *left, const void *right)
{
    const struct tuple *a = left, *b = right;
    int order = strcmp(a->name, b->name);
    if (order)
        return order;
    if (a->width != b->width)
        return a->width < b->width ? -1 : 1;
    for (uint32_t i = 0; i < a->width; i++)
        if (a->values[i] != b->values[i])
            return a->values[i] < b->values[i] ? -1 : 1;
    return 0;
}

static bool
matches(const struct model *expected, struct model *got)
{
    if (got->invalid) {
        printf("malformed or oversized snapshot\n");
        return false;
    }
    qsort(got->tuples, got->count, sizeof(struct tuple), compare_tuple);
    for (size_t i = 0; i < expected->count || i < got->count; i++) {
        int order = i == got->count ? -1 : i == expected->count ? 1 :
            compare_tuple(&expected->tuples[i], &got->tuples[i]);
        if (order) {
            const struct tuple *t = order < 0 ? &expected->tuples[i] :
                &got->tuples[i];
            printf("%s %s(", order < 0 ? "missing" : "unexpected", t->name);
            for (uint32_t c = 0; c < t->width; c++)
                printf("%s%lld", c ? "," : "", (long long)t->values[c]);
            printf(")\n");
            return false;
        }
    }
    return true;
}

enum fixture {
    ISSUE_E_A_A, E_A_A, E_F_A, A_E_A, MUTUAL, ANTIJOIN, CROSS, FILTERED,
    JOINED, WIDER, UNARY, EARLIER, ANDERSEN, SHARED_PREFIX
};

struct input {
    const char *name;
    uint32_t width;
    int64_t rows[80][3];
};

struct test_case {
    const char *name;
    const char *src;
    uint32_t rows;           /* random rows per EDB; 0 = facts in src */
    uint32_t nodes;
    uint64_t seed;
    /* Which plans must run on more than one worker through hybrid
     * initialisation: bit 0 = without passes, bit 1 = with passes. */
    unsigned parallel;
    enum fixture kind;
    const char *inputs[4];
};

#include "tdd_partition_models.h"

static uint64_t
next_rand(uint64_t *state)
{
    uint64_t x = *state;
    x ^= x << 13;
    x ^= x >> 7;
    x ^= x << 17;
    *state = x;
    return x;
}

static int
evaluate(const struct test_case *tc, bool passes, uint32_t workers,
    const struct input *inputs, struct model *out, const char **strategy,
    uint32_t *selected)
{
    wirelog_error_t err;
    wirelog_program_t *prog = wirelog_parse_string(tc->src, &err);
    if (!prog)
        return -1;
    if (passes) {
        wl_fusion_apply(prog, NULL);
        wl_jpp_apply(prog, NULL);
        wl_sip_apply(prog, NULL);
    }
    wl_plan_t *plan = NULL;
    int rc = wl_plan_from_program(prog, &plan);
    wl_session_t *sess = NULL;
    if (rc == 0)
        rc = wl_session_create(wl_backend_columnar(), plan, workers, &sess);
    if (rc == 0)
        rc = wl_session_load_facts(sess, prog);
    for (unsigned e = 0; e < 4 && inputs[e].name && !rc; e++)
        for (uint32_t i = 0; i < tc->rows && !rc; i++)
            rc = wl_session_insert(sess, inputs[e].name, inputs[e].rows[i],
                    1, inputs[e].width);
    if (rc == 0)
        rc = wl_session_snapshot(sess, capture, out);
    if (sess) {
        *strategy = COL_SESSION(sess)->tdd_audit.strategy;
        *selected = COL_SESSION(sess)->tdd_audit.selected_workers;
        wl_session_destroy(sess);
    }
    if (plan)
        wl_plan_free(plan);
    /* The plan borrows the program's intern table (Issue #1431). */
    plan_fixture_hold(prog);
    return rc;
}

static bool
hybrid_strategy(const char *strategy)
{
    return strategy
           && (strcmp(strategy, "owner") == 0 || strcmp(strategy, "bdx") == 0
           || strcmp(strategy, "aligned") == 0);
}

static int
run_case(const struct test_case *tc)
{
    int failures = 0;
    /* Keep the original draw order, including unused declared EDBs.
     * No planner metadata feeds the expected model. */
    struct input inputs[4] = { 0 };
    pairs_t in[4] = { 0 };
    uint64_t state = tc->seed;
    if (tc->rows > sizeof(inputs[0].rows) / sizeof(inputs[0].rows[0])
        || !tc->nodes || tc->nodes > DOMAIN)
        return 1;
    for (unsigned e = 0; e < 4 && tc->inputs[e]; e++) {
        struct input *input = &inputs[e];
        input->name = tc->inputs[e];
        input->width = 2;
        if (e == 1 && tc->kind == UNARY)
            input->width = 1;
        if (e == 1 && tc->kind == JOINED)
            input->width = 3;
        for (uint32_t i = 0; i < tc->rows; i++) {
            int64_t *row = input->rows[i];
            for (uint32_t c = 0; c < input->width; c++)
                row[c] = (int64_t)(next_rand(&state) % tc->nodes);
            in[e].row[row[0]] |= BIT(row[1]);
        }
    }
    static struct model ref, got;
    ref.count = 0;
    ref.invalid = false;
    reference_model(&ref, tc, in);
    if (ref.invalid || !ref.count) {
        printf("FAIL %s: invalid expected model\n", tc->name);
        return 1;
    }
    qsort(ref.tuples, ref.count, sizeof(struct tuple), compare_tuple);
    for (int p = 0; p <= 1; p++) {
        for (uint32_t w = 1; w <= 4; w *= 2) {
            const char *strategy = NULL;
            uint32_t selected = 0;
            got.count = 0;
            got.invalid = false;
            int rc = evaluate(tc, p == 1, w, inputs, &got, &strategy,
                    &selected);
            bool same = rc == 0 && matches(&ref, &got);
            bool want_parallel = w > 1 && (tc->parallel & (1u << p));
            bool parallel_ok = !want_parallel
                || (selected > 1 && hybrid_strategy(strategy));
            if (!same || !parallel_ok) {
                printf("FAIL %s passes=%d W=%u: rc=%d rows=%lld/%lld %s "
                    "strategy=%s workers=%u\n",
                    tc->name, p, w, rc, (long long)got.count,
                    (long long)ref.count, same ? "match" : "MISMATCH",
                    strategy ? strategy : "-", selected);
                failures++;
            }
        }
    }
    if (failures == 0)
        printf("ok   %s (%lld rows)\n", tc->name, (long long)ref.count);
    return failures;
}

#define DECL_EFA                                                         \
        ".decl e(x: int64, y: int64)\n.decl f(x: int64, y: int64)\n" \
        ".decl a(x: int64, y: int64)\n"

#define FACTS_ANTIJOIN \
        "e(0, 100).\n" "e(1, 101).\n" "e(2, 102).\n" "e(3, 103).\n" \
        "e(4, 104).\n" "e(5, 105).\n" "e(6, 106).\n" "e(7, 107).\n" \
        "e(8, 108).\n" "e(9, 109).\n" "e(10, 110).\n" \
        "e(11, 111).\n" "e(12, 112).\n" "e(13, 113).\n" \
        "e(14, 114).\n" "e(15, 115).\n" "e(16, 116).\n" \
        "e(17, 117).\n" "e(18, 118).\n" "e(19, 119).\n" \
        "n(0, 100).\n" "n(2, 102).\n" "n(4, 104).\n" "n(6, 106).\n" \
        "n(8, 108).\n" "n(10, 110).\n" "n(12, 112).\n" \
        "n(14, 114).\n" "n(16, 116).\n" "n(18, 118).\n"

static const struct test_case cases[] = {
    /* The issue's program and facts. */
    { "issue_e_a_a",
      DECL_EFA "a(x, y) :- f(x, y).\n"
      "a(x, z) :- e(x, y), a(y, w), a(w, z).\n"
      "f(2, 3).\nf(3, 4).\ne(9, 9).\ne(1, 2).\n",
      0, 1, 0, 1u, ISSUE_E_A_A, { NULL } },
    { "e_a_a",
      DECL_EFA "a(x, y) :- f(x, y).\n"
      "a(x, z) :- e(x, y), a(y, w), a(w, z).\n",
      60, 40, 1, 1u, E_A_A, { "e", "f" } },
    { "e_f_a",
      DECL_EFA "a(x, y) :- f(x, y).\n"
      "a(x, z) :- e(x, y), f(y, w), a(w, z).\n",
      60, 40, 1, 1u, E_F_A, { "e", "f" } },
    { "a_e_a",
      DECL_EFA "a(x, y) :- f(x, y).\n"
      "a(x, z) :- a(x, y), e(y, w), a(w, z).\n",
      60, 40, 1, 1u, A_E_A, { "e", "f" } },
    /* Two relations of one stratum co-partition one EDB through different
     * columns; this failed with and without the passes. */
    { "mutual_e_two_keys",
      DECL_EFA ".decl b(x: int64, y: int64)\n"
      "a(x, y) :- f(x, y).\na(x, z) :- e(x, y), a(y, z).\n"
      "b(x, y) :- a(y, x).\nb(x, z) :- e(z, x), b(z, y).\n"
      "a(x, y) :- b(x, y).\n",
      60, 40, 1, 3u, MUTUAL, { "e", "f" } },
    /* The negated relation is read whole by every row; partitioning it
     * would let rows through whose blocking tuple sits on another
     * worker. */
    { "antijoin_negated_edb",
      ".decl e(x: int64, y: int64)\n.decl n(x: int64, y: int64)\n"
      ".decl a(x: int64, y: int64)\n"
      "a(x, y) :- e(x, y), !n(x, y).\na(x, y) :- e(y, x).\n"
      "a(x, z) :- a(x, y), a(y, z).\n"
      FACTS_ANTIJOIN,
      0, 1, 0, 1u, ANTIJOIN, { NULL } },
    /* A relation joined with an EDB through another relation of the
     * stratum partitioned by the same columns in a different order; this
     * failed with and without the passes. */
    { "cross_relation_key_order",
      ".decl e(x: int64, y: int64)\n.decl f(x: int64, y: int64)\n"
      ".decl g(x: int64, y: int64)\n.decl a(x: int64, y: int64)\n"
      ".decl b(x: int64, y: int64)\n"
      "a(x, y) :- f(x, y).\na(x, y) :- e(x, y), b(x, y).\n"
      "b(u, v) :- g(u, v), b(v, u).\nb(u, v) :- a(u, v).\n",
      60, 20, 1, 1u, CROSS, { "e", "f", "g" } },
    /* An EDB read only by a rule body that reads no relation of the
     * stratum must stay replicated: partitioning it lost rows under the
     * bdx strategy, whether the body filters it or joins it. */
    { "bdx_filtered_base_rule",
      ".decl e(c0: int64, c1: int64)\n.decl g(c0: int64, c1: int64)\n"
      ".decl h(c0: int64, c1: int64)\n.decl a(c0: int64, c1: int64)\n"
      "a(x, y) :- g(x, y), x < 2.\n"
      "a(x0, x3) :- a(x0, x1), h(x1, x2), a(x3, x2).\n",
      80, 25, 3, 1u, FILTERED, { "e", "g", "h" } },
    { "bdx_joined_base_rule",
      ".decl e0(c0: int64, c1: int64)\n"
      ".decl e1(c0: int64, c1: int64, c2: int64)\n"
      ".decl e2(c0: int64, c1: int64)\n.decl a(c0: int64, c1: int64)\n"
      "a(x2, x2) :- e2(0, x1), e1(x1, x2, y1).\n"
      "a(x0, x3) :- a(x0, x1), e2(x1, x2), a(x3, x2).\n",
      60, 20, 3, 1u, JOINED, { "e0", "e1", "e2" } },
    /* The relation's EXCHANGE key came from another relation's columns
     * or from an earlier join's result, past the relation's own width:
     * EINVAL at W >= 2, with and without the passes. */
    { "key_from_wider_relation",
      ".decl e0(c0: int64, c1: int64)\n"
      ".decl a(c0: int64, c1: int64, c2: int64)\n"
      ".decl b(c0: int64, c1: int64)\n"
      "a(x2, x0, x0) :- e0(x0, x1), e0(x1, x2), !e0(x2, x1).\n"
      "b(x2, x0) :- a(x0, x1, 2), a(y1, x2, x1), !e0(y1, x2).\n"
      "a(x2, x0, x2) :- b(x0, x1), e0(x2, x1).\n",
      80, 25, 1, 3u, WIDER, { "e0" } },
    { "key_on_unary_relation",
      ".decl e0(c0: int64, c1: int64)\n.decl e1(c0: int64)\n"
      ".decl e2(c0: int64, c1: int64)\n.decl a(c0: int64, c1: int64)\n"
      ".decl b(c0: int64)\n"
      "a(x2, x0) :- e2(x0, x1), e1(x2), x0 < x1.\n"
      "a(x3, x3) :- e1(x1), e1(x2), e2(x2, x3).\n"
      "b(x2) :- e1(x0), e2(x2, x1), !e0(x0, x2).\n"
      "b(x2) :- b(x1), a(x2, x1), x2 < x1.\n"
      "a(x1, x2) :- e0(x0, x1), b(x1), e1(x2), !e2(x0, x0).\n",
      80, 25, 1, 3u, UNARY, { "e0", "e1", "e2" } },
    { "key_from_earlier_join",
      DECL_EFA ".decl g(x: int64, y: int64)\n.decl b(x: int64, y: int64)\n"
      "a(x, y) :- f(x, y).\na(x, z) :- a(x, y), b(y, z).\n"
      "b(x, y) :- a(x, y).\n"
      "b(v0, v3) :- b(v1, v0), e(v1, v2), g(v3, v2).\n",
      60, 20, 1, 1u, EARLIER, { "e", "f", "g" } },
    { "andersen",
      ".decl addressOf(v: int64, o: int64)\n.decl assign(v1: int64, v2: int64)\n"
      ".decl load(v1: int64, v2: int64)\n.decl store(v1: int64, v2: int64)\n"
      ".decl pointsTo(v: int64, o: int64)\n"
      "pointsTo(v, o) :- addressOf(v, o).\n"
      "pointsTo(v1, o) :- assign(v1, v2), pointsTo(v2, o).\n"
      "pointsTo(v1, o) :- load(v1, v2), pointsTo(v2, p), pointsTo(p, o).\n"
      "pointsTo(v1, o) :- store(v1, v2), pointsTo(v1, p), "
      "pointsTo(v2, o).\n",
      60, 40, 6, 1u, ANDERSEN, { "addressOf", "assign", "load", "store" } },
    /* Three recursive operands per rule keep both prefixes cacheable.
     * Only the second join key can complete the rectangle with a(1,4). */
    { "shared_prefix",
      ".decl e(x: int64, y: int64)\n.decl a(x: int64, y: int64)\n"
      "a(x,y) :- e(x,y).\n"
      "a(x,z) :- a(x,y), a(x,w), a(w,z).\n"
      "a(x,z) :- a(x,y), a(w,y), a(w,z).\n"
      "e(1,3).\ne(2,3).\ne(2,4).\n",
      0, 1, 0, 0u, SHARED_PREFIX, { NULL } },
};

int
main(void)
{
    test_tdd_knobs_t knobs;
    if (test_tdd_knobs_isolate(&knobs, "1") != 0) {
        test_tdd_knobs_restore(&knobs);
        printf("FAILED: cannot isolate the TDD environment knobs\n");
        return 1;
    }
    wl_columnar_session_test_force_tdd_audit = true;
    int failures = 0;
    for (size_t i = 0; i < sizeof(cases) / sizeof(cases[0]); i++) {
        failures += run_case(&cases[i]);
        if (cases[i].kind == UNARY) {
            /* The dense input masks swapping !e2(x0,x0) with !e0(x0,x0).
             * On this input the swap loses six tuples. */
            struct test_case sparse = cases[i];
            sparse.name = "unary_negated_diagonal";
            sparse.rows = 10;
            sparse.nodes = 10;
            sparse.seed = 3;
            failures += run_case(&sparse);
        }
    }
    wl_columnar_session_test_force_tdd_audit = false;
    test_tdd_knobs_restore(&knobs);
    printf("%s: %d failure(s)\n", failures ? "FAILED" : "PASSED", failures);
    return failures ? 1 : 0;
}
