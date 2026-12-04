/*
 * test_observation_meter.c - drive C1 existence-probe histories for the
 * measurement-only observation-interval meter (#2370)
 *
 * Copyright (C) CleverPlant
 * Licensed under LGPL-3.0
 *
 * Built only with -Dwirelog_observation_meter=true. Every history runs in a
 * controlled single-worker session with WIRELOG_JOIN_BATCH_BYTES=256, so the
 * session takes the C1 Source admission route. No test hook is installed:
 * the intervals between observations are those of the production code.
 * Each public STEP and SNAPSHOT is bracketed by two driver tags, so the
 * report also covers entry-to-first-observation and last-observation-to-
 * return. The first evaluation of each history repeats under work limits
 * 1, 2, 4, ... until it completes, which reaches the stop and cleanup paths.
 * The report is written to WL_OBSERVATION_METER_OUT; symbolize it with
 * tests/observation_meter_report.py.
 */
#include "../wirelog/columnar/internal.h"
#include "../wirelog/exec_plan_gen.h"
#include "../wirelog/ir/ir.h"
#include "../wirelog/ir/program.h"
#include "../wirelog/session.h"
#include "../wirelog/session_options.h"
#include "../wirelog/util/observation_meter.h"
#include "../wirelog/wirelog.h"
#include "../wirelog/wirelog-optimizer.h"
#include "../wirelog/wirelog-internal.h"
#include <errno.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#define CHECK(x) do { if (!(x)) { fprintf(stderr, "%s:%d: %s\n", \
                                      __FILE__, __LINE__, #x); \
                                  abort(); } } while (0)

#ifdef WL_OBSERVATION_METER

enum { METER_WORK_LIMIT = 1u << 30 };

/* Driver tags: their addresses label public entry and exit. */
__attribute__((noinline)) void
observation_meter_public_entry(void)
{
    __asm__ volatile ("");
}

__attribute__((noinline)) void
observation_meter_public_exit(void)
{
    __asm__ volatile ("");
}

static void
ignore_tuple(const char *name, const int64_t *row, uint32_t width,
    void *context)
{
    (void)name; (void)row; (void)width; (void)context;
}

static int
public_call(wl_session_t *session, bool snapshot)
{
    wl_observation_meter_reset();
    wl_observation_meter_mark(
        (const void *)(uintptr_t)observation_meter_public_entry);
    int rc = snapshot ? wl_session_snapshot(session, ignore_tuple, NULL)
        : wl_session_step(session);
    wl_observation_meter_mark(
        (const void *)(uintptr_t)observation_meter_public_exit);
    wl_observation_meter_reset();
    return rc;
}

static int
evaluate(wl_session_t *session, bool snapshot)
{
    for (unsigned turn = 0; turn < 1000000; ++turn) {
        int rc = public_call(session, snapshot);
        if (rc != EAGAIN) return rc;
    }
    CHECK(false);
    return EIO;
}

static wirelog_ir_node_t *
find_anti(wirelog_ir_node_t *node)
{
    if (!node || node->type == WIRELOG_IR_ANTIJOIN) return node;
    for (uint32_t i = 0; i < node->child_count; ++i) {
        wirelog_ir_node_t *found = find_anti(node->children[i]);
        if (found) return found;
    }
    return NULL;
}

static bool
plan_has_probe(const wl_plan_t *plan)
{
    for (uint32_t s = 0; s < plan->stratum_count; ++s)
        for (uint32_t r = 0; r < plan->strata[s].relation_count; ++r) {
            const wl_plan_relation_t *rel = &plan->strata[s].relations[r];
            for (uint32_t i = 0; i < rel->op_count; ++i)
                if (rel->ops[i].op == WL_PLAN_OP_SEMIJOIN
                    || rel->ops[i].op == WL_PLAN_OP_ANTIJOIN) return true;
        }
    return false;
}

/* "+rel:width:v,v,... " inserts, "-rel:..." removes, "!" evaluates. */
static void
apply(wl_session_t *session, const char *token, size_t length)
{
    char name[16];
    const char *colon = memchr(token + 1, ':', length - 1);
    CHECK(colon && (size_t)(colon - token - 1) < sizeof(name));
    memcpy(name, token + 1, (size_t)(colon - token - 1));
    name[colon - token - 1] = '\0';
    char *end = NULL;
    unsigned width = (unsigned)strtoul(colon + 1, &end, 10);
    CHECK(width && width <= 3 && *end == ':');
    const char *cursor = end + 1;
    int64_t values[48];
    unsigned count = 0;
    while (cursor < token + length) {
        CHECK(count < 48);
        values[count++] = strtoll(cursor, &end, 10);
        CHECK(end != cursor);
        cursor = *end == ',' ? end + 1 : end;
    }
    CHECK(count && count % width == 0);
    CHECK(token[0] == '+'
        ? !wl_session_insert(session, name, values, count / width, width)
        : !wl_session_remove(session, name, values, count / width, width));
}

typedef struct {
    const char *id, *source, *ops;
    bool ir_semi, probe;
} meter_history_t;

static void
run_history(const meter_history_t *h)
{
    wirelog_error_t error;
    wirelog_program_t *program = wirelog_parse_string(h->source, &error);
    CHECK(program && wirelog_optimize(program, &error));
    if (h->ir_semi) {
        wirelog_ir_node_t *node = find_anti(program->rules[0].ir_root);
        CHECK(node);
        node->type = WIRELOG_IR_SEMIJOIN;
        CHECK(!wl_ir_program_rebuild_relation_irs(program));
    }
    wl_plan_t *plan = NULL;
    CHECK(!wl_plan_from_program(program, &plan));
    CHECK(plan_has_probe(plan) == h->probe);
    wl_evaluation_control_t *control = NULL;
    CHECK(!wl_evaluation_control_create(METER_WORK_LIMIT, &control));
    wl_columnar_memory_resolution_t resolution = {
        .budget_bytes = UINT64_C(512) << 20,
            .usable_bytes = UINT64_C(512) << 20,
            .mode = WL_COLUMNAR_MEMORY_MODE_ENFORCING
    };
    wl_columnar_memory_governor_ref_t *governor =
        wl_columnar_memory_governor_ref_create(&resolution);
    CHECK(governor);
    wl_session_options_t options;
    wl_session_options_init(&options);
    options.evaluation_control = control;
    options.memory_governor = governor;
    CHECK(!setenv("WIRELOG_JOIN_BATCH_BYTES", "256", 1));
    wl_session_t *session = NULL;
    CHECK(!wl_session_create_with_options(wl_backend_columnar(), plan, 1,
        &options, &session));
    CHECK(!unsetenv("WIRELOG_JOIN_BATCH_BYTES"));
    if (!COL_SESSION(session)->base.source_c1_admission)
        fprintf(stderr, "%s: not on the C1 route\n", h->id);
    CHECK(COL_SESSION(session)->base.source_c1_admission);
    bool first = true;
    const char *cursor = h->ops;
    while (*cursor) {
        while (*cursor == ' ') cursor++;
        if (!*cursor) break;
        const char *end = strchr(cursor, ' ');
        size_t length = end ? (size_t)(end - cursor) : strlen(cursor);
        if (cursor[0] == '!') {
            int rc = WL_EVALUATION_CONTROL_WORK_LIMIT;
            for (unsigned k = 0; first && k < 40
                && rc == WL_EVALUATION_CONTROL_WORK_LIMIT; ++k) {
                CHECK(!wl_evaluation_control_configure(control,
                    UINT64_C(1) << k));
                CHECK(!wl_evaluation_control_reset(control));
                rc = evaluate(session, false);
            }
            if (first) {
                CHECK(!wl_evaluation_control_configure(control,
                    METER_WORK_LIMIT));
                CHECK(!wl_evaluation_control_reset(control));
                first = false;
            } else rc = evaluate(session, false);
            if (rc) fprintf(stderr, "%s: step %d\n", h->id, rc);
            CHECK(!rc);
            rc = evaluate(session, true);
            if (rc) fprintf(stderr, "%s: snapshot %d\n", h->id, rc);
            CHECK(!rc);
        } else apply(session, cursor, length);
        cursor += length;
    }
    CHECK(!wl_session_try_destroy(&session));
    wl_evaluation_control_release(control);
    wl_columnar_memory_governor_ref_release(governor);
    wl_plan_free(plan);
    wirelog_program_free(program);
}

#define LR ".decl l(x:int64,y:int64)\n.decl r(a:int64)\n"
#define LMR ".decl l(x:int64,y:int64)\n.decl m(y:int64,z:int64)\n" \
        ".decl r(a:int64)\n"
#define LR_OPS "+l:2:1,2,2,3,3,4,4,5,5,5 +r:1:3,5 ! -r:1:3 ! " \
        "+r:1:3 +l:2:6,3 ! -l:2:2,3 ! -r:1:3,5 !"
#define LMR_OPS "+l:2:1,1,2,2,3,3,4,4 +m:2:1,10,1,11,2,20,3,30,4,40,4,41 " \
        "+r:1:11,30 ! -r:1:11 ! +m:2:2,21 ! -l:2:1,1 !"

static const meter_history_t histories[] = {
    {"anti/keyed", LR ".decl o(x:int64,y:int64)\no(x,y):-l(x,y),!r(y).",
     LR_OPS, false, true},
    {"semi/keyed-ir", LR ".decl o(x:int64,y:int64)\no(x,y):-l(x,y),!r(y).",
     LR_OPS, true, true},
    {"anti/projected", LR ".decl o(x:int64)\no(x):-l(x,y),!r(y).",
     LR_OPS, false, true},
    {"anti/constant", LR ".decl o(x:int64,y:int64)\no(x,y):-l(x,y),!r(3).",
     LR_OPS, false, true},
    {"anti/comparison", LR ".decl o(x:int64,y:int64)\n"
     "o(x,y):-l(x,y),!r(y),x>1.", LR_OPS, false, true},
    {"anti/idb-right", LR ".decl q(a:int64)\n.decl o(x:int64,y:int64)\n"
     "q(a):-r(a),a>3.\no(x,y):-l(x,y),!q(y).", LR_OPS, false, true},
    {"anti/consumer", LMR ".decl o(x:int64,z:int64)\n"
     "o(x,z):-l(x,y),m(y,z),!r(z).", LMR_OPS, false, true},
    {"semi/consumer-ir", LMR ".decl o(x:int64,z:int64)\n"
     "o(x,z):-l(x,y),m(y,z),!r(z).", LMR_OPS, true, true},
    {"filter/baseline", LR ".decl o(x:int64,y:int64)\n"
     "o(x,y):-l(x,y),x>1.", LR_OPS, false, false},
};

int
main(void)
{
    if (!getenv("WL_OBSERVATION_METER_OUT")) {
        puts("WL_OBSERVATION_METER_OUT is not set");
        return 77;
    }
    for (size_t i = 0; i < sizeof(histories) / sizeof(histories[0]); ++i)
        run_history(&histories[i]);
    printf("%zu C1 histories measured\n",
        sizeof(histories) / sizeof(histories[0]));
    return 0;
}

#else

int
main(void)
{
    puts("built without -Dwirelog_observation_meter=true");
    return 77;
}

#endif
