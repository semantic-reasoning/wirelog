/* Exercise each terminal writer transition through a generated recursive plan. */
#include "../wirelog/columnar/internal.h"
#include "../wirelog/exec_plan_gen.h"
#include "../wirelog/session.h"
#include "../wirelog/session_facts.h"
#include "../wirelog/session_options.h"
#include "../wirelog/wirelog.h"
#include "../wirelog/thread.h"

#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#define CHECK(x) do { if (!(x)) { fprintf(stderr, "%s:%d: %s\n", __FILE__, \
                                      __LINE__, #x); abort(); } } while (0)

extern void (*wl_columnar_session_test_observed_transaction_checkpoint)(
    wl_evaluation_control_t *, unsigned, uint32_t,
    const wl_columnar_eval_private_bindings_t *);

static unsigned observed, interrupt_at;
static bool exhaust_budget, value_first;
static unsigned target_phase = 150;
static bool deny_memory;
static wl_columnar_memory_governor_t *governor;
static wl_columnar_memory_governor_ref_t *governor_ref;
static wl_columnar_memory_reservation_t peer;
#define TEST_BYTES (16u * 1024u * 1024u)
static void
checkpoint(wl_evaluation_control_t *control, unsigned phase, uint32_t index,
    const wl_columnar_eval_private_bindings_t *bindings)
{
    (void)index;
    (void)bindings;
    if (phase != target_phase || ++observed != interrupt_at) return;
    if (deny_memory) {
        uint64_t used = wl_columnar_memory_reserved(governor);
        CHECK(used && used < TEST_BYTES);
        CHECK(wl_columnar_memory_reserve(governor, TEST_BYTES-used, &peer));
        return;
    }
    if (exhaust_budget)
        CHECK(wl_evaluation_control_charge(control, UINT64_MAX) ==
            WL_EVALUATION_CONTROL_WORK_LIMIT);
    else
        wl_evaluation_control_request_cancel(control);
}

static void
collect(const char *name, const int64_t *row, uint32_t width, void *data)
{
    if (strcmp(name, "out")) return;
    unsigned *seen = data;
    CHECK(width == 2);
    int64_t group = row[value_first ? 1 : 0];
    CHECK((group == 1 || group == 2) && row[value_first ? 0 : 1] == -5);
    unsigned bit = 1u << (unsigned)(group - 1);
    CHECK(!(*seen & bit));
    *seen |= bit;
}

static unsigned
run(wl_plan_t *plan, wirelog_program_t *prog, unsigned stop)
{
    wl_evaluation_control_t *control = NULL;
    wl_session_options_t options;
    wl_session_options_init(&options);
    CHECK(!wl_evaluation_control_create(exhaust_budget ? (UINT64_MAX / 2) : 0,
        &control));
    options.evaluation_control = control;
    if (deny_memory) {
        wl_columnar_memory_resolution_t resolution = {
            .usable_bytes = TEST_BYTES, .budget_bytes = TEST_BYTES,
            .mode = WL_COLUMNAR_MEMORY_MODE_ENFORCING,
            .source = WL_COLUMNAR_MEMORY_SOURCE_ENV,
            .status = WL_COLUMNAR_MEMORY_OK
        };
        governor_ref = wl_columnar_memory_governor_ref_create(&resolution);
        options.memory_governor = governor_ref;
        CHECK(options.memory_governor);
        governor = wl_columnar_memory_governor_ref_get(options.memory_governor);
        wl_columnar_memory_reservation_init(&peer);
    }
    wl_session_t *session = NULL;
    CHECK(!wl_session_create_with_options(wl_backend_columnar(), plan, 1,
        &options, &session));
    CHECK(!wl_session_load_facts(session, prog));
    unsigned seen = 0;
    observed = 0;
    interrupt_at = stop;
    wl_columnar_session_test_observed_transaction_checkpoint = checkpoint;
    int rc = wl_session_snapshot(session, collect, &seen);
    wl_columnar_session_test_observed_transaction_checkpoint = NULL;
    if (deny_memory) {
        CHECK(rc == ENOSPC && !seen && observed >= stop);
        CHECK(wl_columnar_memory_denials(governor) &&
            wl_columnar_memory_rollback(&peer));
        CHECK(!wl_evaluation_control_reset(control));
        CHECK(!wl_session_snapshot(session, collect, &seen));
    } else if (stop) {
        int expected = exhaust_budget ? WL_EVALUATION_CONTROL_WORK_LIMIT :
            WL_EVALUATION_CONTROL_CANCELLED;
        /* A retained retirement packet can finish its current action before
         * the next Original budget observation. Publication stays private. */
        CHECK((target_phase == 151 ? observed >= stop : observed == stop) &&
            rc == expected && !seen);
        CHECK(!wl_evaluation_control_reset(control));
        CHECK(!wl_session_snapshot(session, collect, &seen));
    } else CHECK(!rc);
    CHECK(seen == 3 && !wl_session_try_destroy(&session));
    wl_evaluation_control_release(control);
    return observed;
}

typedef struct {
    wl_session_t *session;
    int result;
} foreign_step_t;

static void *
try_foreign_step(void *arg)
{
    foreign_step_t *call = arg;
    call->result = wl_session_step(call->session);
    return NULL;
}

static void
check_writer_thread(wl_plan_t *plan, wirelog_program_t *program)
{
    wl_session_options_t options;
    wl_session_options_init(&options);
    wl_evaluation_control_t *control = NULL;
    CHECK(!wl_evaluation_control_create(0, &control));
    options.evaluation_control = control;
    wl_session_t *session = NULL;
    CHECK(!wl_session_create_with_options(wl_backend_columnar(), plan, 1,
        &options, &session));
    CHECK(!wl_session_load_facts(session, program));
    observed = interrupt_at = 0;
    wl_columnar_session_test_observed_transaction_checkpoint = checkpoint;
    unsigned last = 0;
    int rc;
    while ((rc = wl_session_step(session)) == EAGAIN) {
        if (last == observed) continue;
        last = observed;
        foreign_step_t call = {session, 0};
        wl_thread_t thread;
        CHECK(!wl_thread_create(&thread, try_foreign_step, &call));
        CHECK(!wl_thread_join(&thread));
        CHECK((call.result == EAGAIN || call.result == EBUSY) &&
            observed == last);
    }
    wl_columnar_session_test_observed_transaction_checkpoint = NULL;
    CHECK(!rc && last > 0);
    unsigned seen = 0;
    CHECK(!wl_session_snapshot(session, collect, &seen) && seen == 3);
    CHECK(!wl_session_try_destroy(&session));
    wl_evaluation_control_release(control);
}

static void
check_layout(const char *source, bool group_budget)
{
    wirelog_error_t error;
    wirelog_program_t *program = wirelog_parse_string(source, &error);
    wl_plan_t *plan = NULL;
    CHECK(program && !wl_plan_from_program(program, &plan));
    if (deny_memory) {
        run(plan, program, 1);
        wl_plan_free(plan);
        wirelog_program_free(program);
        CHECK(!wl_columnar_memory_reserved(governor));
        wl_columnar_memory_governor_ref_release(governor_ref);
        governor_ref = NULL;
        governor = NULL;
        return;
    }
    unsigned total = run(plan, program, 0);
    CHECK(total > 4);
    for (unsigned mode = 0; mode < 2; ++mode) {
        if (value_first && (mode != 0) != group_budget) continue;
        exhaust_budget = mode != 0;
        for (unsigned stop = 1; stop <= total; ++stop)
            run(plan, program, stop);
    }
    if (!group_budget && target_phase == 150)
        check_writer_thread(plan, program);
    wl_plan_free(plan);
    wirelog_program_free(program);
}

int
main(int argc, char **argv)
{
    const char *trailing =
        ".decl edge(x:int64,y:int64)\n.decl base(g:int64,v:int64)\n"
        ".decl out(g:int64,v:int64)\n"
        "edge(1,2). base(1,-5). base(2,-2).\n"
        "out(g,min(v)) :- base(g,v).\n"
        "out(x,min(l)) :- out(y,l),edge(y,x).\n";
    if (argc == 1) {
        check_layout(trailing, false);
        return 0;
    }
    CHECK(argc == 3);
    deny_memory = !strcmp(argv[1], "memory");
    target_phase = !strcmp(argv[1], "retire") ? 151 : 150;
    value_first = true;
    check_layout(".decl edge(x:int64,y:int64)\n.decl base(g:int64,v:int64)\n"
        ".decl out(v:int64,g:int64)\n"
        "edge(1,2). base(1,-5). base(2,-2).\n"
        "out(min(v),g) :- base(g,v).\n"
        "out(min(l),x) :- out(l,y),edge(y,x).\n", !strcmp(argv[2], "work"));
    return 0;
}
