/* Actual configured session JOIN output policy and private sink recovery. */
#ifndef _WIN32
#define _DEFAULT_SOURCE 1
#endif
#include "../wirelog/columnar/internal.h"
#include "../wirelog/columnar/join_pipeline.h"
#include "../wirelog/exec_plan_gen.h"
#include "../wirelog/session.h"
#include "../wirelog/thread.h"
#include "../wirelog/session_options.h"
#include "../wirelog/wirelog.h"
#include <errno.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#define CHECK(x) do { if (!(x)) { fprintf(stderr, "%s:%d: %s\n", \
                                      __FILE__, __LINE__, #x); abort(); \
                      } } while (0)

static void
configure(const char *name, const char *value)
{
#ifdef _WIN32
    CHECK(!_putenv_s(name, value ? value : ""));
#else
    CHECK(value ? !setenv(name, value, 1) : !unsetenv(name));
#endif
}

static unsigned prepared, acked, produced, sunk, exchanged;
static uint64_t generation, attempt;
static unsigned stop_event;
static bool stopped;
static void
checkpoint(wl_evaluation_control_t *control, unsigned event,
    uint64_t gen, uint32_t extent, uint64_t work)
{
    (void)extent; (void)work;
    uint64_t id = wl_evaluation_control_active_attempt_id(control);
    CHECK(id && (!attempt || attempt == id));
    attempt = id;
    if (!stopped && stop_event && event == stop_event) {
        stopped = true;
        wl_evaluation_control_request_cancel(control);
    }
    if (event == WL_COLUMNAR_JOIN_PIPELINE_TEST_PREPARED) ++prepared;
    if (event == WL_COLUMNAR_JOIN_PIPELINE_TEST_PRODUCE) ++produced;
    if (event == WL_COLUMNAR_JOIN_PIPELINE_TEST_SINK) ++sunk;
    if (event == WL_COLUMNAR_JOIN_PIPELINE_TEST_EXCHANGED) ++exchanged;
    if (event == WL_COLUMNAR_JOIN_PIPELINE_TEST_AFTER_ACK) {
        CHECK(gen == generation + 1);
        generation = gen; ++acked;
    }
}

static int
finish(wl_session_t *session)
{
    for (unsigned i = 0; i < 1000000; ++i) {
        int rc = wl_session_step(session);
        if (rc != EAGAIN) return rc;
    }
    CHECK(false);
    return EIO;
}

static void
check_rows(wl_session_t *session, bool filtered, bool reject)
{
    const col_rel_t *out = session_find_rel((wl_col_session_t *)session,
            "output");
    unsigned count = reject ? 0 : filtered ? 28 : 64;
    CHECK(out && out->nrows == count && out->ncols == 2);
    bool seen[8][8] = {{false}};
    for (uint32_t r = 0; r < out->nrows; ++r) {
        int64_t x = col_rel_get(out, r, 0), y = col_rel_get(out, r, 1);
        CHECK(x >= 0 && x < 8 && y >= 0 && y < 8
            && !seen[x][y] && (!filtered || x < y));
        seen[x][y] = true;
    }
    for (unsigned x = 0; x < 8; ++x)
        for (unsigned y = 0; y < 8; ++y)
            CHECK(seen[x][y] == (!reject && (!filtered || x < y)));
}

typedef enum { DIRECT, FILTERED, FILTERED_EMPTY, MATERIALIZED_EMPTY } shape_t;

static void
run_cap(shape_t shape, unsigned limit, unsigned stop, bool strict)
{
    bool filtered = shape != DIRECT, reject = shape >= FILTERED_EMPTY;
    bool materialized = shape == MATERIALIZED_EMPTY;
    char source[256], cap[32];
    snprintf(source, sizeof(source), ".decl a(k:int64,x:int64)\n"
        ".decl b(k:int64,y:int64)\n.decl output(x:int64,y:int64)\n"
        "output(x,y):-a(k,x),b(k,y)%s.\n",
        materialized ? ",x>y+100" : filtered ? ",x<y" : "");
    snprintf(cap, sizeof(cap), "%u", limit);
    configure("WIRELOG_JOIN_BATCH_BYTES", "64");
    configure("WIRELOG_JOIN_BATCH_STRICT", strict ? "1" : NULL);
    configure("WIRELOG_JOIN_OUTPUT_LIMIT", cap);
    wirelog_error_t error;
    wirelog_program_t *program = wirelog_parse_string(source, &error);
    CHECK(program);
    wl_plan_t *plan = NULL;
    CHECK(!wl_plan_from_program(program, &plan));
    CHECK(plan->stratum_count == 1 && plan->strata[0].relation_count == 1);
    const wl_plan_relation_t *head = &plan->strata[0].relations[0];
    CHECK(head->ops[1].op == WL_PLAN_OP_JOIN);
    wl_evaluation_control_t *control = NULL;
    CHECK(!wl_evaluation_control_create(0, &control));
    wl_session_options_t options;
    wl_session_options_init(&options);
    options.evaluation_control = control;
    wl_session_t *session = NULL, *raw = NULL;
    CHECK(!wl_session_create_with_options(wl_backend_columnar(), plan, 1,
        &options, &session));
    CHECK(!wl_session_create(wl_backend_columnar(), plan, 1, &raw));
    configure("WIRELOG_JOIN_BATCH_BYTES", NULL);
    configure("WIRELOG_JOIN_OUTPUT_LIMIT", NULL);
    int64_t input[16];
    for (unsigned i = 0; i < 8; ++i) {
        input[2 * i] = 1; input[2 * i + 1] = i;
    }
    wl_session_t *sessions[] = {session, raw};
    for (unsigned i = 0; i < 2; ++i) {
        if (reject)
            for (unsigned row = 0; row < 8; ++row) input[2 * row + 1] += 16;
        CHECK(!wl_session_insert(sessions[i], "a", input, 8, 2));
        if (reject)
            for (unsigned row = 0; row < 8; ++row) input[2 * row + 1] -= 16;
        CHECK(!wl_session_insert(sessions[i], "b", input, 8, 2));
    }
    prepared = acked = produced = sunk = exchanged = 0;
    generation = attempt = 0;
    stop_event = stop; stopped = false;
    wl_columnar_join_pipeline_test_numeric_checkpoint = checkpoint;
    int rc = finish(session);
    wl_columnar_join_pipeline_test_numeric_checkpoint = NULL;
    unsigned count = reject ? 0 : filtered ? 28 : 64;
    unsigned policy_rows = materialized ? 64 : count;
    int raw_expected = limit && policy_rows >= limit ? EOVERFLOW : 0;
    bool before = stop == WL_COLUMNAR_JOIN_PIPELINE_TEST_BEFORE_ACK;
    int expected = before ? WL_EVALUATION_CONTROL_CANCELLED : raw_expected;
    int raw_rc = finish(raw);
    if (rc != expected || raw_rc != raw_expected)
        fprintf(stderr,
            "filtered=%u reject=%u limit=%u stop=%u controlled=%d/%d raw=%d/%d prepared=%u acked=%u\n",
            filtered, reject, limit, stop, rc, expected, raw_rc, raw_expected,
            prepared, acked);
    CHECK(rc == expected && raw_rc == raw_expected);
    CHECK(stopped == (stop != 0));
    CHECK(prepared == 1 && produced > 0);
    if (before) CHECK(!acked && !generation);
    else {
        CHECK(acked > 0);
        if (!expected || limit > 4) CHECK(produced > 1 && acked > 1);
    }
    CHECK(policy_rows ? sunk > 0 : !sunk);
    CHECK(filtered && !materialized ? exchanged > 0 : !exchanged);
    wl_evaluation_control_report_t report;
    CHECK(!wl_evaluation_control_report(control, &report)
        && report.attempt_id == attempt && report.result == expected
        && report.consumed && !report.cleanup_status);
    if (before) CHECK(!((wl_col_session_t *)session)->join_output_peak);
    else CHECK(((wl_col_session_t *)session)->join_output_peak
            == ((wl_col_session_t *)raw)->join_output_peak);
    if (!expected) check_rows(session, filtered, reject);
    else {
        const col_rel_t *out = session_find_rel((wl_col_session_t *)session,
                "output");
        CHECK(!out || !out->nrows);
        /* Reuse the real stopped session, retaining the configured producer.
         * This internal knob has no live setter; no plan/cursor is fabricated. */
        ((wl_col_session_t *)session)->join_output_limit = policy_rows + 1;
        CHECK(!wl_evaluation_control_reset(control));
        CHECK(!finish(session));
        check_rows(session, filtered, reject);
    }
    CHECK(!wl_session_try_destroy(&session));
    CHECK(!wl_session_try_destroy(&raw));
    wl_evaluation_control_release(control);
    wl_plan_free(plan); wirelog_program_free(program);
}

enum resource_point {
    LOCAL_OOM, PEER_DENIAL, PEER_DURING_BODY, BEFORE_RESERVE, DENIED, ADMITTED,
    BEFORE_ACK,
    AFTER_ACK, FRAME_MOVED, FRAME_COMMITTED,
    BOTH_STOPS, BEFORE_OVERFLOW, OVERFLOW_VERDICT, CAP_THEN_DENIAL,
    CAP_THEN_OVERFLOW, DENIAL_THEN_OVERFLOW, OVERFLOW_THEN_DENIAL
};
static enum resource_point point;
static bool exhaustion, overflow_seen, peer_checked;
static wl_columnar_memory_governor_t *gov;
static wl_columnar_memory_reservation_t peer;
static const uint64_t budget = UINT64_C(512) << 20;

static void
stop_original(wl_evaluation_control_t *control)
{
    CHECK(!stopped);
    stopped = true;
    if (exhaustion)
        CHECK(wl_evaluation_control_charge(control, UINT64_MAX)
            == WL_EVALUATION_CONTROL_WORK_LIMIT);
    else wl_evaluation_control_request_cancel(control);
}

static void
at_frame(wl_evaluation_control_t *control, unsigned phase, uint64_t progress)
{
    (void)progress;
    if (stopped || !control) return;
    if ((point == FRAME_MOVED && phase == WL_COLUMNAR_EVAL_STACK_MOVED_PHASE)
        || (point == FRAME_COMMITTED &&
        phase == WL_COLUMNAR_EVAL_STACK_COMMITTED_PHASE))
        stop_original(control);
}

static void
at_admission(wl_evaluation_control_t *control,
    wl_columnar_memory_reservation_t *token, unsigned phase)
{
    if (!peer.governor || stopped || token->governor != gov) return;
    if (((point == DENIED || point == OVERFLOW_VERDICT)
        && phase == WL_COLUMNAR_MEMORY_GOVERNOR_VERDICT)
        || (point == ADMITTED && phase == WL_COLUMNAR_MEMORY_GOVERNOR_ADMITTED))
        stop_original(control);
}

static void *
deny_peer(void *arg)
{
    wl_columnar_memory_reservation_t refused;
    wl_columnar_memory_reservation_init(&refused);
    CHECK(!wl_columnar_memory_reserve(arg, budget, &refused));
    return NULL;
}

static void
after_total(wl_evaluation_control_t *control,
    wl_columnar_memory_governor_t *governor, bool admitted, bool overflow)
{
    if (!overflow) return;
    CHECK(control && governor == gov && admitted && !overflow_seen &&
        (point == OVERFLOW_VERDICT || point == DENIAL_THEN_OVERFLOW) &&
        !stopped && !acked);
    CHECK(wl_columnar_memory_reserved(gov) == UINT64_MAX - 2);
    overflow_seen = true;
}

static void
compete_stops(wl_evaluation_control_t *control)
{
    uint64_t used, after;
    CHECK(!stopped && !wl_evaluation_control_test_active_consumed(control,
        attempt, &used) && used);
    int expected = exhaustion ? WL_EVALUATION_CONTROL_WORK_LIMIT
        : WL_EVALUATION_CONTROL_CANCELLED;
    if (!exhaustion) wl_evaluation_control_request_cancel(control);
    CHECK(wl_evaluation_control_charge_attempt(control, attempt,
        UINT64_MAX) == expected);
    if (exhaustion) wl_evaluation_control_request_cancel(control);
    CHECK(wl_evaluation_control_charge_attempt(control, attempt,
        0) == expected &&
        !wl_evaluation_control_test_active_consumed(control, attempt, &after) &&
        after == used);
    stopped = true;
}

/* A representable total of UINT64_MAX exceeds either configured limit.
 * Adding UINT64_MAX itself overflows because the session already owns credit. */
static void
check_peer(bool arithmetic)
{
    uint64_t used = wl_columnar_memory_reserved(gov);
    wl_columnar_memory_reservation_t refused;
    wl_columnar_memory_reservation_init(&refused);
    CHECK(!peer_checked && used && used < budget);
    CHECK(wl_columnar_memory_reserve_checked(gov,
        arithmetic ? UINT64_MAX : UINT64_MAX - used, &refused) ==
        (arithmetic ? WL_COLUMNAR_MEMORY_ADMISSION_OVERFLOW :
        WL_COLUMNAR_MEMORY_ADMISSION_DENIED));
    CHECK(wl_columnar_memory_reserved(gov) == used);
    peer_checked = true;
}

static void
at_join(wl_evaluation_control_t *control, unsigned event,
    uint64_t gen, uint32_t extent, uint64_t work)
{
    checkpoint(control, event, gen, extent, work);
    if (point == BOTH_STOPS &&
        event == WL_COLUMNAR_JOIN_PIPELINE_TEST_BEFORE_ACK
        && acked == 1) compete_stops(control);
    if ((point == CAP_THEN_DENIAL || point == CAP_THEN_OVERFLOW)
        && event == WL_COLUMNAR_JOIN_PIPELINE_TEST_AFTER_ACK) {
        /* The terminal ACK cannot issue another JOIN reservation. */
        CHECK(acked == 1 && extent == 4);
        check_peer(point == CAP_THEN_OVERFLOW);
    }
    if (event == WL_COLUMNAR_JOIN_PIPELINE_TEST_KEYS &&
        (point == DENIAL_THEN_OVERFLOW || point == OVERFLOW_THEN_DENIAL))
        check_peer(point == OVERFLOW_THEN_DENIAL);
    if (event == WL_COLUMNAR_JOIN_PIPELINE_TEST_KEYS
        && point == PEER_DURING_BODY) {
        /* The peer refusal is strictly inside this STEP body. */
        wl_thread_t thread;
        CHECK(!wl_thread_create(&thread, deny_peer, gov));
        CHECK(!wl_thread_join(&thread));
        wl_columnar_join_test_attempt_fail_allocation = 0;
    }
    if (event == WL_COLUMNAR_JOIN_PIPELINE_TEST_KEYS
        && ((point >= BEFORE_RESERVE && point <= ADMITTED) ||
        point == BEFORE_OVERFLOW || point == OVERFLOW_VERDICT ||
        point == DENIAL_THEN_OVERFLOW || point == OVERFLOW_THEN_DENIAL)) {
        CHECK(!peer.governor);
        uint64_t available = atomic_load_explicit(&gov->usable_bytes,
                memory_order_acquire) - wl_columnar_memory_reserved(gov);
        /* Leave room for both key indexes, or force a real refusal. */
        uint64_t room = point == ADMITTED ? 2 * sizeof(uint32_t) : 1;
        CHECK(available > room
            && wl_columnar_memory_reserve(gov, available - room, &peer));
        if (point == BEFORE_RESERVE || point == BEFORE_OVERFLOW)
            stop_original(control);
    }
    if ((point == BEFORE_ACK &&
        event == WL_COLUMNAR_JOIN_PIPELINE_TEST_BEFORE_ACK)
        || (point == AFTER_ACK &&
        event == WL_COLUMNAR_JOIN_PIPELINE_TEST_AFTER_ACK))
        stop_original(control);
}

static void
run_resource(enum resource_point phase, bool work_limit)
{
    point = phase;
    exhaustion = work_limit;
    overflow_seen = peer_checked = false;
    bool after_cap = point == CAP_THEN_DENIAL || point == CAP_THEN_OVERFLOW;
    /* Leave one byte for the eight-byte key request. At the upper bound
     * the aggregate cannot be represented. No large allocation is made. */
    bool arithmetic = point == OVERFLOW_VERDICT ||
        point == DENIAL_THEN_OVERFLOW;
    bool denied = point == DENIED || point == OVERFLOW_THEN_DENIAL;
    bool mixed = point == DENIAL_THEN_OVERFLOW || point == OVERFLOW_THEN_DENIAL;
    uint64_t limit = point == BEFORE_OVERFLOW ||
        arithmetic ? UINT64_MAX - 1 : budget;
    bool oom = point == LOCAL_OOM || point == PEER_DENIAL ||
        point == PEER_DURING_BODY;
    wirelog_error_t error;
    wirelog_program_t *program = wirelog_parse_string(
        ".decl a(k:int64,x:int64)\n.decl b(k:int64,y:int64)\n"
        ".decl output(x:int64,y:int64)\noutput(x,y):-a(k,x),b(k,y).\n", &error);
    wl_plan_t *plan = NULL;
    CHECK(program && !wl_plan_from_program(program, &plan));
    CHECK(plan->stratum_count == 1 && plan->strata[0].relation_count == 1
        && plan->strata[0].relations[0].ops[1].op == WL_PLAN_OP_JOIN);
    wl_session_options_t options;
    wl_session_options_init(&options);
    wl_columnar_memory_resolution_t resolution = {
        .budget_bytes = limit, .usable_bytes = limit,
        .mode = WL_COLUMNAR_MEMORY_MODE_ENFORCING
    };
    options.memory_governor =
        wl_columnar_memory_governor_ref_create(&resolution);
    CHECK(options.memory_governor);
    gov = wl_columnar_memory_governor_ref_get(options.memory_governor);
    wl_session_t *session = NULL;
    CHECK(!wl_evaluation_control_create(1000000000,
        &options.evaluation_control));
    CHECK(!wl_session_create_with_options(wl_backend_columnar(), plan, 1,
        &options, &session));
    wl_col_session_t *s = (wl_col_session_t *)session;
    if (point == BOTH_STOPS) s->join_output_limit = 5;
    int64_t input[16];
    for (unsigned i = 0; i < 8; ++i) {
        input[2*i] = 1; input[2*i + 1] = i;
    }
    CHECK(!wl_session_insert(session, "a", input, 8, 2));
    CHECK(!wl_session_insert(session, "b", input, 8, 2));
    prepared = acked = produced = sunk = exchanged = 0;
    generation = attempt = stop_event = 0;
    stopped = false;
    wl_columnar_memory_reservation_init(&peer);
    uint64_t baseline = wl_columnar_memory_reserved(gov);
    wl_columnar_join_pipeline_test_numeric_checkpoint = at_join;
    wl_columnar_memory_governor_test_checkpoint = at_admission;
    if (point == BEFORE_OVERFLOW || arithmetic)
        wl_columnar_memory_governor_test_after_total_cas = after_total;
    if (point == FRAME_MOVED || point == FRAME_COMMITTED)
        wl_columnar_eval_stack_test_checkpoint = at_frame;
    if (oom && point != PEER_DURING_BODY) {
        CHECK(wl_session_step(session) == EAGAIN);
        if (point == PEER_DENIAL) deny_peer(gov);
        wl_columnar_join_test_attempt_fail_allocation = 0;
    }
    int rc = finish(session);
    wl_columnar_join_test_attempt_fail_allocation = -1;
    wl_columnar_join_pipeline_test_numeric_checkpoint = NULL;
    wl_columnar_memory_governor_test_checkpoint = NULL;
    wl_columnar_memory_governor_test_after_total_cas = NULL;
    CHECK(overflow_seen == arithmetic && peer_checked == (after_cap || mixed));
    wl_columnar_eval_stack_test_checkpoint = NULL;
    if (peer.governor) CHECK(wl_columnar_memory_rollback(&peer));
    int stop = exhaustion ? WL_EVALUATION_CONTROL_WORK_LIMIT
        : WL_EVALUATION_CONTROL_CANCELLED;
    int expected = oom ? ENOMEM : denied ? ENOSPC
        : point == AFTER_ACK || arithmetic || after_cap
        ? EOVERFLOW : stop;
    if (rc != expected) fprintf(stderr, "point %d got %d expected %d\n", point,
            rc, expected);
    bool inject_stop = !oom && !after_cap && !mixed;
    CHECK(rc == expected && stopped == inject_stop);
    wl_evaluation_control_report_t report;
    CHECK(!wl_evaluation_control_report(options.evaluation_control, &report));
    /* Frame setup can fail before the first JOIN checkpoint. */
    if (attempt ||
        point >= BOTH_STOPS) CHECK(attempt && report.attempt_id == attempt);
    CHECK(report.result == expected &&
        report.consumed &&
        !report.cleanup_status);
    CHECK(report.execution_status == (expected == stop ? 0 : expected));
    CHECK(report.stop_reason == (!inject_stop ||
        (point == AFTER_ACK && !exhaustion)
        ? 0 : stop));
    CHECK(wl_columnar_memory_denials(gov) == (point == PEER_DENIAL ||
        point == PEER_DURING_BODY ||
        denied || point == CAP_THEN_DENIAL || point == DENIAL_THEN_OVERFLOW));
    CHECK(wl_session_budget_denied(session) == denied);
    CHECK(s->memory_budget_denied == denied);
    CHECK(acked == (point == AFTER_ACK || after_cap || point == BOTH_STOPS) &&
        s->join_output_peak == 4 * acked);
    const col_rel_t *out = session_find_rel(s, "output");
    CHECK(!out || (!out->nrows && !out->memory_budget_denial_pending));
    const col_rel_t *left = session_find_rel(s, "a");
    const col_rel_t *right = session_find_rel(s, "b");
    CHECK(left && left->nrows == 8 && !left->memory_budget_denial_pending);
    CHECK(right && right->nrows == 8 && !right->memory_budget_denial_pending);
    CHECK(!s->cleanup_active && !s->cleanup_pending &&
        !s->cleanup_reserved_bytes);
    CHECK(wl_columnar_memory_reserved(gov) == baseline);
    CHECK(!wl_evaluation_control_reset(options.evaluation_control));
    s->join_output_limit = 65;
    CHECK(!finish(session) && !wl_session_budget_denied(session));
    check_rows(session, false, false);
    CHECK(!wl_session_try_destroy(&session));
    wl_evaluation_control_release(options.evaluation_control);
    wl_plan_free(plan); wirelog_program_free(program);
    CHECK(!wl_columnar_memory_reserved(gov));
    wl_columnar_memory_governor_ref_release(options.memory_governor);
    gov = NULL;
}

int
main(int argc, char **argv)
{
    if (argc == 2 && (!strcmp(argv[1], "--resources") ||
        !strcmp(argv[1], "--precedence"))) {
        configure("WIRELOG_JOIN_BATCH_BYTES", "64");
        configure("WIRELOG_JOIN_BATCH_STRICT", NULL);
        configure("WIRELOG_JOIN_OUTPUT_LIMIT", "1");
        if (!strcmp(argv[1], "--precedence")) {
            for (int i = BOTH_STOPS; i <= OVERFLOW_VERDICT; ++i) {
                run_resource(i, false);
                run_resource(i, true);
            }
            run_resource(CAP_THEN_DENIAL, false);
            run_resource(CAP_THEN_OVERFLOW, false);
            run_resource(DENIAL_THEN_OVERFLOW, false);
            run_resource(OVERFLOW_THEN_DENIAL, false);
            return 0;
        }
        run_resource(LOCAL_OOM, false);
        run_resource(PEER_DENIAL, false);
        run_resource(PEER_DURING_BODY, false);
        for (int i = BEFORE_RESERVE; i <= FRAME_COMMITTED; ++i) {
            run_resource(i, false);
            run_resource(i, true);
        }
        return 0;
    }
    for (unsigned strict = 0; strict < 2; ++strict) {
        for (unsigned filtered = 0; filtered < 2; ++filtered) {
            unsigned count = filtered ? 28 : 64;
            shape_t shape = filtered ? FILTERED : DIRECT;
            run_cap(shape, 0, 0, strict);
            run_cap(shape, 1, 0, strict);
            run_cap(shape, count - 1, 0, strict);
            run_cap(shape, count, 0, strict);
            run_cap(shape, count + 1, 0, strict);
        }
        run_cap(FILTERED_EMPTY, 1, 0, strict);
        run_cap(DIRECT, 1, WL_COLUMNAR_JOIN_PIPELINE_TEST_BEFORE_ACK, strict);
        run_cap(DIRECT, 1, WL_COLUMNAR_JOIN_PIPELINE_TEST_AFTER_ACK, strict);
    }
    run_cap(MATERIALIZED_EMPTY, 1, 0, false);
    configure("WIRELOG_JOIN_BATCH_STRICT", NULL);
    return 0;
}
