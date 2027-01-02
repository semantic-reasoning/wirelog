/* Complete controlled calls with literal JOIN and signed-delta oracles. */
#include "../wirelog/columnar/internal.h"
#include "../wirelog/exec_plan_gen.h"
#include "../wirelog/session.h"
#include "../wirelog/session_options.h"
#ifdef WL_SESSION_TEST_HOOKS
#include "../wirelog/thread.h"
extern int wl_columnar_session_test_snapshot_allocation;
extern unsigned wl_columnar_session_test_funding_stop;
extern wl_evaluation_control_t *wl_evaluation_control_test_last_rebegin;
#endif
#include "../wirelog/wirelog.h"
#include <errno.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#define CHECK(x) do { if (!(x)) { fprintf(stderr, "%s:%d: %s\n", \
                                      __FILE__, __LINE__, #x); abort(); \
                      } } while (0)

#ifdef WL_K3_ACTOR_TRACE
static uint64_t actors[7];

static void
actors_start(void)
{
    CHECK(!wl_columnar_eval_stack_test_actors);
    memset(actors, 0, sizeof(actors));
    wl_columnar_eval_stack_test_actors = actors;
}

static void
actors_end(const char *api)
{
    CHECK(wl_columnar_eval_stack_test_actors == actors);
    wl_columnar_eval_stack_test_actors = NULL;
    static unsigned sequence;
    fprintf(stderr, "ACTOR %u %s", ++sequence, api);
    for (unsigned i = 0; i < 7; ++i)
        fprintf(stderr, " %llu", (unsigned long long)actors[i]);
    fputc('\n', stderr);
}
#endif

typedef struct {
    unsigned seen;
    int sign;
} output_t;

static void
delta(const char *name, const int64_t *row, uint32_t width, int difference,
    void *data)
{
    if (strcmp(name, "output")) return;
    output_t *out = data;
    CHECK(width == 3 && difference == out->sign);
    CHECK(row[0] == 10 || row[0] == 20);
    CHECK(row[1] == row[0] * 10 && row[2] == row[0] * 100);
    unsigned bit = row[0] == 10 ? 1u : 2u;
    CHECK(!(out->seen & bit));
    out->seen |= bit;
}

static void
tuple(const char *name, const int64_t *row, uint32_t width, void *data)
{
    delta(name, row, width, 1, data);
}

#ifdef WL_SESSION_TEST_HOOKS
static unsigned refused_snapshots;
static unsigned guard_phase;
static unsigned bind_retries;
static unsigned lifecycle_cancel, lifecycle_reports;
static uint64_t lifecycle_allocation;
static wl_evaluation_control_report_t lifecycle_last;

static void
lifecycle_event(unsigned phase, wl_evaluation_control_t *control,
    const wl_evaluation_control_report_t *report)
{
    if (phase ==
        lifecycle_cancel) wl_evaluation_control_request_cancel(control);
    if (phase != 4) return;
    uint64_t allocation = wl_evaluation_control_identity(control);
    CHECK(allocation &&
        (!lifecycle_allocation || allocation == lifecycle_allocation));
    CHECK(!wl_evaluation_control_active_attempt_id(control) && report &&
        report->attempt_id == lifecycle_reports + 1 &&
        report->limit == 10 &&
        report->consumed == (lifecycle_cancel == 1 ? 0u : 10u) &&
        report->result ==
        (lifecycle_cancel ? WL_EVALUATION_CONTROL_CANCELLED : 0) &&
        (int)report->stop_reason == report->result &&
        !report->execution_status && !report->cleanup_status);
    lifecycle_allocation = allocation;
    lifecycle_last = *report;
    ++lifecycle_reports;
}

/* A1, Amax, B1, Bmax, C1. Cancel the three interior attempts after
 * payment. No failed replacement may finish a generation or consume A
 * or B a second time. */
static void
exhaust_lifecycle(unsigned phase, wl_evaluation_control_t *control,
    const wl_evaluation_control_report_t *report)
{
    bool stop = lifecycle_reports > 0 && lifecycle_reports < 4;
    if (phase == 2 && stop) wl_evaluation_control_request_cancel(control);
    if (phase != 4) return;
    uint64_t identity = wl_evaluation_control_identity(control);
    bool last = lifecycle_reports % 2 != 0;
    CHECK(lifecycle_reports < 5 && report && identity &&
        (last ? identity == lifecycle_allocation : identity >
        lifecycle_allocation) &&
        !wl_evaluation_control_active_attempt_id(control) &&
        !wl_evaluation_control_test_last_rebegin &&
        report->attempt_id == (last ? UINT64_MAX : 1) &&
        report->limit == 10 && report->consumed == 10 &&
        !report->execution_status && !report->cleanup_status &&
        report->result == (stop ? WL_EVALUATION_CONTROL_CANCELLED : 0) &&
        (int)report->stop_reason == report->result);
    if (!last && lifecycle_reports < 4)
        wl_evaluation_control_test_last_rebegin = control;
    lifecycle_allocation = identity;
    ++lifecycle_reports;
}

static void
claim_lifecycle_identity(void)
{
    wl_evaluation_control_test_finance_birth_claim = NULL;
    wl_evaluation_control_t *other = NULL;
    CHECK(!wl_evaluation_control_create(1, &other));
    wl_evaluation_control_release(other);
}

static uint64_t rollback_identity;

static void
rollback_destroy(wl_session_t *session)
{
    const wl_evaluation_control_lexical_finance_birth_result_t *inner =
        wl_evaluation_control_lifecycle_exchange(NULL);
    CHECK(inner && inner->control && inner->id == 1 &&
        inner->id == wl_evaluation_control_active_attempt_id(inner->control));
    rollback_identity = wl_evaluation_control_identity(inner->control);
    CHECK(rollback_identity == inner->identity);
    CHECK(!wl_evaluation_control_lifecycle_exchange(inner));
    wl_backend_columnar()->session_destroy(session);
}

static void
race_transfer(wl_session_t *session)
{
    CHECK(!wl_evaluation_control_begin(session->evaluation_control,
        session->operation_admission));
}

static uint64_t guard_ticket;
static wl_evaluation_control_report_t guard_original;
static wl_session_t *nested;
static bool nested_ran;
static unsigned ordinary_stop;
static unsigned ordinary_stopped;

static void
stop_guard(wl_session_test_completed_event_t event, const wl_session_t *session,
    const wl_backend_controlled_completion_t *receipt,
    wl_backend_completed_source_kind_t kind, int result)
{
    /* A nested completion must not tick or settle the outer guard.
     * Only arm its precommit cancellation after the inner return. */
    if (event == WL_SESSION_TEST_COMPLETED_ENDPOINT_REVOKED &&
        guard_phase == 4 && nested && !nested_ran && guard_ticket) {
        wl_session_test_completed_event = NULL;
        int status;
        unsigned turns = 0;
        do {
            CHECK(++turns < 1000000);
            status = wl_session_step(nested);
        } while (status == EAGAIN);
        CHECK(!status && turns > 1);
        nested_ran = true;
        wl_session_test_completed_event = stop_guard;
        wl_evaluation_control_test_source_observation_cancel_at = guard_phase;
        return;
    }
    if (event != WL_SESSION_TEST_COMPLETED_ENDPOINT_ACTIVE || result ||
        kind != WL_BACKEND_COMPLETED_SOURCE_OBSERVATION) return;
    wl_columnar_session_test_completed_view_t view;
    CHECK(!wl_columnar_session_test_completed_view(
            (const wl_col_session_t *)session, &view));
    if (!view.ack_prepared || !view.invocation_accepted) return;
    CHECK(guard_phase >= 1 && guard_phase <= 5 &&
        !wl_evaluation_control_test_source_observation_cancel_at);
    if (!guard_ticket) {
        guard_ticket = receipt->ticket;
        CHECK(!wl_evaluation_control_report(session->evaluation_control,
            &guard_original));
    }
    CHECK(guard_ticket == receipt->ticket);
    if (guard_phase != 4 || !nested || nested_ran)
        wl_evaluation_control_test_source_observation_cancel_at = guard_phase;
}

static void
reject_snapshot(wl_session_test_completed_event_t event,
    const wl_session_t *session,
    const wl_backend_controlled_completion_t *receipt,
    wl_backend_completed_source_kind_t kind, int result)
{
    if (event == WL_SESSION_TEST_COMPLETED_ENDPOINT_ACTIVE &&
        kind == WL_BACKEND_COMPLETED_SOURCE_OBSERVATION &&
        ordinary_stop && ordinary_stopped < 2) {
        CHECK(!wl_evaluation_control_test_source_observation_cancel_at);
        if (!ordinary_stopped) {
            CHECK(result == WL_EVALUATION_CONTROL_CANCELLED && !guard_ticket &&
                !wl_session_test_capture_cancel_at &&
                !wl_evaluation_control_report(session->evaluation_control,
                &guard_original));
            guard_ticket = receipt->ticket;
        } else {
            CHECK(!result && guard_ticket == receipt->ticket);
            wl_evaluation_control_test_source_observation_cancel_at =
                ordinary_stop;
        }
        return;
    }
    if (event != WL_SESSION_TEST_COMPLETED_BEFORE_COMMIT) return;
    if (ordinary_stop) CHECK(ordinary_stopped &&
            receipt->ticket == guard_ticket);
    output_t denied = {0, 1};
    int sentinel = -1;
    wl_evaluation_control_report_t before, after;
    CHECK(!wl_evaluation_control_report(session->evaluation_control, &before) &&
        before.attempt_id == receipt->completed_attempt_id &&
        session->backend->session_snapshot_repeat &&
        !session->backend->session_snapshot_repeat((wl_session_t *)session,
        tuple, &denied, &sentinel) && sentinel == -1 && !denied.seen &&
        !wl_evaluation_control_report(session->evaluation_control, &after) &&
        after.attempt_id == before.attempt_id &&
        after.consumed == before.consumed && after.result == before.result);
    ++refused_snapshots;
}

/* BIND standbys belong to BANK until attached. Unlike the completed
 * actor receipt below, the next role may be claimed on another thread. */
static void *
next_bind(void *data)
{
    wl_session_t *session = data;
    CHECK(wl_session_step(session) == EAGAIN);
    CHECK(!wl_evaluation_control_active_attempt_id(
            session->evaluation_control));
    return NULL;
}

static void *
foreign_step(void *data)
{
    wl_session_t *session = data;
    for (unsigned i = 0; i < 3; ++i) {
        uint64_t before = wl_evaluation_control_test_held_samples();
        uint64_t original = wl_evaluation_control_test_join_original_samples();
        CHECK(wl_session_step(session) == EBUSY);
        CHECK(before == wl_evaluation_control_test_held_samples());
        CHECK(original == wl_evaluation_control_test_join_original_samples());
    }
    return NULL;
}

/* The owner is between STEP turns. Reject a different actor without
 * sampling the live terminal action or consuming the parked reply. */
static bool
terminal_retry(wl_session_t *session)
{
    uint64_t before[16], after[16];
    wl_col_session_t *col = (wl_col_session_t *)session;
    CHECK(!wl_columnar_session_test_terminal_view(col, before));
    if (!before[6] || before[7] != WL_COLUMNAR_SESSION_FINANCE_CLOSE_FINISH ||
        !before[8] || !before[11]) return false;
    wl_thread_t peer;
    CHECK(!wl_thread_create(&peer, foreign_step, session));
    CHECK(!wl_thread_join(&peer));
    CHECK(!wl_columnar_session_test_terminal_view(col, after));
    CHECK(!memcmp(before, after, sizeof(before)));
    return true;
}
#endif

static void
evaluate(wl_session_t *session, bool snapshot, unsigned expected)
{
    output_t out = {0, 1};
    int rc;
#ifdef WL_K3_ACTOR_TRACE
    actors_start();
#endif
    unsigned turns = 0;
#ifdef WL_SESSION_TEST_HOOKS
    uint64_t first = wl_evaluation_control_test_join_original_samples();
    uint64_t retained = 0;
    bool resumed = false, rejected = false;
    bool parked = false, bind_stopped = false;
    if (!snapshot && session->source_c1_admission) {
        guard_ticket = 0;
        guard_phase = 1;
        wl_session_test_completed_event = stop_guard;
    }
#endif
    do {
        CHECK(++turns < 1000000);
#ifdef WL_SESSION_TEST_HOOKS
        bool arm = !snapshot && !parked && session->source_c1_admission
            && (!bind_stopped || retained);
        if (arm)
            wl_evaluation_control_test_source_observation_cancel_at =
                WL_EVALUATION_CONTROL_TEST_SOURCE_READY_PARKED_RELEASE;
        uint64_t before = wl_evaluation_control_test_join_original_samples();
#endif
        rc = snapshot ? wl_session_snapshot(session, tuple, &out)
            : wl_session_step(session);
#ifdef WL_SESSION_TEST_HOOKS
        uint64_t id = wl_evaluation_control_active_attempt_id(
            session->evaluation_control);
        uint64_t after = wl_evaluation_control_test_join_original_samples();
        if (arm && !wl_evaluation_control_test_source_observation_cancel_at) {
            wl_session_test_completed_pin_t pin;
            wl_evaluation_control_report_t original, bank;
            if (!retained && !bind_stopped) {
                CHECK(!id && rc == EAGAIN &&
                    !wl_session_test_completed_pin_view(session, &pin) &&
                    !pin.selected && !pin.active_operations &&
                    !wl_session_test_source_ready_context_rejections(session,
                    true));
                CHECK(wl_session_step(session) == EAGAIN &&
                    !wl_session_test_source_pending_reset_cancel(session, &bank)
                    && !bank.consumed &&
                    bank.result == WL_EVALUATION_CONTROL_CANCELLED);
                uint64_t prior[10], next[10];
                const wl_col_session_t *col = (const wl_col_session_t *)session;
                CHECK(!wl_columnar_session_test_metadata_bind_view(col, prior)
                    && prior[1] == 1 && !prior[3] && !prior[4]);
                wl_thread_t peer;
                CHECK(!wl_thread_create(&peer, next_bind, session));
                CHECK(!wl_thread_join(&peer));
                CHECK(!wl_session_test_source_ready_context_rejections(session,
                    true));
                CHECK(!wl_columnar_session_test_metadata_bind_view(col, next)
                    && next[1] == 2 && next[4] == prior[4] && !next[3]);
                /* The owner now consumes the peer's live standby. */
                CHECK(wl_session_step(session) == EAGAIN &&
                    !wl_columnar_session_test_metadata_bind_view(col, next)
                    && next[1] == 3 && next[4] == prior[4] && !next[3]);
                /* Drain, peer retry and owner resumption. */
                turns += 3;
                ++bind_retries;
                bind_stopped = true;
                continue;
            }
            CHECK(!id && rc == EAGAIN &&
                !wl_session_test_completed_pin_view(session, &pin) &&
                pin.selected && !pin.active_operations &&
                !wl_evaluation_control_report(session->evaluation_control,
                &original) &&
                original.attempt_id == pin.completed_attempt_id &&
                !wl_session_test_source_ready_context_rejections(session,
                true) &&
                wl_session_test_source_pending_reset_cancel(session,
                &bank) == EBUSY);
            wl_thread_t peer;
            CHECK(!wl_thread_create(&peer, foreign_step, session));
            CHECK(!wl_thread_join(&peer));
            CHECK(++turns < 1000000);
            CHECK(wl_session_step(session) == EAGAIN &&
                !wl_session_test_source_ready_context_rejections(session,
                false) &&
                !wl_session_test_source_pending_report(session, &bank) &&
                !bank.consumed &&
                bank.stop_reason == WL_EVALUATION_CONTROL_CANCELLED &&
                bank.result == WL_EVALUATION_CONTROL_CANCELLED);
            wl_evaluation_control_report_t after_stop;
            wl_session_test_completed_pin_t still;
            CHECK(!wl_session_test_completed_pin_view(session, &still) &&
                still.selected && !still.active_operations &&
                still.ticket == pin.ticket &&
                still.operation_identity == pin.operation_identity &&
                still.completed_attempt_id == pin.completed_attempt_id &&
                !wl_evaluation_control_report(session->evaluation_control,
                &after_stop) &&
                original.attempt_id == after_stop.attempt_id &&
                original.limit == after_stop.limit &&
                original.consumed == after_stop.consumed &&
                original.stop_reason == after_stop.stop_reason &&
                original.execution_status == after_stop.execution_status &&
                original.cleanup_status == after_stop.cleanup_status &&
                original.result == after_stop.result);
            CHECK(!wl_session_test_source_pending_reset_cancel(session, &bank));
            parked = true;
        }
        if (arm) wl_evaluation_control_test_source_observation_cancel_at = 0;
        if (!snapshot && !session->source_c1_admission &&
            ordinary_stop && ordinary_stopped < 2 && guard_ticket) {
            wl_session_test_completed_pin_t pin;
            wl_evaluation_control_report_t bank, original;
            CHECK(!id && rc == EAGAIN &&
                !wl_evaluation_control_test_source_observation_cancel_at &&
                !wl_session_test_completed_pin_view(session, &pin) &&
                pin.selected && pin.ticket == guard_ticket &&
                !pin.active_operations &&
                pin.completed_attempt_id == guard_original.attempt_id &&
                !wl_session_test_source_pending_reset_cancel(session, &bank));
            CHECK(bank.attempt_id && bank.limit == 768 &&
                bank.consumed == (ordinary_stop < 3 ? 0u : 10u) &&
                bank.stop_reason == WL_EVALUATION_CONTROL_CANCELLED &&
                bank.result == WL_EVALUATION_CONTROL_CANCELLED &&
                !bank.execution_status && !bank.cleanup_status);
            CHECK(!wl_evaluation_control_report(session->evaluation_control,
                &original) &&
                original.attempt_id == guard_original.attempt_id &&
                original.limit == guard_original.limit &&
                original.consumed == guard_original.consumed &&
                original.stop_reason == guard_original.stop_reason &&
                original.execution_status == guard_original.execution_status &&
                original.cleanup_status == guard_original.cleanup_status &&
                original.result == guard_original.result);
            if (++ordinary_stopped == 2) wl_session_test_cancel_delivery = true;
        }
        if (!snapshot && !session->source_c1_admission && ordinary_stop &&
            ordinary_stopped == 2 && !wl_session_test_cancel_delivery) {
            wl_session_test_completed_pin_t pin;
            wl_evaluation_control_report_t bank;
            CHECK(!id && rc == EAGAIN &&
                !wl_evaluation_control_test_source_observation_cancel_at &&
                !wl_session_test_completed_pin_view(session, &pin) &&
                pin.selected && pin.ticket == guard_ticket &&
                !pin.active_operations && !pin.financial_reentry &&
                !wl_session_test_source_pending_reset_cancel(session, &bank) &&
                bank.stop_reason == WL_EVALUATION_CONTROL_CANCELLED &&
                bank.result == WL_EVALUATION_CONTROL_CANCELLED);
            ++ordinary_stopped;
        }
        if (!snapshot && session->source_c1_admission && guard_ticket) {
            wl_evaluation_control_report_t bank, original;
            CHECK(!id &&
                !wl_evaluation_control_test_source_observation_cancel_at &&
                !wl_evaluation_control_report(session->evaluation_control,
                &original));
            CHECK(original.attempt_id == guard_original.attempt_id &&
                original.limit == guard_original.limit &&
                original.consumed == guard_original.consumed &&
                original.stop_reason == guard_original.stop_reason &&
                original.execution_status == guard_original.execution_status &&
                original.cleanup_status == guard_original.cleanup_status &&
                original.result == guard_original.result);
            if (guard_phase < 5) {
                wl_session_test_completed_pin_t pin;
                CHECK(rc == EAGAIN &&
                    !wl_session_test_completed_pin_view(session, &pin) &&
                    pin.selected && pin.ticket == guard_ticket &&
                    !pin.active_operations &&
                    pin.completed_attempt_id == original.attempt_id &&
                    !wl_session_test_source_pending_reset_cancel(session,
                    &bank));
            } else {
                CHECK(!rc &&
                    !wl_session_test_source_unstarted_reset_cancel(session,
                    &bank));
                wl_session_test_completed_event = NULL;
            }
            CHECK(bank.attempt_id && bank.limit == 768 &&
                bank.consumed == (guard_phase < 3 ? 0u : 10u) &&
                bank.result == WL_EVALUATION_CONTROL_CANCELLED &&
                bank.stop_reason == WL_EVALUATION_CONTROL_CANCELLED &&
                !bank.execution_status && !bank.cleanup_status);
            ++guard_phase;
        }
        if (!snapshot && !id && rc == EAGAIN && !rejected)
            rejected = terminal_retry(session);
        if (!snapshot && id && rc == EAGAIN) {
            if (id == retained && after > before) resumed = true;
            retained = id;
            /* A successor's ID cannot stand in for this live Original. */
            wl_evaluation_control_join_original_progress(
                session->evaluation_control, id + 1);
            CHECK(wl_evaluation_control_test_join_original_samples() == after);
        }
#endif
    } while (rc == EAGAIN);
#ifdef WL_SESSION_TEST_HOOKS
    uint64_t last = wl_evaluation_control_test_join_original_samples();
    if (retained) {
        CHECK(resumed && rejected && last > first);
        CHECK(parked == session->source_c1_admission);
        if (parked) CHECK(guard_phase == 6 && guard_ticket);
        /* A completed occurrence cannot be sampled on the way out. */
        wl_evaluation_control_join_original_progress(
            session->evaluation_control,
            retained);
        CHECK(wl_evaluation_control_test_join_original_samples() == last);
    }
#endif
#ifdef WL_K3_ACTOR_TRACE
    actors_end(snapshot ? "snapshot" : "step");
#endif
    CHECK(!rc && out.seen == (snapshot ? expected : 0));
    printf("%s %u %u\n", snapshot ? "snapshot" : "step", turns, out.seen);
}

static void
history(bool snapshot, bool batch)
{
    const char *text = batch ?
        ".decl a(p:pair/2 inline,k:int64,x:int64)\n"
        ".decl c(k:int64,y:int64,z:int64)\n"
        ".decl output(x:int64,y:int64,z:int64)\n"
        "output(x,y,z) :- a(pair(v,w),k,x), c(k,y,z), x<y.\n" :
        ".decl a(k:int64,x:int64)\n"
        ".decl b(k:int64,t:int64,y:int64)\n"
        ".decl c(t:int64,z:int64)\n"
        ".decl output(x:int64,y:int64,z:int64)\n"
        "output(x,y,z) :- a(k,x), b(k,t,y), c(t,z).\n";
    wirelog_error_t error;
    wirelog_program_t *program = wirelog_parse_string(text, &error);
    wl_plan_t *plan = NULL;
    CHECK(program && !wl_plan_from_program(program, &plan));
    wl_evaluation_control_t *control = NULL;
    CHECK(!wl_evaluation_control_create(0, &control));
    wl_session_options_t options;
    wl_session_options_init(&options);
    options.evaluation_control = control;
    wl_session_t *session = NULL;
#ifdef WL_SESSION_TEST_HOOKS
    for (int fail = 1; fail <= 2; ++fail) {
        wl_evaluation_control_test_finance_birth_fail = fail;
        CHECK(wl_session_create_with_options(wl_backend_columnar(), plan, 1,
            &options, &session) == ENOMEM && !session &&
            !wl_evaluation_control_test_finance_birth_fail);
    }
    /* A nested failed constructor must keep its own borrower during
     * rollback and restore the enclosing occurrence before returning. */
    wl_compute_backend_t backend = *wl_backend_columnar();
    backend.session_destroy = rollback_destroy;
    wl_evaluation_control_lexical_finance_birth_result_t outer = {0};
    CHECK(!wl_evaluation_control_lifecycle_exchange(&outer));
    lifecycle_cancel = lifecycle_reports = 0;
    rollback_identity = lifecycle_allocation = 0;
    wl_session_test_lifecycle_event = lifecycle_event;
    wl_session_test_fail_second_reserve = true;
    CHECK(wl_session_create_with_options(&backend, plan, 1, &options, &session)
        == ENOMEM && !session && !wl_session_test_fail_second_reserve &&
        lifecycle_reports == 1 && lifecycle_allocation == rollback_identity &&
        wl_evaluation_control_lifecycle_exchange(NULL) == &outer);
    for (unsigned phase = 1; phase <= 2; ++phase) {
        lifecycle_cancel = phase;
        lifecycle_allocation = lifecycle_reports = 0;
        wl_evaluation_control_report_t original;
        CHECK(wl_session_create_with_options(wl_backend_columnar(), plan, 1,
            &options, &session) == WL_EVALUATION_CONTROL_CANCELLED &&
            !session && lifecycle_reports == 1 &&
            !wl_evaluation_control_active_attempt_id(control) &&
            wl_evaluation_control_report(control, &original) == ENOENT);
    }
    lifecycle_cancel = lifecycle_reports = 0;
    lifecycle_allocation = 0;
#endif
#ifdef WL_K3_ACTOR_TRACE
    actors_start();
#endif
    CHECK(!wl_session_create_with_options(wl_backend_columnar(), plan, 1,
        &options, &session));
#ifdef WL_K3_ACTOR_TRACE
    actors_end("create");
#endif
    CHECK(session->source_ordinary_join_candidate);
#ifdef WL_SESSION_TEST_HOOKS
    CHECK(lifecycle_reports == 1 && lifecycle_last.attempt_id == 1);
    wl_session_test_lifecycle_event = NULL;
#endif
    output_t events = {0, 1};
    if (!snapshot) wl_session_set_delta_cb(session, delta, &events);
    const int64_t a[] = {1, 10, 2, 20};
    const int64_t b[] = {1, 7, 100, 2, 8, 200};
    const int64_t c[] = {7, 1000, 8, 2000};
    const int64_t left[] = {100, 200, 1, 10, 100, 200, 2, 20};
    const int64_t right[] = {1, 100, 1000, 2, 200, 2000};
    const int64_t *rows = batch ? right : c;
    uint32_t width = batch ? 3 : 2;
    if (batch) CHECK(!wl_session_insert(session, "a", left, 2, 4));
    else {
        CHECK(!wl_session_insert(session, "a", a, 2, 2));
        CHECK(!wl_session_insert(session, "b", b, 2, 3));
    }
    CHECK(!wl_session_insert(session, "c", rows, 2, width));
#ifdef WL_SESSION_TEST_HOOKS
    wl_evaluation_control_t *inner = NULL;
    output_t inner_events = {0, 1};
    if (batch && !snapshot) {
        CHECK(!wl_evaluation_control_create(0, &inner));
        options.evaluation_control = inner;
        CHECK(!wl_session_create_with_options(wl_backend_columnar(), plan, 1,
            &options, &nested));
        CHECK(!wl_session_set_delta_cb(nested, delta, &inner_events));
        CHECK(!wl_session_insert(nested, "a", left, 2, 4));
        CHECK(!wl_session_insert(nested, "c", right, 2, 3));
    }
    refused_snapshots = 0;
    if (!batch && !snapshot) wl_session_test_completed_event = reject_snapshot;
#endif
    for (unsigned pass = 0; pass < 3; ++pass) {
        if (pass == 1) CHECK(!wl_session_remove(session, "c", rows, 1, width));
        if (pass == 2) CHECK(!wl_session_insert(session, "c", rows, 1, width));
        events = (output_t){0, pass == 1 ? -1 : 1};
        unsigned expected = pass == 1 ? 2u : 3u;
#ifdef WL_SESSION_TEST_HOOKS
        uint64_t cuts = wl_evaluation_control_test_join_original_samples();
        if (!batch && !snapshot) {
            ordinary_stop = pass + 1;
            ordinary_stopped = 0;
            wl_session_test_capture_cancel_at = ordinary_stop;
            guard_ticket = 0;
            /* Refuse fresh STEP admission before and after the guard
             * debit. Neither a new Original nor a callback is permitted. */
            for (unsigned phase = 1; phase <= 3; ++phase) {
                wl_evaluation_control_report_t bank, before, after;
                int prior = pass ? 0 : ENOENT;
                CHECK(wl_evaluation_control_report(control, &before) == prior);
                wl_evaluation_control_test_source_observation_cancel_at = phase;
                CHECK(wl_session_step(session) ==
                    WL_EVALUATION_CONTROL_CANCELLED);
                CHECK(!wl_evaluation_control_test_source_observation_cancel_at
                    && !events.seen &&
                    !wl_evaluation_control_active_attempt_id(control) &&
                    wl_evaluation_control_report(control, &after) == prior &&
                    (!pass || (before.attempt_id == after.attempt_id &&
                    before.limit == after.limit &&
                    before.consumed == after.consumed &&
                    before.stop_reason == after.stop_reason &&
                    before.execution_status == after.execution_status &&
                    before.cleanup_status == after.cleanup_status &&
                    before.result == after.result)));
                CHECK(!wl_session_test_source_unstarted_reset_cancel(session,
                    &bank) && bank.attempt_id && bank.limit == 768
                    && bank.consumed == (phase < 3 ? 0u : 10u)
                    && bank.stop_reason == WL_EVALUATION_CONTROL_CANCELLED
                    && bank.result == WL_EVALUATION_CONTROL_CANCELLED
                    && !bank.execution_status && !bank.cleanup_status);
            }
        }
        if (snapshot) {
            /* Fresh, removed and restored inputs. Refuse both sides of
             * the fixed debit and the last preflight observation. */
            const unsigned phases[] = {1, 2, 3, 5};
            for (unsigned i = 0; i < sizeof(phases) / sizeof(phases[0]); ++i) {
                output_t denied = {0, 1};
                wl_evaluation_control_report_t bank, before = {0}, after = {0};
                int prior = pass ? 0 : ENOENT;
                CHECK(wl_evaluation_control_report(control, &before) == prior);
                unsigned *cancel = batch && phases[i] < 5 ?
                    &wl_evaluation_control_test_source_metadata_cancel_at :
                    &wl_evaluation_control_test_source_observation_cancel_at;
                *cancel = phases[i];
                CHECK(wl_session_snapshot(session, tuple, &denied) ==
                    WL_EVALUATION_CONTROL_CANCELLED);
                CHECK(
                    !*cancel &&
                    !denied.seen && !events.seen &&
                    !wl_evaluation_control_active_attempt_id(control) &&
                    wl_evaluation_control_report(control, &after) == prior &&
                    before.attempt_id == after.attempt_id &&
                    before.limit == after.limit &&
                    before.stop_reason == after.stop_reason &&
                    before.execution_status == after.execution_status &&
                    before.cleanup_status == after.cleanup_status &&
                    before.result == after.result &&
                    before.consumed == after.consumed &&
                    !wl_session_test_source_unstarted_reset_cancel(session,
                    &bank) &&
                    bank.attempt_id && bank.limit == 768 &&
                    bank.consumed == (phases[i] < 3 ? 0u : 10u) &&
                    bank.stop_reason == WL_EVALUATION_CONTROL_CANCELLED &&
                    bank.result == WL_EVALUATION_CONTROL_CANCELLED &&
                    !bank.execution_status && !bank.cleanup_status);
            }
        }
#endif
        evaluate(session, snapshot, expected);
#ifdef WL_SESSION_TEST_HOOKS
        CHECK(wl_evaluation_control_test_join_original_samples() > cuts);
        if (!batch && !snapshot) {
            CHECK(ordinary_stopped == 3 && guard_ticket);
            ordinary_stop = 0;
        }
#endif
        if (!snapshot) CHECK(events.seen == (pass ? 1u : 3u));
        wl_evaluation_control_report_t report;
        CHECK(!wl_evaluation_control_report(control, &report) &&
            report.attempt_id && !report.result && report.consumed &&
            !wl_evaluation_control_active_attempt_id(control));
        events.seen = 0;
#ifdef WL_SESSION_TEST_HOOKS
        cuts = wl_evaluation_control_test_join_original_samples();
        unsigned repeats = wl_session_test_completed_repeat_count();
#endif
        evaluate(session, false, expected);
#ifdef WL_SESSION_TEST_HOOKS
        /* Only the batch Snapshot successor binds its zero-work Original.
         * Count the extra read after child FINISH on that same occurrence. */
        CHECK(wl_evaluation_control_test_join_original_samples() - cuts ==
            (batch && snapshot ? 28u : 0u));
        if (!batch && !snapshot) {
            CHECK(wl_session_test_completed_repeat_count() == repeats + 1);
            CHECK(!wl_session_step(session) &&
                !wl_session_budget_denied(session));
            CHECK(wl_session_test_completed_repeat_count() == repeats + 2);
            if (pass == 2) {
                /* Even reinstalling the same callback invalidates reuse. */
                CHECK(!wl_session_set_delta_cb(session, delta, &events));
                CHECK(!wl_session_step(session) && !events.seen);
                CHECK(wl_session_test_completed_repeat_count() == repeats + 2);
            }
        } else CHECK(wl_session_test_completed_repeat_count() == repeats);
#endif
        wl_evaluation_control_report_t clean;
        CHECK(!wl_evaluation_control_report(control, &clean) &&
            !wl_evaluation_control_active_attempt_id(control) &&
            clean.attempt_id == report.attempt_id + (snapshot ? 1u : 0u) &&
            clean.consumed == (snapshot ? 0u : report.consumed) &&
            clean.limit == report.limit && !clean.stop_reason &&
            !clean.result && !clean.execution_status && !clean.cleanup_status);
#ifdef WL_SESSION_TEST_HOOKS
        /* Leave the first repeat eligible until the input removal. */
        if (!batch && !snapshot && !pass) {
            CHECK(!events.seen);
            continue;
        }
#endif
#ifdef WL_SESSION_TEST_HOOKS
        if (!batch && !snapshot && pass == 2) {
            for (int fault = 0; fault < 3; ++fault) {
                output_t denied = {0, 1};
                if (fault < 2)
                    wl_columnar_session_test_snapshot_allocation = fault;
                else wl_evaluation_control_request_cancel(control);
                int status = fault < 2 ? ENOMEM :
                    WL_EVALUATION_CONTROL_CANCELLED;
                CHECK(wl_session_snapshot(session, tuple, &denied) == status);
                wl_columnar_session_test_snapshot_allocation = -1;
                CHECK(!denied.seen && !events.seen &&
                    !wl_evaluation_control_active_attempt_id(control) &&
                    !wl_evaluation_control_report(control, &clean) &&
                    clean.result == status && !clean.cleanup_status);
                CHECK(!wl_evaluation_control_reset(control));
                CHECK(!wl_session_step(session));
            }
        }
#endif
        evaluate(session, true, expected);
#ifdef WL_SESSION_TEST_HOOKS
        if (!batch && !snapshot && pass == 1) {
            CHECK(!wl_session_step(session));
            CHECK(wl_session_test_completed_repeat_count() == repeats + 2);
        }
#endif
        CHECK(!events.seen);
    }
#ifdef WL_SESSION_TEST_HOOKS
    if (inner) {
        CHECK(bind_retries == 1 && nested_ran && inner_events.seen == 3 &&
            !wl_session_try_destroy(&nested) && !nested);
        wl_evaluation_control_release(inner);
    }
    if (!batch && !snapshot) CHECK(refused_snapshots == 3);
    wl_session_test_completed_event = NULL;
    /* Refuse both sides of the guard debit and its final settlement.
     * The last case has already drained the backend. Repeated CLOSE
     * must retire it once, retaining the caller's slot until commit. */
    const unsigned stops[] = {1, 2, 3, 5};
    wl_session_t *saved = session;
    for (unsigned i = 0; i < sizeof(stops) / sizeof(stops[0]); ++i) {
        wl_evaluation_control_report_t bank;
        wl_evaluation_control_test_source_observation_cancel_at = stops[i];
        CHECK(wl_session_try_destroy(&session) == EAGAIN && session == saved
            && !wl_evaluation_control_test_source_observation_cancel_at
            && wl_session_step(session) == EBUSY
            && !wl_evaluation_control_active_attempt_id(control)
            && !wl_session_test_source_close_guard_reset(session, &bank)
            && bank.attempt_id && bank.limit == 768
            && bank.consumed == (stops[i] < 3 ? 0u : 10u)
            && bank.result == WL_EVALUATION_CONTROL_CANCELLED
            && bank.stop_reason == WL_EVALUATION_CONTROL_CANCELLED
            && !bank.execution_status && !bank.cleanup_status);
    }
    /* A denied CURRENT retains the Snapshot attachment. A denied
     * CLOSE follows its release. Both keep the caller's session slot. */
    for (unsigned phase = 1; phase <= 2; ++phase) {
        wl_evaluation_control_report_t bank;
        wl_columnar_session_test_funding_stop = phase;
        CHECK(wl_session_try_destroy(&session) == EAGAIN && session == saved &&
            !wl_columnar_session_test_funding_stop &&
            (!!((const wl_col_session_t *)session)->snapshot_source_funding ==
            (phase == 1)) &&
            wl_session_step(session) == EBUSY &&
            !wl_session_test_source_parked_close_reset_cancel(session, &bank) &&
            bank.consumed == (phase == 1 ? 208u : 432u) &&
            bank.stop_reason == WL_EVALUATION_CONTROL_CANCELLED &&
            bank.result == WL_EVALUATION_CONTROL_CANCELLED &&
            !bank.execution_status && !bank.cleanup_status);
    }
    /* All retries below occur after BANK retirement. The same private
     * slot survives both payment refusals and two failed owner transfers. */
    wl_session_test_lifecycle_event = lifecycle_event;
    for (unsigned phase = 1; phase <= 2; ++phase) {
        lifecycle_cancel = phase;
        CHECK(wl_session_try_destroy(&session) == EAGAIN && session == saved &&
            lifecycle_reports == phase + 1 &&
            wl_session_step(session) == EBUSY);
    }
    lifecycle_cancel = 0;
    wl_session_test_before_destroy_seal = race_transfer;
    for (unsigned retry = 0; retry < 2; ++retry) {
        CHECK(wl_session_try_destroy(&session) == EBUSY && session == saved &&
            lifecycle_reports == 4 + retry &&
            !wl_evaluation_control_finish(control, session->operation_admission,
            0, 0));
    }
    wl_session_test_before_destroy_seal = NULL;
    lifecycle_cancel = 3;
#endif
#ifdef WL_K3_ACTOR_TRACE
    actors_start();
#endif
    CHECK(!wl_session_try_destroy(&session) && !session);
#ifdef WL_K3_ACTOR_TRACE
    actors_end("close");
#endif
#ifdef WL_SESSION_TEST_HOOKS
    CHECK(lifecycle_reports == 6 &&
        lifecycle_last.result == WL_EVALUATION_CONTROL_CANCELLED);
    lifecycle_reports = lifecycle_allocation = 0;
    wl_session_test_lifecycle_event = exhaust_lifecycle;
    options.evaluation_control = control;
    CHECK(!wl_session_create_with_options(wl_backend_columnar(), plan, 1,
        &options, &session) && session && lifecycle_reports == 1);
    saved = session;
    for (unsigned cycle = 0; cycle < 2; ++cycle) {
        if (cycle) CHECK(wl_session_try_destroy(&session) == EAGAIN &&
                session == saved && lifecycle_reports == 3);
        CHECK(wl_session_try_destroy(&session) == EAGAIN && session == saved &&
            lifecycle_reports == 2 + 2 * cycle);
        wl_evaluation_control_test_finance_birth_claim =
            claim_lifecycle_identity;
        CHECK(wl_session_try_destroy(&session) == EAGAIN && session == saved &&
            !wl_evaluation_control_test_finance_birth_claim &&
            lifecycle_reports == 2 + 2 * cycle);
        for (unsigned fail = 1; fail <= 2; ++fail) {
            wl_evaluation_control_test_finance_birth_fail = fail;
            CHECK(wl_session_try_destroy(&session) == ENOMEM &&
                session == saved &&
                !wl_evaluation_control_test_finance_birth_fail &&
                !wl_evaluation_control_active_attempt_id(control) &&
                lifecycle_reports == 2 + 2 * cycle &&
                wl_session_step(session) == EBUSY);
        }
    }
    CHECK(!wl_session_try_destroy(&session) && !session &&
        lifecycle_reports == 5);
    wl_session_test_lifecycle_event = NULL;
#endif
    wl_evaluation_control_release(control);
    wl_plan_free(plan);
    wirelog_program_free(program);
}

int
main(int argc, char **argv)
{
    bool batch = argc == 2 && !strcmp(argv[1], "--batch");
    CHECK(batch || argc == 1);
    history(false, batch);
    history(true, batch);
    return 0;
}
