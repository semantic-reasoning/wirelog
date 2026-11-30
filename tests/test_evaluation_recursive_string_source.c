/* Actual issued STEP metadata for ordinary unary STRING recursive projections. */
#include "wirelog/columnar/internal.h"
#include "wirelog/exec_plan_gen.h"
#include "wirelog/session.h"
#include "wirelog/session_facts.h"
#include "wirelog/session_options.h"
#include "wirelog/wirelog.h"
#include "controlled_step_observation.h"

#include <errno.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#define CHECK(e) do { if (!(e)) { fprintf(stderr, "%s:%d: %s\n", __FILE__, \
                                      __LINE__, #e); abort(); } } while (0)

static const char *const programs[] = {
    ".decl input(x:string)\n.decl out(x:string)\n"
    "input(\"z\").\ninput(\"a\").\nout(x):-input(x).\nout(x):-out(x).\n",
    ".decl input(x:string)\n.decl a(x:string)\n.decl b(x:string)\n"
    "input(\"z\").\ninput(\"a\").\na(x):-input(x).\na(x):-b(x).\nb(x):-a(x).\n"
};

typedef struct {
    unsigned rows[2];
    unsigned heads;
} events_t;

static const char *
head_name(unsigned heads, unsigned i)
{
    return heads == 1 ? "out" : i ? "b" : "a";
}

static void
event(const char *name, const int64_t *row, uint32_t width, int32_t sign,
    void *argument)
{
    events_t *events = argument;
    CHECK(width == 1 && sign == 1 && row[0] >= 0 && row[0] <= 2);
    unsigned bit = 1u << (unsigned)row[0];
    for (unsigned i = 0; i < events->heads; i++)
        if (!strcmp(name, head_name(events->heads, i))) {
            CHECK(!(events->rows[i] & bit));
            events->rows[i] |= bit;
            return;
        }
    CHECK(false);
}

typedef enum { BANK_HEALTHY, BANK_BEFORE_CONSUME,
               BANK_AFTER_CONSUME, BANK_BEFORE_FINISH,
               BANK_AFTER_GROUP0, BANK_AFTER_BINDING,
               BANK_AFTER_TUPLE_ROUTE, BANK_AFTER_TUPLE_ORIGIN,
               BANK_AFTER_TUPLE_SELECT, BANK_AFTER_TUPLE_VALIDATE,
               BANK_AFTER_ACTION_SELECT, BANK_AFTER_RESULT_AUTH,
               BANK_AFTER_RESULT_PREPARE, BANK_AFTER_CLAIM_BIND,
               BANK_AFTER_CLAIM_ACTOR, BANK_AFTER_CLAIM_OFFER_CHECK,
               BANK_AFTER_CLAIM_OFFER, BANK_BEFORE_OPEN,
               BANK_AFTER_REPORT_FIELDS, BANK_TAKE_BEFORE_CHARGE,
               BANK_TAKE_AFTER_CHARGE, BANK_TAKE_BEFORE_PROOF,
               BANK_TAKE_AFTER_PROOF, BANK_TAKE_DURING_DISPATCH,
               BANK_TAKE_IN_PROOF, BANK_TAKE_IN_TERMINAL_ORIGIN,
               BANK_TAKE_AFTER_ACK, BANK_AFTER_PRESENTATION,
               BANK_TAKE_BEFORE_BACKEND,
               BANK_AFTER_ISSUED_HANDOFF, BANK_READY_PARKED_OPEN,
               BANK_READY_PARKED_RELEASE, BANK_TAKE_BACKEND_ENTRY,
               BANK_TAKE_BACKEND_OWNER,
               BANK_TAKE_BACKEND_COMPLETED, BANK_TAKE_VALIDATION_ENVELOPE,
               BANK_TAKE_VALIDATION_STATE,
               BANK_TAKE_VALIDATION_ORIGIN,
               BANK_TAKE_BACKEND_BODY, BANK_TAKE_DISPOSE_FRONTIER,
               BANK_TAKE_DISPOSE_BOOTSTRAP,
               BANK_TAKE_DISPOSE_TERMINAL,
               BANK_TAKE_FINANCIER_ENTRY, BANK_AFTER_TAKE_APPLY,
               BANK_AFTER_TAKE_FINANCIER, BANK_AFTER_TAKE_TERMINAL,
               BANK_AFTER_TAKE_BACKEND, BANK_AFTER_TAKE_DEFER_ENTRY,
               BANK_AFTER_TAKE_DEFER_SLOTS, BANK_AFTER_TAKE_CORE_CAPTURE,
               BANK_AFTER_TAKE_CORE_RETURN, BANK_AFTER_TAKE_CORE_ENDPOINT,
               BANK_AFTER_TAKE_CORE_RECAPTURE, BANK_AFTER_TAKE_CORE_RELEASE,
               BANK_AFTER_REPORT_CORE_RELEASE,
               BANK_AFTER_TAKE_CORE_BACKEND_PROOF,
               BANK_AFTER_TAKE_CORE_SCOPE_PROOF,
               BANK_AFTER_TAKE_CORE_VALIDATION, BANK_AFTER_TAKE_ENDPOINT_PROOF,
               BANK_AFTER_TAKE_CORE_VALUE, BANK_AFTER_TAKE_CORE_COMPARE,
               BANK_AFTER_TAKE_COMPARE_FIRST, BANK_AFTER_TAKE_COMPARE_SECOND,
               BANK_AFTER_TAKE_CORE_PENDING,
               BANK_AFTER_TAKE_CORE_PIN, BANK_AFTER_TAKE_NEXT_OFFER,
               BANK_AFTER_TAKE_NEXT_OFFER_HEADER,
               BANK_AFTER_TAKE_NEXT_OFFER_ACTOR,
               BANK_ISSUE_PARKED_OPEN,
               BANK_ISSUE_PARKED_RELEASE,
               BANK_LIVE_MAIN_FINISH_RETURN, BANK_LIVE_MAIN_PARKED_OPEN,
               BANK_LIVE_MAIN_PARKED_RELEASE,
               BANK_LIVE_MAIN_REPORT_RETURN } bank_stop_t;

static bool
stops_in_claim(bank_stop_t stop)
{
    return stop >= BANK_AFTER_CLAIM_BIND && stop <= BANK_AFTER_CLAIM_OFFER;
}

static bool
stops_after_close(bank_stop_t stop)
{
    return stop == BANK_BEFORE_FINISH || stop == BANK_AFTER_REPORT_FIELDS
           || stop == BANK_AFTER_PRESENTATION
           || stop == BANK_AFTER_ISSUED_HANDOFF
           || (stop >= BANK_AFTER_RESULT_AUTH
           && stop <= BANK_AFTER_RESULT_PREPARE);
}

static bool
stops_before_completed_take(bank_stop_t stop)
{
    return stop >= BANK_TAKE_BACKEND_ENTRY &&
           stop <= BANK_TAKE_FINANCIER_ENTRY;
}

static bool
stops_after_delivery(bank_stop_t stop)
{
    return stop >= BANK_AFTER_TAKE_APPLY &&
           stop <= BANK_AFTER_TAKE_NEXT_OFFER_ACTOR;
}

static bool
stops_in_parked_issue(bank_stop_t stop)
{
    return stop == BANK_ISSUE_PARKED_OPEN || stop == BANK_ISSUE_PARKED_RELEASE;
}

static bool
stops_in_take(bank_stop_t stop)
{
    return (stop >= BANK_TAKE_BEFORE_CHARGE && stop <= BANK_TAKE_AFTER_ACK)
           || stop == BANK_TAKE_BEFORE_BACKEND ||
           stops_before_completed_take(stop) || stops_after_delivery(stop);
}

typedef enum {
    NATIVE_CYCLE_NONE,
    NATIVE_CYCLE_FINISH_ISSUE,
    NATIVE_CYCLE_FINISH_TAKE,
    NATIVE_CYCLE_REPORT_ISSUE,
    NATIVE_CYCLE_REPORT_TAKE,
    NATIVE_CYCLE_COMPLETE,
} native_cycle_t;

typedef struct {
    wl_session_t *session;
    wl_evaluation_control_t *original;
    uint64_t operation, main_id, main_identity, main_consumed;
    uint64_t source_work;
    unsigned role_count[WL_SESSION_SOURCE_METADATA_ROLE_COUNT];
    unsigned phase_count[8];
    unsigned begun, advanced, reports, called, called_before_open;
    unsigned main_tuple_finishes, main_tuple_reports;
    uint64_t terminal_id, terminal_identity;
    unsigned terminal_actions, terminal_reports, reserve_reports;
    bank_stop_t stop;
    bool armed, refused, reset, foreign_checked, foreign_ready_checked;
    bool parked_issue_checked;
    const wl_session_source_metadata_recipe_t *parked_issue;
    unsigned consume_actions;
    unsigned live_finish_cancel_at;
    bool live_finish_checked;
    bool live_report_stop, live_report_checked;
    bool live_report_next_pending, live_report_next_native;
    uint64_t live_report_original_id;
    uint64_t live_report_funding_id, live_report_funding_identity;
    unsigned main_rebegin_checked;
    unsigned main_rebegin_observed;
    bool main_rebegin_final_checked;
    unsigned handoff_preconsume_checked;
    unsigned completed_rebegin_checked;
    unsigned completed_rebegin_native;
    native_cycle_t native_cycle;
    unsigned native_cycles, native_entries;
    uint64_t cycle_native_work;
    uint64_t cycle_original_id, cycle_original_work;
    uint64_t cancelled_work;
    wl_evaluation_control_report_t cancelled_bank, committed_original;
} trace_t;

static trace_t *current;
static unsigned ack_cancel_at;
static bool ack_cancel_checked;

extern void (*wl_columnar_session_test_source_host_retirement)(
    const wl_col_session_t *, wl_columnar_eval_serial_framed_host_action_t,
    const wl_session_source_finance_t *, int, int);
extern void (*wl_evaluation_control_test_status_close_paid)(
    wl_evaluation_control_t *, uint64_t, uint64_t);
extern void (*wl_session_test_source_status_birth)(wl_session_t *, uint64_t);
extern void (*wl_session_test_source_status_transport)(const wl_session_t *,
    uint64_t, wl_session_source_status_cut_t);
static wl_evaluation_control_t *closing_status;
static uint64_t closing_status_id;
static uint64_t status_original_id;
static uint64_t status_original_work;
static bool status_cancelled;
static bool stop_status_original;
static bool stop_status_receipt;
static bool stop_status_ack;
static bool stop_status_birth;
static wl_session_source_status_cut_t stop_status_transport;
static bool stop_main_classifier;

static void
cancel_status_transport(const wl_session_t *session, uint64_t id,
    wl_session_source_status_cut_t cut)
{
    if (status_cancelled || cut != stop_status_transport) return;
    CHECK(current && current->session == session && id
        && wl_evaluation_control_active_attempt_id(current->original) == id
        && !wl_evaluation_control_test_active_consumed(current->original, id,
        &status_original_work));
    status_original_id = id;
    status_cancelled = true;
    wl_evaluation_control_request_cancel(current->original);
}

static void
cancel_status_birth(wl_session_t *session, uint64_t id)
{
    if (status_cancelled) return;
    CHECK(current && current->session == session && id
        && wl_evaluation_control_active_attempt_id(current->original) == id
        && !wl_evaluation_control_test_active_consumed(current->original, id,
        &status_original_work));
    wl_col_session_t *columnar = (wl_col_session_t *)session;
    wl_columnar_eval_serial_framed_attempt_t *context = NULL;
    CHECK(columnar->cleanup_active
        && !wl_columnar_eval_stack_framed_context(columnar->cleanup_active,
        columnar, &context)
        && context->unary_native_cleanup &&
        context->control == current->original
        && context->attempt_id == id);
    status_original_id = id;
    status_cancelled = true;
    wl_evaluation_control_request_cancel(current->original);
}

static void
cancel_paid_status(wl_evaluation_control_t *control, uint64_t id,
    uint64_t consumed)
{
    if (control != closing_status) return;
    CHECK(id == closing_status_id && consumed == 272);
    closing_status = NULL;
    wl_evaluation_control_request_cancel(control);
}

static void
cancel_status_retirement(const wl_col_session_t *sess,
    wl_columnar_eval_serial_framed_host_action_t action,
    const wl_session_source_finance_t *source, int protocol, int closed)
{
    if (status_cancelled) return;
    if (stop_status_receipt) {
        if (action != WL_COLUMNAR_EVAL_SERIAL_FRAMED_ADVANCE
            || sess->cleanup_active) return;
    } else if (stop_status_ack) {
        if (action != WL_COLUMNAR_EVAL_SERIAL_FRAMED_RECEIPT_ACK) return;
    } else if (action != WL_COLUMNAR_EVAL_SERIAL_FRAMED_STATUS) return;
    CHECK(current && current->session == (const wl_session_t *)sess
        && !protocol);
    if (source) {
        CHECK(!status_original_id && source->charged == 96
            && source->control != current->original && source->id
            && wl_evaluation_control_active_attempt_id(source->control)
            == source->id);
        status_original_id =
            wl_evaluation_control_active_attempt_id(current->original);
        CHECK(status_original_id);
        if (!stop_status_original) {
            closing_status = source->control;
            closing_status_id = source->id;
        }
    } else {
        CHECK(!closing_status && closed == (stop_status_original
            ? 0 : WL_EVALUATION_CONTROL_CANCELLED) && status_original_id
            && wl_evaluation_control_active_attempt_id(current->original)
            == status_original_id
            && !wl_evaluation_control_test_active_consumed(current->original,
            status_original_id, &status_original_work));
        if (stop_status_original)
            wl_evaluation_control_request_cancel(current->original);
        status_cancelled = true;
    }
}

static void
before_issued_open(wl_session_t *session,
    wl_session_source_metadata_role_t role,
    unsigned phase, bool published)
{
    trace_t *trace = current;
    CHECK(trace && trace->session == session && published);
    if (trace->stop != BANK_BEFORE_OPEN || trace->armed
        || role != WL_SESSION_SOURCE_METADATA_MAIN
        || phase != WL_COLUMNAR_SESSION_FINANCE_CLOSE_CONSUME) return;
    CHECK(!wl_evaluation_control_test_source_metadata_cancel_at
        && !wl_evaluation_control_active_attempt_id(trace->original)
        && !wl_evaluation_control_report(trace->original,
        &trace->committed_original)
        && trace->committed_original.attempt_id
        && !trace->committed_original.result);
    trace->called_before_open = trace->called;
    wl_evaluation_control_test_source_metadata_cancel_at = 1;
    trace->armed = true;
}

static void
claim_bound(wl_session_t *session, wl_session_source_metadata_role_t role,
    unsigned phase)
{
    trace_t *trace = current;
    CHECK(trace && trace->session == session);
    if (stops_in_claim(trace->stop) && !trace->armed
        && role == WL_SESSION_SOURCE_METADATA_MAIN
        && phase == WL_COLUMNAR_SESSION_FINANCE_CLOSE_CONSUME)
        wl_evaluation_control_test_source_metadata_cancel_at =
            WL_EVALUATION_CONTROL_TEST_SOURCE_AFTER_ISSUED_CLAIM_BIND
            + (unsigned)trace->stop - BANK_AFTER_CLAIM_BIND;
}

static void
issued(wl_session_t *session, wl_session_test_issued_metadata_t state)
{
    trace_t *trace = current;
    CHECK(trace && session == trace->session && !session->source_c1_admission
        && state.role == WL_SESSION_SOURCE_METADATA_MAIN
        && state.operation_identity && state.before_phase < 8
        && !state.preparation_protocol && !state.action_result);
    unsigned groups = 3;
    if (state.financial_result && (trace->stop == BANK_AFTER_BINDING
        || stops_in_claim(trace->stop)))
        groups = 0;
    if (state.financial_result && (trace->stop == BANK_AFTER_GROUP0
        || (trace->stop >= BANK_AFTER_TUPLE_ROUTE
        && trace->stop <= BANK_AFTER_TUPLE_VALIDATE)))
        groups = 1;
    if (state.financial_result && trace->stop == BANK_AFTER_ACTION_SELECT)
        groups = 2;
    CHECK(state.groups_completed == groups
        && state.semantic_valid == (groups == 3));
    if (state.main_tuple_prepared) {
        CHECK(state.action_called
            && (state.before_phase == WL_COLUMNAR_SESSION_FINANCE_CLOSE_FINISH
            || state.before_phase == WL_COLUMNAR_SESSION_FINANCE_CLOSE_REPORT));
        trace->main_tuple_finishes +=
            state.before_phase == WL_COLUMNAR_SESSION_FINANCE_CLOSE_FINISH;
        trace->main_tuple_reports +=
            state.before_phase == WL_COLUMNAR_SESSION_FINANCE_CLOSE_REPORT;
    }
    if (state.main_tuple_prepared && !state.financial_result
        && trace->native_cycle == NATIVE_CYCLE_FINISH_ISSUE
        && state.before_phase == WL_COLUMNAR_SESSION_FINANCE_CLOSE_FINISH)
        trace->native_cycle = NATIVE_CYCLE_FINISH_TAKE;
    else if (state.main_tuple_prepared && !state.financial_result
        && trace->native_cycle == NATIVE_CYCLE_REPORT_ISSUE
        && state.before_phase == WL_COLUMNAR_SESSION_FINANCE_CLOSE_REPORT)
        trace->native_cycle = NATIVE_CYCLE_REPORT_TAKE;
    else trace->native_cycle = NATIVE_CYCLE_NONE;
    if (!trace->operation) trace->operation = state.operation_identity;
    CHECK(trace->operation == state.operation_identity);
    /* An issued BANK phase genuinely rearms its private lane as id 1. The
     * synchronous settled-recipe callback identifies this occurrence. */
    wl_evaluation_control_report_t bank;
    CHECK(!wl_session_test_source_early_report(session, &bank)
        && bank.attempt_id == 1 &&
        bank.limit == 3 * WL_EVALUATION_CONTROL_QUANTUM
        && bank.result == state.financial_result
        && !bank.execution_status && !bank.cleanup_status);
    bool consume = state.before_phase ==
        WL_COLUMNAR_SESSION_FINANCE_CLOSE_CONSUME;
    if (consume) {
        wl_session_t *slot = session;
        CHECK(wl_session_try_destroy(&slot) == EBUSY && slot == session);
    }
    if (state.financial_result) {
        CHECK(trace->armed && !trace->refused && consume
            && state.financial_result == WL_EVALUATION_CONTROL_CANCELLED
            && bank.stop_reason == WL_EVALUATION_CONTROL_CANCELLED);
        bool applied = trace->stop == BANK_AFTER_CONSUME
            || stops_after_close(trace->stop);
        uint64_t expected_work = stops_after_close(trace->stop) ? 29u
            : applied ? 23u : stops_in_claim(trace->stop) ? 0u : 10u;
        CHECK(state.action_called == applied &&
            bank.consumed == expected_work);
        trace->refused = true;
        trace->cancelled_bank = bank;
        trace->cancelled_work = bank.consumed;
    } else CHECK(state.action_called && bank.consumed == 29 &&
            !bank.stop_reason);
    if (consume) {
        CHECK(state.after_phase == (state.action_called
            ? WL_COLUMNAR_SESSION_FINANCE_CLOSE_OBSERVED
            : WL_COLUMNAR_SESSION_FINANCE_CLOSE_CONSUME));
        trace->consume_actions += state.action_called;
    }
    trace->source_work += bank.consumed;
    trace->role_count[state.role]++;
    trace->phase_count[state.before_phase]++;
    trace->called++;
}

static void
main_begin(wl_col_session_t *session, wl_evaluation_control_t *funding,
    uint64_t id, unsigned recipient, unsigned action, bool rebegun)
{
    (void)recipient;
    (void)action;
    trace_t *trace = current;
    uint64_t consumed = UINT64_MAX;
    CHECK(trace && (wl_session_t *)session == trace->session
        && funding != trace->original && id && rebegun && !trace->main_id
        && !wl_evaluation_control_test_active_consumed(funding, id,
        &consumed) && !consumed);
    trace->main_identity = wl_evaluation_control_identity(funding);
    CHECK(trace->main_identity
        && trace->main_identity !=
        wl_evaluation_control_identity(trace->original));
    trace->main_id = id;
    trace->begun++;
}

static void
main_rebegin_observed(wl_col_session_t *session, unsigned role)
{
    CHECK(current && (wl_session_t *)session == current->session
        && (role == 2 || role == 3) && current->main_id);
    current->main_rebegin_observed |= 1u << role;
}

static void
main_advance(wl_col_session_t *session, wl_evaluation_control_t *funding,
    uint64_t id, unsigned recipient, unsigned before, unsigned after,
    int result)
{
    (void)before;
    (void)after;
    trace_t *trace = current;
    CHECK(trace && (wl_session_t *)session == trace->session
        && id == trace->main_id && (result == 0 || result == EAGAIN)
        && wl_evaluation_control_identity(funding) == trace->main_identity
        && !wl_evaluation_control_test_active_consumed(funding, id,
        &trace->main_consumed) && trace->main_consumed <= 256);
    uint64_t original_id = 0;
    if (trace->live_report_next_pending) {
        CHECK(trace->main_consumed &&
            wl_evaluation_control_active_attempt_id(trace->original)
            == trace->live_report_original_id
            && trace->main_identity == trace->live_report_funding_identity
            && id > trace->live_report_funding_id);
        trace->live_report_next_pending = false;
        trace->live_report_next_native = true;
    }
    if (trace->stop == BANK_HEALTHY
        && recipient == WL_COLUMNAR_SESSION_MAIN_SCALAR
        && (trace->main_consumed <= 128 ||
        trace->main_consumed == WL_EVALUATION_CONTROL_QUANTUM))
        original_id = wl_evaluation_control_active_attempt_id(trace->original);
    if (original_id) {
        uint64_t original_work;
        CHECK(!wl_evaluation_control_test_active_consumed(
                trace->original, original_id, &original_work));
        if (trace->main_consumed == WL_EVALUATION_CONTROL_QUANTUM
            && trace->native_cycle == NATIVE_CYCLE_COMPLETE
            && trace->cycle_original_id == original_id
            && trace->cycle_original_work == original_work) {
            if (trace->cycle_native_work == WL_EVALUATION_CONTROL_QUANTUM)
                ++trace->native_cycles;
            else ++trace->native_entries;
        }
        trace->cycle_original_id = original_id;
        trace->cycle_original_work = original_work;
        trace->cycle_native_work = trace->main_consumed;
        trace->native_cycle = NATIVE_CYCLE_FINISH_ISSUE;
    } else trace->native_cycle = NATIVE_CYCLE_NONE;
    trace->advanced++;
}

static void
terminal_advance(wl_col_session_t *session, wl_evaluation_control_t *funding,
    uint64_t id, unsigned before, unsigned after, int result)
{
    (void)before;
    (void)after;
    trace_t *trace = current;
    uint64_t consumed;
    CHECK(trace && (wl_session_t *)session == trace->session
        && funding != trace->original && id && !trace->terminal_id
        && (result == 0 || result == EAGAIN)
        && !wl_evaluation_control_test_active_consumed(funding, id, &consumed)
        && consumed == 128);
    trace->terminal_id = id;
    trace->terminal_identity = wl_evaluation_control_identity(funding);
    trace->terminal_actions++;
}

static void
completed_rebegin_native(const wl_col_session_t *session,
    wl_evaluation_control_t *funding, uint64_t id)
{
    trace_t *trace = current;
    wl_session_test_completed_pin_t pin;
    wl_columnar_session_test_completed_view_t completed;
    uint64_t consumed;
    CHECK(trace && (const wl_session_t *)session == trace->session
        && funding != trace->original && id
        && !wl_evaluation_control_active_attempt_id(trace->original)
        && !wl_session_test_completed_pin_view(trace->session, &pin)
        && pin.selected && pin.ticket && pin.active_operations == 1
        && !wl_columnar_session_test_completed_view(session, &completed)
        && completed.ticket == pin.ticket
        && completed.operation_identity == pin.operation_identity
        && completed.original_attempt_id == pin.completed_attempt_id
        && !completed.main_pending && !completed.ack_prepared
        && !wl_evaluation_control_test_active_consumed(funding, id, &consumed)
        && consumed == 128);
    trace->completed_rebegin_native++;
}

static void
main_report(const wl_col_session_t *session, wl_evaluation_control_t *funding,
    uint64_t allocation, wl_evaluation_control_report_t report)
{
    trace_t *trace = current;
    wl_evaluation_control_report_t actual;
    CHECK(trace && (const wl_session_t *)session == trace->session
        && funding != trace->original && allocation
        && allocation == wl_evaluation_control_identity(funding)
        && !wl_evaluation_control_active_attempt_id(funding)
        && !wl_evaluation_control_report(funding, &actual)
        && wl_test_completed_step_report_equal(&actual, &report)
        && actual.limit == 256 && !actual.result
        && !actual.stop_reason && !actual.execution_status &&
        !actual.cleanup_status);
    if (trace->main_id) {
        CHECK(allocation == trace->main_identity &&
            report.attempt_id == trace->main_id
            && report.consumed == trace->main_consumed);
        trace->main_id = 0;
        trace->reports++;
    } else if (trace->terminal_id) {
        CHECK(allocation == trace->terminal_identity
            && report.attempt_id == trace->terminal_id &&
            report.consumed == 128);
        trace->terminal_id = 0;
        trace->terminal_reports++;
    } else {
        CHECK(!trace->reserve_reports && report.attempt_id == 1 &&
            !report.consumed);
        trace->reserve_reports++;
    }
}

static bool
stops_in_parked_ready(bank_stop_t stop)
{
    return stop == BANK_READY_PARKED_OPEN || stop == BANK_READY_PARKED_RELEASE;
}

static void
terminal_finance(wl_col_session_t *session, bool maintenance,
    wl_evaluation_control_t *funding, uint64_t id, unsigned phase, bool after,
    int financial)
{
    trace_t *trace = current;
    CHECK(trace && (wl_session_t *)session == trace->session);
    if (trace->stop == BANK_HEALTHY || trace->stop == BANK_BEFORE_OPEN
        || stops_in_take(trace->stop) || stops_in_parked_issue(trace->stop)
        || trace->armed || after || maintenance
        || phase != WL_COLUMNAR_SESSION_FINANCE_CLOSE_CONSUME) return;
    CHECK(!funding && !id && !financial
        && !wl_evaluation_control_active_attempt_id(trace->original)
        && !wl_evaluation_control_report(trace->original,
        &trace->committed_original)
        && trace->committed_original.attempt_id &&
        !trace->committed_original.result
        && !wl_evaluation_control_test_source_lexical_cancel_before_action
        && !wl_evaluation_control_test_source_lexical_cancel_after_action
        && !wl_evaluation_control_test_source_issued_cancel_before_finish
        && !wl_evaluation_control_test_source_metadata_cancel_at);
    wl_evaluation_control_test_source_lexical_cancel_before_action =
        trace->stop == BANK_BEFORE_CONSUME;
    wl_evaluation_control_test_source_lexical_cancel_after_action =
        trace->stop == BANK_AFTER_CONSUME;
    wl_evaluation_control_test_source_issued_cancel_before_finish =
        trace->stop == BANK_BEFORE_FINISH;
    if (trace->stop == BANK_AFTER_GROUP0)
        wl_evaluation_control_test_source_metadata_cancel_at = 2;
    if (trace->stop == BANK_AFTER_BINDING)
        wl_evaluation_control_test_source_metadata_cancel_at =
            WL_EVALUATION_CONTROL_TEST_SOURCE_AFTER_ISSUED_BINDING;
    if (trace->stop >= BANK_AFTER_TUPLE_ROUTE
        && trace->stop <= BANK_AFTER_TUPLE_VALIDATE)
        wl_evaluation_control_test_source_metadata_cancel_at =
            WL_EVALUATION_CONTROL_TEST_SOURCE_AFTER_ISSUED_TUPLE_ROUTE
            + (unsigned)trace->stop - BANK_AFTER_TUPLE_ROUTE;
    if (trace->stop == BANK_AFTER_ACTION_SELECT)
        wl_evaluation_control_test_source_metadata_cancel_at =
            WL_EVALUATION_CONTROL_TEST_SOURCE_AFTER_ISSUED_ACTION_SELECTION;
    if (trace->stop >= BANK_AFTER_RESULT_AUTH
        && trace->stop <= BANK_AFTER_RESULT_PREPARE)
        wl_evaluation_control_test_source_metadata_cancel_at =
            WL_EVALUATION_CONTROL_TEST_SOURCE_AFTER_ISSUED_RESULT_AUTH
            + (unsigned)trace->stop - BANK_AFTER_RESULT_AUTH;
    if (trace->stop == BANK_AFTER_REPORT_FIELDS)
        wl_evaluation_control_test_source_metadata_cancel_at =
            WL_EVALUATION_CONTROL_TEST_SOURCE_AFTER_ISSUED_REPORT_FIELDS;
    if (trace->stop == BANK_AFTER_PRESENTATION)
        wl_evaluation_control_test_source_metadata_cancel_at =
            WL_EVALUATION_CONTROL_TEST_SOURCE_AFTER_ISSUED_PRESENTATION;
    if (trace->stop == BANK_AFTER_ISSUED_HANDOFF)
        wl_evaluation_control_test_source_metadata_cancel_at =
            WL_EVALUATION_CONTROL_TEST_SOURCE_AFTER_ISSUED_HANDOFF;
    if (stops_in_parked_ready(trace->stop))
        wl_evaluation_control_test_source_observation_cancel_at =
            trace->stop == BANK_READY_PARKED_OPEN ?
            WL_EVALUATION_CONTROL_TEST_SOURCE_READY_PARKED_OPEN :
            WL_EVALUATION_CONTROL_TEST_SOURCE_READY_PARKED_RELEASE;
    trace->armed = true;
}

static void
reset_bank(trace_t *trace, int public_result)
{
    wl_evaluation_control_report_t bank, original;
    wl_session_test_completed_pin_t pin;
    CHECK(public_result == EAGAIN && !trace->reset
        && !wl_evaluation_control_test_source_lexical_cancel_before_action
        && !wl_evaluation_control_test_source_lexical_cancel_after_action
        && !wl_evaluation_control_test_source_issued_cancel_before_finish
        && !wl_evaluation_control_test_source_metadata_cancel_at
        && !wl_session_test_completed_pin_view(trace->session, &pin)
        && pin.selected && !pin.active_operations
        && pin.completed_attempt_id == trace->committed_original.attempt_id
        && !pin.result &&
        !wl_evaluation_control_active_attempt_id(trace->original)
        && !wl_evaluation_control_report(trace->original, &original)
        && wl_test_completed_step_report_equal(&trace->committed_original,
        &original)
        && !wl_session_test_source_pending_report(trace->session, &bank)
        && wl_test_completed_step_report_equal(&trace->cancelled_bank, &bank)
        && !wl_session_test_source_pending_reset_cancel(trace->session, &bank)
        && wl_test_completed_step_report_equal(&trace->cancelled_bank, &bank));
    trace->reset = true;
}

typedef struct {
    wl_session_t *session;
    int result;
} foreign_step_t;

static void *
foreign_step(void *argument)
{
    foreign_step_t *call = argument;
    call->result = wl_session_step(call->session);
    return NULL;
}

static void
check_foreign_offer(trace_t *trace, const wl_backend_financial_offer_t *offer)
{
    wl_evaluation_control_report_t before, after;
    CHECK(!wl_session_test_source_pending_report(trace->session, &before));
    const wl_session_source_metadata_recipe_t *recipe = offer->recipe;
    unsigned phase = *recipe->phase;
    foreign_step_t call = {.session = trace->session};
    wl_thread_t thread;
    CHECK(!wl_thread_create(&thread, foreign_step, &call)
        && !wl_thread_join(&thread));
    CHECK(call.result == EBUSY
        && trace->session->source_financial_head == offer
        && offer->recipe == recipe && *recipe->phase == phase
        && !*offer->busy && !recipe->result->scheduled && !recipe->result->ready
        && !wl_session_test_source_pending_report(trace->session, &after)
        && wl_test_completed_step_report_equal(&before, &after));
    trace->foreign_checked = true;
}

static const wl_session_source_metadata_recipe_t *
completed_finisher_ready(trace_t *trace,
    const wl_backend_financial_offer_t *offer)
{
    if (!trace || trace->parked_issue_checked || !offer ||
        !offer->result_recipe)
        return NULL;
    const wl_session_source_metadata_recipe_t *recipe = offer->result_recipe;
    if (recipe->role != WL_SESSION_SOURCE_METADATA_MAIN ||
        !recipe->result->ready
        || recipe->result->before_phase !=
        WL_COLUMNAR_SESSION_FINANCE_CLOSE_FINISH)
        return NULL;
    wl_session_test_completed_pin_t pin;
    CHECK(!wl_session_test_completed_pin_view(trace->session, &pin));
    return pin.selected ? recipe : NULL;
}

static void
check_parked_issue(trace_t *trace, const wl_backend_financial_offer_t *offer,
    const wl_session_source_metadata_recipe_t *recipe, int rc)
{
    wl_evaluation_control_report_t prior;
    wl_session_t *same = trace->session;
    CHECK(rc == EAGAIN && trace->session->source_financial_head == offer
        && offer->recipe == recipe && !offer->result_recipe
        && *recipe->phase == WL_COLUMNAR_SESSION_FINANCE_CLOSE_REPORT
        && !wl_session_test_source_pending_report(trace->session, &prior)
        && prior.attempt_id == 1 && prior.consumed == 10
        && !prior.result && !prior.stop_reason
        && wl_session_test_source_pending_reset_cancel(trace->session, &prior)
        == EBUSY && wl_session_try_destroy(&same) == EBUSY
        && same == trace->session
        && !wl_session_test_source_ready_context_rejections(trace->session,
        true));
    check_foreign_offer(trace, offer);
    trace->parked_issue_checked = true;
    trace->parked_issue = recipe;
}

static void
check_attached_issue(trace_t *trace, const wl_backend_financial_offer_t *offer,
    unsigned before_calls, int rc)
{
    const wl_session_source_metadata_recipe_t *recipe = trace->parked_issue;
    wl_evaluation_control_report_t report;
    CHECK(rc == EAGAIN && trace->session->source_financial_head == offer
        && !wl_session_test_source_pending_report(trace->session, &report)
        && report.attempt_id == 1
        && report.limit == 3 * WL_EVALUATION_CONTROL_QUANTUM);
    if (trace->stop == BANK_HEALTHY) {
        CHECK(report.consumed == 29 && !report.result && !report.stop_reason
            && trace->called == before_calls + 1 &&
            offer->result_recipe == recipe
            && recipe->result->ready);
    } else {
        CHECK(!wl_evaluation_control_test_source_observation_cancel_at
            && !report.consumed && !report.execution_status
            && !report.cleanup_status
            && report.stop_reason == WL_EVALUATION_CONTROL_CANCELLED
            && report.result == WL_EVALUATION_CONTROL_CANCELLED
            && trace->called == before_calls && offer->recipe == recipe
            && !offer->result_recipe && !recipe->result->ready
            && *recipe->phase == WL_COLUMNAR_SESSION_FINANCE_CLOSE_REPORT);
        trace->cancelled_bank = report;
        trace->refused = true;
    }
    trace->parked_issue = NULL;
}

static unsigned
take_cancel_point(bank_stop_t stop)
{
    switch (stop) {
    case BANK_TAKE_IN_TERMINAL_ORIGIN:
        return WL_EVALUATION_CONTROL_TEST_SOURCE_READY_TERMINAL_ORIGIN;
    case BANK_TAKE_AFTER_ACK:
        return WL_EVALUATION_CONTROL_TEST_SOURCE_READY_AFTER_ACK;
    case BANK_TAKE_BEFORE_BACKEND:
        return WL_EVALUATION_CONTROL_TEST_SOURCE_READY_BEFORE_BACKEND;
    case BANK_TAKE_BACKEND_ENTRY:
        return WL_EVALUATION_CONTROL_TEST_SOURCE_READY_BACKEND_ENTRY;
    case BANK_TAKE_BACKEND_OWNER:
        return WL_EVALUATION_CONTROL_TEST_SOURCE_READY_BACKEND_OWNER;
    case BANK_TAKE_BACKEND_COMPLETED:
        return WL_EVALUATION_CONTROL_TEST_SOURCE_READY_BACKEND_COMPLETED;
    case BANK_TAKE_VALIDATION_ENVELOPE:
        return WL_EVALUATION_CONTROL_TEST_SOURCE_READY_VALIDATION_ENVELOPE;
    case BANK_TAKE_VALIDATION_STATE:
        return WL_EVALUATION_CONTROL_TEST_SOURCE_READY_VALIDATION_STATE;
    case BANK_TAKE_VALIDATION_ORIGIN:
        return WL_EVALUATION_CONTROL_TEST_SOURCE_READY_VALIDATION_ORIGIN;
    case BANK_TAKE_BACKEND_BODY:
        return WL_EVALUATION_CONTROL_TEST_SOURCE_READY_BACKEND_BODY;
    case BANK_TAKE_DISPOSE_FRONTIER:
        return
            WL_EVALUATION_CONTROL_TEST_SOURCE_READY_VALIDATION_DISPOSE_FRONTIER;
    case BANK_TAKE_DISPOSE_BOOTSTRAP:
        return
            WL_EVALUATION_CONTROL_TEST_SOURCE_READY_VALIDATION_DISPOSE_BOOTSTRAP;
    case BANK_TAKE_DISPOSE_TERMINAL:
        return
            WL_EVALUATION_CONTROL_TEST_SOURCE_READY_VALIDATION_DISPOSE_TERMINAL;
    case BANK_TAKE_FINANCIER_ENTRY:
        return WL_EVALUATION_CONTROL_TEST_SOURCE_READY_FINANCIER_ENTRY;
    case BANK_AFTER_TAKE_APPLY:
        return WL_EVALUATION_CONTROL_TEST_SOURCE_READY_AFTER_TAKE;
    case BANK_AFTER_TAKE_FINANCIER:
        return WL_EVALUATION_CONTROL_TEST_SOURCE_READY_FINANCIER_RETURN;
    case BANK_AFTER_TAKE_TERMINAL:
        return WL_EVALUATION_CONTROL_TEST_SOURCE_READY_TERMINAL_RETURN;
    case BANK_AFTER_TAKE_BACKEND:
        return WL_EVALUATION_CONTROL_TEST_SOURCE_READY_BACKEND_RETURN;
    case BANK_AFTER_TAKE_DEFER_ENTRY:
        return WL_EVALUATION_CONTROL_TEST_SOURCE_READY_DEFER_ENTRY;
    case BANK_AFTER_TAKE_DEFER_SLOTS:
        return WL_EVALUATION_CONTROL_TEST_SOURCE_READY_VALIDATION_DEFER_SLOTS;
    case BANK_AFTER_TAKE_CORE_CAPTURE:
        return WL_EVALUATION_CONTROL_TEST_SOURCE_READY_COMPLETION_CAPTURE;
    case BANK_AFTER_TAKE_CORE_RETURN:
        return WL_EVALUATION_CONTROL_TEST_SOURCE_READY_COMPLETION_RETURN;
    case BANK_AFTER_TAKE_CORE_ENDPOINT:
        return WL_EVALUATION_CONTROL_TEST_SOURCE_READY_COMPLETION_ENDPOINT;
    case BANK_AFTER_TAKE_CORE_RECAPTURE:
        return WL_EVALUATION_CONTROL_TEST_SOURCE_READY_COMPLETION_RECAPTURE;
    case BANK_AFTER_TAKE_CORE_RELEASE:
    case BANK_AFTER_REPORT_CORE_RELEASE:
        return WL_EVALUATION_CONTROL_TEST_SOURCE_READY_COMPLETION_RELEASE;
    case BANK_AFTER_TAKE_CORE_BACKEND_PROOF:
        return WL_EVALUATION_CONTROL_TEST_SOURCE_READY_COMPLETION_BACKEND_PROOF;
    case BANK_AFTER_TAKE_CORE_SCOPE_PROOF:
        return WL_EVALUATION_CONTROL_TEST_SOURCE_READY_COMPLETION_SCOPE_PROOF;
    case BANK_AFTER_TAKE_CORE_VALIDATION:
        return WL_EVALUATION_CONTROL_TEST_SOURCE_READY_COMPLETION_VALIDATION;
    case BANK_AFTER_TAKE_ENDPOINT_PROOF:
        return WL_EVALUATION_CONTROL_TEST_SOURCE_READY_COMPLETION_ENDPOINT_PROOF;
    case BANK_AFTER_TAKE_CORE_VALUE:
        return WL_EVALUATION_CONTROL_TEST_SOURCE_READY_COMPLETION_VALUE;
    case BANK_AFTER_TAKE_CORE_COMPARE:
        return WL_EVALUATION_CONTROL_TEST_SOURCE_READY_COMPLETION_COMPARE;
    case BANK_AFTER_TAKE_COMPARE_FIRST:
        return
            WL_EVALUATION_CONTROL_TEST_SOURCE_READY_VALIDATION_COMPLETION_FIRST;
    case BANK_AFTER_TAKE_COMPARE_SECOND:
        return
            WL_EVALUATION_CONTROL_TEST_SOURCE_READY_VALIDATION_COMPLETION_SECOND;
    case BANK_AFTER_TAKE_CORE_PENDING:
        return WL_EVALUATION_CONTROL_TEST_SOURCE_READY_COMPLETION_PENDING;
    case BANK_AFTER_TAKE_CORE_PIN:
        return WL_EVALUATION_CONTROL_TEST_SOURCE_READY_COMPLETION_PIN;
    case BANK_AFTER_TAKE_NEXT_OFFER:
        return WL_EVALUATION_CONTROL_TEST_SOURCE_READY_NEXT_OFFER;
    case BANK_AFTER_TAKE_NEXT_OFFER_HEADER:
        return WL_EVALUATION_CONTROL_TEST_SOURCE_READY_NEXT_OFFER_HEADER;
    case BANK_AFTER_TAKE_NEXT_OFFER_ACTOR:
        return WL_EVALUATION_CONTROL_TEST_SOURCE_READY_NEXT_OFFER_ACTOR;
    case BANK_ISSUE_PARKED_OPEN:
        return WL_EVALUATION_CONTROL_TEST_SOURCE_READY_PARKED_OPEN;
    case BANK_ISSUE_PARKED_RELEASE:
        return WL_EVALUATION_CONTROL_TEST_SOURCE_READY_PARKED_RELEASE;
    default:
        return 2 + (unsigned)stop - BANK_TAKE_BEFORE_CHARGE;
    }
}

static bool
arm_take_stop(trace_t *trace, const wl_backend_financial_offer_t *offer)
{
    if (!trace || (!stops_in_take(trace->stop)
        && !stops_in_parked_issue(trace->stop)) || trace->armed || !offer
        || !offer->result_recipe) return false;
    const wl_session_source_metadata_recipe_t *recipe = offer->result_recipe;
    const wl_session_source_metadata_result_t *result = recipe->result;
    bool delivered = stops_after_delivery(trace->stop)
        || stops_in_parked_issue(trace->stop);
    unsigned before = delivered ? WL_COLUMNAR_SESSION_FINANCE_CLOSE_FINISH :
        WL_COLUMNAR_SESSION_FINANCE_CLOSE_CONSUME;
    if (trace->stop == BANK_AFTER_REPORT_CORE_RELEASE)
        before = WL_COLUMNAR_SESSION_FINANCE_CLOSE_REPORT;
    if (recipe->role != WL_SESSION_SOURCE_METADATA_MAIN || !result->ready
        || result->before_phase != before)
        return false;
    if (delivered) {
        wl_session_test_completed_pin_t pin;
        CHECK(!wl_session_test_completed_pin_view(trace->session, &pin));
        if (!pin.selected) return false;
    }
    CHECK(!result->financial_result && result->outcome.action_called
        && !wl_evaluation_control_test_source_observation_cancel_at
        && !wl_evaluation_control_active_attempt_id(trace->original)
        && !wl_evaluation_control_report(trace->original,
        &trace->committed_original) && !trace->committed_original.result);
    wl_evaluation_control_test_source_observation_cancel_at =
        take_cancel_point(trace->stop);
    trace->armed = true;
    return true;
}

static void
check_foreign_ready(trace_t *trace, const wl_backend_financial_offer_t *offer)
{
    const wl_session_source_metadata_recipe_t *recipe = offer->result_recipe;
    CHECK(!offer->recipe && !offer->ordinary_bind_root && recipe->result->ready
        && !recipe->result->scheduled && !recipe->result->financial_result);
    wl_evaluation_control_report_t before, after;
    CHECK(!wl_session_test_source_pending_report(trace->session, &before));
    wl_session_t *same = trace->session;
    CHECK(wl_session_try_destroy(&same) == EBUSY && same == trace->session);
    CHECK(wl_session_test_source_pending_reset_cancel(trace->session, &after)
        == EBUSY);
    foreign_step_t call = {.session = trace->session};
    wl_thread_t thread;
    CHECK(!wl_thread_create(&thread, foreign_step, &call)
        && !wl_thread_join(&thread));
    CHECK(call.result == EBUSY && trace->session->source_financial_head == offer
        && offer->result_recipe == recipe && recipe->result->ready
        && !recipe->result->scheduled && !recipe->result->financial_result
        && !wl_session_test_source_pending_report(trace->session, &after)
        && wl_test_completed_step_report_equal(&before, &after));
    trace->foreign_ready_checked = true;
}

static void
check_native_cycle_take(trace_t *trace,
    const wl_session_source_metadata_recipe_t *recipe, int rc)
{
    CHECK(rc == EAGAIN && !recipe->result->ready && !recipe->result->scheduled);
    if (trace->native_cycle == NATIVE_CYCLE_FINISH_TAKE)
        trace->native_cycle = NATIVE_CYCLE_REPORT_ISSUE;
    else {
        CHECK(trace->native_cycle == NATIVE_CYCLE_REPORT_TAKE);
        trace->native_cycle = NATIVE_CYCLE_COMPLETE;
    }
}

static void
drain(wl_session_t *session)
{
    int rc = EAGAIN;
    for (unsigned turn = 0; rc == EAGAIN && turn < 20000; turn++) {
        if (current && ack_cancel_at && !ack_cancel_checked
            && wl_session_test_source_completed_ack_pending(session)) {
            wl_session_test_completed_pin_t before, after;
            wl_evaluation_control_report_t bank, original, original_after;
            CHECK(!wl_session_test_completed_pin_view(session, &before)
                && before.selected && before.ticket && !before.active_operations
                && !wl_evaluation_control_active_attempt_id(current->original)
                && !wl_evaluation_control_report(current->original, &original)
                && !wl_session_test_source_pending_report(session, &bank)
                && bank.consumed == 10 && !bank.result
                && !wl_session_test_source_ready_context_rejections(session,
                true));
            foreign_step_t peer = {.session = session};
            wl_thread_t thread;
            CHECK(!wl_thread_create(&thread, foreign_step, &peer)
                && !wl_thread_join(&thread) && peer.result == EBUSY);
            wl_evaluation_control_test_source_observation_cancel_at =
                ack_cancel_at;
            rc = wl_session_step(session);
            CHECK(!wl_evaluation_control_test_source_observation_cancel_at
                && !wl_evaluation_control_report(current->original,
                &original_after)
                && !memcmp(&original, &original_after, sizeof(original))
                && !wl_session_test_source_completed_ack_report(session, &bank,
                false)
                && !bank.consumed &&
                bank.result == WL_EVALUATION_CONTROL_CANCELLED
                && bank.stop_reason == WL_EVALUATION_CONTROL_CANCELLED
                && !bank.execution_status && !bank.cleanup_status);
            if (ack_cancel_at ==
                WL_EVALUATION_CONTROL_TEST_SOURCE_COMPLETED_ACK_COMMIT
                || ack_cancel_at ==
                WL_EVALUATION_CONTROL_TEST_SOURCE_READY_VALIDATION_ACK_INERT) {
                CHECK(!rc && !wl_session_test_completed_pin_view(session,
                    &after)
                    && !after.selected && !after.active_operations);
            } else {
                CHECK(rc == EAGAIN
                    && !wl_session_test_completed_pin_view(session, &after)
                    && after.selected && after.ticket == before.ticket
                    && after.operation_identity == before.operation_identity
                    && after.completed_attempt_id ==
                    before.completed_attempt_id);
            }
            CHECK(!wl_session_test_source_completed_ack_report(session, &bank,
                true));
            ack_cancel_checked = true;
            printf("completed ACK stage%u cancelled0 actual_result%d\n",
                ack_cancel_at, rc);
            if (!rc) break;
        }
        const wl_backend_financial_offer_t *offer =
            session->source_financial_head;
        bool handoff_before_open = false;
        if (current && current->stop == BANK_BEFORE_OPEN && !current->armed
            && offer && offer->result_recipe
            && offer->result_recipe->result->before_phase ==
            WL_COLUMNAR_SESSION_FINANCE_CLOSE_RELEASE) {
            uint64_t terminal[16];
            CHECK(!wl_columnar_session_test_terminal_view(
                    (wl_col_session_t *)session, terminal));
            if (terminal[0] == 20 /* HANDOFF */) {
                CHECK(!wl_evaluation_control_active_attempt_id(
                        current->original)
                    && !wl_evaluation_control_report(current->original,
                    &current->committed_original));
                current->called_before_open = current->called;
                current->armed = true;
                handoff_before_open = true;
                wl_evaluation_control_test_source_observation_cancel_at =
                    WL_EVALUATION_CONTROL_TEST_SOURCE_READY_PARKED_OPEN;
            }
        }
        const wl_session_source_metadata_recipe_t *handoff = NULL;
        unsigned handoff_bit = 0;
        if (current && current->stop == BANK_HEALTHY && offer &&
            offer->result_recipe) {
            uint64_t terminal[16];
            const wl_session_source_metadata_recipe_t *r = offer->result_recipe;
            CHECK(!wl_columnar_session_test_terminal_view(
                    (wl_col_session_t *)session, terminal));
            if (terminal[0] == 20 /* HANDOFF */ && r->result->ready) {
                unsigned before = r->result->before_phase;
                handoff_bit = before ==
                    WL_COLUMNAR_SESSION_FINANCE_CLOSE_FINISH ? 1u
                    : before == WL_COLUMNAR_SESSION_FINANCE_CLOSE_REPORT ? 2u
                    : before == WL_COLUMNAR_SESSION_FINANCE_CLOSE_DETACH ? 4u
                    : before ==
                    WL_COLUMNAR_SESSION_FINANCE_CLOSE_RELEASE ? 8u : 0;
                if (handoff_bit &&
                    !(current->handoff_preconsume_checked & handoff_bit)) {
                    handoff = r;
                    wl_evaluation_control_test_source_observation_cancel_at =
                        handoff_bit &
                        5u ? WL_EVALUATION_CONTROL_TEST_SOURCE_READY_PARKED_OPEN
                        : WL_EVALUATION_CONTROL_TEST_SOURCE_READY_PARKED_RELEASE;
                }
            }
        }
        const wl_session_source_metadata_recipe_t *live_report =
            current && current->live_report_stop &&
            !current->live_report_checked
            && current->native_cycle == NATIVE_CYCLE_REPORT_TAKE && offer ?
            offer->result_recipe : NULL;
        uint64_t report_original_id = 0, report_original_work = 0;
        if (live_report) {
            uint64_t main[16];
            CHECK(live_report->result->ready &&
                live_report->result->before_phase ==
                WL_COLUMNAR_SESSION_FINANCE_CLOSE_REPORT
                && !wl_columnar_session_test_main_view(
                    (wl_col_session_t *)session, main)
                && main[0] && main[1] == 3 /* REPORT */
                && main[2] == WL_COLUMNAR_SESSION_MAIN_SCALAR
                && main[6] && main[7] && main[8]);
            current->live_report_funding_id = main[6];
            current->live_report_funding_identity = main[7];
            report_original_id = wl_evaluation_control_active_attempt_id(
                current->original);
            CHECK(report_original_id &&
                !wl_evaluation_control_test_active_consumed(current->original,
                report_original_id, &report_original_work));
            wl_evaluation_control_test_source_observation_cancel_at =
                WL_EVALUATION_CONTROL_TEST_SOURCE_READY_MAIN_RETURN;
        }
        const wl_session_source_metadata_recipe_t *live_finish =
            current && current->live_finish_cancel_at
            && !current->live_finish_checked
            && current->native_cycle == NATIVE_CYCLE_FINISH_TAKE && offer ?
            offer->result_recipe : NULL;
        uint64_t live_original_id = 0, live_original_work = 0;
        if (live_finish) {
            CHECK(live_finish->result->ready &&
                live_finish->result->before_phase ==
                WL_COLUMNAR_SESSION_FINANCE_CLOSE_FINISH);
            live_original_id = wl_evaluation_control_active_attempt_id(
                current->original);
            CHECK(live_original_id &&
                !wl_evaluation_control_test_active_consumed(current->original,
                live_original_id, &live_original_work));
            wl_evaluation_control_test_source_observation_cancel_at =
                current->live_finish_cancel_at;
        }
        const wl_session_source_metadata_recipe_t *cycle_take =
            current && offer &&
            offer->result_recipe ? offer->result_recipe : NULL;
        if (cycle_take && !(cycle_take->role == WL_SESSION_SOURCE_METADATA_MAIN
            && cycle_take->result->ready &&
            !cycle_take->result->financial_result
            && ((current->native_cycle == NATIVE_CYCLE_FINISH_TAKE
            && cycle_take->result->before_phase ==
            WL_COLUMNAR_SESSION_FINANCE_CLOSE_FINISH)
            || (current->native_cycle == NATIVE_CYCLE_REPORT_TAKE
            && cycle_take->result->before_phase ==
            WL_COLUMNAR_SESSION_FINANCE_CLOSE_REPORT)))) cycle_take = NULL;
        if (current && current->called && !current->foreign_checked
            && offer && offer->recipe && offer->foreign_result == EBUSY)
            check_foreign_offer(current, offer);
        bool check_replay = current && current->stop == BANK_HEALTHY
            && !current->foreign_ready_checked && offer && offer->result_recipe
            && offer->result_recipe->result->before_phase ==
            WL_COLUMNAR_SESSION_FINANCE_CLOSE_CONSUME;
        if (check_replay) {
            check_foreign_ready(current, offer);
            CHECK(!wl_session_test_source_ready_context_rejections(session,
                true));
        }
        bool parked_stop = current && stops_in_parked_ready(current->stop)
            && current->armed && !current->refused && offer
            && offer->result_recipe && offer->result_recipe->result->ready;
        bool arm_stop = arm_take_stop(current, offer);
        bool arm_issue = arm_stop && stops_in_parked_issue(current->stop);
        bool take_stop = parked_stop || (arm_stop && !arm_issue);
        const wl_session_source_metadata_recipe_t *finisher =
            current && (current->stop == BANK_HEALTHY || arm_issue) ?
            completed_finisher_ready(current, offer) : NULL;
        bool attach_issue = current && current->parked_issue;
        unsigned before_issue_calls = attach_issue ? current->called : 0;
        if (parked_stop) {
            wl_evaluation_control_report_t prior;
            CHECK(!wl_session_test_source_pending_report(session, &prior)
                && prior.attempt_id == 1 && prior.consumed == 29
                && !prior.result && !prior.stop_reason
                && wl_session_test_source_pending_reset_cancel(session, &prior)
                == EBUSY);
        }
        const wl_session_source_metadata_recipe_t *receipt =
            take_stop ? offer->result_recipe : NULL;
        bool check_completed_pin = take_stop &&
            (stops_before_completed_take(current->stop)
            || stops_after_delivery(current->stop));
        wl_session_test_completed_pin_t before;
        unsigned pending_phase = 0;
        if (check_completed_pin) {
            CHECK(!wl_session_test_completed_pin_view(session, &before)
                && before.selected && !before.active_operations);
            pending_phase = current->stop == BANK_AFTER_REPORT_CORE_RELEASE ?
                WL_COLUMNAR_SESSION_FINANCE_REBEGIN : *receipt->phase;
        }
        unsigned role = wl_columnar_session_test_main_role(
            (wl_col_session_t *)session);
        bool final = current && !role && (current->main_rebegin_checked & 1u)
            && !current->main_rebegin_final_checked;
        if (current && current->stop == BANK_HEALTHY
            && wl_session_test_source_main_rebegin_pending(session)
            && (final || !(current->main_rebegin_checked & (1u << role)))) {
            CHECK(role == 0 || role == 2 || role == 3);
            uint64_t original_id = wl_evaluation_control_active_attempt_id(
                current->original), work, after_work, before_main[16],
                after_main[16];
            wl_evaluation_control_report_t bank;
            CHECK(original_id && !wl_evaluation_control_test_active_consumed(
                    current->original, original_id, &work)
                && !wl_columnar_session_test_main_view(
                    (wl_col_session_t *)session, before_main)
                && !wl_session_test_source_pending_report(session, &bank)
                && bank.consumed == 10 && !bank.result
                && wl_session_test_source_pending_reset_cancel(session, &bank)
                == EBUSY
                && !wl_session_test_source_ready_context_rejections(session,
                true));
            if (!role) CHECK(!before_main[0]
                    && before_main[5] == WL_COLUMNAR_SESSION_FINANCE_REBEGIN);
            foreign_step_t foreign = {.session = session};
            wl_thread_t thread;
            CHECK(!wl_thread_create(&thread, foreign_step, &foreign)
                && !wl_thread_join(&thread) && foreign.result == EBUSY);
            bool classify_stop = stop_main_classifier && role == 2;
            wl_evaluation_control_test_source_observation_cancel_at = final ?
                WL_EVALUATION_CONTROL_TEST_SOURCE_NATIVE_REBEGIN_FINAL :
                classify_stop ?
                WL_EVALUATION_CONTROL_TEST_SOURCE_MAIN_REBEGIN_CLASSIFIER :
                WL_EVALUATION_CONTROL_TEST_SOURCE_MAIN_REBEGIN_DISPATCH;
            CHECK(wl_session_step(session) == EAGAIN
                && !wl_evaluation_control_test_source_observation_cancel_at
                && !wl_session_test_source_main_rebegin_pending(session)
                && !wl_session_test_source_pending_report(session, &bank)
                && bank.consumed == 0
                && bank.stop_reason == WL_EVALUATION_CONTROL_CANCELLED
                && !wl_columnar_session_test_main_view(
                    (wl_col_session_t *)session, after_main)
                && (final || classify_stop ? !after_main[3]
                && before_main[5] == after_main[5]
                && before_main[6] == after_main[6]
                && before_main[7] == after_main[7]
                && before_main[9] == after_main[9] :
                !memcmp(before_main, after_main, sizeof(before_main)))
                && wl_evaluation_control_active_attempt_id(current->original)
                == original_id && !wl_evaluation_control_test_active_consumed(
                    current->original, original_id,
                    &after_work) && work == after_work
                && !wl_session_test_source_pending_reset_cancel(session,
                &bank));
            if (final) current->main_rebegin_final_checked = true;
            else current->main_rebegin_checked |= 1u << role;
            printf("main_rebegin %s stop0; Native unchanged\n",
                final ? "final Source observation" :
                classify_stop ? "classifier" : "dispatch");
        }
        if (current && current->stop == BANK_HEALTHY
            && current->completed_rebegin_checked < 9
            && wl_session_test_source_completed_rebegin_pending(session)) {
            wl_session_test_completed_pin_t before, after;
            wl_evaluation_control_report_t original, original_after, bank;
            uint64_t main[16], main_after[16];
            CHECK(!wl_session_test_source_main_rebegin_pending(session)
                && !wl_evaluation_control_active_attempt_id(current->original)
                && !wl_evaluation_control_report(current->original, &original)
                && !wl_session_test_completed_pin_view(session, &before)
                && before.selected && before.ticket && !before.active_operations
                && !wl_columnar_session_test_main_view(
                    (wl_col_session_t *)session, main)
                && !main[0] && main[5] == WL_COLUMNAR_SESSION_FINANCE_REBEGIN
                && !wl_session_test_source_pending_report(session, &bank)
                && bank.consumed == 10 && !bank.result
                && wl_session_test_source_pending_reset_cancel(session, &bank)
                == EBUSY
                && !wl_session_test_source_ready_context_rejections(session,
                true));
            foreign_step_t foreign = {.session = session};
            wl_thread_t thread;
            CHECK(!wl_session_test_source_completed_rebegin_pin_fault(session,
                true)
                && wl_session_step(session) == EINVAL
                && !wl_thread_create(&thread, foreign_step, &foreign)
                && !wl_thread_join(&thread) && foreign.result == EBUSY
                && wl_session_test_source_completed_rebegin_pending(session)
                && !wl_session_test_source_pending_report(session, &bank)
                && bank.consumed == 10 && !bank.result
                && !wl_session_test_source_completed_rebegin_pin_fault(session,
                false));
            CHECK(!wl_thread_create(&thread, foreign_step, &foreign)
                && !wl_thread_join(&thread) && foreign.result == EBUSY);
            static const unsigned cuts[] = {
                WL_EVALUATION_CONTROL_TEST_SOURCE_COMPLETED_REBEGIN_DISPATCH,
                WL_EVALUATION_CONTROL_TEST_SOURCE_READY_VALIDATION_ENVELOPE,
                WL_EVALUATION_CONTROL_TEST_SOURCE_READY_VALIDATION_STATE,
                WL_EVALUATION_CONTROL_TEST_SOURCE_READY_VALIDATION_ORIGIN,
                WL_EVALUATION_CONTROL_TEST_SOURCE_READY_VALIDATION_DISPOSE_FRONTIER,
                WL_EVALUATION_CONTROL_TEST_SOURCE_READY_VALIDATION_DISPOSE_BOOTSTRAP,
                WL_EVALUATION_CONTROL_TEST_SOURCE_READY_VALIDATION_DISPOSE_TERMINAL,
                WL_EVALUATION_CONTROL_TEST_SOURCE_READY_VALIDATION_TERMINAL_OWNER,
                WL_EVALUATION_CONTROL_TEST_SOURCE_NATIVE_REBEGIN_FINAL
            };
            wl_evaluation_control_test_source_observation_cancel_at =
                cuts[current->completed_rebegin_checked];
            CHECK(wl_session_step(session) == EAGAIN
                && !wl_evaluation_control_test_source_observation_cancel_at
                && !wl_session_test_source_completed_rebegin_pending(session)
                && !wl_session_test_source_pending_report(session, &bank)
                && !bank.consumed &&
                bank.stop_reason == WL_EVALUATION_CONTROL_CANCELLED
                && !wl_session_test_completed_pin_view(session, &after)
                && before.ticket == after.ticket && after.selected
                && before.operation_identity == after.operation_identity
                && before.completed_attempt_id == after.completed_attempt_id
                && !after.active_operations
                && !wl_columnar_session_test_main_view(
                    (wl_col_session_t *)session, main_after)
                && !memcmp(main, main_after, sizeof(main))
                && !wl_evaluation_control_report(current->original,
                &original_after)
                && wl_test_completed_step_report_equal(&original,
                &original_after)
                && !wl_session_test_source_pending_reset_cancel(session,
                &bank));
            printf(
                "completed_rebegin cut%u stop0; ended Original/pin/Native unchanged\n",
                current->completed_rebegin_checked++);
        }
        rc = wl_session_step(session);
        if (handoff_before_open) {
            wl_evaluation_control_report_t paid;
            CHECK(rc == EAGAIN &&
                !wl_evaluation_control_test_source_observation_cancel_at
                && !wl_session_test_source_pending_report(session, &paid)
                && paid.consumed == 10 && !paid.result);
            rc = wl_session_step(session);
        }
        if (handoff) {
            wl_evaluation_control_report_t bank;
            wl_session_test_completed_pin_t before, after;
            unsigned next = handoff_bit ==
                1 ? WL_COLUMNAR_SESSION_FINANCE_CLOSE_REPORT
                : handoff_bit == 2 ? WL_COLUMNAR_SESSION_FINANCE_CLOSE_DETACH
                : handoff_bit == 4 ? WL_COLUMNAR_SESSION_FINANCE_CLOSE_RELEASE
                : WL_COLUMNAR_SESSION_FINANCE_CLOSE_CONSUME;
            CHECK(rc == EAGAIN &&
                !wl_evaluation_control_test_source_observation_cancel_at
                && session->source_financial_head == offer &&
                offer->recipe == handoff
                && !offer->result_recipe && *handoff->phase == next
                && !handoff->result->ready && !handoff->result->scheduled
                && !wl_session_test_completed_pin_view(session, &before)
                && before.selected &&
                !wl_evaluation_control_active_attempt_id(current->original)
                && !wl_session_test_source_pending_report(session, &bank)
                && bank.consumed == 10 && !bank.result
                && wl_session_test_source_pending_reset_cancel(session,
                &bank) == EBUSY
                && !wl_session_test_source_ready_context_rejections(session,
                true));
            check_foreign_offer(current, offer);
            unsigned called = current->called;
            CHECK(wl_session_step(session) == EAGAIN &&
                current->called == called
                && session->source_financial_head == offer &&
                offer->recipe == handoff
                && *handoff->phase == next && !offer->result_recipe
                && !wl_session_test_source_pending_report(session, &bank)
                && !bank.consumed &&
                bank.result == WL_EVALUATION_CONTROL_CANCELLED
                && bank.stop_reason == WL_EVALUATION_CONTROL_CANCELLED
                && !wl_session_test_completed_pin_view(session, &after)
                && after.selected && before.ticket == after.ticket
                && before.completed_attempt_id == after.completed_attempt_id
                && before.operation_identity == after.operation_identity
                && !wl_session_test_source_ready_context_rejections(session,
                false)
                && !wl_session_test_source_pending_reset_cancel(session,
                &bank));
            current->handoff_preconsume_checked |= handoff_bit;
            printf(
                "handoff preconsume %u->%u: paid10, successor stop0, same pin, foreign refused\n",
                handoff->result->before_phase, next);
        }
        if (live_report) {
            wl_evaluation_control_report_t bank;
            uint64_t main[16];
            uint64_t after_work;
            CHECK(rc == EAGAIN &&
                !wl_evaluation_control_test_source_observation_cancel_at
                && !live_report->result->ready
                && !live_report->result->scheduled
                && !session->source_financial_head
                && !offer->recipe && !offer->result_recipe
                && *live_report->phase == WL_COLUMNAR_SESSION_FINANCE_REBEGIN
                && !wl_columnar_session_test_main_view(
                    (wl_col_session_t *)session, main)
                && main[0] && main[1] == 4 /* READY */
                && main[6] == current->live_report_funding_id
                && main[7] == current->live_report_funding_identity
                && !main[12]
                && wl_evaluation_control_active_attempt_id(current->original)
                == report_original_id
                && !wl_evaluation_control_test_active_consumed(
                    current->original,
                    report_original_id, &after_work)
                && after_work == report_original_work
                && !wl_session_test_source_pending_report(session, &bank)
                && bank.consumed == 10
                && bank.result == WL_EVALUATION_CONTROL_CANCELLED
                && bank.stop_reason == WL_EVALUATION_CONTROL_CANCELLED
                && !wl_session_test_source_pending_reset_cancel(session,
                &bank));
            current->live_report_checked = true;
            current->live_report_original_id = report_original_id;
            current->live_report_next_pending = true;
        }
        if (live_finish) {
            wl_evaluation_control_report_t bank;
            uint64_t after_work;
            CHECK(rc == EAGAIN &&
                !wl_evaluation_control_test_source_observation_cancel_at
                && !live_finish->result->ready
                && !live_finish->result->scheduled
                && session->source_financial_head == offer
                && offer->recipe == live_finish && !offer->result_recipe
                && *live_finish->phase ==
                WL_COLUMNAR_SESSION_FINANCE_CLOSE_REPORT
                && wl_evaluation_control_active_attempt_id(current->original)
                == live_original_id
                && !wl_evaluation_control_test_active_consumed(
                    current->original,
                    live_original_id, &after_work)
                && after_work == live_original_work
                && !wl_session_test_source_pending_report(session, &bank)
                && bank.attempt_id == 1 && bank.consumed == 10);
            if (current->live_finish_cancel_at ==
                WL_EVALUATION_CONTROL_TEST_SOURCE_READY_MAIN_RETURN) {
                CHECK(bank.result == WL_EVALUATION_CONTROL_CANCELLED
                    && bank.stop_reason == WL_EVALUATION_CONTROL_CANCELLED);
            } else {
                CHECK(!bank.result && !bank.stop_reason
                    && !wl_session_test_source_ready_context_rejections(session,
                    true)
                    && wl_session_test_source_pending_reset_cancel(session,
                    &bank) == EBUSY);
                check_foreign_offer(current, offer);
                unsigned before_calls = current->called;
                CHECK(wl_session_step(session) == EAGAIN
                    && current->called == before_calls
                    && session->source_financial_head == offer
                    && offer->recipe == live_finish && !offer->result_recipe
                    && !wl_session_test_source_ready_context_rejections(session,
                    false)
                    && !wl_session_test_source_pending_report(session, &bank)
                    && bank.attempt_id == 1 && !bank.consumed
                    && !bank.execution_status && !bank.cleanup_status
                    && bank.result == WL_EVALUATION_CONTROL_CANCELLED
                    && bank.stop_reason == WL_EVALUATION_CONTROL_CANCELLED);
            }
            CHECK(!wl_session_test_source_pending_reset_cancel(session, &bank));
            current->live_finish_checked = true;
        }
        if (finisher) check_parked_issue(current, offer, finisher, rc);
        if (attach_issue)
            check_attached_issue(current, offer, before_issue_calls, rc);
        if (check_completed_pin) {
            wl_session_test_completed_pin_t after;
            CHECK(!wl_session_test_completed_pin_view(session, &after)
                && after.selected && !after.active_operations
                && after.ticket == before.ticket
                && after.operation_identity == before.operation_identity
                && after.completed_attempt_id == before.completed_attempt_id
                && after.result == before.result
                && *receipt->phase == pending_phase);
        }
        if (cycle_take) check_native_cycle_take(current, cycle_take, rc);
        if (check_replay)
            CHECK(!wl_session_test_source_ready_context_rejections(session,
                wl_session_test_source_completed_ack_pending(session)));
        if (take_stop) {
            wl_evaluation_control_report_t *report = &current->cancelled_bank;
            CHECK(!wl_evaluation_control_test_source_observation_cancel_at);
            if (stops_after_delivery(current->stop)) {
                CHECK(!offer->result_recipe && !receipt->result->ready
                    && !receipt->result->scheduled);
                if (current->stop == BANK_AFTER_REPORT_CORE_RELEASE)
                    CHECK(!session->source_financial_head && !offer->recipe);
                else CHECK(session->source_financial_head == offer
                        && offer->recipe == receipt
                        && *receipt->phase ==
                        WL_COLUMNAR_SESSION_FINANCE_CLOSE_REPORT);
            }else if (current->stop == BANK_TAKE_AFTER_ACK)
                CHECK(offer->result_recipe != receipt
                    && !receipt->result->ready && !receipt->result->scheduled);
            else CHECK(session->source_financial_head == offer
                    && offer->result_recipe == receipt &&
                    receipt->result->ready);
            CHECK(
                !wl_session_test_source_pending_report(session, report)
                && report->attempt_id == 1
                && report->limit == 3 * WL_EVALUATION_CONTROL_QUANTUM
                && report->consumed ==
                (current->stop == BANK_TAKE_BEFORE_CHARGE
                || stops_in_parked_ready(current->stop) ? 0u : 10u)
                && !report->execution_status && !report->cleanup_status
                && report->stop_reason == WL_EVALUATION_CONTROL_CANCELLED
                && report->result == WL_EVALUATION_CONTROL_CANCELLED);
            current->refused = true;
            current->cancelled_work = report->consumed;
        }
        if (current && current->stop == BANK_BEFORE_OPEN && current->armed
            && !current->refused
            && !wl_evaluation_control_test_source_metadata_cancel_at) {
            wl_evaluation_control_report_t *report = &current->cancelled_bank;
            CHECK(current->called == current->called_before_open
                && !wl_session_test_source_pending_report(session, report)
                && report->attempt_id == 1
                && report->limit == 3 * WL_EVALUATION_CONTROL_QUANTUM
                && !report->consumed && !report->execution_status
                && !report->cleanup_status
                && report->stop_reason == WL_EVALUATION_CONTROL_CANCELLED
                && report->result == WL_EVALUATION_CONTROL_CANCELLED);
            current->refused = true;
        }
        if (current && current->refused && !current->reset)
            reset_bank(current, rc);
    }
    if (rc) fprintf(stderr, "STRING Source STEP returned %d\n", rc);
    CHECK(!rc);
}

static void
check_binding_stop(wl_session_t *session, wl_evaluation_control_t *control,
    const wl_backend_financial_offer_t *offer, unsigned cursor,
    unsigned checkpoint, uint64_t work)
{
    uint64_t view[10];
    CHECK(!wl_evaluation_control_test_source_metadata_cancel_at);
    wl_evaluation_control_test_source_metadata_cancel_at = checkpoint;
    CHECK(wl_session_step(session) == EAGAIN
        && !wl_evaluation_control_test_source_metadata_cancel_at
        && session->source_financial_head == offer && offer->ordinary_bind_root
        && !wl_columnar_session_test_metadata_bind_view(
            (wl_col_session_t *)session, view) && view[0] == 1
        && view[1] == cursor && !view[3] && !view[4] && !view[5]
        && !wl_evaluation_control_active_attempt_id(control));
    wl_evaluation_control_report_t bank;
    CHECK(!wl_session_test_source_pending_reset_cancel(session, &bank)
        && bank.attempt_id == 1 && bank.consumed == work
        && bank.result == WL_EVALUATION_CONTROL_CANCELLED
        && bank.stop_reason == WL_EVALUATION_CONTROL_CANCELLED
        && !bank.execution_status && !bank.cleanup_status);
}

static void
check_binding_parked_stop(wl_session_t *session,
    const wl_backend_financial_offer_t *offer, unsigned cursor)
{
    wl_evaluation_control_report_t bank;
    wl_session_t *same = session;
    CHECK(!wl_evaluation_control_test_source_observation_cancel_at
        && wl_session_try_destroy(&same) == EBUSY && same == session
        && !wl_session_test_source_ready_context_rejections(session, true)
        && wl_session_test_source_pending_reset_cancel(session,
        &bank) == EBUSY);
    CHECK(wl_session_step(session) == EAGAIN
        && !wl_session_test_source_ready_context_rejections(session, false)
        && session->source_financial_head == offer &&
        offer->ordinary_bind_root);
    uint64_t view[10];
    CHECK(!wl_columnar_session_test_metadata_bind_view(
            (wl_col_session_t *)session, view)
        && view[0] == 1 && view[1] == cursor && !view[3] && !view[4] && !view[5]
        && !wl_session_test_source_pending_reset_cancel(session, &bank)
        && bank.attempt_id == 1 && !bank.consumed
        && bank.result == WL_EVALUATION_CONTROL_CANCELLED
        && bank.stop_reason == WL_EVALUATION_CONTROL_CANCELLED
        && !bank.execution_status && !bank.cleanup_status);
}

static void
check_binding_completion(wl_session_t *session,
    wl_evaluation_control_t *control)
{
    uint64_t view[10];
    CHECK(wl_session_step(session) == EAGAIN);
    const wl_backend_financial_offer_t *offer = session->source_financial_head;
    CHECK(offer && offer->ordinary_bind_root);
    for (unsigned cursor = 0; cursor < WL_SESSION_SOURCE_METADATA_ROLE_COUNT;
        ++cursor) {
        CHECK(!wl_columnar_session_test_metadata_bind_view(
                (wl_col_session_t *)session, view) && view[0] == 1
            && view[1] == cursor && !view[3] && !view[4] && !view[5]);
        check_binding_stop(session, control, offer, cursor,
            WL_EVALUATION_CONTROL_TEST_SOURCE_BIND_DISPATCH, 0);
        check_binding_stop(session, control, offer, cursor,
            WL_EVALUATION_CONTROL_TEST_SOURCE_AFTER_BIND_ROLE_PREPARE, 0);
        check_binding_stop(session, control, offer, cursor,
            WL_EVALUATION_CONTROL_TEST_SOURCE_AFTER_BIND_ROLE_PAYMENT, 10);
        if (cursor >= 2)
            wl_evaluation_control_test_source_observation_cancel_at =
                cursor ==
                2 ? WL_EVALUATION_CONTROL_TEST_SOURCE_READY_PARKED_OPEN :
                WL_EVALUATION_CONTROL_TEST_SOURCE_READY_PARKED_RELEASE;
        if (cursor == 0) {
            /* The main thread attaches this thread's standby at cursor 1.
             * The dispatch stop there proves the attached BIND was reached. */
            foreign_step_t call = {.session = session};
            wl_thread_t thread;
            CHECK(!wl_thread_create(&thread, foreign_step, &call)
                && !wl_thread_join(&thread) && call.result == EAGAIN);
        } else CHECK(wl_session_step(session) == EAGAIN);
        wl_evaluation_control_report_t bank;
        CHECK(!wl_session_test_source_pending_report(session, &bank)
            && bank.consumed == 10 && !bank.result);
        if (cursor >= 2) check_binding_parked_stop(session, offer, cursor + 1);
        else if (cursor == 1)
            CHECK(!wl_session_test_source_ready_context_rejections(session,
                true));
    }

    check_binding_stop(session, control, offer,
        WL_SESSION_SOURCE_METADATA_ROLE_COUNT,
        WL_EVALUATION_CONTROL_TEST_SOURCE_BIND_DISPATCH, 0);
    for (unsigned checkpoint =
        WL_EVALUATION_CONTROL_TEST_SOURCE_AFTER_BIND_COMPLETE_HEADER;
        checkpoint <=
        WL_EVALUATION_CONTROL_TEST_SOURCE_AFTER_BIND_COMPLETE_CONSTRUCTOR;
        ++checkpoint)
        check_binding_stop(session, control, offer,
            WL_SESSION_SOURCE_METADATA_ROLE_COUNT, checkpoint, 0);
    wl_evaluation_control_report_t bank;
    CHECK(wl_session_step(session) == EAGAIN && !offer->ordinary_bind_root
        && !wl_columnar_session_test_metadata_bind_view(
            (wl_col_session_t *)session, view) && view[0] == 2
        && view[1] == WL_SESSION_SOURCE_METADATA_ROLE_COUNT
        && !view[3] && !view[4] && !view[5]
        && !wl_session_test_source_pending_report(session, &bank)
        && bank.attempt_id == 1 && !bank.consumed && !bank.result);
    /* Completing BIND owns a genuine zero-paid successor until Original
     * entry. The next actor may differ, as for the preceding BIND roles. */
    CHECK(!wl_session_test_source_ready_context_rejections(session, true));
    wl_evaluation_control_test_source_observation_cancel_at =
        WL_EVALUATION_CONTROL_TEST_SOURCE_ORIGINAL_ENTRY_DISPATCH;
    foreign_step_t call = {.session = session};
    wl_thread_t thread;
    CHECK(!wl_thread_create(&thread, foreign_step, &call)
        && !wl_thread_join(&thread) && call.result == EAGAIN
        && !wl_evaluation_control_test_source_observation_cancel_at
        && !wl_evaluation_control_active_attempt_id(control)
        && !wl_columnar_session_test_metadata_bind_view(
            (wl_col_session_t *)session, view)
        && view[0] == 2 && view[1] == WL_SESSION_SOURCE_METADATA_ROLE_COUNT
        && !view[3] && !view[4] && !view[5]
        && !offer->ordinary_bind_root
        && !wl_session_test_source_pending_report(session, &bank)
        && !bank.consumed && bank.result == WL_EVALUATION_CONTROL_CANCELLED
        && bank.stop_reason == WL_EVALUATION_CONTROL_CANCELLED
        && !wl_session_test_source_pending_reset_cancel(session, &bank));
    puts("original_entry dispatch stop0; Original not begun; BIND complete");
}

static void
check_original_entry_observations(unsigned heads, bool observed)
{
    for (unsigned cut = WL_EVALUATION_CONTROL_ORIGINAL_ENTRY_BEGIN;
        cut <= WL_EVALUATION_CONTROL_ORIGINAL_ENTRY_WORK; ++cut) {
        wirelog_error_t error;
        wirelog_program_t *program = wirelog_parse_string(programs[heads - 1],
                &error);
        wl_plan_t *plan = NULL;
        wl_session_t *session = NULL;
        wl_evaluation_control_t *control = NULL;
        CHECK(program && !wl_plan_from_program(program, &plan)
            && !wl_evaluation_control_create(0, &control));
        wl_columnar_memory_resolution_t memory = {
            .budget_bytes = WL_COLUMNAR_MEMORY_MIN_BUDGET,
            .usable_bytes = WL_COLUMNAR_MEMORY_MIN_BUDGET,
            .mode = WL_COLUMNAR_MEMORY_MODE_ENFORCING
        };
        wl_columnar_memory_governor_ref_t *governor =
            wl_columnar_memory_governor_ref_create(&memory);
        CHECK(governor);
        wl_session_options_t options;
        wl_session_options_init(&options);
        options.evaluation_control = control;
        options.memory_governor = governor;
        CHECK(!wl_session_create_with_options(wl_backend_columnar(), plan, 1,
            &options, &session) && !session->source_c1_admission
            && !wl_session_load_facts(session, program));
        events_t actual = {.heads = heads};
        if (observed) wl_session_set_delta_cb(session, event, &actual);
        wl_evaluation_control_test_original_entry_cancel_at = cut;
        int rc = EAGAIN;
        for (unsigned calls = 0; rc == EAGAIN && calls < 20000; ++calls)
            rc = wl_session_step(session);
        wl_evaluation_control_report_t stopped;
        CHECK(rc == WL_EVALUATION_CONTROL_CANCELLED
            && !wl_evaluation_control_test_original_entry_cancel_at
            && !wl_evaluation_control_active_attempt_id(control)
            && !wl_evaluation_control_report(control, &stopped)
            && stopped.attempt_id == 1 && !stopped.consumed
            && stopped.stop_reason == WL_EVALUATION_CONTROL_CANCELLED
            && stopped.result == WL_EVALUATION_CONTROL_CANCELLED);
        for (unsigned i = 0; i < heads; ++i) {
            col_rel_t *relation = session_find_rel((wl_col_session_t *)session,
                    head_name(heads, i));
            CHECK((!relation || !relation->nrows) && !actual.rows[i]);
        }
        CHECK(!wl_evaluation_control_reset(control));
        drain(session);
        wl_evaluation_control_report_t completed;
        CHECK(!wl_evaluation_control_report(control, &completed)
            && completed.attempt_id == 2 && completed.consumed
            && !completed.result && !completed.stop_reason);
        for (unsigned i = 0; i < heads; ++i) {
            col_rel_t *relation = session_find_rel((wl_col_session_t *)session,
                    head_name(heads, i));
            CHECK(relation && relation->nrows == 2 && actual.rows[i] ==
                (observed ? 3u : 0u));
        }
        CHECK(!wl_session_step(session));
        wl_session_destroy(session);
        wl_evaluation_control_release(control);
        wl_plan_free(plan);
        wirelog_program_free(program);
        CHECK(!wl_columnar_memory_reserved(wl_columnar_memory_governor_ref_get(
                governor))
            && wl_columnar_memory_governor_ref_is_sole(governor));
        wl_columnar_memory_governor_ref_release(governor);
        printf(
            "original_entry heads%u observer%d cut%u: actual attempt1 cancel0/no publication; retry2 complete\n",
            heads, observed, cut);
    }
}

static void
run(unsigned heads, bool observed, bank_stop_t stop, bool stop_status)
{
    bool live_report_stop = stop == BANK_LIVE_MAIN_REPORT_RETURN;
    if (live_report_stop) stop = BANK_HEALTHY;
    unsigned live_finish_cancel_at = 0;
    if (stop == BANK_LIVE_MAIN_FINISH_RETURN)
        live_finish_cancel_at =
            WL_EVALUATION_CONTROL_TEST_SOURCE_READY_MAIN_RETURN;
    else if (stop == BANK_LIVE_MAIN_PARKED_OPEN)
        live_finish_cancel_at =
            WL_EVALUATION_CONTROL_TEST_SOURCE_READY_PARKED_OPEN;
    else if (stop == BANK_LIVE_MAIN_PARKED_RELEASE)
        live_finish_cancel_at =
            WL_EVALUATION_CONTROL_TEST_SOURCE_READY_PARKED_RELEASE;
    if (live_finish_cancel_at) stop = BANK_HEALTHY;
    wirelog_error_t error;
    wirelog_program_t *program = wirelog_parse_string(programs[heads - 1],
            &error);
    wl_plan_t *plan = NULL;
    wl_session_t *session = NULL, *reference = NULL;
    wl_evaluation_control_t *control = NULL;
    CHECK(program && !wl_plan_from_program(program, &plan)
        && plan->stratum_count == 1 && plan->strata[0].is_recursive
        && plan->strata[0].relation_count == heads
        && !wl_evaluation_control_create(0, &control));
    wl_columnar_memory_resolution_t memory = {
        .budget_bytes = WL_COLUMNAR_MEMORY_MIN_BUDGET,
        .usable_bytes = WL_COLUMNAR_MEMORY_MIN_BUDGET,
        .mode = WL_COLUMNAR_MEMORY_MODE_ENFORCING
    };
    wl_columnar_memory_governor_ref_t *governor =
        wl_columnar_memory_governor_ref_create(&memory);
    CHECK(governor);
    wl_session_options_t options;
    wl_session_options_init(&options);
    options.evaluation_control = control;
    options.memory_governor = governor;
    CHECK(!wl_session_create_with_options(wl_backend_columnar(), plan, 1,
        &options, &session)
        && !session->source_c1_admission
        && !wl_session_create(wl_backend_columnar(), plan, 1, &reference)
        && !wl_session_load_facts(session, program)
        && !wl_session_load_facts(reference, program));
    events_t actual = {.heads = heads}, expected = actual;
    if (observed) {
        wl_session_set_delta_cb(session, event, &actual);
        wl_session_set_delta_cb(reference, event, &expected);
    }
    if (stop == BANK_HEALTHY) check_binding_completion(session, control);
    drain(session);
    CHECK(!wl_session_step(reference));
    for (unsigned i = 0; i < heads; i++)
        CHECK(actual.rows[i] == (observed ? 3u : 0u)
            && expected.rows[i] == actual.rows[i]);
    memset(actual.rows, 0, sizeof(actual.rows));
    memset(expected.rows, 0, sizeof(expected.rows));
    const int64_t row = wl_intern_put(plan->intern, "fresh");
    CHECK(row == 2 && !wl_session_insert(session, "input", &row, 1, 1)
        && !wl_session_insert(reference, "input", &row, 1, 1));

    trace_t trace = {.session = session, .original = control, .stop = stop};
    trace.live_finish_cancel_at = live_finish_cancel_at;
    trace.live_report_stop = live_report_stop;
    current = &trace;
    if (stop_status_original) {
        if (stop_status_birth)
            wl_session_test_source_status_birth = cancel_status_birth;
        else if (stop_status_transport)
            wl_session_test_source_status_transport = cancel_status_transport;
        else
            wl_columnar_session_test_source_host_retirement =
                cancel_status_retirement;
        int rc = EAGAIN;
        for (unsigned turn = 0; rc == EAGAIN && turn < 20000; ++turn)
            rc = wl_session_step(session);
        wl_columnar_session_test_source_host_retirement = NULL;
        wl_session_test_source_status_birth = NULL;
        wl_session_test_source_status_transport = NULL;
        wl_evaluation_control_report_t report;
        CHECK(status_cancelled && rc == WL_EVALUATION_CONTROL_CANCELLED
            && !wl_evaluation_control_active_attempt_id(control)
            && !wl_evaluation_control_report(control, &report)
            && report.attempt_id == status_original_id
            && report.consumed == status_original_work
            && report.result == WL_EVALUATION_CONTROL_CANCELLED
            && report.stop_reason == WL_EVALUATION_CONTROL_CANCELLED
            && !actual.rows[0] && !actual.rows[1]
            && !wl_evaluation_control_reset(control));
    }
    wl_session_test_issued_metadata = issued;
    wl_session_test_before_issued_open = before_issued_open;
    wl_session_test_issued_claim_bound = claim_bound;
    wl_columnar_session_test_main_action_begun = main_begin;
    wl_columnar_session_test_main_rebegin_observed = main_rebegin_observed;
    wl_columnar_session_test_main_action_advanced = main_advance;
    wl_columnar_session_test_main_report_finished = main_report;
    wl_columnar_session_test_terminal_advanced = terminal_advance;
    wl_columnar_session_test_completed_rebegin_native =
        completed_rebegin_native;
    wl_columnar_session_test_terminal_finance_phase = terminal_finance;
    if (stop_status) {
        wl_columnar_session_test_source_host_retirement =
            cancel_status_retirement;
        wl_evaluation_control_test_status_close_paid = cancel_paid_status;
    }
    drain(session);
    wl_columnar_session_test_source_host_retirement = NULL;
    wl_evaluation_control_test_status_close_paid = NULL;
    CHECK(status_cancelled == (stop_status || stop_status_original));
    wl_session_test_issued_metadata = NULL;
    wl_session_test_before_issued_open = NULL;
    wl_session_test_issued_claim_bound = NULL;
    wl_columnar_session_test_main_action_begun = NULL;
    wl_columnar_session_test_main_rebegin_observed = NULL;
    wl_columnar_session_test_main_action_advanced = NULL;
    wl_columnar_session_test_main_report_finished = NULL;
    wl_columnar_session_test_terminal_advanced = NULL;
    wl_columnar_session_test_completed_rebegin_native = NULL;
    wl_columnar_session_test_terminal_finance_phase = NULL;
    current = NULL;

    wl_columnar_session_test_completed_view_t completed;
    wl_session_test_completed_pin_t pin;
    wl_evaluation_control_report_t result;
    CHECK(!wl_evaluation_control_active_attempt_id(control)
        && !wl_evaluation_control_report(control, &result)
        && result.attempt_id && result.consumed && !result.result
        && !result.stop_reason && !result.execution_status &&
        !result.cleanup_status
        && !wl_session_test_completed_pin_view(session, &pin)
        && !pin.selected && !pin.active_operations
        && !wl_columnar_session_test_completed_view((wl_col_session_t *)session,
        &completed)
        && !completed.phase && !completed.transaction_present
        && !completed.main_pending && !completed.parent_pending
        && wl_test_completed_step_report_equal(&completed.report, &result)
        && completed.operation_identity == trace.operation
        && completed.ack_paid && completed.ack_prepared);
    bool issued_refused = trace.refused && stop != BANK_BEFORE_OPEN
        && !stops_in_take(stop) && !stops_in_parked_ready(stop)
        && !stops_in_parked_issue(stop);
    CHECK(trace.called && trace.foreign_checked
        && trace.source_work == 29 * (trace.called - issued_refused)
        + (issued_refused ? trace.cancelled_work : 0)
        && trace.begun && trace.consume_actions == 1
        && trace.main_tuple_finishes
        && trace.main_tuple_finishes == trace.main_tuple_reports
        && trace.phase_count[WL_COLUMNAR_SESSION_FINANCE_CLOSE_CONSUME] ==
        (stop == BANK_BEFORE_CONSUME || stop == BANK_AFTER_GROUP0
        || stop == BANK_AFTER_BINDING ||
        (stop >= BANK_AFTER_TUPLE_ROUTE && stop <= BANK_AFTER_ACTION_SELECT)
        || stops_in_claim(stop)
        ? 2u : 1u)
        && trace.phase_count[WL_COLUMNAR_SESSION_FINANCE_CLOSE_OBSERVED] ==
        (unsigned)(stop == BANK_AFTER_CONSUME || stops_after_close(stop))
        && trace.phase_count[WL_COLUMNAR_SESSION_FINANCE_CLOSE_FINISH]
        == trace.phase_count[WL_COLUMNAR_SESSION_FINANCE_CLOSE_REPORT]
        && !trace.main_id && trace.begun == trace.advanced
        && trace.begun == trace.reports && trace.reserve_reports == 1
        && trace.terminal_actions &&
        trace.terminal_actions == trace.terminal_reports
        && !trace.terminal_id);
    CHECK(trace.armed == (stop != BANK_HEALTHY)
        && trace.refused == trace.armed && trace.reset == trace.armed);
    CHECK(trace.foreign_ready_checked == (stop == BANK_HEALTHY));
    CHECK(trace.live_finish_checked == (live_finish_cancel_at != 0));
    CHECK(trace.live_report_checked == live_report_stop
        && trace.live_report_next_native == live_report_stop
        && !trace.live_report_next_pending);
    CHECK(trace.main_rebegin_checked == (stop == BANK_HEALTHY ? 13u : 0u));
    CHECK(trace.main_rebegin_final_checked == (stop == BANK_HEALTHY));
    if (stop == BANK_HEALTHY) CHECK(trace.main_rebegin_observed == 12u);
    CHECK(trace.handoff_preconsume_checked ==
        (stop == BANK_HEALTHY ? 15u : 0u));
    CHECK(trace.completed_rebegin_checked == (stop == BANK_HEALTHY ? 9u : 0u));
    CHECK(trace.completed_rebegin_native);
    CHECK(trace.parked_issue_checked ==
        (stop == BANK_HEALTHY || stops_in_parked_issue(stop))
        && !trace.parked_issue);
    if (stop == BANK_HEALTHY) CHECK(trace.native_entries &&
            trace.native_cycles);
    if (trace.armed)
        CHECK(wl_test_completed_step_report_equal(&trace.committed_original,
            &result));
    CHECK(!wl_session_step(reference));
    for (unsigned i = 0; i < heads; i++) {
        const char *name = head_name(heads, i);
        col_rel_t *a = session_find_rel((wl_col_session_t *)session, name);
        col_rel_t *b = session_find_rel((wl_col_session_t *)reference, name);
        CHECK(a && b && a->ncols == 1 && b->ncols == 1
            && a->column_types[0] == WIRELOG_TYPE_STRING
            && b->column_types[0] == WIRELOG_TYPE_STRING
            && a->nrows == 3 && b->nrows == 3);
        for (int64_t j = 0; j < 3; j++)
            CHECK(a->columns[0][j] == j && b->columns[0][j] == j);
        CHECK(actual.rows[i] == (observed ? 4u : 0u)
            && expected.rows[i] == actual.rows[i]);
    }
    CHECK(!wl_session_step(session));
    wl_session_destroy(session);
    wl_session_destroy(reference);
    wl_evaluation_control_release(control);
    wl_plan_free(plan);
    wirelog_program_free(program);
    CHECK(!wl_columnar_memory_reserved(wl_columnar_memory_governor_ref_get(
            governor))
        && wl_columnar_memory_governor_ref_is_sole(governor));
    wl_columnar_memory_governor_ref_release(governor);
    printf(
        "string_source heads%u observer%d stop%u issued%u main%u terminal%u refused%llu consume%u roles",
        heads, observed, stop, trace.called, trace.reports,
        trace.terminal_reports,
        (unsigned long long)trace.cancelled_work, trace.consume_actions);
    for (unsigned i = 0; i < WL_SESSION_SOURCE_METADATA_ROLE_COUNT; i++)
        printf(" %u", trace.role_count[i]);
    printf(" phases");
    for (unsigned i = 0; i < 8; i++) printf(" %u", trace.phase_count[i]);
    printf(" live_finish%d", trace.live_finish_checked);
    printf(" live_report%d next_native%d", trace.live_report_checked,
        trace.live_report_next_native);
    puts(" passed");
}

int
main(int argc, char *argv[])
{
    CHECK(argc == 3 || argc == 4);
    unsigned heads = (unsigned)strtoul(argv[1], NULL, 10);
    unsigned observed = (unsigned)strtoul(argv[2], NULL, 10);
    if (argc == 4 && !strcmp(argv[3], "ack_dispatch"))
        ack_cancel_at =
            WL_EVALUATION_CONTROL_TEST_SOURCE_COMPLETED_ACK_DISPATCH;
    if (argc == 4 && !strcmp(argv[3], "ack_prepare"))
        ack_cancel_at = WL_EVALUATION_CONTROL_TEST_SOURCE_COMPLETED_ACK_PREPARE;
    if (argc == 4 && !strcmp(argv[3], "ack_commit"))
        ack_cancel_at = WL_EVALUATION_CONTROL_TEST_SOURCE_COMPLETED_ACK_COMMIT;
    if (argc == 4 && !strcmp(argv[3], "ack_inert"))
        ack_cancel_at =
            WL_EVALUATION_CONTROL_TEST_SOURCE_READY_VALIDATION_ACK_INERT;
    bool stop_status = argc == 4 && !strcmp(argv[3], "status_retire");
    stop_status_receipt = argc == 4 && !strcmp(argv[3], "status_receipt");
    stop_status_ack = argc == 4 && !strcmp(argv[3], "status_ack");
    stop_status_birth = argc == 4 && !strcmp(argv[3], "status_birth");
    stop_main_classifier = argc == 4 && !strcmp(argv[3], "main_classifier");
    const char transport_mode[] = "status_transport_";
    if (argc == 4 && !strncmp(argv[3], transport_mode,
        sizeof(transport_mode) - 1)) {
        const char *number = argv[3] + sizeof(transport_mode) - 1;
        unsigned cut = (unsigned)strtoul(number, NULL, 10);
        CHECK(cut >= WL_SESSION_SOURCE_STATUS_AFTER_MODE &&
            cut <= WL_SESSION_SOURCE_STATUS_BEFORE_RELEASE);
        stop_status_transport = (wl_session_source_status_cut_t)cut;
    }
    stop_status_original = stop_status_receipt || stop_status_ack ||
        stop_status_birth || stop_status_transport ||
        (argc == 4 && !strcmp(argv[3], "status_original"));
    unsigned stop = argc == 4 && !stop_status && !stop_status_original &&
        !ack_cancel_at
        ? (unsigned)strtoul(argv[3], NULL, 10) : 0;
    CHECK((heads == 1 || heads == 2) && observed <= 1 &&
        stop <= BANK_LIVE_MAIN_REPORT_RETURN
        && ((!stop_status && !stop_status_original) || heads == 2));
    if (!stop && !stop_status && !stop_status_original && !stop_main_classifier)
        check_original_entry_observations(heads, observed != 0);
    run(heads, observed != 0, (bank_stop_t)stop, stop_status);
    CHECK(ack_cancel_checked == (ack_cancel_at != 0));
    return 0;
}
