/* Production session selection, without manual prepared API calls. */
#include "../wirelog/columnar/internal.h"
#include "../wirelog/exec_plan_gen.h"
#include "../wirelog/intern.h"
#include "../wirelog/session.h"
#include "../wirelog/session_options.h"
#include "../wirelog/thread.h"
#include "../wirelog/wirelog.h"
#include <errno.h>
#include <inttypes.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#define CHECK(x) do { if (!(x)) { fprintf(stderr, "%s:%d: %s\n", \
                                      __FILE__, __LINE__, #x); abort(); \
                      } } while (0)

static unsigned publication_heads, finish_heads, acknowledgments;
static unsigned ended_finish_heads;
static unsigned funding_injections;

static uint64_t
grant_limit(const wl_col_session_t *session,
    wl_columnar_eval_serial_framed_host_action_t action, uint64_t limit)
{
    if (action != WL_COLUMNAR_EVAL_SERIAL_FRAMED_ADVANCE
        || !session->cleanup_active || funding_injections == 24
        || !wl_columnar_eval_stack_auto_present(session->cleanup_active))
        return limit;
    static const uint64_t short_limits[] = {383, 511, 703, 895, 1023, 1151};
    CHECK(!session_find_rel((wl_col_session_t *)session, "output"));
    return short_limits[funding_injections++ % 6];
}

typedef struct {
    int64_t rows[8][3];
    int differences[8];
    unsigned count;
} capture_t;

static void
on_delta(const char *name, const int64_t *row, uint32_t width, int difference,
    void *data)
{
    if (strcmp(name, "output")) return;
    capture_t *capture = data;
    CHECK(width == 3 && capture->count < 8);
    memcpy(capture->rows[capture->count], row, sizeof(capture->rows[0]));
    capture->differences[capture->count++] = difference;
}

static void
on_tuple(const char *name, const int64_t *row, uint32_t width, void *data)
{
    on_delta(name, row, width, 1, data);
}

static int
drive(wl_session_t *session, bool snapshot, capture_t *capture)
{
    int result = EAGAIN;
    for (unsigned turn = 0; result == EAGAIN && turn < 1000000; ++turn)
        result = snapshot ? wl_session_snapshot(session, on_tuple, capture)
            : wl_session_step(session);
    return result;
}

void
wl_columnar_memory_test_hook(wl_columnar_memory_reservation_t *token,
    unsigned phase)
{
    (void)token;
    (void)phase;
}

static void
prepared_checkpoint(wl_columnar_eval_stack_unary_prepared_t *p)
{
    if (p->phase == WL_COLUMNAR_EVAL_STACK_PREPARED_JOIN_HEAD)
        ++publication_heads;
    if (p->phase == WL_COLUMNAR_EVAL_STACK_PREPARED_FINISH_HEAD) {
        ++finish_heads;
        const wl_columnar_eval_plan_numeric_attempt_t *n = p->numeric_owner;
        CHECK(n && n->frame == p->frame && n->session == p->session
            && n->control == p->control && n->attempt_id == p->attempt_id
            && n->cursor < n->end
            && p->operation == &n->plan->ops[n->cursor]);
        if (wl_evaluation_control_active_attempt_id(p->control)
            != p->attempt_id) {
            CHECK(n->semantic_result == WL_EVALUATION_CONTROL_CANCELLED
                || n->semantic_result == WL_EVALUATION_CONTROL_WORK_LIMIT);
            ++ended_finish_heads;
        }
    }
    if (p->phase == WL_COLUMNAR_EVAL_STACK_PREPARED_ACK_READY)
        ++acknowledgments;
}

static void
test_generated(bool snapshot, bool observed, bool empty)
{
    const char *text = ".decl a(k:int64,x:int64)\n"
        ".decl b(k:int64,t:int64,y:int64)\n"
        ".decl c(t:int64,z:int64)\n"
        ".decl output(x:int64,y:int64,z:int64)\n"
        "output(x,y,z) :- a(k,x), b(k,t,y), c(t,z).\n";
    wirelog_error_t error;
    wirelog_program_t *program = wirelog_parse_string(text, &error);
    wl_plan_t *plan = NULL;
    CHECK(program && !wl_plan_from_program(program, &plan));
    unsigned joins = 0;
    for (unsigned s = 0; s < plan->stratum_count; ++s)
        for (unsigned r = 0; r < plan->strata[s].relation_count; ++r)
            for (unsigned o = 0; o < plan->strata[s].relations[r].op_count;
                ++o){
                wl_plan_op_type_t op = plan->strata[s].relations[r].ops[o].op;
                CHECK(op != WL_PLAN_OP_LFTJ);
                if (op == WL_PLAN_OP_JOIN) ++joins;
            }
    CHECK(joins == 2);
    wl_evaluation_control_t *control = NULL;
    CHECK(!wl_evaluation_control_create(0, &control));
    wl_session_options_t options;
    wl_session_options_init(&options);
    options.evaluation_control = control;
    wl_session_t *session = NULL, *raw = NULL;
    CHECK(!wl_session_create_with_options(wl_backend_columnar(), plan, 1,
        &options, &session));
    CHECK(!wl_session_create(wl_backend_columnar(), plan, 1, &raw));
    capture_t events = {0}, captured = {0};
    if (observed) wl_session_set_delta_cb(session, on_delta, &events);
    const int64_t a[] = {1, 10, 2, 20};
    const int64_t b[] = {1, 7, 100, 2, 8, 200};
    const int64_t c[] = {7, 1000, 8, 2000};
    wl_session_t *sessions[] = {session, raw};
    for (unsigned i = 0; i < 2; ++i) {
        CHECK(!wl_session_insert(sessions[i], "a", a, 2, 2));
        CHECK(!wl_session_insert(sessions[i], "b", b, 2, 3));
        if (!empty) CHECK(!wl_session_insert(sessions[i], "c", c, 2, 2));
    }
    publication_heads = finish_heads = acknowledgments = ended_finish_heads = 0;
    funding_injections = 0;
    wl_columnar_session_test_framed_grant_limit = grant_limit;
    wl_columnar_eval_stack_test_unary_prepared_checkpoint = prepared_checkpoint;
    int result = drive(session, snapshot, &captured);
    wl_columnar_session_test_framed_grant_limit = NULL;
    wl_columnar_eval_stack_test_unary_prepared_checkpoint = NULL;
    CHECK(!result && !drive(raw, false, NULL));
    col_rel_t *actual = session_find_rel((wl_col_session_t *)session, "output");
    col_rel_t *reference = session_find_rel((wl_col_session_t *)raw, "output");
    unsigned rows = empty ? 0u : 2u;
    CHECK(actual && reference && actual->nrows == rows && actual->ncols == 3
        && reference->nrows == rows && reference->ncols == 3
        && actual->schema_ok && reference->schema_ok);
    const int64_t literal[3][2] = {{10, 20}, {100, 200}, {1000, 2000}};
    for (unsigned column = 0; column < 3; ++column) {
        for (unsigned row = 0; row < rows; ++row) {
            CHECK(actual->columns[column][row] == literal[column][row]);
            CHECK(reference->columns[column][row] == literal[column][row]);
            if (snapshot) CHECK(captured.rows[row][column] ==
                    literal[column][row]);
            if (observed) CHECK(events.rows[row][column] ==
                    literal[column][row]);
        }
    }
    if (snapshot) CHECK(captured.count == rows);
    if (observed) CHECK(events.count == rows);
    for (unsigned row = 0; row < rows; ++row) {
        if (observed) CHECK(events.differences[row] == 1);
        if (snapshot) CHECK(captured.differences[row] == 1);
    }
    CHECK(publication_heads == 2 && finish_heads == 2 && acknowledgments == 4);
    CHECK(funding_injections == 24);
    unsigned delivered = events.count;
    CHECK(!drive(session, false, NULL) && events.count == delivered);
    if (!empty) {
        events.count = captured.count = 0;
        publication_heads = finish_heads = acknowledgments =
            ended_finish_heads = 0;
        CHECK(!wl_session_remove(session, "c", c, 1, 2));
        CHECK(!wl_session_remove(raw, "c", c, 1, 2));
        wl_columnar_eval_stack_test_unary_prepared_checkpoint =
            prepared_checkpoint;
        CHECK(!drive(session, snapshot, &captured));
        wl_columnar_eval_stack_test_unary_prepared_checkpoint = NULL;
        CHECK(!drive(raw, false, NULL));
        actual = session_find_rel((wl_col_session_t *)session, "output");
        reference = session_find_rel((wl_col_session_t *)raw, "output");
        CHECK(actual && reference && actual->nrows == 1 &&
            reference->nrows == 1);
        for (unsigned column = 0; column < 3; ++column) {
            CHECK(actual->columns[column][0] == literal[column][1]);
            CHECK(reference->columns[column][0] == literal[column][1]);
        }
        if (observed) {
            CHECK(events.count == 1 && events.differences[0] == -1);
            for (unsigned column = 0; column < 3; ++column)
                CHECK(events.rows[0][column] == literal[column][0]);
        }
        if (snapshot) {
            CHECK(captured.count == 1 && captured.differences[0] == 1);
            for (unsigned column = 0; column < 3; ++column)
                CHECK(captured.rows[0][column] == literal[column][1]);
        }
        CHECK(publication_heads == 2 && finish_heads == 2 &&
            acknowledgments == 4);
        delivered = events.count;
        CHECK(!drive(session, false, NULL) && events.count == delivered);
    }
    CHECK(!wl_session_try_destroy(&session) && !wl_session_try_destroy(&raw));
    wl_evaluation_control_release(control);
    wl_plan_free(plan);
    wirelog_program_free(program);
}

/* Prepared-initializer actions of the session parent. The hook sees every
 * automatic initializer action as its support is rebegun, numbers it within
 * its construction and records the step's route. A plan chooses what it
 * injects, once, at one action of one construction:
 *
 * - CANCEL requests an Original cancellation before the action;
 * - SHORT offers the action one one-short support;
 * - REFERENCE saturates the Original's reference count for that action alone.
 *
 * Independently, every action is first offered "refusals" one-short supports,
 * and the first "birth_faults" MAIN births fail, by allocation or, with
 * birth_mutex, by mutex initialization. With close, the session is destroyed
 * after a stop without another call; with successors, the completed session
 * also answers successor calls. */
enum {
    INIT_INJECT_NONE, INIT_INJECT_CANCEL, INIT_INJECT_SHORT,
    INIT_INJECT_REFERENCE
};

typedef struct {
    unsigned mode, construction, stage;
    unsigned refusals, paid_cut, claim_turns;
    unsigned birth_faults;
    bool birth_mutex, close, successors, stop_open;
    bool stop_before_finish, stop_after_finish;
} init_plan_t;

static init_plan_t init_plan;
static unsigned init_calls, init_constructions;
static unsigned init_index, init_target_calls, init_refused, init_left;
typedef struct {
    uint64_t debit;
    unsigned settled, deferred, retained, admit, clear, cancel, launch;
    unsigned samples, stops, cancelled_reports, lost_claims;
} init_ledger_t;

static init_ledger_t init_ledger;
static uint64_t init_offer_identity, init_offer_id;
static uint64_t init_launch_identity, init_launch_id;
static unsigned init_open_refused;
static wl_columnar_eval_stack_prepared_init_view_t init_before_stop;
static unsigned init_birth_faults;
static uint64_t init_references;
static bool init_injected, init_retry;
static wl_columnar_session_test_prepared_init_route_t init_route;
static unsigned init_route_count;
static bool init_route_mixed;
static unsigned init_births, init_births_active;

/* Refuse two consecutive ACK dispatches after each completed support.
 * The parent must neither repeat settlement nor borrow a new generation. */
static uint64_t init_support, init_support_id;
static unsigned init_settlements, init_ack_deferrals;
static unsigned init_finishes, init_seals;
static unsigned init_ack_trial, init_ack_verified;
static uint64_t init_observer_identity, init_observer_generation;
enum { INIT_ACK_SAMPLES = 23 };

static wl_columnar_eval_serial_framed_attempt_t *init_launch_ctx;
static unsigned init_launch_losses, init_finish_losses, init_finish_wins;

static void
init_launch_race(wl_evaluation_control_t *funding)
{
    wl_evaluation_control_test_retain_claim = NULL;
    CHECK(!wl_evaluation_control_retain(funding));
}

static void
init_launch_claim(wl_columnar_eval_serial_framed_attempt_t *ctx,
    wl_evaluation_control_t *funding, bool after, int result)
{
    CHECK(ctx->phase == WL_COLUMNAR_EVAL_SERIAL_FRAMED_CHILD
        && !ctx->pending_funding && !wl_evaluation_control_test_retain_claim);
    init_launch_ctx = ctx;
    wl_columnar_eval_stack_test_auto_observation_t view;
    CHECK(!wl_columnar_eval_stack_test_auto_observe(ctx->frame, ctx->session,
        &view) && !view.launch && !view.initializer_pending);
    bool finishing = view.committed && !view.finish && view.operation ==
        &ctx->plan->ops[ctx->child.cursor];
    unsigned *losses = finishing ? &init_finish_losses : &init_launch_losses;
    if (*losses >= 2) {
        if (finishing && after && !result) ++init_finish_wins;
        return;
    }
    if (!after) wl_evaluation_control_test_retain_claim = init_launch_race;
    else {
        CHECK(result == EAGAIN);
        wl_evaluation_control_release(funding);
        ++*losses;
    }
}

/* Move the observed reference count in both directions. Both strong
 * claims must lose, then the third succeeds against the original count. */
static wl_evaluation_control_t *init_claim_control;
static unsigned init_claims;
static void
init_contend(wl_evaluation_control_t *control)
{
    CHECK(control == init_claim_control);
    ++init_ledger.lost_claims;
    if (init_plan.claim_turns) {
        CHECK(++init_claims <= 3);
        CHECK(!wl_evaluation_control_retain(control));
        if (init_claims == 3) wl_evaluation_control_test_retain_claim = NULL;
        return;
    }
    if (!init_claims++) CHECK(!wl_evaluation_control_retain(control));
    else {
        CHECK(init_claims == 2);
        wl_evaluation_control_test_retain_claim = NULL;
        wl_evaluation_control_release(control);
    }
}

static void
init_finish(wl_evaluation_control_t *control, uint64_t id, bool sealed)
{
    CHECK(wl_evaluation_control_identity(control) == init_offer_identity
        && id == init_offer_id + 1);
    if (!sealed) {
        CHECK(init_finishes == init_seals && init_finishes == init_settlements
            && wl_evaluation_control_active_attempt_id(control) == id);
        ++init_finishes;
        if (init_plan.stop_before_finish)
            wl_evaluation_control_request_cancel(control);
    } else {
        CHECK(init_finishes == init_seals + 1 &&
            !wl_evaluation_control_active_attempt_id(control));
        ++init_seals;
        if (init_plan.stop_after_finish)
            wl_evaluation_control_request_cancel(control);
    }
}

/* The MAIN report stays frozen even if MAIN itself stopped. Bind each
 * observer report to the retained launch before the parent can drop it. */
static const char *init_ack_route;
static unsigned init_ack_commits;
static char init_ack_kind;

static void
init_ack_receipt(wl_col_session_t *session, int result)
{
    uint64_t id, launch, identity;
    wl_evaluation_control_t *main_support =
        wl_columnar_session_test_prepared_support(session, &id, &launch,
            &identity);
    wl_evaluation_control_t *observer = session->k3_emergency_grants[3];
    wl_evaluation_control_report_t paid, seen;
    CHECK(id == init_support_id && launch == init_launch_id &&
        identity == init_launch_identity &&
        wl_evaluation_control_identity(main_support) == init_support &&
        !wl_evaluation_control_active_attempt_id(main_support) &&
        !wl_evaluation_control_report(main_support, &paid) &&
        paid.attempt_id == id && paid.limit == 256 && paid.consumed == 256 &&
        paid.result == WL_EVALUATION_CONTROL_CANCELLED &&
        !paid.execution_status && !paid.cleanup_status);
    CHECK(wl_evaluation_control_identity(observer) == init_observer_identity &&
        init_observer_identity != identity &&
        init_observer_identity != init_support &&
        init_observer_identity != wl_evaluation_control_identity(
            session->base.evaluation_control) &&
        !wl_evaluation_control_active_attempt_id(observer) &&
        !wl_evaluation_control_report(observer, &seen) &&
        seen.attempt_id == init_observer_generation + 1 &&
        seen.limit == 1 && !seen.consumed && !seen.execution_status &&
        !seen.cleanup_status && seen.result == result &&
        (int)seen.stop_reason == result);
    init_observer_generation = seen.attempt_id;
}

static void
init_ack_committed(wl_col_session_t *session)
{
    init_ack_receipt(session, 0);
    ++init_ack_commits;
    CHECK(init_ack_commits == init_settlements);
    printf("ACK %s %s %u %c generation %" PRIu64 "\n", init_ack_route,
        init_plan.close ? "close" : init_plan.mode == INIT_INJECT_CANCEL ?
        "retry" : "ok", init_ack_commits, init_ack_kind,
        init_observer_generation);
    init_support = init_support_id = 0;
}

static bool
init_ack(wl_col_session_t *session, uint64_t support, uint64_t id,
    bool retry)
{
    wl_columnar_eval_stack_prepared_init_view_t view;
    CHECK(!wl_columnar_eval_stack_auto_initializer_inspect(
            session->cleanup_active, session, &view));
    CHECK(view.action_pending && view.performed && support && id
        && view.support_identity == support && view.support_id == id);
    if (!retry) {
        CHECK(!init_support && !init_support_id);
        uint64_t current, launch, identity;
        wl_evaluation_control_t *main_support =
            wl_columnar_session_test_prepared_support(session, &current,
                &launch, &identity);
        wl_evaluation_control_report_t report;
        bool paid_stop = false;
        if (init_plan.claim_turns && init_claim_control) {
            CHECK(init_claims == 3 && !wl_evaluation_control_test_retain_claim
                && view.phase == WL_COLUMNAR_EVAL_STACK_PREPARED_INIT_CLAIM
                && !view.physical_published && !view.physical_cancelled);
            for (unsigned k = 0; k < 3; ++k)
                wl_evaluation_control_release(init_claim_control);
            init_claim_control = NULL;
        }
        if (init_plan.paid_cut) {
            unsigned expected = 5;
            if (view.action == WL_COLUMNAR_EVAL_STACK_PREPARED_INIT_ADMIT) {
                CHECK(init_claims == 2 && init_claim_control ==
                    session->base.evaluation_control);
                init_claim_control = NULL;
                expected += 3;
            } else if (view.action ==
                WL_COLUMNAR_EVAL_STACK_PREPARED_INIT_CANCEL &&
                view.physical_cancelled) ++expected;
            CHECK(wl_columnar_eval_stack_test_paid_samples == expected);
            init_ledger.samples += wl_columnar_eval_stack_test_paid_samples;
            init_ledger.stops += wl_columnar_eval_stack_test_paid_stops;
            paid_stop = init_plan.paid_cut <= expected;
            CHECK(wl_columnar_eval_stack_test_paid_stops ==
                (paid_stop ? expected - init_plan.paid_cut + 1u : 0u));
        }
        CHECK(support == init_offer_identity && id == init_offer_id + 1
            && current == id && launch == init_launch_id
            && identity == init_launch_identity
            && wl_evaluation_control_identity(main_support) == support
            && !wl_evaluation_control_active_attempt_id(main_support)
            && !wl_evaluation_control_report(main_support, &report)
            && report.attempt_id == id && !report.execution_status
            && !report.cleanup_status
            && report.result == (init_plan.stop_before_finish || paid_stop ?
            WL_EVALUATION_CONTROL_CANCELLED : 0)
            && (int)report.stop_reason == report.result
            && report.limit == 256 && report.consumed == 256);
        if (report.result == WL_EVALUATION_CONTROL_CANCELLED)
            ++init_ledger.cancelled_reports;
        init_ledger.debit += report.consumed;
        if (view.action == WL_COLUMNAR_EVAL_STACK_PREPARED_INIT_ADMIT)
            ++init_ledger.admit;
        if (view.action == WL_COLUMNAR_EVAL_STACK_PREPARED_INIT_CLEAR)
            ++init_ledger.clear;
        if (view.action == WL_COLUMNAR_EVAL_STACK_PREPARED_INIT_CANCEL)
            ++init_ledger.cancel;
        if (view.launch_consumed) {
            CHECK(view.action ==
                WL_COLUMNAR_EVAL_STACK_PREPARED_INIT_CANCELLED);
            ++init_ledger.launch;
        }
        init_ack_kind = view.launch_consumed ? 'L' :
            view.physical_published ? 'P' : 'A';
        init_ack_trial = 0;
        init_support = support; init_support_id = id;
        ++init_settlements;
        return false;
    }
    CHECK(init_support == support && init_support_id == id);
    if (init_ack_deferrals < 2u * init_settlements) {
        /* Run the real settled request and consuming proof with the wrong
         * launch disposition. The next attempt must see this same ACK. */
        CHECK(wl_columnar_session_test_prepared_stale_ack(session) == EINVAL);
        if (init_plan.claim_turns) init_ack_receipt(session, 0);
        ++init_ack_deferrals;
        return true;
    }
    /* Retry exactly the same completed MAIN. Lose
     * every live observation and the final settlement in turn. */
    if (init_plan.claim_turns && (init_settlements == 1 ||
        view.physical_published || view.launch_consumed)) {
        CHECK(!wl_evaluation_control_test_finance_birth_fail);
        CHECK(!wl_columnar_eval_stack_test_ack_finish_cancel);
        if (init_ack_trial) {
            init_ack_receipt(session, WL_EVALUATION_CONTROL_CANCELLED);
            unsigned expected = init_ack_trial;
            if (expected > INIT_ACK_SAMPLES) expected = INIT_ACK_SAMPLES;
            CHECK(wl_columnar_eval_stack_test_init_samples == expected);
        }
        wl_columnar_eval_stack_test_init_samples = 0;
        wl_columnar_eval_stack_test_init_cancel_at = 0;
        ++init_ack_trial;
        if (init_ack_trial <= INIT_ACK_SAMPLES)
            wl_columnar_eval_stack_test_init_cancel_at = init_ack_trial;
        else if (init_ack_trial == INIT_ACK_SAMPLES + 1) {
            wl_columnar_eval_stack_test_init_cancel_at = INIT_ACK_SAMPLES + 1;
            wl_columnar_eval_stack_test_ack_finish_cancel = true;
        } else ++init_ack_verified;
        if (init_ack_trial <= INIT_ACK_SAMPLES + 1) return false;
    }
    if (!init_plan.claim_turns) init_support = init_support_id = 0;
    return false;
}

/* A MAIN financier born for the prepared parent, counted with whether the
 * Original already had an active attempt at that birth. */
static void
init_main_birth(const wl_col_session_t *session, bool after,
    wl_evaluation_control_t *born, uint64_t id, uint64_t identity,
    int protocol)
{
    (void)id; (void)identity;
    if (!after) {
        CHECK(!wl_evaluation_control_test_finance_birth_fail);
        if (init_birth_faults < init_plan.birth_faults) {
            ++init_birth_faults;
            wl_evaluation_control_test_finance_birth_fail =
                init_plan.birth_mutex ? 2u : 1u;
        }
        return;
    }
    CHECK(!wl_evaluation_control_test_finance_birth_fail);
    if (!born || protocol) return;
    ++init_births;
    if (wl_evaluation_control_active_attempt_id(
            session->base.evaluation_control)) ++init_births_active;
}

static uint64_t
init_limit(const wl_col_session_t *session,
    const wl_columnar_session_test_prepared_init_route_t *route,
    uint64_t limit)
{
    CHECK(limit == WL_COLUMNAR_EVAL_STACK_PREPARED_INIT_ACTION_WORK);
    CHECK(!wl_evaluation_control_test_source_observation_cancel_at);
    wl_columnar_eval_stack_prepared_init_view_t view;
    CHECK(!wl_columnar_eval_stack_auto_initializer_inspect(
            session->cleanup_active, session, &view));
    wl_evaluation_control_t *original = session->base.evaluation_control;
    uint64_t id, launch_id, launch_identity;
    wl_evaluation_control_t *main_support =
        wl_columnar_session_test_prepared_support(session, &id, &launch_id,
            &launch_identity);
    CHECK(launch_identity && launch_id && main_support);
    if (init_plan.claim_turns && view.physical_cancelled) {
        /* A saved CHILD pointer must not consume a cancelled launch.
         * Its distinct paid disposition and ACK still belong to MAIN. */
        CHECK(init_launch_ctx && init_launch_ctx->frame ==
            session->cleanup_active);
        bool consumed = true;
        CHECK(wl_columnar_eval_stack_auto_consume(init_launch_ctx, 0,
            main_support, id, false, &consumed) == EBUSY && !consumed);
    }
    if (!init_retry && view.phase ==
        WL_COLUMNAR_EVAL_STACK_PREPARED_INIT_CAPTURE) {
        init_launch_id = launch_id;
        init_launch_identity = launch_identity;
    }
    CHECK(launch_identity == init_launch_identity &&
        launch_id == init_launch_id);
    if (init_retry) {
        wl_evaluation_control_report_t report;
        CHECK(wl_evaluation_control_identity(main_support) ==
            init_offer_identity && id == init_offer_id + 1
            && !wl_evaluation_control_active_attempt_id(main_support)
            && !wl_evaluation_control_report(main_support, &report)
            && report.attempt_id == id && !report.consumed
            && report.limit == limit - (init_plan.stop_open ? 0u : 1u)
            && report.result == (init_plan.stop_open ?
            WL_EVALUATION_CONTROL_CANCELLED :
            WL_EVALUATION_CONTROL_WORK_LIMIT));
        CHECK(launch_id && launch_id == init_launch_id && !view.action_pending
            && !view.performed && view.phase == init_before_stop.phase
            && view.original_id == init_before_stop.original_id
            && view.target == init_before_stop.target
            && view.cursor == init_before_stop.cursor
            && view.launch_consumed == init_before_stop.launch_consumed);
        ++init_ledger.retained;
        if (init_plan.stop_open) ++init_open_refused;
    }
    init_offer_identity = wl_evaluation_control_identity(main_support);
    init_offer_id = id;
    if (init_references) {
        uint64_t seeded = 0;
        CHECK(!wl_evaluation_control_test_seed_references(original,
            init_references, &seeded) && seeded == UINT32_MAX);
        init_references = 0;
    }
    if (init_retry) CHECK(!wl_columnar_eval_stack_test_paid_samples);
    if (init_retry) init_retry = false;
    else {
        if (view.phase == WL_COLUMNAR_EVAL_STACK_PREPARED_INIT_CAPTURE) {
            ++init_constructions;
            init_index = 0;
        } else ++init_index;
        init_left = init_plan.refusals;
    }
    ++init_calls;
    if (init_constructions == init_plan.construction)
        init_target_calls = init_index + 1u;
    if (init_route_count++ == 0) init_route = *route;
    else if (memcmp(&init_route, route, sizeof(*route)))
        init_route_mixed = true;
    if (init_plan.mode != INIT_INJECT_NONE && !init_injected
        && init_constructions == init_plan.construction
        && init_index == init_plan.stage) {
        init_injected = true;
        if (init_plan.mode == INIT_INJECT_SHORT) ++init_left;
        else if (init_plan.mode == INIT_INJECT_CANCEL)
            wl_evaluation_control_request_cancel(original);
        else CHECK(!wl_evaluation_control_test_seed_references(original,
                UINT32_MAX, &init_references) && init_references);
    }
    CHECK(!init_claim_control && !wl_evaluation_control_test_retain_claim);
    wl_columnar_eval_stack_test_paid_samples = 0;
    wl_columnar_eval_stack_test_paid_stops = 0;
    wl_columnar_eval_stack_test_paid_cancel_at = init_plan.paid_cut;
    if (init_left) {
        --init_left;
        init_retry = true;
        ++init_refused;
        init_before_stop = view;
        if (init_plan.stop_open) {
            wl_evaluation_control_test_source_observation_cancel_at =
                WL_EVALUATION_CONTROL_TEST_SOURCE_MAIN_REBEGIN_NATIVE_OPEN;
            return limit;
        }
        return limit - 1u;
    }
    if ((init_plan.paid_cut &&
        view.phase == WL_COLUMNAR_EVAL_STACK_PREPARED_INIT_ADMIT)
        || (init_plan.claim_turns && init_index <= init_plan.claim_turns &&
        (view.phase == WL_COLUMNAR_EVAL_STACK_PREPARED_INIT_ADMIT ||
        view.phase == WL_COLUMNAR_EVAL_STACK_PREPARED_INIT_CLAIM) &&
        !init_injected)) {
        init_claim_control = original;
        init_claims = 0;
        wl_evaluation_control_test_retain_claim = init_contend;
    }
    return limit;
}

typedef struct {
    const char *text, *output;
    const char *relations[3];
    const int64_t *rows[3];
    const int64_t *successor[3];
    uint32_t counts[3], widths[3];
    unsigned relation_count;
} init_program_t;

typedef struct {
    int result;
    init_ledger_t ledger;
    wl_evaluation_control_test_receipts_t receipts;
    unsigned calls, constructions, target_calls, refused;
    unsigned births, births_active;
    uint64_t consumed;
    wl_columnar_session_test_prepared_init_route_t route;
    bool route_mixed, busy_refused;
} init_outcome_t;

static bool
init_relations_equal(const col_rel_t *a, const col_rel_t *b)
{
    if (!a || !b) return a == b;
    if (a->nrows != b->nrows || a->ncols != b->ncols) return false;
    for (uint32_t c = 0; c < a->ncols; ++c)
        for (uint32_t r = 0; r < a->nrows; ++r)
            if (a->columns[c][r] != b->columns[c][r]) return false;
    return true;
}

/* Drive one public route to completion. Between public calls, while an
 * automatic initializer is pending, the Original's attempt is active, so a
 * control reset is refused with EBUSY and leaves the initializer, the attempt
 * and its consumption unchanged; checked destruction is refused once and
 * leaves the session in place. */
static int
init_drive(wl_session_t **session, bool snapshot, capture_t *capture,
    bool *busy_refused)
{
    int result = EAGAIN;
    for (unsigned turn = 0; result == EAGAIN; ++turn) {
        CHECK(turn < 1000000);
        wl_col_session_t *columnar = (wl_col_session_t *)*session;
        if (columnar->cleanup_active
            && wl_columnar_eval_stack_auto_initializer_pending(
                columnar->cleanup_active)) {
            wl_evaluation_control_t *original =
                columnar->base.evaluation_control;
            uint64_t attempt =
                wl_evaluation_control_active_attempt_id(original);
            uint64_t consumed = 0, again = 0;
            CHECK(attempt && !wl_evaluation_control_test_active_consumed(
                    original, attempt, &consumed));
            wl_columnar_eval_stack_prepared_init_view_t view, after;
            CHECK(!wl_columnar_eval_stack_auto_initializer_inspect(
                    columnar->cleanup_active, columnar, &view));
            CHECK(wl_evaluation_control_reset(original) == EBUSY);
            CHECK(wl_evaluation_control_active_attempt_id(original) == attempt
                && !wl_evaluation_control_test_active_consumed(original,
                attempt, &again) && again == consumed);
            CHECK(!wl_columnar_eval_stack_auto_initializer_inspect(
                    columnar->cleanup_active, columnar, &after)
                && after.phase == view.phase && after.action == view.action
                && after.cursor == view.cursor
                && after.original_identity == view.original_identity
                && after.original_id == view.original_id
                && after.support_identity == view.support_identity
                && after.support_id == view.support_id
                && after.action_pending == view.action_pending
                && after.performed == view.performed);
        }
        if (!*busy_refused && columnar->cleanup_active
            && wl_columnar_eval_stack_auto_initializer_pending(
                columnar->cleanup_active)) {
            wl_session_t *kept = *session;
            CHECK(wl_session_try_destroy(session) == EBUSY && *session == kept);
            CHECK(columnar->cleanup_active
                && wl_columnar_eval_stack_auto_initializer_pending(
                    columnar->cleanup_active));
            *busy_refused = true;
        }
        result = snapshot ? wl_session_snapshot(*session, on_tuple, capture)
            : wl_session_step(*session);
    }
    return result;
}

static void
init_counters_reset(const init_plan_t *plan)
{
    init_plan = plan ? *plan : (init_plan_t){0};
    init_calls = init_constructions = init_index = init_target_calls = 0;
    init_ledger = (init_ledger_t){0};
    init_open_refused = init_refused = init_left = init_birth_faults = 0;
    init_injected = init_retry = false;
    CHECK(!init_references);
    init_route = (wl_columnar_session_test_prepared_init_route_t){0};
    init_route_count = 0; init_route_mixed = false;
    init_births = init_births_active = 0;
}

static void
init_compare(wl_session_t *session, wl_session_t *raw, const char *name)
{
    const col_rel_t *reference = session_find_rel((wl_col_session_t *)raw,
            name);
    CHECK(reference && reference->nrows);
    CHECK(init_relations_equal(session_find_rel((wl_col_session_t *)session,
        name), reference));
}

/* Two successor calls on a completed session: one more row in every input,
 * then the removal of the first input's, since a delta session stages the
 * removals of one relation at a time. Each constructs its parents again
 * without a fault, equals the reference and, when observed, delivers the
 * output's change in size; a third call with no input change delivers
 * nothing. */
static void
init_successors(const init_program_t *program, wl_session_t *session,
    wl_session_t *raw, bool snapshot, bool observed, capture_t *events)
{
    wl_session_t *sessions[] = {session, raw};
    for (unsigned removal = 0; removal < 2; ++removal) {
        const uint32_t before = session_find_rel((wl_col_session_t *)raw,
                program->output)->nrows;
        for (unsigned s = 0; s < 2; ++s)
            for (unsigned r = 0; r < (removal ? 1u : program->relation_count);
                ++r)
                CHECK(!(removal ? wl_session_remove : wl_session_insert)(
                        sessions[s], program->relations[r],
                        program->successor[r], 1, program->widths[r]));
        capture_t captured = {0};
        bool busy_refused = false;
        events->count = 0;
        init_counters_reset(NULL);
        wl_columnar_session_test_prepared_init_limit = init_limit;
        CHECK(!init_drive(&session, snapshot, &captured, &busy_refused));
        wl_columnar_session_test_prepared_init_limit = NULL;
        CHECK(init_constructions && !init_refused);
        CHECK(!drive(raw, false, NULL));
        init_compare(session, raw, program->output);
        const uint32_t now = session_find_rel((wl_col_session_t *)raw,
                program->output)->nrows;
        CHECK(removal ? now < before : now > before);
        if (observed) {
            CHECK(events->count == (removal ? before - now : now - before));
            for (unsigned i = 0; i < events->count; ++i)
                CHECK(events->differences[i] == (removal ? -1 : 1));
        }
        if (snapshot) CHECK(captured.count == now);
    }
    events->count = 0;
    CHECK(!drive(session, false, NULL) && !events->count);
}

/* One run of a program on the controlled session beside an uncontrolled
 * reference session. A stopped run publishes nothing. With the plan's close
 * the session is then destroyed at once; otherwise, after a control reset,
 * the same session completes, equals the reference and, with the plan's
 * successors, answers successor calls. Either way the Original's references
 * return to their count before the session existed. */
static void
init_session_case(const init_program_t *program, bool snapshot,
    bool observed, const init_plan_t *injected, init_outcome_t *out)
{
    wirelog_error_t error;
    wirelog_program_t *parsed = wirelog_parse_string(program->text, &error);
    wl_plan_t *plan = NULL;
    CHECK(parsed && !wl_plan_from_program(parsed, &plan));
    wl_evaluation_control_test_receipts_begin();
    wl_evaluation_control_t *control = NULL;
    CHECK(!wl_evaluation_control_create(0, &control));
    uint64_t references = 0, after = 0;
    CHECK(!wl_evaluation_control_test_references(control, &references));
    wl_session_options_t options;
    wl_session_options_init(&options);
    options.evaluation_control = control;
    wl_session_t *session = NULL, *raw = NULL;
    CHECK(!wl_session_create_with_options(wl_backend_columnar(), plan, 1,
        &options, &session));
    CHECK(!wl_session_create(wl_backend_columnar(), plan, 1, &raw));
    capture_t events = {0}, captured = {0};
    if (observed) wl_session_set_delta_cb(session, on_delta, &events);
    wl_session_t *sessions[] = {session, raw};
    for (unsigned s = 0; s < 2; ++s)
        for (unsigned r = 0; r < program->relation_count; ++r)
            CHECK(!wl_session_insert(sessions[s], program->relations[r],
                program->rows[r], program->counts[r], program->widths[r]));
    init_counters_reset(injected);
    *out = (init_outcome_t){0};
    wl_columnar_session_test_prepared_init_limit = init_limit;
    init_settlements = init_ack_deferrals = 0;
    init_finishes = init_seals = 0;
    init_ack_verified = 0;
    if (injected->claim_turns) {
        init_ack_commits = 0;
        init_observer_generation = 0;
        init_observer_identity = wl_evaluation_control_identity(
            ((wl_col_session_t *)session)->k3_emergency_grants[3]);
        CHECK(init_observer_identity);
        wl_columnar_eval_stack_test_ack_committed = init_ack_committed;
        init_launch_ctx = NULL;
        init_launch_losses = init_finish_losses = init_finish_wins = 0;
        wl_columnar_eval_stack_test_launch_claim = init_launch_claim;
    }
    wl_columnar_session_test_prepared_init_finish = init_finish;
    wl_columnar_session_test_prepared_init_ack = init_ack;
    wl_columnar_session_test_main_birth = init_main_birth;
    wl_col_session_t *columnar = (wl_col_session_t *)session;
    for (unsigned stop = 0; ; ++stop) {
        out->result = init_drive(&session, snapshot, &captured,
                &out->busy_refused);
        if (!out->result) break;
        const col_rel_t *stopped = session_find_rel(columnar, program->output);
        CHECK(!stopped || !stopped->nrows);
        CHECK(!events.count && !captured.count);
        CHECK(!columnar->cleanup_active && !columnar->cleanup_pending
            && !columnar->cleanup_reserved_bytes);
        if (stop + 1u >= injected->birth_faults) break;
        CHECK(out->result == ENOMEM && !init_calls);
        CHECK(!wl_evaluation_control_reset(control));
    }
    wl_columnar_session_test_prepared_init_limit = NULL;
    wl_columnar_eval_stack_test_launch_claim = NULL;
    if (injected->claim_turns) {
        wl_columnar_eval_stack_test_ack_committed = NULL;
        CHECK(init_ack_commits == init_settlements);
        CHECK(init_launch_losses == 2);
        CHECK(init_ack_verified ==
            (out->result ? 2u : 1u + init_constructions));
    }
    init_launch_ctx = NULL;
    wl_columnar_session_test_prepared_init_ack = NULL;
    wl_columnar_session_test_prepared_init_finish = NULL;
    wl_columnar_eval_stack_test_paid_cancel_at = 0;
    CHECK(!init_claim_control && !wl_evaluation_control_test_retain_claim);
    CHECK(init_finishes == init_settlements && init_seals == init_settlements);
    CHECK(!wl_evaluation_control_test_source_observation_cancel_at);
    CHECK(!init_retry && init_open_refused ==
        (init_plan.stop_open ? init_refused : 0));
    CHECK(!init_support && !init_support_id
        && init_settlements == init_calls - init_refused
        && init_ack_deferrals == 2u * init_settlements);
    wl_columnar_session_test_main_birth = NULL;
    CHECK(init_birth_faults == injected->birth_faults);
    out->births = init_births; out->births_active = init_births_active;
    out->ledger = init_ledger;
    out->ledger.settled = init_settlements;
    out->ledger.deferred = init_ack_deferrals;
    out->calls = init_calls; out->constructions = init_constructions;
    out->target_calls = init_target_calls; out->refused = init_refused;
    out->route = init_route; out->route_mixed = init_route_mixed;
    init_counters_reset(NULL);
    CHECK(injected->close ? out->result != 0 : true);
    if (!injected->close) {
        CHECK(!drive(raw, false, NULL));
        if (out->result) {
            CHECK(!wl_evaluation_control_reset(control));
            CHECK(!drive(session, snapshot, &captured));
        }
        wl_evaluation_control_report_t report;
        CHECK(!wl_evaluation_control_report(control, &report)
            && !report.result
            && !wl_evaluation_control_active_attempt_id(control));
        out->consumed = report.consumed;
        init_compare(session, raw, program->output);
        if (injected->successors)
            init_successors(program, session, raw, snapshot, observed,
                &events);
    }
    CHECK(!wl_session_try_destroy(&session) && !wl_session_try_destroy(&raw));
    CHECK(!wl_evaluation_control_test_references(control, &after)
        && after == references);
    wl_evaluation_control_release(control);
    out->receipts = wl_evaluation_control_test_receipts_end();
    CHECK(out->receipts.issued == out->receipts.finished
        && out->receipts.paid == out->receipts.reported);
    wl_plan_free(plan);
    wirelog_program_free(parsed);
}

static const int64_t init_a[] = {1, 10, 2, 20};
static const int64_t init_b[] = {1, 7, 100, 2, 8, 200};
static const int64_t init_c[] = {7, 1000, 8, 2000};
static const int64_t init_edges[] = {1, 2, 2, 3, 3, 4, 4, 5};
static const int64_t init_next_a[] = {3, 30};
static const int64_t init_next_b[] = {3, 9, 300};
static const int64_t init_next_c[] = {9, 3000};
static const int64_t init_next_edge[] = {5, 6};

static const init_program_t init_join_program = {
    .text = ".decl a(k:int64,x:int64)\n"
        ".decl b(k:int64,t:int64,y:int64)\n"
        ".decl c(t:int64,z:int64)\n"
        ".decl output(x:int64,y:int64,z:int64)\n"
        "output(x,y,z) :- a(k,x), b(k,t,y), c(t,z).\n",
    .output = "output",
    .relations = {"a", "b", "c"},
    .rows = {init_a, init_b, init_c},
    .successor = {init_next_a, init_next_b, init_next_c},
    .counts = {2, 2, 2}, .widths = {2, 3, 2}, .relation_count = 3
};

static const init_program_t init_recursive_program = {
    .text = ".decl edge(x:int64,y:int64)\n.decl path(x:int64,y:int64)\n"
        "path(x,y) :- edge(x,y).\n"
        "path(x,w) :- path(x,y), edge(y,z), edge(z,w).\n",
    .output = "path",
    .relations = {"edge"}, .rows = {init_edges},
    .successor = {init_next_edge},
    .counts = {4}, .widths = {2}, .relation_count = 1
};

typedef enum {
    INIT_ROUTE_DEFAULT,
    INIT_ROUTE_RECURSIVE,
    INIT_ROUTE_OBSERVED,
    INIT_ROUTE_SNAPSHOT
} init_route_row_t;

static const char *const init_route_names[] = {
    "default", "recursive", "observed", "snapshot"
};

static void
init_emit_paid(init_route_row_t row, unsigned cut, bool cancelled,
    const init_outcome_t *out)
{
    const init_ledger_t *l = &out->ledger;
    printf("PAID %s %s cut %u settled %u debit %" PRIu64
        " samples %u stops %u cancelled %u lost %u\n",
        init_route_names[row], cancelled ? "abort" : "ok", cut,
        l->settled, l->debit, l->samples, l->stops,
        l->cancelled_reports, l->lost_claims);
}

/* Emit completed support reports before comparing across providers.
 * A successor's Original report cannot stand in for a cancelled call. */
static void
init_emit(init_route_row_t row, bool opening, bool cancelled,
    const init_outcome_t *out)
{
    const init_ledger_t *l = &out->ledger;
    const wl_evaluation_control_test_receipts_t *r = &out->receipts;
    CHECK(out->births == 1 && !out->route_mixed);
    CHECK(r->bank && r->issued > r->bank + out->calls &&
        r->empty >= l->retained && r->paid > l->debit);
    printf("MAIN %s %s %s constructions %u offers %u settled %u debit %" PRIu64
        " retained %u deferred %u admit %u clear %u cancel %u launch %u"
        " issued %" PRIu64 " bank %" PRIu64 " finished %" PRIu64
        " empty %" PRIu64 " paid %" PRIu64 " reported %" PRIu64 "\n",
        init_route_names[row], opening ? "open" : "short",
        cancelled ? "abort" : "ok",
        out->constructions, out->calls, l->settled, l->debit, l->retained,
        l->deferred, l->admit, l->clear, l->cancel, l->launch,
        r->issued, r->bank, r->finished, r->empty, r->paid, r->reported);
}

/* Cancel each successive owner and launch observation, then let the
 * same CHILD progress with fresh grants. Never retain a test reference. */
static struct {
    unsigned stops[3];
    bool limit;
    uint64_t id, consumed, original, attempt, prefix;
    uint64_t launch_identity[3], launch_generation[3];
    wl_evaluation_control_t *grant;
    wl_columnar_eval_stack_test_auto_observation_t before;
} auto_cuts;

static void
auto_cut(wl_columnar_eval_serial_framed_attempt_t *ctx,
    wl_evaluation_control_t *grant, uint64_t id, unsigned ordinal)
{
    CHECK(!auto_cuts.grant && grant != ctx->control &&
        grant != ctx->pending_funding);
    wl_columnar_eval_stack_test_auto_observation_t *view = &auto_cuts.before;
    CHECK(!wl_columnar_eval_stack_test_auto_observe(ctx->frame, ctx->session,
        view) && !view->busy);
    unsigned lane = !view->launch ? 0u : view->finish ? 2u : 1u;
    if (ordinal == 1 || ordinal == 12)
        CHECK(!wl_evaluation_control_test_active_consumed(grant, id,
            &auto_cuts.prefix));
    if (ordinal != auto_cuts.stops[lane] + 1u) return;
    if (lane) {
        CHECK(ctx->pending_funding == view->launch &&
            ctx->pending_funding_id == view->launch_id &&
            ctx->pending_action == WL_COLUMNAR_EVAL_SERIAL_FRAMED_CHILD);
        uint64_t identity =
            wl_evaluation_control_identity(ctx->pending_funding);
        if (ordinal == 1 || !auto_cuts.launch_identity[lane]) {
            auto_cuts.launch_identity[lane] = identity;
            auto_cuts.launch_generation[lane] = view->launch_id;
        }
        CHECK(identity && identity == auto_cuts.launch_identity[lane] &&
            view->launch_id == auto_cuts.launch_generation[lane] &&
            !wl_evaluation_control_active_attempt_id(ctx->pending_funding));
    }
    CHECK(!wl_evaluation_control_test_active_consumed(grant, id,
        &auto_cuts.consumed) && auto_cuts.consumed ==
        auto_cuts.prefix + (ordinal > 6 && ordinal <= 11 ? 192u : 0u));
    auto_cuts.grant = grant;
    auto_cuts.id = id;
    auto_cuts.attempt = ctx->attempt_id;
    CHECK(!wl_evaluation_control_test_active_consumed(ctx->control,
        ctx->attempt_id, &auto_cuts.original));
    ++auto_cuts.stops[lane];
    wl_evaluation_control_request_cancel(grant);
}

static void
auto_cut_finished(const wl_col_session_t *session,
    wl_columnar_eval_serial_framed_host_action_t action,
    wl_evaluation_control_t *grant, int protocol)
{
    (void)action;
    if (!auto_cuts.grant) return;
    wl_evaluation_control_report_t report;
    CHECK(grant == auto_cuts.grant &&
        protocol == (auto_cuts.limit ? WL_EVALUATION_CONTROL_WORK_LIMIT :
        WL_EVALUATION_CONTROL_CANCELLED) &&
        !wl_evaluation_control_report(grant, &report) &&
        report.attempt_id == auto_cuts.id && report.result == protocol &&
        report.consumed == auto_cuts.consumed);
    uint64_t consumed;
    CHECK(!wl_evaluation_control_test_active_consumed(
            session->base.evaluation_control, auto_cuts.attempt, &consumed) &&
        consumed == auto_cuts.original);
    wl_columnar_eval_stack_test_auto_observation_t after;
    const wl_columnar_eval_stack_test_auto_observation_t *before =
        &auto_cuts.before;
    CHECK(!wl_columnar_eval_stack_test_auto_observe(session->cleanup_active,
        session, &after) && !after.busy && after.receipt == before->receipt &&
        after.launch == before->launch &&
        after.launch_id == before->launch_id &&
        after.saved_binding == before->saved_binding &&
        after.saved_binding_generation == before->saved_binding_generation &&
        after.cursor == before->cursor && after.phase == before->phase &&
        after.operation == before->operation &&
        after.abort_requested == before->abort_requested &&
        after.launch_protocol == before->launch_protocol &&
        after.initializer_pending == before->initializer_pending &&
        after.committed == before->committed &&
        after.finish == before->finish &&
        after.receipt_phase == before->receipt_phase &&
        after.parent_phase == before->parent_phase &&
        after.numeric_phase == before->numeric_phase);
    auto_cuts.grant = NULL;
}

/* Observe both sides of the irreversible launch release without retaining
 * the launch. The session still owns previous_funding through grant FINISH. */
static struct {
    wl_columnar_eval_serial_framed_attempt_t *ctx;
    wl_evaluation_control_t *grant, *launch;
    uint64_t id, refs, paid;
    unsigned point, stop, completed, drain, late, denial, receipts;
    uint64_t reserve, prior_reserve, generation, private_id, private_paid,
        samples;
    wl_evaluation_control_t *private_control;
    bool finish, terminal, exhausted_late;
} disposal;

extern void (*wl_columnar_session_test_request_cut)(
    const wl_session_source_finance_t *, bool);
extern void (*wl_columnar_session_test_ordinary_settled)(void);

static struct {
    const char *scenario;
    uint64_t request, source, grant, generation, previous;
    unsigned turns;
    bool selected;
} trace;

static void
trace_request(const wl_session_source_finance_t *source, bool after)
{
    if (after || !source->ordinary_join) return;
    trace.request = wl_evaluation_control_test_payment_count();
    trace.source = wl_evaluation_control_identity(source->control);
}

/* Select only a grant authenticated by the retained-launch fixture or
 * the failed predispatch rotation. No control is retained by this trace. */
static void
trace_select(const wl_evaluation_control_t *grant, uint64_t generation)
{
    if (!trace.scenario) return;
    CHECK(!trace.selected && trace.source && trace.request >= 6);
    trace.selected = true;
    trace.grant = grant ? wl_evaluation_control_identity(grant) : 0;
    trace.generation = generation;
}

static void
trace_settled(void)
{
    if (!trace.selected) return;
    uint64_t end = wl_evaluation_control_test_payment_count();
    uint64_t first = trace.turns ? trace.previous : trace.request - 6;
    CHECK(first <= trace.request - 6 && trace.request <= end);
    printf("K3PATH %s %u", trace.scenario, ++trace.turns);
    for (uint64_t i = first; i < end; ++i) {
        wl_evaluation_control_test_payment_t payment =
            wl_evaluation_control_test_payment(i);
        char role;
        if (payment.bank) role = 'B';
        else if (payment.identity == trace.source) role = 'S';
        else if (payment.identity == trace.grant &&
            payment.attempt == trace.generation) role = 'N';
        else {
            CHECK(payment.identity && (payment.identity == disposal.reserve ||
                payment.identity == disposal.prior_reserve));
            role = 'R';
        }
        printf(" %c%" PRIu64 ".%" PRIu64 ".%" PRIu64 ".%" PRIu64,
            role, payment.work, payment.identity, payment.attempt,
            payment.lifetime);
    }
    putchar('\n');
    trace.previous = end;
    trace.selected = false;
}

static void
trace_begin(const char *scenario)
{
    memset(&trace, 0, sizeof(trace));
    trace.scenario = scenario;
    wl_evaluation_control_test_trace_payments(true);
    wl_columnar_session_test_request_cut = trace_request;
    wl_columnar_session_test_ordinary_settled = trace_settled;
}

static void
trace_end(unsigned turns)
{
    CHECK(!trace.selected && trace.turns == turns);
    wl_columnar_session_test_ordinary_settled = NULL;
    wl_columnar_session_test_request_cut = NULL;
    wl_evaluation_control_test_trace_payments(false);
    trace.scenario = NULL;
}

static void
disposal_cut(wl_columnar_eval_serial_framed_attempt_t *ctx,
    wl_evaluation_control_t *grant, uint64_t id, unsigned ordinal)
{
    if (ordinal != 13 || disposal.completed) return;
    wl_columnar_eval_stack_test_auto_observation_t view;
    CHECK(!wl_columnar_eval_stack_test_auto_observe(ctx->frame, ctx->session,
        &view));
    if (view.finish != disposal.finish) return;
    CHECK(!disposal.grant && ctx->pending_funding == view.launch &&
        ctx->pending_funding_id == view.launch_id && view.launch_id &&
        grant != view.launch && grant != ctx->control);
    disposal.ctx = ctx;
    disposal.launch = ctx->pending_funding;
    disposal.grant = grant;
    disposal.id = id;
    CHECK(!wl_evaluation_control_test_references(disposal.launch,
        &disposal.refs) && disposal.refs >= 2);
    CHECK(!wl_evaluation_control_test_active_consumed(grant, id,
        &disposal.paid));
}

static void
disposal_sample(wl_evaluation_control_t *grant, uint64_t id, unsigned point)
{
    if (!disposal.grant) return;
    uint64_t refs, paid;
    CHECK(grant == disposal.grant && id == disposal.id);
    if (point == 21) {
        CHECK(disposal.point == 11 && !disposal.terminal &&
            wl_evaluation_control_test_held_samples() - disposal.samples ==
            (disposal.denial || disposal.exhausted_late ? 0u : 1u));
        disposal.terminal = true;
    } else if (point >= 12) {
        CHECK(disposal.point == 4 && point == 12 + disposal.drain);
        ++disposal.drain;
    } else {
        CHECK(point == disposal.point + 1u);
        disposal.point = point;
    }
    CHECK(!wl_evaluation_control_test_active_consumed(grant, id, &paid)
        && paid == disposal.paid);
    CHECK(!wl_evaluation_control_test_references(disposal.launch, &refs)
        && refs == disposal.refs - (point >= 3 ? 1u : 0u));
    const wl_columnar_eval_serial_framed_attempt_t *ctx = disposal.ctx;
    if (point == 1) {
        CHECK(ctx->pending_funding == disposal.launch &&
            ctx->pending_funding_id);
    } else {
        CHECK(!ctx->pending_funding && !ctx->pending_funding_id &&
            ctx->phase == WL_COLUMNAR_EVAL_SERIAL_FRAMED_CHILD);
    }
    if (point ==
        11) disposal.samples = wl_evaluation_control_test_held_samples();
    if (point == disposal.stop) wl_evaluation_control_request_cancel(grant);
}

extern void (*wl_session_test_k3_return_receipt)(const wl_session_t *,
    uint64_t, const wl_evaluation_control_report_t *);

static void
disposal_receipt(const wl_session_t *session, uint64_t identity,
    const wl_evaluation_control_report_t *report)
{
    if (!disposal.grant) return;
    CHECK(disposal.denial && session == &disposal.ctx->session->base);
    CHECK(identity && report->attempt_id && report->limit == 256 &&
        !report->result && !report->stop_reason && !report->execution_status &&
        !report->cleanup_status);
    if (!disposal.receipts) {
        CHECK(report->consumed == 224);
        disposal.reserve = identity;
    } else {
        CHECK(disposal.receipts == 1 && disposal.denial == 1 &&
            disposal.reserve == identity && report->consumed == 157 &&
            report->attempt_id == disposal.generation + 1);
    }
    uint64_t samples = wl_evaluation_control_test_held_samples();
    /* The replacement has one dispatch and six reserve checks. The
     * one-short refusal starts at point four and also seals the old owner. */
    if (disposal.receipts) CHECK(samples - disposal.samples == 7);
    else if (disposal.denial == 1) CHECK(samples - disposal.samples == 11);
    disposal.samples = samples;
    disposal.generation = report->attempt_id;
    ++disposal.receipts;
}

static void
disposal_late(wl_evaluation_control_t *grant, uint64_t id, unsigned point,
    wl_session_source_finance_t *record)
{
    if (!disposal.grant) return;
    CHECK(disposal.point == (point <= 2 ? 8u : 9u) &&
        point == disposal.late + 1 && point <= 4);
    CHECK(record->control && record->control != grant && record->attached &&
        (!!record->active == (point > 2)) && (!!record->id == (point >= 2)));
    CHECK(wl_evaluation_control_active_attempt_id(record->control) ==
        record->id);
    if (point == 3) {
        CHECK(!record->charged && record->limit >= 157 &&
            record->limit <= 2048);
        if (disposal.denial) {
            disposal.private_control = record->control;
            disposal.private_id = record->id;
            CHECK(!wl_evaluation_control_retain(record->control));
        }
        if (disposal.denial == 1) {
            while (record->limit - record->charged > 156) {
                uint64_t work = record->limit - record->charged - 156;
                CHECK(!wl_session_source_finance_charge(record,
                    work > 256 ? 256 : work));
            }
        }
    }
    if (point == 4) {
        CHECK(record->charged ==
            (disposal.denial == 1 ? record->limit - 156 : 157));
        disposal.private_paid = record->charged;
        disposal.samples = wl_evaluation_control_test_held_samples();
        if (disposal.denial ==
            2) wl_evaluation_control_request_cancel(record->control);
    }
    CHECK(grant == disposal.grant && id == disposal.id);
    uint64_t paid, refs;
    CHECK(!wl_evaluation_control_test_active_consumed(grant, id, &paid) &&
        paid == disposal.paid);
    CHECK(!wl_evaluation_control_test_references(disposal.launch, &refs) &&
        refs == disposal.refs - 1);
    disposal.late = point;
    if (disposal.stop == 16 + point)
        wl_evaluation_control_request_cancel(grant);
}

static void
disposal_finished(const wl_col_session_t *session,
    wl_columnar_eval_serial_framed_host_action_t action,
    wl_evaluation_control_t *grant, int protocol)
{
    (void)action;
    if (!disposal.grant) return;
    trace_select(grant, disposal.id);
    /* Two Native reads follow the decision at 11. Only a still-live
     * LATE generation can contribute the other three. */
    if (disposal.late == 4) {
        uint64_t delta = wl_evaluation_control_test_held_samples() -
            disposal.samples;
        CHECK(disposal.terminal && delta == (disposal.denial ? 2u : 5u));
    }
    wl_evaluation_control_report_t report;
    int expected = disposal.stop && disposal.stop != 21 ?
        WL_EVALUATION_CONTROL_CANCELLED : 0;
    CHECK(session == disposal.ctx->session && disposal.point == 11 &&
        grant == disposal.grant && protocol == expected &&
        !wl_evaluation_control_report(grant, &report) &&
        report.attempt_id == disposal.id && report.result == expected &&
        report.consumed == disposal.paid);
    wl_columnar_eval_stack_test_auto_observation_t view;
    CHECK(!wl_columnar_eval_stack_test_auto_observe(session->cleanup_active,
        session, &view) && !view.launch && !view.launch_id);
    if (disposal.denial) {
        CHECK(disposal.private_control &&
            disposal.reserve !=
            wl_evaluation_control_identity(disposal.private_control));
        CHECK(disposal.receipts == (disposal.denial == 1 ? 2u : 1u));
        CHECK(!wl_evaluation_control_report(disposal.private_control,
            &report) &&
            report.attempt_id == disposal.private_id &&
            report.consumed == disposal.private_paid &&
            report.stop_reason ==
            (disposal.denial ==
            1 ? WL_EVALUATION_CONTROL_WORK_LIMIT :
            WL_EVALUATION_CONTROL_CANCELLED));
        wl_evaluation_control_release(disposal.private_control);
        disposal.private_control = NULL;
    }
    disposal.grant = disposal.launch = NULL;
    disposal.ctx = NULL;
    ++disposal.completed;
}

static void
disposal_start(unsigned stop, bool finish)
{
    memset(&disposal, 0, sizeof(disposal));
    disposal.stop = stop;
    disposal.finish = finish;
    wl_columnar_eval_stack_test_auto_cut = disposal_cut;
    wl_columnar_eval_serial_test_consumed_sample = disposal_sample;
    wl_session_test_late_progress = disposal_late;
    wl_columnar_session_test_framed_grant_finished = disposal_finished;
}

static void
disposal_end(void)
{
    CHECK(disposal.completed == 1 && !disposal.grant);
    wl_columnar_eval_stack_test_auto_cut = NULL;
    wl_columnar_eval_serial_test_consumed_sample = NULL;
    wl_session_test_late_progress = NULL;
    wl_columnar_session_test_framed_grant_finished = NULL;
}

extern void (*wl_columnar_session_test_ordinary_finance_entry)(
    const wl_col_session_t *, unsigned, bool, bool);

extern void (*wl_session_test_exhausted_return)(
    const wl_session_source_finance_t *,
    const wl_evaluation_control_report_t *);

extern int wl_session_test_seed_k3_failure(const wl_session_t *, uint64_t);
static unsigned generations_left;
static bool exhaust_reserve;

static void
seed_ordinary_rotation(const wl_col_session_t *session, unsigned action,
    bool child, bool after)
{
    (void)child;
    if (after || !session->cleanup_active ||
        action != WL_COLUMNAR_EVAL_SERIAL_FRAMED_ADVANCE) return;
    wl_columnar_eval_stack_test_auto_observation_t view;
    CHECK(!wl_columnar_eval_stack_test_auto_observe(session->cleanup_active,
        session, &view));
    if (!view.launch || view.finish ||
        view.receipt_phase != WL_COLUMNAR_EVAL_STACK_PREPARED_ACKED) return;
    wl_columnar_session_test_ordinary_finance_entry = NULL;
    if (exhaust_reserve)
        CHECK(!wl_session_test_seed_k3_failure(&session->base, UINT64_MAX - 2));
    wl_evaluation_control_test_finance_birth_attempt_id =
        UINT64_MAX - generations_left;
}

static void
rotation_closed(const wl_session_source_finance_t *record,
    const wl_evaluation_control_report_t *report)
{
    /* Independent sums for request, gateway and late/return generations. */
    static const unsigned work[] = {0, 105+100+140, 120+56+56+176+40+112+112,
                                    157+80};
    CHECK(generations_left <= 3 && !disposal.private_control &&
        !record->active && !record->id && record->attached &&
        report->attempt_id == UINT64_MAX &&
        report->consumed == work[generations_left] &&
        record->charged == report->consumed && report->limit == record->limit &&
        !report->result && !report->execution_status &&
        !report->cleanup_status &&
        !report->stop_reason);
    CHECK(!wl_evaluation_control_retain(record->control));
    disposal.private_control = record->control;
    disposal.private_paid = report->consumed;
    disposal.exhausted_late = generations_left == 2;
    if (generations_left == 1) trace_select(NULL, 0);
}

static void
rotation_receipt(const wl_session_t *session, uint64_t identity,
    const wl_evaluation_control_report_t *report)
{
    (void)session;
    static const unsigned work[][5] = {
        {0}, {224}, {224, 157, 80, 72, 176}, {224, 72, 176}, {0}
    };
    CHECK(disposal.private_control && identity &&
        identity != wl_evaluation_control_identity(disposal.private_control) &&
        report->attempt_id && report->limit == 256 && !report->result &&
        !report->stop_reason && !report->cleanup_status &&
        !report->execution_status && disposal.receipts < 5 &&
        report->consumed == work[generations_left][disposal.receipts]);
    if (exhaust_reserve && !disposal.receipts) {
        CHECK(report->attempt_id == UINT64_MAX - 1);
    } else if (exhaust_reserve && disposal.receipts == 2) {
        CHECK(disposal.generation == UINT64_MAX &&
            identity != disposal.reserve &&
            report->attempt_id == 1);
        disposal.prior_reserve = disposal.reserve;
    } else if (disposal.receipts)
        CHECK(disposal.reserve == identity &&
            report->attempt_id == disposal.generation + 1);
    disposal.reserve = identity;
    disposal.generation = report->attempt_id;
    ++disposal.receipts;
}

static unsigned abort_consume_stage;
static const void *pending_launch;
static uint64_t pending_launch_id;

/* The outer gateway has paid 384. The second HOST384 is accepted only
 * before the last sample. Neither payment consumes a retained launch. */
static unsigned pending_seen, pending_stop;
static uint64_t pending_refs, pending_samples;
static uint64_t payer_identity[16], payer_id[16];
static unsigned payers;

static void
pending_payer(wl_evaluation_control_t *grant, uint64_t id)
{
    uint64_t identity = wl_evaluation_control_identity(grant);
    CHECK(identity && id && payers < 16);
    for (unsigned i = 0; i < payers; ++i)
        CHECK(payer_identity[i] != identity || payer_id[i] != id);
    payer_identity[payers] = identity;
    payer_id[payers++] = id;
}

static void
pending_sample(const wl_columnar_eval_serial_framed_attempt_t *ctx,
    wl_evaluation_control_t *grant, uint64_t id, unsigned point)
{
    CHECK(point == ++pending_seen && grant != ctx->control &&
        grant != pending_launch && ctx->pending_funding == pending_launch &&
        ctx->pending_funding_id == pending_launch_id &&
        ctx->pending_action == WL_COLUMNAR_EVAL_SERIAL_FRAMED_CHILD);
    if (point == 1) pending_payer(grant, id);
    uint64_t refs, paid;
    CHECK(!wl_evaluation_control_test_references(ctx->pending_funding, &refs));
    if (!pending_refs) pending_refs = refs;
    CHECK(refs >= 2 && refs == pending_refs);
    CHECK(!wl_evaluation_control_test_active_consumed(grant, id, &paid) &&
        paid == (point == 8 ? 768u : 384u));
    if (point != pending_stop) return;
    CHECK(!auto_cuts.grant && !wl_columnar_eval_stack_test_auto_observe(
            ctx->frame, ctx->session, &auto_cuts.before));
    auto_cuts.id = id;
    auto_cuts.grant = grant;
    auto_cuts.consumed = paid;
    auto_cuts.attempt = ctx->attempt_id;
    CHECK(!wl_evaluation_control_test_active_consumed(ctx->control,
        ctx->attempt_id, &auto_cuts.original));
    pending_samples = wl_evaluation_control_test_held_samples();
    if (!auto_cuts.limit) wl_evaluation_control_request_cancel(grant);
}

/* Exercise the same launch through the production ADVANCE classifier. */
static const struct {
    unsigned point, limit;
} retry_cases[] = {
    {1, 896}, {2, 896}, {3, 896}, {4, 896}, {4, 896}, {4, 896},
    {5, 896}, {6, 896}, {7, 896}, {8, 896}, {7, 767}, {8, 895}, {0, 896}
};
static unsigned retries, retry_samples;

static uint64_t
retry_limit(const wl_col_session_t *session,
    wl_columnar_eval_serial_framed_host_action_t action, uint64_t limit)
{
    if (action != WL_COLUMNAR_EVAL_SERIAL_FRAMED_ADVANCE ||
        !session->cleanup_active || disposal.completed) return limit;
    wl_columnar_eval_stack_test_auto_observation_t view;
    CHECK(!wl_columnar_eval_stack_test_auto_observe(session->cleanup_active,
        session, &view));
    if (!view.launch || view.finish ||
        view.receipt_phase != WL_COLUMNAR_EVAL_STACK_PREPARED_ACKED)
        return limit;
    if (!retries) {
        pending_launch = view.launch;
        pending_launch_id = view.launch_id;
    }
    CHECK(view.launch == pending_launch && view.launch_id == pending_launch_id);
    pending_seen = 0;
    CHECK(retries < sizeof(retry_cases) / sizeof(retry_cases[0]));
    pending_stop = retry_cases[retries].point;
    auto_cuts.limit = retry_cases[retries].limit < 896;
    wl_columnar_eval_serial_test_pending_sample = pending_sample;
    return retry_cases[retries].limit;
}

static void
retry_finished(const wl_col_session_t *session,
    wl_columnar_eval_serial_framed_host_action_t action,
    wl_evaluation_control_t *grant, int protocol)
{
    /* The same retained launch crosses a real STATUS between attempts.
     * Bind its independent grant before the next ADVANCE replaces it. */
    if (retries && !disposal.completed &&
        action == WL_COLUMNAR_EVAL_SERIAL_FRAMED_STATUS) {
        wl_evaluation_control_report_t report;
        CHECK(!wl_evaluation_control_report(grant, &report) &&
            !report.result && report.consumed == 768);
        trace_select(grant, report.attempt_id);
        return;
    }
    if (!wl_columnar_eval_serial_test_pending_sample) return;
    CHECK(action == WL_COLUMNAR_EVAL_SERIAL_FRAMED_ADVANCE);
    if (pending_stop) {
        CHECK(auto_cuts.grant && pending_seen == pending_stop &&
            wl_evaluation_control_test_held_samples() - pending_samples ==
            retry_samples);
        trace_select(grant, payer_id[payers - 1]);
        auto_cut_finished(session, action, grant, protocol);
        ++retries;
    } else {
        CHECK(pending_seen == 8 && disposal.launch == pending_launch &&
            disposal.refs == pending_refs && disposal.paid == 896);
        disposal_finished(session, action, grant, protocol);
    }
    wl_columnar_eval_serial_test_pending_sample = NULL;
}

static void
init_paths(const init_program_t *program, bool snapshot, bool observed,
    const init_outcome_t *healthy)
{
    init_outcome_t o;
    /* Exhaust before dispatch, during LATE, after LATE, or leave exactly
     * enough generations. Only the first case may repeat the gateway request. */
    for (unsigned trial = 1; trial <= 5; ++trial) {
        /* In the fifth history the old emergency owner pays 224 and 157.
         * Its successor must pay 80, 72 and 176 without another gateway. */
        exhaust_reserve = trial == 5;
        generations_left = exhaust_reserve ? 2 : trial;
        static const unsigned counts[] = {0, 1, 5, 3, 0};
        static const char *const names[] = {NULL, "max1", "max2", "max3",
                                            "max4"};
        trace_begin(exhaust_reserve ? "reserve" : names[generations_left]);
        disposal_start(0, false);
        wl_session_test_late_progress = NULL;
        wl_session_test_k3_return_receipt = rotation_receipt;
        wl_session_test_exhausted_return = rotation_closed;
        wl_columnar_session_test_ordinary_finance_entry =
            seed_ordinary_rotation;
        init_session_case(program, snapshot, observed,
            &(init_plan_t){.construction = 1u, .successors = true}, &o);
        trace_end(generations_left == 1 ? 2 : 1);
        CHECK(!wl_columnar_session_test_ordinary_finance_entry &&
            !o.result && o.consumed == healthy->consumed &&
            o.constructions == healthy->constructions &&
            o.calls == healthy->calls &&
            disposal.receipts == counts[generations_left] &&
            disposal.paid == 896 && disposal.terminal);
        if (generations_left < 4) {
            wl_evaluation_control_report_t report;
            CHECK(disposal.private_control &&
                !wl_evaluation_control_active_attempt_id(
                    disposal.private_control) &&
                !wl_evaluation_control_report(disposal.private_control,
                &report) &&
                report.attempt_id == UINT64_MAX && !report.result &&
                !report.stop_reason &&
                report.consumed == disposal.private_paid);
            wl_evaluation_control_release(disposal.private_control);
            disposal.private_control = NULL;
        }
        wl_session_test_exhausted_return = NULL;
        wl_session_test_k3_return_receipt = NULL;
        disposal_end();
    }
    memset(&auto_cuts, 0, sizeof(auto_cuts));
    wl_columnar_eval_stack_test_auto_cut = auto_cut;
    wl_columnar_session_test_framed_grant_finished = auto_cut_finished;
    init_session_case(program, snapshot, observed,
        &(init_plan_t){.construction = 1u, .successors = true}, &o);
    wl_columnar_eval_stack_test_auto_cut = NULL;
    wl_columnar_session_test_framed_grant_finished = NULL;
    CHECK(!o.result && o.consumed == healthy->consumed &&
        o.constructions == healthy->constructions &&
        o.calls == healthy->calls &&
        !auto_cuts.grant && auto_cuts.stops[0] == 6 &&
        auto_cuts.stops[1] == 13 && auto_cuts.stops[2] == 13);
    memset(&auto_cuts, 0, sizeof(auto_cuts));
    disposal_start(0, false);
    trace_begin("retry");
    pending_refs = payers = retries = 0;
    /* 33 held reads plus both sides of capture and one parent check.
     * Observed STEP reaches four more binding and key checks. */
    retry_samples = observed ? 40 : 36;
    wl_columnar_session_test_framed_grant_limit = retry_limit;
    wl_columnar_session_test_framed_grant_finished = retry_finished;
    init_session_case(program, snapshot, observed,
        &(init_plan_t){.construction = 1u, .successors = true}, &o);
    wl_columnar_session_test_framed_grant_limit = NULL;
    disposal_end();
    trace_end(25);
    CHECK(!auto_cuts.grant && retries == 12 && payers == 13 &&
        !o.result && o.consumed == healthy->consumed &&
        o.constructions == healthy->constructions && o.calls == healthy->calls);
    const struct {
        unsigned stop, denial;
        bool finish;
    } cases[] = {
        {1, 0, false}, {11, 0, true}, {8, 0, false},
        {17, 0, false}, {18, 0, false}, {9, 0, false},
        {19, 0, false}, {20, 0, false}, {10, 0, false},
        {0, 1, false}, {0, 2, false}, {8, 1, false}, {8, 2, false},
        {9, 1, false}, {10, 2, false}, {11, 1, true}, {11, 2, true},
        {21, 0, false}, {21, 1, false}, {21, 2, true}
    };
    for (unsigned lane = 0; lane < sizeof(cases) / sizeof(cases[0]); ++lane) {
        disposal_start(cases[lane].stop, cases[lane].finish);
        disposal.denial = cases[lane].denial;
        bool trace_denial = disposal.denial && !disposal.stop;
        if (trace_denial) trace_begin(disposal.denial == 1 ? "short" : "late");
        if (disposal.denial) wl_session_test_k3_return_receipt =
                disposal_receipt;
        init_session_case(program, snapshot, observed,
            &(init_plan_t){.construction = 1u, .successors = true}, &o);
        disposal_end();
        wl_session_test_k3_return_receipt = NULL;
        if (trace_denial) trace_end(1);
        CHECK(disposal.late == 4);
        CHECK(!o.result && o.consumed == healthy->consumed &&
            o.constructions == healthy->constructions &&
            o.calls == healthy->calls);
    }
}

static void
init_payments(const init_program_t *program, bool snapshot, bool observed,
    const init_outcome_t *healthy, init_route_row_t row, unsigned steps)
{
    init_outcome_t o;
    /* Six lost claims require two further paid turns per construction.
     * Each turn must survive one denied support and two denied ACKs.
     * The Original pays ADMIT exactly once. */
    init_ack_route = init_route_names[row];
    init_plan_t claims = {
        .construction = 1u, .claim_turns = 2u, .refusals = 1u,
        .successors = true, .stop_before_finish = true
    };
    init_session_case(program, snapshot, observed, &claims, &o);
    CHECK(!o.result && o.consumed == healthy->consumed
        && o.constructions == healthy->constructions
        && o.ledger.admit == healthy->constructions
        && o.ledger.lost_claims == 6u * healthy->constructions
        && o.ledger.settled == healthy->calls + 2u * healthy->constructions
        && o.ledger.cancelled_reports == o.ledger.settled
        && o.ledger.debit == UINT64_C(256) * o.ledger.settled
        && o.refused == o.ledger.settled);
    CHECK(init_finish_losses == 2 && init_finish_wins == o.constructions);
    printf("CLAIM %s launch %u finish %u completed %u lost %u settled %u"
        " debit %" PRIu64 " retained %u deferred %u\n",
        init_route_names[row], init_launch_losses, init_finish_losses,
        init_finish_wins, o.ledger.lost_claims, o.ledger.settled,
        o.ledger.debit, o.ledger.retained, o.ledger.deferred);
    /* Stop while parked without the reference. No target to clear. */
    claims.mode = INIT_INJECT_CANCEL;
    claims.stage = 2u;
    for (unsigned close = 0; close < 2; ++close) {
        claims.close = close != 0;
        init_session_case(program, snapshot, observed, &claims, &o);
        CHECK(o.result == WL_EVALUATION_CONTROL_CANCELLED
            && o.ledger.admit == 1 && o.ledger.lost_claims == 3
            && !o.ledger.clear && o.ledger.cancel == 1
            && o.ledger.launch == 1 && o.ledger.settled == 4);
    }
    /* A stop between action and FINISH belongs to that paid MAIN.
     * A stop after publication cannot rewrite its report or affect reuse. */
    for (unsigned after = 0; after < 2; ++after) {
        init_plan_t late = {
            .construction = 1u, .successors = true,
            .stop_before_finish = !after, .stop_after_finish = after != 0
        };
        init_session_case(program, snapshot, observed, &late, &o);
        CHECK(!o.result && o.calls == healthy->calls && !o.refused
            && o.consumed == healthy->consumed
            && o.ledger.debit == healthy->ledger.debit);
        late.mode = INIT_INJECT_CANCEL;
        late.stage = 1u + steps;
        init_session_case(program, snapshot, observed, &late, &o);
        CHECK(o.result == WL_EVALUATION_CONTROL_CANCELLED && !o.refused
            && o.ledger.cancel == steps && o.ledger.launch == 1
            && o.calls == 2u * steps + 2u);
    }
    /* Five common observations, an extra before final cancellation
     * release, and three claim attempts on ADMIT. Nine is a sentinel.
     * A short offer before each paid action must not enter the body. */
    for (unsigned cut = 1; cut <= 9; ++cut) {
        init_plan_t paid = {
            .construction = 1u, .successors = true,
            .paid_cut = cut, .refusals = 1u
        };
        init_session_case(program, snapshot, observed, &paid, &o);
        CHECK(!o.result && o.calls == 2u * healthy->calls
            && o.refused == healthy->calls && o.consumed == healthy->consumed
            && o.ledger.debit == healthy->ledger.debit);
        init_emit_paid(row, cut, false, &o);
        paid.mode = INIT_INJECT_CANCEL;
        paid.stage = 1u + steps;
        init_session_case(program, snapshot, observed, &paid, &o);
        CHECK(o.result == WL_EVALUATION_CONTROL_CANCELLED
            && o.refused == 2u * steps + 2u && o.calls == 2u * o.refused
            && o.ledger.cancel == steps && o.ledger.launch == 1);
        init_emit_paid(row, cut, true, &o);
    }
}

static void
init_stages(const init_program_t *program, bool snapshot, bool observed,
    const init_outcome_t *healthy, unsigned steps)
{
    init_outcome_t o;
    const unsigned construct = 6u + steps;
    const unsigned targets[] = {1u, healthy->constructions};
    for (unsigned t = 0; t < 2; ++t) {
        const unsigned earlier = (targets[t] - 1u) * construct;
        for (unsigned stage = 0; stage < construct; ++stage) {
            init_plan_t plan = {
                .mode = INIT_INJECT_SHORT, .construction = targets[t],
                .stage = stage,
                .successors = stage == 1u || stage == 2u + steps + 2u
            };
            init_session_case(program, snapshot, observed, &plan, &o);
            CHECK(!o.result && o.refused == 1u
                && o.calls == healthy->calls + 1u
                && o.constructions == healthy->constructions
                && o.consumed == healthy->consumed && !o.route_mixed);
            plan.mode = INIT_INJECT_CANCEL;
            const unsigned cancel = stage <= 1u ? 1u : steps;
            for (unsigned close = 0; close <= plan.successors; ++close) {
                plan.close = close;
                init_session_case(program, snapshot, observed, &plan, &o);
                CHECK(o.result == WL_EVALUATION_CONTROL_CANCELLED
                    && o.constructions == targets[t]
                    && o.target_calls == stage + cancel + 1u
                    && o.calls == earlier + o.target_calls
                    && !o.refused && !o.route_mixed);
            }
        }
        for (unsigned close = 0; close < 2; ++close) {
            init_session_case(program, snapshot, observed, &(init_plan_t){
                .mode = INIT_INJECT_REFERENCE, .construction = targets[t],
                .stage = 1u, .close = close, .successors = true
            }, &o);
            CHECK(o.result == EOVERFLOW && o.constructions == targets[t]
                && o.target_calls == 4u && o.calls == earlier + 4u
                && !o.refused && !o.route_mixed);
        }
    }
}

static void
init_refusals(const init_program_t *program, bool snapshot, bool observed,
    const init_outcome_t *healthy, init_route_row_t row, unsigned steps)
{
    init_outcome_t o;
    const unsigned refusals = 3u;
    /* Repeat every support refusal both at the positive debit and at
     * MAIN publication, including the consuming turn after cancellation. */
    for (unsigned stop_open = 0; stop_open <= 1; ++stop_open) {
        init_session_case(program, snapshot, observed, &(init_plan_t){
            .construction = 1u, .refusals = refusals,
            .stop_open = stop_open != 0, .successors = true
        }, &o);
        CHECK(!o.result && o.constructions == healthy->constructions
            && o.refused == refusals * healthy->calls
            && o.calls == healthy->calls + o.refused
            && o.consumed == healthy->consumed && !o.route_mixed);
        init_emit(row, stop_open != 0, false, &o);
        const unsigned last_clear = 2u + steps - 1u;
        init_session_case(program, snapshot, observed, &(init_plan_t){
            .mode = INIT_INJECT_CANCEL, .construction = 1u,
            .stage = last_clear, .refusals = refusals,
            .stop_open = stop_open != 0, .successors = true
        }, &o);
        CHECK(o.result == WL_EVALUATION_CONTROL_CANCELLED
            && o.constructions == 1u &&
            o.target_calls == last_clear + steps + 1u
            && o.refused == refusals * o.target_calls
            && o.calls == o.target_calls + o.refused && !o.route_mixed);
        init_emit(row, stop_open != 0, true, &o);
    }
    for (unsigned mutex = 0; mutex < 2; ++mutex)
        for (unsigned close = 0; close < 2; ++close) {
            init_session_case(program, snapshot, observed, &(init_plan_t){
                .construction = 1u, .birth_faults = 2u,
                .birth_mutex = mutex, .close = close, .successors = true
            }, &o);
            CHECK(o.result == ENOMEM && !o.births && !o.calls);
        }
}

/* The session parent's initializer on one route, defined by the branch the
 * step takes and asserted at every action:
 *
 * - default: a STEP over the three-way JOIN, neither recursive nor observed;
 *   the parent's one MAIN is born cold, before the Original BEGIN;
 * - recursive: a STEP over the legacy recursive path, likewise;
 * - observed: a STEP with a delta callback over this JOIN program, which is
 *   generally observed when the step is created, so the parent is owned by
 *   the observed origin and adopted, and its one MAIN is born after the
 *   Original BEGIN, with no cold birth (test_prepared_parent_parked covers a
 *   step promoted later);
 * - snapshot: an evaluating SNAPSHOT, likewise observed and adopted.
 *
 * Every construction takes CAPTURE, ADMIT, STEPS CLEAR, three RESTORE and
 * PUBLISH actions. At every action of the first and of the last construction:
 *
 * - a one-short support is refused once and retried, with one action more than
 *   the healthy run and the Original's consumption equal to it;
 * - an Original cancellation turns that action into the first of the
 *   cancellation, which takes one action before ADMIT and STEPS after it, plus
 *   the action that consumes the launch. Nothing is published.
 *
 * Two further runs refuse every action REFUSALS times: the whole healthy run,
 * and a cancellation at the last CLEAR with its cleanup. At ADMIT of either
 * construction a refused Original reference fails the call with EOVERFLOW
 * after CAPTURE, ADMIT, one cancellation and the consuming action. A MAIN
 * birth that fails twice in a row fails each call with ENOMEM before any
 * construction. init_session_case states what follows every stop. The rows at
 * ADMIT and at the last RESTORE, the runs refused throughout, the refused
 * references and the failed births also make successor calls, and the stops at
 * those two actions, the refused references and the failed births are each
 * also followed by an immediate destruction. */
static void
test_prepared_init_session(init_route_row_t row, const char *group)
{
    const unsigned chunk = WL_COLUMNAR_EVAL_STACK_PREPARED_CLEAR_CHUNK;
    const unsigned steps = (unsigned)
        ((sizeof(wl_columnar_eval_stack_unary_prepared_t) + chunk - 1u)
        / chunk);
    const unsigned construct = 6u + steps;
    const init_program_t *program = row == INIT_ROUTE_RECURSIVE
        ? &init_recursive_program : &init_join_program;
    const bool snapshot = row == INIT_ROUTE_SNAPSHOT;
    const bool observed = row == INIT_ROUTE_OBSERVED;
    const bool general = observed || snapshot;
    init_outcome_t healthy;
    init_session_case(program, snapshot, observed,
        &(init_plan_t){.construction = 1u, .successors = true}, &healthy);
    CHECK(!healthy.result && healthy.constructions
        && healthy.calls == healthy.constructions * construct
        && healthy.target_calls == construct && !healthy.route_mixed);
    CHECK(healthy.route.recursive_route == (row == INIT_ROUTE_RECURSIVE)
        && healthy.route.general_observed == general
        && healthy.route.origin_owned == general
        && healthy.route.adopted == general);
    CHECK(healthy.births == 1u && healthy.births_active == general);
    CHECK(healthy.busy_refused == !snapshot);
    CHECK(healthy.constructions > 1u);
    /* Compare every group with its own real reference. Never split a
     * retained grant, refusal sequence or cancellation from its retry. */
    if (!group || !strcmp(group, "paths"))
        init_paths(program, snapshot, observed, &healthy);
    if (!group || !strcmp(group, "payments"))
        init_payments(program, snapshot, observed, &healthy, row, steps);
    if (!group || !strcmp(group, "stages"))
        init_stages(program, snapshot, observed, &healthy, steps);
    if (!group || !strcmp(group, "refusals"))
        init_refusals(program, snapshot, observed, &healthy, row, steps);
}

/* A PARKED parent adopted by a promoted STEP. With a delta callback, the rule
 * r(x) :- a(x,y), which copies column 0 of a two-column INT64 EDB, is not
 * generally observed when the step is created: it lowers to VARIABLE, an
 * identity MAP of column 0 and CONSOLIDATE, a shape the creation-time shape
 * read does not flag (a MAP of column 1 is flagged and born general). So the
 * parent's MAIN is born cold, before the Original BEGIN, and parked. The
 * observed preflight returns ENOTSUP at phase 2 on the declared width, the
 * step is promoted and the observed drive adopts the PARKED parent: it
 * reaches checkpoint 49, whose only call site follows the adoption test, and
 * births no second MAIN. */
extern void (*wl_columnar_session_test_observed_preflight_checkpoint)(
    wl_evaluation_control_t *, unsigned, size_t);
extern void (*wl_columnar_session_test_observed_transaction_checkpoint)(
    wl_evaluation_control_t *, unsigned, uint32_t,
    const wl_columnar_eval_private_bindings_t *);

enum { PARKED_STOP_NONE, PARKED_STOP_PHASE2, PARKED_STOP_49 };

typedef struct {
    int result;
    unsigned births, births_active, cp49, cp50, preflight_count;
    unsigned preflight[16][2];
} parked_run_t;

typedef struct {
    parked_run_t first, retry;
    uint64_t at49, consumed;
} parked_outcome_t;

static parked_run_t *parked_run;
static uint64_t *parked_at49;
static unsigned parked_stop;
static bool parked_stopped;

static void
parked_preflight(wl_evaluation_control_t *control, unsigned phase,
    size_t byte)
{
    parked_run_t *run = parked_run;
    CHECK(run->preflight_count < 16);
    run->preflight[run->preflight_count][0] = phase;
    run->preflight[run->preflight_count++][1] = (unsigned)byte;
    if (parked_stop == PARKED_STOP_PHASE2 && !parked_stopped && phase == 2) {
        parked_stopped = true;
        wl_evaluation_control_request_cancel(control);
    }
}

static void
parked_transaction(wl_evaluation_control_t *control, unsigned phase,
    uint32_t index, const wl_columnar_eval_private_bindings_t *bindings)
{
    (void)index; (void)bindings;
    if (phase == 50) ++parked_run->cp50;
    if (phase != 49) return;
    if (!parked_run->cp49++ && parked_at49) {
        uint64_t attempt = wl_evaluation_control_active_attempt_id(control);
        CHECK(attempt && !wl_evaluation_control_test_active_consumed(control,
            attempt, parked_at49));
        parked_at49 = NULL;
    }
    if (parked_stop == PARKED_STOP_49 && !parked_stopped) {
        parked_stopped = true;
        wl_evaluation_control_request_cancel(control);
    }
}

typedef struct {
    int64_t rows[8];
    unsigned count;
} parked_capture_t;

static void
parked_delta(const char *name, const int64_t *row, uint32_t width,
    int difference, void *data)
{
    if (strcmp(name, "r")) return;
    parked_capture_t *capture = data;
    CHECK(width == 1 && difference == 1 && capture->count < 8);
    capture->rows[capture->count++] = row[0];
}

static void
parked_drive(wl_session_t *session, parked_run_t *run)
{
    init_counters_reset(NULL);
    *run = (parked_run_t){0};
    parked_run = run;
    run->result = EAGAIN;
    for (unsigned turn = 0; run->result == EAGAIN; ++turn) {
        CHECK(turn < 1000000);
        run->result = wl_session_step(session);
    }
    run->births = init_births; run->births_active = init_births_active;
}

/* One controlled STEP of TEXT under LIMIT (0: none) and STOP, beside an
 * uncontrolled reference with the same callback. A stopped run publishes
 * nothing; after a control reset with no limit the same session completes
 * and equals the reference, and the Original's references return to their
 * count before the session existed. */
static void
parked_case(const char *text, const int64_t *rows, uint32_t count,
    uint32_t width, uint64_t limit, unsigned stop, parked_outcome_t *out)
{
    wirelog_error_t error;
    wirelog_program_t *parsed = wirelog_parse_string(text, &error);
    wl_plan_t *plan = NULL;
    CHECK(parsed && !wl_plan_from_program(parsed, &plan));
    /* Every program here lowers to one VARIABLE, MAP(col0), CONSOLIDATE rule;
     * whether the step is general at creation depends on the source width
     * and the MAP expression alone. */
    CHECK(plan->stratum_count == 1 && plan->strata[0].relation_count == 1);
    const wl_plan_relation_t *rule = &plan->strata[0].relations[0];
    CHECK(rule->op_count == 3 && rule->ops[0].op == WL_PLAN_OP_VARIABLE
        && rule->ops[1].op == WL_PLAN_OP_MAP
        && rule->ops[2].op == WL_PLAN_OP_CONSOLIDATE
        && rule->ops[1].project_count == 1 && rule->ops[1].project_indices
        && rule->ops[1].project_indices[0] == 0);
    wl_evaluation_control_t *control = NULL;
    CHECK(!wl_evaluation_control_create(limit, &control));
    uint64_t references = 0, after = 0;
    CHECK(!wl_evaluation_control_test_references(control, &references));
    wl_session_options_t options;
    wl_session_options_init(&options);
    options.evaluation_control = control;
    wl_session_t *session = NULL, *raw = NULL;
    CHECK(!wl_session_create_with_options(wl_backend_columnar(), plan, 1,
        &options, &session));
    CHECK(!wl_session_create(wl_backend_columnar(), plan, 1, &raw));
    parked_capture_t events = {0}, reference = {0};
    wl_session_set_delta_cb(session, parked_delta, &events);
    wl_session_set_delta_cb(raw, parked_delta, &reference);
    CHECK(!wl_session_insert(session, "a", rows, count, width));
    CHECK(!wl_session_insert(raw, "a", rows, count, width));
    *out = (parked_outcome_t){0};
    parked_at49 = &out->at49;
    parked_stop = stop; parked_stopped = false;
    wl_columnar_session_test_main_birth = init_main_birth;
    wl_columnar_session_test_observed_preflight_checkpoint = parked_preflight;
    wl_columnar_session_test_observed_transaction_checkpoint =
        parked_transaction;
    parked_drive(session, &out->first);
    wl_col_session_t *columnar = (wl_col_session_t *)session;
    if (out->first.result) {
        const col_rel_t *stopped = session_find_rel(columnar, "r");
        CHECK(!stopped || !stopped->nrows);
        CHECK(!events.count);
        CHECK(!wl_evaluation_control_reset(control)
            && !wl_evaluation_control_configure(control, 0));
        parked_stop = PARKED_STOP_NONE;
        parked_drive(session, &out->retry);
        CHECK(!out->retry.result);
    }
    wl_columnar_session_test_main_birth = NULL;
    wl_columnar_session_test_observed_preflight_checkpoint = NULL;
    wl_columnar_session_test_observed_transaction_checkpoint = NULL;
    parked_run = NULL; parked_at49 = NULL;
    parked_run_t reference_run;
    parked_drive(raw, &reference_run);
    CHECK(!reference_run.result && reference.count);
    wl_evaluation_control_report_t report;
    CHECK(!wl_evaluation_control_report(control, &report)
        && !report.result && !wl_evaluation_control_active_attempt_id(control));
    out->consumed = report.consumed;
    CHECK(events.count == reference.count
        && !memcmp(events.rows, reference.rows,
        reference.count * sizeof(reference.rows[0])));
    CHECK(init_relations_equal(session_find_rel(columnar, "r"),
        session_find_rel((wl_col_session_t *)raw, "r")));
    CHECK(!columnar->cleanup_active && !columnar->cleanup_pending
        && !columnar->cleanup_reserved_bytes);
    CHECK(!wl_session_try_destroy(&session) && !wl_session_try_destroy(&raw));
    CHECK(!wl_evaluation_control_test_references(control, &after)
        && after == references);
    wl_evaluation_control_release(control);
    wl_plan_free(plan);
    wirelog_program_free(parsed);
}

static bool
parked_preflight_is(const parked_run_t *run, const unsigned (*want)[2],
    unsigned count)
{
    if (run->preflight_count != count) return false;
    for (unsigned i = 0; i < count; ++i)
        if (run->preflight[i][0] != want[i][0]
            || run->preflight[i][1] != want[i][1]) return false;
    return true;
}

static const int64_t parked_rows[] = {1, 10, 2, 20, 2, 30};
static const int64_t narrow_rows[] = {1, 2};

/* The rows, by where the first run stops. The checkpoints of the observed
 * preflight on source "a" are (1,0), (2,0) and (2,1); the action after them
 * charges and returns ENOTSUP on the width. C is the Original's consumption
 * at checkpoint 49 and T the whole run's.
 *
 * - limit T completes as the healthy run; limit T-1 stops at the last charge,
 *   after the adoption, and the retry births no MAIN;
 * - limit C-1 refuses the observed drive's 64-unit entry charge, before the
 *   adoption test: the stopped attempt retires the parked parent, and the
 *   retry, a promoted step, births its one MAIN inside the attempt;
 * - limit C adopts and then refuses the 64-unit transaction charge, which
 *   keeps the transaction for WORK_LIMIT: the retry births no MAIN and does
 *   not pass checkpoint 49 again;
 * - a cancellation at checkpoint (2,0), before the promotion, leaves the step
 *   unpromoted: the retry births a cold MAIN again, resumes the preflight at
 *   (2,1) and adopts;
 * - a cancellation at checkpoint 49 still adopts, then disposes of the
 *   transaction at the 64-unit charge: the retry births its MAIN inside the
 *   attempt.
 *
 * Every stop publishes nothing and every retry equals the reference. */
static void
test_prepared_parent_parked(void)
{
    static const char wide[] = ".decl a(x:int64,y:int64)\n"
        ".decl r(x:int64)\nr(x) :- a(x,y).\n";
    static const char narrow[] = ".decl a(x:int64)\n"
        ".decl r(x:int64)\nr(x) :- a(x).\n";
    static const char general[] = ".decl a(x:int64)\n"
        ".decl r(x:int64)\nr(x + 1) :- a(x).\n";
    static const unsigned full[][2] = {{1, 0}, {2, 0}, {2, 1}};
    static const unsigned head[][2] = {{1, 0}, {2, 0}};
    static const unsigned tail[][2] = {{2, 1}};
    parked_outcome_t h, o;
    parked_case(wide, parked_rows, 3, 2, 0, PARKED_STOP_NONE, &h);
    CHECK(!h.first.result && h.first.births == 1u
        && !h.first.births_active && h.first.cp49 == 1u
        && h.first.cp50 == 1u && parked_preflight_is(&h.first, full, 3)
        && h.at49 && h.consumed > h.at49);
    /* Contrasts: the narrow observer never reaches the observed drive, and a
     * plan general at creation births its MAIN inside the attempt. */
    parked_case(narrow, narrow_rows, 2, 1, 0, PARKED_STOP_NONE, &o);
    CHECK(!o.first.result && o.first.births == 1u && !o.first.births_active
        && !o.first.cp49 && o.first.preflight_count
        && o.first.preflight[o.first.preflight_count - 1u][0] == 8u);
    parked_case(general, narrow_rows, 2, 1, 0, PARKED_STOP_NONE, &o);
    CHECK(!o.first.result && o.first.births == 1u
        && o.first.births_active == 1u && o.first.cp49 == 1u
        && !o.first.preflight_count);

    parked_case(wide, parked_rows, 3, 2, h.consumed, PARKED_STOP_NONE, &o);
    CHECK(!o.first.result && o.consumed == h.consumed && o.first.cp49 == 1u
        && o.first.births == 1u && !o.first.births_active);
    parked_case(wide, parked_rows, 3, 2, h.consumed - 1u, PARKED_STOP_NONE,
        &o);
    CHECK(o.first.result == WL_EVALUATION_CONTROL_WORK_LIMIT
        && o.first.cp49 == 1u && o.first.cp50 == 1u
        && o.first.births == 1u && !o.first.births_active
        && !o.retry.births && !o.retry.cp49 && !o.retry.preflight_count);
    parked_case(wide, parked_rows, 3, 2, h.at49 - 1u, PARKED_STOP_NONE, &o);
    CHECK(o.first.result == WL_EVALUATION_CONTROL_WORK_LIMIT
        && !o.first.cp49 && o.first.births == 1u && !o.first.births_active
        && parked_preflight_is(&o.first, full, 3)
        && o.retry.births == 1u && o.retry.births_active == 1u
        && o.retry.cp49 == 1u && !o.retry.preflight_count);
    parked_case(wide, parked_rows, 3, 2, h.at49, PARKED_STOP_NONE, &o);
    CHECK(o.first.result == WL_EVALUATION_CONTROL_WORK_LIMIT
        && o.first.cp49 == 1u && o.first.cp50 == 1u
        && o.first.births == 1u && !o.first.births_active
        && !o.retry.births && !o.retry.cp49 && !o.retry.preflight_count);
    parked_case(wide, parked_rows, 3, 2, 0, PARKED_STOP_PHASE2, &o);
    CHECK(o.first.result == WL_EVALUATION_CONTROL_CANCELLED
        && !o.first.cp49 && o.first.births == 1u && !o.first.births_active
        && parked_preflight_is(&o.first, head, 2)
        && o.retry.births == 1u && !o.retry.births_active
        && o.retry.cp49 == 1u && parked_preflight_is(&o.retry, tail, 1));
    parked_case(wide, parked_rows, 3, 2, 0, PARKED_STOP_49, &o);
    CHECK(o.first.result == WL_EVALUATION_CONTROL_CANCELLED
        && o.first.cp49 == 1u && o.first.births == 1u
        && !o.first.births_active
        && o.retry.births == 1u && o.retry.births_active == 1u
        && o.retry.cp49 == 1u && !o.retry.preflight_count);
}

static uint64_t
abort_consume_limit(const wl_col_session_t *session,
    wl_columnar_eval_serial_framed_host_action_t action, uint64_t limit)
{
    if (!session->cleanup_active || abort_consume_stage == 13) return limit;
    wl_columnar_eval_stack_test_auto_observation_t observation;
    CHECK(!wl_columnar_eval_stack_test_auto_observe(session->cleanup_active,
        session, &observation));
    if (!observation.launch || observation.finish ||
        observation.receipt_phase !=
        WL_COLUMNAR_EVAL_STACK_PREPARED_ACKED) return limit;
    if (abort_consume_stage == 0
        && action == WL_COLUMNAR_EVAL_SERIAL_FRAMED_ADVANCE) {
        pending_launch = observation.launch;
        pending_launch_id = observation.launch_id;
        wl_evaluation_control_request_cancel(session->base.evaluation_control);
        ++abort_consume_stage;
        return 895;
    }
    if (action == WL_COLUMNAR_EVAL_SERIAL_FRAMED_ABORT) {
        CHECK(observation.launch == pending_launch
            && observation.launch_id == pending_launch_id);
        CHECK(!wl_evaluation_control_active_attempt_id(
                (wl_evaluation_control_t *)observation.launch));
        unsigned stage = abort_consume_stage++;
        return stage == 1 ? 895 : 896;
    }
    return limit;
}

static void
test_production_abort_consume(unsigned stop)
{
    const char *text = ".decl edge(x:int64,y:int64)\n"
        ".decl output(x:int64,y:int64)\n"
        "output(x,y) :- edge(x,y).\n"
        "output(x,z) :- output(x,a), edge(a,b), edge(b,z).\n";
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
    CHECK(!wl_session_create_with_options(wl_backend_columnar(), plan, 1,
        &options, &session));
    const int64_t edges[] = {1, 2, 2, 3, 3, 4};
    CHECK(!wl_session_insert(session, "edge", edges, 3, 2));
    abort_consume_stage = 0;
    pending_launch = NULL;
    wl_columnar_session_test_framed_grant_limit = abort_consume_limit;
    int result = EAGAIN;
    for (unsigned turn = 0; abort_consume_stage == 0; ++turn) {
        CHECK(turn < 100000 && result == EAGAIN);
        result = wl_session_step(session);
    }
    CHECK(result == EAGAIN && ((wl_col_session_t *)session)->cleanup_active);
    /* Invoke the actual production host classifier from a genuinely parked
     * session. Public checked destruction correctly refuses this live attempt. */
    CHECK(wl_session_try_destroy(&session) == EBUSY && session);
    CHECK(wl_columnar_session_test_host_abort((wl_col_session_t *)session)
        == WL_EVALUATION_CONTROL_WORK_LIMIT);
    memset(&auto_cuts, 0, sizeof(auto_cuts));
    wl_columnar_session_test_framed_grant_finished = auto_cut_finished;
    wl_columnar_eval_serial_test_pending_sample = pending_sample;
    pending_refs = payers = 0;
    for (pending_stop = 1; pending_stop <= 8; ++pending_stop) {
        pending_seen = 0;
        CHECK(wl_columnar_session_test_host_abort((wl_col_session_t *)session)
            == WL_EVALUATION_CONTROL_CANCELLED);
        CHECK(!auto_cuts.grant && pending_seen == pending_stop &&
            wl_evaluation_control_test_held_samples() - pending_samples == 23);
    }
    wl_columnar_eval_serial_test_pending_sample = NULL;
    /* The one-short ABORT left the CHILD parked. Stop each of its two
     * terminal observations at the exact 896-unit host threshold. */
    memset(&auto_cuts, 0, sizeof(auto_cuts));
    auto_cuts.stops[1] = 11;
    wl_columnar_eval_stack_test_auto_cut = auto_cut;
    wl_columnar_session_test_framed_grant_finished = auto_cut_finished;
    for (unsigned cut = 12; cut <= 13; ++cut) {
        CHECK(wl_columnar_session_test_host_abort((wl_col_session_t *)session)
            == WL_EVALUATION_CONTROL_CANCELLED);
        CHECK(!auto_cuts.grant && auto_cuts.stops[1] == cut &&
            auto_cuts.consumed == 896);
    }
    disposal_start(stop, false);
    CHECK(wl_columnar_session_test_host_abort((wl_col_session_t *)session)
        == (stop ? WL_EVALUATION_CONTROL_CANCELLED : 0));
    disposal_end();
    CHECK(disposal.paid == 896 && disposal.drain == 5);
    wl_columnar_session_test_framed_grant_limit = NULL;
    CHECK(abort_consume_stage == 13);
    CHECK(drive(session, false, NULL) == WL_EVALUATION_CONTROL_CANCELLED);
    wl_col_session_t *columnar = (wl_col_session_t *)session;
    CHECK(!session_find_rel(columnar, "output") && !columnar->cleanup_active
        && !columnar->cleanup_pending && !columnar->cleanup_reserved_bytes);
    wl_evaluation_control_report_t report;
    CHECK(!wl_evaluation_control_report(control, &report)
        && report.result == WL_EVALUATION_CONTROL_CANCELLED
        && !wl_evaluation_control_active_attempt_id(control));
    CHECK(!wl_evaluation_control_reset(control));
    CHECK(!drive(session, false, NULL));
    const col_rel_t *output = session_find_rel(columnar, "output");
    CHECK(output && output->nrows == 4 && output->ncols == 2);
    const int64_t literal[4][2] = {{1, 2}, {1, 4}, {2, 3}, {3, 4}};
    for (unsigned row = 0; row < 4; ++row)
        for (unsigned column = 0; column < 2; ++column)
            CHECK(output->columns[column][row] == literal[row][column]);
    CHECK(!wl_session_try_destroy(&session));
    wl_evaluation_control_release(control);
    wl_plan_free(plan);
    wirelog_program_free(program);
}

static unsigned bound_failure_mode;
static bool bound_failure_injected;
static bool bound_expect_lftj, bound_saw_lftj;
static unsigned bound_turnover_mode;
static bool bound_turned_over;
static uint64_t bound_successor;
static uint64_t bound_metadata_limit;
static unsigned bound_metadata_reports, bound_metadata_factories;
static uint64_t bound_metadata_consumed;
static uint64_t bound_restore_identity, bound_reserved_generation;
static bool bound_factory_reentry;
static bool bound_factory_turned_over;
static unsigned bound_factory_reentries;
static bool bound_receipt_probe, bound_receipt_short_requested;
static unsigned bound_receipt_peer_count, bound_receipt_refusals,
    bound_receipt_acks;
static uint64_t bound_receipt_original;
static wl_evaluation_control_report_t bound_turnover_report;

/* Genuine earlier-head result, observed only while its actual owner is live. */
static bool bound_earlier_head;
static unsigned bound_earlier_candidates, bound_null_ledger_phase12;
static wl_col_session_t *bound_observed_session;
extern int wl_columnar_session_test_retirement_view(
    const wl_col_session_t *, uint64_t [16]);
extern void (*wl_columnar_session_test_retirement_checkpoint)(
    wl_evaluation_control_t *, unsigned, unsigned, uint32_t, const col_rel_t *);

static void
bound_earlier_checkpoint(wl_evaluation_control_t *control, unsigned role,
    unsigned action, uint32_t index, const col_rel_t *target)
{
    (void)control; (void)index;
    uint64_t view[16];
    CHECK(bound_observed_session &&
        !wl_columnar_session_test_retirement_view(bound_observed_session,
        view));
    if (role == 5 && action == 8 && view[14] == 1 && target
        && target->name && !strcmp(target->name, "first")) {
        CHECK(target->memory_governor && target->storage_owner == target
            && target->ncols == 2 && target->nrows == 2
            && target->retained_reserved_bytes > 0);
        ++bound_earlier_candidates;
    }
}

static uint64_t
bound_metadata_capacity(const wl_col_session_t *session,
    wl_columnar_session_metadata_purpose_t purpose, uint64_t limit)
{
    CHECK(purpose == WL_COLUMNAR_SESSION_METADATA_NATIVE_ERROR &&
        limit == 2304);
    ++bound_metadata_factories;
    if (bound_earlier_head) {
        uint64_t view[16];
        CHECK(!wl_columnar_session_test_retirement_view(session, view));
        if (view[11] == 5 && view[14] == 12) {
            /* Capacity is recorded even without a ledger pointer. */
            CHECK(!(view[12] & 2u) && (view[12] & 8u));
            ++bound_null_ledger_phase12;
        }
    }
    if (bound_turnover_mode == 5 && !bound_factory_turned_over
        && bound_metadata_limit == 2304) {
        /* Legal control turnover inside the capacity hook cannot refresh
         * the protected owner proved before this factory call. */
        wl_evaluation_control_t *control = session->base.evaluation_control;
        wl_columnar_eval_serial_framed_attempt_t *ctx = NULL;
        CHECK(!wl_columnar_eval_stack_framed_context(session->cleanup_active,
            (wl_col_session_t *)session, &ctx));
        uint64_t old_id = ctx->attempt_id;
        CHECK(!wl_evaluation_control_active_attempt_id(control)
            && !wl_evaluation_control_reset(control)
            && !wl_evaluation_control_begin(control,
            session->base.operation_admission));
        bound_successor = wl_evaluation_control_active_attempt_id(control);
        CHECK(bound_successor && bound_successor != old_id
            && ctx->attempt_id == old_id
            && wl_columnar_session_test_native_error_phase(session)
            == WL_COLUMNAR_SESSION_NATIVE_ERROR_INERT);
        CHECK(!wl_evaluation_control_report(control, &bound_turnover_report));
        bound_factory_turned_over = true;
    }
    if (bound_factory_reentry) {
        bound_factory_reentry = false;
        wl_session_t *base = &((wl_col_session_t *)session)->base;
        wl_session_t *same = base;
        wl_columnar_session_native_error_phase_t phase =
            wl_columnar_session_test_native_error_phase(session);
        CHECK(wl_session_step(base) == EBUSY
            && wl_session_try_destroy(&same) == EBUSY && same == base
            && wl_columnar_session_test_native_error_phase(session) == phase);
        ++bound_factory_reentries;
    }
    return bound_metadata_limit ? bound_metadata_limit : limit;
}

static void
bound_exhaust_identities(void)
{
    wl_evaluation_control_t *probe = NULL;
    CHECK(!bound_restore_identity && !wl_evaluation_control_create(0, &probe));
    bound_restore_identity = wl_evaluation_control_identity(probe) + 1;
    wl_evaluation_control_release(probe);
    CHECK(!wl_evaluation_control_test_seed_next_identity(UINT64_MAX));
}

static void
bound_before_private_birth(const wl_col_session_t *session, unsigned action,
    bool forward_child, bool born)
{
    if (action != WL_COLUMNAR_EVAL_SERIAL_FRAMED_NATIVE_CLEANUP) return;
    CHECK(!born && !forward_child && session->cleanup_active &&
        wl_columnar_session_test_native_error_phase(session) ==
        WL_COLUMNAR_SESSION_NATIVE_ERROR_CHILD);
    wl_columnar_session_test_ordinary_finance_entry = NULL;
    bound_exhaust_identities();
}

static uint64_t
bound_failure_limit(const wl_col_session_t *session,
    wl_columnar_eval_serial_framed_host_action_t action, uint64_t limit)
{
    if (bound_turnover_mode == 4 && bound_failure_mode == 2 &&
        !bound_receipt_probe && !bound_earlier_head &&
        !bound_restore_identity &&
        action == WL_COLUMNAR_EVAL_SERIAL_FRAMED_NATIVE_CLEANUP &&
        wl_columnar_session_test_native_error_phase(session) ==
        WL_COLUMNAR_SESSION_NATIVE_ERROR_CHILD)
        bound_exhaust_identities();
    if (bound_receipt_probe
        && action == WL_COLUMNAR_EVAL_SERIAL_FRAMED_RECEIPT_ACK) {
        const wl_columnar_eval_cleanup_receipt_t *receipt =
            &session->cleanup_receipts[bound_receipt_peer_count];
        CHECK(!session->cleanup_active
            && receipt->state == WL_COLUMNAR_EVAL_CLEANUP_RECEIPT_FREED
            && receipt->key.operation_attempt_id == bound_receipt_original);
        if (!bound_receipt_short_requested) {
            bound_receipt_short_requested = true;
            return 383;
        }
        return 384;
    }
    if (!session->cleanup_active) return limit;
    if (bound_failure_injected) {
        if (bound_turnover_mode && !bound_turned_over) {
            wl_columnar_eval_serial_framed_attempt_t *ctx = NULL;
            if (!wl_columnar_eval_stack_framed_context(session->cleanup_active,
                (wl_col_session_t *)session, &ctx)
                && wl_columnar_eval_stack_auto_error_drain(ctx)) {
                CHECK(wl_columnar_eval_stack_auto_cleanup_current(session));
                CHECK(!wl_columnar_eval_stack_auto_cleanup_shape(session, ctx));
                CHECK(!wl_columnar_eval_stack_auto_cleanup_ready(session)
                    && wl_columnar_eval_stack_auto_cleanup_ready(NULL) ==
                    EINVAL);
                wl_columnar_eval_serial_framed_attempt_t copy;
                memcpy(&copy, ctx, sizeof(copy));
                CHECK(wl_columnar_eval_stack_auto_cleanup_shape(session,
                    &copy) == EINVAL
                    && wl_columnar_eval_stack_auto_cleanup_shape(NULL,
                    ctx) == EINVAL
                    && !wl_columnar_eval_stack_auto_cleanup_current(NULL)
                    && !memcmp(ctx, &copy, sizeof(copy)));
                wl_evaluation_control_t *control =
                    session->base.evaluation_control;
                bound_receipt_original = ctx->attempt_id;
                int cause = bound_failure_mode == 2
                    ? WL_EVALUATION_CONTROL_CANCELLED
                    : WL_EVALUATION_CONTROL_WORK_LIMIT;
                CHECK(wl_evaluation_control_active_attempt_id(control) ==
                    ctx->attempt_id);
                CHECK(wl_evaluation_control_finish(control,
                    session->base.operation_admission, cause, 0) == cause);
                wl_evaluation_control_report_t ended;
                CHECK(!wl_evaluation_control_report(control, &ended)
                    && ended.attempt_id == ctx->attempt_id &&
                    ended.result == cause
                    && !ended.cleanup_status);
                if (bound_turnover_mode > 1 && bound_turnover_mode != 5)
                    CHECK(!wl_evaluation_control_reset(control));
                if (bound_turnover_mode > 2 && bound_turnover_mode != 5) {
                    CHECK(!wl_evaluation_control_begin(control,
                        session->base.operation_admission));
                    bound_successor =
                        wl_evaluation_control_active_attempt_id(control);
                    CHECK(bound_successor &&
                        bound_successor != ctx->attempt_id);
                    if (bound_turnover_mode == 3)
                        CHECK(!wl_evaluation_control_finish(control,
                            session->base.operation_admission, 0, 0));
                }
                CHECK(!wl_evaluation_control_report(control,
                    &bound_turnover_report));
                bound_turned_over = true;
            }
        }
        return limit;
    }
    wl_columnar_eval_stack_test_auto_observation_t observation;
    CHECK(!wl_columnar_eval_stack_test_auto_observe(session->cleanup_active,
        session, &observation));
    if (bound_failure_mode >= 2) {
        if (observation.finish || observation.receipt_phase !=
            WL_COLUMNAR_EVAL_STACK_PREPARED_JOIN_HEAD) return limit;
        CHECK(observation.saved_binding && observation.launch);
        if (bound_failure_mode == 2)
            wl_evaluation_control_request_cancel(
                session->base.evaluation_control);
        else CHECK(wl_evaluation_control_charge(
                    session->base.evaluation_control,
                    UINT64_MAX) == WL_EVALUATION_CONTROL_WORK_LIMIT);
    } else {
        wl_columnar_eval_serial_framed_attempt_t *ctx = NULL;
        if (wl_columnar_eval_stack_framed_context(session->cleanup_active,
            (wl_col_session_t *)session, &ctx) || !ctx->child_bound
            || ctx->phase != WL_COLUMNAR_EVAL_SERIAL_FRAMED_CHILD
            || ctx->child.phase !=
            WL_COLUMNAR_EVAL_PLAN_NUMERIC_COMPOSE_UNARY_CHILD)
            return limit;
        wl_columnar_filter_context_t *filter = NULL;
        CHECK(!wl_columnar_eval_stack_filter_context_owned(
                session->cleanup_active,
                &filter, &ctx->child));
        if (filter->stage != WL_COLUMNAR_FILTER_STAGE_JOIN_DECIDE) return limit;
        unsigned joins = 0;
        for (unsigned i = 0; i <= ctx->child.cursor; ++i)
            if (ctx->child.plan->ops[i].op == WL_PLAN_OP_JOIN) ++joins;
        if (joins != bound_failure_mode + 1) return limit;
        if (bound_expect_lftj) {
            CHECK(ctx->child.lftj.identity == &ctx->child.lftj
                && ctx->child.lftj.phase == WL_COLUMNAR_LFTJ_ATTEMPT_DONE
                && wl_columnar_eval_stack_auto_cleanup_shape(session,
                ctx) == EINVAL
                && wl_columnar_eval_stack_auto_cleanup_ready(session) ==
                EINVAL);
            bound_saw_lftj = true;
        } else CHECK(wl_columnar_eval_stack_auto_cleanup_shape(session,
                ctx) == EINVAL
                && wl_columnar_eval_stack_auto_cleanup_ready(session) ==
                EINVAL);
        /* The genuine live decision has no semantic error yet; structural
         * observations never turn it into an authorized cleanup destination. */
        CHECK(ctx->private_bindings && ctx->private_bindings->dynamic_entries
            && observation.saved_binding == ctx->private_bindings
            && observation.saved_binding_generation ==
            ctx->private_bindings->generation);
        if (bound_failure_mode == 1)
            CHECK(observation.receipt_phase ==
                WL_COLUMNAR_EVAL_STACK_PREPARED_ACKED && observation.committed);
        uint64_t consumed;
        wl_evaluation_control_t *control = session->base.evaluation_control;
        uint64_t id = wl_evaluation_control_active_attempt_id(control);
        CHECK(!wl_evaluation_control_test_active_consumed(control, id,
            &consumed)
            && consumed < UINT64_MAX - 256);
        CHECK(!wl_evaluation_control_charge(control,
            UINT64_MAX - 1 - consumed - 255));
    }
    bound_failure_injected = true;
    return limit;
}

static void
bound_check_original(const wl_session_t *session)
{
    wl_evaluation_control_report_t report;
    CHECK(!wl_evaluation_control_report(session->evaluation_control, &report));
    CHECK(report.attempt_id == bound_turnover_report.attempt_id
        && report.result == bound_turnover_report.result
        && report.limit == bound_turnover_report.limit
        && report.consumed == bound_turnover_report.consumed
        && report.stop_reason == bound_turnover_report.stop_reason
        && report.execution_status == bound_turnover_report.execution_status
        && report.cleanup_status == bound_turnover_report.cleanup_status);
    if (bound_turnover_mode == 4
        || (bound_turnover_mode == 5 && bound_factory_turned_over)) {
        uint64_t work;
        CHECK(!wl_evaluation_control_test_active_consumed(
                session->evaluation_control,
                bound_successor, &work) && !work);
    } else CHECK(!wl_evaluation_control_active_attempt_id(
                session->evaluation_control));
}

static void
bound_metadata_finished(const wl_col_session_t *session,
    wl_columnar_eval_serial_framed_host_action_t action,
    wl_evaluation_control_t *grant, int protocol)
{
    (void)session; (void)protocol;
    if (bound_receipt_probe
        && action == WL_COLUMNAR_EVAL_SERIAL_FRAMED_RECEIPT_ACK) {
        wl_evaluation_control_report_t report;
        CHECK(!wl_evaluation_control_report(grant, &report));
        if (protocol == WL_EVALUATION_CONTROL_WORK_LIMIT) {
            CHECK(!report.consumed);
            ++bound_receipt_refusals;
        } else {
            CHECK(!protocol && report.consumed == 384);
            ++bound_receipt_acks;
        }
    }

}

/* The engine has already finished/detached/released private metadata.
* Only this seven-field value copy is available to instrumentation. */
static void
bound_metadata_report(const wl_col_session_t *session,
    wl_columnar_session_metadata_purpose_t purpose,
    wl_columnar_session_metadata_event_t event, int protocol,
    wl_evaluation_control_report_t report)
{
    (void)session; (void)protocol;
    CHECK(purpose == WL_COLUMNAR_SESSION_METADATA_NATIVE_ERROR
        && (bound_restore_identity || report.attempt_id == 1) &&
        !report.execution_status
        && !report.cleanup_status);
    if (bound_restore_identity) {
        wl_evaluation_control_report_t actual;
        if (!wl_evaluation_control_report(session->k3_emergency_grants[2],
            &actual)){
            CHECK(actual.attempt_id == report.attempt_id &&
                report.attempt_id > bound_reserved_generation);
            bound_reserved_generation = report.attempt_id;
        } else CHECK(report.attempt_id == 1);
    }
    CHECK(report.limit == (bound_metadata_limit ? bound_metadata_limit : 2304));
    if (event == WL_COLUMNAR_SESSION_METADATA_SETUP_REFUSED) {
        CHECK(report.result == WL_EVALUATION_CONTROL_WORK_LIMIT
            && report.stop_reason == WL_EVALUATION_CONTROL_WORK_LIMIT
            && !report.consumed && protocol == EAGAIN);
    } else {
        CHECK(event == WL_COLUMNAR_SESSION_METADATA_BODY_RETURNED
            && !report.result && !report.stop_reason &&
            report.consumed == 2304);
    }
    bound_metadata_consumed = report.consumed;
    ++bound_metadata_reports;
}

typedef struct { wl_session_t *session; int result; } bound_peer_t;
static void *
bound_foreign_step(void *argument)
{
    bound_peer_t *peer = argument;
    CHECK(!wl_columnar_eval_stack_auto_cleanup_current(
            (wl_col_session_t *)peer->session));
    CHECK(wl_columnar_eval_stack_auto_cleanup_ready(
            (wl_col_session_t *)peer->session) == EBUSY);
    peer->result = wl_session_step(peer->session);
    return NULL;
}

static void
bound_foreign_refusal(wl_session_t *session)
{
    wl_col_session_t *columnar = (wl_col_session_t *)session;
    wl_columnar_session_native_error_phase_t phase =
        wl_columnar_session_test_native_error_phase(columnar);
    wl_columnar_eval_stack_cleanup_frame_t *frame = columnar->cleanup_active;
    uint64_t bytes = columnar->cleanup_reserved_bytes;
    bound_peer_t peer = {.session = session};
    wl_thread_t thread;
    CHECK(!wl_thread_create(&thread, bound_foreign_step, &peer));
    CHECK(!wl_thread_join(&thread));
    if (wl_columnar_session_test_native_error_phase(columnar) != phase)
        fprintf(stderr, "foreign native cleanup result=%d phase=%u->%u\n",
            peer.result, (unsigned)phase,
            (unsigned)wl_columnar_session_test_native_error_phase(columnar));
    CHECK((peer.result == EBUSY || peer.result == EINVAL)
        && wl_columnar_session_test_native_error_phase(columnar) == phase
        && columnar->cleanup_active == frame &&
        columnar->cleanup_reserved_bytes == bytes);
    CHECK(session->backend->session_controlled_step_state(session)
        == WL_CONTROLLED_STEP_NATIVE_ERROR_CLEANUP_PENDING);
    bound_check_original(session);
    wl_session_t *same = session;
    CHECK(wl_session_try_destroy(&same) == EBUSY && same == session);
}

static void
bound_metadata_refusal(wl_session_t *session, bool factory)
{
    wl_col_session_t *columnar = (wl_col_session_t *)session;
    wl_columnar_session_native_error_phase_t phase =
        wl_columnar_session_test_native_error_phase(columnar);
    wl_columnar_eval_stack_cleanup_frame_t *frame = columnar->cleanup_active;
    uint64_t bytes = columnar->cleanup_reserved_bytes;
    unsigned reports = bound_metadata_reports;
    unsigned factories = bound_metadata_factories;
    uint64_t restore_identity = 0;
    if (factory) {
        /* A real create-error branch, outside the capacity hook. No other
         * creator runs in this quiescent fixture. The saved next identity
         * has never been issued; restore it before any retry/cleanup. */
        wl_evaluation_control_t *probe = NULL;
        CHECK(!wl_evaluation_control_create(0, &probe));
        uint64_t identity = wl_evaluation_control_identity(probe);
        CHECK(identity && identity < UINT64_MAX - 1);
        restore_identity = identity + 1;
        wl_evaluation_control_release(probe);
        CHECK(!wl_evaluation_control_test_seed_next_identity(UINT64_MAX));
    } else bound_metadata_limit = 2303;
    int result = wl_session_step(session);
    if (factory)
        CHECK(!wl_evaluation_control_test_seed_next_identity(restore_identity));
    bound_metadata_limit = 0;
    CHECK(result == EAGAIN && bound_metadata_factories == factories + 1);
    if (factory) CHECK(bound_metadata_reports == reports);
    else CHECK(bound_metadata_reports == reports + 1 &&
            !bound_metadata_consumed);
    CHECK(wl_columnar_session_test_native_error_phase(columnar) == phase
        && columnar->cleanup_active == frame &&
        columnar->cleanup_reserved_bytes == bytes
        && session->backend->session_controlled_step_state(session)
        == WL_CONTROLLED_STEP_NATIVE_ERROR_CLEANUP_PENDING);
    bound_check_original(session);
    wl_session_t *same = session;
    CHECK(wl_session_try_destroy(&same) == EBUSY && same == session);
    capture_t image = {0};
    CHECK(wl_session_snapshot(session, on_tuple, &image) == EBUSY
        && wl_session_snapshot(session, NULL, NULL) == EBUSY && !image.count);
    const int64_t duplicate[] = {1, 10};
    CHECK(wl_session_insert(session, "a", duplicate, 1, 2) == EBUSY);
    CHECK(wl_session_inspection_begin(session) ==
        WIRELOG_SOURCE_QUERY_UNSUPPORTED);
    /* v1 refuses controlled inspection before acquiring its reservation;
     * source_query requires that reservation and cannot be called here. */
    wirelog_on_delta_fn callback = columnar->delta_cb;
    void *userdata = columnar->delta_data;
    wl_session_set_delta_cb(session, NULL, NULL);
    CHECK(columnar->delta_cb == callback && columnar->delta_data == userdata);
}

extern void (*wl_columnar_eval_serial_test_body_native)(
    const wl_columnar_eval_serial_framed_host_request_t *,
    const wl_session_source_finance_t *);
extern void (*wl_columnar_eval_serial_test_source_finish)(
    const wl_session_source_finance_t *);
static wl_col_session_t *bound_cleanup_session;
static const wl_session_source_finance_t *bound_cleanup_body;
static wl_evaluation_control_t *bound_proof_stop;
static uint64_t bound_proof_id;
static bool bound_old_native, bound_old_observed, bound_old_abort;
static int bound_old_cause;
static wl_columnar_eval_stack_cleanup_frame_t *bound_old_frame;
static uint64_t bound_gateway_generation;
static bool bound_gateway_paid, bound_cleanup_prepared;

static void
bound_cleanup_gateway(
    const wl_columnar_eval_serial_framed_host_request_t *request,
    const wl_session_source_finance_t *body)
{
    if (request->action != WL_COLUMNAR_EVAL_SERIAL_FRAMED_NATIVE_CLEANUP ||
        bound_gateway_paid) return;
    CHECK(request->capture_only && request->private_bindings &&
        request->capture_out &&
        request->operation_id == bound_receipt_original &&
        request->funding_id &&
        body->ordinary_join && body->observed_host && body->active &&
        body->control != request->funding &&
        body->control != request->operation &&
        request->funding != request->operation &&
        wl_evaluation_control_active_attempt_id(request->funding) ==
        request->funding_id &&
        wl_evaluation_control_active_attempt_id(body->control) == body->id);
    wl_columnar_eval_serial_framed_attempt_t *ctx = NULL;
    CHECK(!wl_columnar_eval_stack_framed_context(
            bound_cleanup_session->cleanup_active,
            bound_cleanup_session, &ctx));
    if (!bound_proof_stop) {
        bound_old_frame = ctx->frame;
        bound_old_native = ctx->native_cleanup;
        bound_old_observed = ctx->observed_native_cleanup;
        bound_old_abort = ctx->abort_requested;
        bound_old_cause = ctx->primary_result;
    } else {
        wl_evaluation_control_report_t stopped;
        CHECK(ctx->frame == bound_old_frame &&
            ctx->native_cleanup == bound_old_native &&
            ctx->observed_native_cleanup == bound_old_observed &&
            ctx->abort_requested == bound_old_abort &&
            ctx->primary_result == bound_old_cause &&
            !wl_evaluation_control_report(bound_proof_stop, &stopped) &&
            stopped.attempt_id == bound_proof_id && stopped.limit == 672 &&
            stopped.consumed == (bound_cleanup_prepared ? 224u : 320u) &&
            stopped.result == WL_EVALUATION_CONTROL_CANCELLED &&
            !stopped.execution_status && !stopped.cleanup_status);
    }
    CHECK(body->charged == 528 || body->charged == 560);
    bound_cleanup_prepared = body->charged == 528;
    bound_gateway_generation = body->id;
    bound_cleanup_body = body;
}

static void
bound_cleanup_gateway_finish(const wl_session_source_finance_t *body)
{
    if (!bound_cleanup_body || body != bound_cleanup_body ||
        bound_gateway_paid) return;
    CHECK(body->active && body->id != bound_gateway_generation &&
        body->limit == 672 &&
        body->charged == (bound_cleanup_prepared ? 224u : 320u));
    if (!bound_proof_stop) {
        bound_proof_stop = body->control; bound_proof_id = body->id;
        CHECK(!wl_evaluation_control_retain(bound_proof_stop));
        wl_evaluation_control_request_cancel(body->control);
        return;
    }
    wl_evaluation_control_release(bound_proof_stop);
    bound_proof_stop = NULL;
    bound_gateway_paid = true;
    bound_cleanup_body = NULL;
}

static wl_evaluation_control_t *bound_cleanup_private;
static uint64_t bound_cleanup_id, bound_cleanup_work;
static unsigned bound_cleanup_refusals;

static void
bound_cleanup_request(const wl_session_source_finance_t *body, bool rebound)
{
    if (rebound != (bound_cleanup_refusals == 1) ||
        bound_cleanup_refusals >= 2 || bound_cleanup_private) return;
    CHECK(bound_cleanup_session->cleanup_active && body->ordinary_join &&
        !body->preserved_body && body->observed_host && body->active &&
        body->limit == 672 && body->charged == (rebound ? 0u : 345u) &&
        body->control != bound_cleanup_session->base.evaluation_control &&
        body->id == wl_evaluation_control_active_attempt_id(body->control));
    bound_cleanup_private = body->control;
    CHECK(!wl_evaluation_control_retain(bound_cleanup_private));
    bound_cleanup_id = body->id;
    bound_cleanup_work = body->charged;
    if (rebound)
        CHECK(wl_evaluation_control_charge_attempt(body->control, body->id,
            UINT64_MAX) == WL_EVALUATION_CONTROL_WORK_LIMIT);
    else wl_evaluation_control_request_cancel(body->control);
}

static void
bound_cleanup_source_refusals(wl_session_t *session)
{
    wl_col_session_t *columnar = (wl_col_session_t *)session;
    wl_columnar_eval_stack_cleanup_frame_t *frame = columnar->cleanup_active;
    wl_columnar_eval_serial_framed_view_t before, after;
    wl_columnar_eval_cleanup_receipt_t receipt, mirror;
    CHECK(frame && !wl_columnar_eval_stack_framed_inspect(frame, columnar,
        &before) && before.capture_only && before.plan);
    const wl_plan_relation_t *plan = before.plan;
    CHECK(plan->op_count == 4 && plan->ops[1].op == WL_PLAN_OP_JOIN &&
        plan->ops[2].op == WL_PLAN_OP_JOIN &&
        !wl_columnar_eval_stack_cleanup_receipt_read(columnar,
        &before.cleanup_receipt_key, &receipt));
    uint64_t bytes = columnar->cleanup_reserved_bytes;
    bound_cleanup_session = columnar;
    wl_columnar_session_test_request_cut = bound_cleanup_request;
    for (bound_cleanup_refusals = 0; bound_cleanup_refusals < 2;
        ++bound_cleanup_refusals) {
        CHECK(wl_session_step(session) == EAGAIN && bound_cleanup_private &&
            columnar->cleanup_active == frame &&
            columnar->cleanup_reserved_bytes == bytes &&
            wl_columnar_session_test_native_error_phase(columnar) ==
            WL_COLUMNAR_SESSION_NATIVE_ERROR_CHILD &&
            !wl_columnar_eval_stack_framed_inspect(frame, columnar, &after) &&
            before.status.phase == after.status.phase &&
            before.status.execution_result == after.status.execution_result &&
            before.attempt_id == after.attempt_id &&
            before.plan == after.plan &&
            before.private_bindings == after.private_bindings &&
            before.capture_out == after.capture_out &&
            !memcmp(&before.cleanup_receipt_key, &after.cleanup_receipt_key,
            sizeof(before.cleanup_receipt_key)) &&
            !wl_columnar_eval_stack_cleanup_receipt_read(columnar,
            &before.cleanup_receipt_key, &mirror) &&
            !memcmp(&receipt, &mirror, sizeof(receipt)));
        wl_evaluation_control_report_t report;
        int cause = bound_cleanup_refusals ? WL_EVALUATION_CONTROL_WORK_LIMIT :
            WL_EVALUATION_CONTROL_CANCELLED;
        CHECK(!wl_evaluation_control_report(bound_cleanup_private, &report) &&
            report.attempt_id == bound_cleanup_id && report.limit == 672 &&
            report.consumed == bound_cleanup_work && report.result == cause &&
            (int)report.stop_reason == cause &&
            !report.execution_status && !report.cleanup_status);
        wl_evaluation_control_release(bound_cleanup_private);
        bound_cleanup_private = NULL;
        bound_check_original(session);
    }
    wl_columnar_session_test_request_cut = NULL;
    bound_cleanup_session = NULL;
}

static int
bound_ended_drive(wl_session_t *session)
{
    wl_col_session_t *columnar = (wl_col_session_t *)session;
    bool first = false, registered = false, frame_freed = false, final = false;
    bool disposing = false, exhausted_before_registration = false;
    bool first_factory_refused = false;
    for (unsigned turns = 0; turns < 100000; ++turns) {
        if (bound_turned_over) {
            wl_columnar_session_native_error_phase_t phase =
                wl_columnar_session_test_native_error_phase(columnar);
            if (!first) {
                CHECK(phase == WL_COLUMNAR_SESSION_NATIVE_ERROR_INERT);
                bound_foreign_refusal(session);
                bound_metadata_refusal(session, true);
                bound_metadata_refusal(session, false);
                if (bound_turnover_mode == 3 && bound_failure_mode == 3 &&
                    !bound_receipt_probe && !bound_earlier_head) {
                    bound_exhaust_identities();
                    exhausted_before_registration = true;
                }
                first = true;
            } else if (!registered &&
                phase == WL_COLUMNAR_SESSION_NATIVE_ERROR_CHILD) {
                bound_foreign_refusal(session);
                bound_metadata_refusal(session, false);
                if (bound_turnover_mode == 4 && !bound_failure_mode &&
                    !bound_earlier_head && !bound_receipt_probe) {
                    bound_cleanup_source_refusals(session);
                    bound_cleanup_session = columnar;
                    bound_gateway_paid = false;
                    wl_columnar_eval_serial_test_body_native =
                        bound_cleanup_gateway;
                    wl_columnar_eval_serial_test_source_finish =
                        bound_cleanup_gateway_finish;
                }
                if (bound_turnover_mode == 4 && !bound_receipt_probe &&
                    !bound_earlier_head) {
                    if (bound_failure_mode == 3) bound_exhaust_identities();
                    if (bound_failure_mode == 1)
                        wl_columnar_session_test_ordinary_finance_entry =
                            bound_before_private_birth;
                }
                registered = true;
            }
            if (!frame_freed && phase == WL_COLUMNAR_SESSION_NATIVE_ERROR_CHILD
                && !columnar->cleanup_active) {
                bound_metadata_refusal(session, false);
                frame_freed = true;
            }
            if (!disposing &&
                phase == WL_COLUMNAR_SESSION_NATIVE_ERROR_DISPOSE) {
                bound_metadata_refusal(session, false);
                disposing = true;
            }
            if (!final && phase == WL_COLUMNAR_SESSION_NATIVE_ERROR_FINAL
                && !wl_columnar_session_test_terminal_physical_pending(
                    columnar)) {
                CHECK(!columnar->cleanup_active && !columnar->cleanup_pending);
                bound_metadata_refusal(session, false);
                final = true;
            }
            bound_check_original(session);
        }
        bool metadata = bound_turned_over;
        bool terminal =
            wl_columnar_session_test_terminal_physical_pending(columnar);
        unsigned reports = bound_metadata_reports;
        unsigned factories = bound_metadata_factories;
        uint64_t main_before[16], main_after[16];
        CHECK(!wl_columnar_session_test_main_view(columnar, main_before));
        if (metadata) {
            bound_metadata_limit = 2304;
            if (bound_factory_reentries < 2) bound_factory_reentry = true;
        }
        int rc = wl_session_step(session);
        CHECK(!wl_columnar_session_test_main_view(columnar, main_after));
        bound_metadata_limit = 0;
        if (metadata) {
            if (terminal) CHECK(bound_metadata_reports == reports);
            else if (exhausted_before_registration && !first_factory_refused &&
                bound_metadata_factories == factories + 1 &&
                bound_metadata_reports == reports) {
                CHECK(rc == EAGAIN &&
                    wl_columnar_session_test_native_error_phase(columnar) ==
                    WL_COLUMNAR_SESSION_NATIVE_ERROR_INERT);
                first_factory_refused = true;
            }else if (bound_metadata_factories != factories) {
                CHECK(bound_metadata_factories == factories + 1
                    && bound_metadata_reports == reports + 1
                    && bound_metadata_consumed == 2304);
            } else {
                /* MAIN's real retained report/TAKE is drained before the
                * next native-error metadata factory. This public call must
                * preserve that exact financial owner rather than create a
                * second controller merely to satisfy the old fixture. */
                CHECK(bound_metadata_reports == reports
                    && ((main_before[0] && main_before[13]
                    && main_before[6] && main_before[7] && main_before[9])
                    || (main_after[0] && main_after[13]
                    && main_after[6] && main_after[7] && main_after[9])));
            }
        }
        if (rc == WL_EVALUATION_CONTROL_WORK_LIMIT && bound_receipt_probe
            && bound_receipt_refusals == 1 && !bound_receipt_acks
            && wl_columnar_session_test_native_error_phase(columnar)
            == WL_COLUMNAR_SESSION_NATIVE_ERROR_CHILD) {
            CHECK(session->backend->session_controlled_step_state(session)
                == WL_CONTROLLED_STEP_NATIVE_ERROR_CLEANUP_PENDING);
            bound_check_original(session);
            if (!bound_receipt_peer_count && !bound_failure_mode) {
                wl_columnar_eval_cleanup_receipt_t before, after;
                wl_columnar_eval_cleanup_receipt_key_t key =
                    columnar->cleanup_receipts[0].key;
                CHECK(!wl_columnar_eval_stack_cleanup_receipt_read(columnar,
                    &key, &before));
                wl_columnar_eval_stack_cleanup_frame_t *nested = NULL;
                CHECK(!wl_columnar_eval_stack_cleanup_begin(columnar,
                    &nested));
                bound_receipt_probe = false;
                int refusal = wl_session_step(session);
                bound_receipt_probe = true;
                CHECK((refusal == EINVAL || refusal == EBUSY)
                    && columnar->cleanup_active == nested
                    && wl_columnar_session_test_native_error_phase(columnar)
                    == WL_COLUMNAR_SESSION_NATIVE_ERROR_CHILD
                    && session->backend->session_controlled_step_state(
                        session)
                    == WL_CONTROLLED_STEP_NATIVE_ERROR_CLEANUP_PENDING);
                CHECK(!wl_columnar_eval_stack_cleanup_receipt_read(columnar,
                    &key, &after) && !memcmp(&before, &after, sizeof(before)));
                bound_check_original(session);
                CHECK(!wl_columnar_eval_stack_cleanup_finish(&nested)
                    && !nested && !columnar->cleanup_active);
            }
            continue;
        }
        if (rc != EAGAIN) {
            CHECK(first && registered && frame_freed && disposing && final
                && bound_factory_reentries == 2
                && wl_columnar_session_test_native_error_phase(columnar)
                == WL_COLUMNAR_SESSION_NATIVE_ERROR_DONE
                && session->backend->session_controlled_step_state(session)
                == WL_CONTROLLED_STEP_IDLE);
            bound_check_original(session);
            if (wl_columnar_eval_serial_test_body_native ==
                bound_cleanup_gateway) {
                CHECK(bound_gateway_paid && !bound_proof_stop);
                bound_cleanup_session = NULL;
                wl_columnar_eval_serial_test_body_native = NULL;
                wl_columnar_eval_serial_test_source_finish = NULL;
            }
            CHECK(!exhausted_before_registration || first_factory_refused);
            if (bound_restore_identity) {
                wl_evaluation_control_t *probe = NULL;
                CHECK(bound_reserved_generation > 1 &&
                    wl_evaluation_control_create(0,
                    &probe) == EOVERFLOW && !probe &&
                    !wl_evaluation_control_test_seed_next_identity(
                        bound_restore_identity));
                bound_restore_identity = bound_reserved_generation = 0;
            }
            return rc;
        }
    }
    CHECK(false);
    return EIO;
}

/* Unrelated backend EAGAIN without an attempt must retain its old EIO
 * disposition. This stub is only a negative framework case, no native owner. */
static int
bound_unrelated_yield(wl_session_t *session)
{
    (void)session;
    return EAGAIN;
}

static wl_controlled_step_state_t
bound_unrelated_idle(const wl_session_t *session)
{
    (void)session;
    return WL_CONTROLLED_STEP_IDLE;
}

static void
bound_unrelated_refusal(wl_session_t *session)
{
    const wl_compute_backend_t *backend = session->backend;
    wl_compute_backend_t unrelated = *backend;
    unrelated.session_step = bound_unrelated_yield;
    unrelated.session_controlled_step_state = bound_unrelated_idle;
    session->backend = &unrelated;
    CHECK(wl_session_step(session) == EIO);
    session->backend = backend;
    CHECK(!wl_evaluation_control_active_attempt_id(session->evaluation_control)
        && !((wl_col_session_t *)session)->controlled_step
        && !((wl_col_session_t *)session)->cleanup_active);
}

static void
test_dynamic_bound_failure(unsigned turnover)
{
    bound_turnover_mode = turnover;
    bound_turned_over = false;
    bound_expect_lftj = false;
    const char *text = ".decl a(k:int64,x:int64)\n"
        ".decl b(k:int64,t:int64,y:int64)\n.decl c(t:int64,z:int64)\n"
        ".decl output(x:int64,y:int64,z:int64)\n"
        "output(x,y,z) :- a(k,x), b(k,t,y), c(t,z).\n";
    if (bound_earlier_head)
        text = ".decl a(k:int64,x:int64)\n"
            ".decl b(k:int64,t:int64,y:int64)\n.decl c(t:int64,z:int64)\n"
            ".decl first(k:int64,x:int64)\n"
            ".decl output(x:int64,y:int64,z:int64)\n"
            "first(k,x) :- a(k,x).\n"
            "output(x,y,z) :- first(k,x), b(k,t,y), c(t,z).\n";
    for (unsigned mode = 0; mode < 4; ++mode) {
        wirelog_error_t error;
        wirelog_program_t *program = wirelog_parse_string(text, &error);
        wl_plan_t *plan = NULL;
        CHECK(program && !wl_plan_from_program(program, &plan));
        wl_evaluation_control_t *control = NULL;
        CHECK(!wl_evaluation_control_create(UINT64_MAX - 1, &control));
        wl_session_options_t options;
        wl_session_options_init(&options);
        options.evaluation_control = control;
        wl_columnar_memory_governor_ref_t *governor = NULL;
        if (bound_receipt_probe || bound_earlier_head) {
            const wl_columnar_memory_resolution_t resolution = {
                .budget_bytes = UINT64_C(512) << 20,
                    .usable_bytes = UINT64_C(512) << 20,
                    .mode = WL_COLUMNAR_MEMORY_MODE_ENFORCING,
                    .source = WL_COLUMNAR_MEMORY_SOURCE_ENV,
                    .status = WL_COLUMNAR_MEMORY_OK
            };
            governor = wl_columnar_memory_governor_ref_create(&resolution);
            CHECK(governor);
            options.memory_governor = governor;
        }
        wl_session_t *session = NULL;
        CHECK(!wl_session_create_with_options(wl_backend_columnar(), plan, 1,
            &options, &session));
        const int64_t a[] = {1, 10, 2, 20};
        const int64_t b[] = {1, 7, 100, 2, 8, 200};
        const int64_t c[] = {7, 1000, 8, 2000};
        CHECK(!wl_session_insert(session, "a", a, 2, 2));
        CHECK(!wl_session_insert(session, "b", b, 2, 3));
        CHECK(!wl_session_insert(session, "c", c, 2, 2));
        wl_columnar_eval_cleanup_receipt_key_t peers[
            WL_COLUMNAR_EVAL_STACK_CLEANUP_MAX_FRAMES];
        uint64_t reserved_before = 0;
        if (bound_receipt_probe) {
            CHECK(bound_receipt_peer_count <
                WL_COLUMNAR_EVAL_STACK_CLEANUP_MAX_FRAMES);
            /* These are real prior-attempt reservations. The generated
             * evaluation creates its own target in the next free slot. */
            CHECK(!wl_evaluation_control_begin(control,
                session->operation_admission));
            uint64_t peer_attempt =
                wl_evaluation_control_active_attempt_id(control);
            uint64_t peer_owner = wl_evaluation_control_identity(control);
            CHECK(peer_attempt && peer_owner);
            for (unsigned i = 0; i < bound_receipt_peer_count; ++i)
                CHECK(!wl_columnar_eval_stack_cleanup_receipt_reserve(
                        (wl_col_session_t *)session, peer_attempt, peer_owner,
                        &peers[i]));
            CHECK(!wl_evaluation_control_finish(control,
                session->operation_admission, 0, 0)
                && !wl_evaluation_control_reset(control));
            reserved_before = wl_columnar_memory_reserved(
                wl_columnar_memory_governor_ref_get(governor));
        }
        capture_t events = {0};
        wl_session_set_delta_cb(session, on_delta, &events);
        col_relation_snapshot_t before[3];
        const char *names[] = {"a", "b", "c"};
        for (unsigned i = 0; i < 3; ++i)
            before[i] = wl_columnar_relation_snapshot(
                session_find_rel((wl_col_session_t *)session, names[i]));
        if (turnover == 1 && !mode) bound_unrelated_refusal(session);
        bound_failure_mode = mode;
        bound_failure_injected = false;
        bound_turned_over = false;
        bound_successor = 0;
        bound_metadata_reports = bound_metadata_factories = 0;
        bound_factory_reentries = 0;
        bound_factory_reentry = false;
        bound_factory_turned_over = false;
        bound_receipt_short_requested = false;
        bound_receipt_refusals = bound_receipt_acks = 0;
        publication_heads = finish_heads = acknowledgments =
            ended_finish_heads = 0;
        wl_columnar_session_test_framed_grant_limit = bound_failure_limit;
        wl_columnar_eval_stack_test_unary_prepared_checkpoint =
            prepared_checkpoint;
        int cause = mode == 2 ? WL_EVALUATION_CONTROL_CANCELLED
            : WL_EVALUATION_CONTROL_WORK_LIMIT;
        if (turnover) {
            wl_columnar_session_test_framed_grant_finished =
                bound_metadata_finished;
            wl_columnar_session_test_metadata_limit = bound_metadata_capacity;
            wl_columnar_session_test_metadata_finished = bound_metadata_report;
        }
        bound_earlier_candidates = bound_null_ledger_phase12 = 0;
        if (bound_earlier_head) {
            bound_observed_session = (wl_col_session_t *)session;
            wl_columnar_session_test_retirement_checkpoint =
                bound_earlier_checkpoint;
        }
        int result = turnover ? bound_ended_drive(session) : drive(session,
                false, NULL);
        if (bound_earlier_head) {
            wl_columnar_session_test_retirement_checkpoint = NULL;
            bound_observed_session = NULL;
            CHECK(bound_earlier_candidates && bound_null_ledger_phase12);
            CHECK(!session_find_rel((wl_col_session_t *)session, "first"));
        }
        wl_columnar_session_test_framed_grant_finished = NULL;
        wl_columnar_session_test_metadata_limit = NULL;
        wl_columnar_session_test_metadata_finished = NULL;
        if (result != cause)
            fprintf(stderr,
                "bound mode=%u turnover=%u ended=%u result=%d expected=%d\n",
                mode, turnover, bound_turned_over, result, cause);
        CHECK(result == cause && bound_failure_injected
            && (!turnover || bound_turned_over)
            && bound_factory_turned_over == (turnover == 5));
        wl_columnar_session_test_framed_grant_limit = NULL;
        wl_columnar_eval_stack_test_unary_prepared_checkpoint = NULL;
        wl_col_session_t *columnar = (wl_col_session_t *)session;
        CHECK(!events.count && !session_find_rel(columnar, "output")
            && !columnar->cleanup_active && !columnar->cleanup_pending
            && !columnar->cleanup_reserved_bytes);
        if (bound_receipt_probe) {
            CHECK(bound_receipt_short_requested && bound_receipt_refusals == 1
                && bound_receipt_acks == 1
                && wl_columnar_memory_reserved(
                    wl_columnar_memory_governor_ref_get(governor)) ==
                reserved_before);
        }
        /* Ended-Original recovery still executes the exact saved JOIN's
         * finite FINISH; a generic native destroy is not this witness. */
        CHECK(finish_heads == (mode == 0 ? 0u : 1u));
        CHECK(ended_finish_heads == (turnover && mode >= 2 ? 1u : 0u));
        for (unsigned i = 0; i < 3; ++i)
            CHECK(wl_columnar_relation_snapshot_equal(before[i],
                wl_columnar_relation_snapshot(session_find_rel(columnar,
                names[i]))));
        wl_evaluation_control_report_t report;
        if (turnover) {
            bound_check_original(session);
            if (turnover >= 4)
                CHECK(!wl_evaluation_control_finish(control,
                    session->operation_admission, 0, 0));
        } else CHECK(!wl_evaluation_control_report(control, &report)
                && report.result == cause && !report.cleanup_status
                && !wl_evaluation_control_active_attempt_id(control));
        if (!turnover || !(turnover % 2)) {
            CHECK(!wl_evaluation_control_reset(control));
            CHECK(!wl_evaluation_control_configure(control, 0));
            CHECK(!drive(session, false, NULL));
            const col_rel_t *output = session_find_rel(columnar, "output");
            CHECK(output && output->nrows == 2 && output->ncols == 3
                && output->columns[0][0] == 10 && output->columns[1][0] == 100
                && output->columns[2][0] == 1000 && output->columns[0][1] == 20
                && output->columns[1][1] == 200 && output->columns[2][1] == 2000
                && events.count == 2);
        }
        if (bound_receipt_probe) {
            for (unsigned i = 0; i < bound_receipt_peer_count; ++i)
                CHECK(!wl_columnar_eval_stack_cleanup_receipt_release(columnar,
                    &peers[i]));
            for (unsigned i = 0; i < WL_COLUMNAR_EVAL_STACK_CLEANUP_MAX_FRAMES;
                ++i)
                CHECK(columnar->cleanup_receipts[i].state ==
                    WL_COLUMNAR_EVAL_CLEANUP_RECEIPT_FREE);
        }
        CHECK(!wl_session_try_destroy(&session));
        wl_evaluation_control_release(control);
        wl_plan_free(plan);
        /* The program's intern table can retain its governor reservation
         * beyond the session, so the final zero check follows this owner. */
        wirelog_program_free(program);
        if (governor) {
            uint64_t remaining = wl_columnar_memory_reserved(
                wl_columnar_memory_governor_ref_get(governor));
            if (remaining) fprintf(stderr,
                    "receipt pool governor mode=%u peers=%u remaining=%" PRIu64
                    "\n",
                    mode, bound_receipt_peer_count, remaining);
            CHECK(!remaining);
            wl_columnar_memory_governor_ref_release(governor);
        }
    }
}

static void
test_dynamic_lftj_then_join_failure(void)
{
    bound_turnover_mode = 0;
    const char *text = ".decl a(k:int64,x:int64)\n.decl b(k:int64,y:int64)\n"
        ".decl c(k:int64,z:int64)\n.decl d(z:int64,w:int64)\n"
        ".decl output(x:int64,y:int64,w:int64)\n"
        "output(x,y,w) :- a(k,x), b(k,y), c(k,z), d(z,w).\n";
    wirelog_error_t error;
    wirelog_program_t *program = wirelog_parse_string(text, &error);
    wl_plan_t *plan = NULL;
    CHECK(program && !wl_plan_from_program(program, &plan));
    CHECK(plan->stratum_count == 1 && plan->strata[0].relation_count == 1
        && plan->strata[0].relations[0].ops[0].op == WL_PLAN_OP_LFTJ
        && plan->strata[0].relations[0].ops[1].op == WL_PLAN_OP_JOIN);
    wl_evaluation_control_t *control = NULL;
    CHECK(!wl_evaluation_control_create(UINT64_MAX - 1, &control));
    wl_session_options_t options;
    wl_session_options_init(&options);
    options.evaluation_control = control;
    wl_session_t *session = NULL;
    CHECK(!wl_session_create_with_options(wl_backend_columnar(), plan, 1,
        &options, &session));
    const int64_t a[] = {1, 10, 2, 20}, b[] = {1, 100, 2, 200};
    const int64_t c[] = {1, 7, 2, 8}, d[] = {7, 1000, 8, 2000};
    CHECK(!wl_session_insert(session, "a", a, 2, 2));
    CHECK(!wl_session_insert(session, "b", b, 2, 2));
    CHECK(!wl_session_insert(session, "c", c, 2, 2));
    CHECK(!wl_session_insert(session, "d", d, 2, 2));
    capture_t events = {0};
    wl_session_set_delta_cb(session, on_delta, &events);
    bound_failure_mode = 0;
    bound_failure_injected = bound_saw_lftj = false;
    bound_expect_lftj = true;
    wl_columnar_session_test_framed_grant_limit = bound_failure_limit;
    int result = drive(session, false, NULL);
    if (result != WL_EVALUATION_CONTROL_WORK_LIMIT) fprintf(stderr,
            "mixed LFTJ/JOIN cleanup result%d injected%d completed-LFTJ%d\n",
            result, bound_failure_injected, bound_saw_lftj);
    CHECK(result == WL_EVALUATION_CONTROL_WORK_LIMIT
        && bound_failure_injected && bound_saw_lftj);
    wl_columnar_session_test_framed_grant_limit = NULL;
    bound_expect_lftj = false;
    wl_col_session_t *columnar = (wl_col_session_t *)session;
    CHECK(!events.count && !session_find_rel(columnar, "output")
        && !columnar->cleanup_active && !columnar->cleanup_pending
        && !columnar->cleanup_reserved_bytes);
    CHECK(!wl_evaluation_control_reset(control));
    CHECK(!wl_evaluation_control_configure(control, 0));
    CHECK(!drive(session, false, NULL));
    const col_rel_t *output = session_find_rel(columnar, "output");
    CHECK(output && output->nrows == 2 && output->ncols == 3
        && output->columns[0][0] == 10 && output->columns[1][0] == 100
        && output->columns[2][0] == 1000 && output->columns[0][1] == 20
        && output->columns[1][1] == 200 && output->columns[2][1] == 2000
        && events.count == 2);
    CHECK(!wl_session_try_destroy(&session));
    wl_evaluation_control_release(control);
    wl_plan_free(plan);
    wirelog_program_free(program);
}

static const char mr1_source[] =
    ".decl edge(x:int64,y:int64)\n.decl path(x:int64,y:int64)\n"
    "path(x,y) :- edge(x,y).\n"
    "path(x,z) :- path(x,y),path(y,w),path(w,z).\n";

static unsigned mr1_clone_count, mr1_admissions;
static uint64_t mr1_last_total;

static void
mr1_record_admission(wl_columnar_memory_governor_t *governor, uint64_t total)
{
    (void)governor;
    ++mr1_admissions; mr1_last_total = total;
}

static void
mr1_clone(wl_col_session_t *parent, wl_col_session_t *worker, bool before)
{
    CHECK(!parent->controlled_scalar_view);
    if (before) return;
    CHECK(!worker->controlled_scalar_view
        && worker->controlled_scalar_view_reservation.identity
        == &worker->controlled_scalar_view_reservation
        && atomic_load_explicit(
            &worker->controlled_scalar_view_reservation.state,
            memory_order_relaxed) == WL_COLUMNAR_MEMORY_RESERVATION_EMPTY);
    ++mr1_clone_count;
}

static void
mr1_literal_rows(const char *name, const int64_t *row, uint32_t width,
    void *data)
{
    if (strcmp(name, "path")) return;
    unsigned *seen = data;
    CHECK(width == 2);
    static const int64_t expected[][2] = {{1, 2}, {1, 4}, {2, 3}, {3, 4}};
    unsigned i;
    for (i = 0; i < 4; ++i)
        if (row[0] == expected[i][0] && row[1] == expected[i][1]) break;
    CHECK(i < 4);
    unsigned bit = 1u << i;
    CHECK((*seen & bit) == 0);
    *seen |= bit;
}

static void
mr1_parse(wirelog_program_t **program, wl_plan_t **plan)
{
    wirelog_error_t error;
    *program = wirelog_parse_string(mr1_source, &error);
    CHECK(*program && !wl_plan_from_program(*program, plan));
}

static void
mr1_control_untouched(wl_evaluation_control_t *control)
{
    wl_evaluation_control_report_t report, saved;
    memset(&report, 0x5a, sizeof(report)); saved = report;
    CHECK(!wl_evaluation_control_active_attempt_id(control)
        && wl_evaluation_control_report(control, &report) == ENOENT
        && !memcmp(&report, &saved, sizeof(report)));
}

static void
test_mr1_constructor_and_workers(void)
{
    wirelog_program_t *program = NULL;
    wl_plan_t *plan = NULL; mr1_parse(&program, &plan);
    wl_evaluation_control_t *control = NULL;
    CHECK(!wl_evaluation_control_create(0, &control));
    wl_session_options_t options; wl_session_options_init(&options);
    options.evaluation_control = control;
    wl_session_t *session = NULL;
    CHECK(!wl_session_create_with_options(wl_backend_columnar(), plan, 1,
        &options, &session));
    mr1_control_untouched(control);
    wl_col_session_t *c = (wl_col_session_t *)session;
    const wl_plan_scalar_view_t *view = c->controlled_scalar_view;
    CHECK(view && view->origin == plan && c->plan == plan
        && view->group_count == 1 && view->branch_count == 3
        && view->op_count == 24 && view->allocator.context == c
        && c->controlled_scalar_view_reservation.bytes == view->storage_bytes
        && atomic_load_explicit(&c->controlled_scalar_view_reservation.state,
        memory_order_relaxed) == WL_COLUMNAR_MEMORY_RESERVATION_COMMITTED);
    const wl_plan_scalar_group_t *group = &view->groups[0];
    const wl_plan_relation_t *origin =
        &plan->strata[group->stratum_index].relations[group->relation_index];
    CHECK(origin->op_count == 2 && origin->ops[0].op == WL_PLAN_OP_K_FUSION
        && origin->ops[1].op == WL_PLAN_OP_EXCHANGE);
    const wl_plan_op_k_fusion_t *meta = origin->ops[0].opaque_data;
    CHECK(meta->k == 3);
    for (uint32_t d = 0; d < meta->k; ++d) {
        const wl_plan_scalar_branch_t *branch = &view->branches[d];
        CHECK(branch->origin_ops == meta->k_ops[d]
            && branch->scalar_relation.ops != meta->k_ops[d]
            && branch->op_count == meta->k_op_counts[d]);
    }
    /* Actual worker creation clones a coordinator that OWNS a view. The
     * worker has no arena/token authority, even while that owner remains live. */
    wl_col_session_t *worker = calloc(1, sizeof(*worker)); CHECK(worker);
    CHECK(!col_worker_session_create(c, 0, NULL, 0, worker));
    CHECK(!worker->controlled_scalar_view
        && worker->controlled_scalar_view_reservation.identity
        == &worker->controlled_scalar_view_reservation
        && atomic_load_explicit(
            &worker->controlled_scalar_view_reservation.state,
            memory_order_relaxed) == WL_COLUMNAR_MEMORY_RESERVATION_EMPTY
        && c->controlled_scalar_view == view);
    CHECK(!col_worker_session_destroy(worker)); free(worker);
    const int64_t edges[] = {1, 2, 2, 3, 3, 4};
    CHECK(!wl_session_insert(session, "edge", edges, 3, 2));
    CHECK(!drive(session, false, NULL));
    unsigned controlled_seen = 0;
    CHECK(!wl_session_snapshot(session, mr1_literal_rows, &controlled_seen)
        && controlled_seen == 15);
    CHECK(c->controlled_scalar_view == view && c->plan == plan
        && !c->controlled_materialized_batch_published_count);
    CHECK(!wl_session_try_destroy(&session));
    /* Generic creation's control attachment was released by real teardown. */
    int owner = 0;
    CHECK(!wl_evaluation_control_attach(control, &owner));
    CHECK(!wl_evaluation_control_detach(control, &owner));
    wl_evaluation_control_release(control);

    wl_session_t *raw = NULL;
    CHECK(!wl_session_create(wl_backend_columnar(), plan, 1, &raw));
    CHECK(!((wl_col_session_t *)raw)->controlled_scalar_view);
    CHECK(!wl_session_insert(raw, "edge", edges, 3, 2));
    unsigned seen = 0;
    CHECK(!wl_session_snapshot(raw, mr1_literal_rows, &seen) && seen == 15);
    CHECK(!wl_session_try_destroy(&raw));

    /* Actual TDD slot resize after completed worker destruction, then a new
     * clone initializes the moved/new token at its final address. */
    CHECK(!wl_session_create(wl_backend_columnar(), plan, 2, &raw));
    c = (wl_col_session_t *)raw;
    CHECK(c->num_workers == 2 && !c->controlled_scalar_view);
    CHECK(!wl_columnar_session_ensure_tdd_worker_slots(c, 1));
    CHECK(!col_worker_session_create(c, 0, NULL, 0, &c->tdd_workers[0]));
    CHECK(!col_worker_session_destroy(&c->tdd_workers[0]));
    CHECK(!wl_columnar_session_ensure_tdd_worker_slots(c, 2));
    CHECK(!col_worker_session_create(c, 1, NULL, 0, &c->tdd_workers[1]));
    CHECK(!c->tdd_workers[1].controlled_scalar_view
        && c->tdd_workers[1].controlled_scalar_view_reservation.identity
        == &c->tdd_workers[1].controlled_scalar_view_reservation);
    CHECK(!col_worker_session_destroy(&c->tdd_workers[1]));
    CHECK(!wl_session_try_destroy(&raw));

    /* Low-K adaptive dispatch may remain serial with a coarse clock.
     * Preserve its actual six-cycle result independently of that choice. */
    CHECK(!wl_session_create(wl_backend_columnar(), plan, 4, &raw));
    const int64_t cycle[] = {1, 2, 2, 3, 3, 4, 4, 5, 5, 6, 6, 1};
    CHECK(!wl_session_insert(raw, "edge", cycle, 6, 2));
    mr1_clone_count = 0; wl_columnar_kfusion_test_clone = mr1_clone;
    CHECK(!wl_session_step(raw));
    wl_columnar_kfusion_test_clone = NULL;
    const col_rel_t *path = session_find_rel((wl_col_session_t *)raw, "path");
    CHECK(path && path->nrows == 18);
    CHECK(!wl_session_try_destroy(&raw));

    /* K=4 takes the production fixed parallel path, independently of elapsed
     * samples. Keep the real shallow-copy/worker ownership witness here. */
    const char *clone_source =
        ".decl edge(x:int64,y:int64)\n.decl path(x:int64,y:int64)\n"
        "path(x,y) :- edge(x,y).\n"
        "path(x,v) :- path(x,y),path(y,z),path(z,w),path(w,v).\n";
    wirelog_error_t clone_error;
    wirelog_program_t *clone_program =
        wirelog_parse_string(clone_source, &clone_error);
    wl_plan_t *clone_plan = NULL;
    CHECK(clone_program && !wl_plan_from_program(clone_program, &clone_plan));
    const wl_plan_op_k_fusion_t *clone_meta = NULL;
    for (uint32_t si = 0; si < clone_plan->stratum_count; ++si)
        for (uint32_t ri = 0;
            ri < clone_plan->strata[si].relation_count; ++ri) {
            const wl_plan_relation_t *clone_relation =
                &clone_plan->strata[si].relations[ri];
            for (uint32_t oi = 0; oi < clone_relation->op_count; ++oi) {
                const wl_plan_op_t *clone_op = &clone_relation->ops[oi];
                if (clone_op->op != WL_PLAN_OP_K_FUSION) continue;
                CHECK(!clone_meta && clone_op->opaque_data);
                clone_meta = clone_op->opaque_data;
            }
        }
    CHECK(clone_meta && clone_meta->k == 4);
    CHECK(!wl_session_create(wl_backend_columnar(), clone_plan, 4, &raw));
    CHECK(!wl_session_insert(raw, "edge", cycle, 6, 2));
    mr1_clone_count = 0; wl_columnar_kfusion_test_clone = mr1_clone;
    CHECK(!wl_session_step(raw));
    wl_columnar_kfusion_test_clone = NULL;
    const col_rel_t *clone_path =
        session_find_rel((wl_col_session_t *)raw, "path");
    CHECK(clone_path && clone_path->ncols == 2 && clone_path->nrows == 12
        && clone_path->columns && clone_path->columns[0]
        && clone_path->columns[1] && mr1_clone_count > 0);
    static const int64_t clone_expected[][2] = {
        {1, 2}, {1, 5}, {2, 3}, {2, 6}, {3, 1}, {3, 4},
        {4, 2}, {4, 5}, {5, 3}, {5, 6}, {6, 1}, {6, 4}
    };
    unsigned clone_seen = 0;
    for (uint32_t i = 0; i < clone_path->nrows; ++i) {
        unsigned match;
        for (match = 0; match < 12; ++match)
            if (clone_path->columns[0][i] == clone_expected[match][0]
                && clone_path->columns[1][i] == clone_expected[match][1])
                break;
        CHECK(match < 12 && !(clone_seen & (1u << match)));
        clone_seen |= 1u << match;
    }
    CHECK(clone_seen == 0xfffu);
    CHECK(!wl_session_try_destroy(&raw));
    wl_plan_free(clone_plan); wirelog_program_free(clone_program);
    wl_plan_free(plan); wirelog_program_free(program);
}

static void
test_mr1_governed_failure(void)
{
    uint64_t target_total = 0, arena_bytes = 0;
    unsigned successful_admissions = 0;
    for (unsigned trial = 0; trial < 3; ++trial) {
        wirelog_program_t *program = NULL;
        wl_plan_t *plan = NULL; mr1_parse(&program, &plan);
        wl_columnar_memory_resolution_t resolution = {
            .budget_bytes = WL_COLUMNAR_MEMORY_MIN_BUDGET,
            .usable_bytes = trial == 1 ? target_total - 1
                : WL_COLUMNAR_MEMORY_MIN_BUDGET,
            .mode = WL_COLUMNAR_MEMORY_MODE_ENFORCING
        };
        wl_columnar_memory_governor_ref_t *ref =
            wl_columnar_memory_governor_ref_create(&resolution); CHECK(ref);
        wl_columnar_memory_governor_t *g =
            wl_columnar_memory_governor_ref_get(ref);
        wl_columnar_memory_reservation_t peer;
        wl_columnar_memory_reservation_init(&peer);
        CHECK(wl_columnar_memory_reserve_checked(g, 17, &peer)
            == WL_COLUMNAR_MEMORY_ADMISSION_OK);
        CHECK(wl_columnar_memory_commit(&peer, &peer));
        wl_evaluation_control_t *control = NULL;
        CHECK(!wl_evaluation_control_create(0, &control));
        wl_session_options_t options; wl_session_options_init(&options);
        options.evaluation_control = control; options.memory_governor = ref;
#if !defined(_WIN32) && !defined(_WIN64)
        if (trial == 2) {
            /* A real file is not a spill directory: failure occurs AFTER the
             * already admitted view, not generic argument preflight. */
            options.spill_directory = "/dev/null/wirelog-mr1";
            options.spill_quota_bytes = 1048576;
            options.spill_max_row_bytes = 256;
        }
#endif
        mr1_admissions = 0; mr1_last_total = 0;
        wl_columnar_memory_governor_test_admitted = mr1_record_admission;
        wl_session_t *session = NULL;
        int rc = wl_session_create_with_options(wl_backend_columnar(), plan, 1,
                &options, &session);
        wl_columnar_memory_governor_test_admitted = NULL;
        mr1_control_untouched(control);
        if (!trial) {
            CHECK(!rc && session);
            const wl_col_session_t *c = (wl_col_session_t *)session;
            CHECK(c->controlled_scalar_view);
            target_total = mr1_last_total;
            arena_bytes = c->controlled_scalar_view->storage_bytes;
            successful_admissions = mr1_admissions;
            CHECK(target_total > arena_bytes && successful_admissions > 1
                && target_total == atomic_load_explicit(&g->reserved_bytes,
                memory_order_relaxed));
            CHECK(!wl_session_try_destroy(&session));
        } else if (trial == 1) {
            CHECK(rc == WL_ERR_MEMORY_BUDGET && !session
                && mr1_admissions + 1 == successful_admissions
                && mr1_last_total == target_total - arena_bytes);
        } else {
#if !defined(_WIN32) && !defined(_WIN64)
            CHECK(rc != 0 && !session &&
                mr1_admissions >= successful_admissions);
#else
            CHECK(!rc && session); CHECK(!wl_session_try_destroy(&session));
#endif
        }
        int owner = 0;
        CHECK(!wl_evaluation_control_attach(control, &owner));
        CHECK(!wl_evaluation_control_detach(control, &owner));
        wl_evaluation_control_release(control);
        wl_plan_free(plan); wirelog_program_free(program);
        CHECK(atomic_load_explicit(&g->reserved_bytes,
            memory_order_relaxed) == 17
            && atomic_load_explicit(&peer.state, memory_order_relaxed)
            == WL_COLUMNAR_MEMORY_RESERVATION_COMMITTED);
        CHECK(wl_columnar_memory_release(&peer));
        CHECK(!atomic_load_explicit(&g->reserved_bytes, memory_order_relaxed));
        wl_columnar_memory_governor_ref_release(ref);
    }
}

/* The existing domains, every test before the session initializer rows. */
static void
domains_tests(void)
{
    for (unsigned snapshot = 0; snapshot < 2; ++snapshot)
        for (unsigned observed = 0; observed < 2; ++observed)
            for (unsigned empty = 0; empty < 2; ++empty)
                test_generated(snapshot, observed, empty);
    for (unsigned stop = 0; stop <= 16; ++stop)
        test_production_abort_consume(stop);
    test_dynamic_bound_failure(0);
    test_dynamic_bound_failure(1);
    test_dynamic_bound_failure(2);
    test_dynamic_bound_failure(3);
    test_dynamic_bound_failure(4);
    test_dynamic_bound_failure(5);
    bound_receipt_probe = true;
    const unsigned positions[] = {0, 15, 31};
    for (unsigned i = 0; i < sizeof(positions) / sizeof(positions[0]); ++i) {
        bound_receipt_peer_count = positions[i];
        test_dynamic_bound_failure(4);
    }
    bound_receipt_probe = false;
    bound_earlier_head = true;
    test_dynamic_bound_failure(4);
    bound_earlier_head = false;
    test_dynamic_lftj_then_join_failure();
    test_mr1_constructor_and_workers();
    test_mr1_governed_failure();
}

static const struct {
    const char *arg;
    init_route_row_t row;
} init_rows[] = {
    {"--prepared-init-default", INIT_ROUTE_DEFAULT},
    {"--prepared-init-recursive", INIT_ROUTE_RECURSIVE},
    {"--prepared-init-observed", INIT_ROUTE_OBSERVED},
    {"--prepared-init-snapshot", INIT_ROUTE_SNAPSHOT},
};

/* No argument runs every test; --domains runs the existing domains, each
 * --prepared-init-ROUTE runs one session initializer row and
 * --prepared-parent-parked the adopted PARKED parent, with the recursive row
 * registered by independent groups sharing only the reference case. */
int
main(int argc, char **argv)
{
    const unsigned rows = sizeof(init_rows) / sizeof(init_rows[0]);
    if (argc == 1) {
        domains_tests();
        for (unsigned i = 0; i < rows; ++i)
            test_prepared_init_session(init_rows[i].row, NULL);
        test_prepared_parent_parked();
        return 0;
    }
    if (argc == 2 && !strcmp(argv[1], "--prepared-parent-parked")) {
        test_prepared_parent_parked();
        return 0;
    }
    if (argc == 2 && !strcmp(argv[1], "--domains")) {
        domains_tests();
        return 0;
    }
    if (argc == 3 && !strcmp(argv[1], "--prepared-init-recursive") &&
        (!strcmp(argv[2], "paths") || !strcmp(argv[2], "payments") ||
        !strcmp(argv[2], "stages") || !strcmp(argv[2], "refusals"))) {
        test_prepared_init_session(INIT_ROUTE_RECURSIVE, argv[2]);
        printf("GROUP recursive %s\n", argv[2]);
        return 0;
    }
    for (unsigned i = 0; argc == 2 && i < rows; ++i)
        if (!strcmp(argv[1], init_rows[i].arg)) {
            test_prepared_init_session(init_rows[i].row, NULL);
            return 0;
        }
    fprintf(stderr, "usage: %s [--domains | --prepared-init-ROUTE"
        " | --prepared-init-recursive {paths|payments|stages|refusals}"
        " | --prepared-parent-parked]\n", argv[0]);
    return 2;
}
