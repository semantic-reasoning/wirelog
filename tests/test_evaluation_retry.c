/* #1821 and #2302. Exercise the generated INT32 join and retain the
 * no-side-effect gate for plans without declaration evidence. */
#include "evaluation_guard_fixture.h"
#include "../wirelog/columnar/internal.h"
#include "../wirelog/evaluation_control.h"
#include "../wirelog/exec_plan_gen.h"
#include "../wirelog/passes/fusion.h"
#include "../wirelog/passes/jpp.h"
#include "../wirelog/passes/sip.h"
#include "../wirelog/session.h"
#include "../wirelog/session_options.h"
#include "../wirelog/wirelog.h"
#include "../wirelog/thread.h"
#include "plan_fixture.h"

#include <errno.h>
#include <stdio.h>
#include <string.h>

extern void (*wl_columnar_eval_delta_test_observer_boundary)(wl_col_session_t *,
    unsigned);
extern void (*wl_columnar_eval_serial_test_after_plan)(wl_col_session_t *,
    eval_stack_t *, eval_entry_t *);
extern int wl_columnar_session_test_retirement_view(const wl_col_session_t *,
    uint64_t[16]);

static int failed;
static unsigned reach_mask;
static unsigned delta_events;
static int signed_events;
static bool stopped;
extern void (*wl_columnar_session_test_observed_transaction_checkpoint)(
    wl_evaluation_control_t *, unsigned, uint32_t,
    const wl_columnar_eval_private_bindings_t *);

static void stop_round(wl_evaluation_control_t *control, unsigned phase,
    uint32_t index, const wl_columnar_eval_private_bindings_t *bindings)
{
    (void)bindings;
    if (phase == 24 && index && !stopped) {
        stopped = true;
        wl_evaluation_control_request_cancel(control);
    }
}

static int finish_step(wl_session_t *session)
{
    for (unsigned i = 0; i < 100000; i++) {
        int rc = wl_session_step(session);
        if (rc != EAGAIN) return rc;
    }
    return ETIMEDOUT;
}
static unsigned cancel_at_boundary;      /* 1 = before the cutoff, 2 = after */
static unsigned boundary_hits;
static unsigned boundary2_hits;
static unsigned plan_hits;
static bool cancel_on_plan;

static int
expect(const char *name, int ok)
{
    printf("%s ... %s\n", name, ok ? "PASS" : "FAIL");
    if (!ok)
        failed++;
    return ok;
}

static void
count_delta(const char *relation, const int64_t *row, uint32_t ncols, int diff,
    void *user_data)
{
    (void)user_data;
    unsigned bit = wl_test_reach_bit(relation, row, ncols);
    expect("unique reachable pair", bit && !(reach_mask & bit));
    expect("unit delta weight", diff == 1 || diff == -1);
    reach_mask |= bit;
    signed_events += diff;
    delta_events++;
}

static void
on_boundary(wl_col_session_t *sess, unsigned boundary)
{
    boundary_hits++;
    if (boundary == 2)
        boundary2_hits++;
    if (boundary == cancel_at_boundary && sess->base.evaluation_control)
        wl_evaluation_control_request_cancel(sess->base.evaluation_control);
}

static void
on_plan(wl_col_session_t *sess, eval_stack_t *stack, eval_entry_t *result)
{
    (void)stack;
    (void)result;
    plan_hits++;
    if (cancel_on_plan && sess->base.evaluation_control)
        wl_evaluation_control_request_cancel(sess->base.evaluation_control);
}

static wl_plan_t *
build_plan(void)
{
    const char *src =
        ".decl edge(x: int32, y: int32)\n"
        ".decl reach(x: int32, y: int32)\n"
        "reach(x, y) :- edge(x, y).\n"
        "reach(x, z) :- reach(x, y), edge(y, z).\n";

    wirelog_error_t err;
    wirelog_program_t *prog = wirelog_parse_string(src, &err);
    if (!prog)
        return NULL;
    wl_fusion_apply(prog, NULL);
    wl_jpp_apply(prog, NULL);
    wl_sip_apply(prog, NULL);
    wl_plan_t *plan = NULL;
    if (wl_plan_from_program(prog, &plan) != 0) {
        wirelog_program_free(prog);
        return NULL;
    }
    plan_fixture_hold(prog);
    return plan;
}

/* Real attached-control session for public and backend refusal checks. */
static wl_session_t *
make_controlled(wl_plan_t *plan, wl_evaluation_control_t *control, bool with_cb)
{
    wl_session_options_t options;
    wl_session_options_init(&options);
    options.evaluation_control = control;
    wl_session_t *base = NULL;
    if (wl_session_create_with_options(wl_backend_columnar(), plan, 1, &options,
        &base) != 0)
        return NULL;
    if (with_cb)
        wl_session_set_delta_cb(base, count_delta, NULL);
    return base;
}

static const int64_t edges[] = { 1, 2, 2, 3 };

/* #2544: a peer thread acts on real controlled attempts while the owner
 * waits on a mailbox, so each request is ordered against the owner's step:
 * between EAGAIN returns and before publication of the parked attempt, and
 * after publication of a later one. Only the owner calls expect(); the peer
 * records results for the owner to check. */
typedef enum {
    PEER_IDLE, PEER_REFUSE, PEER_CANCEL, PEER_RESET, PEER_STEP, PEER_FINAL,
    PEER_QUIT
} peer_cmd_t;

typedef struct {
    wl_mutex_t mu;
    wl_cond_t cv;
    peer_cmd_t cmd;
    bool done;
    wl_session_t *session;
    wl_evaluation_control_t *control;
    uint64_t id, references;
    int step_rc, insert_rc, destroy_rc, reset_rc, configure_rc;
    bool alias_kept, id_kept, consumed_kept, report_kept;
    int rc, attach_rc, detach_rc, report_rc, references_rc;
    wl_evaluation_control_report_t report;
} peer_t;

static void
peer_refuse(peer_t *p)
{
    uint64_t before = 0, after = 0;
    wl_evaluation_control_report_t rb, ra;
    int cb = wl_evaluation_control_test_active_consumed(p->control, p->id,
            &before);
    int rbr = wl_evaluation_control_report(p->control, &rb);
    p->step_rc = wl_session_step(p->session);
    p->insert_rc = wl_session_insert(p->session, "edge", edges, 1, 2);
    wl_session_t *same = p->session;
    p->destroy_rc = wl_session_try_destroy(&same);
    p->alias_kept = same == p->session;
    p->reset_rc = wl_evaluation_control_reset(p->control);
    p->configure_rc = wl_evaluation_control_configure(p->control, 0);
    p->id_kept = wl_evaluation_control_active_attempt_id(p->control) == p->id;
    p->consumed_kept = !cb && !wl_evaluation_control_test_active_consumed(
        p->control, p->id, &after) && before == after;
    p->report_kept = wl_evaluation_control_report(p->control, &ra) == rbr &&
        (rbr || !memcmp(&rb, &ra, sizeof(rb)));
}

static void
peer_final(peer_t *p)
{
    static const char token = 0;
    p->report_rc = wl_evaluation_control_report(p->control, &p->report);
    p->attach_rc = wl_evaluation_control_attach(p->control, &token);
    p->detach_rc = wl_evaluation_control_detach(p->control, &token);
    p->references_rc = wl_evaluation_control_test_references(p->control,
            &p->references);
    wl_evaluation_control_request_cancel(p->control);
    wl_evaluation_control_release(p->control);
    p->control = NULL;
}

static void *
peer_main(void *data)
{
    peer_t *p = data;
    for (;;) {
        wl_mutex_lock(&p->mu);
        while (p->cmd == PEER_IDLE)
            wl_cond_wait(&p->cv, &p->mu);
        peer_cmd_t cmd = p->cmd;
        wl_mutex_unlock(&p->mu);
        switch (cmd) {
        case PEER_REFUSE: peer_refuse(p); break;
        case PEER_CANCEL: wl_evaluation_control_request_cancel(p->control);
            break;
        case PEER_RESET: p->rc = wl_evaluation_control_reset(p->control);
            break;
        case PEER_STEP: p->rc = finish_step(p->session); break;
        case PEER_FINAL: peer_final(p); break;
        default: break;
        }
        wl_mutex_lock(&p->mu);
        p->cmd = PEER_IDLE;
        p->done = true;
        wl_cond_broadcast(&p->cv);
        wl_mutex_unlock(&p->mu);
        if (cmd == PEER_QUIT)
            return NULL;
    }
}

/* Post one command and wait until the peer has finished it. */
static void
peer_call(peer_t *p, peer_cmd_t cmd)
{
    wl_mutex_lock(&p->mu);
    p->cmd = cmd;
    p->done = false;
    wl_cond_broadcast(&p->cv);
    while (!p->done)
        wl_cond_wait(&p->cv, &p->mu);
    wl_mutex_unlock(&p->mu);
}

static bool
peer_refused(const peer_t *p)
{
    return p->step_rc == EBUSY && p->insert_rc == EBUSY &&
           p->destroy_rc == EBUSY && p->alias_kept && p->reset_rc == EBUSY &&
           p->configure_rc == EBUSY && p->id_kept && p->consumed_kept &&
           p->report_kept;
}

static peer_t *active_peer;
static bool peer_hook_fired, peer_hook_refused, late_fired, late_refused;
static bool late_armed;
static uint64_t park_id, late_id;
static unsigned late_events;
static int late_signed;

/* Phase 24 runs on the owner inside EVALUATE, before publication. */
static void
peer_cancel_before_publication(wl_evaluation_control_t *control,
    unsigned phase, uint32_t index,
    const wl_columnar_eval_private_bindings_t *bindings)
{
    (void)bindings;
    if (!active_peer || control != active_peer->control || phase != 24 ||
        !index || peer_hook_fired)
        return;
    peer_hook_fired = true;
    active_peer->id = wl_evaluation_control_active_attempt_id(control);
    peer_call(active_peer, PEER_REFUSE);
    peer_hook_refused = active_peer->id == park_id &&
        peer_refused(active_peer);
    peer_call(active_peer, PEER_CANCEL);
}

/* Delta delivery runs after the publication cutoff of the attempt that
 * delivers it. */
static void
peer_cancel_after_publication(const char *relation, const int64_t *row,
    uint32_t ncols, int diff, void *user_data)
{
    (void)relation;
    (void)row;
    (void)ncols;
    peer_t *p = user_data;
    if (!late_armed)
        return;
    late_events++;
    late_signed += diff;
    if (late_fired)
        return;
    late_fired = true;
    late_id = p->id = wl_evaluation_control_active_attempt_id(p->control);
    peer_call(p, PEER_REFUSE);
    late_refused = late_id && peer_refused(p);
    peer_call(p, PEER_CANCEL);
}

static bool
reach_matches(wl_session_t *base, wl_session_t *ref)
{
    const col_rel_t *out = session_find_rel(COL_SESSION(base), "reach");
    const col_rel_t *raw = session_find_rel(COL_SESSION(ref), "reach");
    if (!out || !raw || out->ncols != 2 || raw->ncols != 2 ||
        out->nrows != raw->nrows)
        return false;
    for (unsigned i = 0; i < out->nrows; i++)
        for (unsigned j = 0; j < 2; j++)
            if (out->columns[j][i] != raw->columns[j][i])
                return false;
    return true;
}

/* Native resources registered on the stepping thread bind the attempt to it;
 * view[0] counts them and view[1] is the attempt they belong to. */
static bool
bound_park(wl_session_t *session, uint64_t view[16])
{
    return !wl_columnar_session_test_retirement_view(COL_SESSION(session),
               view) && view[0];
}

/* @ref is an uncontrolled session holding all of edges[] and stepped. */
static int
threaded_cancellation(wl_plan_t *plan, wl_session_t *ref)
{
    peer_t p;
    memset(&p, 0, sizeof(p));
    if (wl_mutex_init(&p.mu)) return 1;
    if (wl_cond_init(&p.cv)) return 1;
    if (wl_evaluation_control_create(0, &p.control)) return 1;
    wl_evaluation_control_t *control = p.control;
    if (!expect("peer retains its own control reference",
        !wl_evaluation_control_retain(control))) return 1;
    wl_session_t *base = make_controlled(plan, control, false);
    if (!base || wl_session_set_delta_cb(base, peer_cancel_after_publication,
        &p) || wl_session_insert(base, "edge", edges, 2, 2)) return 1;
    p.session = base;
    wl_thread_t thread;
    if (!expect("peer thread starts",
        !wl_thread_create(&thread, peer_main, &p))) return 1;

    /* Parked: the owner is outside the library between EAGAIN returns while
     * native resources registered on its thread are live. */
    int rc;
    unsigned parks = 0;
    uint64_t view[16] = {0}, seen[16];
    do {
        rc = wl_session_step(base);
        p.id = wl_evaluation_control_active_attempt_id(control);
    } while (rc == EAGAIN && !(p.id && bound_park(base, view)) &&
        ++parks < 100000);
    expect("owner step parks with thread-bound native resources",
        rc == EAGAIN && p.id && view[0] && view[1] == p.id);
    if (rc != EAGAIN) return 1;
    park_id = p.id;
    peer_call(&p, PEER_REFUSE);
    expect("peer refused at a parked boundary without progress",
        peer_refused(&p) && bound_park(base, seen) &&
        !memcmp(view, seen, sizeof(view)));

    /* Before publication: the parked attempt is refused in flight, then
     * cancelled. */
    col_rel_t *old = session_find_rel(COL_SESSION(base), "reach");
    col_relation_snapshot_t before = {0};
    if (old) before = wl_columnar_relation_snapshot(old);
    active_peer = &p;
    peer_hook_fired = peer_hook_refused = false;
    wl_columnar_session_test_observed_transaction_checkpoint =
        peer_cancel_before_publication;
    rc = finish_step(base);
    wl_columnar_session_test_observed_transaction_checkpoint = NULL;
    active_peer = NULL;
    wl_evaluation_control_report_t report;
    expect("peer cancel before publication stops the attempt",
        peer_hook_fired && peer_hook_refused &&
        rc == WL_EVALUATION_CONTROL_CANCELLED &&
        session_find_rel(COL_SESSION(base), "reach") == old &&
        (!old || wl_columnar_relation_snapshot_equal(before,
        wl_columnar_relation_snapshot(old))) &&
        !wl_evaluation_control_report(control, &report) &&
        report.attempt_id == p.id &&
        report.stop_reason == WL_EVALUATION_CONTROL_CANCELLED &&
        report.result == WL_EVALUATION_CONTROL_CANCELLED &&
        !report.execution_status && !report.cleanup_status);
    peer_call(&p, PEER_RESET);
    expect("peer resets the quiescent control", !p.rc);
    expect("owner retry after peer reset matches the reference",
        !finish_step(base) && reach_matches(base, ref));

    /* After publication: a later attempt still delivers in full. */
    if (wl_session_remove(base, "edge", edges + 2, 1, 2) ||
        wl_session_remove(ref, "edge", edges + 2, 1, 2) ||
        wl_session_step(ref)) return 1;
    late_armed = true;
    late_fired = late_refused = false;
    late_events = 0;
    late_signed = 0;
    rc = finish_step(base);
    late_armed = false;
    expect("peer cancel after publication leaves the delivery intact",
        late_fired && late_refused && rc == 0 && late_events == 2 &&
        late_signed == -2 && reach_matches(base, ref) &&
        !wl_evaluation_control_report(control, &report) &&
        report.attempt_id == late_id && !report.stop_reason &&
        !report.result && !report.execution_status && !report.cleanup_status);

    /* The late request stops the next attempt before it changes the head. */
    if (wl_session_insert(base, "edge", edges + 2, 1, 2)) return 1;
    old = session_find_rel(COL_SESSION(base), "reach");
    if (old) before = wl_columnar_relation_snapshot(old);
    rc = finish_step(base);
    expect("late peer cancel stops the next attempt",
        rc == WL_EVALUATION_CONTROL_CANCELLED &&
        session_find_rel(COL_SESSION(base), "reach") == old && old &&
        wl_columnar_relation_snapshot_equal(before,
        wl_columnar_relation_snapshot(old)));
    peer_call(&p, PEER_RESET);
    if (wl_session_insert(ref, "edge", edges + 2, 1, 2) ||
        wl_session_step(ref)) return 1;
    expect("owner retry after the sticky cancel matches the reference",
        !p.rc && !finish_step(base) && reach_matches(base, ref));

    /* Drained: the peer may run the session, then the owner again. */
    if (wl_session_remove(base, "edge", edges + 2, 1, 2) ||
        wl_session_remove(ref, "edge", edges + 2, 1, 2) ||
        wl_session_step(ref)) return 1;
    peer_call(&p, PEER_STEP);
    expect("peer steps the drained session", !p.rc &&
        reach_matches(base, ref));
    if (wl_session_insert(base, "edge", edges + 2, 1, 2) ||
        wl_session_insert(ref, "edge", edges + 2, 1, 2) ||
        wl_session_step(ref)) return 1;
    expect("owner steps after the peer",
        !finish_step(base) && reach_matches(base, ref));

    /* A second session on the same control shows the first detached. */
    wl_session_destroy(base);
    p.session = NULL;
    wl_session_t *next = make_controlled(plan, control, false);
    expect("drained control attaches to a new session", next != NULL);
    if (!next) return 1;
    expect("new session on the same control matches the reference",
        !wl_session_insert(next, "edge", edges, 2, 2) && !finish_step(next) &&
        reach_matches(next, ref));
    if (wl_evaluation_control_report(control, &report)) return 1;
    wl_session_destroy(next);

    /* The peer holds the last reference and frees the control. */
    wl_evaluation_control_release(control);
    peer_call(&p, PEER_FINAL);
    expect("peer final release after the sessions are gone",
        !p.report_rc && !memcmp(&p.report, &report, sizeof(report)) &&
        !p.attach_rc && !p.detach_rc && !p.references_rc &&
        p.references == 1);
    peer_call(&p, PEER_QUIT);
    expect("peer thread joins", !wl_thread_join(&thread));
    wl_cond_destroy(&p.cv);
    wl_mutex_destroy(&p.mu);
    return 0;
}

int
main(void)
{
    wl_plan_t *plan = build_plan();
    if (!expect("plan builds", plan != NULL)) return 1;
    wl_session_t *ref = NULL;
    if (wl_session_create(wl_backend_columnar(), plan, 1, &ref)) return 1;
    wl_session_set_delta_cb(ref, count_delta, NULL);
    expect("reference input inserts",
        !wl_session_insert(ref, "edge", edges, 2, 2));
    delta_events = boundary_hits = boundary2_hits = plan_hits = 0;
    wl_columnar_eval_delta_test_observer_boundary = on_boundary;
    wl_columnar_eval_serial_test_after_plan = on_plan;
    expect("raw reference step", !wl_session_step(ref));
    wl_columnar_eval_delta_test_observer_boundary = NULL;
    wl_columnar_eval_serial_test_after_plan = NULL;
    expect("raw observer emits each reach tuple once with weight +1",
        delta_events == 3 && reach_mask == 7 && signed_events == 3);
    expect("raw observer visits both sides of its cutoff",
        boundary_hits > 0 && boundary2_hits > 0);
    expect("raw plan actually executes", plan_hits > 0);
    wl_session_set_delta_cb(ref, NULL, NULL);
    const col_rel_t *raw = session_find_rel(COL_SESSION(ref), "reach");
    if (!expect("physical integer join",
        plan->strata[0].bodies[0].declared_int32_join &&
        raw && raw->nrows == 3 && raw->ncols == 2)) return 1;
    for (unsigned cb = 0; cb < 2; cb++) {
        wl_evaluation_control_t *control = NULL;
        if (wl_evaluation_control_create(0, &control)) return 1;
        wl_session_t *base = make_controlled(plan, control, cb != 0);
        if (!base || wl_session_insert(base, "edge", edges, 2, 2)) return 1;
        for (unsigned turn = 0; turn < 3; turn++) {
            if (turn == 1 && wl_session_remove(base, "edge", edges+2, 1,
                2)) return 1;
            if (turn == 2 && wl_session_insert(base, "edge", edges+2, 1,
                2)) return 1;
            if (turn == 1 && wl_session_remove(ref, "edge", edges+2, 1,
                2)) return 1;
            if (turn == 2 && wl_session_insert(ref, "edge", edges+2, 1,
                2)) return 1;
            if (turn && wl_session_step(ref)) return 1;
            raw = session_find_rel(COL_SESSION(ref), "reach");
            col_rel_t *old = session_find_rel(COL_SESSION(base), "reach");
            col_relation_snapshot_t before = {0};
            if (old) before = wl_columnar_relation_snapshot(old);
            delta_events = 0; signed_events = 0; reach_mask = 0;
            stopped = false;
            wl_columnar_session_test_observed_transaction_checkpoint =
                stop_round;
            int rc = finish_step(base);
            wl_columnar_session_test_observed_transaction_checkpoint = NULL;
            expect("INT32 round cancelled before delivery", stopped &&
                rc == WL_EVALUATION_CONTROL_CANCELLED && !delta_events &&
                session_find_rel(COL_SESSION(base), "reach") == old &&
                (!old || wl_columnar_relation_snapshot_equal(before,
                wl_columnar_relation_snapshot(old))));
            if (wl_evaluation_control_reset(control) ||
                finish_step(base))return 1;
            const col_rel_t *out = session_find_rel(COL_SESSION(base), "reach");
            if (!expect("canonical INT32 head",
                out && raw && raw->ncols == 2 && out->ncols == 2 &&
                out->nrows == raw->nrows &&
                out->nrows == (turn == 1?1u:3u))) return 1;
            for (unsigned i = 0; i < out->nrows; i++)
                for (unsigned j = 0; j < 2; j++)
                    expect("INT32 raw row parity",
                        out->columns[j][i] == raw->columns[j][i]);
            expect("signed changes",
                reach_mask == cb*(turn?6u:7u) &&
                delta_events == cb*(turn?2u:3u) &&
                signed_events == (int)cb*(turn == 1?-2:turn == 2?2:3));
        }
        wl_session_destroy(base);
        wl_evaluation_control_release(control);
    }
    if (threaded_cancellation(plan, ref)) return 1;
    wl_session_destroy(ref);
    /* Remove the compiler's join declaration evidence for refusal checks. */
    if (!plan->strata[0].bodies[0].declared_int32_join) return 1;
    plan->strata[0].bodies[0].declared_int32_join = false;

    for (unsigned callback = 0; callback < 2; ++callback) {
        wl_evaluation_control_t *control = NULL;
        if (wl_evaluation_control_create(0, &control)) return 1;
        wl_session_t *base = make_controlled(plan, control, callback != 0);
        if (!base) return 1;
        expect("controlled input inserts",
            !wl_session_insert(base, "edge", edges, 2, 2));
        wl_col_session_t *sess = (wl_col_session_t *)base;
        delta_events = boundary_hits = boundary2_hits = plan_hits = 0;
        cancel_at_boundary = 1; cancel_on_plan = true;
        wl_columnar_eval_delta_test_observer_boundary = on_boundary;
        wl_columnar_eval_serial_test_after_plan = on_plan;
        for (unsigned cancellation = 0; cancellation < 2; ++cancellation) {
            if (cancellation) wl_evaluation_control_request_cancel(control);
            uint64_t before = wl_test_evaluation_guard_state(sess);
            expect("public controlled step gated",
                wl_session_step(base) == ENOTSUP);
            expect("backend controlled step gated",
                base->backend->session_step(base) == ENOTSUP);
            expect(
                "gate preserves registry, observer, pending, profile and report",
                before == wl_test_evaluation_guard_state(sess));
            expect("gate enters no plan or observer hook",
                !plan_hits && !boundary_hits && !boundary2_hits);
            expect("gate delivers no delta", !delta_events);
            expect("gate creates no partial head",
                !session_rel_hash_lookup(sess, "reach"));
        }
        wl_columnar_eval_delta_test_observer_boundary = NULL;
        wl_columnar_eval_serial_test_after_plan = NULL;
        cancel_on_plan = false; cancel_at_boundary = 0;
        expect("reset pending cancellation",
            !wl_evaluation_control_reset(control));
        expect("whole controlled retry stays explicitly unsupported",
            base->backend->session_step(base) == ENOTSUP);
        wl_evaluation_control_report_t report;
        expect("no original attempt began or finished",
            wl_evaluation_control_report(control, &report) == ENOENT);
        wl_session_destroy(base); wl_evaluation_control_release(control);
    }
    wl_plan_free(plan);
    return failed ? 1 : 0;
}
