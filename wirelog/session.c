/*
 * session.c - wirelog session wrapper implementation
 *
 * Copyright (C) CleverPlant
 * Licensed under LGPL-3.0
 * For commercial licenses, contact: inquiry@cleverplant.com
 *
 * This library is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License as published by the Free Software Foundation; either
 * version 3 of the License, or (at your option) any later version.
 *
 * This library is distributed in the hope that it will be useful,
 * but WITHOUT ANY WARRANTY; without even the implied warranty of
 * MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the GNU
 * Lesser General Public License for more details.
 *
 * You should have received a copy of the GNU Lesser General Public
 * License along with this library.  If not, see
 * <https://www.gnu.org/licenses/lgpl-3.0.html>.
 */

#include "session.h"
#include "backend.h"
#include "thread.h"
#include "util/observation_meter.h"
#include <errno.h>
#include <string.h>
#include <stddef.h>
#include <stdlib.h>
#include <stdio.h>

static void wl_session_gate_fatal(void);

typedef enum {
    WL_SESSION_CLOSE_NONE,
    WL_SESSION_CLOSE_PREPARING,
    WL_SESSION_CLOSE_PARKED,
    WL_SESSION_CLOSE_COMMITTED,
    WL_SESSION_CLOSE_LEGACY_WAIT
} wl_session_close_phase_t;

typedef enum {
    WL_SESSION_SOURCE_TICKET_NONE,
    WL_SESSION_SOURCE_TICKET_PREPARED_ROLE,
    WL_SESSION_SOURCE_TICKET_PREPARED_BIND,
    WL_SESSION_SOURCE_TICKET_ROLE_INITIAL_STOP,
    WL_SESSION_SOURCE_TICKET_BIND_INITIAL_STOP,
    WL_SESSION_SOURCE_TICKET_ROLE_RESULT,
    WL_SESSION_SOURCE_TICKET_BIND_RESULT,
    WL_SESSION_SOURCE_TICKET_PROTOCOL_ONLY
} wl_session_source_ticket_kind_t;

typedef struct {
    wl_session_source_ticket_kind_t kind;
    const wl_session_t *session;
    const void *root;
    wl_backend_financial_actor_t actor;
    int pending_result, foreign_result;
    wl_evaluation_control_source_financial_state_t state;
} wl_session_source_ticket_t;

static wl_backend_financial_actor_t
wl_session_source_actor_current(void)
{
#if defined(WL_HAVE_C11_THREADS)
    return thrd_current();
#elif defined(_WIN32) || defined(_WIN64)
    return GetCurrentThreadId();
#else
    return pthread_self();
#endif
}

static bool
wl_session_source_actor_current_equal(wl_backend_financial_actor_t actor)
{
#if defined(WL_HAVE_C11_THREADS)
    return thrd_equal(actor, wl_session_source_actor_current());
#elif defined(_WIN32) || defined(_WIN64)
    return actor == wl_session_source_actor_current();
#else
    return pthread_equal(actor, wl_session_source_actor_current());
#endif
}

typedef enum {
    WL_SESSION_SOURCE_PARKED_READY,
    WL_SESSION_SOURCE_PARKED_ISSUE,
    WL_SESSION_SOURCE_PARKED_BIND,
    WL_SESSION_SOURCE_PARKED_ORIGINAL_ENTRY,
    WL_SESSION_SOURCE_PARKED_MAIN_REBEGIN,
    WL_SESSION_SOURCE_PARKED_COMPLETED_REBEGIN,
    WL_SESSION_SOURCE_PARKED_COMPLETED_ACK
} wl_session_source_parked_kind_t;

typedef wl_evaluation_control_lexical_finance_birth_result_t
    wl_session_lifecycle_t;
struct wl_session_admission {
    wl_mutex_t mutex;
    wl_session_lifecycle_t lifecycle;
    wl_cond_t idle;
    size_t active_operations;
    bool controlled_step_pending;
    bool controlled_step_complete;
    bool repeat_completed_step;
    /* A successful ordinary STEP can supply COMPLETE to the very next
     * Snapshot. The sole active operation or the admission mutex owns it. */
    bool snapshot_complete;
    /* Pending JOIN bind or C1 post-FINISH pin, other channels idle. */
    bool financial_reentry;
    bool closing;
    /* A source visit is running host callbacks (Issue #2487). */
    bool source_visit_active;
    wl_session_close_phase_t close_phase;
    const void *close_owner;
    wl_session_exclusive_attempt_t *exclusive_attempt;
    wl_evaluation_control_source_bank_t *source_bank;
    /* Separate Normal Source, privately attached to its stable Core slot. */
    wl_evaluation_control_t *k3_failure_source, *ordinary_snapshot_reserve;
    wl_evaluation_control_t *k3_recovery_spare, *k3_failure_spare;
    bool body_ack_parked;
    const void *body_ack_actor;
    wl_evaluation_control_source_ack_reserve_t body_ack;
    wl_evaluation_control_source_context_t parked_ready;
    /* A terminal action may outlive both its Original and this STEP.
     * The admission reservation serializes publication and removal. */
    wl_session_source_terminal_sample_fn terminal_sample;
    const void *terminal_actor;
    uintptr_t terminal_root;
    uint64_t terminal_allocation, terminal_id;
    /* Non-owning observation of an ordinary JOIN Original across EAGAIN.
     * Only the admitted backend publishes this binding. It confers neither
     * Native cleanup authority nor a Source receipt. */
    uintptr_t join_original_root;
    /* A C1 JOIN has its own BANK protocol. Its observer cannot select
    * Original reserve rotation or lend the Original to completion. */
    uint64_t join_original_id, join_c1_id;
    const void *join_original_actor;
    uint64_t source_status_attempt, extrema_retirement_id;
    wl_evaluation_control_t *extrema_retirement_native;
    uint64_t extrema_retirement_native_id;
    unsigned extrema_retirement_owners;
    wl_backend_financial_actor_t extrema_retirement_actor;
    wl_backend_financial_actor_t source_status_actor;
    const void *parked_subject;
    wl_session_source_parked_kind_t parked_kind;
    bool parked_ready_foreign_work_limit;
    unsigned parked_issue_phase;
    uint64_t parked_completed_ticket, parked_completed_identity;
    uint64_t parked_completed_attempt;
    wl_evaluation_control_source_context_t body_context;
    bool ordinary_parent_parked, ordinary_parent_rearm;
    wl_session_source_body_parked_t body_parked, k3_recovery_body;
    wl_session_source_ticket_t source_ticket;
    wl_backend_controlled_completion_t completed_owner;
    uint64_t next_completed_owner_ticket;
};

#if defined(_MSC_VER)
#define WL_SESSION_THREAD_LOCAL __declspec(thread)
#else
#define WL_SESSION_THREAD_LOCAL _Thread_local
#endif
static WL_SESSION_THREAD_LOCAL unsigned char wl_session_thread_cookie;
#ifdef WL_SESSION_TEST_HOOKS
void (*wl_session_test_lifecycle_event)(unsigned, wl_evaluation_control_t *,
    const wl_evaluation_control_report_t *);
bool wl_session_test_fail_second_reserve;
unsigned wl_session_test_capture_cancel_at;
bool wl_session_test_cancel_delivery;
void (*wl_session_test_completed_event)(wl_session_test_completed_event_t,
    const wl_session_t *, const wl_backend_controlled_completion_t *,
    wl_backend_completed_source_kind_t, int);
static WL_SESSION_THREAD_LOCAL bool wl_session_fail_next_admission_lock;
static WL_SESSION_THREAD_LOCAL bool wl_session_fail_next_admission_unlock;
static WL_SESSION_THREAD_LOCAL unsigned wl_session_refuse_source_read_after;
static WL_SESSION_THREAD_LOCAL unsigned wl_session_test_completed_repeats;

void
wl_session_testhook_refuse_source_read(unsigned after)
{
    wl_session_refuse_source_read_after = after;
}
#endif
/* The public wrapper produces this scope only after actual admission. It
* owns its issued context only inside this actual public stack frame.
* No BANK/context/controller/attempt-ID loan reaches Native/user code. */
typedef struct wl_session_source_scope {
    wl_session_t *session;
    wl_session_admission_t *admission;
    wl_evaluation_control_source_lane_t lane;
    struct wl_session_source_scope *previous;
    bool metadata_step, body_return, body_ack, ordinary_return;
    bool snapshot_classified_complete;
    uint64_t ordinary_snapshot_id;
    int ordinary_snapshot_stop;
    enum {
        WL_SESSION_SOURCE_METADATA_NONE,
        WL_SESSION_SOURCE_METADATA_QUIET,
        WL_SESSION_SOURCE_METADATA_REQUEST,
        WL_SESSION_SOURCE_METADATA_RECIPE,
        WL_SESSION_SOURCE_METADATA_ISSUED,
        WL_SESSION_SOURCE_METADATA_ISSUED_BIND,
        WL_SESSION_SOURCE_METADATA_RETAINED_ISSUED,
        WL_SESSION_SOURCE_METADATA_RETAINED_ISSUED_BIND
    } metadata_mode;
    /* Initialized only by the REQUEST publisher. No absent request aggregate
     * is zero-filled at every STEP/Snapshot/CLOSE scope construction. */
    wl_session_source_metadata_request_t metadata;
    const wl_session_source_metadata_recipe_t *metadata_recipe;
    const wl_backend_financial_offer_t *metadata_offer;
    const void *metadata_bind_root;
    /* Issued and observation modes own this exclusive address in turn.
     * Each mode initializes it before using it and settles before reuse. */
    wl_evaluation_control_source_context_t bank_context;
    int issued_pending_result;
    bool issued_bound;
    wl_evaluation_control_source_retained_output_t retained_output;
    bool retained_protocol_only;
    /* Ordinary STEP only: restore admission if no backend was dispatched. */
    bool pending_before_dispatch;
    uint64_t extrema_snapshot_writer, reduce_cleanup_id;
    wl_session_source_reduce_host_t *reduce_host;
    /* Remember a lexical address and its allocation identity as values.
     * Equivalent stack addresses may be reused after the issuing call. */
    uintptr_t reduce_finance_address;
    uint64_t reduce_finance_identity;
    wl_evaluation_control_extrema_bank_t *retirement_lease;
    wl_evaluation_control_extrema_observer_t extrema_observer;
    wl_session_source_snapshot_observation_t *snapshot_observation;
    const wl_session_source_metadata_recipe_t *observation_recipe;
    enum {
        WL_SESSION_READY_REFUSAL_NONE,
        WL_SESSION_READY_REFUSAL_TAKE,
        WL_SESSION_READY_REFUSAL_BEFORE_BACKEND_WORK,
        WL_SESSION_READY_DELIVERED,
        WL_SESSION_READY_ORIGINAL_ENTRY,
        WL_SESSION_READY_ORIGINAL_ACTIVE,
        WL_SESSION_READY_MAIN_REBEGIN,
        WL_SESSION_READY_COMPLETED_REBEGIN,
        WL_SESSION_READY_COMPLETED_ACK,
        WL_SESSION_READY_ACK_BEGIN_REFUSED,
    } observation_state;
    /* Initialized only when observation_state becomes DELIVERED. */
    bool delivered_live_main;
    bool delivered_main_rebegin;
    bool delivered_completed_rebegin;
    bool delivered_completed_ack;
    bool completed_ack_committed;
    bool main_result_consumed;
    uint64_t original_entry_id; /* Only ORIGINAL_ACTIVE initializes this. */
    unsigned delivered_issue_phase; /* Set before DELIVERED is published. */
    wl_evaluation_control_source_context_t *close_observation;
    wl_evaluation_control_source_context_t *close_parent;
    bool private_step;
    /* Retain an ordinary Source verdict across Original FINISH,
     * including refusal before an OPERATION context was published. */
    bool post_finish;
    bool observation_open;
    int observation_stop;
    /* Initialized at each synchronous Snapshot classifier or host entry. */
    uint64_t classifier_snapshot_id;
} wl_session_source_scope_t;

static WL_SESSION_THREAD_LOCAL wl_session_source_scope_t *
    wl_session_source_scope;
/* The post-dispatch STATUS observer borrows the admission held by STEP,
 * whose lifetime covers the synchronous backend classification. */
static WL_SESSION_THREAD_LOCAL wl_session_admission_t *
    wl_session_source_status_capture_admission;

/* Published only around the backend prepare callback of an actual CLOSE
* claim. Only the checked entry can transfer prepared Native custody. */
typedef struct wl_session_checked_close_scope {
    const struct wl_session_checked_close_scope *identity;
    const wl_session_source_scope_t *source;
    const wl_session_t *session;
    const wl_session_admission_t *admission;
    const void *claim_cookie;
    wl_backend_financial_actor_t actor;
    bool checked;
} wl_session_checked_close_scope_t;

static WL_SESSION_THREAD_LOCAL const wl_session_checked_close_scope_t *
    wl_session_checked_close_scope;
typedef struct wl_session_completed_source_event {
    const struct wl_session_completed_source_event *identity;
    const wl_session_source_scope_t *scope;
    const wl_backend_controlled_completion_t *completion;
    wl_backend_completed_source_kind_t kind;
    int result;
    wl_evaluation_control_source_context_t *guard;
    int *failure;
} wl_session_completed_source_event_t;
static WL_SESSION_THREAD_LOCAL const wl_session_completed_source_event_t *
    wl_session_completed_source_event;
/* Admission guards and static preflight precede the Snapshot financier.
 * A lexical OPERATION observation pays its own fixed ten once. Neither
 * its context nor a view of the BANK can escape to a callback. */
typedef struct {
    const wl_session_t *session;
    wl_evaluation_control_source_context_t context;
} wl_session_snapshot_entry_t;
static WL_SESSION_THREAD_LOCAL wl_session_snapshot_entry_t *
    wl_session_snapshot_entry;

void
wl_session_snapshot_entry_tick(const wl_session_t *session)
{
    wl_session_snapshot_entry_t *entry = wl_session_snapshot_entry;
    if (entry && entry->session == session)
        wl_evaluation_control_source_linked_progress(&entry->context);
    else if (!session->source_c1_admission) {
        /* Ordinary STEP and Snapshot share static preflight. Only
        * observe the session actually admitted on this thread. */
        wl_session_source_scope_t *scope = wl_session_source_scope;
        if (scope && scope->session == session && scope->private_step
            && scope->observation_open)
            wl_evaluation_control_source_linked_progress(&scope->bank_context);
        else if (scope && scope->session == session)
            wl_session_source_reduce_frame_progress(session);
    }
}

int
wl_session_snapshot_entry_end(const wl_session_t *session)
{
    wl_session_snapshot_entry_t *entry = wl_session_snapshot_entry;
    if (!entry || entry->session != session) return 0;
    wl_session_snapshot_entry = NULL;
    int rc = wl_evaluation_control_source_observation_continue(
        &entry->context, true, NULL);
    if (entry->context.identity) wl_session_gate_fatal();
    return rc;
}

static WL_SESSION_THREAD_LOCAL const wl_session_t *wl_session_completed_postcall;
/* Only the synchronous completion endpoint can link this guard.
* The prior STEP verdict is immutable. Admission remains exclusive
* until pending pin publication or committed HANDOFF release. */
static WL_SESSION_THREAD_LOCAL wl_evaluation_control_source_context_t *
    wl_session_completed_guard;

static void
wl_session_completed_guard_tick(const wl_session_t *session)
{
    if (wl_session_completed_postcall == session)
        wl_evaluation_control_source_linked_progress(
            wl_session_completed_guard);
}

static WL_SESSION_THREAD_LOCAL const wl_session_t *
    wl_session_snapshot_repeat_owner;

/* Initialize only live scope fields. Readers must test metadata_mode before
 * following compatibility request storage, which has no value in NONE mode. */
static void
wl_session_source_scope_initialize(wl_session_source_scope_t *scope,
    wl_session_t *session, wl_session_admission_t *admission,
    wl_evaluation_control_source_lane_t lane, bool metadata_step,
    wl_evaluation_control_extrema_bank_t *lease)
{
    scope->session = session;
    scope->admission = admission;
    scope->lane = lane;
    scope->previous = wl_session_source_scope;
    scope->metadata_step = metadata_step;
    scope->body_return = false;
    scope->ordinary_return = false;
    scope->ordinary_snapshot_id = 0;
    scope->classifier_snapshot_id = 0;
    scope->retirement_lease = lease;
    if (lease &&
        lease->bank) wl_evaluation_control_extrema_bank_progress(lease);
    scope->extrema_snapshot_writer = 0;
    scope->reduce_cleanup_id = 0;
    scope->reduce_host = NULL;
    scope->reduce_finance_address = 0;
    scope->reduce_finance_identity = 0;
    scope->ordinary_snapshot_stop = 0;
    scope->body_ack = false;
    scope->metadata_mode = WL_SESSION_SOURCE_METADATA_NONE;
    scope->issued_bound = false;
    scope->snapshot_observation = NULL;
    /* A reentry after Original retirement may have only private payers.
     * This hint selects extra polls, never the authority to issue work. */
    scope->post_finish = false;
    scope->private_step = metadata_step && admission &&
        session->source_ordinary_join_candidate &&
        !wl_evaluation_control_active_attempt_id(session->evaluation_control);
    scope->close_observation = NULL;
    scope->close_parent = NULL;
    scope->observation_open = false;
    scope->observation_stop = 0;
    scope->observation_state = WL_SESSION_READY_REFUSAL_NONE;
}

static void wl_session_source_reduce_cleanup_original(
    const wl_session_source_scope_t *);

static bool wl_session_source_reduce_parent(const wl_session_source_scope_t *,
    wl_evaluation_control_extrema_parent_t *);

/* Call only after the requested Session/current-Scope association is proved.
 * A prior owned financial stop is a no-action receipt, never another cut. */
static int
wl_session_source_observation_end(wl_session_source_scope_t *scope)
{
    if (!scope->observation_open) return scope->observation_stop;
    wl_evaluation_control_source_linked_progress(&scope->bank_context);
    wl_evaluation_control_extrema_parent_t parent;
    bool observed = scope->metadata_step &&
        wl_session_source_reduce_parent(scope, &parent);
    if (observed) wl_evaluation_control_extrema_parent_cut(&parent);
    bool unpaid = (scope->observation_state == WL_SESSION_READY_ORIGINAL_ENTRY
        || scope->observation_state == WL_SESSION_READY_MAIN_REBEGIN
        || scope->observation_state == WL_SESSION_READY_COMPLETED_REBEGIN
        || scope->observation_state == WL_SESSION_READY_COMPLETED_ACK);
    int result = unpaid ?
        wl_evaluation_control_source_observation_unpaid(
        &scope->bank_context, true,
        WL_EVALUATION_CONTROL_SOURCE_UNPAID_PROGRESS) :
        wl_evaluation_control_source_observation_continue(&scope->bank_context,
            true,
            observed ? &parent : NULL);
    if (observed) wl_evaluation_control_extrema_parent_cut(&parent);
    if (!scope->bank_context.identity) {
        scope->observation_open = false;
        if (result) scope->observation_stop = result;
        if (unpaid)
            scope->observation_state = WL_SESSION_READY_REFUSAL_NONE;
    }
    return result;
}

static void wl_session_source_retirement_step_cut(
    const wl_session_source_scope_t *scope);

static int
wl_session_source_ready_cut(wl_session_source_scope_t *scope,
    wl_evaluation_control_source_ready_cut_t cut)
{
    wl_session_source_retirement_step_cut(scope);
    int rc = wl_evaluation_control_source_observation_ready_cut(
        &scope->bank_context, cut);
    wl_session_source_retirement_step_cut(scope);
    if (!scope->bank_context.identity) {
        scope->observation_open = false;
        scope->observation_stop = rc;
    } else if (rc) wl_session_gate_fatal();
    return rc;
}

static int
wl_session_source_unpaid_progress(wl_session_source_scope_t *scope)
{
    wl_session_source_retirement_step_cut(scope);
    int rc = wl_evaluation_control_source_observation_unpaid_progress(
        &scope->bank_context);
    wl_session_source_retirement_step_cut(scope);
    if (!scope->bank_context.identity) {
        scope->observation_open = false;
        scope->observation_stop = rc;
    } else if (rc) wl_session_gate_fatal();
    return rc;
}

static void
wl_session_source_main_unpaid_progress(wl_session_source_scope_t *scope)
{
    if (wl_session_source_unpaid_progress(scope))
        scope->observation_state = WL_SESSION_READY_REFUSAL_BEFORE_BACKEND_WORK;
}

static int
wl_session_source_observation_poll(wl_session_source_scope_t *scope)
{
    if (scope->observation_stop) return scope->observation_stop;
    wl_evaluation_control_extrema_parent_t parent;
    bool observed = scope->metadata_step &&
        wl_session_source_reduce_parent(scope, &parent);
    if (!scope->observation_open) {
        int entered = wl_evaluation_control_source_observation_open_from(
            scope->admission->source_bank, &scope->bank_context, NULL, 0,
            observed ? &parent : NULL);
        if (entered) {
            int result = entered <
                0 ? -entered : WL_EVALUATION_CONTROL_CANCELLED;
            if (entered > 0) scope->observation_stop = result;
            return result;
        }
        scope->observation_open = true;
        return 0; /* Actual OPEN's real post10zero just succeeded. */
    }
    int result = wl_evaluation_control_source_observation_continue(
        &scope->bank_context, false, observed ? &parent : NULL);
    if (!scope->bank_context.identity) {
        scope->observation_open = false;
        if (result) scope->observation_stop = result;
    }
    return result;
}

static int wl_session_source_unpaid_poll(wl_session_source_scope_t *,
    bool finish, wl_evaluation_control_source_unpaid_cut_t);

/* The stopped OPERATION cannot fund its caller's remaining public return.
 * Transfer to the already admitted Normal reserve, preserving its generation
 * until the first positive mandatory action adopts it. */
#ifdef WL_SESSION_TEST_HOOKS
void (*wl_session_test_body_return_observed)(const wl_session_t *, bool,
    unsigned);
int
wl_session_test_seed_k3_failure(const wl_session_t *session, uint64_t id)
{
    wl_evaluation_control_t **owner =
        &session->operation_admission->k3_failure_source;
    return wl_evaluation_control_test_seed_attempt_id(*owner,
               (const void *)owner, id);
}

void (*wl_session_test_k3_ack_observer)(unsigned, uint64_t);
#define WL_SESSION_ACK_OBSERVED(phase, id) do { \
            if (wl_session_test_k3_ack_observer) \
            wl_session_test_k3_ack_observer((phase), (id)); \
} while (0)
#else
#define WL_SESSION_ACK_OBSERVED(phase, id) ((void)0)
#endif
/* Only the synchronous classifier and the paid settlement callback
 * borrow the emergency control. Neither may retain it or end its ID.
 * Restore the outer borrow before FINISH, including on callback error. */
static WL_SESSION_THREAD_LOCAL const wl_session_source_k3_borrow_t *
    wl_session_source_k3_borrow;

const wl_session_source_k3_borrow_t *
wl_session_source_k3_exchange(const wl_session_source_k3_borrow_t *view)
{
    const wl_session_source_k3_borrow_t *previous = wl_session_source_k3_borrow;
    wl_session_source_k3_borrow = view;
    return previous;
}

void
wl_session_source_k3_progress(const wl_session_t *session)
{
    const wl_session_source_k3_borrow_t *b = wl_session_source_k3_borrow;
    if (b && b->session == session)
        wl_evaluation_control_held_progress(b->control, b->id);
}

static void
wl_session_source_ack_held(const wl_session_admission_t *admission)
{
    if (admission && admission->body_ack.id &&
        admission->body_ack_actor == &wl_session_thread_cookie)
        wl_evaluation_control_held_progress(admission->k3_failure_source,
            admission->body_ack.id);
}

void
wl_session_source_ack_progress(const wl_session_t *session)
{
    const wl_session_source_scope_t *scope = wl_session_source_scope;
    if (scope && scope->session == session && scope->observation_stop)
        wl_session_source_ack_held(scope->admission);
}

static int
wl_session_source_ack_poll(wl_session_admission_t *admission)
{
    if (!admission || !admission->body_ack.id) return 0;
    if (admission->body_ack_actor != &wl_session_thread_cookie) return EBUSY;
    int rc =
        wl_evaluation_control_private_source_sample(
        &admission->k3_failure_source,
        admission->body_ack.id);
    if (!rc) WL_SESSION_ACK_OBSERVED(1, admission->body_ack.id);
    return rc;
}

static int
wl_session_source_ack_begin(wl_session_admission_t *admission, int stopped)
{
    if (admission->body_ack.id) return wl_session_source_ack_poll(admission);
    if (!admission->body_ack_parked ||
        (stopped != WL_EVALUATION_CONTROL_CANCELLED &&
        stopped != WL_EVALUATION_CONTROL_WORK_LIMIT)) return EINVAL;
    admission->body_ack_actor = &wl_session_thread_cookie;
    admission->body_ack.stopped = stopped;
#ifdef WL_SESSION_TEST_HOOKS
    if (wl_evaluation_control_test_source_ack_refusals) {
        --wl_evaluation_control_test_source_ack_refusals;
        return EBUSY;
    }
#endif
    wl_evaluation_control_attempt_begin_result_t begun =
        wl_evaluation_control_private_source_begin_observed(
        admission->k3_failure_source,
        (const void *)&admission->k3_failure_source);
    if (begun.protocol || !begun.attempt_id)
        return begun.protocol ? begun.protocol : EINVAL;
    admission->body_ack.id = begun.attempt_id;
    return 0;
}

static uint64_t
wl_session_source_ack_take(wl_session_admission_t *admission)
{
    uint64_t id = admission->body_ack.id;
    if (!id || admission->body_ack_actor != &wl_session_thread_cookie) return 0;
    WL_SESSION_ACK_OBSERVED(2, id);
    admission->body_ack.id = 0;
    return id;
}

static void wl_session_source_failure_replace(wl_session_admission_t *,
    wl_evaluation_control_t *, uint64_t);

/* A terminal completion or exclusive CLOSE may release a zero-only
 * reservation without adopting it. The admission gate proves exclusivity. */
static void
wl_session_source_ack_complete(wl_session_admission_t *admission)
{
    wl_session_source_ack_held(admission);
    uint64_t id = admission->body_ack.id;
    wl_evaluation_control_t **owner = &admission->k3_failure_source;
    wl_evaluation_control_report_t report;
    if (id && (wl_evaluation_control_financier_finish_commit(*owner,
        (const void *)owner,
        id) ||
        wl_evaluation_control_financier_report_owned(*owner,
        (const void *)owner, id,
        &report) ||
        report.attempt_id != id || report.limit != 256 || report.consumed ||
        report.result)) wl_session_gate_fatal();
    if (id) WL_SESSION_ACK_OBSERVED(3, id);
    admission->body_ack_actor = NULL;
    admission->body_ack.id = 0;
    admission->body_ack.stopped = 0;
    admission->body_ack_parked = false;
    if (id == UINT64_MAX) wl_session_source_failure_replace(admission, NULL, 0);
}

enum {
    WL_SESSION_EXTREMA_MAIN = 1,
    WL_SESSION_EXTREMA_ENTRY = 2,
    WL_SESSION_EXTREMA_CONSTRUCTOR = 4
};

/* Access only during exclusive dispatch or idle admission under its
 * mutex. No Scope address or controller pointer survives a public return.
 * A nested call cannot select a different actor's terminal action. */
static void
wl_session_source_terminal_cut(const wl_session_t *session,
    const wl_session_admission_t *a)
{
    if (wl_session_completed_guard) wl_session_completed_guard_tick(session);
    if (a && a->terminal_sample &&
        a->terminal_actor == &wl_session_thread_cookie)
        a->terminal_sample(session, a->terminal_root, a->terminal_allocation,
            a->terminal_id);
}

void
wl_session_source_terminal_progress(const wl_session_t *session)
{
    if (session && session->source_ordinary_join_candidate)
        wl_session_source_terminal_cut(session, session->operation_admission);
}

void
wl_session_source_terminal_bind(const wl_session_t *session,
    const void *root, uint64_t allocation, uint64_t id,
    wl_session_source_terminal_sample_fn sample)
{
    wl_session_source_scope_t *scope = wl_session_source_scope;
    if (!session || !scope || scope->session != session || !scope->admission ||
        !session->source_ordinary_join_candidate ||
        scope->admission != session->operation_admission ||
        (!scope->metadata_step &&
        scope->lane != WL_EVALUATION_CONTROL_SOURCE_CLOSE) ||
        !allocation || !id || !root || !sample) return;
    wl_session_admission_t *a = scope->admission;
    a->terminal_root = (uintptr_t)root;
    a->terminal_actor = &wl_session_thread_cookie;
    a->terminal_allocation = allocation;
    a->terminal_id = id;
    a->terminal_sample = sample;
    wl_session_source_terminal_cut(session, a);
}

void
wl_session_source_terminal_end(const wl_session_t *session,
    const void *root, uint64_t allocation, uint64_t id)
{
    if (!session || !session->source_ordinary_join_candidate) return;
    wl_session_admission_t *a = session->operation_admission;
    if (!a || !a->terminal_sample || a->terminal_root != (uintptr_t)root ||
        a->terminal_allocation != allocation || a->terminal_id != id) return;
    a->terminal_sample = NULL;
    a->terminal_actor = NULL;
    a->terminal_root = 0;
    a->terminal_allocation = a->terminal_id = 0;
}

/* The synchronous Snapshot financier can be the only active generation
 * during ordinary JOIN admission, before the Original begins. Its binding
 * is lexical. The outer driver still owns stop disposition and rebegin. */
void
wl_session_source_join_snapshot_entry(const wl_session_t *session)
{
    const wl_session_source_scope_t *scope = wl_session_source_scope;
    if (!scope || !session || scope->session != session ||
        !scope->admission || scope->admission->join_original_id ||
        scope->admission->join_c1_id) return;
    const wl_session_source_snapshot_observation_t *b =
        scope->snapshot_observation;
    if (!b || !session->source_ordinary_join_candidate ||
        b->session != session ||
        scope->metadata_step ||
        b->scope != scope || b->identity != b ||
        b->thread_cookie != &wl_session_thread_cookie ||
        !b->control || !b->record || !b->record->active ||
        !b->record->attached || b->record->control != b->control)
        return;
    wl_evaluation_control_held_progress(b->control, b->record->id);
}

/* The owning public call or idle admission under its mutex reads this
 * binding. The active-generation check in Core also rejects a
 * completed attempt during the tail between FINISH and admission release. */
static void
wl_session_source_join_original_cut(const wl_session_t *session,
    const wl_session_admission_t *admission)
{
    if (admission &&
        admission->join_original_actor == &wl_session_thread_cookie)
        wl_evaluation_control_join_original_progress(
            session->evaluation_control,
            admission->join_original_id ? admission->join_original_id :
            admission->join_c1_id);
}

/* A checked CLOSE owns this separate OPERATION during preparation.
 * It cannot authorize the CLOSE actions or replace their own samples. */
void
wl_session_source_close_progress(const wl_session_t *session)
{
    wl_session_source_scope_t *scope = wl_session_source_scope;
    if (scope && scope->session == session && scope->close_observation)
        wl_evaluation_control_source_linked_progress(scope->close_observation);
}

int
wl_session_source_close_guard_end(const wl_session_t *session)
{
    wl_session_source_scope_t *scope = wl_session_source_scope;
    if (!scope || scope->session != session ||
        !scope->close_observation) return 0;
    wl_evaluation_control_source_context_t *guard = scope->close_observation;
    if (scope->close_parent) wl_session_gate_fatal();
    scope->close_observation = NULL;
    int rc = wl_evaluation_control_source_observation_continue(guard, true,
            NULL);
    if (guard->identity) wl_session_gate_fatal();
    return rc;
}

/* An admitted private STEP can retain its own linked OPERATION while
 * checking the terminal tuple. A checked CLOSE has a separate owner. */
void
wl_session_source_private_step_progress(const wl_session_t *session)
{
    const wl_session_source_scope_t *scope = wl_session_source_scope;
    if (scope && scope->session == session && scope->private_step &&
        scope->observation_open)
        wl_evaluation_control_source_linked_progress(&scope->bank_context);
}

/* Completed validation can run outside the READY callback. Observe only
* the current STEP's own linked OPERATION, never a different session. */
void
wl_session_source_validation_progress(const wl_session_t *session)
{
    const wl_session_source_scope_t *scope = wl_session_source_scope;
    if (scope && scope->session == session && scope->observation_open &&
        (scope->private_step || (scope->metadata_step &&
        session->source_c1_admission &&
        session->source_ordinary_join_candidate)))
        wl_evaluation_control_source_linked_progress(&scope->bank_context);
}

void
wl_session_source_join_original_progress(const void *root)
{
    const wl_session_source_scope_t *scope = wl_session_source_scope;
    if (!root || !scope || !scope->admission) return;
    if (scope->close_observation) {
        wl_evaluation_control_source_linked_progress(scope->close_observation);
        if (scope->close_parent)
            wl_evaluation_control_source_linked_progress(scope->close_parent);
    } else if (scope->private_step &&
        (scope->observation_open || scope->issued_bound))
        wl_evaluation_control_source_linked_progress(&scope->bank_context);
    if (scope->admission->terminal_root == (uintptr_t)root)
        wl_session_source_terminal_cut(scope->session, scope->admission);
    if (scope->admission->join_original_root == (uintptr_t)root)
        wl_session_source_join_original_cut(scope->session, scope->admission);
}

void
wl_session_source_join_original_bind(const wl_session_t *session,
    const void *root, uint64_t id)
{
    const wl_session_source_scope_t *scope = wl_session_source_scope;
    if (!root || !scope || scope->session != session || !scope->admission ||
        scope->admission != session->operation_admission ||
        !session->owns_evaluation_control ||
        !session->owns_operation_admission ||
        !session->source_ordinary_join_candidate ||
        scope->lane != WL_EVALUATION_CONTROL_SOURCE_OPERATION ||
        !id || id != wl_evaluation_control_active_attempt_id(
            session->evaluation_control)) return;
    scope->admission->join_original_actor = &wl_session_thread_cookie;
    scope->admission->join_original_root = (uintptr_t)root;
    if (session->source_c1_admission) scope->admission->join_c1_id = id;
    else scope->admission->join_original_id = id;
    wl_evaluation_control_join_original_progress(session->evaluation_control,
        id);
}

static void
wl_session_source_status_observe(const wl_session_t *session,
    wl_session_admission_t *admission)
{
    wl_session_source_join_original_cut(session, admission);
    wl_session_source_scope_t *scope = wl_session_source_scope;
    if (scope && scope->session == session && scope->reduce_host &&
        scope->reduce_host->recursive)
        wl_evaluation_control_extrema_bridge_cut(session->evaluation_control,
            scope->reduce_cleanup_id);
    /* Before opening a STEP scope the Original cut above is the only
     * possible observer when no status attempt was published. */
    if (!scope && (!admission->source_status_attempt ||
        wl_evaluation_control_extrema_retirement_status(admission,
        admission->source_status_attempt)))
        return;
    if (scope && scope->session == session && scope->retirement_lease &&
        scope->retirement_lease->retirement)
        wl_evaluation_control_extrema_bank_progress(scope->retirement_lease);
    if (scope && scope->body_return && scope->session == session &&
        scope->metadata_mode == WL_SESSION_SOURCE_METADATA_NONE &&
        scope->observation_state == WL_SESSION_READY_REFUSAL_NONE &&
        scope->observation_open)
        (void)wl_session_source_classifier_tick(session);
    if (scope && scope->session == session && scope->reduce_host &&
        scope->reduce_host->recursive)
        wl_evaluation_control_extrema_bridge_cut(session->evaluation_control,
            scope->reduce_cleanup_id);
    uint64_t id = admission->source_status_attempt;
    if (id && id == admission->extrema_retirement_id &&
        wl_evaluation_control_extrema_retirement_status(admission, id))
        return;
    if (id && wl_session_source_actor_current_equal(
            admission->source_status_actor)) {
        if (id == admission->extrema_retirement_id &&
            (admission->extrema_retirement_owners & WL_SESSION_EXTREMA_MAIN)) {
            wl_evaluation_control_extrema_retirement_progress(
                session->evaluation_control, id);
            return;
        }
        /* The charge kernel proves the exact saved active ID under its
        * mutex. The existing Native owner drains the sticky result. */
        (void)wl_evaluation_control_observe_attempt(
            session->evaluation_control, id);
    }
}

#ifdef WL_SESSION_TEST_HOOKS
void (*wl_session_test_source_status_transport)(const wl_session_t *, uint64_t,
    wl_session_source_status_cut_t);

static void
wl_session_source_status_transport(const wl_session_t *session,
    wl_session_admission_t *admission, wl_session_source_status_cut_t cut)
{
    if (wl_session_test_source_status_transport
        && admission->source_status_attempt
        && wl_session_source_actor_current_equal(
            admission->source_status_actor))
        wl_session_test_source_status_transport(session,
            admission->source_status_attempt, cut);
    wl_session_source_status_observe(session, admission);
}
#else
#define wl_session_source_status_transport(session, admission, cut) \
        wl_session_source_status_observe(session, admission)
#endif

void
wl_session_source_classifier_progress(const wl_session_t *session,
    wl_session_source_status_cut_t cut, bool paid_main)
{
    wl_session_source_k3_progress(session);
    wl_session_source_scope_t *scope = wl_session_source_scope;
    if (scope &&
        scope->session ==
        session) wl_session_source_reduce_cleanup_original(scope);
    if (scope && scope->session == session && scope->observation_open) {
        wl_session_source_retirement_step_cut(scope);
        switch (scope->observation_state) {
        case WL_SESSION_READY_DELIVERED:
            if (paid_main && scope->delivered_live_main)
                (void)wl_session_source_ready_cut(scope,
                    WL_EVALUATION_CONTROL_SOURCE_READY_SETUP);
            break;
        case WL_SESSION_READY_MAIN_REBEGIN:
            if (scope->main_result_consumed)
                (void)wl_session_source_unpaid_poll(scope, false,
                    WL_EVALUATION_CONTROL_SOURCE_UNPAID_MAIN_CLASSIFIER);
            break;
        default:
            break;
        }
        return;
    }
    wl_session_admission_t *admission =
        wl_session_source_status_capture_admission;
    if (admission && session->operation_admission == admission) {
        (void)cut;
        wl_session_source_status_transport(session, admission, cut);
    }
}

bool
wl_session_source_status_capture_matches(const wl_session_t *session,
    uint64_t id)
{
    const wl_session_admission_t *admission =
        wl_session_source_status_capture_admission;
    return admission && session->operation_admission == admission
           && id && admission->source_status_attempt == id;
}

void
wl_session_source_status_progress(const wl_session_t *session)
{
    wl_session_source_k3_progress(session);
    const wl_session_source_scope_t *scope = wl_session_source_scope;
    if (!scope && session && wl_session_source_status_capture_admission &&
        session->operation_admission ==
        wl_session_source_status_capture_admission){
        wl_session_source_status_observe(session,
            wl_session_source_status_capture_admission);
        return;
    }
    if (scope &&
        scope->session == session) wl_session_source_retirement_step_cut(scope);
    if (scope &&
        scope->session ==
        session) wl_session_source_reduce_cleanup_original(scope);
    if (scope && scope->body_return && !scope->metadata_step &&
        scope->session == session) {
        (void)wl_session_source_snapshot_body_progress(session);
        return;
    }
    if (scope && scope->session == session && scope->observation_stop &&
        scope->admission && scope->admission->body_ack.id)
        (void)wl_session_source_ack_poll(scope->admission);
    if (scope &&
        scope->session == session) wl_session_source_retirement_step_cut(scope);
    if (scope && scope->session == session && scope->admission
        && scope->metadata_step
        && scope->lane == WL_EVALUATION_CONTROL_SOURCE_OPERATION)
        wl_session_source_status_observe(session, scope->admission);
    else if (session && wl_session_source_status_capture_admission
        && session->operation_admission ==
        wl_session_source_status_capture_admission)
        wl_session_source_status_observe(session,
            wl_session_source_status_capture_admission);
}

static int
wl_session_source_status_capture_backend(wl_session_t *session,
    wl_session_admission_t *admission, bool dispatched,
    wl_backend_controlled_completion_t *completion)
{
    wl_session_admission_t *previous =
        wl_session_source_status_capture_admission;
    wl_session_source_status_capture_admission = admission;
    wl_session_source_status_observe(session, admission);
    int observed = session->backend->session_controlled_step_observe(session,
            WL_BACKEND_CONTROLLED_COMPLETION_STEP, dispatched, completion);
    wl_session_source_status_capture_admission = previous;
    wl_session_source_status_observe(session, admission);
    return observed;
}

#ifdef WL_SESSION_TEST_HOOKS
void (*wl_session_test_source_status_birth)(wl_session_t *, uint64_t);
#endif

static void
wl_session_source_cleanup_grant_cut(
    const wl_evaluation_control_extrema_grant_t *grant)
{
    if (grant)
        (void)wl_evaluation_control_extrema_grant_cut(grant->grant, grant->id);
}

static void
wl_session_source_status_begin_funded(wl_session_t *session, uint64_t id,
    const wl_evaluation_control_extrema_grant_t *grant)
{
    const wl_session_source_scope_t *scope = wl_session_source_scope;
    if (!scope || scope->session != session || !scope->admission
        || scope->admission != session->operation_admission
        || !session->owns_evaluation_control || !scope->metadata_step
        || scope->lane != WL_EVALUATION_CONTROL_SOURCE_OPERATION
        || scope->metadata_mode != WL_SESSION_SOURCE_METADATA_NONE
        || scope->observation_open || !id) return;
    wl_session_source_cleanup_grant_cut(grant);
    /* The observed child already proved the actual Session-owned Original
    * and published its canonical unary receipt. Latch against that saved
    * generation so normal Native cleanup owns any newly observed stop. */
#ifdef WL_SESSION_TEST_HOOKS
    if (wl_session_test_source_status_birth)
        wl_session_test_source_status_birth(session, id);
#endif
    int rc = wl_evaluation_control_charge_attempt(session->evaluation_control,
            id, 0);
    wl_session_source_cleanup_grant_cut(grant);
    if (rc != EINVAL) {
        scope->admission->source_status_actor =
            wl_session_source_actor_current();
        scope->admission->source_status_attempt = id;
    }
}

void
wl_session_source_status_begin(wl_session_t *session, uint64_t id)
{
    wl_session_source_status_begin_funded(session, id, NULL);
}

/* The registered writer spans backend returns. Its synchronous SNAPSHOT scope
 * remains live until the writer releases its gates or the payload unwinds. */
void
wl_session_source_extrema_status_begin(wl_session_t *session, uint64_t id)
{
    wl_session_source_scope_t *scope = wl_session_source_scope;
    if (scope && scope->session == session && scope->body_return &&
        !scope->metadata_step && scope->snapshot_observation &&
        id && id == scope->ordinary_snapshot_id) {
        scope->extrema_snapshot_writer = id;
        return;
    }
    wl_session_source_status_begin(session, id);
}

static void
wl_session_source_retirement_bank(wl_session_t *session,
    wl_session_admission_t *admission,
    wl_evaluation_control_extrema_bank_t *lease,
    const wl_evaluation_control_extrema_grant_t *grant)
{
    if (!lease || !admission->extrema_retirement_id ||
        session->source_c1_admission
        || !wl_session_source_actor_current_equal(
            admission->extrema_retirement_actor))
        return;
    bool retirement = (admission->extrema_retirement_owners &
        WL_SESSION_EXTREMA_MAIN) != 0;
    if (retirement && !grant)
        wl_evaluation_control_extrema_retirement_resume(admission->source_bank,
            session->evaluation_control, admission->extrema_retirement_id,
            admission->extrema_retirement_native,
            admission->extrema_retirement_native_id);
    wl_session_source_cleanup_grant_cut(grant);
    const wl_evaluation_control_source_status_attempt_t original = {
        session->evaluation_control, admission, admission->extrema_retirement_id
    };
    if (!retirement) {
        wl_session_source_cleanup_grant_cut(grant);
        wl_evaluation_control_extrema_grant_original_progress(grant,
            original.control, original.id);
    }
    if (grant) (void)wl_evaluation_control_extrema_grant_cut(grant->grant,
            grant->id);
    wl_evaluation_control_extrema_bank_begin(lease, admission->source_bank,
        &original,
        retirement, admission->extrema_retirement_native,
        admission->extrema_retirement_native_id);
    wl_session_source_cleanup_grant_cut(grant);
    if (lease->retirement) wl_evaluation_control_extrema_bank_progress(lease);
}

static void
wl_session_source_retirement_register(wl_session_t *session, uint64_t id,
    unsigned owner,
    const wl_evaluation_control_extrema_grant_t *grant)
{

    wl_session_source_scope_t *scope = wl_session_source_scope;
    if (scope && !scope->metadata_step && scope->session == session) {
        wl_evaluation_control_extrema_retirement_progress(
            session->evaluation_control, id);
        wl_session_source_extrema_status_begin(session, id);
        return;
    }
    if (scope && scope->metadata_step && scope->retirement_lease &&
        scope->session == session && scope->admission &&
        scope->admission->extrema_retirement_id == id &&
        scope->retirement_lease->bank){
        scope->admission->extrema_retirement_owners |= owner;
        wl_session_source_cleanup_grant_cut(grant);
        wl_evaluation_control_extrema_original_progress(
            session->evaluation_control, id);
        wl_session_source_cleanup_grant_cut(grant);
        return;
    }
    wl_session_source_cleanup_grant_cut(grant);
    if (!grant && owner == WL_SESSION_EXTREMA_MAIN)
        wl_evaluation_control_extrema_original_progress(
            session->evaluation_control, id);
    if (grant)
        wl_session_source_status_begin_funded(session, id, grant);
    else
        wl_session_source_extrema_status_begin(session, id);
    wl_session_source_cleanup_grant_cut(grant);
    if (!scope || !scope->metadata_step || !scope->retirement_lease ||
        scope->session != session || !session->owns_evaluation_control) return;
    wl_session_admission_t *admission = scope->admission;
    if (!admission || admission != session->operation_admission ||
        session->source_c1_admission ||
        !id ||
        wl_evaluation_control_active_attempt_id(session->evaluation_control) !=
        id)
        return;
    wl_session_source_cleanup_grant_cut(grant);
    if (owner == WL_SESSION_EXTREMA_MAIN)
        wl_evaluation_control_extrema_original_progress(
            session->evaluation_control, id);
    if (admission->extrema_retirement_id != id)
        admission->extrema_retirement_owners = 0;
    admission->extrema_retirement_owners |= owner;
    admission->extrema_retirement_id = id;
    admission->extrema_retirement_actor =
        wl_session_source_actor_current();
    wl_session_source_cleanup_grant_cut(grant);
    wl_session_source_retirement_bank(session, admission,
        scope->retirement_lease, grant);
}

static void
wl_session_source_retirement_unregister(wl_session_t *session, uint64_t id,
    unsigned owner)
{
    wl_session_source_scope_t *scope = wl_session_source_scope;
    if (scope && scope->session == session && scope->metadata_step &&
        scope->admission &&
        scope->admission->extrema_retirement_id == id &&
        scope->retirement_lease){
        scope->admission->extrema_retirement_owners &= ~owner;
        if (scope->admission->extrema_retirement_owners) return;
        wl_evaluation_control_extrema_bank_progress(scope->retirement_lease);
        wl_session_source_status_complete(session, id);
        scope->admission->extrema_retirement_id = 0;
        wl_evaluation_control_extrema_bank_end(scope->retirement_lease);
        return;
    }
    wl_session_source_status_complete(session, id);
}

void
wl_session_source_extrema_retirement_begin(wl_session_t *session, uint64_t id)
{
    wl_session_source_scope_t *scope = wl_session_source_scope;
    if (scope && scope->session == session && scope->retirement_lease &&
        scope->retirement_lease->retirement &&
        scope->retirement_lease->original.id == id){
        wl_evaluation_control_extrema_retirement_progress(
            session->evaluation_control, id);
        return;
    }
    if (scope && scope->session == session && scope->metadata_step)
        wl_evaluation_control_extrema_original_progress(
            session->evaluation_control, id);
    wl_session_source_retirement_register(session, id, WL_SESSION_EXTREMA_MAIN,
        NULL);
    wl_evaluation_control_extrema_retirement_progress(
        session->evaluation_control, id);
    if (scope && scope->session == session && !scope->metadata_step &&
        scope->extrema_snapshot_writer == id && scope->retirement_lease &&
        !scope->retirement_lease->bank) {
        const wl_evaluation_control_source_status_attempt_t original = {
            session->evaluation_control, scope->admission, id
        };
        wl_evaluation_control_extrema_install_progress(original.control,
            original.id);
        wl_evaluation_control_extrema_bank_begin(scope->retirement_lease,
            scope->admission->source_bank, &original, true, NULL, 0);
        scope->retirement_lease->financial =
            scope->snapshot_observation->control;
        scope->retirement_lease->financial_id =
            scope->snapshot_observation->record->id;
        wl_evaluation_control_extrema_bank_progress(scope->retirement_lease);
        wl_evaluation_control_extrema_install_progress(original.control,
            original.id);
    }
    if (scope && scope->session == session && scope->retirement_lease &&
        scope->retirement_lease->bank &&
        scope->retirement_lease->original.id == id)
        scope->retirement_lease->retirement = true;
    if (scope && scope->session == session)
        wl_evaluation_control_extrema_retirement_progress(
            session->evaluation_control, id);
}

void
wl_session_source_extrema_retirement_complete(wl_session_t *session,
    uint64_t id)
{
    wl_evaluation_control_extrema_retirement_progress(
        session->evaluation_control, id);
    wl_session_source_retirement_unregister(session, id,
        WL_SESSION_EXTREMA_MAIN);
    wl_session_source_scope_t *scope = wl_session_source_scope;
    wl_evaluation_control_extrema_retirement_progress(
        session->evaluation_control, id);
    if (scope && scope->session == session && !scope->metadata_step &&
        scope->retirement_lease && scope->retirement_lease->bank &&
        scope->retirement_lease->original.id == id){
        wl_evaluation_control_extrema_bank_end(scope->retirement_lease);
        wl_evaluation_control_extrema_retirement_progress(
            session->evaluation_control, id);
    }
    if (scope && scope->session == session && scope->retirement_lease &&
        scope->retirement_lease->bank &&
        scope->retirement_lease->original.id == id)
        scope->retirement_lease->retirement = false;
}

void
wl_session_source_extrema_retirement_handoff(wl_session_t *session,
    uint64_t original_id)
{
    wl_session_source_scope_t *scope = wl_session_source_scope;
    if (!scope || scope->session != session || !scope->retirement_lease)
        return;
    const wl_evaluation_control_extrema_bank_t *lease = scope->retirement_lease;
    if (!lease->retirement || lease->original.id != original_id) return;
    wl_evaluation_control_extrema_bank_progress(lease);
    if (!scope->metadata_step) return;
    scope->admission->extrema_retirement_native = lease->native;
    scope->admission->extrema_retirement_native_id = lease->native_id;
}

/* A writer or registered retirement in the synchronous public SNAPSHOT owns
 * this stable binding across backend EAGAIN. Intermediate selection can
 * sample its real generation without calling back or taking its mutex. The
 * outer driver settles the first stop when the selected operation returns. */
static void
wl_session_source_extrema_financial_cut(const wl_session_source_scope_t *scope)
{
    if (scope->retirement_lease && scope->retirement_lease->bank &&
        scope->retirement_lease->retirement) {
        wl_evaluation_control_extrema_bank_progress(scope->retirement_lease);
        return;
    }
    const wl_session_source_snapshot_observation_t *binding =
        scope->snapshot_observation;
    if (binding && binding->scope == scope && binding->identity == binding)
        wl_evaluation_control_extrema_financial_companion(binding->control,
            binding->record, scope->classifier_snapshot_id,
            scope->session->evaluation_control, scope->extrema_snapshot_writer);
}

/* The Native grant was authenticated by the registered frame owner. Keep
* its Original identity across host returns for this public admission. */
void
wl_session_source_reduce_cleanup_bound(wl_session_t *session, uint64_t id,
    bool constructor,
    const wl_evaluation_control_extrema_grant_t *grant)
{
    wl_session_source_scope_t *scope = wl_session_source_scope;
    wl_session_source_cleanup_grant_cut(grant);
    if (scope && scope->session == session && id &&
        session->evaluation_control &&
        wl_evaluation_control_active_attempt_id(session->evaluation_control) ==
        id){
        if (grant) (void)wl_evaluation_control_extrema_grant_cut(grant->grant,
                grant->id);
        scope->reduce_cleanup_id = id;
        if (scope->metadata_step)
            wl_session_source_retirement_register(session, id, constructor ?
                WL_SESSION_EXTREMA_CONSTRUCTOR : WL_SESSION_EXTREMA_ENTRY,
                grant);
    }
}
void
wl_session_source_reduce_cleanup_done(wl_session_t *session, uint64_t id,
    bool constructor)
{
    wl_session_source_scope_t *scope = wl_session_source_scope;
    if (scope && scope->session == session && scope->metadata_step)
        wl_session_source_retirement_unregister(session, id, constructor ?
            WL_SESSION_EXTREMA_CONSTRUCTOR : WL_SESSION_EXTREMA_ENTRY);
}

/* A host can lend its real Source or Native generation only for the
 * synchronous interval during which it owns that allocation and ID. */
bool
wl_session_source_reduce_cleanup_loan(wl_evaluation_control_extrema_grant_t *g,
    wl_session_t *session, wl_evaluation_control_t *subject,
    const void *owner, uint64_t id)
{
    wl_session_source_scope_t *scope = wl_session_source_scope;
    if (!scope || scope->session != session || !scope->reduce_cleanup_id ||
        subject == session->evaluation_control) return false;
#ifdef WL_OBSERVATION_METER
    if (scope->reduce_host && scope->reduce_host->recursive)
        wl_evaluation_control_extrema_bridge_cut(session->evaluation_control,
            scope->reduce_cleanup_id);
#endif
    wl_session_source_reduce_cleanup_original(scope);
    if (!wl_evaluation_control_extrema_grant_begin(g, subject, owner, id,
        session->evaluation_control, scope->reduce_cleanup_id)) return false;
    wl_session_source_reduce_cleanup_original(scope);
    /* Another private payer may turn over on the host route. Enroll only
     * this sealed subject; the lexical SNAPSHOT has its own binding. */
    const wl_session_source_snapshot_observation_t *binding =
        scope->snapshot_observation;
    if (!scope->metadata_step && binding && binding->scope == scope &&
        binding->identity == binding && binding->record)
        wl_evaluation_control_extrema_grant_follow(g, &binding->control);
    else wl_evaluation_control_extrema_grant_follow(g, NULL);
    wl_session_source_reduce_cleanup_original(scope);
    g->original = session->evaluation_control;
    g->original_id = scope->reduce_cleanup_id;
    (void)wl_evaluation_control_extrema_grant_cut(subject, id);
#ifdef WL_OBSERVATION_METER
    if (scope->reduce_host && scope->reduce_host->recursive)
        wl_evaluation_control_extrema_bridge_cut(session->evaluation_control,
            scope->reduce_cleanup_id);
#endif
    return true;
}

static void
wl_session_source_reduce_cleanup_original(
    const wl_session_source_scope_t *scope)
{
    if (!scope || !scope->reduce_cleanup_id) return;
#ifndef WL_OBSERVATION_METER
    /* Without the meter the bridge verdicts are discarded and the companion
     * is empty, so only the unbound Original progress remains. */
    if (!scope->snapshot_observation)
        wl_evaluation_control_extrema_original_progress(
            scope->session->evaluation_control, scope->reduce_cleanup_id);
#else
    /* Only SNAPSHOT bind publishes this pointer, after it proves the record.
     * Unbind removes it before clearing the record. The companion checks the
     * current owner and saved generation on each use. */
    bool lexical = scope->reduce_host && scope->reduce_host->recursive &&
        scope->reduce_host->record;
    if (lexical) wl_evaluation_control_extrema_bridge_cut(
            scope->session->evaluation_control, scope->reduce_cleanup_id);
    const wl_session_source_snapshot_observation_t *binding =
        scope->snapshot_observation;
    if (binding) {
        wl_evaluation_control_extrema_bound_companion(binding->control,
            scope->classifier_snapshot_id,
            scope->session->evaluation_control, scope->reduce_cleanup_id);
    } else wl_evaluation_control_extrema_original_progress(
            scope->session->evaluation_control,
            scope->reduce_cleanup_id);
    if (lexical) wl_evaluation_control_extrema_bridge_cut(
            scope->session->evaluation_control, scope->reduce_cleanup_id);
#endif
}

/* Between framed actions the session still owns its public attempt and any
 * lexical SNAPSHOT financier. No private frame grant is live at this cut. */
void
wl_session_source_reduce_parent_progress(const wl_session_t *session)
{
    const wl_session_source_scope_t *scope = wl_session_source_scope;
    if (scope &&
        scope->session ==
        session) wl_session_source_reduce_cleanup_original(scope);
}

static bool
wl_session_source_reduce_parent(const wl_session_source_scope_t *scope,
    wl_evaluation_control_extrema_parent_t *parent)
{
    if (!scope || !scope->reduce_cleanup_id) return false;
#ifdef WL_OBSERVATION_METER
    if (scope->reduce_host && scope->reduce_host->recursive)
        wl_evaluation_control_extrema_bridge_cut(
            scope->session->evaluation_control, scope->reduce_cleanup_id);
#endif
    parent->original = scope->session->evaluation_control;
    parent->original_id = scope->reduce_cleanup_id;
    parent->financial = NULL;
    parent->financial_id = 0;
    const wl_session_source_snapshot_observation_t *binding =
        scope->snapshot_observation;
    if (binding) {
        parent->financial = binding->control;
        parent->financial_id = scope->classifier_snapshot_id;
    }
    return true;
}

int
wl_session_source_reduce_finish_grant(const wl_session_t *session,
    wl_evaluation_control_t *grant, const void *owner, uint64_t id,
    const wl_session_source_finance_t *late, bool held_grant)
{
    const wl_session_source_scope_t *scope = wl_session_source_scope;
    wl_evaluation_control_extrema_parent_t parent;
    if (scope &&
        scope->session ==
        session) wl_session_source_reduce_cleanup_original(scope);
    if (scope && scope->session == session &&
        wl_session_source_reduce_parent(scope, &parent)){
        wl_session_source_reduce_cleanup_original(scope);
        return wl_evaluation_control_finish_observe_parent(grant, owner, id,
                   &parent);
    }
    if (held_grant) {
        /* Keep the final Native read outside the private FINISH interval. */
        wl_evaluation_control_held_progress(grant, id);
        wl_session_source_late_sample(late);
    }
    int result = wl_evaluation_control_finish(grant, owner, 0, 0);
    if (late) wl_session_source_late_sample(late);
    return result;
}

void
wl_session_source_reduce_frame_progress(const wl_session_t *session)
{
    wl_session_source_scope_t *scope = wl_session_source_scope;
    if (!scope || scope->session != session) return;
    /* Cleanup can revisit bootstrap under a checked CLOSE. */
    if (scope->close_observation)
        wl_evaluation_control_source_linked_progress(scope->close_observation);
    else if (scope->private_step) {
        if (scope->observation_open)
            wl_evaluation_control_source_linked_progress(&scope->bank_context);
        if (scope->admission->terminal_sample)
            wl_session_source_terminal_cut(session, scope->admission);
    } else if (scope->snapshot_observation && scope->admission &&
        !scope->admission->join_original_id)
        wl_session_source_join_snapshot_entry(session);
    wl_session_source_join_original_cut(session, scope->admission);
#ifndef WL_OBSERVATION_METER
    /* Without the meter the bridge verdicts and host records are discarded,
     * and a bound cleanup does nothing. The retirement bank, the verdicts
     * that end this progress and each unbound Original progress remain. */
    const wl_evaluation_control_extrema_bank_t *lease =
        scope->retirement_lease;
    if (lease && lease->retirement)
        wl_evaluation_control_extrema_bank_progress(lease);
    if (!scope->reduce_cleanup_id || scope->snapshot_observation) return;
    const wl_session_source_reduce_host_t *host = scope->reduce_host;
    if (host && host->native) {
        if (host->recursive &&
            (!lease || (!lease->retirement && !lease->bank)) &&
            wl_evaluation_control_extrema_recursive_host_progress(host->native,
            host->native_id))
            return;
        if (wl_evaluation_control_extrema_grant_cut(host->native,
            host->native_id)) return;
    }
    wl_evaluation_control_extrema_original_progress(
        session->evaluation_control, scope->reduce_cleanup_id);
    if (host && host->record && host->record->active)
        wl_evaluation_control_extrema_original_progress(
            session->evaluation_control, scope->reduce_cleanup_id);
#else
    const wl_session_source_reduce_host_t *host = scope->reduce_host;
    if (host && host->recursive && host->native &&
        (!scope->retirement_lease || (!scope->retirement_lease->retirement &&
        !scope->retirement_lease->bank)) &&
        wl_evaluation_control_extrema_recursive_host_progress(host->native,
        host->native_id))
        return;
    if (scope->reduce_host && scope->reduce_host->recursive)
        wl_evaluation_control_extrema_bridge_cut(session->evaluation_control,
            scope->reduce_cleanup_id);
    if (scope->retirement_lease && scope->retirement_lease->retirement)
        wl_evaluation_control_extrema_bank_progress(scope->retirement_lease);
    if (!scope->reduce_cleanup_id) return;
    const wl_session_source_finance_t *source = host ? host->record : NULL;
    if (host && host->native) {
        if (wl_evaluation_control_extrema_grant_cut(host->native,
            host->native_id)){
            if (source && source->active) {
                wl_evaluation_control_extrema_host_record(source->control,
                    source, source->id);
                (void)wl_evaluation_control_extrema_grant_cut(host->native,
                    host->native_id);
            }
            return;
        }
        /* A nested grant can temporarily occupy the thread's current slot. */
        wl_evaluation_control_extrema_host_record(host->native,
            host->native_owner,
            host->native_id);
    }
    wl_session_source_reduce_cleanup_original(scope);
    if (source && source->active) {
        wl_evaluation_control_extrema_host_record(source->control, source,
            source->id);
        wl_session_source_reduce_cleanup_original(scope);
    }
#endif
}

bool
wl_session_source_reduce_host_begin(wl_session_source_reduce_host_t *host,
    const wl_session_t *session, const wl_session_source_finance_t *source,
    uint64_t recursive_id)
{
    wl_session_source_scope_t *scope = wl_session_source_scope;
    if (!scope || scope->session != session ||
        !session->source_reduce_candidate) return false;
    /* A recursive head can publish a private intermediate on its first
     * successful execution, before it has ever owned a cleanup receipt. */
    host->recursive = recursive_id &&
        wl_evaluation_control_extrema_enter_source(
        session->evaluation_control, recursive_id,
        source ? source->control : NULL,
        source, source ? source->id : 0);
    if (host->recursive) scope->reduce_cleanup_id = recursive_id;
    if (host->recursive && source) {
        /* The incoming record may already pay this call before the private
         * Native exists. Observe its exact owner and saved generation first. */
        const wl_session_source_snapshot_observation_t *binding =
            scope->snapshot_observation;
        if (!scope->metadata_step && binding && binding->scope == scope &&
            binding->identity == binding && binding->record) {
            host->bridge.financial = &binding->control;
            wl_evaluation_control_extrema_host_record(binding->control,
                binding->record, binding->record->id);
            host->bridge.financial_id = &binding->record->id;
        } else {
            host->bridge.financial = NULL;
            host->bridge.financial_id = NULL;
        }
        host->bridge.original = session->evaluation_control;
        host->bridge.original_id = recursive_id;
        host->bridge.source = &source->control;
        host->bridge.id = &source->id;
        host->bridge.owner = source;
        host->bridge.native = NULL;
        (void)wl_evaluation_control_extrema_enter_source(
            session->evaluation_control, recursive_id,
            source->control, source, source->id);
    }
    host->previous_bridge = wl_evaluation_control_extrema_bridge_exchange(
        host->recursive && source ? &host->bridge : NULL);
    if (host->recursive && source)
        (void)wl_evaluation_control_extrema_bridge_cut(
            session->evaluation_control, recursive_id);
    host->previous = scope->reduce_host;
    host->record = source;
    host->native = NULL;
    host->native_owner = NULL;
    host->native_id = 0;
    scope->reduce_host = host;
    wl_session_source_reduce_cleanup_original(scope);
    return true;
}

void
wl_session_source_reduce_host_end(wl_session_source_reduce_host_t *host,
    bool active)
{
    if (!active) return;
    wl_session_source_scope_t *scope = wl_session_source_scope;
    if (!scope || scope->reduce_host != host) abort();
    wl_session_source_reduce_cleanup_original(scope);
    (void)wl_evaluation_control_extrema_bridge_exchange(host->previous_bridge);
    scope->reduce_host = host->previous;
}

static void
wl_session_source_finance_progress(const wl_session_source_scope_t *scope,
    const wl_session_source_reduce_host_t *host)
{
    if (host && host->native &&
        wl_evaluation_control_extrema_grant_cut(host->native,
        host->native_id)) return;
    wl_session_source_reduce_cleanup_original(scope);
}

int
wl_session_source_finance_poll_host(const wl_session_source_finance_t *source,
    bool poll)
{
    if (!source) return 0;
    wl_session_source_scope_t *scope = wl_session_source_scope;
    if (scope && scope->reduce_cleanup_id && source->active && source->id) {
        const wl_session_source_reduce_host_t *host = scope->reduce_host;
#ifdef WL_OBSERVATION_METER
        if (host && host->record == source && host->recursive &&
            !(host->native &&
            wl_evaluation_control_extrema_recursive_host_progress(host->native,
            host->native_id)))
            wl_evaluation_control_extrema_bridge_cut(
                scope->session->evaluation_control, scope->reduce_cleanup_id);
#endif
        if (host && host->record == source && host->native) {
            if (!poll) {
                wl_session_source_finance_progress(scope, host);
                return 0;
            }
            int rc;
            if (wl_evaluation_control_extrema_try_peer_charge(source->control,
                source->id,
                0, host->native, host->native_id, &rc)) return rc;
        }
        if ((host && host->record == source) ||
            (scope->reduce_finance_address == (uintptr_t)source &&
            scope->reduce_finance_identity ==
            wl_evaluation_control_identity(source->control))){
            wl_session_source_reduce_cleanup_original(scope);
            wl_evaluation_control_extrema_parent_t parent;
            if (poll && wl_session_source_reduce_parent(scope, &parent))
                return wl_evaluation_control_extrema_parent_charge(
                    source->control, source->id, 0, &parent);
        }
    }
    return poll ? wl_evaluation_control_observe_attempt(source->control,
               source->id) : 0;
}

static void
wl_session_source_retirement_lease_cut(
    const wl_evaluation_control_extrema_bank_t *lease)
{
    if (lease && lease->bank)
        wl_evaluation_control_extrema_bank_progress(lease);
}

static void
wl_session_source_retirement_step_cut(const wl_session_source_scope_t *scope)
{
    if (scope->snapshot_observation)
        wl_session_source_join_snapshot_entry(scope->session);
    wl_session_source_join_original_cut(scope->session, scope->admission);
    if (scope->observation_open && (scope->private_step ||
        (scope->metadata_step && scope->session->source_c1_admission &&
        scope->session->source_ordinary_join_candidate)))
        wl_evaluation_control_source_linked_progress(&scope->bank_context);
    if (scope->admission && scope->admission->terminal_sample)
        wl_session_source_terminal_cut(scope->session, scope->admission);
    wl_session_source_retirement_lease_cut(scope->retirement_lease);
}

void
wl_session_source_extrema_return(const wl_session_t *session)
{
    wl_session_source_scope_t *scope = wl_session_source_scope;
    if (scope && scope->session == session && scope->retirement_lease &&
        scope->retirement_lease->retirement){
        wl_evaluation_control_extrema_bank_progress(scope->retirement_lease);
        return;
    }
    if (scope && scope->session == session && scope->reduce_cleanup_id)
        wl_session_source_reduce_cleanup_original(scope);
    if (scope && scope->session == session && scope->extrema_snapshot_writer) {
        wl_session_source_extrema_financial_cut(scope);
        (void)wl_evaluation_control_observe_attempt(session->evaluation_control,
            scope->extrema_snapshot_writer);
        wl_session_source_extrema_financial_cut(scope);
    } else if (scope && scope->session == session && scope->metadata_step)
        wl_session_source_retirement_step_cut(scope);
}

bool
wl_session_source_status_pending(const wl_session_t *session, uint64_t id)
{
    const wl_session_source_scope_t *scope = wl_session_source_scope;
    return id && scope && scope->session == session && scope->admission
           && scope->metadata_step
           && scope->lane == WL_EVALUATION_CONTROL_SOURCE_OPERATION
           && scope->admission->source_status_attempt == id
           && wl_session_source_actor_current_equal(
        scope->admission->source_status_actor);
}

void
wl_session_source_status_complete(const wl_session_t *session, uint64_t id)
{
    wl_session_source_scope_t *scope = wl_session_source_scope;
    if (!scope || scope->session != session || !scope->admission || !id)
        return;
    if (scope->extrema_snapshot_writer == id)
        scope->extrema_snapshot_writer = 0;
    if (!scope->metadata_step || scope->lane !=
        WL_EVALUATION_CONTROL_SOURCE_OPERATION) return;
    wl_session_admission_t *admission = scope->admission;
    if (admission->source_status_attempt == id &&
        admission->extrema_retirement_id == id &&
        wl_evaluation_control_extrema_retirement_status(admission, id)) {
        admission->source_status_attempt = 0;
        return;
    }
    if (admission->source_status_attempt != id
        || !wl_session_source_actor_current_equal(
            admission->source_status_actor))
        return;
    wl_session_source_status_observe(session, admission);
    admission->source_status_attempt = 0;
}

/* A moved generic observation is still owned by this admitted public call.
 * Complete the canonical stop even between admission and Native dispatch.
 * The physical owner gets the next call and its retained reply exactly once. */
static int
wl_session_source_body_resume_checkpoint(wl_session_source_scope_t *scope)
{
    wl_session_source_retirement_step_cut(scope);
    int rc =
        wl_evaluation_control_source_observation_tick(&scope->bank_context);
    wl_session_source_retirement_step_cut(scope);
    if (!rc) return 0;
    if (scope->bank_context.identity) wl_session_gate_fatal();
    if (scope->body_ack) scope->admission->body_ack_parked = true;
    int protocol = scope->admission->body_ack_parked ?
        wl_session_source_ack_begin(scope->admission, rc) : 0;
    scope->observation_open = false;
    scope->body_return = false;
    scope->body_ack = false;
    scope->observation_stop = rc;
    return protocol;
}

int
wl_session_source_ready_backend_progress(wl_session_t *session,
    wl_evaluation_control_source_ready_cut_t cut)
{
    wl_session_source_scope_t *scope = wl_session_source_scope;
    if (scope && scope->session == session && scope->metadata_step) {
        wl_session_source_retirement_step_cut(scope);
        if (scope->observation_open) {
            if (scope->observation_recipe) {
                if (session->source_c1_admission) return 0;
                if (!wl_session_source_ready_cut(scope, cut)) return 0;
                scope->observation_state =
                    (cut == WL_EVALUATION_CONTROL_SOURCE_READY_PROGRESS ||
                    cut == WL_EVALUATION_CONTROL_SOURCE_READY_FINANCIER_ENTRY) ?
                    WL_SESSION_READY_REFUSAL_TAKE :
                    WL_SESSION_READY_REFUSAL_BEFORE_BACKEND_WORK;
                return ECANCELED;
            }
            /* A returned parent holds a generic OPERATION generation. Its first
             * backend checkpoint precedes any change in semantic ownership. */
            if (scope->body_return &&
                (cut == WL_EVALUATION_CONTROL_SOURCE_READY_BACKEND_ENTRY ||
                (!session->source_c1_admission &&
                scope->metadata_mode == WL_SESSION_SOURCE_METADATA_NONE &&
                scope->observation_state == WL_SESSION_READY_REFUSAL_NONE))) {
#ifdef WL_SESSION_TEST_HOOKS
                if (cut == WL_EVALUATION_CONTROL_SOURCE_READY_BACKEND_ENTRY &&
                    !scope->ordinary_return) {
                    if (wl_session_test_body_return_observed)
                        wl_session_test_body_return_observed(session, true, 8);
                }
#endif
                int protocol = wl_session_source_body_resume_checkpoint(scope);
                if (protocol &&
                    cut == WL_EVALUATION_CONTROL_SOURCE_READY_BACKEND_ENTRY)
                    scope->observation_state =
                        WL_SESSION_READY_ACK_BEGIN_REFUSED;
                return protocol;
            }
            if (session->source_c1_admission) return 0;
            if (scope->observation_state == WL_SESSION_READY_ORIGINAL_ENTRY
                || scope->observation_state == WL_SESSION_READY_MAIN_REBEGIN
                || scope->observation_state ==
                WL_SESSION_READY_COMPLETED_REBEGIN)
                return wl_session_source_unpaid_poll(scope, false,
                           WL_EVALUATION_CONTROL_SOURCE_UNPAID_PROGRESS);
            if (scope->observation_state == WL_SESSION_READY_COMPLETED_ACK) {
                int stopped = wl_session_source_unpaid_progress(scope);
                return stopped && !scope->completed_ack_committed ? EAGAIN : 0;
            }
        } else if (!session->source_c1_admission && scope->admission) {
            if (scope->observation_stop && scope->admission->body_ack.id)
                (void)wl_session_source_ack_poll(scope->admission);
            else wl_session_source_status_observe(session, scope->admission);
        }
    }
    return 0;
}

int
wl_session_source_ready_progress(wl_session_t *session)
{
    return wl_session_source_ready_backend_progress(session,
               WL_EVALUATION_CONTROL_SOURCE_READY_PROGRESS);
}

int
wl_session_source_ready_validate(const wl_session_t *session,
    wl_evaluation_control_source_ready_validate_fn validate, void *data)
{
    wl_session_source_scope_t *scope = wl_session_source_scope;
    if (!scope || scope->session != session || !scope->metadata_step
        || !scope->observation_open)
        return validate(NULL, data);
    if (session->source_c1_admission) {
        /* C1 validates without lending the caller's BANK. Keep the
         * admitted generation observable before entering the callback. */
        if (session->source_ordinary_join_candidate)
            wl_evaluation_control_source_linked_progress(&scope->bank_context);
        return validate(NULL, data);
    }
    wl_session_source_retirement_step_cut(scope);
    if (!scope->observation_recipe
        && scope->observation_state != WL_SESSION_READY_COMPLETED_ACK
        && scope->observation_state != WL_SESSION_READY_MAIN_REBEGIN
        && scope->observation_state != WL_SESSION_READY_COMPLETED_REBEGIN)
        return validate(NULL, data);
    int stopped = 0;
    int rc = wl_evaluation_control_source_observation_ready_validate(
        &scope->bank_context, validate, data, &stopped);
    if (!stopped) return rc;
    scope->observation_open = false;
    scope->observation_stop = stopped;
    if (scope->observation_state == WL_SESSION_READY_DELIVERED
        || (scope->observation_state == WL_SESSION_READY_COMPLETED_ACK
        && scope->completed_ack_committed))
        return rc ? rc : validate(NULL, data);
    if (scope->observation_state == WL_SESSION_READY_COMPLETED_ACK)
        return rc ? rc : EAGAIN;
    if (scope->observation_state == WL_SESSION_READY_MAIN_REBEGIN
        || scope->observation_state == WL_SESSION_READY_COMPLETED_REBEGIN) {
        scope->observation_state = WL_SESSION_READY_REFUSAL_BEFORE_BACKEND_WORK;
        if (!rc) rc = validate(NULL, data);
        /* A BANK refusal leaves the operation pending. Keep a known
         * protocol failure ahead of the retry result. */
        return rc ? rc : EAGAIN;
    }
    scope->observation_state = WL_SESSION_READY_REFUSAL_TAKE;
    return rc ? rc : ECANCELED;
}

int
wl_session_source_ready_unstarted(wl_session_t *session, int result)
{
    wl_session_source_scope_t *scope = wl_session_source_scope;
    if (result == ECANCELED && scope && scope->session == session
        && scope->observation_stop
        && scope->observation_state == WL_SESSION_READY_REFUSAL_TAKE)
        scope->observation_state =
            WL_SESSION_READY_REFUSAL_BEFORE_BACKEND_WORK;
    return result;
}

bool
wl_session_source_ready_after_delivery(const wl_session_t *session,
    wl_evaluation_control_source_ready_cut_t cut)
{
    if (wl_session_completed_guard &&
        wl_session_completed_postcall == session){
        wl_session_completed_guard_tick(session);
        return false;
    }
    wl_session_source_scope_t *scope = wl_session_source_scope;
    if (!scope || scope->session != session) return false;
    wl_session_source_retirement_step_cut(scope);
    if (scope->observation_state == WL_SESSION_READY_DELIVERED) {
        if (scope->observation_open) (void)wl_session_source_ready_cut(scope,
                cut);
        return true;
    }
    if (scope->observation_state == WL_SESSION_READY_COMPLETED_ACK) {
        if (scope->observation_open) (void)wl_session_source_unpaid_progress(
                scope);
        return true;
    }
    return false;
}

static int
wl_session_source_unpaid_poll(wl_session_source_scope_t *scope,
    bool finish, wl_evaluation_control_source_unpaid_cut_t cut)
{
    wl_session_source_retirement_step_cut(scope);
    int rc = wl_evaluation_control_source_observation_unpaid(
        &scope->bank_context, finish, cut);
    wl_session_source_retirement_step_cut(scope);
    if (rc > 0) wl_session_gate_fatal();
    if (!scope->bank_context.identity) scope->observation_open = false;
    if (rc) {
        scope->observation_stop = rc;
        scope->observation_state = WL_SESSION_READY_REFUSAL_BEFORE_BACKEND_WORK;
        return ECANCELED;
    }
    if (finish) scope->observation_state = WL_SESSION_READY_REFUSAL_NONE;
    return 0;
}

int
wl_session_source_original_entry(wl_session_t *session, const void *root,
    bool finish)
{
    wl_session_source_scope_t *scope = wl_session_source_scope;
    if (scope && scope->session == session && scope->reduce_host &&
        scope->reduce_host->recursive)
        wl_evaluation_control_extrema_bridge_cut(session->evaluation_control,
            scope->reduce_cleanup_id);
    if (scope && scope->session == session)
        wl_session_source_retirement_step_cut(scope);
    if (scope && scope->session == session && scope->reduce_cleanup_id)
        wl_session_source_reduce_cleanup_original(scope);
    if (scope && scope->session == session && scope->extrema_snapshot_writer)
        wl_session_source_extrema_financial_cut(scope);
    if (!scope || scope->session != session
        || (scope->observation_state != WL_SESSION_READY_ORIGINAL_ENTRY
        && (finish ||
        (scope->observation_state != WL_SESSION_READY_MAIN_REBEGIN
        && scope->observation_state != WL_SESSION_READY_COMPLETED_REBEGIN
        && scope->observation_state != WL_SESSION_READY_COMPLETED_ACK)))) {
        if (scope && scope->session == session && scope->admission) {
            wl_session_source_k3_progress(session);
            wl_session_source_retirement_step_cut(scope);
            if (scope->metadata_step) {
                if (!scope->observation_open)
                    wl_session_source_status_observe(session, scope->admission);
            } else if (scope->extrema_snapshot_writer)
                wl_session_source_extrema_financial_cut(scope);
        }
        if (scope && scope->session == session && scope->reduce_host &&
            scope->reduce_host->recursive)
            wl_evaluation_control_extrema_bridge_cut(
                session->evaluation_control, scope->reduce_cleanup_id);
        if (scope &&
            scope->session ==
            session) wl_session_source_retirement_step_cut(scope);
        if (scope &&
            scope->session ==
            session) wl_session_source_reduce_cleanup_original(scope);
        return 0;
    }
    if (!root || scope->metadata_bind_root != root) {
        (void)wl_session_source_observation_end(scope);
        return EINVAL;
    }
    return wl_session_source_unpaid_poll(scope, finish,
               WL_EVALUATION_CONTROL_SOURCE_UNPAID_PROGRESS);
}

wl_evaluation_control_attempt_begin_result_t
wl_session_source_original_entry_begin(wl_session_t *session, const void *root,
    wl_evaluation_control_t *control, const void *owner, bool *selected)
{
    wl_session_source_scope_t *scope = wl_session_source_scope;
    *selected = scope && scope->session == session
        && scope->observation_state == WL_SESSION_READY_ORIGINAL_ENTRY;
    if (!*selected) return wl_evaluation_control_begin_attempt(control, owner);
    if (!scope->observation_open || !root || scope->metadata_bind_root != root
        || control != session->evaluation_control
        || owner != session->operation_admission)
        return (wl_evaluation_control_attempt_begin_result_t){EINVAL, 0};
    int stopped;
    wl_evaluation_control_attempt_begin_result_t begin =
        wl_evaluation_control_begin_attempt_from_unpaid(control, owner,
            &scope->bank_context, &stopped);
    if (stopped > 0 || scope->bank_context.identity) wl_session_gate_fatal();
    scope->observation_open = false;
    scope->observation_state = WL_SESSION_READY_REFUSAL_NONE;
    if (stopped) {
        scope->observation_stop = stopped;
        scope->observation_state = WL_SESSION_READY_REFUSAL_BEFORE_BACKEND_WORK;
        return (wl_evaluation_control_attempt_begin_result_t){ECANCELED, 0};
    }
    if (!begin.protocol) {
        scope->original_entry_id = begin.attempt_id;
        scope->observation_state = WL_SESSION_READY_ORIGINAL_ACTIVE;
#ifdef WL_SESSION_TEST_HOOKS
        if (wl_evaluation_control_test_original_entry_cancel_at ==
            WL_EVALUATION_CONTROL_ORIGINAL_ENTRY_RETURN) {
            wl_evaluation_control_test_original_entry_cancel_at = 0;
            wl_evaluation_control_request_cancel(control);
        }
#endif
        (void)wl_evaluation_control_charge_attempt(control, begin.attempt_id,
            0);
    }
    return begin;
}

/* Operational zeroes never bypass the existing first positive work result. */
void
wl_session_source_original_entry_observe(const wl_session_t *session,
    const void *root, wl_evaluation_control_original_entry_cut_t cut)
{
    const wl_session_source_scope_t *scope = wl_session_source_scope;
    if (!scope || scope->session != session) return;
    if (scope->metadata_step)
        wl_session_source_retirement_step_cut(scope);
    if (scope->reduce_cleanup_id)
        wl_session_source_reduce_cleanup_original(scope);
    if (scope->extrema_snapshot_writer)
        wl_session_source_extrema_financial_cut(scope);
    if (scope->observation_state != WL_SESSION_READY_ORIGINAL_ACTIVE
        || scope->metadata_bind_root != root) return;
#ifdef WL_SESSION_TEST_HOOKS
    if (wl_evaluation_control_test_original_entry_cancel_at == (unsigned)cut) {
        wl_evaluation_control_test_original_entry_cancel_at = 0;
        wl_evaluation_control_request_cancel(session->evaluation_control);
    }
#else
    (void)cut;
#endif
    (void)wl_evaluation_control_charge_attempt(session->evaluation_control,
        scope->original_entry_id, 0);
}

/* Columnar calls only after applying the selected live SCALAR REPORT. */
void
wl_session_source_main_rebegin_arm(wl_session_t *session, const void *root)
{
    wl_session_source_scope_t *scope = wl_session_source_scope;
    if (scope && scope->session == session
        && scope->observation_state == WL_SESSION_READY_DELIVERED
        && scope->observation_open && scope->delivered_live_main
        && !scope->delivered_issue_phase && scope->observation_recipe
        && scope->observation_recipe->root == root)
        scope->delivered_main_rebegin = true;
}

void
wl_session_source_main_rebegin_before_release(wl_session_t *session)
{
    wl_session_source_scope_t *scope = wl_session_source_scope;
    if (scope && scope->session == session && scope->observation_open
        && scope->observation_state == WL_SESSION_READY_MAIN_REBEGIN)
        wl_session_source_main_unpaid_progress(scope);
}

void
wl_session_source_main_rebegin_consumed(wl_session_t *session,
    const void *root)
{
    wl_session_source_scope_t *scope = wl_session_source_scope;
    if (!scope || scope->session != session
        || scope->observation_state != WL_SESSION_READY_MAIN_REBEGIN
        || scope->metadata_bind_root != root) return;
    /* The saved MAIN return has been consumed. Keep this same unpaid
     * generation for the call that can enter Native. */
    scope->main_result_consumed = true;
    wl_session_source_main_unpaid_progress(scope);
}

int
wl_session_source_main_rebegin(wl_session_t *session, const void *root,
    bool finish, bool *selected)
{
    wl_session_source_scope_t *scope = wl_session_source_scope;
    *selected = scope && scope->session == session
        && scope->observation_state == WL_SESSION_READY_MAIN_REBEGIN;
    if (!*selected) return 0;
    if (!root || scope->metadata_bind_root != root) {
        (void)wl_session_source_observation_end(scope);
        return EINVAL;
    }
    return wl_session_source_unpaid_poll(scope, finish,
               WL_EVALUATION_CONTROL_SOURCE_UNPAID_PROGRESS) ? EAGAIN : 0;
}

wl_evaluation_control_attempt_begin_result_t
wl_session_source_rebegin_native(wl_session_t *session, const void *root,
    wl_evaluation_control_t *control, uint64_t allocation_identity,
    uint64_t completed_id, uint64_t positive_limit, bool completed_owner,
    bool retirement)
{
    wl_session_source_scope_t *scope = wl_session_source_scope;
    if (!scope || scope->session != session || !scope->observation_open
        || scope->observation_state != (completed_owner ?
        WL_SESSION_READY_COMPLETED_REBEGIN : WL_SESSION_READY_MAIN_REBEGIN)
        || !root || scope->metadata_bind_root != root)
        return (wl_evaluation_control_attempt_begin_result_t){EINVAL, 0};
    if (retirement) wl_session_source_retirement_step_cut(scope);
    int stopped;
    wl_evaluation_control_attempt_begin_result_t next =
        wl_evaluation_control_private_financier_rebegin_from_unpaid(control,
            root, allocation_identity, completed_id, positive_limit,
            &scope->bank_context, &stopped, retirement);
    if (stopped > 0 || scope->bank_context.identity) wl_session_gate_fatal();
    scope->observation_open = false;
    if (stopped) {
        scope->observation_stop = stopped;
        scope->observation_state = WL_SESSION_READY_REFUSAL_BEFORE_BACKEND_WORK;
        return (wl_evaluation_control_attempt_begin_result_t){
                   completed_owner ? ECANCELED : EAGAIN, 0
        };
    }
    scope->observation_state = WL_SESSION_READY_REFUSAL_NONE;
    return next;
}

void
wl_session_source_completed_rebegin_arm(wl_session_t *session, const void *root)
{
    wl_session_source_scope_t *scope = wl_session_source_scope;
    if (scope && scope->session == session
        && scope->observation_state == WL_SESSION_READY_DELIVERED
        && scope->observation_open && !scope->delivered_live_main
        && !scope->delivered_issue_phase && scope->observation_recipe
        && scope->observation_recipe->root == root)
        scope->delivered_completed_rebegin = true;
}

int
wl_session_source_completed_entry(wl_session_t *session, const void *root)
{
    wl_session_source_scope_t *scope = wl_session_source_scope;
    if (!scope || scope->session != session
        || (scope->observation_state != WL_SESSION_READY_COMPLETED_REBEGIN
        && scope->observation_state !=
        WL_SESSION_READY_COMPLETED_ACK)) return 0;
    if (!root || scope->metadata_bind_root != root) return EINVAL;
    if (!scope->observation_open) return EAGAIN;
    int rc = wl_session_source_unpaid_progress(scope);
    if (rc) {
        scope->observation_state = WL_SESSION_READY_REFUSAL_BEFORE_BACKEND_WORK;
        return ECANCELED;
    }
    return 0;
}

void
wl_session_source_step_observe_entry(const wl_session_t *session)
{
    if (!session) return;
    if (wl_session_snapshot_entry) wl_session_snapshot_entry_tick(session);
    wl_session_source_k3_progress(session);
    if (session->source_c1_admission && session->source_ordinary_join_candidate
        && session->operation_admission)
        wl_evaluation_control_source_lexical_progress(
            session->operation_admission->source_bank);
    wl_session_source_scope_t *scope = wl_session_source_scope;
    if (!scope || scope->session != session || !scope->observation_open) {
        wl_session_admission_t *admission =
            wl_session_source_status_capture_admission;
        if (admission && session->operation_admission == admission)
            wl_session_source_status_observe(session, admission);
        return;
    }
    wl_session_source_retirement_step_cut(scope);
    switch (scope->observation_state) {
    case WL_SESSION_READY_COMPLETED_ACK:
        (void)wl_session_source_unpaid_progress(scope);
        break;
    case WL_SESSION_READY_DELIVERED:
        (void)wl_session_source_ready_cut(scope,
            WL_EVALUATION_CONTROL_SOURCE_READY_SETUP);
        break;
    case WL_SESSION_READY_MAIN_REBEGIN:
        if (scope->main_result_consumed)
            wl_session_source_main_unpaid_progress(scope);
        break;
    default:
        break;
    }
}

bool
wl_session_source_completed_ack_active(const wl_session_t *session)
{
    const wl_session_source_scope_t *scope = wl_session_source_scope;
    return scope && scope->session == session
           && scope->observation_state == WL_SESSION_READY_COMPLETED_ACK;
}

int
wl_session_source_completed_ack_prepare(wl_session_t *session, const void *root)
{
    wl_session_source_scope_t *scope = wl_session_source_scope;
    if (!scope || scope->session != session
        || scope->observation_state != WL_SESSION_READY_COMPLETED_ACK)
        return EINVAL;
    if (!root || scope->metadata_bind_root != root) return EINVAL;
    if (!scope->observation_open) return EAGAIN;
    int rc = wl_evaluation_control_source_observation_unpaid(
        &scope->bank_context, false,
        WL_EVALUATION_CONTROL_SOURCE_UNPAID_ACK_PREPARE);
    if (!scope->bank_context.identity) {
        scope->observation_open = false;
        scope->observation_stop = rc;
    }
    return rc ? EAGAIN : 0;
}

typedef struct {
    wl_session_source_scope_t *scope;
    wl_evaluation_control_source_ready_validate_fn validate;
    void (*commit)(void *);
    void *data;
    bool committed;
} wl_session_source_completed_ack_receipt_t;

static int
wl_session_source_completed_ack_prove(void *opaque)
{
    wl_session_source_completed_ack_receipt_t *receipt = opaque;
    return receipt->validate(&receipt->scope->bank_context, receipt->data);
}

static bool
wl_session_source_completed_ack_deliver(void *opaque)
{
    wl_session_source_completed_ack_receipt_t *receipt = opaque;
    receipt->commit(receipt->data);
    receipt->committed = true;
    receipt->scope->completed_ack_committed = true;
    return true;
}

int
wl_session_source_completed_ack_run(wl_session_t *session,
    wl_evaluation_control_source_ready_validate_fn validate,
    void (*commit)(void *), void *data)
{
    wl_session_source_scope_t *scope = wl_session_source_scope;
    if (!scope || scope->session != session || !scope->observation_open
        || scope->observation_state != WL_SESSION_READY_COMPLETED_ACK)
        return EINVAL;
    wl_session_source_completed_ack_receipt_t receipt = {
        scope, validate, commit, data, false
    };
    int rc = wl_evaluation_control_source_observation_unpaid_commit(
        &scope->bank_context, wl_session_source_completed_ack_prove,
        wl_session_source_completed_ack_deliver, &receipt);
    if (!scope->bank_context.identity) {
        scope->observation_open = false;
        scope->observation_stop = rc;
    }
    if (receipt.committed) return 0;
    return rc > 0 ? rc : EAGAIN;
}

bool
wl_session_source_completed_rebegin_active(const wl_session_t *session)
{
    const wl_session_source_scope_t *scope = wl_session_source_scope;
    return scope && scope->session == session
           && scope->observation_state == WL_SESSION_READY_COMPLETED_REBEGIN;
}

int
wl_session_source_terminal_handoff(wl_session_t *session)
{
    wl_session_source_scope_t *scope = wl_session_source_scope;
    if (scope && scope->session == session && scope->private_step &&
        scope->observation_open && !session->source_c1_admission &&
        scope->admission->completed_owner.selected &&
        scope->observation_state == WL_SESSION_READY_REFUSAL_NONE)
        return wl_session_source_observation_end(scope);
    return 0;
}

wl_session_source_step_checkpoint_result_t
wl_session_source_completed_rebegin_checkpoint(wl_session_t *session,
    const void *root, bool finish)
{
    wl_session_source_scope_t *scope = wl_session_source_scope;
    if (!scope || scope->session != session
        || scope->observation_state != WL_SESSION_READY_COMPLETED_REBEGIN)
        return (wl_session_source_step_checkpoint_result_t){false, 0};
    if (!root || scope->metadata_bind_root != root) {
        (void)wl_session_source_observation_end(scope);
        return (wl_session_source_step_checkpoint_result_t){true, EINVAL};
    }
    int result = wl_session_source_unpaid_poll(scope, finish,
            WL_EVALUATION_CONTROL_SOURCE_UNPAID_PROGRESS);
    return (wl_session_source_step_checkpoint_result_t){true, result};
}

int
wl_session_source_completed_rebegin_pin(const wl_session_t *session,
    const void *root, uint64_t ticket, uint64_t operation_identity,
    uint64_t completed_attempt)
{
    wl_session_source_scope_t *scope = wl_session_source_scope;
    if (!scope || scope->session != session
        || (scope->observation_state != WL_SESSION_READY_COMPLETED_REBEGIN
        && scope->observation_state != WL_SESSION_READY_COMPLETED_ACK))
        return 0;
    const wl_backend_controlled_completion_t *pin =
        &scope->admission->completed_owner;
    return root && scope->metadata_bind_root == root && pin->selected
           && pin->state == WL_CONTROLLED_STEP_PENDING
           && pin->ticket == ticket &&
           pin->operation_identity == operation_identity
           && pin->completed_attempt_id == completed_attempt ? 0 : EINVAL;
}

bool
wl_session_source_step_metadata_can_defer(const wl_session_t *session)
{
    const wl_session_source_scope_t *scope = wl_session_source_scope;
    return scope && scope->session == session && scope->metadata_step
           && scope->admission == session->operation_admission
           && scope->lane == WL_EVALUATION_CONTROL_SOURCE_OPERATION
           && scope->metadata_mode == WL_SESSION_SOURCE_METADATA_NONE
           && session->backend
           && session->backend->session_controlled_financial_offer;
}

/* Selection happens before the actual BANK issuer. No stack payload or
* Native owner is copied into the transient public operation result. */
int
wl_session_source_step_metadata_select(wl_session_t *session,
    const wl_session_source_metadata_request_t *request)
{
    wl_session_source_scope_t *scope = wl_session_source_scope;
    if (!scope || !scope->metadata_step) return 0;
    if (!session || scope->session != session
        || scope->admission != session->operation_admission
        || scope->lane != WL_EVALUATION_CONTROL_SOURCE_OPERATION
        || !session->owns_operation_admission || !session->evaluation_control
        || !request || !request->result || !request->owner || !request->action
        || !request->payload || !request->busy || !*request->busy
        || !request->phase || *request->phase != request->before_phase
        || (!request->operation_id && request->kind !=
        WL_SESSION_SOURCE_METADATA_FINANCIER_COMPLETED
        && request->kind != WL_SESSION_SOURCE_METADATA_FINANCIER_BEGIN_FAILURE
        && request->kind != WL_SESSION_SOURCE_METADATA_FINANCIER_SNAPSHOT_PRIOR)
        || !request->operation_identity
        || !request->before_phase
        || (request->kind != WL_SESSION_SOURCE_METADATA_FINANCIER
        && request->kind != WL_SESSION_SOURCE_METADATA_CONSTRUCTION
        && request->kind != WL_SESSION_SOURCE_METADATA_FINANCIER_COMPLETED
        && request->kind != WL_SESSION_SOURCE_METADATA_FINANCIER_BEGIN_FAILURE
        && request->kind !=
        WL_SESSION_SOURCE_METADATA_FINANCIER_SNAPSHOT_PRIOR))
        return -EINVAL;
    wl_session_source_metadata_result_t *result = request->result;
    if (scope->metadata_mode != WL_SESSION_SOURCE_METADATA_NONE
        || result->scheduled || result->ready
        || result->identity) return -EBUSY;
    result->owner = request->owner; result->session = session;
    result->admission = scope->admission;
    result->thread_cookie = &wl_session_thread_cookie;
    result->operation_id = request->operation_id;
    result->operation_identity = request->operation_identity;
    result->before_phase = request->before_phase; result->kind = request->kind;
    result->outcome.action_result = 0; result->outcome.action_called = false;
    result->financial_result = 0; result->ready = false;
    result->identity = result; result->scheduled = true;
    scope->metadata = *request;
    scope->metadata_mode = WL_SESSION_SOURCE_METADATA_REQUEST;
    return 1;
}

int
wl_session_source_step_metadata_take(wl_session_t *session,
    wl_session_source_metadata_result_t *result, const void *owner,
    uint64_t operation_id, uint64_t operation_identity,
    wl_session_source_metadata_kind_t kind,
    wl_evaluation_control_source_phase_result_t *out, unsigned *before_phase)
{
    if (!result || !out || !before_phase) return -EINVAL;
    if (!result->identity && !result->scheduled && !result->ready) return 0;
    wl_session_source_scope_t *scope = wl_session_source_scope;
    if (!scope || !session || scope->session != session
        || scope->admission != session->operation_admission
        || result->identity != result || result->session != session
        || result->admission != scope->admission || result->owner != owner
        || result->operation_id != operation_id
        || result->operation_identity != operation_identity ||
        result->kind != kind
        || result->thread_cookie != &wl_session_thread_cookie) return -EINVAL;
    if (result->scheduled || !result->ready) return -EBUSY;
    *out = (wl_evaluation_control_source_phase_result_t){
        result->financial_result, result->outcome.action_result,
        result->outcome.action_called
    };
    *before_phase = result->before_phase;
    result->ready = false; result->identity = NULL;
    return 1;
}

/* The caller already owns the canonical financial descriptor. The short
 * selector checks its actual stable role slot before transporting one pointer;
 * the live semantic tuple is resolved only after Core's real initial zero. */
int
wl_session_source_step_metadata_select_recipe(wl_session_t *session,
    const wl_session_source_metadata_recipe_t *recipe)
{
    wl_session_source_scope_t *scope = wl_session_source_scope;
    if (!scope || !scope->metadata_step) return 0;
    /* metadata_step is created only by the admitted OP wrapper. Its scope
     * admission/lane and issued immutable recipe cannot change before execute.
     * The provider proves exact slot addresses before any result dereference. */
    if (scope->session != session || !recipe || recipe->identity != recipe
        || recipe->session != session || !recipe->root || !recipe->resolve)
        return -EINVAL;
    if (scope->metadata_mode != WL_SESSION_SOURCE_METADATA_NONE) return -EBUSY;
    int rc = recipe->resolve(recipe, WL_SESSION_SOURCE_METADATA_SELECT, NULL);
    if (rc) return -rc;
    wl_session_source_metadata_result_t *result = recipe->result;
    if (result->scheduled || result->ready) return -EBUSY;
    result->before_phase = *recipe->phase;
    result->thread_cookie = &wl_session_thread_cookie;
    result->scheduled = true;
    scope->metadata_recipe = recipe;
    scope->metadata_mode = WL_SESSION_SOURCE_METADATA_RECIPE;
    return 1;
}

typedef struct {
    wl_session_source_metadata_preparation_t prepared;
    wl_evaluation_control_source_phase_result_t *out;
    unsigned *before_phase;
} wl_session_source_ready_receipt_t;

static int
wl_session_source_step_metadata_ready_proof(void *opaque)
{
    wl_session_source_ready_receipt_t *take = opaque;
    wl_session_source_metadata_preparation_t *prepared = &take->prepared;
    const wl_session_source_metadata_recipe_t *recipe =
        prepared->presentation_recipe;
    prepared->continue_after_ack = false;
    prepared->live_main_after_ack = false;
    prepared->completed_ack_after_ack = false;
    prepared->next_issued_phase = 0;
    int rc = recipe->resolve(recipe, WL_SESSION_SOURCE_METADATA_TAKE_OBSERVED,
            prepared);
    if (!rc && !prepared->ack_presentation) wl_session_gate_fatal();
    return rc;
}

static void
wl_session_source_step_metadata_deliver(
    wl_session_source_metadata_result_t *result,
    wl_evaluation_control_source_phase_result_t *out, unsigned *before_phase)
{
    *out = (wl_evaluation_control_source_phase_result_t){
        result->financial_result, result->outcome.action_result,
        result->outcome.action_called
    };
    *before_phase = result->before_phase;
    result->ready = false;
    result->semantic_valid = false;
}

static bool
wl_session_source_step_metadata_ready_deliver(void *opaque)
{
    wl_session_source_ready_receipt_t *take = opaque;
    wl_session_source_metadata_preparation_t *prepared = &take->prepared;
    const wl_session_source_metadata_recipe_t *recipe =
        prepared->presentation_recipe;
    wl_session_source_step_metadata_deliver(recipe->result, take->out,
        take->before_phase);
    if (wl_session_source_scope &&
        wl_session_source_scope->observation_recipe == recipe)
        wl_session_source_retirement_step_cut(wl_session_source_scope);
    prepared->ack_presentation(recipe, prepared->presentation_mask);
    return prepared->continue_after_ack;
}

int
wl_session_source_ready_proof_cut(
    const wl_session_source_metadata_recipe_t *recipe)
{
    wl_session_source_scope_t *scope = wl_session_source_scope;
    if (!scope || !scope->metadata_step || !scope->observation_open
        || scope->session->source_c1_admission ||
        scope->observation_recipe != recipe) return EINVAL;
    return wl_evaluation_control_source_observation_ready_proof_cut(
        &scope->bank_context);
}

int
wl_session_source_step_metadata_take_recipe(wl_session_t *session,
    const wl_session_source_metadata_recipe_t *recipe,
    wl_evaluation_control_source_phase_result_t *out, unsigned *before_phase)
{
    wl_session_source_scope_t *scope = wl_session_source_scope;
    bool observed_take = session && scope && scope->session == session
        && scope->metadata_step && scope->observation_open
        && !session->source_c1_admission && scope->observation_recipe == recipe;
    if (observed_take && wl_session_source_ready_cut(scope,
        WL_EVALUATION_CONTROL_SOURCE_READY_SETUP)) {
        scope->observation_state = WL_SESSION_READY_REFUSAL_TAKE;
        return -ECANCELED;
    }
    if (!recipe || recipe->identity != recipe || !recipe->result
        || recipe->result->recipe != recipe || !out || !before_phase)
        return -EINVAL;
    wl_session_source_metadata_result_t *result = recipe->result;
    if (!result->scheduled && !result->ready) return 0;
    if (observed_take && wl_session_source_ready_cut(scope,
        WL_EVALUATION_CONTROL_SOURCE_READY_SETUP)) {
        scope->observation_state = WL_SESSION_READY_REFUSAL_TAKE;
        return -ECANCELED;
    }
    if (!scope || !session || scope->session != session
        || scope->admission != session->operation_admission
        || recipe->session != session || !recipe->root || !recipe->resolve
        || result->thread_cookie != &wl_session_thread_cookie) return -EINVAL;
    if (result->scheduled || !result->ready) return -EBUSY;
    if (observed_take) {
        int stopped = wl_session_source_ready_cut(scope,
                WL_EVALUATION_CONTROL_SOURCE_READY_BEFORE_TAKE);
        if (stopped) {
            scope->observation_state = WL_SESSION_READY_REFUSAL_TAKE;
            return -ECANCELED;
        }
    }
    if (observed_take) {
        wl_session_source_ready_receipt_t take;
        wl_session_source_retirement_step_cut(scope);
        take.prepared.presentation_recipe = recipe;
        take.prepared.ack_presentation = NULL;
        take.out = out;
        take.before_phase = before_phase;
        int rc = wl_evaluation_control_source_observation_ready_prove(
            &scope->bank_context,
            wl_session_source_step_metadata_ready_proof,
            wl_session_source_step_metadata_ready_deliver, &take);
        wl_session_source_retirement_step_cut(scope);
        if (scope->bank_context.identity) {
            if (rc ||
                !take.prepared.continue_after_ack) wl_session_gate_fatal();
            scope->delivered_issue_phase = take.prepared.next_issued_phase;
            scope->delivered_live_main = take.prepared.live_main_after_ack;
            scope->delivered_main_rebegin = false;
            scope->delivered_completed_rebegin = false;
            scope->delivered_completed_ack =
                take.prepared.completed_ack_after_ack;
            scope->observation_state = WL_SESSION_READY_DELIVERED;
            (void)wl_session_source_ready_cut(scope,
                WL_EVALUATION_CONTROL_SOURCE_READY_AFTER_TAKE);
            return 1;
        }
        scope->observation_open = false;
        if (rc < 0) {
            scope->observation_stop = rc;
            scope->observation_state = WL_SESSION_READY_REFUSAL_TAKE;
            return -ECANCELED;
        }
        return rc ? -rc : 1;
    }
    int rc = recipe->resolve(recipe, result->semantic_valid ?
            WL_SESSION_SOURCE_METADATA_TAKE :
            WL_SESSION_SOURCE_METADATA_SELECT, NULL);
    if (rc) return -rc;
    wl_session_source_private_step_progress(session);
    if (!result->semantic_valid && (!recipe->phase
        || *recipe->phase != result->before_phase
        || result->outcome.action_called || !result->financial_result))
        return -EINVAL;
    wl_session_source_step_metadata_deliver(result, out, before_phase);
    if (session->backend->session_controlled_financial_head_complete
        && recipe->resolve(recipe,
        WL_SESSION_SOURCE_METADATA_PRESENTATION_TAKEN, NULL))
        wl_session_gate_fatal();
    return 1;
}

/* Adapter passes only the immutable recipe to its sealed role resolver. */
static int
wl_session_source_metadata_prepare(const void *opaque, unsigned group,
    wl_evaluation_control_source_metadata_preparation_t *prepared)
{
    const wl_session_source_metadata_recipe_t *recipe = opaque;
    return recipe->resolve(recipe, group,
               (wl_session_source_metadata_preparation_t *)prepared);
}

/* The low policy belongs to the declared canonical producer, not to an
 * arbitrary resolver that merely supplies the same accounting enum. */
static const wl_evaluation_control_source_phase_policy_t
    wl_session_source_metadata_role_policy = {10, 13, 6};

static const wl_evaluation_control_source_phase_policy_t *
wl_session_source_metadata_policy(const wl_session_t *session,
    const wl_session_source_metadata_recipe_t *recipe)
{
    static const wl_evaluation_control_source_phase_policy_t legacy = {
        208, 224, 80
    };
    return recipe->accounting_class ==
           WL_SESSION_SOURCE_METADATA_ACCOUNTING_COLUMNAR_ROLE
           && session->backend->session_source_metadata_canonical_resolver
           && recipe->resolve ==
           session->backend->session_source_metadata_canonical_resolver ?
           &wl_session_source_metadata_role_policy : &legacy;
}

static wl_session_source_metadata_role_result_t
wl_session_source_metadata_role_owned_mode(wl_session_t *session,
    const wl_session_source_metadata_recipe_t *recipe, bool retirement)
{
    wl_session_source_metadata_role_result_t out = {{EINVAL, 0, false}, 0};
    wl_session_source_scope_t *scope = wl_session_source_scope;
    if (!scope || !session || scope->session != session
        || scope->admission != session->operation_admission
        || !session->owns_operation_admission || !session->evaluation_control
        || (scope->lane != WL_EVALUATION_CONTROL_SOURCE_OPERATION
        && scope->lane != WL_EVALUATION_CONTROL_SOURCE_CLOSE)) return out;
    if (retirement) wl_session_source_retirement_step_cut(scope);
    wl_evaluation_control_extrema_bank_t *lease =
        retirement ? scope->retirement_lease : NULL;
    bool close = scope->lane == WL_EVALUATION_CONTROL_SOURCE_CLOSE;
    wl_evaluation_control_source_context_t context;
    int ending = wl_session_source_observation_end(scope);
    if (ending) {
        out.phase.financial_result = ending; return out;
    }
    uint64_t original_id = retirement ? scope->extrema_snapshot_writer : 0;
    if (lease &&
        lease->retirement) wl_evaluation_control_extrema_bank_progress(lease);
    else if (original_id) wl_evaluation_control_extrema_retirement_progress(
            session->evaluation_control, original_id);
    int entered = close ?
        wl_evaluation_control_source_metadata_enter_close_owned(
        scope->admission->source_bank, &context) : original_id ?
        wl_evaluation_control_source_metadata_enter_observed(
        scope->admission->source_bank,
        &context, session->evaluation_control, original_id) :
        wl_evaluation_control_source_metadata_enter_issued(
        scope->admission->source_bank, &context);
    if (entered) {
        out.phase.financial_result = entered < 0 ? -entered :
            WL_EVALUATION_CONTROL_CANCELLED;
        return out;
    }
    /* Keep the CLOSE link strictly lexical, including failed SELECT. */
    if (close && session->source_ordinary_join_candidate) {
        if (scope->close_parent) wl_session_gate_fatal();
        scope->close_parent = scope->close_observation;
        scope->close_observation = &context;
    }
    /* All full slot/actor/class proof follows this invocation's real first0.
     * A failed proof still owns, and must settle, this automatic context. */
    wl_session_source_metadata_preparation_t prepared;
    prepared.source = (wl_evaluation_control_source_metadata_preparation_t){0};
    if (lease &&
        lease->retirement) wl_evaluation_control_extrema_bank_progress(lease);
    bool valid = recipe && recipe->identity == recipe
        && recipe->session == session && recipe->root
        && recipe->accounting_class ==
        WL_SESSION_SOURCE_METADATA_ACCOUNTING_COLUMNAR_ROLE
        && session->backend->session_source_metadata_canonical_resolver
        && recipe->resolve ==
        session->backend->session_source_metadata_canonical_resolver;
    if (retirement) wl_session_source_retirement_step_cut(scope);
    int protocol = valid ? recipe->resolve(recipe,
            WL_SESSION_SOURCE_METADATA_SELECT, NULL) : EINVAL;
    if (lease &&
        lease->retirement) wl_evaluation_control_extrema_bank_progress(lease);
    if (!protocol && (recipe->result->scheduled || recipe->result->ready))
        protocol = EBUSY;
    if (!protocol) recipe->result->before_phase = *recipe->phase;
    const wl_evaluation_control_source_phase_policy_t *policy =
        protocol ? NULL :
        &wl_session_source_metadata_role_policy;
    /* This synchronous context belongs only to the proved MAIN recipe.
     * The observer can sample its SNAPSHOT without locking during BANK. */
    bool bind = retirement && !close && !protocol &&
        recipe->role == WL_SESSION_SOURCE_METADATA_MAIN;
    if (bind) {
        scope->extrema_observer.issued_context = &context;
        if (lease &&
            lease->retirement) wl_evaluation_control_extrema_bank_progress(
                lease);
        else wl_evaluation_control_extrema_retirement_progress(
                session->evaluation_control, scope->extrema_snapshot_writer);
    }
    out.phase.financial_result = close ?
        wl_evaluation_control_source_metadata_continue_close_owned(&context,
            policy, wl_session_source_metadata_prepare, recipe,
            &prepared.source) :
        wl_evaluation_control_source_metadata_continue_issued(&context,
            policy, wl_session_source_metadata_prepare, recipe,
            &prepared.source);
    if (close) {
        scope->close_observation = scope->close_parent;
        scope->close_parent = NULL;
    }
    if (bind) {
        wl_evaluation_control_extrema_bank_progress(scope->retirement_lease);
        scope->extrema_observer.issued_context = NULL;
    }
    if (!prepared.source.entry.settled || context.identity)
        wl_session_gate_fatal();
    out.preparation_protocol = protocol ? protocol :
        prepared.source.preparation_protocol;
    out.phase.action_result = prepared.source.outcome.action_result;
    out.phase.action_called = prepared.source.outcome.action_called;
    return out;
}

static WL_SESSION_THREAD_LOCAL const wl_session_source_metadata_recipe_t *
    wl_session_extrema_issued_recipe;

bool
wl_session_source_extrema_retirement_recipe(
    const wl_session_source_metadata_recipe_t *r)
{
    return r && r == wl_session_extrema_issued_recipe;
}

wl_session_source_metadata_role_result_t
wl_session_source_extrema_retirement_role_owned(wl_session_t *session,
    const wl_session_source_metadata_recipe_t *recipe)
{
    return wl_session_source_metadata_role_owned_mode(session, recipe, true);
}

wl_session_source_metadata_role_result_t
wl_session_source_metadata_role_owned(wl_session_t *session,
    const wl_session_source_metadata_recipe_t *recipe)
{
    return wl_session_source_metadata_role_owned_mode(session, recipe, false);
}

wl_evaluation_control_source_phase_result_t
wl_session_source_metadata_immediate_recipe(wl_session_t *session,
    const wl_session_source_metadata_recipe_t *recipe)
{
    wl_evaluation_control_source_phase_result_t out = {EINVAL, 0, false};
    wl_session_source_scope_t *scope = wl_session_source_scope;
    if (!scope || !session || scope->session != session
        || scope->admission != session->operation_admission
        || !session->owns_operation_admission || !session->evaluation_control
        || (scope->lane != WL_EVALUATION_CONTROL_SOURCE_OPERATION
        && scope->lane != WL_EVALUATION_CONTROL_SOURCE_CLOSE)
        || !recipe || recipe->identity != recipe || recipe->session != session
        || !recipe->root || !recipe->resolve) return out;
    int rc = recipe->resolve(recipe, WL_SESSION_SOURCE_METADATA_SELECT, NULL);
    if (rc) {
        out.financial_result = rc; return out;
    }
    wl_session_source_metadata_result_t *result = recipe->result;
    if (result->scheduled || result->ready) return out;
    result->before_phase = *recipe->phase;
    wl_session_source_metadata_preparation_t prepared;
    prepared.source = (wl_evaluation_control_source_metadata_preparation_t){0};
    const wl_evaluation_control_source_phase_policy_t *policy =
        wl_session_source_metadata_policy(session, recipe);
    int ending = wl_session_source_observation_end(scope);
    if (ending) {
        out.financial_result = ending; return out;
    }
    out.financial_result =
        wl_evaluation_control_source_bank_run_metadata_recipe(
        scope->admission->source_bank, scope->lane,
        policy, wl_session_source_metadata_prepare, recipe, &prepared.source);
    result->preparation_protocol = prepared.source.preparation_protocol;
    out.action_result = prepared.source.outcome.action_result;
    out.action_called = prepared.source.outcome.action_called;
    return out;
}

void
wl_session_source_metadata_bind_checkpoint(wl_session_t *session,
    const void *root, bool dispatch)
{
    wl_session_source_scope_t *scope = wl_session_source_scope;
    if (!scope || scope->session != session
        || scope->metadata_mode != WL_SESSION_SOURCE_METADATA_ISSUED_BIND
        || !scope->issued_bound || scope->metadata_bind_root != root) return;
    int rc =
        dispatch ? wl_evaluation_control_source_metadata_observe_bind_dispatch(
        &scope->bank_context) :
        wl_evaluation_control_source_metadata_observe_issued(
        &scope->bank_context);
    if (rc) wl_session_gate_fatal();
}

void
wl_session_source_metadata_bind_completion_checkpoint(wl_session_t *session,
    const void *root)
{
    wl_session_source_scope_t *scope = wl_session_source_scope;
    if (!scope || scope->session != session
        || scope->metadata_mode != WL_SESSION_SOURCE_METADATA_ISSUED_BIND
        || !scope->issued_bound || scope->metadata_bind_root != root) return;
    wl_session_admission_t *admission = scope->admission;
    if (admission->parked_kind == WL_SESSION_SOURCE_PARKED_ORIGINAL_ENTRY
        && admission->parked_subject == root
        && wl_evaluation_control_source_metadata_observe_parked_bind(
            admission->source_bank, &admission->parked_ready) > 0)
        wl_session_gate_fatal();
}

static int wl_session_admission_lock(wl_session_admission_t *);
static void wl_session_checked_unlock(wl_session_admission_t *);

int
wl_session_source_metadata_bind_issued(wl_session_t *session, void *root,
    wl_evaluation_control_source_metadata_bind_prepare_fn prepare,
    wl_evaluation_control_source_metadata_bind_fn bind,
    wl_evaluation_control_source_metadata_bind_role_fn prepare_role,
    wl_evaluation_control_source_metadata_bind_outcome_t *out)
{
    wl_session_source_scope_t *scope = wl_session_source_scope;
    if (!scope || scope->session != session
        || (scope->metadata_mode != WL_SESSION_SOURCE_METADATA_ISSUED_BIND
        && scope->metadata_mode !=
        WL_SESSION_SOURCE_METADATA_RETAINED_ISSUED_BIND)
        || scope->metadata_bind_root != root) return EINVAL;
    if (!scope->issued_bound)
        wl_session_source_join_original_cut(session, scope->admission);
    if (!out) wl_session_gate_fatal();
    out->settled = false;
    int rc;
    if (scope->metadata_mode ==
        WL_SESSION_SOURCE_METADATA_RETAINED_ISSUED_BIND){
        rc = wl_evaluation_control_source_metadata_bind_continue_retained_owned(
            &scope->bank_context, prepare, bind, root, out,
            &scope->retained_output);
        if (!rc) rc = scope->retained_output.financial_result;
    } else if (scope->issued_bound) {
        wl_session_admission_t *admission = scope->admission;
        if (wl_evaluation_control_source_metadata_observe_issued(
                &scope->bank_context)) wl_session_gate_fatal();
        if (wl_session_admission_lock(admission)) wl_session_gate_fatal();
        if (admission->active_operations != 1 || admission->parked_subject
            || admission->source_ticket.kind) wl_session_gate_fatal();
        if (wl_evaluation_control_source_metadata_observe_issued(
                &scope->bank_context)) wl_session_gate_fatal();
        rc = wl_evaluation_control_source_metadata_bind_continue_issued_bound(
            &scope->bank_context, prepare, prepare_role, root, out,
            &admission->parked_ready);
        bool parked = admission->parked_ready.identity != NULL;
        if (parked) {
            admission->parked_kind = out->complete_selected ?
                WL_SESSION_SOURCE_PARKED_ORIGINAL_ENTRY :
                WL_SESSION_SOURCE_PARKED_BIND;
            admission->parked_subject = root;
        }
        wl_session_checked_unlock(admission);
        /* The same admitted operation still reserves the context. Observe
         * before the backend delivers its binding result outside admission. */
        if (parked && wl_evaluation_control_source_metadata_observe_parked_bind(
                admission->source_bank, &admission->parked_ready) > 0)
            wl_session_gate_fatal();
    } else rc = wl_evaluation_control_source_metadata_bind_continue_issued(
            &scope->bank_context, prepare, bind, root, out);
    if (!out->settled || scope->bank_context.identity)
        wl_session_gate_fatal();
    return rc;
}

int
wl_session_source_metadata_bind_roles(wl_session_t *session, void *root,
    unsigned *cursor, wl_evaluation_control_source_metadata_bind_fn bind)
{
    wl_session_source_scope_t *scope = wl_session_source_scope;
    if (!scope || !session || scope->session != session
        || scope->admission != session->operation_admission
        || !session->owns_operation_admission || !session->evaluation_control
        || (scope->lane != WL_EVALUATION_CONTROL_SOURCE_OPERATION
        && scope->lane != WL_EVALUATION_CONTROL_SOURCE_CLOSE)) return EINVAL;
    static const wl_evaluation_control_source_phase_policy_t policy = {
        208, 224, 80
    };
    wl_session_source_reduce_frame_progress(session);
    int ending = wl_session_source_observation_end(scope);
    if (ending) return ending;
    return wl_evaluation_control_source_bank_bind_metadata_roles(
        scope->admission->source_bank, scope->lane, &policy, bind, root,
        cursor);
}

int
wl_session_source_metadata_observe_bound_roles(wl_session_t *session)
{
    wl_session_source_scope_t *scope = wl_session_source_scope;
    if (!scope || !session || scope->session != session
        || scope->admission != session->operation_admission
        || !session->owns_operation_admission || !session->evaluation_control
        || (scope->lane != WL_EVALUATION_CONTROL_SOURCE_OPERATION
        && scope->lane != WL_EVALUATION_CONTROL_SOURCE_CLOSE)) return EINVAL;
    wl_evaluation_control_source_metadata_entry_t entry = {0};
    int ending = wl_session_source_observation_end(scope);
    if (ending) return ending;
    return wl_evaluation_control_source_bank_observe_metadata(
        scope->admission->source_bank, scope->lane, &entry);
}

/* Immediate Snapshot/CLOSE counterpart. The actual caller has already proved
 * its canonical financial disposition; no callback/payload escapes this call. */
wl_evaluation_control_source_phase_result_t
wl_session_source_metadata_immediate(wl_session_t *session,
    const wl_session_source_metadata_request_t *request)
{
    wl_evaluation_control_source_phase_result_t out = {EINVAL, 0, false};
    wl_session_source_scope_t *scope = wl_session_source_scope;
    if (!scope || !session || scope->session != session
        || scope->admission != session->operation_admission
        || !session->owns_operation_admission || !session->evaluation_control
        || (scope->lane != WL_EVALUATION_CONTROL_SOURCE_OPERATION
        && scope->lane != WL_EVALUATION_CONTROL_SOURCE_CLOSE)
        || !request || !request->owner || !request->action || !request->payload
        || !request->busy || !*request->busy || !request->phase
        || !request->before_phase || !request->operation_identity
        || (!request->operation_id && request->kind !=
        WL_SESSION_SOURCE_METADATA_FINANCIER_COMPLETED
        && request->kind != WL_SESSION_SOURCE_METADATA_FINANCIER_BEGIN_FAILURE
        && request->kind != WL_SESSION_SOURCE_METADATA_FINANCIER_SNAPSHOT_PRIOR)
        || (request->kind != WL_SESSION_SOURCE_METADATA_FINANCIER
        && request->kind != WL_SESSION_SOURCE_METADATA_CONSTRUCTION
        && request->kind != WL_SESSION_SOURCE_METADATA_FINANCIER_COMPLETED
        && request->kind != WL_SESSION_SOURCE_METADATA_FINANCIER_BEGIN_FAILURE
        && request->kind != WL_SESSION_SOURCE_METADATA_FINANCIER_SNAPSHOT_PRIOR)
        || *request->phase != request->before_phase) return out;
    static const wl_evaluation_control_source_phase_policy_t policy = {
        208, 224, 80
    };
    wl_evaluation_control_source_metadata_outcome_t outcome = {0, false};
    int ending = wl_session_source_observation_end(scope);
    if (ending) {
        out.financial_result = ending; return out;
    }
    out.financial_result = wl_evaluation_control_source_bank_run_metadata(
        scope->admission->source_bank, scope->lane, &policy, request->action,
        request->payload, &outcome);
    out.action_result = outcome.action_result;
    out.action_called = outcome.action_called;
    return out;
}

#ifdef WL_SESSION_TEST_HOOKS
void (*wl_session_test_source_birth_entered)(void);
#endif

static int
wl_session_source_finance_birth(void *payload)
{
    wl_session_source_finance_t *record = payload;
    /* The actual TLS/BANK CURRENT issuer dominates this private callback.
     * Birth completes before this nonrefusing publication; no control is
     * exposed to a Native/user callback during construction. */
#ifdef WL_SESSION_TEST_HOOKS
    if (wl_session_test_source_birth_entered)
        wl_session_test_source_birth_entered();
#endif
    wl_evaluation_control_extrema_parent_t parent;
    bool observed = wl_session_source_reduce_parent(wl_session_source_scope,
            &parent);
    if (observed) wl_evaluation_control_extrema_parent_cut(&parent);
    wl_evaluation_control_lexical_finance_birth_result_t born =
        wl_evaluation_control_lexical_finance_birth_parent(record->limit,
            record,
            observed ? &parent : NULL);
    if (born.protocol) return born.protocol;
    record->control = born.control; record->id = born.id;
    record->charged = 0;
    record->attached = true; record->active = record;
    return 0;
}

bool
wl_session_source_operation_scope_owned(const wl_session_t *session)
{
    const wl_session_source_scope_t *scope = wl_session_source_scope;
    return session && scope && scope->session == session
           && session->owns_operation_admission &&
           session->owns_evaluation_control
           && session->evaluation_control
           && session->operation_admission &&
           scope->admission == session->operation_admission
           && scope->lane == WL_EVALUATION_CONTROL_SOURCE_OPERATION;
}

bool
wl_session_source_snapshot_scope_owned(const wl_session_t *session)
{
    if (!wl_session_source_operation_scope_owned(session)) return false;
    wl_session_source_retirement_step_cut(wl_session_source_scope);
    return !wl_session_source_scope->metadata_step;
}

bool
wl_session_source_claimed_close_scope_owned(const wl_session_t *session)
{
    const wl_session_checked_close_scope_t *claim =
        wl_session_checked_close_scope;
    const wl_session_source_scope_t *scope = wl_session_source_scope;
    /* No admission mutex is acquired here: a real claimed CLOSE excludes
     * competing operations until destroy_prepare returns. This fixed scope
     * proof is safe in the financial BANK callback and grants no permission
     * to inspect or mutate an observer, reader, token or other Native object. */
    return session && claim && claim->identity == claim && scope
           && claim->source == scope && claim->session == session
           && scope->session == session
           && claim->admission == scope->admission
           && scope->admission == session->operation_admission
           && claim->claim_cookie == &wl_session_thread_cookie
           && scope->lane == WL_EVALUATION_CONTROL_SOURCE_CLOSE
           && !scope->metadata_step && session->owns_operation_admission
           && session->owns_evaluation_control && session->evaluation_control
           && wl_session_source_actor_current_equal(claim->actor);
}

bool
wl_session_source_checked_close_scope_owned(const wl_session_t *session)
{
    return wl_session_checked_close_scope &&
           wl_session_checked_close_scope->checked
           && wl_session_source_claimed_close_scope_owned(session);
}

bool
wl_session_source_close_scope_owned(const wl_session_t *session)
{
    const wl_session_source_scope_t *scope = wl_session_source_scope;
    /* Financial placement only. In particular this broader CLOSE observation
     * cannot establish the checked claim needed for a foreign Native lease. */
    return session && scope && scope->session == session
           && session->owns_operation_admission
           && session->owns_evaluation_control && session->evaluation_control
           && scope->admission
           && scope->admission == session->operation_admission
           && scope->lane == WL_EVALUATION_CONTROL_SOURCE_CLOSE
           && !scope->metadata_step;
}

bool
wl_session_source_completed_endpoint_owned(const wl_session_t *session,
    const wl_backend_controlled_completion_t *completion,
    wl_backend_completed_source_kind_t kind, int result)
{
    const wl_session_completed_source_event_t *e =
        wl_session_completed_source_event;
    if (!e || e->identity != e || e->scope != wl_session_source_scope
        || e->scope->session != session
        || e->scope->admission != session->operation_admission) return false;
    if (e->kind != WL_BACKEND_COMPLETED_SOURCE_OBSERVATION ||
        e->scope->admission->terminal_sample ||
        !session->source_ordinary_join_candidate)
        (void)wl_session_source_ready_after_delivery(session,
            WL_EVALUATION_CONTROL_SOURCE_READY_COMPLETION_ENDPOINT_PROOF);
    return e->completion == completion && e->kind == kind &&
           e->result == result;
}

void
wl_session_completed_guard_begin(wl_session_t *session,
    const wl_backend_controlled_completion_t *receipt)
{
    const wl_session_completed_source_event_t *event =
        wl_session_completed_source_event;
    if (!event || event->completion != receipt ||
        event->scope->session != session || wl_session_completed_guard ||
        event->kind != WL_BACKEND_COMPLETED_SOURCE_OBSERVATION ||
        !session->source_ordinary_join_candidate ||
        event->result || event->scope->admission->terminal_sample ||
        event->scope->admission->extrema_retirement_owners)
        return;
    /* The endpoint has consumed the earlier verdict. A new guard
     * covers its own classification and release. A refused OPEN cannot
     * authorize ACK or the subsequent reentry shortcut. */
    *event->failure = wl_evaluation_control_source_observation_open(
        event->scope->admission->source_bank, event->guard);
    if (!*event->failure) wl_session_completed_guard = event->guard;
}

bool
wl_session_completed_postcall_pending(const wl_session_t *session)
{
    return session && wl_session_completed_postcall == session;
}

static wl_evaluation_control_source_phase_result_t
wl_session_source_run(wl_session_t *session,
    const wl_evaluation_control_source_phase_policy_t *policy,
    wl_evaluation_control_source_action_fn action, void *payload)
{
    wl_session_source_scope_t *scope = wl_session_source_scope;
    if (!scope || scope->session != session || !session
        || !session->owns_operation_admission || !session->evaluation_control
        || scope->admission != session->operation_admission
        || !scope->admission
        || (scope->lane != WL_EVALUATION_CONTROL_SOURCE_OPERATION
        && scope->lane != WL_EVALUATION_CONTROL_SOURCE_CLOSE))
        return (wl_evaluation_control_source_phase_result_t){EINVAL, 0, false};
    int ending =
        scope->observation_open ? wl_session_source_observation_end(scope)
        : scope->observation_stop;
    if (ending) return (wl_evaluation_control_source_phase_result_t){.
                                                                     financial_result
                                                                         =
                                                                         ending};
    if (scope->admission->join_c1_id)
        wl_session_source_join_original_cut(session, scope->admission);
    return wl_evaluation_control_source_bank_run_lexical(
        scope->admission->source_bank,
        scope->lane, policy, action, payload);
}

static wl_evaluation_control_source_phase_result_t
wl_session_source_run_birth(wl_session_t *session,
    const wl_evaluation_control_source_phase_policy_t *policy,
    wl_evaluation_control_source_action_fn action, void *payload)
{
    wl_session_source_scope_t *scope = wl_session_source_scope;
    if (scope &&
        scope->session ==
        session &&
        scope->reduce_cleanup_id) wl_session_source_reduce_cleanup_original(
            scope);
    if (!scope || scope->session != session || !session
        || !session->owns_operation_admission || !session->evaluation_control
        || scope->admission != session->operation_admission
        || !scope->admission
        || (scope->lane != WL_EVALUATION_CONTROL_SOURCE_OPERATION
        && scope->lane != WL_EVALUATION_CONTROL_SOURCE_CLOSE))
        return (wl_evaluation_control_source_phase_result_t){EINVAL, 0, false};
    if (scope &&
        scope->reduce_cleanup_id) wl_session_source_reduce_cleanup_original(
            scope);
    int ending =
        scope->observation_open ? wl_session_source_observation_end(scope)
        : scope->observation_stop;
    if (ending) return (wl_evaluation_control_source_phase_result_t){.
                                                                     financial_result
                                                                         =
                                                                         ending};
    const wl_session_source_snapshot_observation_t *binding =
        scope->snapshot_observation;
    wl_evaluation_control_extrema_grant_t loan;
    bool lent = !scope->metadata_step && binding && binding->scope == scope &&
        binding->identity == binding && binding->record &&
        wl_session_source_reduce_cleanup_loan(&loan, session, binding->control,
            binding->record, scope->classifier_snapshot_id);
    wl_evaluation_control_extrema_parent_t parent;
    bool public_step = scope->metadata_step &&
        wl_session_source_reduce_parent(scope, &parent);
    if (scope->admission->join_c1_id)
        wl_session_source_join_original_cut(session, scope->admission);
    wl_evaluation_control_source_phase_result_t result =
        wl_evaluation_control_source_bank_run_lexical_constructor_loan(
        scope->admission->source_bank, scope->lane, policy, action, payload,
        lent ? &loan : NULL, public_step ? &parent : NULL);
    if (lent) wl_evaluation_control_extrema_grant_end(&loan);
    return result;
}

static bool
wl_session_source_snapshot_observation_scope(wl_session_t *session,
    const wl_session_source_scope_t *scope)
{
    return session && scope && scope->session == session
           && session->owns_operation_admission && session->evaluation_control
           && scope->admission &&
           scope->admission == session->operation_admission
           && scope->lane == WL_EVALUATION_CONTROL_SOURCE_OPERATION
           && !scope->metadata_step
           && scope->metadata_mode == WL_SESSION_SOURCE_METADATA_NONE;
}

static int
wl_session_source_snapshot_observation_zero(wl_session_t *session,
    wl_session_source_snapshot_observation_t *binding)
{
    wl_session_source_scope_t *scope = wl_session_source_scope;
    if (!wl_session_source_snapshot_observation_scope(session, scope)
        || !binding || scope->snapshot_observation != binding
        || binding->identity != binding || binding->scope != scope
        || binding->session != session
        || binding->thread_cookie != &wl_session_thread_cookie)
        return EINVAL;
    wl_session_source_finance_t *record = binding->record;
    if (!record || record->control != binding->control
        || !record->control || record->control == session->evaluation_control
        || !record->active || !record->attached || !record->id
        || record->limit != 240 || record->charged > record->limit)
        return EINVAL;
    wl_evaluation_control_extrema_parent_t parent;
    bool observed = wl_session_source_reduce_parent(scope, &parent);
    wl_evaluation_control_lexical_finance_checkpoint_result_t checked =
        wl_evaluation_control_lexical_finance_checkpoint_parent(record->control,
            record, sizeof(*record), binding->control_identity, record->id,
            record->limit, record->charged, observed ? &parent : NULL);
    return checked.protocol ? checked.protocol : !checked.checked ? EINVAL
        : checked.checkpoint_result;
}

int
wl_session_source_snapshot_observation_bind(wl_session_t *session,
    wl_session_source_snapshot_observation_t *binding,
    wl_session_source_finance_t *record)
{
    wl_session_source_scope_t *scope = wl_session_source_scope;
    if (!wl_session_source_snapshot_observation_scope(session, scope)
        || scope->snapshot_observation || !binding || !record
        || binding->identity) return EINVAL;
    uintptr_t b = (uintptr_t)binding, r = (uintptr_t)record,
        s = (uintptr_t)session, q = (uintptr_t)scope;
    if (sizeof(*binding) > UINTPTR_MAX - b
        || sizeof(*record) > UINTPTR_MAX - r
        || sizeof(*session) > UINTPTR_MAX - s ||
        sizeof(*scope) > UINTPTR_MAX - q
        || (b < r + sizeof(*record) && r < b + sizeof(*binding))
        || (b < s + sizeof(*session) && s < b + sizeof(*binding))
        || (r < s + sizeof(*session) && s < r + sizeof(*record))
        || (b < q + sizeof(*scope) && q < b + sizeof(*binding))
        || (r < q + sizeof(*scope) && q < r + sizeof(*record))) return EINVAL;
    if (!record->control || record->control == session->evaluation_control
        || !record->active || !record->attached || !record->id
        || record->limit != 240 || record->charged) return EINVAL;
    uint64_t identity = wl_evaluation_control_identity(record->control);
    wl_evaluation_control_lexical_finance_checkpoint_result_t checked =
        wl_evaluation_control_lexical_finance_checkpoint_owned(record->control,
            record, sizeof(*record), identity, record->id, 240, 0);
    if (checked.protocol || !checked.checked || checked.checkpoint_result)
        return checked.protocol ? checked.protocol : checked.checkpoint_result
            ? checked.checkpoint_result : EINVAL;
    binding->session = session; binding->scope = scope;
    binding->thread_cookie = &wl_session_thread_cookie;
    binding->record = record; binding->control = record->control;
    binding->control_identity = identity; binding->outer = false;
    binding->identity = binding;
    scope->snapshot_observation = binding;
    if (scope->retirement_lease && scope->retirement_lease->retirement &&
        scope->extrema_snapshot_writer &&
        scope->retirement_lease->original.id ==
        scope->extrema_snapshot_writer){
        scope->retirement_lease->financial = binding->control;
        scope->retirement_lease->financial_id = record->id;
    }
    return 0;
}

int
wl_session_source_snapshot_observation_unbind(wl_session_t *session,
    wl_session_source_snapshot_observation_t *binding)
{
    wl_session_source_scope_t *scope = wl_session_source_scope;
    if (!wl_session_source_snapshot_observation_scope(session, scope)
        || !binding || scope->snapshot_observation != binding
        || binding->identity != binding || binding->session != session
        || binding->scope != scope
        || binding->thread_cookie != &wl_session_thread_cookie) return EINVAL;
    if (binding->record && binding->record->active == binding->record &&
        binding->record->attached &&
        binding->record->control ==
        binding->control) wl_evaluation_control_held_progress(binding->control,
            binding->record->id);
    /* The backend owns this automatic binding. The public admission lease
     * can remain active through the subsequent classification and release. */
    if (scope->retirement_lease && scope->retirement_lease->bank &&
        scope->retirement_lease->financial == binding->control) {
        scope->retirement_lease->financial = NULL;
        scope->retirement_lease->financial_id = 0;
    }
    scope->snapshot_observation = NULL;
    binding->identity = NULL; binding->scope = NULL; binding->record = NULL;
    binding->control = NULL; binding->session = NULL;
    binding->thread_cookie = NULL; binding->control_identity = 0;
    binding->outer = false;
    return 0;
}

/* Once the ordinary SNAPSHOT parent has failed, its matched Original is
 * already doomed. A separate admission-owned Normal account maintains the
 * pending payload and real Native cleanup. Preserve the stopped observer's
 * frozen report, including when another reader retained that controller. */
#ifdef WL_SESSION_TEST_HOOKS
void (*wl_session_test_extrema_snapshot_observed)(const wl_session_t *,
    wl_evaluation_control_t *, uint64_t, bool);

void (*wl_session_test_extrema_retirement_financial)(
    wl_evaluation_control_t *, uint64_t, wl_evaluation_control_t *, uint64_t);

wl_evaluation_control_t *
wl_session_test_extrema_host_native(const wl_session_t *session, uint64_t *id)
{
    const wl_session_source_scope_t *scope = wl_session_source_scope;
    const wl_session_source_reduce_host_t *host =
        scope && scope->session == session ? scope->reduce_host : NULL;
    if (!host || !host->native || !host->native_id ||
        wl_evaluation_control_active_attempt_id(host->native) !=
        host->native_id)
        return NULL;
    *id = host->native_id;
    return host->native;
}

#endif

int
wl_session_source_join_snapshot_replace(wl_session_t *session,
    wl_session_source_snapshot_observation_t *binding,
    wl_session_source_finance_t *record, uint64_t original_id, int stopped)
{
    wl_session_source_scope_t *scope = wl_session_source_scope;
    bool reduce = session && session->source_reduce_candidate && scope
        && scope->session == session && session->evaluation_control
        && original_id && original_id == scope->ordinary_snapshot_id;
    wl_evaluation_control_extrema_replacement_t handoff;
    if (reduce) {
        handoff = (wl_evaluation_control_extrema_replacement_t){
            .original = session->evaluation_control, .original_id = original_id
        };
        /* Register the live MAIN and donor before the first complete packet.
         * Both records are retained by this synchronous invocation. */
        if (scope->snapshot_observation && scope->snapshot_observation->record)
            wl_evaluation_control_extrema_bound_companion(
                scope->snapshot_observation->control,
                scope->snapshot_observation->record->id, handoff.original,
                original_id);
        const wl_session_source_reduce_host_t *host = scope->reduce_host;
        if (scope->retirement_lease)
            handoff.host_native =
                wl_evaluation_control_extrema_replacement_native(
                scope->retirement_lease, handoff.original, original_id);
        if (scope->snapshot_observation && scope->snapshot_observation->record)
            wl_evaluation_control_extrema_bound_companion(
                scope->snapshot_observation->control,
                scope->snapshot_observation->record->id, handoff.original,
                original_id);
        if (binding && scope->snapshot_observation == binding &&
            binding->identity == binding && binding->scope == scope && record &&
            binding->record == record && binding->control == record->control &&
            binding->control && binding->control != handoff.original &&
            record->id){
            wl_evaluation_control_extrema_bound_companion(binding->control,
                record->id,
                handoff.original, original_id);
            if (wl_evaluation_control_active_attempt_id(binding->control) ==
                record->id){
                handoff.donor = binding->control;
                handoff.donor_id = record->id;
            }
        }
        wl_evaluation_control_extrema_replacement_cut(&handoff);
        if (host && host->native && host->native_owner && host->native_id &&
            wl_evaluation_control_extrema_host_record(host->native,
            host->native_owner,
            host->native_id)){
            if (!handoff.host_native) handoff.host_native = host->native;
            else if (host->native !=
                handoff.host_native) handoff.second_native = host->native;
        }
        wl_evaluation_control_extrema_replacement_cut(&handoff);
    }
    if ((stopped != WL_EVALUATION_CONTROL_CANCELLED &&
        stopped != WL_EVALUATION_CONTROL_WORK_LIMIT) ||
        !wl_session_source_snapshot_observation_scope(session, scope) ||
        !original_id || scope->ordinary_snapshot_id != original_id ||
        scope->snapshot_observation != binding || !binding || !record ||
        binding->record != record) return stopped;
    if (reduce) wl_evaluation_control_extrema_replacement_cut(&handoff);
    if (binding->control != record->control || !record->active ||
        !record->attached ||
        !record->id || record->limit != 240 ||
        !scope->admission->ordinary_snapshot_reserve)
        return stopped;
    wl_evaluation_control_t **slot =
        &scope->admission->ordinary_snapshot_reserve;
    wl_evaluation_control_t *reserve = *slot;
    if (reduce) {
        if (!handoff.donor || binding->session != session
            || binding->thread_cookie != &wl_session_thread_cookie
            || reserve == record->control || reserve == handoff.original)
            return EINVAL;
        wl_evaluation_control_extrema_replacement_cut(&handoff);
    }
    int observed = reduce
        ? wl_evaluation_control_extrema_poll_financier(record->control, record,
            record->id, handoff.original, original_id)
        : wl_evaluation_control_observe_attempt(record->control, record->id);
    if (observed != stopped)
        return EINVAL;
    if (reduce) wl_evaluation_control_extrema_replacement_cut(&handoff);
    int rc = wl_evaluation_control_transfer(reserve, (const void *)slot,
            record);
    if (rc) return rc;
    if (reduce) wl_evaluation_control_extrema_replacement_cut(&handoff);
    wl_evaluation_control_attempt_begin_result_t begun = reduce
        ? wl_evaluation_control_extrema_reserve_begin(&handoff, reserve,
            record)
        : wl_evaluation_control_private_source_begin_observed(reserve, record);
    if (reduce) wl_evaluation_control_extrema_replacement_cut(&handoff);
    if (begun.protocol) {
        if (wl_evaluation_control_transfer(reserve, record,
            (const void *)slot)) wl_session_gate_fatal();
        return begun.protocol;
    }
    if (wl_evaluation_control_active_attempt_id(session->evaluation_control) ==
        original_id) {
        if (reduce) wl_evaluation_control_extrema_replacement_cut(&handoff);
        int rc = reduce
            ? wl_evaluation_control_extrema_replacement_mark_original(&handoff,
                session->operation_admission, stopped)
            : wl_evaluation_control_host_failure(session->evaluation_control,
                session->operation_admission, original_id, stopped);
        if (reduce) wl_evaluation_control_extrema_replacement_cut(&handoff);
        if (rc && (rc != EBUSY ||
            wl_evaluation_control_active_attempt_id(
                session->evaluation_control) == original_id)){
            if (reduce) wl_evaluation_control_extrema_replacement_cut(&handoff);
            if (wl_evaluation_control_finish(reserve, record, 0, 0))
                wl_session_gate_fatal();
            if (reduce) {
                handoff.recipient = NULL;
                wl_evaluation_control_extrema_replacement_cut(&handoff);
            }
            if (wl_evaluation_control_transfer(reserve, record,
                (const void *)slot)) wl_session_gate_fatal();
            return rc;
        }
    }
    if (reduce) wl_evaluation_control_extrema_replacement_cut(&handoff);
    if (reduce ? wl_evaluation_control_extrema_replacement_observe(&handoff)
        : wl_evaluation_control_observe_attempt(reserve, begun.attempt_id))
        wl_session_gate_fatal();
    /* The lexical scope, binding and record stay at their admitted addresses
     * throughout replacement. Only the exclusively held control changes. */
    if (!reduce && wl_session_source_snapshot_observation_unbind(session,
        binding)) wl_session_gate_fatal();
    if (reduce) wl_evaluation_control_extrema_replacement_cut(&handoff);
    if (reduce ? wl_evaluation_control_extrema_replacement_observe(&handoff)
        : wl_evaluation_control_observe_attempt(reserve, begun.attempt_id))
        wl_session_gate_fatal();
    wl_evaluation_control_t *old = record->control;
    uint64_t old_id = reduce ? handoff.donor_id : record->id;
    wl_evaluation_control_extrema_bank_t *retirement =
        reduce ? scope->retirement_lease : NULL;
    bool follows = retirement && retirement->retirement &&
        retirement->financial == old && retirement->financial_id == old_id;
    if (follows) {
        retirement->financial = NULL;
        retirement->financial_id = 0;
    }
    if (reduce) {
        /* The transfer owns both generations until the new binding is ready. */
        binding->control = NULL;
        wl_evaluation_control_report_t report;
        wl_evaluation_control_extrema_replacement_cut(&handoff);
        if (wl_evaluation_control_extrema_replacement_finish(&handoff, record))
            wl_session_gate_fatal();
        wl_evaluation_control_extrema_replacement_cut(&handoff);
        if (wl_evaluation_control_extrema_replacement_report(&handoff, old,
            record, &report)) wl_session_gate_fatal();
        wl_evaluation_control_extrema_replacement_cut(&handoff);
        if (report.attempt_id != old_id || report.result != stopped
            || (int)report.stop_reason != stopped
            || report.consumed != record->charged) wl_session_gate_fatal();
    } else {
        wl_evaluation_control_attempt_finish_result_t closed =
            wl_evaluation_control_finish_attempt(old, record, old_id, 0, 0);
        if (closed.protocol || !closed.report_valid
            || closed.report.attempt_id != old_id
            || closed.report.result != stopped
            || (int)closed.report.stop_reason != stopped
            || closed.report.consumed !=
            record->charged) wl_session_gate_fatal();
    }
    if (reduce ? wl_evaluation_control_extrema_replacement_observe(&handoff)
        : wl_evaluation_control_observe_attempt(reserve, begun.attempt_id))
        wl_session_gate_fatal();
    if (reduce) wl_evaluation_control_extrema_replacement_cut(&handoff);
    rc = reduce
        ? wl_evaluation_control_extrema_replacement_detach(&handoff, old,
            record)
        : wl_evaluation_control_detach_attempt(old, record, old_id);
    if (rc) wl_session_gate_fatal();
    if (reduce) wl_evaluation_control_extrema_replacement_cut(&handoff);
    if (reduce) wl_evaluation_control_extrema_replacement_release(&handoff,
            old);
    else wl_evaluation_control_release(old);
    *slot = NULL;
    if (reduce) wl_evaluation_control_extrema_replacement_cut(&handoff);
    *record = (wl_session_source_finance_t){.control = reserve,
                                            .id = begun.attempt_id,
                                            .limit = 240, .active = record,
                                            .attached = true};
    if (reduce) {
        uint64_t identity = wl_evaluation_control_identity(reserve);
        wl_evaluation_control_extrema_replacement_cut(&handoff);
        if (wl_evaluation_control_extrema_replacement_ready(&handoff, record))
            wl_session_gate_fatal();
        wl_evaluation_control_extrema_replacement_cut(&handoff);
        binding->control = reserve;
        binding->control_identity = identity;
        binding->outer = false;
        if (follows) {
            retirement->financial = reserve;
            retirement->financial_id = begun.attempt_id;
        }
    } else if (wl_session_source_snapshot_observation_bind(session, binding,
        record)) wl_session_gate_fatal();
    scope->ordinary_snapshot_stop = stopped;
    scope->classifier_snapshot_id = record->id;
    if (reduce) wl_evaluation_control_extrema_replacement_cut(&handoff);
#ifdef WL_SESSION_TEST_HOOKS
    if (wl_session_test_extrema_snapshot_observed)
        wl_session_test_extrema_snapshot_observed(session, record->control,
            record->id, true);
#endif
    return 0;
}

int
wl_session_source_join_snapshot_finish(wl_session_t *session,
    wl_session_source_finance_t *record)
{
    wl_session_source_scope_t *scope = wl_session_source_scope;
    int rc = wl_evaluation_control_finish(record->control, record, 0, 0);
    if (scope && scope->session == session && scope->ordinary_snapshot_stop) {
        wl_evaluation_control_t **slot =
            &scope->admission->ordinary_snapshot_reserve;
        if (*slot || wl_evaluation_control_transfer(record->control, record,
            (const void *)slot))
            wl_session_gate_fatal();
        *slot = record->control;
        return rc ? rc : scope->ordinary_snapshot_stop;
    }
    if (wl_evaluation_control_detach(record->control,
        record)) wl_session_gate_fatal();
    wl_evaluation_control_release(record->control);
    return rc;
}

wl_session_source_snapshot_checkpoint_result_t
wl_session_source_snapshot_checkpoint(wl_session_t *session)
{
    wl_session_source_scope_t *scope = wl_session_source_scope;
    if (!wl_session_source_snapshot_observation_scope(session, scope)
        || !scope->snapshot_observation)
        return (wl_session_source_snapshot_checkpoint_result_t){false, 0};
    return (wl_session_source_snapshot_checkpoint_result_t){true,
                                                            wl_session_source_snapshot_observation_zero
                                                                (session,
                                                                scope->
                                                                snapshot_observation)};
}

/* This binding is lexical to the authentic public caller and never spans
 * a public return. A nested session cannot charge the outer Original. */
static WL_SESSION_THREAD_LOCAL wl_session_source_classifier_t *
    wl_session_source_classifier;

static int
wl_session_source_snapshot_financier_poll(
    const wl_session_source_scope_t *scope,
    const wl_session_source_snapshot_observation_t *binding, uint64_t id)
{
    if (scope->reduce_cleanup_id)
        return wl_evaluation_control_extrema_poll_financier(binding->control,
                   binding->record, id, scope->session->evaluation_control,
                   scope->reduce_cleanup_id);
    return wl_evaluation_control_observe_attempt(binding->control, id);
}

int
wl_session_source_reduce_snapshot_poll(const wl_session_t *session,
    const wl_session_source_finance_t *source)
{
    wl_session_source_reduce_parent_progress(session);
    const wl_session_source_scope_t *scope = wl_session_source_scope;
    if (scope && scope->session == session && scope->snapshot_observation &&
        scope->snapshot_observation->record == source &&
        scope->reduce_cleanup_id){
        if (!scope->retirement_lease || !scope->retirement_lease->retirement)
            return wl_session_source_snapshot_financier_poll(scope,
                       scope->snapshot_observation, source->id);
    }
    int rc = wl_evaluation_control_extrema_retirement_charge(source->control,
            source->id, 0);
    wl_session_source_reduce_parent_progress(session);
    return rc;
}

int
wl_session_source_classifier_tick(const wl_session_t *session)
{
    wl_session_source_scope_t *scope = wl_session_source_scope;
    if (scope &&
        scope->session ==
        session) wl_session_source_reduce_cleanup_original(scope);
    if (!scope || scope->session != session) return EINVAL;
    if (scope->metadata_step) {
        if (!scope->observation_open) return wl_session_source_observation_poll(
                scope);
        int rc =
            wl_evaluation_control_source_observation_tick(&scope->bank_context);
        if (!scope->bank_context.identity) {
            scope->observation_open = false;
            if (rc) {
                scope->observation_stop = rc;
                if (scope->body_ack) scope->admission->body_ack_parked = true;
                wl_session_source_ack_begin(scope->admission, rc);
            }
        }
        return rc;
    }
    /* BIND checked the real record, owner, extent, actor and identity. No
     * release or rebind is possible on this uninterrupted lexical route. */
    const wl_session_source_snapshot_observation_t *binding =
        scope->snapshot_observation;
    if (!binding || binding->scope != scope || binding->identity != binding ||
        !binding->record || binding->record->control != binding->control)
        return EINVAL;
    return wl_session_source_snapshot_financier_poll(scope, binding,
               scope->classifier_snapshot_id);
}

/* A returned ordinary participant may still be crossing scalar/MAIN eligibility
 * checks. Only a previously issued and still physically bound parent is sampled.
 * A newly selected head opens its own parent after its independent plan proof. */
void
wl_session_source_join_parent_progress(const wl_session_t *session)
{
    wl_session_source_scope_t *scope = wl_session_source_scope;
    if (scope &&
        scope->session ==
        session) wl_session_source_reduce_cleanup_original(scope);
    if (!scope || scope->session != session ||
        !session->source_ordinary_join_candidate ||
        scope->metadata_mode != WL_SESSION_SOURCE_METADATA_NONE) return;
    if (scope->metadata_step) {
        if (scope->ordinary_return && scope->observation_open)
            wl_session_source_body_resume_checkpoint(scope);
    } else {
        const wl_session_source_snapshot_observation_t *binding =
            scope->snapshot_observation;
        if (scope->ordinary_snapshot_id && binding && binding->scope == scope &&
            binding->identity == binding &&
            binding->record && binding->record->control == binding->control)
            (void)wl_session_source_snapshot_financier_poll(scope, binding,
                binding->record->id);
    }
    wl_session_source_reduce_cleanup_original(scope);
}

static int
wl_session_source_classifier_begin_mode(wl_session_t *session, uint64_t id,
    wl_session_source_classifier_t *owner, bool ordinary,
    const wl_session_source_finance_t *from)
{
    wl_session_source_scope_t *scope = wl_session_source_scope;
    if (!owner || !session || !id) return EINVAL;
    if (scope &&
        scope->session ==
        session) wl_session_source_reduce_cleanup_original(scope);
    if (from) (void)wl_evaluation_control_observe_attempt(from->control,
            from->id);
    else if (ordinary) wl_session_source_join_parent_progress(session);
    if (from && scope &&
        scope->session ==
        session) wl_session_source_reduce_cleanup_original(scope);
    /* Private callers without this public Source continue as before. Another
     * selected public role retains its own BANK slot and recipe. */
    if (!scope || !wl_session_source_operation_scope_owned(session) ||
        wl_session_source_classifier || scope->metadata_mode !=
        WL_SESSION_SOURCE_METADATA_NONE ||
        (scope->observation_open && !ordinary) ||
        (scope->metadata_step && scope->observation_state !=
        WL_SESSION_READY_REFUSAL_NONE)) {
        owner->scope = NULL;
        return 0;
    }
    wl_session_source_reduce_cleanup_original(scope);
    if (!ordinary &&
        wl_evaluation_control_active_attempt_id(session->evaluation_control) !=
        id) return EINVAL;
    if (ordinary) wl_session_source_join_original_cut(session,
            scope->admission);
    owner->scope = scope;
    owner->session = session;
    owner->original = session->evaluation_control;
    owner->attempt_id = id;
    owner->step = scope->metadata_step;
    owner->ordinary = ordinary;
    owner->completed = 0;
    if (!owner->step) {
        const wl_session_source_snapshot_observation_t *binding =
            scope->snapshot_observation;
        if (!binding || binding->identity != binding ||
            binding->scope != scope ||
            !binding->record ||
            binding->record->control != binding->control) return EINVAL;
        scope->classifier_snapshot_id = binding->record->id;
        if (ordinary) scope->ordinary_snapshot_id = id;
    }
    wl_session_source_reduce_cleanup_original(scope);
    int rc;
    if (from) (void)wl_evaluation_control_observe_attempt(from->control,
            from->id);
    if (from) wl_session_source_reduce_cleanup_original(scope);
    if (owner->step) {
        if (from && !scope->observation_open && !scope->observation_stop) {
            wl_evaluation_control_extrema_parent_t parent;
            bool observed = wl_session_source_reduce_parent(scope, &parent);
            if (observed) wl_evaluation_control_extrema_parent_cut(&parent);
            int entered = wl_evaluation_control_source_observation_open_from(
                scope->admission->source_bank, &scope->bank_context,
                from->control, from->id, observed ? &parent : NULL);
            rc = entered <
                0 ? -entered : entered ? WL_EVALUATION_CONTROL_CANCELLED : 0;
            if (entered > 0) scope->observation_stop = rc;
            if (!rc) scope->observation_open = true;
        } else rc = wl_session_source_observation_poll(scope);
        if (!rc) {
            wl_session_source_reduce_cleanup_original(scope);
            rc =
                wl_evaluation_control_source_classifier_bank(
                &scope->bank_context, owner);
            if (!scope->bank_context.identity) {
                scope->observation_open = false;
                if (rc) scope->observation_stop = rc;
            }
        }
    } else {
        const wl_session_source_snapshot_observation_t *binding =
            scope->snapshot_observation;
        const wl_session_source_finance_t *record = binding->record;
        if (ordinary) {
            rc = wl_session_source_snapshot_financier_poll(scope, binding,
                    record->id);
            if (rc) return rc;
        }
        wl_session_source_reduce_cleanup_original(scope);
        wl_evaluation_control_extrema_parent_t parent;
        bool paired = wl_session_source_reduce_parent(scope, &parent);
        if (paired) wl_evaluation_control_extrema_parent_cut(&parent);
        rc =
            wl_evaluation_control_source_classifier_normal_parent(
            binding->control,
            record,
            sizeof(*record), binding->control_identity,
            scope->classifier_snapshot_id,
            record->limit, record->charged, owner, paired ? &parent : NULL);
    }
    wl_session_source_reduce_cleanup_original(scope);
    if (!rc) wl_session_source_classifier = owner;
    return rc;
}

int
wl_session_source_classifier_begin(wl_session_t *session, uint64_t id,
    wl_session_source_classifier_t *owner)
{
    return wl_session_source_classifier_begin_mode(session, id, owner, false,
               NULL);
}

#ifdef WL_SESSION_TEST_HOOKS
int
wl_session_test_join_index_cancel(wl_session_t *session)
{
    if (!wl_session_source_operation_scope_owned(session) ||
        !wl_session_source_scope->metadata_step) return EINVAL;
    return wl_evaluation_control_test_source_financial_cancel(
        &session->operation_admission->source_bank);
}
void (*wl_session_test_join_parent_observed)(const wl_session_t *, bool,
    unsigned);
#define WL_SESSION_JOIN_PARENT_WITNESS(s, p) do { \
            if (wl_session_test_join_parent_observed) \
            wl_session_test_join_parent_observed((s)->session, \
                (s)->metadata_step, (p)); \
} while (0)
#else
#define WL_SESSION_JOIN_PARENT_WITNESS(s, p) ((void)0)
#endif

int
wl_session_source_join_parent_begin(wl_session_t *session, uint64_t id,
    wl_session_source_classifier_t *owner,
    const wl_session_source_finance_t *from)
{
    int rc = wl_session_source_classifier_begin_mode(session, id, owner, true,
            from);
    if (rc) owner->scope = NULL;
    owner->refusal = rc;
    if (!rc &&
        owner->scope) WL_SESSION_JOIN_PARENT_WITNESS(wl_session_source_scope,
            6);
    return rc;
}

static int
wl_session_source_classifier_sample(wl_session_source_classifier_t *owner)
{
    if (owner &&
        owner->scope ==
        wl_session_source_scope) wl_session_source_reduce_cleanup_original(
            wl_session_source_scope);
    int rc = wl_evaluation_control_source_classifier_sample(owner);
    if (rc == WL_EVALUATION_CONTROL_CANCELLED)
        return wl_session_source_classifier_tick(owner->session);
    return rc;
}

int
wl_session_source_join_parent_sample(wl_session_source_classifier_t *owner,
    bool last)
{
    if (!owner->scope) return 0;
    if (wl_session_source_classifier != owner ||
        owner->scope != wl_session_source_scope) return EINVAL;
    int rc = wl_session_source_classifier_sample(owner);
    wl_session_source_reduce_cleanup_original(wl_session_source_scope);
    if (rc) owner->refusal = rc;
    if (!rc) WL_SESSION_JOIN_PARENT_WITNESS(wl_session_source_scope,
            last ? 8 : 7);
    if (rc || last) {
        wl_evaluation_control_source_classifier_drop(owner);
        wl_session_source_classifier = NULL;
        owner->scope = NULL;
    }
    return rc;
}

int
wl_session_source_classifier_charge(wl_evaluation_control_t *control,
    uint64_t id, uint64_t work)
{
    wl_session_source_classifier_t *owner = wl_session_source_classifier;
    if (!owner || control != owner->original || id != owner->attempt_id
        || owner->scope != wl_session_source_scope)
        return wl_evaluation_control_extrema_charge(control, id, work);
    int rc = wl_session_source_classifier_sample(owner);
    if (rc) return rc;
    rc = wl_evaluation_control_charge_attempt(control, id, work);
    int after = wl_session_source_classifier_sample(owner);
    if (!rc && !after &&
        owner->completed <
        WL_SESSION_SOURCE_CLASSIFIER_CALLS) ++owner->completed;
    return rc ? rc : after;
}

#ifdef WL_SESSION_TEST_HOOKS
void (*wl_session_test_source_classifier_observed)(const wl_session_t *,
    bool, unsigned);
#endif

int
wl_session_source_classifier_end(wl_session_source_classifier_t *owner,
    bool ready)
{
    if (!owner || wl_session_source_classifier != owner ||
        owner->scope != wl_session_source_scope) return EINVAL;
    wl_evaluation_control_source_classifier_drop(owner);
    wl_session_source_classifier = NULL;
#ifdef WL_SESSION_TEST_HOOKS
    if (wl_session_test_source_classifier_observed)
        wl_session_test_source_classifier_observed(owner->session, owner->step,
            owner->completed);
#endif
    if (owner->step && !ready)
        return wl_session_source_observation_end(wl_session_source_scope);
    return wl_session_source_classifier_tick(owner->session);
}

/* The admitted backend is the only accessor during STEP, snapshot and
 * checked terminal disposal. Storage survives individual host activations. */
wl_session_source_body_parked_t *
wl_session_source_body_parked(const wl_session_t *session)
{
    return session && session->operation_admission ?
           &session->operation_admission->body_parked : NULL;
}

wl_session_source_body_parked_t *
wl_session_source_k3_recovery_body(const wl_session_t *session)
{
    return session && session->operation_admission ?
           &session->operation_admission->k3_recovery_body : NULL;
}

/* The checked FINISH has consumed the last generation. BANK retains
 * the slot address across ACKs, never the value stored in the slot.
 * An adopted ACK has already relinquished its ID at this point. */
static void
wl_session_source_failure_replace(wl_session_admission_t *admission,
    wl_evaluation_control_t *frame, uint64_t generation)
{
    if (admission->body_ack.id || wl_evaluation_control_k3_reserve_rotate(
            &admission->k3_failure_source, &admission->k3_failure_spare,
            wl_evaluation_control_identity(admission->k3_failure_source),
            UINT64_MAX, frame, generation)) wl_session_gate_fatal();
}

/* Neither settlement nor the next recovery BEGIN services the Original.
* A body-free proof or a metadata dispatch can keep it alive over both
* exclusivity checks. Keep the stopped-ACK and Native paths separate. */
static bool
wl_session_source_join_original_rotate(wl_session_t *session,
    wl_session_admission_t *admission, unsigned action)
{
    if (action != WL_SESSION_K3_FAILURE_FRAME_OBSERVE &&
        action < WL_SESSION_JOIN_FAILURE_NEW) return false;
    uint64_t generation = admission->join_original_id;
    wl_evaluation_control_t *original = session->evaluation_control;
    if (!generation ||
        admission->join_original_actor != &wl_session_thread_cookie ||
        wl_evaluation_control_active_attempt_id(original) != generation)
        return false;
    wl_evaluation_control_held_progress(original, generation);
    wl_session_source_failure_replace(admission, original, generation);
    wl_evaluation_control_held_progress(original, generation);
    return true;
}

/* At most six generations per activation: request, gateway, one internal
 * cleanup or receipt split, LATE, unary registration and the return tail.
 * Ordinary PARKED bodies are already retired above UINT64_MAX / 2. */
static int
wl_session_source_k3_recovery_replace(wl_session_admission_t *admission,
    wl_evaluation_control_t *frame, uint64_t generation)
{
    wl_session_source_body_parked_t *body = &admission->k3_recovery_body;
    int rc = wl_evaluation_control_k3_reserve_rotate(&body->control,
            &admission->k3_recovery_spare, body->identity, body->id,
            frame, generation);
    if (!rc) body->identity = body->id = 0;
    return rc;
}

#ifdef WL_SESSION_TEST_HOOKS
#define WL_SESSION_BODY_RETURN_WITNESS(s, p) do { \
            if ((s)->ordinary_return) { WL_SESSION_JOIN_PARENT_WITNESS(s, p); } \
            else if (wl_session_test_body_return_observed) \
            wl_session_test_body_return_observed((s)->session, \
                (s)->metadata_step, (p)); \
} while (0)
#else
#define WL_SESSION_BODY_RETURN_WITNESS(s, p) ((void)0)
#endif

/* A settled child leaves its reply and receipt with the Native owner.
* A refusal observing the enclosing operation belongs to that owner on
* the next entry. It must never replay an already consumed receipt. */
void
wl_session_source_body_return(wl_session_t *session, uint64_t id,
    bool receipt_consumed)
{
    wl_session_source_scope_t *scope = wl_session_source_scope;
    if (!wl_session_source_operation_scope_owned(session) || !id ||
        scope->metadata_mode != WL_SESSION_SOURCE_METADATA_NONE ||
        scope->observation_state != WL_SESSION_READY_REFUSAL_NONE) return;
    scope->body_ack = receipt_consumed;
    if (receipt_consumed && scope->metadata_step && scope->observation_open &&
        !scope->observation_recipe &&
        scope->bank_context.identity == &scope->bank_context &&
        scope->admission->k3_failure_source) {
        scope->admission->body_ack.armed = true;
        scope->admission->body_ack_parked = true;
        scope->admission->body_ack_actor = &wl_session_thread_cookie;
    }
    int cut = wl_session_source_classifier_checkpoint(session, id);
    if (!cut) {
        scope->body_return = true;
        WL_SESSION_BODY_RETURN_WITNESS(scope, 0);
        if (receipt_consumed && scope->metadata_step)
            WL_SESSION_BODY_RETURN_WITNESS(scope, 6);
    }
}

void
wl_session_source_join_parent_refused(wl_session_t *session)
{
    wl_session_source_scope_t *scope = wl_session_source_scope;
    if (scope && scope->session == session && scope->metadata_step &&
        scope->observation_stop == WL_EVALUATION_CONTROL_CANCELLED)
        scope->admission->ordinary_parent_rearm = true;
}

int
wl_session_source_join_parent_return(wl_session_source_classifier_t *owner)
{
    if (!owner->scope) return owner->refusal;
    int rc = wl_session_source_join_parent_sample(owner, true);
    if (rc) return rc;
    wl_session_source_scope_t *scope = wl_session_source_scope;
    scope->body_return = true;
    scope->ordinary_return = true;
    scope->body_ack = false;
    WL_SESSION_JOIN_PARENT_WITNESS(scope, 0);
    return 0;
}

/* Only a selected final return borrows this outer generation while the
 * completed lexical child's immutable report and references are retired. */
static void
wl_session_source_join_parent_tail(void)
{
    wl_session_source_classifier_t *owner = wl_session_source_classifier;
    if (owner && owner->ordinary) {
        if (owner->scope == wl_session_source_scope)
            wl_session_source_reduce_cleanup_original(wl_session_source_scope);
        (void)wl_session_source_join_parent_sample(owner, false);
    }
}

/* The synchronous driver owns the complete lifetime of this registered
 * snapshot record. Rebegin changes its saved ID and ends this handoff.
 * A later K3 activation can establish its own positive handoff. */
int
wl_session_source_snapshot_body_progress(const wl_session_t *session)
{
    wl_session_source_scope_t *scope = wl_session_source_scope;
    if (scope && scope->session == session && scope->snapshot_observation) {
        wl_session_source_join_snapshot_entry(scope->session);
        if (session->source_ordinary_join_candidate)
            wl_session_source_late_sample(scope->snapshot_observation->record);
        wl_session_source_join_original_cut(session, scope->admission);
    }
    if (scope && scope->session == session && scope->metadata_step &&
        scope->retirement_lease &&
        scope->retirement_lease->retirement) {
        wl_evaluation_control_extrema_bank_progress(scope->retirement_lease);
        return 0;
    }
    if (scope &&
        scope->session ==
        session) wl_session_source_reduce_cleanup_original(scope);
    if (!scope || !scope->body_return || scope->metadata_step ||
        scope->session != session ||
        scope->metadata_mode != WL_SESSION_SOURCE_METADATA_NONE) return 0;
    wl_session_source_reduce_cleanup_original(scope);
    const wl_session_source_snapshot_observation_t *binding =
        scope->snapshot_observation;
    if (!binding || binding->scope != scope || binding->identity != binding ||
        !binding->record || binding->record->control != binding->control ||
        !binding->record->active || binding->record->id !=
        scope->classifier_snapshot_id) return 0;
    wl_session_source_reduce_cleanup_original(scope);
#ifdef WL_SESSION_TEST_HOOKS
    if (wl_session_test_extrema_snapshot_observed)
        wl_session_test_extrema_snapshot_observed(session, binding->control,
            scope->classifier_snapshot_id, false);
#endif
    if (scope->retirement_lease && scope->retirement_lease->retirement)
        wl_evaluation_control_extrema_bank_progress(scope->retirement_lease);
    int rc = scope->retirement_lease && scope->retirement_lease->retirement
        ? wl_evaluation_control_extrema_retirement_charge(binding->control,
            scope->classifier_snapshot_id, 0)
        : wl_evaluation_control_observe_attempt(binding->control,
            scope->classifier_snapshot_id);
    if (scope->extrema_snapshot_writer) wl_session_source_extrema_financial_cut(
            scope);
    wl_session_source_reduce_cleanup_original(scope);
    if (!rc) WL_SESSION_BODY_RETURN_WITNESS(scope, 5);
    return rc;
}

/* A synchronous terminal operator can have a bound SNAPSHOT financier
 * independently of its Original. Keep the binding lexical to this operation
 * and let the owner settle a financial stop on its own report. */
#ifdef WL_SESSION_TEST_HOOKS
static void
wl_session_source_extrema_before_sample(void *caller)
{
    wl_session_source_scope_t *scope = caller;
    wl_session_source_snapshot_observation_t *binding =
        scope->snapshot_observation;
    if (wl_session_test_extrema_snapshot_observed)
        wl_session_test_extrema_snapshot_observed(scope->session,
            binding->control,
            scope->classifier_snapshot_id, false);
}
#endif

static void
wl_session_source_extrema_poll(void *caller, uint64_t id)
{
    wl_session_source_scope_t *scope = caller;
    if (scope != wl_session_source_scope) return;
    wl_session_source_snapshot_observation_t *binding =
        scope->snapshot_observation;
    /* BEGIN checks the complete binding. It remains exclusive until the
     * synchronous action returns. A financial replacement updates this
     * same binding and saved generation before the next sample. */
    wl_evaluation_control_extrema_financial_companion(binding->control,
        binding->record, scope->classifier_snapshot_id,
        scope->session->evaluation_control, id);
    int stopped = wl_evaluation_control_owned_proof_sample(binding->control,
            binding->record, scope->classifier_snapshot_id);
    if (stopped) {
        wl_evaluation_control_extrema_financial_companion(binding->control,
            binding->record, scope->classifier_snapshot_id,
            scope->session->evaluation_control, id);
        if (wl_session_source_join_snapshot_replace(scope->session, binding,
            binding->record, id, stopped))
            wl_session_gate_fatal();
    }
}

bool
wl_session_source_extrema_begin(wl_evaluation_control_t *control, uint64_t id)
{
    wl_session_source_scope_t *scope = wl_session_source_scope;
    if (!scope || scope->metadata_step || !scope->snapshot_observation ||
        !scope->session || scope->session->evaluation_control != control ||
        !id) return false;
    wl_session_source_snapshot_observation_t *binding =
        scope->snapshot_observation;
    if (binding->scope != scope || binding->identity != binding ||
        !binding->record || binding->record->control != binding->control ||
        !binding->record->active) return false;
    wl_evaluation_control_extrema_bound_companion(binding->control,
        binding->record->id, control, id);
    if (!scope->body_return || !scope->ordinary_snapshot_id) {
        if (!scope->session->source_reduce_candidate ||
            !scope->admission->ordinary_snapshot_reserve ||
            (scope->ordinary_snapshot_id &&
            scope->ordinary_snapshot_id != id) ||
            !wl_session_source_snapshot_observation_scope(scope->session,
            scope) ||
            wl_evaluation_control_active_attempt_id(control) !=
            id) return false;
        scope->ordinary_snapshot_id = id;
        scope->classifier_snapshot_id = binding->record->id;
        scope->body_return = true;
    }
    if (scope->ordinary_snapshot_id != id ||
        binding->record->id != scope->classifier_snapshot_id) return false;
    wl_evaluation_control_extrema_bound_companion(binding->control,
        scope->classifier_snapshot_id, control, id);
#ifdef WL_SESSION_TEST_HOOKS
    if (wl_session_test_extrema_retirement_financial &&
        scope->retirement_lease &&
        scope->admission->ordinary_snapshot_reserve) {
        const wl_evaluation_control_extrema_bank_t *lease =
            scope->retirement_lease;
        if (lease->retirement && lease->original.control == control &&
            lease->original.id == id && lease->native && lease->native_id &&
            wl_evaluation_control_active_attempt_id(lease->native) ==
            lease->native_id)
            wl_session_test_extrema_retirement_financial(binding->control,
                binding->record->id, lease->native, lease->native_id);
    }
#endif
    int stopped = wl_evaluation_control_extrema_poll_financier(binding->control,
            binding->record, scope->classifier_snapshot_id, control, id);
    if (stopped) wl_evaluation_control_extrema_bound_companion(binding->control,
            scope->classifier_snapshot_id, control, id);
    if (stopped && wl_session_source_join_snapshot_replace(scope->session,
        binding, binding->record, id, stopped))
        wl_session_gate_fatal();
    wl_evaluation_control_extrema_bound_companion(binding->control,
        scope->classifier_snapshot_id, control, id);
    bool installed =
        wl_evaluation_control_extrema_bind(&scope->extrema_observer,
            control, id, wl_session_source_extrema_poll, scope);
    if (installed) {
#ifdef WL_SESSION_TEST_HOOKS
        scope->extrema_observer.before_sample =
            wl_session_source_extrema_before_sample;
#else
        scope->extrema_observer.before_sample = NULL;
#endif
        scope->extrema_observer.financial = &binding->control;
        scope->extrema_observer.financial_id = &scope->classifier_snapshot_id;
        scope->extrema_observer.financial_owner = binding->record;
    }
    wl_evaluation_control_extrema_bound_companion(binding->control,
        scope->classifier_snapshot_id, control, id);
    return installed;
}

void
wl_session_source_extrema_end(bool installed)
{
    if (installed)
        wl_evaluation_control_extrema_unbind(
            &wl_session_source_scope->extrema_observer);
}

/* This private observer is callable only from the captured, already stopped
 * ACK disposition. A foreign or stale operation cannot borrow its reserve. */
int
wl_session_source_body_ack_progress(const wl_session_t *session)
{
    wl_session_source_scope_t *scope = wl_session_source_scope;
    if (!scope || !scope->observation_stop || scope->session != session ||
        !scope->metadata_step || !scope->admission ||
        !scope->admission->body_ack.id)
        return EINVAL;
    return wl_session_source_ack_poll(scope->admission);
}

/* A detached K3 receipt can outlive its child's financial controller.
 * Only the selected plain public STEP owns this generic bank observation. */
int
wl_session_source_body_ack_stop(wl_session_t *session, bool discarding)
{
    wl_session_source_scope_t *scope = wl_session_source_scope;
    if (!wl_session_source_operation_scope_owned(session) ||
        !scope->metadata_step ||
        scope->metadata_mode != WL_SESSION_SOURCE_METADATA_NONE ||
        scope->observation_state != WL_SESSION_READY_REFUSAL_NONE) return 0;
    if (scope->admission->body_ack.id &&
        !wl_session_source_ack_poll(scope->admission))
        return scope->admission->body_ack.stopped;
    if (!discarding) return 0;
    int rc = wl_session_source_classifier_tick(session);
    return rc && scope->observation_stop == rc ? rc : 0;
}

int
wl_session_source_classifier_handoff(wl_session_t *session)
{
    wl_session_source_scope_t *scope = wl_session_source_scope;
    if (!scope || scope->session != session) return EINVAL;
    return scope->metadata_step ? wl_session_source_observation_end(scope) :
           wl_session_source_classifier_tick(session);
}

int
wl_session_source_classifier_checkpoint(wl_session_t *session, uint64_t id)
{
    wl_session_source_scope_t *scope = wl_session_source_scope;
    if (!session || !scope || scope->session != session || !id ||
        !wl_session_source_operation_scope_owned(session) ||
        scope->metadata_mode != WL_SESSION_SOURCE_METADATA_NONE ||
        wl_evaluation_control_active_attempt_id(session->evaluation_control) !=
        id)
        return EINVAL;
    if (scope->metadata_step &&
        scope->observation_state !=
        WL_SESSION_READY_REFUSAL_NONE) return EINVAL;
    if (!scope->metadata_step) {
        const wl_session_source_snapshot_observation_t *binding =
            scope->snapshot_observation;
        if (!binding || !binding->record) return EINVAL;
        scope->classifier_snapshot_id = binding->record->id;
    }
    return wl_session_source_classifier_tick(session);
}

bool
wl_session_source_classifier_stopped(wl_session_t *session, uint64_t id, int rc)
{
    wl_session_source_scope_t *scope = wl_session_source_scope;
    return (rc == WL_EVALUATION_CONTROL_CANCELLED ||
           rc == WL_EVALUATION_CONTROL_WORK_LIMIT) &&
           wl_session_source_operation_scope_owned(session) &&
           scope->metadata_step &&
           scope->observation_stop == rc && id;
}

wl_session_source_step_checkpoint_result_t
wl_session_source_step_checkpoint(wl_session_t *session)
{
    wl_session_source_scope_t *scope = wl_session_source_scope;
    if (!session || !scope || scope->session != session)
        return (wl_session_source_step_checkpoint_result_t){false, 0};
    if (scope->extrema_snapshot_writer)
        wl_session_source_extrema_financial_cut(scope);
    wl_session_source_reduce_cleanup_original(scope);
    wl_session_source_retirement_step_cut(scope);
    if (scope->observation_stop && scope->admission &&
        scope->admission->body_ack.id)
        (void)wl_session_source_ack_poll(scope->admission);
    if (scope->body_return && scope->metadata_step && scope->observation_open &&
        scope->observation_state == WL_SESSION_READY_REFUSAL_NONE)
        return (wl_session_source_step_checkpoint_result_t){true,
                                                            wl_session_source_classifier_tick
                                                                (session)};
    wl_session_source_retirement_step_cut(scope);
    wl_session_source_reduce_cleanup_original(scope);
    if (!session->source_c1_admission) {
        if (scope->observation_state == WL_SESSION_READY_COMPLETED_ACK) {
            int stopped = scope->observation_open ?
                wl_session_source_unpaid_progress(scope) : 0;
            return (wl_session_source_step_checkpoint_result_t){true,
                                                                stopped &&
                                                                !scope->
                                                                completed_ack_committed
                    ? EAGAIN : 0};
        }
        if (scope->observation_state != WL_SESSION_READY_ORIGINAL_ENTRY
            && scope->observation_state != WL_SESSION_READY_MAIN_REBEGIN
            && scope->observation_state != WL_SESSION_READY_COMPLETED_REBEGIN) {
            if (scope->admission && scope->metadata_step
                && !scope->observation_open)
                wl_session_source_status_observe(session, scope->admission);
            wl_session_source_ack_progress(session);
            if (scope->retirement_lease && scope->retirement_lease->retirement)
                wl_evaluation_control_extrema_bank_progress(
                    scope->retirement_lease);
            return (wl_session_source_step_checkpoint_result_t){false, 0};
        }
        int result = wl_session_source_unpaid_poll(scope, false,
                WL_EVALUATION_CONTROL_SOURCE_UNPAID_PROGRESS);
        return (wl_session_source_step_checkpoint_result_t){true, result};
    }
    if (!session->owns_operation_admission
        || !session->owns_evaluation_control || !session->evaluation_control
        || !scope->admission || scope->admission != session->operation_admission
        || !scope->metadata_step
        || scope->lane != WL_EVALUATION_CONTROL_SOURCE_OPERATION
        || scope->metadata_mode == WL_SESSION_SOURCE_METADATA_ISSUED
        || scope->metadata_mode == WL_SESSION_SOURCE_METADATA_ISSUED_BIND
        || scope->metadata_mode == WL_SESSION_SOURCE_METADATA_RETAINED_ISSUED
        || scope->metadata_mode ==
        WL_SESSION_SOURCE_METADATA_RETAINED_ISSUED_BIND)
        return (wl_session_source_step_checkpoint_result_t){false, 0};
    return (wl_session_source_step_checkpoint_result_t){true,
                                                        wl_session_source_observation_poll
                                                            (scope)};
}

/* The serial driver has returned from the body. When the child has
 * already settled and no other observation is selected, open the actual
 * OPERATION lane directly. Its caller ignores the checkpoint result, but
 * the same sticky refusal must still reach the containing STEP. */
bool
wl_session_source_return_checkpoint(wl_session_t *session)
{
    wl_session_source_scope_t *scope = wl_session_source_scope;
    if (!scope || scope->session != session || !scope->metadata_step ||
        scope->observation_open || scope->observation_stop ||
        scope->metadata_mode != WL_SESSION_SOURCE_METADATA_NONE ||
        scope->lane != WL_EVALUATION_CONTROL_SOURCE_OPERATION ||
        !scope->admission || scope->admission != session->operation_admission ||
        !session->owns_operation_admission ||
        !session->owns_evaluation_control ||
        !session->evaluation_control || scope->snapshot_observation ||
        scope->extrema_snapshot_writer || scope->reduce_host ||
        scope->reduce_cleanup_id || scope->admission->terminal_sample ||
        wl_evaluation_control_active_attempt_id(session->evaluation_control) ||
        (scope->retirement_lease && scope->retirement_lease->retirement))
        return false;
    if (!session->source_c1_admission &&
        session->source_ordinary_join_candidate){
        if (scope->observation_state !=
            WL_SESSION_READY_REFUSAL_NONE) return false;
        /* A refused OPEN never publishes the context. The endpoint
         * still verifies retirement after a sticky refusal. */
#ifdef WL_SESSION_TEST_HOOKS
        if (wl_session_test_capture_cancel_at) {
            scope->bank_context.identity = &scope->bank_context;
            wl_evaluation_control_test_source_observation_cancel_at =
                wl_session_test_capture_cancel_at;
            wl_session_test_capture_cancel_at = 0;
        }
#endif
        scope->bank_context.identity = NULL;
        scope->post_finish = true;
        scope->private_step = true;
    }
    int stop = wl_session_source_observation_poll(scope);
    if (scope->post_finish && stop) scope->observation_stop = stop;
    return true;
}

static int
wl_session_source_footer_noop(void *payload)
{
    (void)payload;
    return 0;
}

int
wl_session_source_footer(wl_session_t *session)
{
    wl_session_source_scope_t *scope = wl_session_source_scope;
    if (!scope || scope->session != session || !session
        || !session->owns_operation_admission || !session->evaluation_control
        || scope->admission != session->operation_admission
        || !scope->admission
        || (scope->lane != WL_EVALUATION_CONTROL_SOURCE_OPERATION
        && scope->lane != WL_EVALUATION_CONTROL_SOURCE_CLOSE)) return EINVAL;
    if (scope->lane == WL_EVALUATION_CONTROL_SOURCE_OPERATION) {
        if (scope->metadata_step && session->source_c1_admission)
            return wl_session_source_observation_poll(scope);
        wl_session_source_snapshot_observation_t *binding =
            scope->snapshot_observation;
        if (binding && binding->outer)
            return wl_session_source_snapshot_observation_zero(session,
                       binding);
        int result = wl_evaluation_control_source_operation_observe_owned(
            scope->admission->source_bank);
        if (binding && (result == WL_EVALUATION_CONTROL_CANCELLED
            || result == WL_EVALUATION_CONTROL_WORK_LIMIT)) {
            int observed = wl_session_source_snapshot_observation_zero(session,
                    binding);
            if (!observed) binding->outer = true;
            return observed;
        }
        return result;
    }
    /* CLOSE has its own existing authenticated owner and bank lane. It is
     * not relabelled as the fixed OP observation. */
    static const wl_evaluation_control_source_phase_policy_t policy = {
        190, 54, 208
    };
    return wl_evaluation_control_source_bank_run_lexical(
        scope->admission->source_bank, scope->lane, &policy,
        wl_session_source_footer_noop, NULL).financial_result;
}

#ifdef WL_SESSION_TEST_HOOKS
void (*wl_session_test_before_k3_rotation)(wl_session_t *);
void (*wl_session_test_before_k3_failure_metadata)(wl_session_t *, unsigned);
void (*wl_session_test_k3_failure_receipt)(unsigned, uint64_t,
    const wl_evaluation_control_report_t *);
#endif

/* The ordinary caller has completed its preceding locked observation and
 * cannot charge, finish or transfer the lexical owner during this proof. */
int
wl_session_source_join_failure_body_sample(
    const wl_session_source_finance_t *body)
{
    if (!body) return 0;
    if (!body->active || !body->attached || !body->ordinary_join) return EINVAL;
    return wl_evaluation_control_owned_proof_sample(body->control, body,
               body->id);
}

/* The independent Core subject was attached before the session escaped.
 * Its controller is never exposed to Native or to user callbacks. Only the
 * fixed financial observer for the captured failed child can enter here. */
static int
wl_session_source_failure_paid(wl_session_t *session,
    wl_session_admission_t *admission, unsigned action, bool replace)
{
    wl_evaluation_control_t **owner = &admission->k3_failure_source;
    wl_evaluation_control_t *source = *owner;
    if (!source || source == session->evaluation_control) return EINVAL;
    int rc = 0;
    uint64_t id = wl_session_source_ack_take(admission);
    if (!id) {
        rc = wl_evaluation_control_begin(source, (const void *)owner);
        if (rc) return rc;
        id = wl_evaluation_control_active_attempt_id(source);
    }
    int paid = wl_evaluation_control_charge_attempt(source, id, 224);
    if (!paid && action == WL_SESSION_JOIN_FAILURE_PARENT_REARM)
        rc =
            wl_evaluation_control_source_rearm_join_parent(
            admission->source_bank, owner, id);
    else if (!paid) {
        const wl_session_source_k3_borrow_t *previous =
            wl_session_source_k3_borrow;
        const wl_session_source_k3_borrow_t b = {session, source, id};
        if (!replace) wl_session_source_k3_borrow = &b;
        rc = session->backend->session_k3_failure_metadata(session, action);
        wl_session_source_k3_borrow = previous;
        if (!replace) wl_evaluation_control_held_progress(source, id);
    }
    /* Keep the known 224 FRAME_OBSERVE payer active across recovery.
     * The inactive 672 pair has no borrower. Swapping it cannot retire
     * the distinct observer, even at simultaneous generation exhaustion. */
    if (replace && !paid && !rc) {
        wl_evaluation_control_held_progress(source, id);
        rc = wl_session_source_k3_recovery_replace(admission, source, id);
        wl_evaluation_control_held_progress(source, id);
    }
    wl_evaluation_control_report_t report;
    int finished;
    if (action == WL_SESSION_JOIN_FAILURE_PARENT_REARM) {
        finished = wl_evaluation_control_private_source_finish_report(owner, id,
                &report);
    } else {
        finished = wl_evaluation_control_financier_finish_commit(source,
                (const void *)owner,
                id);
        if (!finished)
            finished = wl_evaluation_control_financier_report_owned(source,
                    (const void *)owner, id, &report);
    }
    if (finished || report.attempt_id != id || report.result != paid
        || report.limit != 256 || report.consumed != (paid ? 0u : 224u)
        || report.execution_status ||
        report.cleanup_status) wl_session_gate_fatal();
#ifdef WL_SESSION_TEST_HOOKS
    if (wl_session_test_k3_failure_receipt)
        wl_session_test_k3_failure_receipt(action,
            wl_evaluation_control_identity(source), &report);
#endif
    if (id == UINT64_MAX &&
        !wl_session_source_join_original_rotate(session, admission, action))
        wl_session_source_failure_replace(admission, NULL, 0);
    if (admission->body_ack.stopped) {
        if (action == WL_SESSION_K3_FAILURE_ACK && !rc)
            wl_session_source_ack_complete(admission);
        else wl_session_source_ack_begin(admission,
                admission->body_ack.stopped);
    }
    if (paid) return paid;
    return rc ? rc : report.result;
}

int
wl_session_source_join_failure_proof(wl_session_t *session, unsigned action,
    wl_session_source_join_return_proof_fn proof, void *payload,
    const wl_session_source_finance_t *body)
{
    if (!proof || !wl_session_source_operation_scope_owned(session) ||
        action < WL_SESSION_JOIN_FAILURE_NEW ||
        action > WL_SESSION_JOIN_FAILURE_LAST_RECEIPT) return EINVAL;
#ifdef WL_SESSION_TEST_HOOKS
    if (wl_session_test_before_k3_failure_metadata)
        wl_session_test_before_k3_failure_metadata(session, action);
#endif
    wl_session_admission_t *admission = wl_session_source_scope->admission;
    wl_evaluation_control_t **owner = &admission->k3_failure_source;
    wl_evaluation_control_t *mandatory = *owner;
    if (!mandatory || mandatory == session->evaluation_control) return EINVAL;
    int rc = body ? wl_session_source_join_failure_body_sample(body) : 0;
    if (rc) return rc;
    uint64_t id = wl_session_source_ack_take(admission);
    if (!id) {
        wl_evaluation_control_attempt_begin_result_t begun =
            wl_evaluation_control_private_source_begin_observed(mandatory,
                (const void *)owner);
        if (begun.protocol) return begun.protocol;
        id = begun.attempt_id;
    }
    /* Retain the exact mandatory generation over BEGIN/adoption. When the
     * Native constructor failed, its distinct lexical Source is also live. */
    int body_stop = body ? wl_session_source_join_failure_body_sample(body) : 0;
    int paid = wl_evaluation_control_private_source_sample(owner, id);
    if (body &&
        !body_stop) body_stop =
            wl_session_source_join_failure_body_sample(body);
    if (!paid && !body_stop)
        paid = wl_evaluation_control_charge_attempt(mandatory, id, 224);
    if (!body_stop && !paid) {
        wl_evaluation_control_source_status_attempt_t enclosing = {0};
        if (body) enclosing =
                (wl_evaluation_control_source_status_attempt_t){body->control,
                                                                body, body->id};
        rc = body ? wl_evaluation_control_join_proof_sample(owner, id,
                &enclosing) :
            wl_evaluation_control_private_source_sample(owner, id);
        if (!rc) rc = proof(payload, action, owner, id);
        int after = body ? wl_evaluation_control_join_proof_sample(owner, id,
                &enclosing) :
            wl_evaluation_control_private_source_sample(owner, id);
        if (!rc) rc = after;
    }
    wl_evaluation_control_report_t report;
    if (wl_evaluation_control_private_source_finish_report(owner, id,
        &report) ||
        report.attempt_id != id || report.result != paid ||
        report.limit != 256 ||
        report.consumed != (paid || body_stop ? 0u : 224u) ||
        report.execution_status ||
        report.cleanup_status) wl_session_gate_fatal();
#ifdef WL_SESSION_TEST_HOOKS
    if (!body_stop && wl_session_test_k3_failure_receipt)
        wl_session_test_k3_failure_receipt(action,
            wl_evaluation_control_identity(mandatory), &report);
#endif
    if (body) {
        int after = wl_session_source_join_failure_body_sample(body);
        if (!body_stop) body_stop = after;
    }
    if (id == UINT64_MAX) {
        /* Only the still-live, successfully sampled body spans the swap.
         * Its checked observation below must latch a concurrent stop. */
        if (body && !body_stop) {
            wl_session_source_failure_replace(admission, body->control,
                body->id);
            body_stop = wl_session_source_join_failure_body_sample(body);
        } else if (!wl_session_source_join_original_rotate(session,
            admission, action))
            wl_session_source_failure_replace(admission, NULL, 0);
    }
    if (admission->body_ack.stopped)
        wl_session_source_ack_begin(admission, admission->body_ack.stopped);
    return body_stop ? body_stop : paid ? paid : rc;

}

static int
wl_session_source_k3_failure_metadata_run(wl_session_t *session,
    unsigned action, bool replace)
{
    wl_session_source_scope_t *scope = wl_session_source_scope;
    if (!wl_session_source_operation_scope_owned(session) ||
        (!scope->metadata_step &&
        (action == WL_SESSION_K3_FAILURE_FINISH ||
        action == WL_SESSION_K3_FAILURE_ACK))
        || !session->backend->session_k3_failure_metadata ||
        action < WL_SESSION_K3_FAILURE_SETTLE ||
        action >= WL_SESSION_JOIN_FAILURE_NEW)
        return EINVAL;
#ifdef WL_SESSION_TEST_HOOKS
    if (wl_session_test_before_k3_failure_metadata)
        wl_session_test_before_k3_failure_metadata(session, action);
#endif
    return wl_session_source_failure_paid(session, scope->admission, action,
               replace);
}

int
wl_session_source_k3_failure_metadata(wl_session_t *session, unsigned action)
{
    return wl_session_source_k3_failure_metadata_run(session, action, false);
}

int
wl_session_source_k3_recovery_observe(wl_session_t *session)
{
#ifdef WL_SESSION_TEST_HOOKS
    if (wl_session_test_before_k3_rotation)
        wl_session_test_before_k3_rotation(session);
#endif
    return wl_session_source_k3_failure_metadata_run(session,
               WL_SESSION_K3_FAILURE_FRAME_OBSERVE, true);
}

int
wl_session_source_admission_read(wl_session_t *session,
    wl_evaluation_control_source_action_fn action, void *payload)
{
    static const wl_evaluation_control_source_phase_policy_t policy = {
        208, 96, 80
    };
#ifdef WL_SESSION_TEST_HOOKS
    /* Exercise the actual kernel's invalid-action rejection, not a mock
     * financial result or Native permission. Consume the fault once. */
    if (wl_session_refuse_source_read_after
        && !--wl_session_refuse_source_read_after) action = NULL;
#endif
    wl_session_source_scope_t *scope = wl_session_source_scope;
    /* The idle OPERATION has no observation to end and no C1
     * binding to sample. The same lexical BANK still pays every read.
     * Leave every other scope and stop to the full dispatcher. */
    wl_evaluation_control_source_phase_result_t phase;
    if (scope && session && scope->session == session &&
        scope->lane == WL_EVALUATION_CONTROL_SOURCE_OPERATION &&
        scope->admission && scope->admission == session->operation_admission &&
        session->owns_operation_admission && session->evaluation_control &&
        !scope->observation_open && !scope->observation_stop &&
        !scope->admission->join_c1_id)
        phase = wl_evaluation_control_source_bank_run_lexical(
            scope->admission->source_bank,
            WL_EVALUATION_CONTROL_SOURCE_OPERATION, &policy, action, payload);
    else phase = wl_session_source_run(session, &policy, action, payload);
    int rc = phase.financial_result ? phase.financial_result
        : phase.action_called ? phase.action_result : EINVAL;
    /* Admitted read rejection still owns the public return path. A real
     * scope error remains a scope error; it never falls back to direct reads. */
    if (rc && session && scope && scope->session == session
        && scope->admission == session->operation_admission
        && session->owns_operation_admission)
        (void)wl_session_source_footer(session);
    return rc;
}

wl_evaluation_control_source_phase_result_t
wl_session_source_snapshot_metadata(wl_session_t *session,
    wl_evaluation_control_source_action_fn action, void *payload)
{
    static const wl_evaluation_control_source_phase_policy_t policy = {
        208, 144, 80
    };
    return wl_session_source_run(session, &policy, action, payload);
}

wl_evaluation_control_source_phase_result_t
wl_session_source_operator_close_metadata(wl_session_t *session,
    wl_evaluation_control_source_action_fn action, void *payload)
{
    static const wl_evaluation_control_source_phase_policy_t policy = {
        208, 224, 80
    };
    return wl_session_source_run(session, &policy, action, payload);
}

/* Constructor authority comes from this actual OPERATION/CLOSE issuer. The
 * callback publishes its own retained NORMAL owner, never a BANK control. */
wl_evaluation_control_source_phase_result_t
wl_session_source_private_financier_birth(wl_session_t *session,
    wl_evaluation_control_source_action_fn action, void *payload)
{
    static const wl_evaluation_control_source_phase_policy_t policy = {
        208, 144, 80
    };
    return wl_session_source_run_birth(session, &policy, action, payload);
}

/* During an ordinary JOIN the generic OPERATION lane must finish before the
 * same lane can issue BOOT. STEP uses its admission-owned Normal account
 * across that switch. SNAPSHOT already owns a bound lexical Normal account.
 * Neither Source charges the application's Original. */
typedef struct {
    wl_session_source_finance_t *record;
    wl_evaluation_control_source_status_attempt_t observer;
} wl_session_source_join_birth_t;

#ifdef WL_SESSION_TEST_HOOKS
bool wl_session_test_join_birth_cancel;
#endif

static int
wl_session_source_join_birth_action(void *payload)
{
    wl_session_source_join_birth_t *birth = payload;
    wl_session_source_finance_t *record = birth->record;
#ifdef WL_SESSION_TEST_HOOKS
    if (wl_session_test_join_birth_cancel) {
        wl_session_test_join_birth_cancel = false;
        wl_evaluation_control_request_cancel(birth->observer.control);
    }
    if (wl_session_test_source_birth_entered)
        wl_session_test_source_birth_entered();
#endif
    wl_evaluation_control_lexical_finance_birth_result_t born =
        wl_evaluation_control_lexical_finance_birth_observed(record->limit,
            record,
            birth->observer.control, birth->observer.id);
    (void)wl_evaluation_control_extrema_grant_cut(birth->observer.control,
        birth->observer.id);
    if (born.protocol) return born.protocol;
    record->control = born.control;
    record->id = born.id;
    record->charged = 0;
    record->attached = true; record->active = record;
    return 0;
}

static int
wl_session_source_join_birth(wl_session_t *session,
    wl_session_source_finance_t *record,
    const wl_evaluation_control_source_phase_policy_t *policy,
    int *parent_refusal)
{
    wl_session_source_scope_t *scope = wl_session_source_scope;
    wl_session_source_join_birth_t birth = {.record = record};
    wl_evaluation_control_source_status_attempt_t *observer = &birth.observer;
    if (scope &&
        scope->session ==
        session) wl_session_source_reduce_cleanup_original(scope);
    if (!wl_session_source_operation_scope_owned(session)) return EINVAL;
    wl_session_source_reduce_cleanup_original(scope);
    wl_evaluation_control_t **slot =
        &scope->admission->ordinary_snapshot_reserve;
    if (scope->metadata_step) {
        if (!scope->observation_open || !*slot) return EINVAL;
        int prior = wl_session_source_classifier_tick(session);
        if (prior) {
            *parent_refusal = prior; return prior;
        }
        wl_session_source_reduce_cleanup_original(scope);
        wl_evaluation_control_attempt_begin_result_t begun;
        if (scope->reduce_cleanup_id) {
            wl_evaluation_control_extrema_replacement_t handoff = {
                .original = session->evaluation_control,
                .original_id = scope->reduce_cleanup_id
            };
            begun = wl_evaluation_control_extrema_reserve_begin(&handoff, *slot,
                    (const void *)slot);
        } else begun =
                wl_evaluation_control_private_source_begin_observed(*slot,
                    (const void *)slot);
        if (begun.protocol) return begun.protocol;
        *observer = (wl_evaluation_control_source_status_attempt_t){*slot,
                                                                    (const void
                                                                    *)slot,
                                                                    begun.
                                                                    attempt_id};
    } else {
        wl_session_source_reduce_cleanup_original(scope);
        const wl_session_source_snapshot_observation_t *binding =
            scope->snapshot_observation;
        if (!binding || binding->identity != binding ||
            binding->scope != scope ||
            !binding->record || binding->record->control != binding->control)
            return EINVAL;
        *observer =
            (wl_evaluation_control_source_status_attempt_t){binding->control,
                                                            binding->
                                                            record,
                                                            binding->record->id};
    }
    wl_session_source_reduce_cleanup_original(scope);
    wl_evaluation_control_extrema_grant_t loan;
    bool lent = wl_session_source_reduce_cleanup_loan(&loan, session,
            observer->control, observer->owner, observer->id);
    int rc = wl_evaluation_control_observe_attempt(observer->control,
            observer->id);
    if (lent) (void)wl_evaluation_control_extrema_grant_cut(loan.grant,
            loan.id);
    if (!rc) rc = wl_session_source_observation_end(scope);
    if (lent) (void)wl_evaluation_control_extrema_grant_cut(loan.grant,
            loan.id);
    if (!rc) rc = wl_evaluation_control_observe_attempt(observer->control,
                observer->id);
    if (!rc) {
        if (lent) (void)wl_evaluation_control_extrema_grant_cut(loan.grant,
                loan.id);
        wl_evaluation_control_source_early_result_t phase =
            wl_evaluation_control_source_bank_run_financed_constructor(
            scope->admission->source_bank,
            scope->lane, policy, wl_session_source_join_birth_action,
            &birth, observer);
        rc = phase.financial_result ? phase.financial_result :
            phase.first_called ? phase.first_result : EINVAL;
    }
    if (lent) (void)wl_evaluation_control_extrema_grant_cut(loan.grant,
            loan.id);
    int sampled = wl_evaluation_control_observe_attempt(observer->control,
            observer->id);
    if (!rc) rc = sampled;
    if (lent) (void)wl_evaluation_control_extrema_grant_cut(loan.grant,
            loan.id);
    if (record->active) (void)wl_evaluation_control_observe_attempt(
            record->control, record->id);
    if (lent) {
        (void)wl_evaluation_control_extrema_grant_cut(loan.grant, loan.id);
        wl_evaluation_control_extrema_grant_end(&loan);
    }
    if (scope->metadata_step) {
        wl_evaluation_control_report_t report;
        if (lent) {
            int result = wl_evaluation_control_finish_observe_original(*slot,
                    (const void *)slot,
                    observer->id, session->evaluation_control,
                    scope->reduce_cleanup_id);
            wl_session_source_reduce_cleanup_original(scope);
            if (wl_evaluation_control_report(*slot,
                &report) || report.result != result)
                wl_session_gate_fatal();
        } else {
            wl_evaluation_control_attempt_finish_result_t finished =
                wl_evaluation_control_finish_attempt(*slot, (const void *)slot,
                    observer->id,
                    0, 0);
            if (finished.protocol ||
                !finished.report_valid) wl_session_gate_fatal();
            report = finished.report;
        }
        wl_session_source_reduce_cleanup_original(scope);
        if (report.attempt_id != observer->id || report.consumed ||
            report.limit != 240) wl_session_gate_fatal();
        if (report.stop_reason && wl_evaluation_control_reset(*slot))
            wl_session_gate_fatal();
        if (!rc) rc = report.result;
    }
    wl_session_source_reduce_cleanup_original(scope);
    if (record->active) (void)wl_evaluation_control_observe_attempt(
            record->control, record->id);
    if (rc == WL_EVALUATION_CONTROL_CANCELLED ||
        rc == WL_EVALUATION_CONTROL_WORK_LIMIT)
        *parent_refusal = rc;
    wl_session_source_reduce_cleanup_original(scope);
    return rc;
}

int
wl_session_source_finance_start_observed(wl_session_t *session,
    wl_session_source_finance_t *record,
    const wl_evaluation_control_source_phase_policy_t *policy, uint64_t limit,
    int *parent_refusal)
{
    wl_session_source_scope_t *scope = wl_session_source_scope;
    if (scope && scope->session != session) scope = NULL;
    if (scope &&
        scope->reduce_cleanup_id) wl_session_source_reduce_cleanup_original(
            scope);

    if (parent_refusal) *parent_refusal = 0;
    if (!record || record->control || record->id || record->active
        || record->attached || !limit) return EINVAL;
    if (scope &&
        scope->reduce_cleanup_id) wl_session_source_reduce_cleanup_original(
            scope);
    record->limit = limit;
    int rc;
    if (parent_refusal) {
        rc = wl_session_source_classifier_tick(session);
        if (!rc) rc = wl_session_source_join_birth(session, record, policy,
                    parent_refusal);
        else if (rc == WL_EVALUATION_CONTROL_CANCELLED ||
            rc == WL_EVALUATION_CONTROL_WORK_LIMIT)
            *parent_refusal = rc;
    } else {
        wl_evaluation_control_source_phase_result_t result =
            wl_session_source_run_birth(session, policy,
                wl_session_source_finance_birth, record);
        rc = result.financial_result ? result.financial_result
            : !result.action_called ? EINVAL : result.action_result;
    }
    if (scope &&
        scope->reduce_cleanup_id) wl_session_source_reduce_cleanup_original(
            scope);
    if (rc) {
        (void)wl_session_source_finance_dispose(record);
        return rc;
    }

    if (record->active && scope &&
        session->source_reduce_candidate) {
        scope->reduce_finance_address = (uintptr_t)record;
        scope->reduce_finance_identity =
            wl_evaluation_control_identity(record->control);
        wl_session_source_reduce_cleanup_original(scope);
    }
    return 0;
}

int
wl_session_source_finance_start(wl_session_t *session,
    wl_session_source_finance_t *record,
    const wl_evaluation_control_source_phase_policy_t *policy, uint64_t limit)
{
    return wl_session_source_finance_start_observed(session, record, policy,
               limit, NULL);
}

#ifdef WL_SESSION_TEST_HOOKS
void (*wl_session_test_late_progress)(wl_evaluation_control_t *,
    uint64_t, unsigned, wl_session_source_finance_t *);
#endif

static void
wl_session_source_late_progress(wl_session_source_finance_t *record,
    wl_evaluation_control_t *grant, uint64_t id, unsigned point)
{
#ifdef WL_SESSION_TEST_HOOKS
    if (wl_session_test_late_progress)
        wl_session_test_late_progress(grant, id, point, record);
#else
    (void)record;
    (void)point;
#endif
    wl_evaluation_control_held_progress(grant, id);
}

static void
wl_session_source_held_progress(const wl_evaluation_control_held_t *held)
{
    if (held) wl_evaluation_control_held_progress(held->grant, held->id);
}

static inline int
wl_session_source_finance_charge_internal(wl_session_source_finance_t *record,
    uint64_t work, const wl_evaluation_control_held_t *held)
{
    WL_OBSERVATION_METER_MARK();
    /* Unsigned subtraction rejects zero and amounts above the quantum
     * in one comparison, keeping the address check inside the K3 cap. */
    if (!record || record->active != record || !record->control || !record->id
        || work - 1u >= WL_EVALUATION_CONTROL_QUANTUM) return EINVAL;
    wl_session_source_scope_t *scope = wl_session_source_scope;
    const wl_session_source_reduce_host_t *host =
        scope ? scope->reduce_host : NULL;
#ifdef WL_OBSERVATION_METER
    if (host && host->recursive && host->record == record &&
        !(host->native &&
        wl_evaluation_control_extrema_recursive_host_progress(host->native,
        host->native_id)))
        wl_evaluation_control_extrema_bridge_cut(
            scope->session->evaluation_control, scope->reduce_cleanup_id);
#endif
    if (host && host->record != record) host = NULL;
    bool related = scope && scope->reduce_cleanup_id &&
        (host ||
        (scope->reduce_finance_address == (uintptr_t)record &&
        scope->reduce_finance_identity ==
        wl_evaluation_control_identity(record->control)));
    if (related) wl_session_source_finance_progress(scope, host);
    wl_evaluation_control_extrema_parent_t parent;
    int rc;
    bool paid = related && host && host->native &&
        wl_evaluation_control_extrema_try_peer_charge(record->control,
            record->id, work,
            host->native, host->native_id, &rc);
    if (!paid) {
        if (related && wl_session_source_reduce_parent(scope, &parent)) {
            wl_evaluation_control_extrema_parent_cut(&parent);
            rc = wl_evaluation_control_extrema_parent_charge(record->control,
                    record->id,
                    work, &parent);
        } else {
            if (held) wl_session_source_late_progress(record, held->grant,
                    held->id, 3);
            rc = wl_evaluation_control_charge_attempt(record->control,
                    record->id, work);
        }
    }
    if (!rc) record->charged += work;
    if (held) wl_session_source_late_progress(record, held->grant, held->id, 4);
    if (related) wl_session_source_finance_progress(scope, host);
    return rc;
}

int
wl_session_source_finance_charge(wl_session_source_finance_t *record,
    uint64_t work)
{
    return wl_session_source_finance_charge_internal(record, work, NULL);
}

int
wl_session_source_finance_finish(wl_session_source_finance_t *record)
{
    if (!record || !record->control || !record->active || !record->attached
        || !record->id || !record->limit || record->charged > record->limit)
        return EINVAL;
    wl_session_source_scope_t *scope = wl_session_source_scope;
#ifdef WL_OBSERVATION_METER
    if (scope && scope->reduce_host && scope->reduce_host->recursive &&
        scope->reduce_host->record == record) {
        wl_evaluation_control_extrema_bridge_cut(
            scope->session->evaluation_control, scope->reduce_cleanup_id);
        wl_evaluation_control_extrema_host_record(record->control, record,
            record->id);
        if (!scope->reduce_host->native ||
            !wl_evaluation_control_extrema_recursive_host_progress(
                scope->reduce_host->native, scope->reduce_host->native_id))
            wl_evaluation_control_extrema_bridge_cut(
                scope->session->evaluation_control, scope->reduce_cleanup_id);
    }
#endif
    wl_evaluation_control_extrema_parent_t parent;
    bool related = scope && scope->reduce_cleanup_id &&
        ((scope->reduce_host && scope->reduce_host->record == record) ||
        (scope->reduce_finance_address == (uintptr_t)record &&
        scope->reduce_finance_identity ==
        wl_evaluation_control_identity(record->control)));
    wl_evaluation_control_extrema_gateway_record(record);
    if (related) wl_session_source_reduce_cleanup_original(scope);
    /* Sample after the record proof. The FINISH below also freezes a
     * stopped generation, including its original reason and consumed work. */
    if (record->observed_host)
        (void)wl_evaluation_control_observe_attempt(record->control,
            record->id);
    if (related) wl_session_source_reduce_cleanup_original(scope);
    bool observed = related && wl_session_source_reduce_parent(scope, &parent);
    if (observed) wl_evaluation_control_extrema_parent_cut(&parent);
    if (observed && parent.financial == record->control) observed = false;
#ifdef WL_OBSERVATION_METER
    if (related && scope->reduce_host && scope->reduce_host->recursive &&
        scope->reduce_host->record == record)
        wl_evaluation_control_extrema_bridge_cut(
            scope->session->evaluation_control, scope->reduce_cleanup_id);
#endif
    wl_evaluation_control_lexical_finance_finish_result_t finished =
        wl_evaluation_control_lexical_finance_finish_parent(record->control,
            record, sizeof(*record), record->id, record->limit,
            record->charged, observed ? &parent : NULL);
    if (record->ordinary_join) wl_session_source_join_parent_tail();
    if (!finished.finished) {
        if (record->ordinary_join && finished.protocol == EBUSY)
            record->ordinary_finish_busy = true;
        return finished.protocol ? finished.protocol : EINVAL;
    }
    if (observed) wl_evaluation_control_extrema_parent_cut(&parent);
    uint64_t id = record->id;
    record->active = NULL; record->id = 0;
    if (finished.protocol || finished.report.attempt_id != id
        || finished.report.limit != record->limit
        || finished.report.consumed != record->charged
        || finished.report.result != finished.result
        || finished.report.execution_status ||
        finished.report.cleanup_status) abort();
    if (record->ordinary_join)
        record->ordinary_stop = finished.result ==
            WL_EVALUATION_CONTROL_CANCELLED
            || finished.result == WL_EVALUATION_CONTROL_WORK_LIMIT;
    if (observed) wl_evaluation_control_extrema_parent_cut(&parent);
    /* The child has no live attempt after FINISH. Only the owning
     * actor can still sample the caller through report and disposal. */
    if (scope && scope->lane == WL_EVALUATION_CONTROL_SOURCE_OPERATION)
        wl_session_source_join_original_cut(scope->session, scope->admission);
    return finished.result;
}

int
wl_session_source_finance_retire_active_owned(
    wl_session_source_finance_t *record)
{
    if (!record || !record->control || !record->active || !record->attached
        || !record->id || !record->limit || record->charged > record->limit)
        return EINVAL;
    wl_evaluation_control_lexical_finance_result_t retired =
        wl_evaluation_control_lexical_finance_retire_active_owned(
        record->control,
        record, sizeof(*record), record->id, record->limit,
        record->charged);
    if (!retired.closed) return retired.protocol ? retired.protocol : EINVAL;
    record->control = NULL; record->attached = false;
    record->active = NULL; record->id = 0;
    return retired.result;
}

int
wl_session_source_finance_retire_status(wl_session_source_finance_t *record,
    const wl_session_source_status_owner_t *owner, uint64_t work)
{
    const wl_session_source_scope_t *scope = wl_session_source_scope;
    if (!scope || !owner || !record || owner->scope != scope
        || owner->record != record
        || owner->original != scope->session->evaluation_control)
        return EINVAL;
    int checkpoint = wl_evaluation_control_charge_attempt(record->control,
            record->id, 0);
    if (checkpoint) return checkpoint;
    bool observed = false;
    wl_evaluation_control_lexical_finance_result_t retired =
        wl_evaluation_control_lexical_finance_retire_status(
        record->control, record, sizeof(*record), record->id,
        record->limit, record->charged, work, owner->original,
        owner->original_id, &observed);
    if (!retired.closed) return retired.protocol ? retired.protocol : EINVAL;
    if (observed) {
        scope->admission->source_status_actor =
            wl_session_source_actor_current();
        scope->admission->source_status_attempt = owner->original_id;
    }
    record->control = NULL; record->attached = false;
    record->active = NULL; record->id = 0;
    return retired.result;
}

int
wl_session_source_finance_rebegin_held(wl_session_source_finance_t *record,
    wl_evaluation_control_t *grant, uint64_t id)
{
    if (!record || !record->control || !record->attached || record->active ||
        record->id)
        return EINVAL;
    const wl_session_source_scope_t *scope = wl_session_source_scope;
    bool tagged = scope && scope->reduce_cleanup_id && scope->reduce_host &&
        scope->reduce_host->record == record;
    if (tagged) wl_session_source_reduce_cleanup_original(scope);
    if (grant) wl_session_source_late_progress(record, grant, id, 1);
    int rc = wl_evaluation_control_begin_record(record->control, record,
            &record->id);
    if (grant) wl_session_source_late_progress(record, grant, id, 2);
    if (rc) {
        if (tagged) wl_session_source_reduce_cleanup_original(scope);
        return rc;
    }
#ifdef WL_OBSERVATION_METER
    if (tagged && scope->reduce_host->recursive)
        wl_evaluation_control_extrema_bridge_cut(
            scope->session->evaluation_control, scope->reduce_cleanup_id);
    if (tagged) {
        wl_evaluation_control_extrema_host_record(record->control, record,
            record->id);
        wl_session_source_reduce_cleanup_original(scope);
        wl_evaluation_control_extrema_host_record(record->control, record,
            record->id);
    }
    if (tagged && scope->reduce_host->recursive)
        wl_evaluation_control_extrema_bridge_cut(
            scope->session->evaluation_control, scope->reduce_cleanup_id);
#else
    if (tagged) wl_session_source_reduce_cleanup_original(scope);
#endif
    record->charged = 0; record->active = record;
    (void)wl_evaluation_control_extrema_recursive_progress(record->control,
        record->id);
    if (tagged) wl_session_source_reduce_cleanup_original(scope);
    return record->id ? 0 : EINVAL;
}

int
wl_session_source_finance_rebegin(wl_session_source_finance_t *record)
{
    return wl_session_source_finance_rebegin_held(record, NULL, 0);
}

static int
wl_session_source_finance_dispose_held(wl_session_source_finance_t *record,
    const wl_evaluation_control_held_t *held)
{
    if (!record || !record->control) return 0;
    int rc = record->active ? wl_session_source_finance_finish(record) : 0;
    if (record->active) return rc ? rc : EINVAL;
    wl_session_source_held_progress(held);
    if (record->ordinary_join) wl_session_source_join_parent_tail();
    wl_session_source_held_progress(held);
    if (record->attached) {
        int detached = wl_evaluation_control_detach(record->control, record);
        if (detached) return detached;
        record->attached = false;
    }
    wl_session_source_held_progress(held);
    if (record->ordinary_join) wl_session_source_join_parent_tail();
    wl_session_source_held_progress(held);
    wl_evaluation_control_release(record->control);
    record->control = NULL;
    return rc;
}

int
wl_session_source_finance_dispose(wl_session_source_finance_t *record)
{
    return wl_session_source_finance_dispose_held(record, NULL);
}

#ifdef WL_SESSION_TEST_HOOKS
void (*wl_session_test_k3_recovery_seal)(bool);
#endif

/* Restore the mandatory private body's original stable ownership. A failed
 * ordinary body's independently retained report remains on that allocation.
 * The next admission verifies exclusive references before reusing this one. */
int
wl_session_source_k3_recovery_store(wl_session_t *session,
    wl_session_source_finance_t *record, int refusal)
{
    wl_session_source_body_parked_t *spare =
        wl_session_source_k3_recovery_body(session);
    if (!spare || spare->control || !record->recovery_body ||
        !record->control || !record->attached) return EINVAL;
    wl_evaluation_control_t *control = record->control;
    wl_evaluation_control_report_t report;
#ifdef WL_SESSION_TEST_HOOKS
    if (!refusal && wl_session_test_k3_recovery_seal)
        wl_session_test_k3_recovery_seal(false);
#endif
    if (record->active) {
        wl_evaluation_control_lexical_finance_result_t sealed =
            wl_evaluation_control_lexical_finance_return_reserve(control,
                record,
                sizeof(*record), record->id, record->limit, record->charged,
                refusal == EBUSY ? 0 : refusal, (const void *)&spare->control);
        if (sealed.protocol || !sealed.closed ||
            !sealed.report_valid) return EINVAL;
        report = sealed.report;
    } else {
        /* FINISH already froze the checked generation before a later refusal. */
        if (wl_evaluation_control_report(control, &report) ||
            report.limit != record->limit ||
            report.consumed != record->charged ||
            report.execution_status || report.cleanup_status) return EINVAL;
        int rc = wl_evaluation_control_transfer(control, record,
                (const void *)&spare->control);
        if (rc) return rc;
    }
    /* A retained reference may latch a real stop after the last positive
    * charge. The private report owns it; the dispatched Native result
    * already belongs to its caller. A prior refusal must still match. */
    if (refusal != EBUSY && report.result != refusal &&
        (refusal || report.result != (int)report.stop_reason ||
        (report.stop_reason != WL_EVALUATION_CONTROL_CANCELLED &&
        report.stop_reason != WL_EVALUATION_CONTROL_WORK_LIMIT))) abort();
    spare->control = control;
    spare->identity = wl_evaluation_control_identity(control);
    spare->id = report.attempt_id;
    *record = (wl_session_source_finance_t){0};
#ifdef WL_SESSION_TEST_HOOKS
    if (!refusal && wl_session_test_k3_recovery_seal)
        wl_session_test_k3_recovery_seal(true);
#endif
    return 0;
}

/* Neither this lexical proof nor its preallocated subject is exposed to
 * Native. The actual caller must release its registered identity on return. */
static WL_SESSION_THREAD_LOCAL struct {
    const wl_session_source_scope_t *scope;
    const wl_session_source_finance_t *record;
    bool ordinary;
} wl_session_source_join_refused;
#ifdef WL_SESSION_TEST_HOOKS
void (*wl_session_test_exhausted_return)(const wl_session_source_finance_t *,
    const wl_evaluation_control_report_t *);
void (*wl_session_test_k3_return_receipt)(const wl_session_t *, uint64_t,
    const wl_evaluation_control_report_t *);
#endif
/* An actual synchronous host activation owns the saved record. This emergency
 * subject is attached at admission construction, cannot be exposed to Native
 * and consumes no new process identity on either STEP or SNAPSHOT. */
static int
wl_session_source_join_return_paid(wl_session_t *session,
    wl_session_source_finance_t *record, int refusal, uint64_t work,
    const wl_evaluation_control_held_t *held)
{
    wl_session_source_scope_t *scope = wl_session_source_scope;
    if (!wl_session_source_operation_scope_owned(session) ||
        !scope->admission ||
        !scope->admission->k3_failure_source) return EINVAL;
    wl_evaluation_control_t **owner = &scope->admission->k3_failure_source;
    wl_evaluation_control_t *reserve = *owner;
    if (record && (!record->control || record->control == reserve ||
        record->control == session->evaluation_control)) return EINVAL;
    if (record && refusal && refusal != EBUSY &&
        refusal != WL_EVALUATION_CONTROL_WORK_LIMIT &&
        refusal != WL_EVALUATION_CONTROL_CANCELLED) return EINVAL;
    if (record && !refusal && (record->active || record->recovery_body))
        return EINVAL;
    wl_session_source_held_progress(held);
    int rc = wl_evaluation_control_begin(reserve, (const void *)owner);
    if (rc) return rc;
    wl_session_source_held_progress(held);
    uint64_t id = wl_evaluation_control_active_attempt_id(reserve);
    int paid = wl_evaluation_control_charge_attempt(reserve, id, work);
    wl_session_source_held_progress(held);
    if (!paid && record) {
        if (record->recovery_body) {
            rc = wl_session_source_k3_recovery_store(session, record, refusal);
        } else if (!record->active) {
            /* FINISH already froze the exact private generation. */
            rc = wl_session_source_finance_dispose_held(record, held);
        } else {
            wl_evaluation_control_lexical_finance_result_t closed = refusal ==
                EBUSY
                ? wl_evaluation_control_lexical_finance_seal_paid(
                record->control, record,
                sizeof(*record), record->id, record->limit, record->charged)
                : wl_evaluation_control_lexical_finance_predispatch_refused_held
                (
                record->control,
                record, sizeof(*record), record->id, record->limit,
                record->charged, refusal, held);
            if (!closed.closed || !closed.report_valid) rc = EINVAL;
            else *record = (wl_session_source_finance_t){0};
        }
    }
    wl_session_source_held_progress(held);
    /* A held Native read does not observe this separate emergency
     * payment. Keep its generation live through its own final sample. */
    if (held) wl_evaluation_control_private_source_progress(owner, id);
    if (wl_evaluation_control_financier_finish_commit(reserve,
        (const void *)owner,
        id)) abort();
    wl_session_source_held_progress(held);
    wl_evaluation_control_report_t report;
    if (wl_evaluation_control_financier_report_owned(reserve,
        (const void *)owner, id,
        &report) ||
        report.attempt_id != id || report.result != paid ||
        report.limit != 256 ||
        report.consumed != (paid ? 0 : work) || report.execution_status ||
        report.cleanup_status) abort();
    wl_session_source_held_progress(held);
#ifdef WL_SESSION_TEST_HOOKS
    if (wl_session_test_k3_return_receipt)
        wl_session_test_k3_return_receipt(session,
            wl_evaluation_control_identity(reserve), &report);
#endif
    if (id == UINT64_MAX) {
        wl_session_source_failure_replace(scope->admission,
            held ? held->grant : NULL, held ? held->id : 0);
        wl_session_source_held_progress(held);
    }
    return paid ? paid : rc;
}

static int
wl_session_source_join_register_return(wl_session_t *session,
    wl_session_source_finance_t *record, int refusal,
    const wl_evaluation_control_held_t *held)
{
    if (!record || wl_session_source_join_refused.record) return EINVAL;
    bool ordinary = record->ordinary_join;
    int rc = wl_session_source_join_return_paid(session, record, refusal, 224,
            held);
    if (!rc) {
        wl_session_source_join_refused.scope = wl_session_source_scope;
        wl_session_source_join_refused.record = record;
        wl_session_source_join_refused.ordinary = ordinary;
    }
    return rc;
}

static int
wl_session_source_join_return_refusal_internal(wl_session_t *session,
    wl_session_source_finance_t *record, int refusal,
    const wl_evaluation_control_held_t *held)
{
    if (!refusal) return EINVAL;
    return wl_session_source_join_register_return(session, record, refusal,
               held);
}

/* A failed rebegin issued no generation. Authenticate the last successful
 * FINISH before transferring the remaining prices. Zero denotes disposal
 * of that inactive owner, never a synthetic stop on its frozen report. */
int
wl_session_source_join_return_exhausted(wl_session_t *session,
    wl_session_source_finance_t *record,
    const wl_evaluation_control_held_t *held)
{
    if (!session || !record || !record->ordinary_join ||
        !record->observed_host || record->preserved_body ||
        record->recovery_body || !record->control || !record->attached ||
        record->active || record->id || !record->limit) return EINVAL;
    wl_session_source_held_progress(held);
    wl_evaluation_control_report_t report;
    int rc = wl_evaluation_control_financier_report_owned(record->control,
            record, UINT64_MAX, &report);
    wl_session_source_held_progress(held);
    if (rc || report.limit != record->limit ||
        report.consumed != record->charged || report.result ||
        report.execution_status || report.cleanup_status ||
        report.stop_reason) return EINVAL;
    wl_session_source_held_progress(held);
#ifdef WL_SESSION_TEST_HOOKS
    if (wl_session_test_exhausted_return)
        wl_session_test_exhausted_return(record, &report);
#endif
    return wl_session_source_join_register_return(session, record, 0, held);
}

int
wl_session_source_join_return_refusal(wl_session_t *session,
    wl_session_source_finance_t *record, int refusal)
{
    return wl_session_source_join_return_refusal_internal(session, record,
               refusal, NULL);
}

void
wl_session_source_join_return_observe_held(wl_session_t *session,
    wl_session_source_finance_t *record,
    const wl_evaluation_control_held_t *held)
{
    if (!record || !record->active) return;
    if (wl_session_source_scope && wl_session_source_scope->session == session)
        wl_session_source_reduce_cleanup_original(wl_session_source_scope);
    wl_session_source_held_progress(held);
    int rc = wl_evaluation_control_observe_attempt(record->control, record->id);
    wl_session_source_held_progress(held);
    if (rc && wl_session_source_join_return_refusal_internal(session, record,
        rc, held)) abort();
    if (wl_session_source_scope && wl_session_source_scope->session == session)
        wl_session_source_reduce_cleanup_original(wl_session_source_scope);
}

void
wl_session_source_join_return_observe(wl_session_t *session,
    wl_session_source_finance_t *record)
{
    wl_session_source_join_return_observe_held(session, record, NULL);
}

static int
wl_session_source_join_return_work_internal(wl_session_t *session,
    const wl_session_source_finance_t *record, uint64_t work,
    const wl_evaluation_control_held_t *held)
{
    if (!record ||
        wl_session_source_join_refused.scope != wl_session_source_scope ||
        wl_session_source_join_refused.record != record || record->control ||
        (work != 48 && work != 72 && work != 96 && work != 157 &&
        !(wl_session_source_join_refused.ordinary &&
        (work == 80 || work == 81 || work == 126 || work == 170 ||
        work == 176 || work == 192)))) return EINVAL;
    return wl_session_source_join_return_paid(session, NULL, 0, work, held);
}

int
wl_session_source_join_return_work(wl_session_t *session,
    const wl_session_source_finance_t *record, uint64_t work)
{
    return wl_session_source_join_return_work_internal(session, record, work,
               NULL);
}

void
wl_session_source_join_return_price_held(wl_session_t *session,
    wl_session_source_finance_t *record, uint64_t work,
    const wl_evaluation_control_held_t *held)
{
    if (record->control) {
        int rc = wl_session_source_finance_charge_internal(record, work, held);
        if (!rc) return;
        if (wl_session_source_join_return_refusal_internal(session, record,
            rc, held)) abort();
    }
    /* The private payment failed or an earlier refusal already transferred
    * the work. Only the registered return owner may replace that price. */
    wl_session_source_held_progress(held);
    if (wl_session_source_join_return_work_internal(session, record, work,
        held)) abort();
}

void
wl_session_source_join_return_end(wl_session_t *session,
    const wl_session_source_finance_t *record)
{
    if (!record || wl_session_source_join_refused.record != record ||
        wl_session_source_join_refused.scope != wl_session_source_scope ||
        !wl_session_source_operation_scope_owned(session)) abort();
    wl_session_source_join_refused.ordinary = false;
    wl_session_source_join_refused.record = NULL;
    wl_session_source_join_refused.scope = NULL;
}

static bool
wl_session_source_close_storage(wl_session_t *session,
    wl_session_source_finance_t *record,
    wl_session_source_close_scope_t *scope)
{
    if (!session || !record || !scope) return false;
    uintptr_t r = (uintptr_t)record, s = (uintptr_t)scope,
        b = (uintptr_t)session;
    if (sizeof(*record) > UINTPTR_MAX - r || sizeof(*scope) > UINTPTR_MAX - s
        || sizeof(*session) > UINTPTR_MAX - b) return false;
    uintptr_t re = r + sizeof(*record), se = s + sizeof(*scope),
        be = b + sizeof(*session);
    return !(r < se && s < re) && !(r < be && b < re) && !(s < be && b < se);
}

typedef struct {
    wl_session_t *session;
    wl_session_source_finance_t *record;
    wl_session_source_close_scope_t *scope;
    const wl_evaluation_control_source_phase_policy_t *policy;
    uint64_t limit;
    bool bound;
} wl_session_source_checked_birth_t;

static int
wl_session_source_checked_birth(void *payload)
{
    wl_session_source_checked_birth_t *p = payload;
    wl_session_source_finance_t *record = p->record;
    wl_session_source_close_scope_t *scope = p->scope;
    if (!p->session || !record || !scope || !p->policy) return EINVAL;
    uintptr_t r = (uintptr_t)record, s = (uintptr_t)scope;
    uintptr_t b = (uintptr_t)p->session, q = (uintptr_t)p->policy;
    if (sizeof(*record) > UINTPTR_MAX - r || sizeof(*scope) > UINTPTR_MAX - s
        || sizeof(*p->session) > UINTPTR_MAX - b ||
        sizeof(*p->policy) > UINTPTR_MAX - q)
        return EINVAL;
    uintptr_t re = r + sizeof(*record), se = s + sizeof(*scope);
    uintptr_t be = b + sizeof(*p->session), qe = q + sizeof(*p->policy);
    if ((r < se && s < re) || (r < be && b < re) || (s < be && b < se)
        || (r < qe && q < re) || (s < qe && q < se)) return EINVAL;
    if (scope->identity) return EINVAL;
    if (record->control || record->id || record->active || record->attached
        || record->limit || record->charged || !p->limit) return EINVAL;
    wl_evaluation_control_lexical_finance_birth_result_t born =
        wl_evaluation_control_lexical_finance_birth_try(p->limit, record);
    if (born.protocol) return born.protocol;
    record->control = born.control; record->id = born.id;
    record->limit = p->limit; record->charged = 0;
    record->attached = true; record->active = record;
    scope->record = record; scope->session = p->session;
    scope->thread_cookie = &wl_session_thread_cookie;
    scope->control = record->control;
    scope->control_identity = born.identity;
    scope->limit = p->limit;
    scope->birth_phase = (wl_evaluation_control_source_phase_result_t){0};
    scope->result = (wl_session_source_finance_close_result_t){0};
    scope->pair_phase = (wl_evaluation_control_source_pair_result_t){0};
    scope->pair_complete = false;
    scope->identity = scope;
    p->bound = true;
    return 0;
}

int
wl_session_source_finance_start_checked(wl_session_t *session,
    wl_session_source_finance_t *record,
    const wl_evaluation_control_source_phase_policy_t *policy, uint64_t limit,
    wl_session_source_close_scope_t *scope)
{
    /* All record/scope field validation is behind the actual BANK CURRENT.
     * No uninitialized scope field beyond its initial marker is read here. */
    if (!record || !scope || !limit) return EINVAL;
    wl_session_source_checked_birth_t payload = {session, record, scope, policy,
                                                 limit, false};
    wl_evaluation_control_source_phase_result_t phase =
        wl_session_source_run(session,
            policy, wl_session_source_checked_birth, &payload);
    if (payload.bound) scope->birth_phase = phase;
    return phase.financial_result ? phase.financial_result
        : phase.action_called ? phase.action_result : EINVAL;
}

typedef struct {
    wl_session_source_checked_birth_t checked;
    int result;
    bool attempted;
} wl_session_source_checked_birth_early_t;

static int
wl_session_source_checked_birth_early(void *payload)
{
    wl_session_source_checked_birth_early_t *envelope = payload;
    wl_session_source_checked_birth_t *p = &envelope->checked;
    envelope->attempted = true;
    int rc = EINVAL;
    wl_session_source_finance_t *record = p->record;
    wl_session_source_close_scope_t *scope = p->scope;
    if (!p->session || !record || !scope || !p->policy) goto done;
    uintptr_t r = (uintptr_t)record, s = (uintptr_t)scope;
    uintptr_t b = (uintptr_t)p->session, q = (uintptr_t)p->policy;
    if (sizeof(*record) > UINTPTR_MAX - r || sizeof(*scope) > UINTPTR_MAX - s
        || sizeof(*p->session) > UINTPTR_MAX - b ||
        sizeof(*p->policy) > UINTPTR_MAX - q)
        goto done;
    uintptr_t re = r + sizeof(*record), se = s + sizeof(*scope);
    uintptr_t be = b + sizeof(*p->session), qe = q + sizeof(*p->policy);
    if ((r < se && s < re) || (r < be && b < re) || (s < be && b < se)
        || (r < qe && q < re) || (s < qe && q < se)) goto done;
    if (scope->identity) goto done;
    if (record->control || record->id || record->active || record->attached
        || record->limit || record->charged || !p->limit) goto done;
    wl_evaluation_control_lexical_finance_birth_result_t born =
        wl_evaluation_control_lexical_finance_fresh_birth_try(p->limit, record);
    if (born.protocol) {
        rc = born.protocol; goto done;
    }
    record->control = born.control; record->id = born.id;
    record->limit = p->limit; record->charged = 0;
    record->attached = true; record->active = record;
    scope->record = record; scope->session = p->session;
    scope->thread_cookie = &wl_session_thread_cookie;
    scope->control = record->control;
    scope->control_identity = born.identity;
    scope->limit = p->limit;
    scope->birth_phase = (wl_evaluation_control_source_phase_result_t){0};
    scope->result = (wl_session_source_finance_close_result_t){0};
    scope->pair_phase = (wl_evaluation_control_source_pair_result_t){0};
    scope->pair_complete = false;
    scope->identity = scope;
    p->bound = true;
    rc = 0;
done:
    envelope->result = rc;
    return rc;
}

static wl_evaluation_control_source_early_result_t
wl_session_source_run_birth_early(wl_session_t *session,
    const wl_evaluation_control_source_phase_policy_t *policy,
    wl_evaluation_control_source_action_fn action, void *payload,
    wl_session_source_status_owner_t *owner, uint64_t original_id)
{
    wl_session_source_scope_t *scope = wl_session_source_scope;
    if (!scope || scope->session != session || !session
        || !session->owns_operation_admission || !session->evaluation_control
        || scope->admission != session->operation_admission
        || !scope->admission
        || (scope->lane != WL_EVALUATION_CONTROL_SOURCE_OPERATION
        && scope->lane != WL_EVALUATION_CONTROL_SOURCE_CLOSE))
        return (wl_evaluation_control_source_early_result_t){
                   .protocol = EINVAL, .financial_result = EINVAL
        };
    int ending = wl_session_source_observation_end(scope);
    if (ending) return (wl_evaluation_control_source_early_result_t){.
                                                                     financial_result
                                                                         =
                                                                         ending};
    if (owner) {
        if (!session->owns_evaluation_control
            || !scope->metadata_step
            || scope->metadata_mode != WL_SESSION_SOURCE_METADATA_NONE
            || scope->lane != WL_EVALUATION_CONTROL_SOURCE_OPERATION
            || session->source_c1_admission || !original_id)
            return (wl_evaluation_control_source_early_result_t){
                       .financial_result = EINVAL
            };
        *owner = (wl_session_source_status_owner_t){
            scope, payload, session->evaluation_control, original_id
        };
        if (scope->admission->source_status_attempt == original_id
            && wl_session_source_actor_current_equal(
                scope->admission->source_status_actor)) {
            wl_session_source_status_observe(session, scope->admission);
            scope->admission->source_status_attempt = 0;
            const wl_evaluation_control_source_status_attempt_t original = {
                session->evaluation_control, scope->admission, original_id
            };
            return wl_evaluation_control_source_bank_run_status_constructor(
                scope->admission->source_bank, scope->lane, policy, action,
                payload, &original);
        }
    }
    return wl_evaluation_control_source_bank_run_lexical_constructor_early(
        scope->admission->source_bank, scope->lane, policy, action, payload);
}

int
wl_session_source_finance_start_early(wl_session_t *session,
    wl_session_source_finance_t *record,
    const wl_evaluation_control_source_phase_policy_t *policy, uint64_t limit,
    wl_session_source_status_owner_t *owner, uint64_t original_id)
{
    if (!record || record->control || record->id || record->active
        || record->attached || !limit) return EINVAL;
    record->limit = limit;
    wl_session_source_status_progress(session);
    wl_evaluation_control_source_early_result_t result =
        wl_session_source_run_birth_early(session, policy,
            wl_session_source_finance_birth, record, owner, original_id);
    int rc = result.financial_result ? result.financial_result
        : !result.first_called ? EINVAL : result.first_result;
    if (rc) (void)wl_session_source_finance_dispose(record);
    return rc;
}

wl_session_source_checked_birth_outcome_t
wl_session_source_finance_start_checked_early(wl_session_t *session,
    wl_session_source_finance_t *record,
    const wl_evaluation_control_source_phase_policy_t *policy, uint64_t limit,
    wl_session_source_close_scope_t *scope)
{
    wl_session_source_checked_birth_outcome_t result = {
        .phase = {.protocol = EINVAL, .financial_result = EINVAL}
    };
    if (!record || !scope || !limit) return result;
    wl_session_source_checked_birth_early_t payload = {
        .checked = {session, record, scope, policy, limit, false}
    };
    result.phase = wl_session_source_run_birth_early(session, policy,
            wl_session_source_checked_birth_early, &payload, NULL, 0);
    result.birth_attempted = payload.attempted;
    result.birth_result = payload.result;
    result.bound = payload.checked.bound;
    if (result.bound) scope->birth_phase =
            (wl_evaluation_control_source_phase_result_t){
            result.phase.financial_result, result.phase.first_result,
            result.phase.first_called
        };
    return result;
}

static int
wl_session_source_close_scope_prove(wl_session_t *session,
    wl_session_source_finance_t *record, wl_session_source_close_scope_t *scope)
{
    if (!wl_session_source_close_storage(session, record, scope)) return EINVAL;
    if (scope->identity != scope || scope->record != record ||
        scope->session != session)
        return EINVAL;
    if (scope->thread_cookie != &wl_session_thread_cookie) return EBUSY;
    if (scope->result.closed)
        return !record->control && !record->id && !record->active &&
               !record->attached
               && !scope->control ? 0 : EINVAL;
    if (!record->control || record->control != scope->control ||
        !record->attached
        || record->limit != scope->limit ||
        !scope->control_identity) return EINVAL;
    return 0;
}

static wl_evaluation_control_lexical_finance_expectation_t
wl_session_source_close_expectation(wl_session_source_finance_t *record,
    wl_session_source_close_scope_t *scope)
{
    return (wl_evaluation_control_lexical_finance_expectation_t){
               .owner = record, .scope = scope,
               .owner_bytes = sizeof(*record), .scope_bytes = sizeof(*scope),
               .identity = scope->control_identity, .limit = scope->limit,
               .id = record->id, .charged = record->charged,
               .active = record->active != NULL,
    };
}

static int
wl_session_source_close_actual(wl_session_source_close_scope_t *scope)
{
    wl_session_source_finance_t *record = scope->record;
    wl_evaluation_control_lexical_finance_expectation_t e =
        wl_session_source_close_expectation(record, scope);
    wl_evaluation_control_lexical_finance_result_t closed =
        wl_evaluation_control_lexical_finance_close_checked(record->control,
            &e);
    if (closed.protocol) return closed.protocol;
    if (!closed.closed || !closed.report_valid) return EINVAL;
    /* No callback or refusing operation separates physical financial free
     * from invalidation of both lexical pointers and the applied journal. */
    record->control = NULL; record->id = 0;
    record->active = NULL; record->attached = false;
    scope->control = NULL;
    scope->result.source_result = closed.result;
    scope->result.checkpoint_result = closed.checkpoint_result;
    scope->result.applied = scope->result.closed = true;
    return closed.result;
}

static int
wl_session_source_close_action(void *payload)
{
    /* close_owned proved this original-address lexical pair immediately
     * before synchronous BANK entry. Its prefix invokes no external action
     * and cannot change this private scope. The core still revalidates all
     * actual owner/ref/generation/alias state before its financial poll. */
    return wl_session_source_close_actual(payload);
}

wl_session_source_finance_close_result_t
wl_session_source_finance_close_owned(wl_session_t *session,
    wl_session_source_finance_t *record, wl_session_source_close_scope_t *scope)
{
    wl_session_source_finance_close_result_t out = {0};
    out.protocol = wl_session_source_close_scope_prove(session, record, scope);
    if (out.protocol) return out;
    if (scope->result.closed) return scope->result;
    static const wl_evaluation_control_source_phase_policy_t policy = {208, 144,
                                                                       80};
    wl_evaluation_control_source_phase_result_t phase =
        wl_session_source_run(session,
            &policy, wl_session_source_close_action, scope);
    if (!phase.action_called) {
        /* No BANK activation/context is retained. Authenticate the genuine
         * private pair before its saved0; arbitrary inputs cannot poll it. */
        wl_evaluation_control_lexical_finance_expectation_t e =
            wl_session_source_close_expectation(record, scope);
        out.protocol =
            wl_evaluation_control_lexical_finance_prove_checked(record->control,
                &e);
        if (out.protocol) return out;
        int checkpoint = record->active
            ? wl_evaluation_control_charge_attempt(record->control, record->id,
                0) : 0;
        int rc = wl_session_source_close_actual(scope);
        if (!scope->result.closed) {
            out.protocol = rc; return out;
        }
        if (checkpoint) scope->result.checkpoint_result = checkpoint;
    }
    if (scope->result.closed) {
        scope->result.phase = phase;
        return scope->result;
    }
    /* Strict invalid-input refusal leaves the real owner intact. Proper
     * paired private births cannot acquire a foreign owner or extra ref. */
    out.phase = phase;
    out.protocol = phase.action_called ? phase.action_result : EINVAL;
    return out;
}

static wl_evaluation_control_source_pair_result_t
wl_session_source_run_pair(wl_session_t *session,
    const wl_evaluation_control_source_pair_policy_t *policy,
    wl_evaluation_control_source_action_fn first, void *first_payload,
    wl_evaluation_control_source_action_fn second, void *second_payload)
{
    wl_session_source_scope_t *scope = wl_session_source_scope;
    if (!session || !scope || scope->session != session
        || scope->admission != session->operation_admission
        || !session->owns_operation_admission
        || (scope->lane != WL_EVALUATION_CONTROL_SOURCE_OPERATION
        && scope->lane != WL_EVALUATION_CONTROL_SOURCE_CLOSE))
        return (wl_evaluation_control_source_pair_result_t){EINVAL, 0, 0, false,
                                                            false};
    int ending = wl_session_source_observation_end(scope);
    if (ending) return (wl_evaluation_control_source_pair_result_t){.
                                                                    financial_result
                                                                        = ending};
    return wl_evaluation_control_source_bank_run_lexical_pair(
        scope->admission->source_bank, scope->lane, policy,
        first, first_payload, second, second_payload);
}

wl_session_source_finance_pair_result_t
wl_session_source_finance_close_then_metadata(wl_session_t *session,
    wl_session_source_finance_t *record, wl_session_source_close_scope_t *scope,
    wl_evaluation_control_source_action_fn metadata, void *payload)
{
    wl_session_source_finance_pair_result_t out = {0};
    out.protocol = wl_session_source_close_scope_prove(session, record, scope);
    if (out.protocol) return out;
    if (!metadata || payload == scope || payload == record) {
        out.protocol = EINVAL; return out;
    }
    if (scope->result.closed) {
        out.close = scope->result;
        if (!scope->pair_complete) {
            out.protocol = EINVAL; return out;
        }
        out.phase = scope->pair_phase;
        return out;
    }
    static const wl_evaluation_control_source_pair_policy_t policy = {208, 144,
                                                                      144, 80};
    wl_evaluation_control_source_pair_result_t phase =
        wl_session_source_run_pair(session,
            &policy, wl_session_source_close_action, scope, metadata, payload);
    if (!phase.first_called) {
        /* No expired pair context is resumed. The original birth provenance
        * and exact core owner authorize only mandatory financial unwind. */
        wl_evaluation_control_lexical_finance_expectation_t e =
            wl_session_source_close_expectation(record, scope);
        out.protocol =
            wl_evaluation_control_lexical_finance_prove_checked(record->control,
                &e);
        if (out.protocol) return out;
        int checkpoint = record->active
            ? wl_evaluation_control_charge_attempt(record->control, record->id,
                0) : 0;
        int rc = wl_session_source_close_actual(scope);
        if (!scope->result.closed) {
            out.protocol = rc; return out;
        }
        if (checkpoint) scope->result.checkpoint_result = checkpoint;
    }
    if (!scope->result.closed) {
        out.phase = phase;
        out.protocol = phase.first_called ? phase.first_result : EINVAL;
        return out;
    }
    scope->result.phase = (wl_evaluation_control_source_phase_result_t){
        phase.financial_result, phase.first_result, phase.first_called
    };
    scope->pair_phase = phase;
    scope->pair_complete = true;
    out.close = scope->result; out.phase = phase;
    return out;
}

static bool
wl_session_source_final_issuer(wl_session_t *session)
{
    const wl_session_source_scope_t *issuer = wl_session_source_scope;
    return session && issuer && issuer->session == session
           && issuer->admission &&
           issuer->admission == session->operation_admission
           && session->owns_operation_admission && session->evaluation_control
           && (issuer->lane == WL_EVALUATION_CONTROL_SOURCE_OPERATION
           || issuer->lane == WL_EVALUATION_CONTROL_SOURCE_CLOSE);
}

#ifdef WL_SESSION_TEST_HOOKS

int
wl_session_test_source_early_report(wl_session_t *session,
    wl_evaluation_control_report_t *out)
{
    wl_session_source_scope_t *scope = wl_session_source_scope;
    if (!scope || !session || scope->session != session ||
        !session->owns_operation_admission
        || !session->evaluation_control || !scope->admission
        || scope->admission != session->operation_admission
        || (scope->lane != WL_EVALUATION_CONTROL_SOURCE_OPERATION
        && scope->lane != WL_EVALUATION_CONTROL_SOURCE_CLOSE)) return EINVAL;
    return wl_evaluation_control_test_source_early_report(
        scope->admission->source_bank,
        scope->lane, out);
}

static int
wl_session_test_source_quiescent_reset_cancel(wl_session_t *session,
    wl_evaluation_control_report_t *report, bool require_pending, bool reset)
{
    if (!session || !report || !session->owns_operation_admission
        || !session->evaluation_control || !session->operation_admission)
        return EINVAL;
    wl_session_admission_t *admission = session->operation_admission;
    if (wl_session_admission_lock(admission)) return EIO;
    int rc = EBUSY;
    if ((!reset || (!admission->source_ticket.kind &&
        !admission->parked_subject))
        && !admission->closing &&
        !admission->active_operations
        && (!require_pending || admission->controlled_step_pending) &&
        !admission->exclusive_attempt) {
        rc = wl_evaluation_control_test_source_early_report(
            admission->source_bank,
            WL_EVALUATION_CONTROL_SOURCE_OPERATION, report);
        if (!rc &&
            reset) rc = wl_evaluation_control_test_source_final_reset_cancel(
                admission->source_bank,
                WL_EVALUATION_CONTROL_SOURCE_OPERATION);
    }
    wl_session_checked_unlock(admission);
    return rc;
}

int
wl_session_test_source_completed_ack_report(wl_session_t *session,
    wl_evaluation_control_report_t *report, bool reset)
{
    return wl_session_test_source_quiescent_reset_cancel(session, report, false,
               reset);
}

int
wl_session_test_source_pending_reset_cancel(wl_session_t *session,
    wl_evaluation_control_report_t *report)
{
    return wl_session_test_source_quiescent_reset_cancel(session, report, true,
               true);
}

int
wl_session_test_source_pending_report(wl_session_t *session,
    wl_evaluation_control_report_t *report)
{
    return wl_session_test_source_quiescent_reset_cancel(session, report, true,
               false);
}

int
wl_session_test_source_ready_context_rejections(wl_session_t *session,
    bool live)
{
    wl_session_admission_t *admission = session->operation_admission;
    if (wl_session_admission_lock(admission)) return EIO;
    bool expected = (admission->parked_subject != NULL) == live;
    wl_evaluation_control_source_context_t copied = admission->parked_ready;
    copied.identity = &copied;
    wl_evaluation_control_source_context_t out = {0};
    wl_evaluation_control_source_context_t *parked = &admission->parked_ready;
    int rc = wl_evaluation_control_source_metadata_attach_issued_ready(
        admission->source_bank, live ? &copied : parked, &out);
    if (!expected || rc != EINVAL || out.identity) abort();
    if (live) {
        wl_evaluation_control_source_bank_t *other = NULL;
        if (wl_evaluation_control_source_bank_create(&other)) abort();
        rc = wl_evaluation_control_source_metadata_attach_issued_ready(other,
                parked, &out);
        int foreign = (admission->parked_kind == WL_SESSION_SOURCE_PARKED_BIND
            || admission->parked_kind ==
            WL_SESSION_SOURCE_PARKED_ORIGINAL_ENTRY) ?
            EBUSY : EINVAL;
        if (rc != foreign || out.identity
            || wl_evaluation_control_source_bank_destroy(&other)) abort();
    }
    wl_session_checked_unlock(admission);
    return 0;
}

int
wl_session_test_source_unstarted_reset_cancel(wl_session_t *session,
    wl_evaluation_control_report_t *report)
{
    return wl_session_test_source_quiescent_reset_cancel(session, report, false,
               true);
}

static int
wl_session_test_source_parked_reset(wl_session_t *session,
    wl_evaluation_control_report_t *report, bool guard)
{
    if (!session || !report || !session->owns_operation_admission
        || !session->evaluation_control || !session->operation_admission)
        return EINVAL;
    wl_session_admission_t *admission = session->operation_admission;
    if (wl_session_admission_lock(admission)) return EIO;
    int rc = EBUSY;
    if (admission->closing && admission->close_phase == WL_SESSION_CLOSE_PARKED
        && !admission->close_owner && !admission->active_operations
        && !admission->exclusive_attempt && admission->source_bank) {
        unsigned lane = guard ? WL_EVALUATION_CONTROL_SOURCE_OPERATION :
            WL_EVALUATION_CONTROL_SOURCE_CLOSE;
        rc = wl_evaluation_control_test_source_early_report(
            admission->source_bank, lane, report);
        if (!rc) rc = wl_evaluation_control_test_source_final_reset_cancel(
                admission->source_bank, lane);
    }
    wl_session_checked_unlock(admission);
    return rc;
}

int
wl_session_test_source_parked_close_reset_cancel(wl_session_t *session,
    wl_evaluation_control_report_t *report)
{
    return wl_session_test_source_parked_reset(session, report, false);
}

int
wl_session_test_source_close_guard_reset(wl_session_t *session,
    wl_evaluation_control_report_t *report)
{
    return wl_session_test_source_parked_reset(session, report, true);
}

int
wl_session_test_source_final_reset_cancel(wl_session_t *session)
{
    if (!wl_session_source_final_issuer(session)) return EINVAL;
    const wl_session_source_scope_t *issuer = wl_session_source_scope;
    return wl_evaluation_control_test_source_final_reset_cancel(
        issuer->admission->source_bank, issuer->lane);
}
#endif

static wl_session_source_final_close_value_t
wl_session_source_final_close_value(
    wl_session_source_finance_close_result_t closed)
{
    return (wl_session_source_final_close_value_t){
               closed.protocol, closed.source_result, closed.checkpoint_result,
               closed.applied, closed.closed
    };
}

wl_session_source_final_pair_result_t
wl_session_source_finance_close_then_final_metadata(wl_session_t *session,
    wl_session_source_finance_t *record, wl_session_source_close_scope_t *scope,
    wl_evaluation_control_source_action_fn metadata, void *payload,
    size_t payload_bytes,
    void *journal, size_t journal_bytes)
{
    wl_session_source_final_pair_result_t out = {0};
    if (!wl_session_source_final_issuer(session)) {
        out.protocol = EINVAL; return out;
    }
    out.protocol = wl_session_source_close_scope_prove(session, record, scope);
    if (out.protocol) return out;
    if (scope->result.closed) {
        out.protocol = EALREADY; return out;
    }
    if (!metadata || !payload || !payload_bytes || !journal || !journal_bytes) {
        out.protocol = EINVAL; return out;
    }
    static const wl_evaluation_control_source_pair_policy_t policy = {208, 144,
                                                                      144, 80};
    wl_evaluation_control_source_final_pair_geometry_t geometry = {
        .session = {session, sizeof(*session)},
        .record = {record, sizeof(*record)}, .scope = {scope, sizeof(*scope)},
        .payload = {payload, payload_bytes},
        .journal = {journal, journal_bytes},
        .source_control = record->control,
        .source_expectation = wl_session_source_close_expectation(record, scope)
    };
    wl_session_source_scope_t *issuer = wl_session_source_scope;
    int ending = wl_session_source_observation_end(issuer);
    if (ending) out.phase.financial_result = ending;
    else out.phase = wl_evaluation_control_source_bank_run_lexical_pair_final(
            issuer->admission->source_bank, issuer->lane, &policy, &geometry,
            wl_session_source_close_action, metadata);
    if (!out.phase.first_called) {
        /* This distinct event closes only the genuine original financial
         * owner. It never rewrites the original pair's call or phase bits. */
        wl_evaluation_control_lexical_finance_expectation_t expected =
            wl_session_source_close_expectation(record, scope);
        out.protocol =
            wl_evaluation_control_lexical_finance_prove_checked(record->control,
                &expected);
        if (out.protocol) return out;
        int checkpoint = record->active
            ? wl_evaluation_control_charge_attempt(record->control, record->id,
                0) : 0;
        out.mandatory_unwind_called = true;
        int closed = wl_session_source_close_actual(scope);
        if (scope->result.closed) {
            if (checkpoint) scope->result.checkpoint_result = checkpoint;
            out.mandatory_unwind =
                wl_session_source_final_close_value(scope->result);
        } else {
            out.mandatory_unwind.protocol = closed ? closed : EINVAL;
            out.protocol = out.mandatory_unwind.protocol;
            return out;
        }
        if (out.phase.first_result) out.protocol = out.phase.first_result;
    }
    if (!scope->result.closed || record->control || record->id || record->active
        || record->attached || scope->control) {
        out.protocol = out.phase.first_called && out.phase.first_result
            ? out.phase.first_result : EINVAL;
        return out;
    }
    out.close = wl_session_source_final_close_value(scope->result);
    return out;
}

wl_evaluation_control_source_final_result_t
wl_session_source_final_metadata(wl_session_t *session,
    const wl_evaluation_control_source_phase_policy_t *policy,
    wl_evaluation_control_source_action_fn metadata, void *payload,
    size_t payload_bytes,
    void *journal, size_t journal_bytes)
{
    if (!wl_session_source_final_issuer(session) || !policy || !metadata
        || !payload || !payload_bytes || !journal || !journal_bytes)
        return (wl_evaluation_control_source_final_result_t){.financial_result =
                                                                 EINVAL};
    const wl_evaluation_control_source_final_geometry_t geometry = {
        .session = {session, sizeof(*session)},
        .payload = {payload, payload_bytes}, .journal = {journal, journal_bytes}
    };
    wl_session_source_scope_t *issuer = wl_session_source_scope;
    int ending = wl_session_source_observation_end(issuer);
    if (ending) return (wl_evaluation_control_source_final_result_t){.
                                                                     financial_result
                                                                         =
                                                                         ending};
    return wl_evaluation_control_source_bank_run_lexical_final(
        issuer->admission->source_bank, issuer->lane, policy, &geometry,
        metadata);
}

typedef struct {
    wl_session_source_finance_t *record;
    wl_session_source_close_scope_t *scope;
    wl_evaluation_control_t *control;
    wl_evaluation_control_lexical_finance_expectation_t expected;
    int protocol;
} wl_session_source_early_close_context_t;

static int
wl_session_source_early_close_action(void *payload)
{
    wl_session_source_early_close_context_t *p = payload;
#ifdef WL_SESSION_TEST_HOOKS
    if (wl_evaluation_control_test_source_close_cancel_at ==
        WL_EVALUATION_CONTROL_TEST_SOURCE_CLOSE_PHYSICAL) {
        wl_evaluation_control_test_source_close_cancel_at = 0;
        wl_evaluation_control_request_cancel(p->control);
    }
#endif
    wl_evaluation_control_lexical_finance_result_t closed =
        wl_evaluation_control_lexical_finance_close_checked(p->control,
            &p->expected);
    p->protocol = closed.protocol;
    if (closed.protocol) return closed.protocol;
    if (!closed.closed || !closed.report_valid) {
        p->protocol = EINVAL; return EINVAL;
    }
    /* Physical financial free -> original-address invalidation, no refusal. */
    p->record->control = NULL; p->record->id = 0;
    p->record->active = NULL; p->record->attached = false;
    p->scope->control = NULL;
    p->scope->result.source_result = closed.result;
    p->scope->result.checkpoint_result = closed.checkpoint_result;
    p->scope->result.applied = p->scope->result.closed = true;
    return closed.result;
}

wl_session_source_finance_close_early_result_t
wl_session_source_finance_close_early_owned(wl_session_t *session,
    wl_session_source_finance_t *record, wl_session_source_close_scope_t *scope)
{
    wl_session_source_finance_close_early_result_t out = {0};
    if (!wl_session_source_final_issuer(session)) {
        out.protocol = EINVAL; return out;
    }
    out.protocol = wl_session_source_close_scope_prove(session, record, scope);
    if (out.protocol) return out;
    if (scope->result.closed) {
        out.close = scope->result; return out;
    }
    if (!record->active || !record->id ||
        record->control == session->evaluation_control){
        out.protocol = EINVAL; return out;
    }
    wl_evaluation_control_lexical_finance_checkpoint_result_t checked =
        wl_evaluation_control_lexical_finance_checkpoint_owned(record->control,
            record, sizeof(*record), scope->control_identity, record->id,
            record->limit, record->charged);
    out.protocol = checked.protocol; out.owner_checked = checked.checked;
    out.authorizer_result = checked.checkpoint_result;
    if (checked.protocol || !checked.checked) return out;
    wl_session_source_early_close_context_t context = {
        .record = record, .scope = scope, .control = record->control,
        .expected = wl_session_source_close_expectation(record, scope)
    };
    wl_evaluation_control_source_close_borrow_t borrow = {
        context.control, context.expected.id, context.expected.identity
    };
    wl_session_source_scope_t *issuer = wl_session_source_scope;
    static const wl_evaluation_control_source_phase_policy_t policy = {208, 144,
                                                                       80};
    int ending = wl_session_source_observation_end(issuer);
    if (ending) out.phase.phase.financial_result = ending;
    else out.phase = wl_evaluation_control_source_bank_run_lexical_close_early(
            issuer->admission->source_bank, issuer->lane, &policy, &borrow,
            wl_session_source_early_close_action, &context);
    out.protocol = out.phase.protocol;
    if (!out.phase.phase.first_called) {
        /* The authentic private pair was never lent or mutated. This second
         * actual completion handoff precedes strict physical retirement. */
#ifdef WL_SESSION_TEST_HOOKS
        if (wl_evaluation_control_test_source_close_cancel_at ==
            WL_EVALUATION_CONTROL_TEST_SOURCE_CLOSE_COMPLETION) {
            wl_evaluation_control_test_source_close_cancel_at = 0;
            wl_evaluation_control_request_cancel(context.control);
        }
#endif
        out.completion_called = true;
        out.completion_result = wl_evaluation_control_charge_attempt(
            context.control, context.expected.id, 0);
        out.mandatory_unwind_called = true;
        (void)wl_session_source_early_close_action(&context);
    }
    if (!scope->result.closed) {
        out.protocol = context.protocol ? context.protocol : EINVAL;
        out.close = scope->result;
        out.close.protocol = out.protocol;
        return out;
    }
    scope->result.phase = (wl_evaluation_control_source_phase_result_t){
        out.phase.phase.financial_result, out.phase.phase.first_result,
        out.phase.phase.first_called
    };
    out.close = scope->result;
    return out;
}

#undef WL_SESSION_THREAD_LOCAL

static void
wl_session_gate_fatal(void)
{
    abort();
}

static void
wl_session_checked_unlock(wl_session_admission_t *admission)
{
#ifdef WL_SESSION_TEST_HOOKS
    if (wl_session_fail_next_admission_unlock) {
        wl_session_fail_next_admission_unlock = false;
        wl_session_gate_fatal();
    }
#endif
    if (wl_mutex_unlock(&admission->mutex))
        wl_session_gate_fatal();
}

static int
wl_session_admission_lock(wl_session_admission_t *admission)
{
#ifdef WL_SESSION_TEST_HOOKS
    if (wl_session_fail_next_admission_lock) {
        wl_session_fail_next_admission_lock = false;
        return -1;
    }
#endif
    return wl_mutex_lock(&admission->mutex);
}

#ifdef WL_SESSION_TEST_HOOKS
void
wl_session_testhook_fail_next_admission_lock(void)
{
    wl_session_fail_next_admission_lock = true;
}

void
wl_session_testhook_fail_next_admission_unlock(void)
{
    wl_session_fail_next_admission_unlock = true;
}
#endif

static wl_session_admission_t *
wl_session_admission_create(void)
{
    wl_session_admission_t *admission =
        (wl_session_admission_t *)calloc(1, sizeof(*admission));
    if (!admission)
        return NULL;
    if (wl_mutex_init(&admission->mutex) != 0) {
        free(admission);
        return NULL;
    }
    if (wl_cond_init(&admission->idle) != 0) {
        wl_mutex_destroy(&admission->mutex);
        free(admission);
        return NULL;
    }
    return admission;
}

/* The permanent admission slot is the owner of both lifecycle
 * generations. Neither the backend nor Original grants permission.
 * A parked CLOSE may already have retired its BANK. Reuse the
 * independent attachment until its last generation has settled. */
static void
wl_session_lifecycle_finish(wl_session_lifecycle_t *owner, bool paid)
{
    if (!owner->control) return;
    wl_evaluation_control_held_progress(owner->control, owner->id);
    wl_evaluation_control_report_t report;
    if (wl_evaluation_control_financier_finish_report(owner->control, owner,
        owner->id, &report) || report.attempt_id != owner->id ||
        report.limit != WL_EVALUATION_CONTROL_SOURCE_OBSERVATION_WORK ||
        report.consumed != (paid ? report.limit : 0) ||
        report.execution_status || report.cleanup_status ||
        report.result != (int)report.stop_reason) wl_session_gate_fatal();
#ifdef WL_SESSION_TEST_HOOKS
    if (wl_session_test_lifecycle_event)
        wl_session_test_lifecycle_event(4, owner->control, &report);
#endif
}

static int
wl_session_lifecycle_arm(wl_session_lifecycle_t *owner)
{
    if (owner->control) {
        wl_evaluation_control_attempt_begin_result_t next =
            wl_evaluation_control_private_financier_rebegin(owner->control,
                owner, owner->identity, owner->id,
                WL_EVALUATION_CONTROL_SOURCE_OBSERVATION_WORK);
        if (next.protocol) {
            /* Only exact, inactive, exclusively held exhaustion admits a
             * successor. Keep the settled attachment on any failed claim. */
            if (next.protocol != EOVERFLOW || owner->id != UINT64_MAX)
                return next.protocol;
            wl_session_lifecycle_t replacement =
                wl_evaluation_control_lexical_finance_fresh_birth_try(
                WL_EVALUATION_CONTROL_SOURCE_OBSERVATION_WORK, owner);
            if (replacement.protocol) return replacement.protocol;
            wl_evaluation_control_t *old = owner->control;
            *owner = replacement;
            wl_evaluation_control_held_progress(owner->control, owner->id);
            if (wl_evaluation_control_detach(old,
                owner)) wl_session_gate_fatal();
            wl_evaluation_control_release(old);
        } else owner->id = next.attempt_id;
    } else {
        /* As with Snapshot funding, a lost identity claim has no
        * generation and cannot pay for any part of this call. */
        do {
            *owner = wl_evaluation_control_lexical_finance_fresh_birth_try(
                WL_EVALUATION_CONTROL_SOURCE_OBSERVATION_WORK, owner);
        } while (owner->protocol == EAGAIN);
        if (owner->protocol) return owner->protocol;
    }
#ifdef WL_SESSION_TEST_HOOKS
    if (wl_session_test_lifecycle_event)
        wl_session_test_lifecycle_event(1, owner->control, NULL);
#endif
    int stop = wl_evaluation_control_charge_attempt(owner->control, owner->id,
            WL_EVALUATION_CONTROL_SOURCE_OBSERVATION_WORK);
    bool paid = !stop;
#ifdef WL_SESSION_TEST_HOOKS
    if (paid && wl_session_test_lifecycle_event)
        wl_session_test_lifecycle_event(2, owner->control, NULL);
#endif
    if (paid) stop = wl_evaluation_control_observe_attempt(owner->control,
                owner->id);
    if (stop) wl_session_lifecycle_finish(owner, paid);
    return stop;
}

/* Mandatory settlement is complete before checked CLOSE. Its original
 * stable slot owns the sole created and attached references, including
 * constructor rollback. The real CLOSE lane admits the detach and final
 * release before the ordinary two-lane BANK retirement. */
typedef struct {
    wl_evaluation_control_t **slot, **home;
    uint64_t limit;
} wl_session_reserve_t;

static void
wl_session_reserves(wl_session_admission_t *a, wl_session_reserve_t slots[5])
{
    wl_evaluation_control_t **failure = &a->k3_failure_source;
    wl_evaluation_control_t **body = &a->k3_recovery_body.control;
    wl_evaluation_control_t **snapshot = &a->ordinary_snapshot_reserve;
    slots[0] = (wl_session_reserve_t){failure, failure, 256};
    slots[1] = (wl_session_reserve_t){body, body, 672};
    slots[2] = (wl_session_reserve_t){&a->k3_recovery_spare, body, 672};
    slots[3] = (wl_session_reserve_t){&a->k3_failure_spare, failure, 256};
    slots[4] = (wl_session_reserve_t){snapshot, snapshot, 240};
}

static int
wl_session_release_k3_failure_source(void *payload)
{
    wl_session_reserve_t *entry = payload;
    wl_evaluation_control_t *source = *entry->slot;
    int rc = wl_evaluation_control_detach(source, (const void *)entry->home);
    if (rc) return rc;
    *entry->slot = NULL;
    wl_evaluation_control_release(source);
    return 0;
}

static int
wl_session_admission_retire_sources(wl_session_admission_t *admission)
{
    if (admission->body_ack.stopped) wl_session_source_ack_complete(admission);
    wl_session_reserve_t slots[5];
    wl_session_reserves(admission, slots);
    for (unsigned i = 5; i-- > 0;) {
        if (!*slots[i].slot) continue;
        static const wl_evaluation_control_source_phase_policy_t policy = {
            208, 224, 160
        };
        wl_evaluation_control_source_phase_result_t result =
            wl_evaluation_control_source_bank_run_lexical(
            admission->source_bank,
            WL_EVALUATION_CONTROL_SOURCE_CLOSE, &policy,
            wl_session_release_k3_failure_source, &slots[i]);
        if (result.financial_result) return result.financial_result;
        if (!result.action_called) return EINVAL;
        if (result.action_result) return result.action_result;
    }
    return wl_evaluation_control_source_bank_destroy(&admission->source_bank);
}

/* Release the inactive lifecycle slot only after FINISH. */
static void
wl_session_admission_free(wl_session_admission_t *admission)
{
    if (!admission) return;
    if (admission->source_bank || admission->k3_failure_source ||
        admission->k3_failure_spare || admission->k3_recovery_spare ||
        admission->k3_recovery_body.control ||
        admission->ordinary_snapshot_reserve ||
        admission->source_ticket.kind) wl_session_gate_fatal();
    if (admission->lifecycle.control) {
        if (wl_evaluation_control_detach(admission->lifecycle.control,
            &admission->lifecycle)) wl_session_gate_fatal();
        wl_evaluation_control_release(admission->lifecycle.control);
    }
    wl_cond_destroy(&admission->idle);
    wl_mutex_destroy(&admission->mutex);
    free(admission);
}

/* Unescaped constructor rollback, and the distinct legacy NULL-prepare
 * compatibility callback, still own an actual live BANK to retire. */
static void
wl_session_admission_destroy(wl_session_admission_t *admission)
{
    if (!admission) return;
    if (admission->source_ticket.kind) wl_session_gate_fatal();
    if (admission->lifecycle.control &&
        wl_evaluation_control_active_attempt_id(admission->lifecycle.control))
        wl_session_lifecycle_finish(&admission->lifecycle, true);
    if (wl_session_admission_retire_sources(admission))
        wl_session_gate_fatal();
    wl_session_admission_free(admission);
}

static int
wl_session_operation_begin(wl_session_t *session)
{
    wl_session_admission_t *admission = session->operation_admission;
    if (!admission)
        return 0;

    if (wl_session_admission_lock(admission) != 0)
        return EIO;
    if (admission->source_ticket.kind || admission->closing ||
        admission->source_visit_active ||
        admission->controlled_step_pending
        || admission->controlled_step_complete ||
        admission->exclusive_attempt) {
        wl_session_checked_unlock(admission);
        return EBUSY;
    }
    admission->active_operations++;
    wl_session_checked_unlock(admission);
    return 0;
}

static void wl_session_operation_end(wl_session_t *session);

/* What a mutation changes: an insert into or a removal from @relation, or a
 * compound allocation, where @relation is the functor and @num_cols the
 * arity. */
typedef enum {
    WL_SESSION_MUTATION_INSERT,
    WL_SESSION_MUTATION_REMOVE,
    WL_SESSION_MUTATION_COMPOUND,
} wl_session_mutation_kind_t;

/* Reserve the operation before querying backend mutation policy, so neither
 * STEP nor an exclusive attempt can race authorization and commit. */
static int
wl_session_operation_begin_mutation(wl_session_t *session,
    wl_session_mutation_kind_t kind, const char *relation, uint32_t num_rows,
    uint32_t num_cols, bool *controlled_mutation)
{
    bool insert = kind == WL_SESSION_MUTATION_INSERT;
    *controlled_mutation = false;
    wl_session_admission_t *admission = session->operation_admission;
    if (!admission)
        return 0;
    if (wl_session_admission_lock(admission) != 0)
        return EIO;
    if (admission->source_ticket.kind || admission->closing ||
        admission->source_visit_active ||
        admission->controlled_step_pending
        || admission->exclusive_attempt
        || (admission->controlled_step_complete
        && admission->active_operations != 0)) {
        wl_session_checked_unlock(admission);
        return EBUSY;
    }
    bool controlled_complete = admission->controlled_step_complete;
    admission->active_operations++;
    wl_session_checked_unlock(admission);
    if (!controlled_complete)
        return 0;

    wl_controlled_step_state_t state =
        session->backend && session->backend->session_controlled_step_state
        ? session->backend->session_controlled_step_state(session)
        : WL_CONTROLLED_STEP_IDLE;
    int rc = EBUSY;
    if (state == WL_CONTROLLED_STEP_COMPLETE
        || state == WL_CONTROLLED_STEP_RETRYABLE
        || state == WL_CONTROLLED_STEP_DIRTY) {
        if (kind == WL_SESSION_MUTATION_COMPOUND) {
            if (session->backend->session_controlled_compound_admit
                && session->backend->session_controlled_compound_committed) {
                rc = session->backend->session_controlled_compound_admit(
                    session, relation, num_cols);
                if (!rc)
                    *controlled_mutation = true;
            }
        } else {
            if (insert
                && session->backend->session_controlled_step_authorize_insert
                && session->backend->session_controlled_step_authorize_insert(
                    session, relation, num_rows, num_cols))
                return 0;
            if (session->backend->session_controlled_mutation_admit
                && session->backend->session_controlled_mutation_committed) {
                rc = session->backend->session_controlled_mutation_admit(
                    session, insert, relation, num_rows, num_cols);
                if (!rc)
                    *controlled_mutation = true;
            }
        }
    }
    if (rc)
        wl_session_operation_end(session);
    return rc;
}

/* A controlled step owns the session across calls while its framed host
 * continuation is pending. Admit the first call only from a quiescent
 * session; a resume is the only public operation allowed through the gate. */
/* Called only while actual quiescent admission is locked. No TLS scope is
 * invented before admission; this direct lease protects read-only SOURCE. */
static int
wl_session_source_gate_read_locked(wl_session_admission_t *admission,
    const wl_evaluation_control_source_phase_policy_t *policy,
    wl_evaluation_control_source_action_fn action, void *payload)
{
    wl_evaluation_control_source_phase_result_t phase =
        wl_evaluation_control_source_bank_run_lexical(admission->source_bank,
            WL_EVALUATION_CONTROL_SOURCE_OPERATION, policy, action, payload);
    if (phase.financial_result) return phase.financial_result;
    return phase.action_called ? phase.action_result : EINVAL;
}

typedef struct {
    wl_session_t *session;
    wl_controlled_step_state_t state;
} wl_session_source_gate_state_t;

static int
wl_session_source_gate_state(void *payload)
{
    wl_session_source_gate_state_t *p = payload;
    p->state = p->session->backend->session_controlled_step_state(p->session);
    return 0;
}

int
wl_session_source_admission_state_read(wl_session_t *session,
    wl_controlled_step_state_t *state)
{
    static const wl_evaluation_control_source_phase_policy_t policy = {
        208, 160, 80
    };
    wl_session_source_gate_state_t read = {session, WL_CONTROLLED_STEP_IDLE};
    wl_evaluation_control_source_phase_result_t phase =
        wl_session_source_run(session, &policy, wl_session_source_gate_state,
            &read);
    if (phase.financial_result) return phase.financial_result;
    if (!phase.action_called) return EINVAL;
    if (phase.action_result) return phase.action_result;
    *state = read.state;
    return 0;
}

/* Admission remains held throughout this single financial packet. Neither
 * backend presentation nor a Scope is consulted after a result was published. */
static int
wl_session_source_packet_step_locked(wl_session_t *session,
    wl_session_admission_t *admission)
{
    wl_session_source_ticket_t *ticket = &admission->source_ticket;
    if (ticket->session != session) {
        wl_session_checked_unlock(admission); return EINVAL;
    }
    if (ticket->kind != WL_SESSION_SOURCE_TICKET_PROTOCOL_ONLY
        && !wl_session_source_actor_current_equal(ticket->actor)) {
        int result = ticket->foreign_result;
        wl_session_checked_unlock(admission); return result;
    }
    wl_evaluation_control_source_retained_output_t out;
    int rc = wl_evaluation_control_source_financial_progress_owned(
        &admission->source_bank, &out);
    if (rc) {
        wl_session_checked_unlock(admission); return rc;
    }
    ticket->state = out.state;
    int result = ticket->pending_result;
    if (out.state == WL_EVALUATION_CONTROL_SOURCE_QUIESCENT)
        ticket->kind = WL_SESSION_SOURCE_TICKET_NONE;
    wl_session_checked_unlock(admission);
    return result;
}

/* Columnar Snapshot calls this before its first backend state inspection.
 * The actual Snapshot reservation is still acquired by its ordinary gate. */
bool
wl_session_source_retained_pending(const wl_session_t *session)
{
    if (!session || !session->operation_admission) return false;
    wl_session_admission_t *admission = session->operation_admission;
    const wl_session_source_scope_t *scope = wl_session_source_scope;
    /* A controlled Snapshot is exclusive until its public return.
     * Admission already rejected a retained ticket. Only a STEP can
     * install one, and the owning scope has not admitted a STEP. */
    if (scope && !scope->metadata_step && scope->session == session &&
        !scope->snapshot_observation && scope->admission == admission &&
        scope->lane == WL_EVALUATION_CONTROL_SOURCE_OPERATION &&
        session->source_ordinary_join_candidate)
        return false;
    if (scope &&
        scope->session == session) wl_session_source_retirement_step_cut(scope);
    /* Attachment checked the empty ticket under this admission. Its sole
     * active operation prevents another ticket from being installed. */
    if (scope && scope->session == session && scope->admission == admission
        && (scope->observation_state == WL_SESSION_READY_ORIGINAL_ENTRY
        || scope->observation_state == WL_SESSION_READY_MAIN_REBEGIN
        || scope->observation_state == WL_SESSION_READY_COMPLETED_REBEGIN
        || scope->observation_state == WL_SESSION_READY_COMPLETED_ACK))
        return false;
    if (wl_session_admission_lock(admission)) return true;
    if (scope &&
        scope->session == session) wl_session_source_retirement_step_cut(scope);
    bool pending = admission->source_ticket.kind !=
        WL_SESSION_SOURCE_TICKET_NONE;
    wl_session_checked_unlock(admission);
    if (scope &&
        scope->session == session) wl_session_source_retirement_step_cut(scope);
    return pending;
}

#ifdef WL_SESSION_TEST_HOOKS
bool
wl_session_test_source_main_rebegin_pending(wl_session_t *session)
{
    wl_session_admission_t *a = session->operation_admission;
    if (wl_session_admission_lock(a)) abort();
    bool pending = a->parked_subject
        && a->parked_kind == WL_SESSION_SOURCE_PARKED_MAIN_REBEGIN;
    wl_session_checked_unlock(a);
    return pending;
}

bool
wl_session_test_source_completed_ack_pending(wl_session_t *session)
{
    wl_session_admission_t *a = session->operation_admission;
    if (wl_session_admission_lock(a)) return false;
    bool pending = a->parked_subject
        && a->parked_kind == WL_SESSION_SOURCE_PARKED_COMPLETED_ACK;
    wl_session_checked_unlock(a);
    return pending;
}

bool
wl_session_test_source_completed_rebegin_pending(wl_session_t *session)
{
    wl_session_admission_t *a = session->operation_admission;
    if (wl_session_admission_lock(a)) abort();
    bool pending = a->parked_subject
        && a->parked_kind == WL_SESSION_SOURCE_PARKED_COMPLETED_REBEGIN;
    wl_session_checked_unlock(a);
    return pending;
}

int
wl_session_test_source_completed_rebegin_pin_fault(wl_session_t *session,
    bool fault)
{
    wl_session_admission_t *a = session->operation_admission;
    if (wl_session_admission_lock(a)) return EIO;
    int rc = EINVAL;
    if (!a->active_operations && a->parked_subject && a->parked_kind ==
        WL_SESSION_SOURCE_PARKED_COMPLETED_REBEGIN
        && a->parked_completed_ticket != UINT64_MAX) {
        a->completed_owner.ticket = a->parked_completed_ticket +
            (fault ? 1 : 0);
        rc = 0;
    }
    wl_session_checked_unlock(a);
    return rc;
}

/* No production caller creates persistent standby in this first unit. The
 * test path proves the installed canonical producer under real admission. */
#ifdef WL_SESSION_RETAINED_TEST_HOOKS
int
wl_session_test_source_retained_arm(wl_session_t *session)
{
    if (!session || !session->owns_operation_admission
        || !session->evaluation_control || !session->source_c1_admission
        || session->backend != wl_backend_columnar()
        || !session->operation_admission) return EINVAL;
    wl_session_admission_t *admission = session->operation_admission;
    if (wl_session_admission_lock(admission)) return EIO;
    if (admission->closing || admission->active_operations
        || admission->exclusive_attempt || admission->source_ticket.kind) {
        wl_session_checked_unlock(admission); return EBUSY;
    }
    wl_backend_pending_bind_t pending;
    const wl_backend_financial_offer_t *offer =
        session->backend->session_controlled_financial_offer(session, &pending);
    const void *root;
    wl_backend_financial_actor_t actor;
    int foreign_result = EBUSY, pending_result = EAGAIN;
    bool role = offer != NULL;
    if (offer) {
        const wl_session_source_metadata_recipe_t *r = offer->recipe;
        if (offer->identity != offer || offer->session != session
            || !r || r->identity != r || r->session != session
            || !r->root || !r->resolve) {
            wl_session_checked_unlock(admission); return EINVAL;
        }
        wl_session_source_metadata_preparation_t prepared;
        prepared.financial_record = (void *)offer;
        int rc = r->resolve(r, WL_SESSION_SOURCE_METADATA_OFFER_PROVE,
                &prepared);
        if (rc) {
            wl_session_checked_unlock(admission); return rc;
        }
        root = r->root;
        actor = *offer->actor;
        pending_result = offer->pending_result ==
            WL_EVALUATION_CONTROL_WORK_LIMIT
            ? WL_EVALUATION_CONTROL_WORK_LIMIT : EAGAIN;
        foreign_result = offer->foreign_result ==
            WL_EVALUATION_CONTROL_WORK_LIMIT
            ? WL_EVALUATION_CONTROL_WORK_LIMIT : EBUSY;
    } else {
        if (pending.refusal || !pending.root) {
            int rc = pending.refusal > 0 ? pending.refusal : EINVAL;
            wl_session_checked_unlock(admission); return rc;
        }
        int rc = wl_columnar_session_test_retained_bind_prove(session,
                pending.root);
        if (rc) {
            wl_session_checked_unlock(admission); return rc;
        }
        root = pending.root;
        /* This real held-admission boundary creates the financial actor. It
         * does not assert an inherited backend/native BIND lease. */
        actor = wl_session_source_actor_current();
    }
    wl_evaluation_control_source_retained_output_t out;
    int rc = wl_evaluation_control_source_standby_prepare_owned(
        &admission->source_bank, &out);
    if (rc) {
        wl_session_checked_unlock(admission); return rc;
    }
    wl_session_source_ticket_t *ticket = &admission->source_ticket;
    ticket->session = session; ticket->root = root; ticket->actor = actor;
    ticket->pending_result = pending_result;
    ticket->foreign_result = foreign_result;
    ticket->state = out.state;
    ticket->kind = role ?
        (out.state == WL_EVALUATION_CONTROL_SOURCE_STANDBY ?
        WL_SESSION_SOURCE_TICKET_PREPARED_ROLE :
        WL_SESSION_SOURCE_TICKET_ROLE_INITIAL_STOP) :
        (out.state == WL_EVALUATION_CONTROL_SOURCE_STANDBY ?
        WL_SESSION_SOURCE_TICKET_PREPARED_BIND :
        WL_SESSION_SOURCE_TICKET_BIND_INITIAL_STOP);
    rc = out.financial_result;
    wl_session_checked_unlock(admission);
    return rc;
}
#endif

int
wl_session_test_source_retained_view(wl_session_t *session,
    unsigned *kind, wl_evaluation_control_source_financial_view_t *out)
{
    if (!session || !session->owns_operation_admission || !kind || !out
        || !session->operation_admission) return EINVAL;
    wl_session_admission_t *admission = session->operation_admission;
    if (wl_session_admission_lock(admission)) return EIO;
    *kind = (unsigned)admission->source_ticket.kind;
    int rc = wl_evaluation_control_test_source_financial_view(
        &admission->source_bank, out);
    wl_session_checked_unlock(admission);
    return rc;
}
#endif

static bool
wl_session_source_parked_offer_header(const wl_session_t *session,
    const wl_backend_financial_offer_t *offer,
    const wl_session_source_metadata_recipe_t *recipe)
{
    return !session->source_c1_admission && offer && offer->identity == offer
           && offer->session == session && offer->recipe == recipe
           && !offer->result_recipe && !offer->ordinary_bind_root
           && recipe && recipe->identity == recipe && recipe->session == session
           && recipe->root && recipe->phase && recipe->result;
}

static bool
wl_session_source_parked_offer_actor(const wl_backend_financial_offer_t *offer)
{
    return offer->busy && !*offer->busy && offer->actor
           && wl_session_source_actor_current_equal(*offer->actor)
           && offer->pending_result == EAGAIN && offer->foreign_result == EBUSY;
}

static bool
wl_session_source_parked_offer_phase(const wl_session_t *session,
    const wl_session_source_metadata_recipe_t *recipe, unsigned phase)
{
    return *recipe->phase == phase && recipe->result->recipe == recipe
           && !recipe->result->ready && !recipe->result->scheduled
           && wl_session_source_metadata_policy(session, recipe) ==
           &wl_session_source_metadata_role_policy;
}

static bool
wl_session_source_attached_offer(const wl_session_t *session,
    const wl_backend_financial_offer_t *offer,
    const wl_session_source_metadata_recipe_t *recipe, unsigned phase,
    wl_evaluation_control_source_context_t *context,
    const wl_evaluation_control_extrema_bank_t *lease)
{
    wl_session_source_retirement_lease_cut(lease);
    if (wl_evaluation_control_source_metadata_observe_issued(context))
        wl_session_gate_fatal();
    wl_session_source_retirement_lease_cut(lease);
    if (!wl_session_source_parked_offer_header(session, offer, recipe))
        return false;
    wl_session_source_retirement_lease_cut(lease);
    if (wl_evaluation_control_source_metadata_observe_issued(context))
        wl_session_gate_fatal();
    wl_session_source_retirement_lease_cut(lease);
    if (!wl_session_source_parked_offer_actor(offer)) return false;
    wl_session_source_retirement_lease_cut(lease);
    if (wl_evaluation_control_source_metadata_observe_issued(context))
        wl_session_gate_fatal();
    wl_session_source_retirement_lease_cut(lease);
    bool valid = wl_session_source_parked_offer_phase(session, recipe, phase);
    wl_session_source_retirement_lease_cut(lease);
    return valid;
}

static int wl_session_source_unstarted_end(wl_session_source_scope_t *, int);

static void
wl_session_source_scope_initialize_step(wl_session_source_scope_t *scope,
    wl_session_t *session, wl_session_admission_t *admission,
    wl_evaluation_control_extrema_bank_t *lease)
{
    wl_session_source_retirement_lease_cut(lease);
    wl_session_source_scope_initialize(scope, session, admission,
        WL_EVALUATION_CONTROL_SOURCE_OPERATION, true, lease);
    wl_session_source_retirement_lease_cut(lease);
    wl_session_source_join_original_cut(session, admission);
    if (admission && lease && lease->bank &&
        (admission->extrema_retirement_owners &
        (WL_SESSION_EXTREMA_ENTRY | WL_SESSION_EXTREMA_CONSTRUCTOR)) &&
        wl_session_source_actor_current_equal(
            admission->extrema_retirement_actor))
        scope->reduce_cleanup_id = admission->extrema_retirement_id;
}

#ifdef WL_SESSION_TEST_HOOKS

unsigned
wl_session_test_completed_repeat_count(void)
{
    return wl_session_test_completed_repeats;
}
#endif

static int
wl_session_operation_begin_step(wl_session_t *session,
    wl_session_source_scope_t *scope,
    wl_evaluation_control_extrema_bank_t *lease)
{
    wl_session_admission_t *admission = session->operation_admission;
    if (!admission) {
        wl_session_source_scope_initialize_step(scope, session, admission,
            lease);
        return 0;
    }
    if (wl_session_admission_lock(admission)) return EIO;
    /* All reentry publishers exclude a parked BODY, its stopped ACK
     * and a completed repeat. Preserve admission exclusion and verify
     * the live offer below. */
    bool settled;
    if (admission->financial_reentry) {
        if (!admission->active_operations && !admission->closing &&
            !admission->exclusive_attempt &&
            !admission->body_context.identity &&
            !admission->body_ack.stopped && !admission->repeat_completed_step &&
            !admission->snapshot_complete) goto select_reentry;
    }
    /* Only inspect the parked slot under idle admission. Reject a
     * foreign caller before preparing a retirement lease. The actual
     * owner still needs the authenticated parked tick below. */
    if (!admission->active_operations && admission->body_context.identity) {
        if (wl_evaluation_control_source_parked_foreign(
                &admission->body_context)) {
            wl_session_checked_unlock(admission);
            return EBUSY;
        }
    } else if (!admission->active_operations && admission->body_ack.stopped) {
        /* A refused reserve BEGIN owns no generation. Resume only the
         * original actor's request before dispatching any Native work. */
        int rc;
        if (admission->body_ack.id)
            rc = wl_session_source_ack_poll(admission);
        else if (admission->body_ack_actor != &wl_session_thread_cookie ||
            admission->closing || admission->exclusive_attempt)
            rc = EBUSY;
        else {
            rc = wl_session_source_ack_begin(admission,
                    admission->body_ack.stopped);
            if (!rc) rc = wl_session_source_ack_poll(admission);
        }
        if (rc) {
            wl_session_checked_unlock(admission); return rc;
        }
    }
    if (admission->closing || admission->active_operations
        || admission->exclusive_attempt) {
        wl_session_checked_unlock(admission); return EBUSY;
    }
    /* The last committed completion can only answer an immediate repeat.
     * Even a failed dispatch must reestablish eligibility at commit. */
    if (admission->repeat_completed_step) {
        if (!session->input_load_failed &&
            !admission->controlled_step_pending &&
            !admission->source_ticket.kind && !admission->parked_subject &&
            !admission->body_context.identity && !admission->body_ack.id &&
            !session->source_financial_head &&
            !wl_evaluation_control_active_attempt_id(
                session->evaluation_control)){
#ifdef WL_SESSION_TEST_HOOKS
            ++wl_session_test_completed_repeats;
#endif
            scope->metadata_mode = WL_SESSION_SOURCE_METADATA_QUIET;
            wl_session_checked_unlock(admission);
            return 0;
        }
        admission->repeat_completed_step = false;
    }
    if (admission->snapshot_complete) admission->snapshot_complete = false;
    const wl_backend_financial_offer_t *offer;
    bool retained_role, retained_bind, published;
    bool generic_open;
    const wl_session_source_metadata_recipe_t *observation_recipe;
    /* A pending post-FINISH pin or the first pre-Original JOIN bind
    * published a complete descriptive head. No active Original,
    * retirement or parked role remains. Recheck the current head
    * under admission and retain the normal busy and actor gates. */
    wl_backend_pending_bind_t pending;
    /* All three publishers exclude a live Original and terminal loan
     * under admission. Only the exact published role may omit those
     * retired observations. Keep the busy and actor checks below. */
    if (admission->financial_reentry) {
select_reentry:
        admission->financial_reentry = false;
        offer = session->source_financial_head;
        if (!offer) {
            generic_open = true;
            observation_recipe = NULL;
            goto observation_open;
        }
        if (offer->ordinary_bind_root && !*offer->ordinary_bind_busy) {
            pending.root = offer->ordinary_bind_root;
            retained_bind = false;
            goto begin_bind;
        }
        if (offer->recipe && !offer->result_recipe &&
            !offer->ordinary_bind_root &&
            offer->identity == offer && offer->session == session) {
            retained_role = false;
#ifdef WL_SESSION_TEST_HOOKS
            published = true;
#endif
            settled = true;
            goto check_actor;
        }
    }
    /* For a quiet JOIN the published head is authoritative. No
     * retained read or Original owner can precede the generic guard. */
    if (session->source_ordinary_join_candidate &&
        !session->source_financial_head &&
        !admission->controlled_step_pending && !admission->source_ticket.kind &&
        !admission->parked_subject && !admission->body_context.identity &&
        !admission->body_ack.id && !admission->source_status_attempt &&
        !admission->extrema_retirement_id && !admission->terminal_sample &&
        !admission->join_original_id &&
        !wl_evaluation_control_active_attempt_id(session->evaluation_control)) {
        if (session->backend->session_controlled_financial_offer &&
            (session->backend->session_controlled_financial_offer(session,
            &pending) || pending.root || pending.refusal)) goto select_offer;
        generic_open = true;
        observation_recipe = NULL;
        goto observation_open;
    }
select_offer:
    wl_session_source_retirement_bank(session, admission, lease, NULL);
    if (admission->body_context.identity || admission->body_ack.id) {
        if (!admission->controlled_step_pending || admission->parked_subject ||
            admission->source_ticket.kind) wl_session_gate_fatal();
        wl_session_source_retirement_lease_cut(lease);
        int moved = admission->body_context.identity ?
            wl_evaluation_control_source_observation_tick_parked(
            admission->source_bank,
            &admission->body_context) : admission->body_ack.stopped;
        wl_session_source_retirement_lease_cut(lease);
        if (moved && admission->body_context.identity) {
            wl_session_checked_unlock(admission); return moved;
        }
        wl_session_source_scope_initialize_step(scope, session, admission,
            lease);
        scope->bank_context.identity = NULL;
        if (!moved) {
            wl_session_source_retirement_lease_cut(lease);
            moved = wl_evaluation_control_source_observation_move_generic(
                &admission->body_context, &scope->bank_context);
            wl_session_source_retirement_lease_cut(lease);
        }
        if (moved && admission->body_context.identity) {
            wl_session_checked_unlock(admission); return moved;
        }
        if (moved && admission->body_ack_parked) {
            int protocol = wl_session_source_ack_begin(admission, moved);
            if (protocol) {
                wl_session_checked_unlock(admission);
                return protocol;
            }
        }
        if (!moved && admission->ordinary_parent_parked)
            moved =
                wl_evaluation_control_source_observation_tick(
                &scope->bank_context);
        if (moved && admission->body_ack.id)
            (void)wl_session_source_ack_poll(admission);
        /* If the saved financial generation stopped, enter the actual
         * pending backend once so its Native owner can retire its debt. */
        wl_session_source_retirement_lease_cut(lease);
        scope->observation_open = !moved;
        scope->observation_stop = moved;
        scope->body_return = !moved;
        scope->ordinary_return = admission->ordinary_parent_parked;
        admission->ordinary_parent_parked = false;
        scope->observation_recipe = NULL;
        scope->pending_before_dispatch = true;
        admission->active_operations = 1;
        if (!moved) {
            WL_SESSION_BODY_RETURN_WITNESS(scope, 1);
            int protocol = wl_session_source_body_resume_checkpoint(scope);
            if (protocol) {
                admission->active_operations = 0;
                wl_session_checked_unlock(admission);
                return protocol;
            }
        } else if (admission->body_ack.id) {
            (void)wl_session_source_ack_poll(admission);
        }
        wl_session_checked_unlock(admission);
        return 0;
    }
    wl_session_source_join_original_cut(session, admission);
    wl_session_source_terminal_cut(session, admission);
    const void *parked_subject = admission->parked_subject;
    /* Its real linked context excludes a retained BANK activation. */
    if (parked_subject) goto attach_parked;
    wl_session_source_ticket_t *ticket = &admission->source_ticket;
    wl_session_source_ticket_kind_t kind = ticket->kind;

    if (kind) {
        retained_role = kind == WL_SESSION_SOURCE_TICKET_PREPARED_ROLE;
        retained_bind = kind == WL_SESSION_SOURCE_TICKET_PREPARED_BIND;
        if (!retained_role && !retained_bind)
            return wl_session_source_packet_step_locked(session, admission);
        if (ticket->session != session ||
            !wl_session_source_actor_current_equal(ticket->actor)) {
            int result = ticket->session !=
                session ? EINVAL : ticket->foreign_result;
            wl_session_checked_unlock(admission); return result;
        }
    }

    offer = session->source_financial_head;
    /* Publication and removal of the real offer are serialized by the
     * admitted operation. Its identity and owning session are fixed while
     * a recipe is published. Check the actual busy slot and caller below. */

    if (kind) published = false;
    else if (!offer) {
        wl_session_source_status_transport(session, admission,
            WL_SESSION_SOURCE_STATUS_PUBLIC_REENTRY);
        retained_role = false;
        retained_bind = false;
        published = false;
    } else {
        retained_role = false;
        retained_bind = false;
        /* A typed ready receipt comes from a completed bind and replaces
         * its offer. Generic or ineligible receipts use the old selectors. */
        observation_recipe = offer->result_recipe;
        if (observation_recipe) {
            const wl_session_source_metadata_result_t *result =
                observation_recipe->result;
            if (result->thread_cookie == &wl_session_thread_cookie
                && result->ready && !result->financial_result)
                goto begin_take;
        }
        if (offer->recipe && !session->source_c1_admission) {
            published = true;
        } else if (offer->ordinary_bind_root) {
            /* The deferred binder owns this descriptor until completion
             * and has no per-actor test before opening BANK. */
            if (*offer->ordinary_bind_busy) {
                wl_session_checked_unlock(admission); return EBUSY;
            }
            pending.root = offer->ordinary_bind_root;
            goto begin_bind;
        } else published = false;
    }
    if (!published) {
        if (session->backend->session_controlled_financial_offer)
            offer = session->backend->session_controlled_financial_offer(
                session, &pending);
        else {
            offer = NULL; pending.root = NULL; pending.refusal = 0;
        }
    }
    if (offer) {
        if (!published) {
            if (retained_bind || (retained_role &&
                (!offer->recipe || offer->recipe->root != ticket->root))) {
                wl_session_checked_unlock(admission); return EINVAL;
            }
            if (offer->identity != offer || offer->session != session) {
                wl_session_checked_unlock(admission); return EINVAL;
            }
        }
        settled = false;
check_actor:
        if (*offer->busy) {
            wl_session_checked_unlock(admission); return EBUSY;
        }
        if (
#if defined(WL_HAVE_C11_THREADS)
            !thrd_equal(*offer->actor, thrd_current())
#elif defined(_WIN32) || defined(_WIN64)
            *offer->actor != GetCurrentThreadId()
#else
            !pthread_equal(*offer->actor, pthread_self())
#endif
            ) {
            int result = offer->foreign_result ==
                WL_EVALUATION_CONTROL_WORK_LIMIT
                ? WL_EVALUATION_CONTROL_WORK_LIMIT : EBUSY;
            wl_session_checked_unlock(admission); return result;
        }
        if (!settled) wl_session_source_terminal_cut(session, admission);
        admission->controlled_step_pending = true;
        admission->active_operations = 1;
        int rc;
#ifdef WL_SESSION_TEST_HOOKS
        if (wl_session_test_before_issued_open && !retained_role
            && offer->recipe && offer->recipe->phase)
            wl_session_test_before_issued_open(session, offer->recipe->role,
                *offer->recipe->phase, published);
#endif
        if (settled) {
            rc = wl_evaluation_control_source_metadata_enter_observed(
                admission->source_bank, &scope->bank_context, NULL, 0);
        } else if (retained_role) {
            scope->bank_context = (wl_evaluation_control_source_context_t){0};
            rc = wl_evaluation_control_source_metadata_attach_retained_owned(
                &admission->source_bank, &scope->bank_context,
                &scope->retained_output);
            if (rc || !scope->retained_output.opened) {
                if (!rc) {
                    ticket->state = scope->retained_output.state;
                    ticket->kind = WL_SESSION_SOURCE_TICKET_ROLE_INITIAL_STOP;
                }
                admission->active_operations = 0;
                int result = rc ? rc : ticket->pending_result;
                wl_session_checked_unlock(admission); return result;
            }
        } else if (lease->bank) {
            wl_evaluation_control_extrema_bank_progress(lease);
            rc =
                wl_evaluation_control_source_metadata_enter_observed(
                lease->bank,
                &scope->bank_context, lease->original.control,
                lease->original.id);
        } else {
            wl_session_source_join_original_cut(session, admission);
            rc = wl_evaluation_control_source_metadata_enter_issued(
                admission->source_bank, &scope->bank_context);
        }
        if (rc) {
            /* Only this held reservation exists: no Scope/TLS was installed,
             * and non-OPEN never initialized context. Copy before unlock. */
            int result = rc < 0 ? -rc : offer->pending_result ==
                WL_EVALUATION_CONTROL_WORK_LIMIT ?
                WL_EVALUATION_CONTROL_WORK_LIMIT : EAGAIN;
            admission->active_operations = 0;
#ifdef WL_SESSION_TEST_HOOKS
            if (wl_session_fail_next_admission_unlock) {
                wl_session_fail_next_admission_unlock = false;
                wl_session_gate_fatal();
            }
#endif
            if (wl_mutex_unlock(&admission->mutex)) wl_session_gate_fatal();
            return result;
        }
initialize_offer:;
        const wl_session_source_metadata_recipe_t *recipe =
            offer->recipe;
        wl_session_source_retirement_lease_cut(lease);
        bool canonical = !retained_role && recipe
            && wl_session_source_metadata_policy(session, recipe)
            == &wl_session_source_metadata_role_policy;
        wl_session_source_retirement_lease_cut(lease);
        if (canonical
            && wl_evaluation_control_source_metadata_observe_issued(
                &scope->bank_context)) wl_session_gate_fatal();
        wl_session_source_terminal_cut(session, admission);
        /* OPEN owns the context at its final address. Initialize the rest
         * of the scope between observations and publish it only on success. */
        wl_session_source_scope_initialize_step(scope, session, admission,
            lease);
        if (canonical)
            wl_evaluation_control_source_linked_progress(&scope->bank_context);
        scope->metadata_mode = retained_role ?
            WL_SESSION_SOURCE_METADATA_RETAINED_ISSUED :
            WL_SESSION_SOURCE_METADATA_ISSUED;
        scope->retained_protocol_only = false;
        scope->metadata_offer = offer;
        scope->metadata_recipe = recipe;
        scope->issued_pending_result = offer->pending_result;
        scope->issued_bound = canonical;
        wl_session_source_terminal_cut(session, admission);
        wl_session_source_retirement_lease_cut(lease);
        if (canonical
            && wl_evaluation_control_source_metadata_observe_issued(
                &scope->bank_context)) wl_session_gate_fatal();
        wl_session_source_scope = scope;
        wl_session_checked_unlock(admission);
        wl_session_source_retirement_lease_cut(lease);
        return 0;
    }
    if (pending.refusal) {
        int result = pending.refusal > 0 ? pending.refusal : EINVAL;
        wl_session_checked_unlock(admission); return result;
    }
    if (pending.root) {
        if (retained_role || (retained_bind && pending.root != ticket->root)) {
            wl_session_checked_unlock(admission); return EINVAL;
        }
        if (!session->backend->session_controlled_metadata_bind_continue) {
            wl_session_checked_unlock(admission); return EINVAL;
        }
begin_bind:
        admission->controlled_step_pending = true;
        admission->active_operations = 1;
        int rc;
        if (retained_bind) {
            scope->bank_context = (wl_evaluation_control_source_context_t){0};
            rc = wl_evaluation_control_source_metadata_attach_retained_owned(
                &admission->source_bank, &scope->bank_context,
                &scope->retained_output);
            if (rc || !scope->retained_output.opened) {
                if (!rc) {
                    ticket->state = scope->retained_output.state;
                    ticket->kind = WL_SESSION_SOURCE_TICKET_BIND_INITIAL_STOP;
                }
                admission->active_operations = 0;
                int result = rc ? rc : ticket->pending_result;
                wl_session_checked_unlock(admission); return result;
            }
        } else if (lease->bank) {
            wl_evaluation_control_extrema_bank_progress(lease);
            rc =
                wl_evaluation_control_source_metadata_enter_observed(
                lease->bank,
                &scope->bank_context, lease->original.control,
                lease->original.id);
        } else rc = wl_evaluation_control_source_metadata_enter_issued(
                admission->source_bank, &scope->bank_context);
        if (rc) {
            int result = rc < 0 ? -rc : EAGAIN;
            admission->active_operations = 0;
#ifdef WL_SESSION_TEST_HOOKS
            if (wl_session_fail_next_admission_unlock) {
                wl_session_fail_next_admission_unlock = false;
                wl_session_gate_fatal();
            }
#endif
            if (wl_mutex_unlock(&admission->mutex)) wl_session_gate_fatal();
            return result;
        }
initialize_bind:;
        bool bounded_bind = offer && offer->ordinary_bind_root == pending.root;
        wl_session_source_retirement_lease_cut(lease);
        if (bounded_bind
            && wl_evaluation_control_source_metadata_observe_issued(
                &scope->bank_context)) wl_session_gate_fatal();
        wl_session_source_scope_initialize_step(scope, session, admission,
            lease);
        scope->metadata_mode = retained_bind ?
            WL_SESSION_SOURCE_METADATA_RETAINED_ISSUED_BIND :
            WL_SESSION_SOURCE_METADATA_ISSUED_BIND;
        scope->retained_protocol_only = false;
        scope->issued_pending_result = EAGAIN;
        scope->metadata_bind_root = pending.root;
        scope->issued_bound = bounded_bind;
        if (bounded_bind || (session->source_c1_admission &&
            session->source_ordinary_join_candidate))
            wl_evaluation_control_source_linked_progress(&scope->bank_context);
        wl_session_source_retirement_lease_cut(lease);
        if (bounded_bind
            && wl_evaluation_control_source_metadata_observe_issued(
                &scope->bank_context)) wl_session_gate_fatal();
        wl_session_source_scope = scope;
        wl_session_checked_unlock(admission);
        wl_session_source_retirement_lease_cut(lease);
        return 0;
    }
    if (ticket->kind) {
        wl_session_checked_unlock(admission); return EINVAL;
    }
    wl_session_source_status_observe(session, admission);
    observation_recipe = NULL;
    /* An ordinary JOIN may also have a completed pin after Original
     * FINISH. Never start a second guard over a live terminal owner. */
    generic_open = session->source_c1_admission ||
        (session->source_ordinary_join_candidate &&
        (!admission->controlled_step_pending ||
        (admission->completed_owner.selected && !admission->terminal_sample &&
        !admission->extrema_retirement_owners)) &&
        !wl_evaluation_control_active_attempt_id(session->evaluation_control));
observation_open:
    if (generic_open) {
        int entered = wl_evaluation_control_source_observation_open_from(
            admission->source_bank, &scope->bank_context, NULL, 0, NULL);
        if (entered) {
            int result = entered <
                0 ? -entered : WL_EVALUATION_CONTROL_CANCELLED;
            wl_session_checked_unlock(admission); return result;
        }
    }
    goto initialize_step;
attach_parked: {
        /* The live parked context checks the actor before any pin reads.
        * A latched stop stays with that context until a valid attach. */
        int entry = wl_evaluation_control_source_metadata_observe_parked_ready(
            admission->source_bank, &admission->parked_ready, false);
        if (entry > 0) {
            if (entry == EBUSY && admission->parked_kind ==
                WL_SESSION_SOURCE_PARKED_READY &&
                admission->parked_ready_foreign_work_limit) {
                const wl_backend_financial_offer_t *ready =
                    session->source_financial_head;
                /* The actual pending result retains its foreign actor
                * status when READY owns a parked BANK observation. */
                if (ready && ready->identity == ready
                    && ready->session == session
                    && ready->result_recipe == parked_subject
                    && ready->foreign_result == WL_EVALUATION_CONTROL_WORK_LIMIT
                    && ready->actor &&
                    !wl_session_source_actor_current_equal(*ready->actor))
                    entry = ready->foreign_result;
            }
            wl_session_checked_unlock(admission);
            return entry;
        }
        if ((admission->parked_kind ==
            WL_SESSION_SOURCE_PARKED_COMPLETED_REBEGIN
            || admission->parked_kind == WL_SESSION_SOURCE_PARKED_COMPLETED_ACK)
            && (!admission->completed_owner.selected
            || admission->completed_owner.state != WL_CONTROLLED_STEP_PENDING
            || admission->completed_owner.ticket !=
            admission->parked_completed_ticket
            || admission->completed_owner.operation_identity !=
            admission->parked_completed_identity
            || admission->completed_owner.completed_attempt_id !=
            admission->parked_completed_attempt)) {
            wl_session_checked_unlock(admission);
            return EINVAL;
        }
        int attached =
            wl_evaluation_control_source_metadata_attach_issued_ready(
            admission->source_bank, &admission->parked_ready,
            &scope->bank_context);
        if (attached > 0) {
            wl_session_checked_unlock(admission);
            return attached;
        }
        wl_session_source_retirement_lease_cut(lease);
        wl_session_source_parked_kind_t parked_kind = admission->parked_kind;
        admission->parked_subject = NULL;
        admission->parked_kind = WL_SESSION_SOURCE_PARKED_READY;
        if (attached) {
            wl_session_checked_unlock(admission);
            return EAGAIN;
        }
        /* The last transferable bind standby becomes the usual paid
         * C1 observation. Only ordinary STEP uses unpaid entry. */
        if (parked_kind == WL_SESSION_SOURCE_PARKED_ORIGINAL_ENTRY
            && session->source_c1_admission) {
            if (admission->source_ticket.kind) wl_session_gate_fatal();
            observation_recipe = NULL;
            goto adopt_take;
        }
        if (parked_kind == WL_SESSION_SOURCE_PARKED_ORIGINAL_ENTRY
            || parked_kind == WL_SESSION_SOURCE_PARKED_MAIN_REBEGIN
            || parked_kind == WL_SESSION_SOURCE_PARKED_COMPLETED_REBEGIN
            || parked_kind == WL_SESSION_SOURCE_PARKED_COMPLETED_ACK) {
            if (admission->source_ticket.kind) wl_session_gate_fatal();
            wl_session_source_retirement_lease_cut(lease);
            int rc =
                wl_evaluation_control_source_observation_adopt_unpaid(
                &scope->bank_context);
            if (rc) {
                if (scope->bank_context.identity) wl_session_gate_fatal();
                wl_session_checked_unlock(admission);
                return EAGAIN;
            }
            scope->pending_before_dispatch = admission->controlled_step_pending;
            admission->controlled_step_pending = true;
            admission->active_operations++;
            wl_session_source_scope_initialize_step(scope, session, admission,
                lease);
            scope->metadata_bind_root = parked_subject;
            scope->observation_recipe = NULL;
            scope->observation_open = true;
            wl_evaluation_control_source_linked_progress(&scope->bank_context);
            scope->observation_state = parked_kind ==
                WL_SESSION_SOURCE_PARKED_COMPLETED_ACK ?
                WL_SESSION_READY_COMPLETED_ACK : parked_kind ==
                WL_SESSION_SOURCE_PARKED_COMPLETED_REBEGIN ?
                WL_SESSION_READY_COMPLETED_REBEGIN : parked_kind ==
                WL_SESSION_SOURCE_PARKED_MAIN_REBEGIN ?
                WL_SESSION_READY_MAIN_REBEGIN : WL_SESSION_READY_ORIGINAL_ENTRY;
            scope->main_result_consumed = false;
            scope->completed_ack_committed = false;
            if (wl_session_source_unpaid_poll(scope, false,
                WL_EVALUATION_CONTROL_SOURCE_UNPAID_PROGRESS)) {
                admission->active_operations--;
                admission->controlled_step_pending =
                    scope->pending_before_dispatch;
                wl_session_checked_unlock(admission);
                return EAGAIN;
            }
            wl_session_checked_unlock(admission);
            if (wl_session_source_unpaid_poll(scope, false,
                WL_EVALUATION_CONTROL_SOURCE_UNPAID_PROGRESS))
                return wl_session_source_unstarted_end(scope, EAGAIN);
            return 0;
        }
        if (parked_kind == WL_SESSION_SOURCE_PARKED_BIND) {
            if (wl_evaluation_control_source_metadata_observe_issued(
                    &scope->bank_context)) wl_session_gate_fatal();
            offer = session->source_financial_head;
            if (!offer || offer->ordinary_bind_root != parked_subject
                || *offer->ordinary_bind_busy
                || !session->backend->session_controlled_metadata_bind_continue)
            {
                wl_evaluation_control_source_metadata_preparation_t rejected;
                rejected.entry.settled = false;
                (void)wl_evaluation_control_source_metadata_continue_issued(
                    &scope->bank_context, NULL, NULL, NULL, &rejected);
                if (!rejected.entry.settled
                    || scope->bank_context.identity) wl_session_gate_fatal();
                wl_session_checked_unlock(admission);
                return EINVAL;
            }
            pending.root = offer->ordinary_bind_root;
            retained_bind = false;
            admission->controlled_step_pending = true;
            admission->active_operations = 1;
            goto initialize_bind;
        }
        observation_recipe = parked_subject;
        if (parked_kind == WL_SESSION_SOURCE_PARKED_ISSUE) {
            offer = session->source_financial_head;
            if (!wl_session_source_attached_offer(session, offer,
                observation_recipe, admission->parked_issue_phase,
                &scope->bank_context, lease)) {
                wl_evaluation_control_source_metadata_preparation_t rejected;
                rejected.entry.settled = false;
                (void)wl_evaluation_control_source_metadata_continue_issued(
                    &scope->bank_context, NULL, NULL, NULL, &rejected);
                if (!rejected.entry.settled
                    || scope->bank_context.identity) wl_session_gate_fatal();
                wl_session_checked_unlock(admission);
                return EINVAL;
            }
            retained_role = false;
            admission->controlled_step_pending = true;
            admission->active_operations = 1;
            goto initialize_offer;
        }
        goto adopt_take;
    }
begin_take: {
        int entered = wl_evaluation_control_source_metadata_enter_issued(
            admission->source_bank, &scope->bank_context);
        if (entered) {
            wl_session_checked_unlock(admission);
            return entered < 0 ? -entered : EAGAIN;
        }
    }
adopt_take: {
        generic_open = true;
        int rc = wl_evaluation_control_source_observation_adopt_issued(
            &scope->bank_context);
        if (rc) {
            if (scope->bank_context.identity) wl_session_gate_fatal();
            wl_session_checked_unlock(admission);
            return EAGAIN;
        }
    }
initialize_step:
    scope->pending_before_dispatch = admission->controlled_step_pending;
    admission->controlled_step_pending = true;
    admission->active_operations++;
    wl_session_source_scope_initialize_step(scope, session, admission, lease);
    scope->observation_recipe = observation_recipe;
    scope->observation_open = generic_open;
    if (generic_open)
        wl_evaluation_control_source_linked_progress(&scope->bank_context);
    if (observation_recipe && wl_session_source_ready_cut(scope,
        WL_EVALUATION_CONTROL_SOURCE_READY_SETUP)) {
        admission->active_operations--;
        admission->controlled_step_pending = scope->pending_before_dispatch;
        wl_session_checked_unlock(admission);
        return EAGAIN;
    }
    if (!scope->observation_open && (admission->source_status_attempt ||
        admission->join_original_id))
        wl_session_source_status_observe(session, admission);
    wl_session_checked_unlock(admission);
    return 0;
}

/* SNAPSHOT owns a synchronous operation, including internal evaluation and
 * the complete callback batch. Only its own stopped attempt can be retried;
 * a retained STEP continuation remains protected. */
static int
wl_session_operation_begin_controlled_snapshot(wl_session_t *session,
    wl_session_snapshot_entry_t *entry)
{
    wl_session_admission_t *admission = session->operation_admission;
    if (!admission || !session->backend
        || !session->backend->session_controlled_step_state) return ENOTSUP;
    if (wl_session_admission_lock(admission) != 0) return EIO;
    int rc = EBUSY;
    if (!admission->source_ticket.kind && !admission->closing &&
        !admission->active_operations
        && !admission->controlled_step_pending &&
        !admission->exclusive_attempt) {
        wl_controlled_step_state_t state;
        if (session->source_c1_admission) {
            static const wl_evaluation_control_source_phase_policy_t policy = {
                212, 160, 96
            };
            wl_session_source_gate_state_t read = {session,
                                                   WL_CONTROLLED_STEP_IDLE};
            int read_rc = wl_session_source_gate_read_locked(admission, &policy,
                    wl_session_source_gate_state, &read);
            if (read_rc) {
                wl_session_checked_unlock(admission);
                return read_rc;
            }
            state = read.state;
        } else if (admission->snapshot_complete) {
            admission->repeat_completed_step = false;
            admission->active_operations = 1;
            wl_session_checked_unlock(admission);
            return 0;
        } else {
            if (entry && session->source_ordinary_join_candidate &&
                session->owns_operation_admission && admission->source_bank &&
                !session->input_load_failed && !wl_session_source_scope &&
                !wl_session_snapshot_entry &&
                session->backend->session_snapshot_repeat &&
                !session->source_financial_head && !admission->parked_subject) {
                int open = wl_evaluation_control_source_observation_open(
                    admission->source_bank, &entry->context);
                if (open) {
                    wl_session_checked_unlock(admission);
                    return open < 0 ? -open : WL_EVALUATION_CONTROL_CANCELLED;
                }
                entry->session = session;
                wl_session_snapshot_entry = entry;
            }
            state = session->backend->session_controlled_step_state(session);
        }
        if (state == WL_CONTROLLED_STEP_COMPLETE
            || (session->backend->session_controlled_snapshot_evaluates
            && (state == WL_CONTROLLED_STEP_IDLE
            || state == WL_CONTROLLED_STEP_DIRTY
            || state == WL_CONTROLLED_STEP_SNAPSHOT_RETRYABLE))) {
            admission->repeat_completed_step = false;
            admission->active_operations++;
            rc = 0;
        } else if (state == WL_CONTROLLED_STEP_IDLE) rc = ENOTSUP;
    }
    if (rc && entry && wl_session_snapshot_entry == entry)
        (void)wl_session_snapshot_entry_end(session);
    wl_session_checked_unlock(admission);
    return rc;
}

/* Observation tags are not logical states. Validate before enum conversion. */
static bool
wl_session_controlled_state_valid(int state)
{
    switch (state) {
    case WL_CONTROLLED_STEP_IDLE:
    case WL_CONTROLLED_STEP_PENDING:
    case WL_CONTROLLED_STEP_COMPLETE:
    case WL_CONTROLLED_STEP_RETRYABLE:
    case WL_CONTROLLED_STEP_INVALIDATED:
    case WL_CONTROLLED_STEP_DIRTY:
    case WL_CONTROLLED_STEP_SNAPSHOT_RETRYABLE:
    case WL_CONTROLLED_STEP_NATIVE_ERROR_CLEANUP_PENDING:
        return true;
    default:
        return false;
    }
}

wl_session_completed_owner_ticket_result_t
wl_session_completed_owner_ticket_reserve(wl_session_t *session,
    uint64_t operation_identity, uint64_t completed_attempt_id)
{
    wl_session_completed_owner_ticket_result_t out = {EINVAL, 0};
    const wl_session_source_scope_t *scope = wl_session_source_scope;
    if (!operation_identity || !completed_attempt_id
        || !wl_session_source_operation_scope_owned(session)
        || !scope->metadata_step
        || scope->metadata_mode != WL_SESSION_SOURCE_METADATA_NONE
        || wl_evaluation_control_active_attempt_id(
            session->evaluation_control) != completed_attempt_id) return out;
    wl_session_admission_t *admission = session->operation_admission;
    if (wl_session_admission_lock(admission)) {
        out.protocol = EIO; return out;
    }
    if (admission->active_operations != 1 || admission->closing
        || admission->exclusive_attempt || admission->completed_owner.selected)
        out.protocol = EBUSY;
    else if (admission->next_completed_owner_ticket == UINT64_MAX)
        out.protocol = EOVERFLOW;
    else {
        out.ticket = ++admission->next_completed_owner_ticket;
        out.protocol = 0;
    }
    wl_session_checked_unlock(admission);
    return out;
}

static bool
wl_session_completed_owner_shape(const wl_backend_controlled_completion_t *c)
{
    return c->selected
           && c->domain == WL_BACKEND_CONTROLLED_COMPLETION_POST_FINISH_TX
           && c->kind == WL_BACKEND_CONTROLLED_COMPLETION_STEP
           && c->operation_identity && c->ticket && c->completed_attempt_id;
}

static bool
wl_session_completed_owner_fields_equal(
    const wl_backend_controlled_completion_t *a,
    const wl_backend_controlled_completion_t *b)
{
    return a->operation_identity == b->operation_identity
           && a->ticket == b->ticket
           && a->completed_attempt_id == b->completed_attempt_id
           && a->result == b->result;
}

static bool
wl_session_completed_owner_equal(const wl_backend_controlled_completion_t *a,
    const wl_backend_controlled_completion_t *b)
{
    return wl_session_completed_owner_shape(a)
           && wl_session_completed_owner_shape(b)
           && wl_session_completed_owner_fields_equal(a, b);
}

typedef struct {
    const wl_backend_controlled_completion_t *first;
    const wl_backend_controlled_completion_t *second;
} wl_session_completed_owner_comparison_t;

static int
wl_session_completed_owner_compare(
    wl_evaluation_control_source_context_t *context, void *data)
{
    const wl_session_completed_owner_comparison_t *comparison = data;
    if (!wl_session_completed_owner_shape(comparison->first)) return EINVAL;
    if (context) {
        int rc = wl_evaluation_control_source_observation_ready_validation_cut(
            context,
            WL_EVALUATION_CONTROL_SOURCE_READY_VALIDATION_COMPLETION_FIRST);
        if (rc) return rc;
    }
    if (!wl_session_completed_owner_shape(comparison->second)) return EINVAL;
    if (context) {
        int rc = wl_evaluation_control_source_observation_ready_validation_cut(
            context,
            WL_EVALUATION_CONTROL_SOURCE_READY_VALIDATION_COMPLETION_SECOND);
        if (rc) return rc;
    }
    return wl_session_completed_owner_fields_equal(comparison->first,
               comparison->second) ? 0 : EINVAL;
}

static bool
wl_session_completed_owner_equal_delivered(const wl_session_t *session,
    const wl_backend_controlled_completion_t *a,
    const wl_backend_controlled_completion_t *b)
{
    wl_session_completed_owner_comparison_t comparison = {a, b};
    return wl_session_source_ready_validate(session,
               wl_session_completed_owner_compare, &comparison) == 0;
}

static void
wl_session_source_finish_completed_rebegin(wl_session_source_scope_t *scope)
{
    wl_session_admission_t *admission = scope->admission;
    if (wl_session_source_ready_cut(scope,
        WL_EVALUATION_CONTROL_SOURCE_READY_SETUP)) return;
    const wl_backend_controlled_completion_t *pin = &admission->completed_owner;
    bool park = pin->selected && pin->state == WL_CONTROLLED_STEP_PENDING
        && !admission->source_ticket.kind && !admission->parked_subject;
    if (park) {
        admission->parked_completed_ticket = pin->ticket;
        admission->parked_completed_identity = pin->operation_identity;
        admission->parked_completed_attempt = pin->completed_attempt_id;
    }
    if (wl_session_source_ready_cut(scope,
        WL_EVALUATION_CONTROL_SOURCE_READY_SETUP)) return;
    wl_session_source_retirement_step_cut(scope);
    scope->observation_stop =
        wl_evaluation_control_source_observation_ready_finish(
        &scope->bank_context, park ? &admission->parked_ready : NULL);
    if (scope->bank_context.identity) wl_session_gate_fatal();
    scope->observation_open = false;
    if (park && admission->parked_ready.identity) {
        admission->parked_kind = scope->delivered_completed_ack ?
            WL_SESSION_SOURCE_PARKED_COMPLETED_ACK :
            WL_SESSION_SOURCE_PARKED_COMPLETED_REBEGIN;
        admission->parked_subject = scope->observation_recipe->root;
    }
}

static void
wl_session_source_finish_delivered(wl_session_t *session,
    wl_session_source_scope_t *scope, bool exclusive)
{
    if (scope->delivered_completed_rebegin || scope->delivered_completed_ack) {
        wl_session_source_finish_completed_rebegin(scope);
        return;
    }
    wl_session_admission_t *admission = scope->admission;
    const wl_session_source_metadata_recipe_t *recipe =
        scope->observation_recipe;
    const wl_backend_financial_offer_t *offer = session->source_financial_head;
    wl_session_source_retirement_step_cut(scope);
    bool park = false;
    bool main_rebegin = scope->delivered_main_rebegin
        && !admission->source_ticket.kind && !admission->parked_subject;
    if (scope->delivered_issue_phase && !admission->source_ticket.kind
        && !admission->parked_subject) {
        if (wl_session_source_ready_cut(scope,
            WL_EVALUATION_CONTROL_SOURCE_READY_NEXT_OFFER)) return;
        if (wl_session_source_parked_offer_header(session, offer, recipe)) {
            if (wl_session_source_ready_cut(scope,
                WL_EVALUATION_CONTROL_SOURCE_READY_NEXT_OFFER_HEADER)) return;
            if (wl_session_source_parked_offer_actor(offer)) {
                if (wl_session_source_ready_cut(scope,
                    WL_EVALUATION_CONTROL_SOURCE_READY_NEXT_OFFER_ACTOR)) return;
                park = wl_session_source_parked_offer_phase(session, recipe,
                        scope->delivered_issue_phase);
            }
        }
    }
    if (main_rebegin && wl_session_source_ready_cut(scope,
        WL_EVALUATION_CONTROL_SOURCE_READY_SETUP)) return;
    wl_session_source_retirement_step_cut(scope);
    scope->observation_stop =
        wl_evaluation_control_source_observation_ready_finish(
        &scope->bank_context, (park || main_rebegin) ?
        &admission->parked_ready : NULL);
    /* No Original, terminal owner or retirement to sample once the
     * sole OPERATION has settled. Never read a retired context. */
    if (exclusive && !park && !main_rebegin) {
        if (scope->bank_context.identity) wl_session_gate_fatal();
        scope->observation_open = false;
        return;
    }
    wl_session_source_retirement_step_cut(scope);
    if (scope->bank_context.identity) wl_session_gate_fatal();
    scope->observation_open = false;
    if (main_rebegin && admission->parked_ready.identity) {
        admission->parked_kind = WL_SESSION_SOURCE_PARKED_MAIN_REBEGIN;
        admission->parked_subject = recipe->root;
    }
    if (park && admission->parked_ready.identity) {
        admission->parked_issue_phase = scope->delivered_issue_phase;
        admission->parked_kind = WL_SESSION_SOURCE_PARKED_ISSUE;
        admission->parked_subject = recipe;
    }
}

/* No Native operation or backend callback runs under this lock. A foreign
 * STEP's genuine EBUSY still retains this descriptive owner. */
static void
wl_session_completed_owner_pending_end(wl_session_t *session,
    const wl_backend_controlled_completion_t *completion,
    wl_session_source_scope_t *delivered)
{
    wl_session_admission_t *admission = session->operation_admission;
    /* The delivered path has already compared this same local receipt. */
    if (!admission ||
        (!delivered && !wl_session_completed_owner_shape(completion))
        || completion->state != WL_CONTROLLED_STEP_PENDING)
        wl_session_gate_fatal();
    if (delivered && delivered->observation_open)
        (void)wl_session_source_ready_cut(delivered,
            WL_EVALUATION_CONTROL_SOURCE_READY_COMPLETION_PENDING);
    if (wl_session_admission_lock(admission)) wl_session_gate_fatal();
    if (admission->active_operations != 1
        || completion->ticket > admission->next_completed_owner_ticket)
        wl_session_gate_fatal();
    if (delivered && delivered->observation_open)
        (void)wl_session_source_ready_cut(delivered,
            WL_EVALUATION_CONTROL_SOURCE_READY_COMPLETION_PIN);
    wl_session_source_terminal_cut(session, admission);
    if (admission->completed_owner.selected) {
        const bool same = delivered ?
            wl_session_completed_owner_equal_delivered(session,
                &admission->completed_owner, completion) :
            wl_session_completed_owner_equal(&admission->completed_owner,
                completion);
        if (!same) wl_session_gate_fatal();
    }
    admission->completed_owner = *completion;
    admission->controlled_step_pending = true;
    admission->controlled_step_complete = false;
    /* A delivered owner can park a new subject during settlement.
     * Only use the published head if that slot is still empty. */
    bool eligible_delivery = delivered && delivered->observation_open &&
        !delivered->observation_stop && !session->source_c1_admission &&
        session->source_ordinary_join_candidate &&
        !admission->source_ticket.kind && !admission->body_context.identity &&
        !admission->body_ack.id && !admission->body_ack.stopped &&
        !admission->parked_subject && !admission->source_status_attempt &&
        !admission->extrema_retirement_owners && !admission->terminal_sample &&
        !wl_evaluation_control_active_attempt_id(session->evaluation_control) &&
        session->backend->session_controlled_financial_head_complete;
#ifdef WL_SESSION_TEST_HOOKS
    if (eligible_delivery && wl_session_test_cancel_delivery) {
        wl_session_test_cancel_delivery = false;
        wl_evaluation_control_test_source_observation_cancel_at =
            WL_EVALUATION_CONTROL_TEST_SOURCE_READY_COMPLETION_RELEASE;
    }
#endif
    if (delivered && delivered->observation_open)
        wl_session_source_finish_delivered(session, delivered,
            eligible_delivery);
    if (eligible_delivery && !delivered->observation_stop &&
        !admission->parked_subject)
        admission->financial_reentry = true;
    else wl_session_source_terminal_cut(session, admission);
    if (wl_session_completed_guard &&
        wl_session_completed_postcall == session) {
        wl_evaluation_control_source_context_t *guard =
            wl_session_completed_guard;
        bool eligible = !admission->source_ticket.kind &&
            !admission->body_context.identity && !admission->body_ack.id &&
            !admission->body_ack.stopped && !admission->parked_subject &&
            !admission->source_status_attempt &&
            !admission->extrema_retirement_owners &&
            !admission->terminal_sample &&
            !wl_evaluation_control_active_attempt_id(
            session->evaluation_control) &&
            session->backend->session_controlled_financial_head_complete;
        wl_session_completed_guard_tick(session);
        wl_session_completed_guard = NULL;
        int stop = wl_evaluation_control_source_observation_continue(guard,
                true, NULL);
        if (guard->identity) wl_session_gate_fatal();
        admission->financial_reentry = eligible && !stop;
    }
    admission->active_operations = 0;
    if (admission->closing && wl_cond_signal(&admission->idle))
        wl_session_gate_fatal();
    if (delivered && admission->parked_subject &&
        wl_evaluation_control_source_metadata_observe_parked_ready(
            admission->source_bank, &admission->parked_ready, true) > 0)
        wl_session_gate_fatal();
    wl_session_checked_unlock(admission);
}

static void
wl_session_retirement_binding_clear(wl_session_admission_t *admission)
{
    admission->extrema_retirement_id = 0;
    admission->extrema_retirement_owners = 0;
    admission->extrema_retirement_native = NULL;
    admission->extrema_retirement_native_id = 0;
}

static void
wl_session_join_binding_clear(wl_session_admission_t *admission)
{
    admission->join_original_root = 0;
    admission->join_original_id = 0;
    admission->join_c1_id = 0;
    admission->join_original_actor = NULL;
}

static void
wl_session_operation_end_step(wl_session_t *session,
    wl_controlled_step_state_t state, bool continuation_pending,
    wl_session_source_scope_t *body_scope,
    const wl_evaluation_control_extrema_bank_t *lease)
{
    wl_session_admission_t *admission = session->operation_admission;
    if (!admission)
        return;

    if (wl_session_admission_lock(admission) != 0)
        wl_session_gate_fatal();
    /* A completed operation with no live loan, ACK or Original can
     * retire its bindings without revisiting inactive generations. */
    if (!body_scope && !continuation_pending &&
        state == WL_CONTROLLED_STEP_COMPLETE && (!lease || !lease->bank) &&
        !admission->completed_owner.selected && !admission->body_ack.id &&
        !admission->body_ack.stopped && !admission->body_context.identity &&
        !admission->source_status_attempt &&
        !wl_evaluation_control_active_attempt_id(session->evaluation_control) &&
        !admission->ordinary_parent_rearm &&
        !admission->closing && admission->active_operations == 1) {
        admission->active_operations = 0;
        admission->controlled_step_pending = false;
        admission->controlled_step_complete = true;
        wl_session_join_binding_clear(admission);
        if (admission->extrema_retirement_id ||
            admission->extrema_retirement_owners ||
            admission->extrema_retirement_native ||
            admission->extrema_retirement_native_id)
            wl_session_retirement_binding_clear(admission);
        admission->body_ack_parked = false;
        wl_session_checked_unlock(admission);
        return;
    }
    if (body_scope && body_scope->observation_open)
        wl_evaluation_control_source_linked_progress(&body_scope->bank_context);
    wl_session_source_retirement_lease_cut(lease);
    if (admission->completed_owner.selected) {
        if (state != WL_CONTROLLED_STEP_PENDING) wl_session_gate_fatal();
        continuation_pending = true;
    }
    wl_session_source_ack_held(admission);
    admission->active_operations--;
    /* Only a STEP that returned EAGAIN with its live operation identity has
     * transferred a continuation to this caller. A backend EBUSY caused by a
     * separately parked frame must not poison session admission as though it
     * were a continuation created by this STEP call. */
    admission->controlled_step_pending = continuation_pending;
    wl_session_source_join_original_cut(session, admission);
    uint64_t generation = admission->join_original_id ?
        admission->join_original_id : admission->join_c1_id;
    if (!continuation_pending || (generation &&
        generation != wl_evaluation_control_active_attempt_id(
            session->evaluation_control))) {
        wl_session_join_binding_clear(admission);
    }
    if (!continuation_pending) {
        wl_session_retirement_binding_clear(admission);
    }
    if (!continuation_pending && admission->source_status_attempt
        && wl_session_source_actor_current_equal(
            admission->source_status_actor))
        admission->source_status_attempt = 0;
    if (admission->completed_owner.selected)
        admission->controlled_step_complete = false;
    wl_session_source_ack_held(admission);
    if (state == WL_CONTROLLED_STEP_COMPLETE
        || state == WL_CONTROLLED_STEP_RETRYABLE
        || state == WL_CONTROLLED_STEP_INVALIDATED
        || state == WL_CONTROLLED_STEP_DIRTY
        || state == WL_CONTROLLED_STEP_SNAPSHOT_RETRYABLE)
        admission->controlled_step_complete = true;
    else if (state == WL_CONTROLLED_STEP_IDLE)
        admission->controlled_step_complete = false;
    if (admission->closing && admission->active_operations == 0)
        if (wl_cond_signal(&admission->idle) != 0)
            wl_session_gate_fatal();
    wl_session_source_retirement_lease_cut(lease);
    if (admission->source_status_attempt || admission->join_original_id)
        wl_session_source_status_observe(session, admission);
    if (body_scope) {
        /* A consumed receipt releases the Native lender. The admitted
         * parent still owns one outgoing observation until its next STEP. */
        if (continuation_pending && (admission->body_parked.subject ||
            body_scope->body_ack || body_scope->ordinary_return) &&
            !session->source_financial_head && !admission->closing &&
            !admission->parked_subject &&
            !admission->source_ticket.kind && body_scope->observation_open &&
            body_scope->admission == admission && body_scope->metadata_mode ==
            WL_SESSION_SOURCE_METADATA_NONE && body_scope->observation_state ==
            WL_SESSION_READY_REFUSAL_NONE) {
            admission->body_ack_parked = body_scope->body_ack;
            wl_session_source_retirement_lease_cut(lease);
            int moved = wl_evaluation_control_source_observation_move_generic(
                &body_scope->bank_context, &admission->body_context);
            if (!moved) {
                body_scope->observation_open = false;
                admission->ordinary_parent_parked = body_scope->ordinary_return;
                WL_SESSION_BODY_RETURN_WITNESS(body_scope, 3);
                if (body_scope->body_ack)
                    WL_SESSION_BODY_RETURN_WITNESS(body_scope, 4);
            } else if (!body_scope->bank_context.identity) {
                body_scope->observation_open = false;
                body_scope->observation_stop = moved;
                wl_session_source_ack_begin(admission, moved);
            }
        }
        wl_session_source_retirement_lease_cut(lease);
        /* Keep the original admission observation through the handoff
         * to the first bind. Only bypass the empty ACK tail after all
         * competing owners and the active Original have been excluded. */
        if (continuation_pending &&
            session->source_financial_head &&
            session->source_financial_head->ordinary_bind_root &&
            body_scope->observation_open && !admission->source_ticket.kind &&
            !admission->completed_owner.selected &&
            !admission->parked_subject &&
            !admission->body_ack.id && !admission->body_ack.stopped &&
            !admission->body_context.identity &&
            !admission->source_status_attempt &&
            !admission->join_original_id && !admission->join_c1_id &&
            !admission->extrema_retirement_id &&
            !admission->extrema_retirement_owners &&
            !admission->terminal_sample && !admission->closing &&
            !wl_evaluation_control_active_attempt_id(
                session->evaluation_control) &&
            session->backend->session_controlled_financial_head_complete){
            wl_evaluation_control_source_linked_progress(
                &body_scope->bank_context);
            admission->body_ack_parked = false;
            admission->financial_reentry =
                !wl_session_source_observation_end(body_scope);
            if (body_scope->observation_open) wl_session_gate_fatal();
            wl_session_source_scope = body_scope->previous;
            wl_session_checked_unlock(admission);
            return;
        }
        (void)wl_session_source_observation_end(body_scope);
        if (body_scope->observation_open) wl_session_gate_fatal();
        wl_session_source_scope = body_scope->previous;
    }
    wl_session_source_retirement_lease_cut(lease);
    if (body_scope && admission->body_context.identity) {
        int observed =
            wl_evaluation_control_source_observation_tick_parked(
            admission->source_bank, &admission->body_context);
        if (!observed) {
            wl_session_checked_unlock(admission);
            return;
        }
        wl_session_source_ack_begin(admission, observed);
        if (admission->body_context.identity) wl_session_gate_fatal();
    }
    if (admission->body_ack.stopped && continuation_pending) {
        (void)wl_session_source_ack_poll(admission);
        wl_session_checked_unlock(admission);
        return;
    }
    if (admission->body_ack.stopped) wl_session_source_ack_complete(admission);
    if (!admission->body_context.identity && !admission->body_ack.id)
        admission->body_ack_parked = false;
    if (!continuation_pending && admission->ordinary_parent_rearm &&
        !admission->active_operations && !admission->source_ticket.kind &&
        !admission->parked_subject && !admission->completed_owner.selected) {
        if (wl_session_source_failure_paid(session, admission,
            WL_SESSION_JOIN_FAILURE_PARENT_REARM,
            false)) wl_session_gate_fatal();
        admission->ordinary_parent_rearm = false;
    }
    wl_session_checked_unlock(admission);
}

/* Admission is locked and the sole active operation has been authenticated.
 * No session/result access follows unlock. */
static void
wl_session_source_metadata_admission_release_locked(
    wl_session_admission_t *admission)
{
    admission->active_operations = 0;
    admission->controlled_step_pending = true;
    if (admission->closing && wl_cond_signal(&admission->idle))
        wl_session_gate_fatal();
    if (admission->parked_subject &&
        wl_evaluation_control_source_metadata_observe_parked_ready(
            admission->source_bank, &admission->parked_ready, true) > 0)
        wl_session_gate_fatal();
    wl_session_checked_unlock(admission);
}

static int
wl_session_source_metadata_admission_end(wl_session_source_scope_t *scope,
    int pending_result)
{
    (void)wl_session_source_observation_end(scope);
    if (scope->observation_open) wl_session_gate_fatal();
    wl_session_source_scope = scope->previous;
    wl_session_admission_t *admission = scope->admission;
    if (wl_session_admission_lock(admission)) wl_session_gate_fatal();
    if (admission->active_operations != 1) wl_session_gate_fatal();
    if (scope->metadata_mode == WL_SESSION_SOURCE_METADATA_RETAINED_ISSUED
        || scope->metadata_mode ==
        WL_SESSION_SOURCE_METADATA_RETAINED_ISSUED_BIND) {
        wl_session_source_ticket_t *ticket = &admission->source_ticket;
        ticket->state = scope->retained_output.state;
        ticket->kind = scope->retained_protocol_only ?
            WL_SESSION_SOURCE_TICKET_PROTOCOL_ONLY :
            scope->metadata_mode == WL_SESSION_SOURCE_METADATA_RETAINED_ISSUED ?
            WL_SESSION_SOURCE_TICKET_ROLE_RESULT :
            WL_SESSION_SOURCE_TICKET_BIND_RESULT;
        if (scope->retained_protocol_only) ticket->root = NULL;
    }
    wl_session_source_metadata_admission_release_locked(admission);
    return pending_result;
}

/* The canonical issued publisher has settled the BANK context and has
 * never opened an observation or acquired a retained ticket. */
static int
wl_session_source_metadata_admission_end_issued(
    wl_session_source_scope_t *scope, int pending_result)
{
    if (scope->observation_open) wl_session_gate_fatal();
    wl_session_source_scope = scope->previous;
    wl_session_admission_t *admission = scope->admission;
    if (wl_session_admission_lock(admission)) wl_session_gate_fatal();
    if (admission->active_operations != 1) wl_session_gate_fatal();
    wl_session_source_metadata_admission_release_locked(admission);
    return pending_result;
}

/* Only the two pre-backend observations use this exact reservation rollback.
 * No logical state is inferred and no backend/Original operation is needed. */
static int
wl_session_source_unstarted_end(wl_session_source_scope_t *scope, int result)
{
    (void)wl_session_source_observation_end(scope);
    if (scope->observation_open) wl_session_gate_fatal();
    wl_session_source_scope = scope->previous;
    wl_session_admission_t *admission = scope->admission;
    if (wl_session_admission_lock(admission)) wl_session_gate_fatal();
    if (admission->active_operations != 1 || admission->exclusive_attempt)
        wl_session_gate_fatal();
    admission->active_operations = 0;
    if (scope->metadata_step)
        admission->controlled_step_pending = scope->pending_before_dispatch;
    if (admission->closing && wl_cond_signal(&admission->idle))
        wl_session_gate_fatal();
    wl_session_checked_unlock(admission);
    return result;
}

#ifdef WL_SESSION_TEST_HOOKS
const wl_backend_financial_offer_t *(*wl_session_test_retained_claim_offer)(
    const wl_backend_financial_offer_t *);
void (*wl_session_test_before_source_observation)(wl_session_t *, bool);
void (*wl_session_test_issued_metadata)(
    wl_session_t *, wl_session_test_issued_metadata_t);
void (*wl_session_test_before_issued_open)(
    wl_session_t *, wl_session_source_metadata_role_t, unsigned, bool);
void (*wl_session_test_issued_claim_bound)(
    wl_session_t *, wl_session_source_metadata_role_t, unsigned);
void (*wl_session_test_metadata_observation_stop)(wl_session_t *, bool, int);
void (*wl_session_test_before_destroy_seal)(wl_session_t *);
void (*wl_session_test_after_destroy_seal)(wl_session_t *);
#endif

static void
wl_session_source_metadata_store_outcome(
    wl_session_source_metadata_result_t *result,
    const wl_evaluation_control_source_metadata_preparation_t *prepared)
{
    result->preparation_protocol = prepared->preparation_protocol;
    result->outcome = prepared->outcome;
    result->semantic_valid = prepared->result_published;
}

static int
wl_session_source_metadata_prepare_bound(const void *opaque, unsigned group,
    wl_evaluation_control_source_metadata_preparation_t *prepared)
{
    const wl_session_source_metadata_recipe_t *recipe = opaque;
    switch (group) {
    case WL_EVALUATION_CONTROL_SOURCE_METADATA_CLAIM_BIND_PACKET: {
        int rc = recipe->resolve(recipe, WL_SESSION_SOURCE_METADATA_CLAIM_BIND,
                (wl_session_source_metadata_preparation_t *)prepared);
#ifdef WL_SESSION_TEST_HOOKS
        if (!rc && wl_session_test_issued_claim_bound)
            wl_session_test_issued_claim_bound(recipe->session, recipe->role,
                *recipe->phase);
#endif
        return rc;
    }
    case WL_EVALUATION_CONTROL_SOURCE_METADATA_CLAIM_ACTOR_PACKET:
        group = WL_SESSION_SOURCE_METADATA_CLAIM_ACTOR;
        break;
    case WL_EVALUATION_CONTROL_SOURCE_METADATA_CLAIM_OFFER_CHECK_PACKET:
        group = WL_SESSION_SOURCE_METADATA_CLAIM_OFFER_CHECK;
        break;
    case WL_EVALUATION_CONTROL_SOURCE_METADATA_CLAIM_OFFER_PACKET:
        group = WL_SESSION_SOURCE_METADATA_CLAIM_OFFER;
        break;
    case WL_EVALUATION_CONTROL_SOURCE_METADATA_TERMINAL_POLL:
        wl_session_source_terminal_progress(recipe->session);
        return 0;
    case WL_EVALUATION_CONTROL_SOURCE_METADATA_BINDING_PACKET:
        group = WL_SESSION_SOURCE_METADATA_BINDING_PROVE;
        break;
    case WL_EVALUATION_CONTROL_SOURCE_METADATA_TUPLE_ROUTE_PACKET:
        group = WL_SESSION_SOURCE_METADATA_TUPLE_ROUTE;
        break;
    case WL_EVALUATION_CONTROL_SOURCE_METADATA_TUPLE_ORIGIN_PACKET:
        group = WL_SESSION_SOURCE_METADATA_TUPLE_ORIGIN;
        break;
    case WL_EVALUATION_CONTROL_SOURCE_METADATA_TUPLE_SELECT_PACKET:
        group = WL_SESSION_SOURCE_METADATA_TUPLE_SELECT;
        break;
    case WL_EVALUATION_CONTROL_SOURCE_METADATA_TUPLE_VALIDATE_PACKET:
        group = WL_SESSION_SOURCE_METADATA_TUPLE_VALIDATE;
        break;
    case WL_EVALUATION_CONTROL_SOURCE_METADATA_ACTION_PACKET:
        group = WL_SESSION_SOURCE_METADATA_ACTION_SELECT;
        break;
    case WL_EVALUATION_CONTROL_SOURCE_METADATA_RESULT_AUTH_PACKET:
        group = WL_SESSION_SOURCE_METADATA_RESULT_AUTH;
        break;
    case WL_EVALUATION_CONTROL_SOURCE_METADATA_RESULT_PREPARE_PACKET: {
        int rc = recipe->resolve(recipe,
                WL_SESSION_SOURCE_METADATA_RESULT_PREPARE,
                (wl_session_source_metadata_preparation_t *)prepared);
        if (!rc)
            wl_session_source_metadata_store_outcome(recipe->result, prepared);
        return rc;
    }
    case WL_EVALUATION_CONTROL_SOURCE_METADATA_RESULT_READY_PACKET: {
        wl_session_source_metadata_preparation_t *take = (void *)prepared;
        if (!take->publish_presentation) return ENOENT;
        /* A completed C1 JOIN consumes the MAIN receipt on the next
         * public turn. Park only after Original retirement. A live
         * Original or its successor keeps the normal C1 OPEN path. */
        const wl_session_t *session = recipe->session;
        bool ready = recipe->role == WL_SESSION_SOURCE_METADATA_MAIN &&
            prepared->result_published && prepared->outcome.action_called &&
            !prepared->outcome.action_result &&
            (!session->source_c1_admission ||
            (session->source_ordinary_join_candidate &&
            session->owns_operation_admission && session->operation_admission &&
            session->owns_evaluation_control && session->evaluation_control &&
            session->operation_admission->completed_owner.selected &&
            !wl_evaluation_control_active_attempt_id(
                session->evaluation_control)));
        /* The active Session reservation and busy slot still exclude a
         * receiver. The actual result becomes ready after BANK settlement. */
        take->publish_presentation(recipe, take->presentation_mask, ready);
        take->presentation_staged = true;
        return ready ? WL_EVALUATION_CONTROL_SOURCE_METADATA_PRESENTED_READY :
               0;
    }
    case 0:
        group = WL_SESSION_SOURCE_METADATA_BINDING_RESUME;
        break;
    case 1:
        group = WL_SESSION_SOURCE_METADATA_TUPLE_RESUME;
        break;
    case 2:
        group = WL_SESSION_SOURCE_METADATA_ACTION_RESUME;
        break;
    }
    return recipe->resolve(recipe, group,
               (wl_session_source_metadata_preparation_t *)prepared);
}

static int
wl_session_source_issued_continue(wl_session_source_scope_t *scope,
    const wl_evaluation_control_source_phase_policy_t *policy,
    wl_evaluation_control_source_metadata_prepare_fn prepare,
    const void *recipe,
    wl_evaluation_control_source_metadata_preparation_t *prepared)
{
    if (scope->metadata_mode == WL_SESSION_SOURCE_METADATA_RETAINED_ISSUED
        || scope->metadata_mode ==
        WL_SESSION_SOURCE_METADATA_RETAINED_ISSUED_BIND) {
        int rc = wl_evaluation_control_source_metadata_continue_retained_owned(
            &scope->bank_context, policy, prepare, recipe, prepared,
            &scope->retained_output);
        /* Genuine settlement initializes the output even on rejected recipe. */
        if (!prepared->entry.settled || scope->bank_context.identity)
            wl_session_gate_fatal();
        return rc ? rc : scope->retained_output.financial_result;
    }
    if (scope->metadata_mode == WL_SESSION_SOURCE_METADATA_ISSUED
        && policy == &wl_session_source_metadata_role_policy
        && prepare == wl_session_source_metadata_prepare)
        return wl_evaluation_control_source_metadata_continue_issued_bound(
            &scope->bank_context, policy,
            wl_session_source_metadata_prepare_bound,
            recipe, prepared);
    return wl_evaluation_control_source_metadata_continue_issued(
        &scope->bank_context, policy, prepare, recipe, prepared);
}

/* Actual OPEN belongs to this public frame and must settle on every exit. */
static int
wl_session_source_step_metadata_execute_issued_body(
    wl_session_source_scope_t *scope)
{
    if (scope->observation_open) wl_session_gate_fatal();
    const wl_session_source_metadata_recipe_t *r = scope->metadata_recipe;
    bool canonical = scope->issued_bound;
    wl_session_source_metadata_preparation_t prepared;
    prepared.source = (wl_evaluation_control_source_metadata_preparation_t){0};
    if (canonical && wl_evaluation_control_source_metadata_observe_issued(
            &scope->bank_context)) wl_session_gate_fatal();
    /* CLAIM compares this actual returned offer with the canonical Root slot.
    * Core group0 later overwrites this temporary view with financial data. */
#ifdef WL_SESSION_TEST_HOOKS
    if (scope->metadata_mode == WL_SESSION_SOURCE_METADATA_RETAINED_ISSUED
        && wl_session_test_retained_claim_offer)
        scope->metadata_offer =
            wl_session_test_retained_claim_offer(scope->metadata_offer);
#endif
    prepared.financial_record = (void *)scope->metadata_offer;
    prepared.claim_recipe = NULL;
    prepared.binding_recipe = NULL;
    prepared.tuple_recipe = NULL;
    prepared.action_recipe = NULL;
    prepared.presentation_recipe = NULL;
    prepared.publish_presentation = NULL;
    prepared.presentation_staged = false;
    int protocol = !r || r->identity != r || r->session != scope->session
        || !r->root || !r->resolve ? EINVAL : 0;
    if (!protocol) {
        wl_session_source_retirement_step_cut(scope);
        if (canonical) {
            protocol = wl_evaluation_control_source_metadata_claim_issued(
                &scope->bank_context,
                wl_session_source_metadata_prepare_bound, r,
                &prepared.source);
            if (protocol < 0) wl_session_gate_fatal();
        } else {
            protocol = r->resolve(r, WL_SESSION_SOURCE_METADATA_CLAIM,
                    &prepared);
        }
    }
    if (protocol) {
        scope->retained_protocol_only = true;
        (void)wl_session_source_issued_continue(
            scope, NULL, NULL, NULL, &prepared.source);
        if (!prepared.source.entry.settled || scope->bank_context.identity)
            wl_session_gate_fatal();
        /* CLAIM failed before its final busy publication. No unproved or
         * already-busy slot belongs to this rejected invocation. */
        return wl_session_source_metadata_admission_end(scope, protocol);
    }
    wl_session_source_retirement_step_cut(scope);
    wl_session_source_metadata_result_t *result = r->result;
    result->before_phase = *r->phase;
    result->thread_cookie = &wl_session_thread_cookie;
    result->scheduled = true;
#ifdef WL_SESSION_TEST_HOOKS
    if (r->resolve(r, WL_SESSION_SOURCE_METADATA_BEFORE, NULL))
        wl_session_gate_fatal();
#endif
    int financial;
    wl_session_source_retirement_step_cut(scope);
    if (canonical) {
        wl_evaluation_control_source_linked_progress(&scope->bank_context);
        prepared.source.terminal_poll = scope->admission->terminal_sample !=
            NULL;
        financial = wl_evaluation_control_source_metadata_continue_issued_bound(
            &scope->bank_context, &wl_session_source_metadata_role_policy,
            wl_session_source_metadata_prepare_bound, r, &prepared.source);
    } else
        financial = wl_session_source_issued_continue(scope,
                wl_session_source_metadata_policy(scope->session, r),
                wl_session_source_metadata_prepare, r, &prepared.source);
    wl_session_admission_t *ending_admission = NULL;
    if (!prepared.source.entry.settled && prepared.source.entry.begun
        && canonical && prepared.presentation_staged && !financial) {
        /* The active operation still excludes every other Session caller.
         * Acquire admission before reacquiring BANK for the final report. */
        wl_session_source_retirement_step_cut(scope);
        ending_admission = scope->admission;
        if (wl_session_admission_lock(ending_admission)
            || ending_admission->active_operations != 1
            || ending_admission->source_ticket.kind
            || ending_admission->parked_subject) wl_session_gate_fatal();
        financial = wl_evaluation_control_source_metadata_finish_issued_ready(
            &scope->bank_context, &prepared.source,
            &ending_admission->parked_ready);
        if (ending_admission->parked_ready.identity) {
            if (wl_evaluation_control_source_metadata_observe_parked_ready(
                    ending_admission->source_bank,
                    &ending_admission->parked_ready, false) > 0)
                wl_session_gate_fatal();
            ending_admission->parked_kind = WL_SESSION_SOURCE_PARKED_READY;
            ending_admission->parked_ready_foreign_work_limit =
                prepared.source.groups_completed >= 2
                && prepared.tuple_route == WL_SESSION_SOURCE_TUPLE_TERMINAL
                && prepared.kind ==
                WL_SESSION_SOURCE_METADATA_FINANCIER_BEGIN_FAILURE;
            ending_admission->parked_subject = r;
        }
    }
    wl_session_source_retirement_step_cut(scope);
    if (!prepared.source.entry.settled || scope->bank_context.identity)
        wl_session_gate_fatal();
    result->financial_result = financial;
    if (!prepared.presentation_staged) {
        wl_session_source_metadata_store_outcome(result, &prepared.source);
        if (r->resolve(r, WL_SESSION_SOURCE_METADATA_RESULT_STORED, NULL))
            wl_session_gate_fatal();
    }
    if (ending_admission && ending_admission->parked_subject)
        wl_evaluation_control_source_linked_progress(
            &ending_admission->parked_ready);
    result->ready = true;
#ifdef WL_SESSION_TEST_HOOKS
    /* Only the test diagnostic can separate this observation from the
     * one immediately before releasing the issued operation below. */
    wl_session_source_retirement_step_cut(scope);
    /* The diagnostic may try destruction. The real active operation is
     * still reserved while it runs, just as in the ordinary issuer. */
    if (ending_admission) {
        wl_session_checked_unlock(ending_admission);
        ending_admission = NULL;
    }
    if (r->resolve(r, WL_SESSION_SOURCE_METADATA_AFTER, NULL))
        wl_session_gate_fatal();
    if (wl_session_test_issued_metadata
        && scope->metadata_mode == WL_SESSION_SOURCE_METADATA_ISSUED
        && r->accounting_class ==
        WL_SESSION_SOURCE_METADATA_ACCOUNTING_COLUMNAR_ROLE) {
        wl_session_test_issued_metadata_t sample = {
            .role = r->role, .before_phase = result->before_phase,
            .after_phase = *r->phase,
            .groups_completed = prepared.source.groups_completed,
            .operation_identity = result->operation_identity,
            .financial_result = result->financial_result,
            .preparation_protocol = result->preparation_protocol,
            .action_result = result->outcome.action_result,
            .action_called = result->outcome.action_called,
            .semantic_valid = result->semantic_valid,
            .main_tuple_prepared = canonical &&
                prepared.source.groups_completed >= 2
                && prepared.tuple_route == WL_SESSION_SOURCE_TUPLE_MAIN
        };
        wl_session_test_issued_metadata(scope->session, sample);
    }
#endif
    wl_session_source_retirement_step_cut(scope);
    *r->busy = false; result->scheduled = false;
    if (ending_admission) {
        wl_session_source_scope = scope->previous;
        int pending = scope->issued_pending_result;
        wl_session_source_metadata_admission_release_locked(ending_admission);
        return pending;
    }
    if (prepared.presentation_staged)
        return wl_session_source_metadata_admission_end_issued(scope,
                   scope->issued_pending_result);
    return wl_session_source_metadata_admission_end(scope,
               scope->issued_pending_result);
}

static int
wl_session_source_step_metadata_execute_issued(wl_session_source_scope_t *scope)
{
    const wl_session_source_metadata_recipe_t *saved =
        wl_session_extrema_issued_recipe;
    const wl_session_source_metadata_recipe_t *recipe = scope->metadata_recipe;
    wl_session_source_retirement_step_cut(scope);
    wl_session_extrema_issued_recipe =
        scope->issued_bound && scope->retirement_lease &&
        scope->retirement_lease->retirement &&
        recipe && recipe->identity == recipe &&
        recipe->session == scope->session &&
        recipe->role == WL_SESSION_SOURCE_METADATA_MAIN ? recipe : NULL;
    wl_session_source_retirement_step_cut(scope);
    if (scope->issued_bound) wl_evaluation_control_source_linked_progress(
            &scope->bank_context);
    int rc = wl_session_source_step_metadata_execute_issued_body(scope);
    /* The issued operation may have released admission. Only restore TLS. */
    wl_session_extrema_issued_recipe = saved;
    return rc;
}

static int
wl_session_source_step_metadata_execute_bind(wl_session_source_scope_t *scope)
{
    if (scope->observation_open) wl_session_gate_fatal();
    if (scope->issued_bound
        && wl_evaluation_control_source_metadata_observe_issued(
            &scope->bank_context)) wl_session_gate_fatal();
    /* On reentry the issuing lane can settle inside the backend.
     * Only the same actor's still-active JOIN spans its return. */
    if (!scope->issued_bound)
        wl_session_source_join_original_cut(scope->session, scope->admission);
    int rc = scope->session->backend->session_controlled_metadata_bind_continue(
        scope->session, scope->metadata_bind_root);
    if (!scope->issued_bound)
        wl_session_source_join_original_cut(scope->session, scope->admission);
    if (scope->bank_context.identity) {
        scope->retained_protocol_only = true;
        wl_evaluation_control_source_metadata_preparation_t rejected;
        rejected.entry.settled = false;
        (void)wl_session_source_issued_continue(
            scope, NULL, NULL, NULL, &rejected);
        if (!rejected.entry.settled || scope->bank_context.identity)
            wl_session_gate_fatal();
    }
    if (scope->issued_bound
        && scope->metadata_mode == WL_SESSION_SOURCE_METADATA_ISSUED_BIND) {
        wl_session_admission_t *admission = scope->admission;
        if (admission->parked_subject &&
            wl_evaluation_control_source_metadata_observe_parked_bind(
                admission->source_bank, &admission->parked_ready) > 0)
            wl_session_gate_fatal();
        return wl_session_source_metadata_admission_end_issued(scope, rc);
    }
    return wl_session_source_metadata_admission_end(scope, rc);
}

void
wl_session_source_ready_live_main_progress(const wl_session_t *session,
    wl_evaluation_control_source_ready_cut_t cut)
{
    wl_session_source_scope_t *scope = wl_session_source_scope;
    if (!scope || scope->session != session) return;
    wl_session_source_retirement_step_cut(scope);
    if (!scope->observation_open) return;
    switch (scope->observation_state) {
    case WL_SESSION_READY_DELIVERED:
        if (scope->delivered_live_main)
            (void)wl_session_source_ready_cut(scope, cut);
        break;
    case WL_SESSION_READY_MAIN_REBEGIN:
        if (scope->main_result_consumed)
            wl_session_source_main_unpaid_progress(scope);
        break;
    default:
        break;
    }
}

static int
wl_session_source_ready_live_main_end(wl_session_source_scope_t *scope, int rc,
    bool repark)
{
    wl_session_source_ready_live_main_progress(scope->session,
        WL_EVALUATION_CONTROL_SOURCE_READY_SETUP);
    wl_session_admission_t *admission = scope->admission;
    if (!admission || wl_session_admission_lock(admission)
        || admission->active_operations != 1
        || admission->completed_owner.selected) wl_session_gate_fatal();
    if (repark)
        wl_session_source_ready_live_main_progress(scope->session,
            WL_EVALUATION_CONTROL_SOURCE_READY_SETUP);
    if (scope->observation_open) {
        if (repark) {
            if (admission->parked_subject || admission->source_ticket.kind
                || wl_evaluation_control_source_observation_repark_unpaid(
                    &scope->bank_context, &admission->parked_ready) > 0
                || scope->bank_context.identity) wl_session_gate_fatal();
            scope->observation_open = false;
            if (admission->parked_ready.identity) {
                admission->parked_kind = WL_SESSION_SOURCE_PARKED_MAIN_REBEGIN;
                admission->parked_subject = scope->metadata_bind_root;
            }
        } else wl_session_source_finish_delivered(scope->session, scope, false);
    }
    wl_session_source_scope = scope->previous;
    wl_session_source_metadata_admission_release_locked(admission);
    return rc;
}

static int
wl_session_source_step_metadata_execute_recipe(
    wl_session_source_scope_t *scope, int pending_result)
{
    const wl_session_source_metadata_recipe_t *recipe = scope->metadata_recipe;
    wl_session_source_metadata_result_t *result = recipe->result;
    /* Actual SELECT bound this immutable slot, kept busy, and returned
     * immediately through the backend. No user/diagnostic callback intervenes.
     * All mutable financial tuple/phase checks occur after real initial0. */
    if (scope != wl_session_source_scope
        || scope->metadata_mode != WL_SESSION_SOURCE_METADATA_RECIPE)
        wl_session_gate_fatal();
    wl_session_source_metadata_preparation_t prepared;
    prepared.source = (wl_evaluation_control_source_metadata_preparation_t){0};
    const wl_evaluation_control_source_phase_policy_t *policy =
        wl_session_source_metadata_policy(scope->session, recipe);
    int ending = wl_session_source_observation_end(scope);
    if (ending) {
        result->financial_result = ending;
        result->preparation_protocol = 0;
        result->outcome = (wl_evaluation_control_source_metadata_outcome_t){0};
        result->semantic_valid = false;
        if (scope->session->backend->session_controlled_financial_head_complete
            && recipe->resolve(recipe,
            WL_SESSION_SOURCE_METADATA_OBSERVATION_STOP, NULL))
            wl_session_gate_fatal();
        result->ready = true;
#ifdef WL_SESSION_TEST_HOOKS
        if (wl_session_test_metadata_observation_stop)
            wl_session_test_metadata_observation_stop(scope->session, true,
                ending);
#endif
    } else {
        result->financial_result =
            wl_evaluation_control_source_bank_run_metadata_recipe(
            scope->admission->source_bank, scope->lane, policy,
            wl_session_source_metadata_prepare, recipe, &prepared.source);
        result->preparation_protocol = prepared.source.preparation_protocol;
        result->outcome = prepared.source.outcome;
        result->semantic_valid = prepared.source.result_published;
        if (scope->session->backend->session_controlled_financial_head_complete
            && recipe->resolve(recipe, WL_SESSION_SOURCE_METADATA_RESULT_STORED,
            NULL))
            wl_session_gate_fatal();
        result->ready = true;
#ifdef WL_SESSION_TEST_HOOKS
        if (recipe->resolve(recipe, WL_SESSION_SOURCE_METADATA_AFTER, NULL))
            wl_session_gate_fatal();
#endif
    }
    *recipe->busy = false;
    result->scheduled = false;
    return wl_session_source_metadata_admission_end(scope, pending_result);
}

/* Backend routing has already returned before this issuer starts. Admission
 * still excludes every public mutation/destroy/reentry throughout settlement. */
static int
wl_session_source_step_metadata_execute(wl_session_t *session,
    wl_session_source_scope_t *scope, int pending_result)
{
    const wl_session_source_metadata_request_t *request = &scope->metadata;
    wl_session_source_metadata_result_t *result = request->result;
    if (scope != wl_session_source_scope || !scope->metadata_step
        || scope->metadata_mode != WL_SESSION_SOURCE_METADATA_REQUEST
        || scope->session != session || scope->admission !=
        session->operation_admission || !result || result->identity != result
        || !result->scheduled || result->ready || result->session != session
        || result->admission != scope->admission
        || result->owner != request->owner
        || result->operation_id != request->operation_id
        || result->operation_identity != request->operation_identity
        || result->before_phase != request->before_phase
        || result->kind != request->kind
        || *request->phase != request->before_phase
        || result->thread_cookie != &wl_session_thread_cookie
        || !*request->busy) wl_session_gate_fatal();
    static const wl_evaluation_control_source_phase_policy_t policy = {
        208, 224, 80
    };
    int ending = wl_session_source_observation_end(scope);
    if (ending) {
        result->financial_result = ending;
        result->preparation_protocol = 0;
        result->outcome = (wl_evaluation_control_source_metadata_outcome_t){0};
        result->semantic_valid = false;
        result->ready = true;
#ifdef WL_SESSION_TEST_HOOKS
        if (wl_session_test_metadata_observation_stop)
            wl_session_test_metadata_observation_stop(session, false, ending);
#endif
    } else {
        result->financial_result =
            wl_evaluation_control_source_bank_run_metadata(
            scope->admission->source_bank, scope->lane, &policy,
            request->action,
            request->payload, &result->outcome);
        result->ready = true;
#ifdef WL_SESSION_TEST_HOOKS
        if (request->after) request->after(request->payload);
#endif
    }
    *request->busy = false;
    result->scheduled = false;
    /* No result/Step/session access follows the final admission unlock. */
    return wl_session_source_metadata_admission_end(scope, pending_result);
}

#ifdef WL_SESSION_TEST_HOOKS
int
wl_session_test_completed_pin_view(const wl_session_t *session,
    wl_session_test_completed_pin_t *out)
{
    if (!session || !out || !session->operation_admission) return EINVAL;
    wl_session_admission_t *admission = session->operation_admission;
    if (wl_session_admission_lock(admission)) return EIO;
    const wl_backend_controlled_completion_t *c = &admission->completed_owner;
    *out = (wl_session_test_completed_pin_t){
        .selected = c->selected,
        .financial_reentry = admission->financial_reentry,
        .active_operations = admission->active_operations,
        .ticket = c->ticket, .operation_identity = c->operation_identity,
        .completed_attempt_id = c->completed_attempt_id, .result = c->result
    };
    wl_session_checked_unlock(admission);
    return 0;
}
#endif

/* Called only by the backend's no-fail post-FINISH commit under
 * admission. No completion ticket, active operation or control escapes. */
void
wl_session_completed_allow_repeat(wl_session_t *session)
{
    wl_session_admission_t *a = session->operation_admission;
    if (!a || a->active_operations != 1 || !a->completed_owner.selected ||
        !wl_session_completed_postcall_pending(session))
        wl_session_gate_fatal();
    a->repeat_completed_step = true;
    a->snapshot_complete = session->backend->session_snapshot_repeat != NULL;
}

static void
wl_session_controlled_completion_end(wl_session_t *session,
    const wl_backend_controlled_completion_t *completion,
    wl_session_source_scope_t *ack_scope)
{
    wl_session_admission_t *admission = session->operation_admission;
    wl_controlled_step_state_t state = completion->state;
    if (!admission || !completion->selected || !completion->operation_identity
        || !completion->ticket || !session->backend
        || !session->backend->session_controlled_completion_commit)
        wl_session_gate_fatal();
#ifdef WL_SESSION_TEST_HOOKS
    if (completion->domain == WL_BACKEND_CONTROLLED_COMPLETION_POST_FINISH_TX
        && wl_session_test_completed_event)
        wl_session_test_completed_event(WL_SESSION_TEST_COMPLETED_BEFORE_COMMIT,
            session, completion, WL_BACKEND_COMPLETED_SOURCE_UNKNOWN, 0);
#endif
    if (ack_scope && ack_scope->observation_open)
        (void)wl_session_source_unpaid_progress(ack_scope);
    if (wl_session_admission_lock(admission) != 0)
        wl_session_gate_fatal();
    if (admission->body_ack.stopped) wl_session_source_ack_complete(admission);
    if (wl_session_completed_guard) wl_session_completed_guard_tick(session);
    if (admission->active_operations != 1)
        wl_session_gate_fatal();
    if (ack_scope && ack_scope->observation_open)
        (void)wl_session_source_unpaid_progress(ack_scope);
    bool completed_tx = completion->domain ==
        WL_BACKEND_CONTROLLED_COMPLETION_POST_FINISH_TX;
    if (completed_tx) {
        bool equal = ack_scope ?
            wl_session_completed_owner_equal_delivered(session,
                &admission->completed_owner, completion) :
            wl_session_completed_owner_equal(&admission->completed_owner,
                completion);
        if (!equal) wl_session_gate_fatal();
    } else if (completion->domain != WL_BACKEND_CONTROLLED_COMPLETION_RESET
        || completion->completed_attempt_id
        || admission->completed_owner.selected) wl_session_gate_fatal();
    if (ack_scope && ack_scope->observation_open)
        (void)wl_session_source_unpaid_progress(ack_scope);
    if (wl_session_completed_guard) wl_session_completed_guard_tick(session);
    session->backend->session_controlled_completion_commit(session, completion);
    if (ack_scope && ack_scope->observation_open)
        (void)wl_session_source_unpaid_progress(ack_scope);
    if (completed_tx) {
        admission->completed_owner.selected = false;
        admission->completed_owner.ticket = 0;
        admission->completed_owner.operation_identity = 0;
        admission->completed_owner.completed_attempt_id = 0;
        admission->completed_owner.domain =
            WL_BACKEND_CONTROLLED_COMPLETION_RESET;
    }
    if (ack_scope) {
        (void)wl_session_source_observation_end(ack_scope);
        if (ack_scope->observation_open) wl_session_gate_fatal();
    }
    /* The last interruptible observation preceded ACK. Retire its
     * generation under admission, preserving even a late stop in
     * the BANK report without replaying committed work. */
    if (wl_session_completed_guard &&
        wl_session_completed_postcall == session) {
        wl_evaluation_control_source_context_t *guard =
            wl_session_completed_guard;
        wl_session_completed_guard = NULL;
        (void)wl_evaluation_control_source_observation_continue(guard, true,
            NULL);
        if (guard->identity) wl_session_gate_fatal();
    }
    admission->active_operations--;
    admission->controlled_step_pending = false;
    if (state == WL_CONTROLLED_STEP_COMPLETE
        || state == WL_CONTROLLED_STEP_RETRYABLE
        || state == WL_CONTROLLED_STEP_INVALIDATED
        || state == WL_CONTROLLED_STEP_DIRTY
        || state == WL_CONTROLLED_STEP_SNAPSHOT_RETRYABLE)
        admission->controlled_step_complete = true;
    else if (state == WL_CONTROLLED_STEP_IDLE)
        admission->controlled_step_complete = false;
    if (admission->closing && admission->active_operations == 0)
        if (wl_cond_signal(&admission->idle) != 0)
            wl_session_gate_fatal();
    wl_session_checked_unlock(admission);
}
/* Two actual public-call domains: an owned observation was consumed, or no
 * observation was required. Neither stands in for the old finisher receipt. */
static int
wl_session_completed_owner_source_return(wl_session_t *session,
    wl_session_source_scope_t *scope,
    const wl_backend_controlled_completion_t *completion,
    bool had_observation, bool was_ready, int backend_result)
{
    bool ack_scope = scope->observation_state == WL_SESSION_READY_COMPLETED_ACK;
    bool delivered = scope->observation_state == WL_SESSION_READY_DELIVERED
        || ack_scope;
    if (ack_scope) {
        if (scope->observation_open)
            (void)wl_session_source_unpaid_progress(scope);
    } else if (delivered)
        (void)wl_session_source_ready_after_delivery(session,
            WL_EVALUATION_CONTROL_SOURCE_READY_COMPLETION_RETURN);
    wl_session_source_terminal_cut(session, scope->admission);
    if (!wl_session_completed_owner_shape(completion)
        || !session->backend->session_controlled_completed_source_end
        || !session->backend->session_controlled_completion_commit
        || !session->owns_operation_admission || !scope->admission)
        wl_session_gate_fatal();
    if (ack_scope) {
        if (scope->observation_open)
            (void)wl_session_source_unpaid_progress(scope);
    } else if (delivered)
        (void)wl_session_source_ready_after_delivery(session,
            WL_EVALUATION_CONTROL_SOURCE_READY_COMPLETION_BACKEND_PROOF);
    if (scope->observation_open) wl_evaluation_control_source_linked_progress(
            &scope->bank_context);
    if (scope->session != session
        || scope->admission != session->operation_admission
        || scope->lane != WL_EVALUATION_CONTROL_SOURCE_OPERATION
        || !scope->metadata_step
        || scope->metadata_mode != WL_SESSION_SOURCE_METADATA_NONE
        || had_observation != (session->source_c1_admission ||
        (scope->private_step &&
        (scope->post_finish || scope->observation_open) && !delivered &&
        scope->observation_state == WL_SESSION_READY_REFUSAL_NONE))
        || (delivered && (had_observation || (!ack_scope && was_ready)
        || backend_result != EAGAIN || wl_session_source_scope != scope))
        || (!was_ready && (!backend_result
        || completion->state != WL_CONTROLLED_STEP_PENDING))
        || (was_ready && (!wl_session_controlled_state_valid(completion->state)
        || completion->state == WL_CONTROLLED_STEP_PENDING
        || completion->state == WL_CONTROLLED_STEP_NATIVE_ERROR_CLEANUP_PENDING
        || completion->state == WL_CONTROLLED_STEP_SNAPSHOT_RETRYABLE)))
        wl_session_gate_fatal();
    if (ack_scope) {
        if (scope->observation_open)
            (void)wl_session_source_unpaid_progress(scope);
    } else if (delivered)
        (void)wl_session_source_ready_after_delivery(session,
            WL_EVALUATION_CONTROL_SOURCE_READY_COMPLETION_SCOPE_PROOF);
    wl_session_source_terminal_cut(session, scope->admission);
    bool semantic_return = was_ready && completion->invocation_accepted
        && backend_result == completion->result;
    bool progress_return = !was_ready && completion->invocation_accepted
        && backend_result == EAGAIN;
    if (!backend_result && !semantic_return) wl_session_gate_fatal();
    const wl_session_t *previous_postcall = wl_session_completed_postcall;
    wl_evaluation_control_source_context_t *previous_guard =
        wl_session_completed_guard;
    wl_session_completed_guard = NULL;
    wl_session_completed_postcall = session;
#ifdef WL_SESSION_TEST_HOOKS
    if (wl_session_test_completed_event)
        wl_session_test_completed_event(
            WL_SESSION_TEST_COMPLETED_BEFORE_SOURCE_END, session, completion,
            had_observation ? WL_BACKEND_COMPLETED_SOURCE_OBSERVATION :
            WL_BACKEND_COMPLETED_SOURCE_NOT_REQUIRED, 0);
#endif
    int financial = 0;
    wl_backend_completed_source_kind_t source_kind;
    if (had_observation) {
        if (wl_session_source_scope != scope) wl_session_gate_fatal();
        wl_session_source_step_checkpoint_result_t source =
            session->source_c1_admission ?
            wl_session_source_step_checkpoint(session) :
            (wl_session_source_step_checkpoint_result_t){true,
                                                         wl_session_source_observation_poll
                                                             (scope)};
        if (!source.selected) wl_session_gate_fatal();
        if (session->source_c1_admission)
            wl_session_source_terminal_cut(session, scope->admission);
        int ended = wl_session_source_observation_end(scope);
        if (scope->observation_open || scope->bank_context.identity)
            wl_session_gate_fatal();
        financial = source.financial_result ? source.financial_result : ended;
        source_kind = WL_BACKEND_COMPLETED_SOURCE_OBSERVATION;
    } else {
        /* The delivered receipt's own observation remains independent of
         * the completion endpoint's Source kind. */
        if (!delivered) {
            if (scope->observation_open
                || wl_session_source_scope != scope->previous)
                wl_session_gate_fatal();
            wl_session_source_scope = scope;
        }
        source_kind = WL_BACKEND_COMPLETED_SOURCE_NOT_REQUIRED;
    }
    wl_evaluation_control_source_context_t guard;
    int failure = 0;
    wl_session_completed_source_event_t event = {
        .failure = &failure,
        .guard = &guard,
        .identity = &event, .scope = scope, .completion = completion,
        .kind = source_kind, .result = financial
    };
    const wl_session_completed_source_event_t *previous =
        wl_session_completed_source_event;
    wl_session_completed_source_event = &event;
#ifdef WL_SESSION_TEST_HOOKS
    if (wl_session_test_completed_event)
        wl_session_test_completed_event(
            WL_SESSION_TEST_COMPLETED_ENDPOINT_ACTIVE,
            session, completion, source_kind, financial);
#endif
    if (ack_scope) {
        if (scope->observation_open)
            (void)wl_session_source_unpaid_progress(scope);
    } else if (delivered)
        (void)wl_session_source_ready_after_delivery(session,
            WL_EVALUATION_CONTROL_SOURCE_READY_COMPLETION_ENDPOINT);
    wl_session_source_terminal_cut(session, scope->admission);
    session->backend->session_controlled_completed_source_end(session,
        completion, source_kind, financial);
    wl_session_completed_source_event = previous;
#ifdef WL_SESSION_TEST_HOOKS
    if (wl_session_test_completed_event)
        wl_session_test_completed_event(
            WL_SESSION_TEST_COMPLETED_ENDPOINT_REVOKED, session, completion,
            source_kind, financial);
#endif
    if (ack_scope) {
        if (scope->observation_open)
            (void)wl_session_source_unpaid_progress(scope);
    } else if (delivered)
        (void)wl_session_source_ready_after_delivery(session,
            WL_EVALUATION_CONTROL_SOURCE_READY_COMPLETION_RECAPTURE);
    wl_session_source_terminal_cut(session, scope->admission);
    wl_backend_controlled_completion_t after = {0};
    int observed_after = session->backend->session_controlled_step_observe(
        session, WL_BACKEND_CONTROLLED_COMPLETION_STEP, true, &after);
    if (ack_scope) {
        if (scope->observation_open)
            (void)wl_session_source_unpaid_progress(scope);
    } else if (delivered)
        (void)wl_session_source_ready_after_delivery(session,
            WL_EVALUATION_CONTROL_SOURCE_READY_COMPLETION_COMPARE);
    wl_session_source_terminal_cut(session, scope->admission);
    const bool same = delivered ?
        wl_session_completed_owner_equal_delivered(session, completion,
            &after) :
        wl_session_completed_owner_equal(completion, &after);
    if (!same
        || after.invocation_accepted != completion->invocation_accepted
        || (observed_after !=
        WL_BACKEND_CONTROLLED_OBSERVATION_COMPLETED_OWNER_PENDING
        && observed_after !=
        WL_BACKEND_CONTROLLED_OBSERVATION_COMPLETION_READY))
        wl_session_gate_fatal();
    if ((observed_after ==
        WL_BACKEND_CONTROLLED_OBSERVATION_COMPLETED_OWNER_PENDING
        && after.state != WL_CONTROLLED_STEP_PENDING)
        || (observed_after ==
        WL_BACKEND_CONTROLLED_OBSERVATION_COMPLETION_READY
        && (!wl_session_controlled_state_valid(after.state)
        || after.state == WL_CONTROLLED_STEP_PENDING
        || after.state == WL_CONTROLLED_STEP_NATIVE_ERROR_CLEANUP_PENDING
        || after.state == WL_CONTROLLED_STEP_SNAPSHOT_RETRYABLE)))
        wl_session_gate_fatal();
    if (wl_session_completed_guard == &guard) {
        wl_session_completed_guard_tick(session);
        if (observed_after ==
            WL_BACKEND_CONTROLLED_OBSERVATION_COMPLETION_READY) {
            /* A failed precommit check leaves the same owner pinned. */
            failure = wl_evaluation_control_source_observation_continue(&guard,
                    false, NULL);
            if (failure) {
                if (guard.identity) wl_session_gate_fatal();
                wl_session_completed_guard = NULL;
            }
        }
    }
    if (!delivered) wl_session_source_scope = scope->previous;
    if (delivered && !ack_scope && observed_after !=
        WL_BACKEND_CONTROLLED_OBSERVATION_COMPLETED_OWNER_PENDING)
        wl_session_gate_fatal();
    if (!financial && !failure && observed_after ==
        WL_BACKEND_CONTROLLED_OBSERVATION_COMPLETION_READY
        && (semantic_return || progress_return)) {
        if (ack_scope && scope->observation_open)
            (void)wl_session_source_unpaid_progress(scope);
        wl_session_controlled_completion_end(session, &after,
            ack_scope ? scope : NULL);
        if (ack_scope) wl_session_source_scope = scope->previous;
        wl_session_completed_guard = previous_guard;
        wl_session_completed_postcall = previous_postcall;
        return after.result;
    }
    /* Refused Source or foreign Native execution cannot consume HANDOFF. */
    wl_session_source_terminal_cut(session, scope->admission);
    after.state = WL_CONTROLLED_STEP_PENDING;
    wl_session_completed_owner_pending_end(session, &after,
        delivered ? scope : NULL);
    if (delivered) wl_session_source_scope = scope->previous;
    wl_session_completed_guard = previous_guard;
    wl_session_completed_postcall = previous_postcall;
    return semantic_return ? EAGAIN : backend_result;
}

static void
wl_session_operation_end(wl_session_t *session)
{
    wl_session_admission_t *admission = session->operation_admission;
    if (!admission)
        return;

    if (wl_session_admission_lock(admission) != 0)
        wl_session_gate_fatal();
    admission->repeat_completed_step = false;
    admission->snapshot_complete = false;
    admission->active_operations--;
    if (admission->closing && admission->active_operations == 0)
        if (wl_cond_signal(&admission->idle) != 0)
            wl_session_gate_fatal();
    wl_session_checked_unlock(admission);
}

static void
wl_session_admission_close_and_wait(wl_session_t *session,
    wl_session_admission_t *admission)
{
    if (wl_session_admission_lock(admission) != 0)
        wl_session_gate_fatal();
    if (!admission->closing
        || admission->close_phase != WL_SESSION_CLOSE_LEGACY_WAIT
        || admission->close_owner != &wl_session_thread_cookie)
        wl_session_gate_fatal();
    wl_session_checked_unlock(admission);
#ifdef WL_SESSION_TEST_HOOKS
    wl_session_testhook_admission_closed(session);
#endif
    if (wl_session_admission_lock(admission) != 0)
        wl_session_gate_fatal();
    while (admission->active_operations != 0)
        if (wl_cond_wait(&admission->idle, &admission->mutex) != 0)
            wl_session_gate_fatal();
    if (admission->source_ticket.kind) wl_session_gate_fatal();
    admission->close_phase = WL_SESSION_CLOSE_PREPARING;
    wl_session_checked_unlock(admission);
}

static bool
wl_session_exclusive_owner(const wl_session_exclusive_attempt_t *attempt)
{
    return attempt && attempt->self == attempt
           && attempt->owner_cookie == &wl_session_thread_cookie;
}

int
wl_session_exclusive_attempt_acquire(wl_session_t *session,
    wl_session_exclusive_attempt_t *attempt)
{
    wl_session_admission_t *admission;
    if (!session || !attempt || attempt->self || attempt->session
        || attempt->held || attempt->entered || attempt->exit_pending
        || !session->owns_operation_admission)
        return EINVAL;
    admission = session->operation_admission;
    if (!admission) return EINVAL;
    if (wl_session_admission_lock(admission) != 0)
        return EIO;
    if (admission->source_ticket.kind || admission->closing ||
        admission->active_operations != 0
        || admission->controlled_step_pending
        || admission->controlled_step_complete ||
        admission->exclusive_attempt) {
        wl_session_checked_unlock(admission);
        return EBUSY;
    }
    attempt->self = attempt;
    attempt->session = session;
    attempt->owner_cookie = &wl_session_thread_cookie;
    attempt->held = true;
    admission->exclusive_attempt = attempt;
    wl_session_checked_unlock(admission);
    return 0;
}

int
wl_session_exclusive_attempt_enter(wl_session_exclusive_attempt_t *attempt)
{
    wl_session_admission_t *admission;
    if (!wl_session_exclusive_owner(attempt) || !attempt->held
        || attempt->entered || attempt->exit_pending
        || !attempt->session->operation_admission)
        return EINVAL;
    admission = attempt->session->operation_admission;
    if (wl_session_admission_lock(admission) != 0)
        return EIO;
    if (admission->closing || admission->exclusive_attempt != attempt
        || admission->active_operations != 0) {
        wl_session_checked_unlock(admission);
        return EBUSY;
    }
    admission->active_operations = 1;
    attempt->entered = true;
    wl_session_checked_unlock(admission);
    return 0;
}

int
wl_session_exclusive_attempt_mark_exit_pending(
    wl_session_exclusive_attempt_t *attempt)
{
    if (!wl_session_exclusive_owner(attempt) || !attempt->held
        || !attempt->entered || attempt->exit_pending)
        return EINVAL;
    attempt->exit_pending = true;
    return 0;
}

int
wl_session_exclusive_attempt_leave(wl_session_exclusive_attempt_t *attempt)
{
    wl_session_admission_t *admission;
    if (!wl_session_exclusive_owner(attempt) || !attempt->held
        || !attempt->entered || !attempt->exit_pending
        || !attempt->session->operation_admission)
        return EINVAL;
    admission = attempt->session->operation_admission;
    if (wl_session_admission_lock(admission) != 0)
        return EIO;
    if (admission->exclusive_attempt != attempt
        || admission->active_operations != 1)
        wl_session_gate_fatal();
    admission->active_operations = 0;
    attempt->entered = false;
    attempt->exit_pending = false;
    if (admission->closing)
        wl_session_gate_fatal();
    wl_session_checked_unlock(admission);
    return 0;
}

int
wl_session_exclusive_attempt_release(wl_session_exclusive_attempt_t *attempt)
{
    wl_session_admission_t *admission;
    if (!wl_session_exclusive_owner(attempt) || !attempt->held
        || attempt->entered || attempt->exit_pending
        || !attempt->session->operation_admission)
        return EINVAL;
    admission = attempt->session->operation_admission;
    if (wl_session_admission_lock(admission) != 0)
        return EIO;
    if (admission->exclusive_attempt != attempt
        || admission->active_operations != 0)
        wl_session_gate_fatal();
    admission->exclusive_attempt = NULL;
    attempt->held = false;
    attempt->session = NULL;
    attempt->owner_cookie = NULL;
    attempt->self = NULL;
    wl_session_checked_unlock(admission);
    return 0;
}

void
wl_session_options_init(wl_session_options_t *options)
{
    if (!options)
        return;
    options->size = (uint32_t)sizeof(*options);
    options->version = WL_SESSION_OPTIONS_VERSION;
    options->windows_job_handle = NULL;
    options->memory_governor = NULL;
    options->evaluation_control = NULL;
    options->spill_directory = NULL;
    options->spill_quota_bytes = 0;
    options->spill_max_row_bytes = 0;
    options->spill_join_batch_bytes = 0;
    options->spill_join_index_bytes = 0;
}

#ifdef WL_SESSION_TEST_HOOKS
/* Only compiled into direct-source test executables (never libwirelog):
 * a per-thread default substituted when a creator passes no options, so
 * facade paths without an options parameter can run under an injected
 * governor. */
#if defined(_MSC_VER)
#define WL_SESSION_THREAD_LOCAL __declspec(thread)
#else
#define WL_SESSION_THREAD_LOCAL _Thread_local
#endif
static WL_SESSION_THREAD_LOCAL const wl_session_options_t *testhook_options;
static wl_session_testhook_fn testhook_admission_closed;
static wl_session_testhook_fn testhook_before_workqueue_drain;
static wl_session_testhook_fn testhook_after_worker_lease_release;
#undef WL_SESSION_THREAD_LOCAL

void
wl_session_testhook_set_default_options(const wl_session_options_t *options)
{
    testhook_options = options;
}

const wl_session_options_t *
wl_session_testhook_default_options(void)
{
    return testhook_options;
}

void
wl_session_testhook_set_admission_closed(wl_session_testhook_fn fn)
{
    testhook_admission_closed = fn;
}

void
wl_session_testhook_admission_closed(wl_session_t *session)
{
    if (testhook_admission_closed)
        testhook_admission_closed(session);
}

void
wl_session_testhook_set_before_workqueue_drain(wl_session_testhook_fn fn)
{
    testhook_before_workqueue_drain = fn;
}

void
wl_session_testhook_before_workqueue_drain(wl_session_t *session)
{
    if (testhook_before_workqueue_drain)
        testhook_before_workqueue_drain(session);
}

void
wl_session_testhook_set_after_worker_lease_release(wl_session_testhook_fn fn)
{
    testhook_after_worker_lease_release = fn;
}

void
wl_session_testhook_after_worker_lease_release(wl_session_t *session)
{
    if (testhook_after_worker_lease_release)
        testhook_after_worker_lease_release(session);
}
#endif

static int
wl_session_options_normalize(const wl_session_options_t *options,
    wl_session_options_t *normalized)
{
    /* Frozen prefixes: never access old storage through a current lvalue. */
    typedef struct {
        uint32_t size;
        uint32_t version;
        void *windows_job_handle;
        wl_columnar_memory_governor_ref_t *memory_governor;
    } wl_session_options_v2_t;
    typedef struct {
        uint32_t size;
        uint32_t version;
        void *windows_job_handle;
        wl_columnar_memory_governor_ref_t *memory_governor;
        wl_evaluation_control_t *evaluation_control;
    } wl_session_options_v3_t;
    typedef struct {
        uint32_t size, version;
        void *windows_job_handle;
        wl_columnar_memory_governor_ref_t *memory_governor;
        wl_evaluation_control_t *evaluation_control;
        const char *spill_directory;
        uint64_t spill_quota_bytes, spill_max_row_bytes;
    } wl_session_options_v4_t;
    uint32_t size;
    uint32_t version;
    if (!options) {
        wl_session_options_init(normalized);
        return 1;
    }
    memcpy(&size, options, sizeof(size));
    if (size < sizeof(size) + sizeof(version))
        return 0;
    memcpy(&version, (const char *)options + sizeof(size), sizeof(version));
    /* The complete current layout overwrites every default. Only
     * legacy prefixes need a default suffix before their fields land. */
    if (version == WL_SESSION_OPTIONS_VERSION && size >= sizeof(*normalized)) {
        memcpy(normalized, options, sizeof(*normalized));
        normalized->size = (uint32_t)sizeof(*normalized);
        return 1;
    }
    wl_session_options_init(normalized);
    if (version == 2 && size >= sizeof(wl_session_options_v2_t)) {
        wl_session_options_v2_t legacy;
        memcpy(&legacy, options, sizeof(legacy));
        normalized->windows_job_handle = legacy.windows_job_handle;
        normalized->memory_governor = legacy.memory_governor;
        return 1;
    }
    if (version == 3 && size >= sizeof(wl_session_options_v3_t)) {
        wl_session_options_v3_t legacy;
        memcpy(&legacy, options, sizeof(legacy));
        normalized->windows_job_handle = legacy.windows_job_handle;
        normalized->memory_governor = legacy.memory_governor;
        normalized->evaluation_control = legacy.evaluation_control;
        return 1;
    }
    if (version == 4 && size >= sizeof(wl_session_options_v4_t)) {
        wl_session_options_v4_t legacy;
        memcpy(&legacy, options, sizeof(legacy));
        normalized->windows_job_handle = legacy.windows_job_handle;
        normalized->memory_governor = legacy.memory_governor;
        normalized->evaluation_control = legacy.evaluation_control;
        normalized->spill_directory = legacy.spill_directory;
        normalized->spill_quota_bytes = legacy.spill_quota_bytes;
        normalized->spill_max_row_bytes = legacy.spill_max_row_bytes;
        return 1;
    }
    return 0;
}

int
wl_session_create(const wl_compute_backend_t *backend, const wl_plan_t *plan,
    uint32_t num_workers, wl_session_t **out)
{
    return wl_session_create_with_snapshot_options(backend, plan,
               num_workers, NULL, NULL, out);
}

int
wl_session_create_with_snapshot(const wl_compute_backend_t *backend,
    const wl_plan_t *plan, uint32_t num_workers,
    wirelog_extension_snapshot_t *snapshot, wl_session_t **out)
{
    return wl_session_create_with_snapshot_options(backend, plan,
               num_workers, snapshot, NULL, out);
}

int
wl_session_create_with_options(const wl_compute_backend_t *backend,
    const wl_plan_t *plan, uint32_t num_workers,
    const wl_session_options_t *options, wl_session_t **out)
{
    return wl_session_create_with_snapshot_options(backend, plan,
               num_workers, NULL, options, out);
}

int
wl_session_create_with_snapshot_options(const wl_compute_backend_t *backend,
    const wl_plan_t *plan, uint32_t num_workers,
    wirelog_extension_snapshot_t *snapshot,
    const wl_session_options_t *options, wl_session_t **out)
{
    int rc;
    wl_session_admission_t *admission;
    wl_session_options_t normalized;
    wl_evaluation_control_t *control;
#ifdef WL_SESSION_TEST_HOOKS
    if (!options)
        options = testhook_options;
#endif
    if (!out)
        return -1;
    *out = NULL;
    if (!backend || !backend->session_create
        || !wl_session_options_normalize(options, &normalized))
        return -1;
    /* Spill JOIN caps are a pair and require a directory. Controlled
     * cold reads still use only the metered cold scan (#2301). */
    if (normalized.spill_directory) {
        if (!normalized.spill_directory[0] || !normalized.spill_quota_bytes
            || normalized.spill_max_row_bytes < 32
            || ((normalized.spill_join_batch_bytes != 0)
            != (normalized.spill_join_index_bytes != 0)))
            return EINVAL;
    } else if (normalized.spill_quota_bytes || normalized.spill_max_row_bytes
        || normalized.spill_join_batch_bytes ||
        normalized.spill_join_index_bytes)
        return EINVAL;
    control = normalized.evaluation_control;
    if ((control || normalized.spill_directory)
        && !backend->session_create_with_options)
        return ENOTSUP;

    if (backend->session_k3_failure_metadata &&
        !backend->session_destroy) return EINVAL;
    if ((backend->session_controlled_step_observe != NULL)
        != (backend->session_controlled_completion_commit != NULL))
        return EINVAL;
    if (backend->session_controlled_metadata_bind_continue) {
        if (!backend->session_controlled_financial_offer) return EINVAL;
    } else if (backend->session_controlled_financial_head_complete)
        return EINVAL;

    admission = wl_session_admission_create();
    if (!admission)
        return ENOMEM;
    if (control) {
        rc = wl_evaluation_control_attach(control, admission);
        if (rc != 0) {
            wl_session_admission_destroy(admission);
            return rc;
        }
        if (backend->session_k3_failure_metadata &&
            backend->session_destroy_prepare){
            rc = wl_session_lifecycle_arm(&admission->lifecycle);
            if (rc) {
                if (wl_evaluation_control_detach(control,
                    admission)) wl_session_gate_fatal();
                wl_session_admission_destroy(admission);
                return rc;
            }
        }
    }
    const wl_session_lifecycle_t *prior =
        wl_evaluation_control_lifecycle_exchange(admission->lifecycle.control ?
            &admission->lifecycle : NULL);
    if (control) {
        /* Financial BANK birth precedes backend construction, publication
        * and the first evaluation BEGIN. No engine/native debt exists. */
        admission->body_ack.owner = &admission->k3_failure_source;
        rc = wl_evaluation_control_source_bank_create_parked(
            &admission->source_bank, &admission->body_context,
            &admission->body_ack);
        if (rc) {
            (void)wl_evaluation_control_lifecycle_exchange(prior);
            if (wl_evaluation_control_detach(control, admission))
                wl_session_gate_fatal();
            wl_session_admission_destroy(admission);
            return rc;
        }
    }

    wl_evaluation_control_lifecycle_progress();
    if (options && backend->session_create_with_options)
        rc = backend->session_create_with_options(plan, num_workers,
                &normalized, out);
    else
        rc = backend->session_create(plan, num_workers, out);
    wl_evaluation_control_lifecycle_progress();
    if (rc == 0 && *out) {
        /* Ensure the backend pointer is correctly bound */
        (*out)->backend = backend;
        if (control && backend->session_k3_failure_metadata &&
            ((*out)->source_k3_failure_candidate ||
            (*out)->source_ordinary_join_candidate ||
            (*out)->source_reduce_candidate)) {
            wl_session_reserve_t slots[5];
            wl_session_reserves(admission, slots);
            unsigned count = ((*out)->source_ordinary_join_candidate ||
                (*out)->source_reduce_candidate) ? 5 : 4;
            unsigned first = ((*out)->source_k3_failure_candidate ||
                (*out)->source_ordinary_join_candidate) ? 0 : 4;
            for (unsigned i = first; i < count && !rc; ++i) {
                if (admission->lifecycle.control)
                    wl_evaluation_control_held_progress(
                        admission->lifecycle.control, admission->lifecycle.id);
#ifdef WL_SESSION_TEST_HOOKS
                if (i == 1 && wl_session_test_fail_second_reserve) {
                    wl_session_test_fail_second_reserve = false;
                    rc = ENOMEM;
                    break;
                }
#endif
                if (slots[i].limit != 240) {
                    rc = wl_evaluation_control_k3_reserve_create(slots[i].limit,
                            slots[i].home, slots[i].slot);
                    continue;
                }
                wl_evaluation_control_t *reserve = NULL;
                rc = wl_evaluation_control_create(slots[i].limit, &reserve);
                if (rc) break;
                rc = wl_evaluation_control_attach(reserve,
                        (const void *)slots[i].home);
                if (rc) wl_evaluation_control_release(reserve);
                else *slots[i].slot = reserve;
            }
            if (rc) {
                /* The fresh backend has no public operations or Core ownership. */
                backend->session_destroy(*out);
                (void)wl_evaluation_control_lifecycle_exchange(prior);
                if (wl_evaluation_control_detach(control, admission))
                    wl_session_gate_fatal();
                wl_session_admission_destroy(admission);
                *out = NULL;
                return rc;
            }
        }
        (void)wl_evaluation_control_lifecycle_exchange(prior);
        wl_session_lifecycle_finish(&admission->lifecycle, true);
        (*out)->input_sealed = false;
        (*out)->operation_admission = admission;
        (*out)->owns_operation_admission = true;
        (*out)->evaluation_control = control;
        (*out)->owns_evaluation_control = control != NULL;
        (*out)->source_financial_head = NULL;
        if (snapshot) {
            wirelog_extension_snapshot_retain(snapshot);
            (*out)->extension_snapshot = snapshot;
            (*out)->owns_extension_snapshot = true;
        }
    } else {
        (void)wl_evaluation_control_lifecycle_exchange(prior);
        if (control && wl_evaluation_control_detach(control, admission))
            wl_session_gate_fatal();
        wl_session_admission_destroy(admission);
        if (rc == 0)
            rc = -1;
    }
    return rc;
}

static void
wl_session_destroy_owned(wl_session_t *session,
    wl_session_admission_t *admission)
{
    const wl_compute_backend_t *backend;
    wirelog_extension_snapshot_t *snapshot;
    wl_evaluation_control_t *control;
    if (!session)
        return;
    if (admission)
        wl_session_admission_close_and_wait(session, admission);
    backend = session->backend;
    snapshot = session->owns_extension_snapshot
        ? session->extension_snapshot : NULL;
    control = session->owns_evaluation_control
        ? session->evaluation_control : NULL;
    if (backend && backend->session_destroy) {
        wl_session_source_scope_t scope;
        wl_session_source_scope_initialize(&scope, session, admission,
            WL_EVALUATION_CONTROL_SOURCE_CLOSE, false, NULL);
        if (control && admission) wl_session_source_scope = &scope;
        const wl_session_lifecycle_t *saved =
            wl_evaluation_control_lifecycle_exchange(NULL);
        backend->session_destroy(session);
        (void)wl_evaluation_control_lifecycle_exchange(saved);
        if (control && admission) wl_session_source_scope = scope.previous;
    }
    wirelog_extension_snapshot_release(snapshot);
    if (control)
        (void)wl_evaluation_control_detach(control, admission);
    wl_session_admission_destroy(admission);
}

/* All callers already own one close claim. Only the prepared route may
 * return a refusal; the NULL-prepare void compatibility callback is final. */
static int
wl_session_destroy_claimed(wl_session_t *session,
    wl_session_admission_t *admission, wl_session_t **session_slot)
{
    const wl_compute_backend_t *backend = session->backend;
    wirelog_extension_snapshot_t *snapshot = session->owns_extension_snapshot
        ? session->extension_snapshot : NULL;
    wl_evaluation_control_t *control = session->owns_evaluation_control
        ? session->evaluation_control : NULL;
    bool prepared = backend && backend->session_destroy_prepare;
    wl_session_source_scope_t scope;
    bool scoped = control && admission->source_bank;
    int rc = 0;
    bool guarded = false;
    wl_evaluation_control_source_context_t guard;
    if (scoped && prepared && session_slot &&
        session->source_ordinary_join_candidate) {
        int entered = wl_evaluation_control_source_observation_open(
            admission->source_bank, &guard);
        if (!entered)
            guarded = true;
        else rc = entered < 0 ? -entered : WL_EVALUATION_CONTROL_CANCELLED;
    }
    if (scoped) {
        wl_session_source_scope_initialize(&scope, session, admission,
            WL_EVALUATION_CONTROL_SOURCE_CLOSE, false, NULL);
        if (guarded) {
            scope.close_observation = &guard;
            wl_evaluation_control_source_linked_progress(&guard);
        }
        wl_session_source_scope = &scope;
    }
    const bool claimed = prepared && scoped;
    wl_session_checked_close_scope_t checked_scope;
    const wl_session_checked_close_scope_t *previous_checked = NULL;
    if (claimed) {
        previous_checked = wl_session_checked_close_scope;
        checked_scope.identity = &checked_scope;
        checked_scope.source = &scope;
        checked_scope.session = session;
        checked_scope.admission = admission;
        checked_scope.claim_cookie = &wl_session_thread_cookie;
        checked_scope.actor = wl_session_source_actor_current();
        checked_scope.checked = session_slot != NULL;
        wl_session_checked_close_scope = &checked_scope;
    }
    unsigned char commit_owner = 0;
    /* A retry after BANK retirement still owns the lifecycle slot.
     * Settle on transfer refusal or after irrevocable backend release. */
    bool armed = false;
    if (prepared) {
        if (!rc) {
            /* Preparation still owns its BANK, never a caller's guard. */
            const wl_session_lifecycle_t *saved =
                wl_evaluation_control_lifecycle_exchange(NULL);
            rc = backend->session_destroy_prepare(session);
            (void)wl_evaluation_control_lifecycle_exchange(saved);
        }
        /* A refusal may precede the normal grant-release boundary. */
        if (scoped && scope.close_observation) {
            int stopped = wl_session_source_close_guard_end(session);
            if (!rc) rc = stopped;
        }
        if (claimed) wl_session_checked_close_scope = previous_checked;
        if (scoped) wl_session_source_scope = scope.previous;
        if (!rc) rc = wl_session_admission_retire_sources(admission);
        if (!rc && admission->lifecycle.control) {
            rc = wl_session_lifecycle_arm(&admission->lifecycle);
            armed = !rc;
        }
        if (!rc && control) {
#ifdef WL_SESSION_TEST_HOOKS
            if (wl_session_test_before_destroy_seal)
                wl_session_test_before_destroy_seal(session);
#endif
            rc = wl_evaluation_control_transfer(control, admission,
                    &commit_owner);
#ifdef WL_SESSION_TEST_HOOKS
            if (!rc && wl_session_test_after_destroy_seal)
                wl_session_test_after_destroy_seal(session);
#endif
        }
        if (rc) {
            if (armed) wl_session_lifecycle_finish(&admission->lifecycle, true);
            if (wl_session_admission_lock(admission)) wl_session_gate_fatal();
            if (!admission->closing
                || admission->close_phase != WL_SESSION_CLOSE_PREPARING
                || admission->close_owner != &wl_session_thread_cookie)
                wl_session_gate_fatal();
            admission->close_phase = WL_SESSION_CLOSE_PARKED;
            admission->close_owner = NULL;
            wl_session_checked_unlock(admission);
            return rc == WL_EVALUATION_CONTROL_CANCELLED
                   || rc == WL_EVALUATION_CONTROL_WORK_LIMIT ? EAGAIN : rc;
        }
    }
    if (wl_session_admission_lock(admission)) wl_session_gate_fatal();
    if (admission->source_ticket.kind || !admission->closing ||
        admission->active_operations
        || admission->close_phase != WL_SESSION_CLOSE_PREPARING
        || admission->close_owner != &wl_session_thread_cookie)
        wl_session_gate_fatal();
    admission->close_phase = WL_SESSION_CLOSE_COMMITTED;
    admission->close_owner = NULL;
    wl_session_checked_unlock(admission);
    if (armed) wl_evaluation_control_held_progress(admission->lifecycle.control,
            admission->lifecycle.id);
    if (session_slot) *session_slot = NULL;
#ifdef WL_SESSION_TEST_HOOKS
    if (armed && wl_session_test_lifecycle_event)
        wl_session_test_lifecycle_event(3, admission->lifecycle.control, NULL);
#endif
    const wl_session_lifecycle_t *prior =
        wl_evaluation_control_lifecycle_exchange(armed ? &admission->lifecycle :
            NULL);
    if (backend && backend->session_destroy) backend->session_destroy(session);
    (void)wl_evaluation_control_lifecycle_exchange(prior);
    if (armed) wl_evaluation_control_held_progress(admission->lifecycle.control,
            admission->lifecycle.id);
    /* Session may already be freed. Only captured owners remain below. */
    if (!prepared) {
        if (scoped) wl_session_source_scope = scope.previous;
        if (wl_session_admission_retire_sources(admission))
            wl_session_gate_fatal();
        if (control && wl_evaluation_control_transfer(control, admission,
            &commit_owner)) wl_session_gate_fatal();
    }
    wirelog_extension_snapshot_release(snapshot);
    if (control && wl_evaluation_control_detach(control, &commit_owner))
        wl_session_gate_fatal();
    if (armed) wl_session_lifecycle_finish(&admission->lifecycle, true);
    wl_session_admission_free(admission);
    return 0;
}

int
wl_session_try_destroy(wl_session_t **session_slot)
{
    if (!session_slot) return EINVAL;
    wl_session_t *session = *session_slot;
    if (!session) return 0;
    if (!session->owns_operation_admission) return EINVAL;
    wl_session_admission_t *admission = session->operation_admission;
    if (!admission) return EINVAL;
    if (wl_session_admission_lock(admission)) return EIO;
    if (admission->source_ticket.kind) {
        if (admission->active_operations || admission->exclusive_attempt
            || admission->closing ||
            admission->close_phase != WL_SESSION_CLOSE_NONE) {
            wl_session_checked_unlock(admission); return EBUSY;
        }
        return wl_session_source_packet_step_locked(session, admission);
    }
    bool initial = admission->close_phase == WL_SESSION_CLOSE_NONE;
    bool resumed = admission->close_phase == WL_SESSION_CLOSE_PARKED;
    if ((!initial && !resumed) || (initial && admission->closing)
        || admission->active_operations || admission->exclusive_attempt
        || admission->controlled_step_pending
        || (session->evaluation_control &&
        wl_evaluation_control_active_attempt_id(
            session->evaluation_control))) {
        wl_session_checked_unlock(admission); return EBUSY;
    }
    admission->closing = true;
    admission->close_phase = WL_SESSION_CLOSE_PREPARING;
    admission->close_owner = &wl_session_thread_cookie;
    wl_session_checked_unlock(admission);
#ifdef WL_SESSION_TEST_HOOKS
    wl_session_testhook_admission_closed(session);
#endif
    return wl_session_destroy_claimed(session, admission, session_slot);
}

void
wl_session_destroy(wl_session_t *session)
{
    if (!session) return;
    wl_session_admission_t *admission = session->owns_operation_admission
        ? session->operation_admission : NULL;
    if (!admission) {
        wl_session_destroy_owned(session, NULL);
        return;
    }
    if (wl_session_admission_lock(admission)) wl_session_gate_fatal();
    if (admission->source_visit_active) {
        wl_session_checked_unlock(admission);
        fputs("wl_session_destroy: called from a source visit callback; "
            "destroy after the visit returns\n", stderr);
        wl_session_gate_fatal();
    }
    bool parked = admission->source_ticket.kind || admission->closing
        || admission->close_phase != WL_SESSION_CLOSE_NONE
        || admission->exclusive_attempt || admission->controlled_step_pending
        || (session->evaluation_control &&
        wl_evaluation_control_active_attempt_id(
            session->evaluation_control));
    if (parked) {
        wl_session_checked_unlock(admission);
        fputs("wl_session_destroy: live attempt; use "
            "wl_session_try_destroy after completion/ACK\n", stderr);
        wl_session_gate_fatal();
    }
    /* Check and claim are one lock interval. No old unclaimed legacy waiter
     * can inherit a failed checked request between these two operations. */
    admission->closing = true;
    admission->close_phase = WL_SESSION_CLOSE_LEGACY_WAIT;
    admission->close_owner = &wl_session_thread_cookie;
    wl_session_checked_unlock(admission);
    wl_session_admission_close_and_wait(session, admission);
    if (wl_session_destroy_claimed(session, admission, NULL))
        wl_session_gate_fatal();
}

int
wl_session_insert(wl_session_t *session, const char *relation,
    const int64_t *data, uint32_t num_rows, uint32_t num_cols)
{
    int rc;
    bool controlled_mutation = false;
    if (!session)
        return -1;
    rc = wl_session_operation_begin_mutation(session,
            WL_SESSION_MUTATION_INSERT, relation, num_rows, num_cols,
            &controlled_mutation);
    if (rc != 0)
        return rc;
    if (!session->backend || !session->backend->session_insert
        || session->input_load_failed)
        rc = -1;
    else {
        if (session->backend->session_budget_denial_clear)
            session->backend->session_budget_denial_clear(session);
        rc = session->backend->session_insert(session, relation, data,
                num_rows, num_cols);
    }
    if (controlled_mutation && rc == 0 && num_rows != 0
        && session->backend->session_controlled_mutation_committed)
        session->backend->session_controlled_mutation_committed(session, true,
            relation, num_rows, num_cols);
    wl_session_operation_end(session);
    return rc;
}

wl_columnar_memory_governor_t *
wl_session_memory_governor(wl_session_t *session)
{
    wl_columnar_memory_governor_t *governor = NULL;
    if (!session)
        return NULL;
    if (wl_session_operation_begin(session) != 0)
        return NULL;
    if (session->backend && session->backend->session_memory_governor)
        governor = session->backend->session_memory_governor(session);
    wl_session_operation_end(session);
    return governor;
}

int
wl_session_make_compound(wl_session_t *session, const char *functor,
    uint32_t arity, const wirelog_compound_arg_t *args,
    uint64_t *handle_out)
{
    int rc;
    bool controlled = false;
    if (!session)
        return EINVAL;
    rc = wl_session_operation_begin_mutation(session,
            WL_SESSION_MUTATION_COMPOUND, functor, 1, arity, &controlled);
    if (rc != 0)
        return rc;
    if (!session->backend || !session->backend->session_make_compound)
        rc = EINVAL;
    else
        rc = session->backend->session_make_compound(session, functor, arity,
                args, handle_out);
    if (controlled && rc == 0)
        session->backend->session_controlled_compound_committed(session,
            functor, arity);
    wl_session_operation_end(session);
    return rc;
}

int
wl_session_remove(wl_session_t *session, const char *relation,
    const int64_t *data, uint32_t num_rows, uint32_t num_cols)
{
    int rc;
    bool controlled_mutation = false;
    if (!session)
        return -1;
    rc = wl_session_operation_begin_mutation(session,
            WL_SESSION_MUTATION_REMOVE, relation, num_rows, num_cols,
            &controlled_mutation);
    if (rc != 0)
        return rc;
    if (!session->backend || !session->backend->session_remove)
        rc = -1;
    else {
        if (session->backend->session_budget_denial_clear)
            session->backend->session_budget_denial_clear(session);
        rc = session->backend->session_remove(session, relation, data,
                num_rows, num_cols);
    }
    if (controlled_mutation && rc == 0 && num_rows != 0
        && session->backend->session_controlled_mutation_committed)
        session->backend->session_controlled_mutation_committed(session, false,
            relation, num_rows, num_cols);
    wl_session_operation_end(session);
    return rc;
}

static int
wl_session_step_run(wl_session_t *session, wl_session_source_scope_t *scope,
    bool controlled)
{
    int rc;
    bool dispatched = false;
    if (!controlled) wl_session_source_scope_initialize(scope, session,
            session->operation_admission,
            WL_EVALUATION_CONTROL_SOURCE_OPERATION,
            true, NULL);
    if (controlled) {
        wl_session_source_scope = scope;
        wl_session_source_retirement_step_cut(scope);
        if (scope->body_return) {
            rc = wl_session_source_body_resume_checkpoint(scope);
            if (rc) return wl_session_source_unstarted_end(scope, rc);
        }else if (scope->observation_stop && scope->admission->body_ack.id)
            (void)wl_session_source_ack_poll(scope->admission);
        if (session->source_c1_admission) {
#ifdef WL_SESSION_TEST_HOOKS
            if (wl_session_test_before_source_observation)
                wl_session_test_before_source_observation(session, false);
#endif
            rc = wl_session_source_footer(session);
            if (rc) return wl_session_source_unstarted_end(scope, rc);
        }
    }
    int (*step)(wl_session_t *) = session->backend ?
        session->backend->session_step : NULL;
    if (!step || session->input_load_failed)
        rc = -1;
    else {
        dispatched = true;
        if (controlled && scope->observation_open) {
            if (scope->body_return) {
#ifdef WL_SESSION_TEST_HOOKS
                if (!scope->ordinary_return) WL_SESSION_BODY_RETURN_WITNESS(
                        scope, 7);
#endif
                rc = wl_session_source_body_resume_checkpoint(scope);
                if (rc) return wl_session_source_unstarted_end(scope, rc);
            }else if (scope->observation_recipe) {
                if (wl_session_source_ready_cut(scope,
                    WL_EVALUATION_CONTROL_SOURCE_READY_DISPATCH))
                    return wl_session_source_unstarted_end(scope, EAGAIN);
            } else if (scope->observation_state ==
                WL_SESSION_READY_ORIGINAL_ENTRY) {
                if (wl_session_source_unpaid_poll(scope, false,
                    WL_EVALUATION_CONTROL_SOURCE_UNPAID_ORIGINAL_DISPATCH))
                    return wl_session_source_unstarted_end(scope, EAGAIN);
            } else if (scope->observation_state ==
                WL_SESSION_READY_COMPLETED_ACK) {
                if (wl_session_source_unpaid_poll(scope, false,
                    WL_EVALUATION_CONTROL_SOURCE_UNPAID_ACK_DISPATCH))
                    return wl_session_source_unstarted_end(scope, EAGAIN);
            } else if (scope->observation_state ==
                WL_SESSION_READY_MAIN_REBEGIN) {
                if (wl_session_source_unpaid_poll(scope, false,
                    WL_EVALUATION_CONTROL_SOURCE_UNPAID_MAIN_DISPATCH))
                    return wl_session_source_unstarted_end(scope, EAGAIN);
            } else if (scope->observation_state ==
                WL_SESSION_READY_COMPLETED_REBEGIN) {
                if (wl_session_source_unpaid_poll(scope, false,
                    WL_EVALUATION_CONTROL_SOURCE_UNPAID_COMPLETED_DISPATCH))
                    return wl_session_source_unstarted_end(scope, EAGAIN);
            }
        } else if (controlled && scope->admission) {
            wl_session_source_status_observe(session, scope->admission);
        }
#ifdef WL_SESSION_TEST_HOOKS
        if (controlled && scope->admission &&
            scope->admission->body_ack.stopped &&
            !scope->admission->body_ack.id)
            wl_session_gate_fatal();
#endif
        rc = step(session);
        if (controlled && scope->private_step && scope->observation_open)
            wl_evaluation_control_source_linked_progress(&scope->bank_context);
        if (controlled) wl_session_source_ack_held(scope->admission);
        if (controlled && scope->admission)
            wl_session_source_status_observe(session, scope->admission);
    }
    if (controlled && rc) {
        if (scope->observation_state == WL_SESSION_READY_ACK_BEGIN_REFUSED)
            return wl_session_source_unstarted_end(scope, rc);
        if (rc == ECANCELED && scope->observation_state ==
            WL_SESSION_READY_REFUSAL_BEFORE_BACKEND_WORK)
            return wl_session_source_unstarted_end(scope, EAGAIN);
    }
    if (controlled &&
        scope->metadata_mode == WL_SESSION_SOURCE_METADATA_RECIPE) {
        if (!dispatched || (rc != EAGAIN
            && rc != WL_EVALUATION_CONTROL_WORK_LIMIT)) wl_session_gate_fatal();
        return wl_session_source_step_metadata_execute_recipe(scope,
                   rc);
    }
    if (controlled && scope->metadata_mode ==
        WL_SESSION_SOURCE_METADATA_REQUEST) {
        if (!dispatched || (rc != EAGAIN
            && rc != WL_EVALUATION_CONTROL_WORK_LIMIT)) wl_session_gate_fatal();
        return wl_session_source_step_metadata_execute(session, scope, rc);
    }
    if (controlled) wl_session_source_retirement_step_cut(scope);
    if (controlled) wl_session_source_ack_held(scope->admission);
    const bool ack_scope = controlled
        && scope->observation_state == WL_SESSION_READY_COMPLETED_ACK;
    const bool delivered = controlled &&
        (scope->observation_state == WL_SESSION_READY_DELIVERED || ack_scope);
    const bool live_main = delivered && !ack_scope &&
        scope->delivered_live_main;
    const bool live_resume = controlled && rc == EAGAIN
        && scope->observation_state == WL_SESSION_READY_MAIN_REBEGIN
        && scope->main_result_consumed;
    bool body_capture = controlled && scope->body_return &&
        scope->observation_open &&
        scope->observation_state == WL_SESSION_READY_REFUSAL_NONE &&
        scope->metadata_mode == WL_SESSION_SOURCE_METADATA_NONE;
    if (controlled && !session->source_c1_admission && scope->private_step &&
        (!scope->pending_before_dispatch || scope->post_finish ||
        (scope->admission && scope->admission->completed_owner.selected)) &&
        (scope->post_finish || scope->observation_open) &&
        scope->observation_state == WL_SESSION_READY_REFUSAL_NONE) {
        if (scope->observation_open)
            wl_evaluation_control_source_linked_progress(&scope->bank_context);
        body_capture = true;
    }
    if (controlled && !session->source_c1_admission && !body_capture &&
        scope->observation_open) {
        if (ack_scope)
            (void)wl_session_source_unpaid_progress(scope);
        else if (delivered)
            (void)wl_session_source_ready_cut(scope,
                WL_EVALUATION_CONTROL_SOURCE_READY_BACKEND_RETURN);
        else if (live_resume)
            wl_session_source_ready_live_main_progress(session,
                WL_EVALUATION_CONTROL_SOURCE_READY_BACKEND_RETURN);
        else {
            (void)wl_session_source_observation_end(scope);
            if (scope->observation_open) wl_session_gate_fatal();
        }
    } else if (controlled && scope->admission) {
        wl_session_source_status_transport(session, scope->admission,
            WL_SESSION_SOURCE_STATUS_AFTER_MODE);
    }
    /* The backend must keep the existing ready receipt instead of
     * interpreting this refusal as a request to defer fresh metadata. */
    if (controlled && rc == ECANCELED && scope->observation_stop
        && scope->observation_recipe
        && scope->observation_state == WL_SESSION_READY_REFUSAL_TAKE)
        rc = EAGAIN;
    if (controlled && !dispatched && scope->admission
        && session->source_c1_admission)
        return wl_session_source_unstarted_end(scope, rc);
    if (controlled) wl_session_source_retirement_step_cut(scope);
    if (controlled) wl_session_source_ack_held(scope->admission);
    bool capture_scoped = controlled &&
        (session->source_c1_admission || body_capture)
        && scope->admission && session->owns_operation_admission;
    bool status_capture = controlled && !capture_scoped && !delivered
        && !live_resume && rc == EAGAIN && scope->admission
        && scope->admission->source_status_attempt
        && wl_session_source_actor_current_equal(
        scope->admission->source_status_actor);
    if (controlled && !capture_scoped && !delivered && !live_resume) {
        if (status_capture)
            wl_session_source_status_transport(session, scope->admission,
                WL_SESSION_SOURCE_STATUS_BEFORE_CAPTURE);
        wl_session_source_scope = scope->previous;
    }
    if (controlled) {
        if (capture_scoped) {
            wl_session_source_step_checkpoint_result_t cut =
                wl_session_source_step_checkpoint(session);
            if (body_capture && scope->observation_open)
                wl_evaluation_control_source_linked_progress(
                    &scope->bank_context);
            if (body_capture && cut.selected && !cut.financial_result)
                WL_SESSION_BODY_RETURN_WITNESS(scope, 2);
        }
        wl_controlled_step_state_t state;
        if (session->backend
            && session->backend->session_controlled_step_observe) {
            wl_backend_controlled_completion_t completion = {0};
            if (ack_scope) {
                if (scope->observation_open)
                    (void)wl_session_source_unpaid_progress(scope);
            } else if (delivered)
                (void)wl_session_source_ready_after_delivery(session,
                    WL_EVALUATION_CONTROL_SOURCE_READY_COMPLETION_CAPTURE);
            else if (live_resume)
                wl_session_source_ready_live_main_progress(session,
                    WL_EVALUATION_CONTROL_SOURCE_READY_COMPLETION_CAPTURE);
            /* The stopped OPERATION has already relinquished its scope.
             * The parked ACK still owns this actor's terminal classification. */
            wl_session_admission_t *a = scope->admission;
            const wl_session_source_k3_borrow_t *previous =
                wl_session_source_k3_borrow;
            wl_session_source_k3_borrow_t ack;
            if (a && a->body_ack.id &&
                a->body_ack_actor == &wl_session_thread_cookie) {
                ack = (wl_session_source_k3_borrow_t){session,
                                                      a->k3_failure_source,
                                                      a->body_ack.id};
                wl_session_source_k3_borrow = &ack;
                wl_session_source_k3_progress(session);
            } else if (a && a->join_original_id &&
                a->join_original_actor == &wl_session_thread_cookie &&
                !previous) {
                ack = (wl_session_source_k3_borrow_t){session,
                                                      session->
                                                      evaluation_control,
                                                      a->join_original_id};
                wl_session_source_k3_borrow = &ack;
                wl_session_source_k3_progress(session);
            }
            wl_session_source_terminal_cut(session, a);
            int observed = status_capture ?
                wl_session_source_status_capture_backend(session,
                    scope->admission, dispatched, &completion) :
                session->backend->session_controlled_step_observe(
                session, WL_BACKEND_CONTROLLED_COMPLETION_STEP, dispatched,
                &completion);
            wl_session_source_terminal_cut(session, a);
            wl_session_source_k3_borrow = previous;
            wl_session_source_ack_held(a);
            if (ack_scope && scope->observation_open)
                (void)wl_session_source_unpaid_progress(scope);
            if (live_main || live_resume) {
                wl_session_source_step_observe_entry(session);
                if ((observed != WL_CONTROLLED_STEP_PENDING && observed !=
                    WL_CONTROLLED_STEP_NATIVE_ERROR_CLEANUP_PENDING)
                    || rc != EAGAIN
                    || !wl_evaluation_control_active_attempt_id(
                        session->evaluation_control)) wl_session_gate_fatal();
                return wl_session_source_ready_live_main_end(scope, rc,
                           live_resume);
            }
            if (delivered && !ack_scope && observed !=
                WL_BACKEND_CONTROLLED_OBSERVATION_COMPLETED_OWNER_PENDING)
                wl_session_gate_fatal();
            if (observed ==
                WL_BACKEND_CONTROLLED_OBSERVATION_COMPLETED_OWNER_PENDING) {
                if (!dispatched) wl_session_gate_fatal();
                return wl_session_completed_owner_source_return(session,
                           scope, &completion, capture_scoped, false, rc);
            }
            if (observed ==
                WL_BACKEND_CONTROLLED_OBSERVATION_COMPLETION_READY) {
                if (!dispatched || !completion.selected
                    || completion.kind != WL_BACKEND_CONTROLLED_COMPLETION_STEP
                    || !completion.operation_identity || !completion.ticket
                    || !wl_session_controlled_state_valid(completion.state))
                    wl_session_gate_fatal();
                int result = completion.result;
                if (completion.domain ==
                    WL_BACKEND_CONTROLLED_COMPLETION_POST_FINISH_TX)
                    return wl_session_completed_owner_source_return(session,
                               scope, &completion, capture_scoped, true, rc);
                if (capture_scoped) {
                    (void)wl_session_source_step_checkpoint(session);
                    (void)wl_session_source_observation_end(scope);
                    if (scope->observation_open) wl_session_gate_fatal();
                    wl_session_source_scope = scope->previous;
                }
                wl_session_controlled_completion_end(session, &completion,
                    NULL);
                return result;
            }
            if (!wl_session_controlled_state_valid(observed))
                wl_session_gate_fatal();
            state = (wl_controlled_step_state_t)observed;
        } else {
            if (delivered || live_resume) wl_session_gate_fatal();
            wl_session_admission_t *previous_status =
                wl_session_source_status_capture_admission;
            if (status_capture)
                wl_session_source_status_capture_admission = scope->admission;
            state = session->backend
                && session->backend->session_controlled_step_state
                ? session->backend->session_controlled_step_state(session)
                : WL_CONTROLLED_STEP_IDLE;
            if (status_capture)
                wl_session_source_status_capture_admission = previous_status;
        }
        /* Only an actual owned observation refusal with an authenticated
         * retained Root selects this continuation. A pre-BEGIN IDLE result
         * and completed/foreign semantic outcomes keep their real result. */
        bool observation_pending = scope->observation_stop
            && ((capture_scoped && rc == scope->observation_stop)
            || (scope->observation_recipe
            && scope->observation_state == WL_SESSION_READY_REFUSAL_TAKE
            && rc == EAGAIN))
            && state == WL_CONTROLLED_STEP_PENDING;
        if (observation_pending) rc = EAGAIN;
        wl_session_source_retirement_step_cut(scope);
        wl_session_source_ack_held(scope->admission);
        bool pending = observation_pending
            || state == WL_CONTROLLED_STEP_NATIVE_ERROR_CLEANUP_PENDING
            || (rc == EAGAIN
            && wl_evaluation_control_active_attempt_id(
                session->evaluation_control) != 0)
            || (rc == WL_EVALUATION_CONTROL_WORK_LIMIT
            && state == WL_CONTROLLED_STEP_PENDING);
        if (!rc && !pending && state == WL_CONTROLLED_STEP_COMPLETE &&
            (!capture_scoped || (body_capture && !scope->body_return)) &&
            session->source_ordinary_join_candidate &&
            !session->source_c1_admission &&
            scope->admission && session->backend->session_snapshot_repeat) {
            if (body_capture && scope->observation_open)
                wl_evaluation_control_source_linked_progress(
                    &scope->bank_context);
            scope->admission->snapshot_complete = true;
        }
        if (capture_scoped) {
            (void)wl_session_source_step_checkpoint(session);
            if (!body_capture && pending && session->source_c1_admission
                && session->source_ordinary_join_candidate
                && session->source_financial_head
                && session->source_financial_head->ordinary_bind_root
                && scope->observation_open)
                body_capture = true;
            if (!body_capture) {
                (void)wl_session_source_observation_end(scope);
                if (scope->observation_open) wl_session_gate_fatal();
                wl_session_source_scope = scope->previous;
            }
        }
        if (rc == EAGAIN && !pending)
            rc = EIO;
        if (status_capture)
            wl_session_source_status_transport(session, scope->admission,
                WL_SESSION_SOURCE_STATUS_BEFORE_RELEASE);
        if (body_capture && rc != EAGAIN) scope->body_ack = false;
        wl_session_source_ack_held(scope->admission);
        wl_session_operation_end_step(session, state, pending,
            body_capture ? scope : NULL, scope->retirement_lease);
    } else {
        wl_session_operation_end(session);
    }
    return rc;
}

/* A public call owns the storage. The runner may borrow it for synchronous
 * backend calls and must release that borrow before returning to its owner. */
static int
wl_session_step_scoped(wl_session_t *session,
    wl_evaluation_control_extrema_bank_t *lease)
{
    if (!session) return -1;
    wl_session_source_scope_t scope;
    int rc;
    bool controlled = session->evaluation_control != NULL;
    /* A non-columnar backend must opt in to the controlled STEP contract;
     * otherwise invoking its raw callback could run unbounded work. */
    if (controlled) {
        if (!session->backend ||
            !session->backend->session_controlled_step_state)
            return ENOTSUP;
        rc = wl_session_operation_begin_step(session, &scope, lease);
        if (rc) return rc;
        if (scope.metadata_mode == WL_SESSION_SOURCE_METADATA_QUIET) return 0;
        if (scope.metadata_mode == WL_SESSION_SOURCE_METADATA_ISSUED_BIND
            || scope.metadata_mode ==
            WL_SESSION_SOURCE_METADATA_RETAINED_ISSUED_BIND)
            return wl_session_source_step_metadata_execute_bind(&scope);
        if (scope.metadata_mode == WL_SESSION_SOURCE_METADATA_ISSUED
            || scope.metadata_mode ==
            WL_SESSION_SOURCE_METADATA_RETAINED_ISSUED)
            return wl_session_source_step_metadata_execute_issued(&scope);
    } else {
        rc = wl_session_operation_begin(session);
        if (rc) return rc;
    }
    int result = wl_session_step_run(session, &scope, controlled);
    if (wl_session_source_scope != scope.previous) wl_session_gate_fatal();
    return result;
}

int
wl_session_step(wl_session_t *session)
{
    wl_evaluation_control_extrema_bank_t lease = {.bank = NULL};
    int rc = wl_session_step_scoped(session, &lease);
    wl_evaluation_control_extrema_bank_end(&lease);
    return rc;
}

/* Callback replacement is legal at a quiescent completed boundary. Keep the
 * generic operation gate closed for retained attempts and other operations. */
static int
wl_session_operation_begin_callback(wl_session_t *session)
{
    wl_session_admission_t *admission = session->operation_admission;
    if (!admission) return 0;
    if (wl_session_admission_lock(admission) != 0) return EIO;
    int rc = EBUSY;
    if (!admission->source_ticket.kind && !admission->closing &&
        !admission->active_operations
        && !admission->controlled_step_pending &&
        !admission->exclusive_attempt) {
        wl_controlled_step_state_t state = session->backend
            && session->backend->session_controlled_step_state
            ? session->backend->session_controlled_step_state(session)
            : WL_CONTROLLED_STEP_IDLE;
        if ((!admission->controlled_step_complete
            && (!session->evaluation_control ||
            state == WL_CONTROLLED_STEP_IDLE))
            || state == WL_CONTROLLED_STEP_COMPLETE) {
            admission->active_operations++;
            rc = 0;
        }
    }
    wl_session_checked_unlock(admission);
    return rc;
}

int
wl_session_set_delta_cb(wl_session_t *session, wirelog_on_delta_fn callback,
    void *user_data)
{
    if (!session)
        return EINVAL;
    if (wl_session_delta_callback_is_current(session)) {
        if (session->backend && session->backend->session_set_delta_cb)
            session->backend->session_set_delta_cb(session, callback,
                user_data);
        return 0;
    }
    int rc = wl_session_operation_begin_callback(session);
    if (rc != 0)
        return rc;
    if (session->backend && session->backend->session_set_delta_cb)
        session->backend->session_set_delta_cb(session, callback, user_data);
    wl_session_operation_end(session);
    return 0;
}

bool
wl_session_snapshot_repeat_take(const wl_session_t *session)
{
    if (!session || wl_session_snapshot_repeat_owner != session) return false;
    wl_session_snapshot_repeat_owner = NULL;
    return true;
}

void
wl_session_source_snapshot_classified_complete(wl_session_t *session)
{
    wl_session_source_scope_t *scope = wl_session_source_scope;
    if (wl_session_source_snapshot_observation_scope(session, scope))
        scope->snapshot_classified_complete = true;
}

static int
wl_session_snapshot_run(wl_session_t *session, wirelog_on_tuple_fn callback,
    void *user_data, wl_session_source_scope_t *scope,
    wl_evaluation_control_extrema_bank_t *lease)
{
    int rc;
    bool controlled = session->evaluation_control != NULL;
    wl_session_snapshot_entry_t entry;
    rc = controlled ? wl_session_operation_begin_controlled_snapshot(session,
            callback ? &entry : NULL)
        : wl_session_operation_begin(session);
    if (!rc &&
        wl_session_snapshot_entry ==
        &entry) wl_session_snapshot_entry_tick(session);
    if (rc != 0)
        return rc;
    bool repeat = controlled && session->operation_admission->snapshot_complete;
    if (repeat) session->operation_admission->snapshot_complete = false;
    /* No Source loan exists on the ordinary read-only path. Nested
     * invocations retain the full scope save and restore protocol. */
    if (repeat && callback && !session->input_load_failed &&
        !wl_session_source_scope && session->backend->session_snapshot &&
        session->backend->session_snapshot_repeat &&
        !wl_session_snapshot_repeat_owner) {
        wl_session_snapshot_repeat_owner = session;
        bool taken = session->backend->session_snapshot_repeat(session,
                callback, user_data, &rc);
        wl_session_snapshot_repeat_owner = NULL;
        if (taken) {
            wl_session_operation_end_step(session, WL_CONTROLLED_STEP_COMPLETE,
                false, NULL, lease);
            return rc;
        }
    }
    /* Open the C1 preflight loan before building the scope body.
     * A fault callback still receives the complete scope before BEGIN. */
    bool c1 = controlled && session->source_c1_admission;
#ifdef WL_SESSION_TEST_HOOKS
    if (c1 && wl_session_test_before_source_observation) {
        wl_session_source_scope_initialize(scope, session,
            session->operation_admission,
            WL_EVALUATION_CONTROL_SOURCE_OPERATION, false, lease);
        scope->snapshot_classified_complete = false;
        wl_session_source_scope = scope;
        wl_session_test_before_source_observation(session, true);
        wl_session_source_scope = scope->previous;
    }
#endif
    bool early = c1 && callback && !wl_session_source_scope &&
        !wl_session_snapshot_entry && session->owns_operation_admission &&
        session->operation_admission->source_bank &&
        session->backend->session_snapshot_repeat &&
        !session->input_load_failed;
    if (early) {
        rc = wl_evaluation_control_source_operation_open_owned(
            session->operation_admission->source_bank, &entry.context);
        if (!rc) {
            entry.session = session;
            wl_session_snapshot_entry = &entry;
            wl_session_snapshot_entry_tick(session);
        }
    }
    wl_session_source_scope_initialize(scope, session,
        session->operation_admission,
        WL_EVALUATION_CONTROL_SOURCE_OPERATION, false,
        controlled ? lease : NULL);
    if (controlled) {
        scope->snapshot_classified_complete = false;
        wl_session_source_scope = scope;
        if (wl_session_snapshot_entry == &entry)
            wl_session_snapshot_entry_tick(session);
        if (c1 && !early) rc = wl_session_source_footer(session);
        if (rc) return wl_session_source_unstarted_end(scope, rc);
    }
    if (!session->backend || !session->backend->session_snapshot
        || session->input_load_failed)
        rc = -1;
    else if (controlled && !callback)
        rc = EINVAL;
    else
        rc = session->backend->session_snapshot(session, callback, user_data);
    if (wl_session_snapshot_entry == &entry) {
        int stop = wl_session_snapshot_entry_end(session);
        if (!rc) rc = stop;
    }
    if (controlled) wl_session_source_scope = scope->previous;
    if (controlled)
        wl_session_operation_end_step(session,
            !rc &&
            scope->snapshot_classified_complete ? WL_CONTROLLED_STEP_COMPLETE :
            session->backend && session->backend->session_controlled_step_state
                ? session->backend->session_controlled_step_state(session)
                : WL_CONTROLLED_STEP_IDLE, false, NULL,
            scope->retirement_lease);
    else
        wl_session_operation_end(session);
    return rc;
}

int
wl_session_snapshot(wl_session_t *session, wirelog_on_tuple_fn callback,
    void *user_data)
{
    if (!session) return -1;
    wl_session_source_scope_t *previous = wl_session_source_scope;
    wl_session_source_scope_t scope;
    wl_evaluation_control_extrema_bank_t lease = {.bank = NULL};
    int result = wl_session_snapshot_run(session, callback, user_data, &scope,
            &lease);
    wl_evaluation_control_extrema_bank_end(&lease);
    if (wl_session_source_scope != previous) wl_session_gate_fatal();
    return result;
}

bool
wl_session_budget_denied(wl_session_t *session)
{
    wl_session_admission_t *admission;
    bool denied;

    if (!session)
        return false;
    admission = session->operation_admission;
    if (admission) {
        if (wl_session_admission_lock(admission) != 0)
            return false;
        if (admission->source_ticket.kind || admission->closing ||
            admission->exclusive_attempt) {
            wl_session_checked_unlock(admission);
            return false;
        }
        /* A parked or completed controlled STEP is a quiescent boundary.
         * Read it under the admission lock without taking an operation, so
         * polling never makes the owner's resume or an admitted mutation see
         * EBUSY; a call that is running still reads false (#2351). */
        if (admission->controlled_step_pending
            || admission->controlled_step_complete) {
            denied = admission->active_operations == 0 && session->backend
                && session->backend->session_budget_denied
                && session->backend->session_budget_denied(session);
            wl_session_checked_unlock(admission);
            return denied;
        }
        admission->active_operations++;
        wl_session_checked_unlock(admission);
    }
    denied = session->backend && session->backend->session_budget_denied
        && session->backend->session_budget_denied(session);
    wl_session_operation_end(session);
    return denied;
}

wirelog_source_query_status_t
wl_session_inspection_begin(wl_session_t *session)
{
    wl_session_admission_t *admission;
    bool busy;

    if (!session)
        return WIRELOG_SOURCE_QUERY_INVALID_ARGUMENT;
    /* Controlled sessions are outside v1.  Refuse before the lock so the
     * control, its fuel and attempt identity stay exactly as they were. */
    if (session->evaluation_control)
        return WIRELOG_SOURCE_QUERY_UNSUPPORTED;
    if (wl_session_delta_callback_is_current(session))
        return WIRELOG_SOURCE_QUERY_BUSY;
    admission = session->operation_admission;
    if (!admission)
        return WIRELOG_SOURCE_QUERY_UNSUPPORTED;
    if (wl_session_admission_lock(admission) != 0)
        return WIRELOG_SOURCE_QUERY_INTERNAL_ERROR;
    /* Unlike wl_session_operation_begin(), a nested reservation is refused:
     * any active operation means a callback may be calling back in, or
     * another call is mid-flight. */
    busy = admission->source_ticket.kind || admission->closing ||
        admission->active_operations != 0
        || admission->controlled_step_pending
        || admission->controlled_step_complete
        || admission->exclusive_attempt;
    if (!busy)
        admission->active_operations++;
    wl_session_checked_unlock(admission);
    if (busy)
        return WIRELOG_SOURCE_QUERY_BUSY;
    if (session->input_sealed || session->input_load_failed) {
        wl_session_operation_end(session);
        return WIRELOG_SOURCE_QUERY_UNSUPPORTED;
    }
    return WIRELOG_SOURCE_QUERY_OK;
}

void
wl_session_inspection_end(wl_session_t *session)
{
    if (session)
        wl_session_operation_end(session);
}

/* Only the backend's visit loop sets the flag, inside an inspection
 * reservation, which refuses a nested reservation on the same session; so
 * enter never finds the flag set and leave always finds it set. */
void
wl_session_source_visit_enter(wl_session_t *session)
{
    wl_session_admission_t *admission = session->operation_admission;
    if (!admission || wl_session_admission_lock(admission) != 0)
        wl_session_gate_fatal();
    if (admission->source_visit_active || admission->active_operations == 0)
        wl_session_gate_fatal();
    admission->source_visit_active = true;
    wl_session_checked_unlock(admission);
}

void
wl_session_source_visit_leave(wl_session_t *session)
{
    wl_session_admission_t *admission = session->operation_admission;
    if (!admission || wl_session_admission_lock(admission) != 0)
        wl_session_gate_fatal();
    if (!admission->source_visit_active)
        wl_session_gate_fatal();
    admission->source_visit_active = false;
    wl_session_checked_unlock(admission);
}

bool
wl_session_source_visit_active(wl_session_t *session)
{
    wl_session_admission_t *admission = session
        ? session->operation_admission : NULL;
    bool active;
    if (!admission)
        return false;
    if (wl_session_admission_lock(admission) != 0)
        wl_session_gate_fatal();
    active = admission->source_visit_active;
    wl_session_checked_unlock(admission);
    return active;
}

wirelog_source_query_status_t
wl_session_source_query(wl_session_t *session, const wl_source_query_t *query,
    wl_source_query_result_t *result)
{
    if (!session || !query || !result)
        return WIRELOG_SOURCE_QUERY_INVALID_ARGUMENT;
    result->count = 0;
    result->exists = false;
    result->visited = 0;
    result->complete = false;
    if (!session->backend || !session->backend->session_source_query)
        return WIRELOG_SOURCE_QUERY_UNSUPPORTED;
    return session->backend->session_source_query(session, query, result);
}
