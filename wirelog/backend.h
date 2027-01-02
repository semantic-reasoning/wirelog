/*
 * backend.h - wirelog execution backend abstraction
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

#ifndef WIRELOG_BACKEND_H
#define WIRELOG_BACKEND_H

#ifdef __cplusplus
extern "C" {
#endif

#include "exec_plan.h"
#include "columnar/memory_governor.h"
#include "session_options.h"
#include "thread.h"
#include "wirelog/wirelog-types.h"

#include <stdint.h>
#include <stdbool.h>

/* wirelog_on_tuple_fn / wirelog_on_delta_fn now live in wirelog-types.h (single source of truth). */

/**
 * wl_session_t:
 *
 * Opaque handle to an active execution session.
 */
typedef struct wl_session wl_session_t;
struct wl_session_source_metadata_recipe;
struct wl_session_source_metadata_preparation;
#if defined(WL_HAVE_C11_THREADS)
typedef thrd_t wl_backend_financial_actor_t;
#elif defined(_WIN32) || defined(_WIN64)
typedef DWORD wl_backend_financial_actor_t;
#else
typedef pthread_t wl_backend_financial_actor_t;
#endif
/* Canonical financial description, not a control/generation or Native loan.
 * Actor and busy point at actual stable storage; recipe publishes last. */
typedef struct wl_backend_financial_offer {
    const struct wl_backend_financial_offer *identity;
    const wl_session_t *session;
    const struct wl_session_source_metadata_recipe *recipe;
    const wl_backend_financial_actor_t *actor;
    const bool *busy;
    int pending_result, foreign_result;
    /* Live only for an ordinary deferred binding before recipe publication. */
    const void *ordinary_bind_root;
    const bool *ordinary_bind_busy;
    const struct wl_session_source_metadata_recipe *result_recipe;
} wl_backend_financial_offer_t;
typedef struct {
    const void *root;
    int refusal;
} wl_backend_pending_bind_t;

/* Read-only financial candidate transport; negative errno means rejection. */
enum {
    WL_BACKEND_FINANCIAL_NONE,
    WL_BACKEND_FINANCIAL_SELECTED,
    WL_BACKEND_FINANCIAL_BEGIN_FAILURE,
    WL_BACKEND_FINANCIAL_REFUSED_BEGIN_FAILURE
};

/* Permit callback replacement from the callback thread while retaining the
 * ordinary session admission gate for every other caller. */
wl_session_t *wl_session_delta_callback_enter(wl_session_t *session);
void wl_session_delta_callback_leave(wl_session_t *previous);
bool wl_session_delta_callback_is_current(const wl_session_t *session);

/* Internal state of an attached-control STEP continuation. */
typedef enum {
    WL_CONTROLLED_STEP_IDLE = 0,
    WL_CONTROLLED_STEP_PENDING,
    WL_CONTROLLED_STEP_COMPLETE,
    /* A completed recursive route may admit only backend-approved input
     * appends before its next controlled STEP. */
    WL_CONTROLLED_STEP_RETRYABLE,
    /* Provenance changed outside the authorized retryable input path. */
    WL_CONTROLLED_STEP_INVALIDATED,
    /* Completed public state with legal, unevaluated input mutations. */
    WL_CONTROLLED_STEP_DIRTY,
    /* An evaluating synchronous SNAPSHOT that failed after admission may only
     * be retried as SNAPSHOT. */
    WL_CONTROLLED_STEP_SNAPSHOT_RETRYABLE,
    /* A genuine retained native error owns cleanup independently of the
     * original control's current attempt and the caller's progress permission. */
    WL_CONTROLLED_STEP_NATIVE_ERROR_CLEANUP_PENDING,
} wl_controlled_step_state_t;

/* Internal public-call handoff. Values carry terminal history only; no
 * Native resource, controller or Step address crosses the backend boundary. */
typedef enum {
    WL_BACKEND_CONTROLLED_COMPLETION_STEP = 1,
    WL_BACKEND_CONTROLLED_COMPLETION_SNAPSHOT,
    WL_BACKEND_CONTROLLED_COMPLETION_CLOSE
} wl_backend_controlled_completion_kind_t;
typedef enum {
    WL_BACKEND_CONTROLLED_COMPLETION_RESET = 0,
    WL_BACKEND_CONTROLLED_COMPLETION_POST_FINISH_TX
} wl_backend_controlled_completion_domain_t;
typedef enum {
    WL_BACKEND_COMPLETED_SOURCE_UNKNOWN = 0,
    WL_BACKEND_COMPLETED_SOURCE_NOT_REQUIRED,
    WL_BACKEND_COMPLETED_SOURCE_OBSERVATION
} wl_backend_completed_source_kind_t;
typedef struct {
    uint64_t operation_identity, ticket;
    uint64_t completed_attempt_id;
    wl_backend_controlled_completion_domain_t domain;
    wl_backend_controlled_completion_kind_t kind;
    wl_controlled_step_state_t state;
    int result;
    bool selected;
    /* Per actual dispatched call, never a Native resource permission or an
     * immutable ticket field. False for foreign/refused invocation paths. */
    bool invocation_accepted;
} wl_backend_controlled_completion_t;

/* Distinct from every logical STEP state; never a public state value. */
enum {
    WL_BACKEND_CONTROLLED_OBSERVATION_COMPLETION_READY = -1,
    WL_BACKEND_CONTROLLED_OBSERVATION_COMPLETED_OWNER_PENDING = -2
};

/* Host source inspection request (Issue #2321).  ADMIT checks only the
 * session state; VALIDATE also selects and checks the relation's source
 * storage without reading rows; COUNT counts the rows equal to all @ncols
 * lanes; KEY reports whether any row's first lane equals lanes[0]; VISIT
 * passes each row to @visit (Issue #2487). */
typedef enum {
    WL_SOURCE_QUERY_ADMIT = 0,
    WL_SOURCE_QUERY_VALIDATE,
    WL_SOURCE_QUERY_COUNT,
    WL_SOURCE_QUERY_KEY,
    WL_SOURCE_QUERY_VISIT,
} wl_source_query_mode_t;

typedef struct wl_source_query {
    wl_source_query_mode_t mode;
    const char *relation; /* NULL for ADMIT */
    /* COUNT: @ncols lanes.  KEY: one lane.  Unused otherwise. */
    const int64_t *lanes;
    /* Declared physical width, already validated against the program. */
    uint32_t ncols;
    /* Physical source rows the scan may examine; no implicit default. */
    uint64_t max_rows;
    /* VISIT only: called once per row; false stops the scan. */
    wirelog_source_row_fn visit;
    void *user_data;
} wl_source_query_t;

typedef struct wl_source_query_result {
    uint64_t count;
    bool exists;
    /* VISIT: callbacks invoked, and whether every row was delivered. */
    uint64_t visited;
    bool complete;
} wl_source_query_result_t;

/**
 * wl_compute_backend_t:
 *
 * Vtable for execution operations, abstracting over backend platforms
 * (e.g., columnar nanoarrow, FPGA). Allow for future engine
 * swappability while maintaining the same C-level session semantics.
 *
 * @name: Identifier for this backend (e.g., "columnar").
 * @session_create: Initialize a session for a given ir plan.
 * @session_destroy: Deallocate session state.
 * @session_insert: Insert EDB facts.
 * @session_make_compound: Allocate a side-tier compound handle.
 * @session_remove: Retract EDB facts (for incremental backends).
 * @session_step: Perform one epoch advance (incremental).
 * @session_set_delta_cb: Set delta callback on updates.
 * @session_snapshot: Batch execution evaluating full rules synchronously.
 */
typedef struct {
    const char *name;

    int (*session_create)(const wl_plan_t *plan, uint32_t num_workers,
        wl_session_t **out);
    void (*session_destroy)(wl_session_t *session);

    int (*session_insert)(wl_session_t *session, const char *relation,
        const int64_t *data, uint32_t num_rows,
        uint32_t num_cols);

    int (*session_make_compound)(wl_session_t *session, const char *functor,
        uint32_t arity, const wirelog_compound_arg_t *args,
        uint64_t *handle_out);

    int (*session_remove)(wl_session_t *session, const char *relation,
        const int64_t *data, uint32_t num_rows,
        uint32_t num_cols);

    int (*session_step)(wl_session_t *session);

    void (*session_set_delta_cb)(wl_session_t *session,
        wirelog_on_delta_fn callback,
        void *user_data);

    int (*session_snapshot)(wl_session_t *session, wirelog_on_tuple_fn callback,
        void *user_data);

    /* Internal hook used by bounded built-in input loaders. */
    wl_columnar_memory_governor_t *(*session_memory_governor)(
        wl_session_t *session);

    /* Optional internal creation path. Legacy backends leave this NULL.
     * The wrapper passes a normalized, borrowed v4 prefix and owns control
     * attachment. Requested control or spill is rejected if this hook is absent.
     * Controlled evaluation remains unavailable until #1820-#1822. */
    int (*session_create_with_options)(const wl_plan_t *plan,
        uint32_t num_workers, const wl_session_options_t *options,
        wl_session_t **out);

    /* Optional query for a backend-specific memory-budget denial from the
     * most recent operation. The opaque pointer is the backend's session
     * representation. Backends without governed admission leave this NULL. */
    bool (*session_budget_denied)(const void *session);
    /* Optional reset before a new fact mutation. Sessions are externally
     * serialized; the result query then describes that operation alone. */
    void (*session_budget_denial_clear)(void *session);

    /* Optional logical-step state query. PENDING keeps generic session APIs
     * closed between stopped attempts; COMPLETE rejects later mutations. */
    wl_controlled_step_state_t (*session_controlled_step_state)(
        const wl_session_t *session);
    /* Fixed financial metadata for a failed, authenticated preserved K3 child.
     * The caller supplies a separate Core Source payment for each action. */
    int (*session_k3_failure_metadata)(wl_session_t *, unsigned);
    /* Canonical financial-only candidate under actual admission. A nonNULL
     * offer leaves pending_out untouched; EVERY NULL return writes both
     * fields (NONE, eligible canonical Root, or positive errno refusal).
     * pending_out must be accessible even though offered callers never read
     * it. No allocation, busy/result mutation or Native work. */
    const wl_backend_financial_offer_t *(*session_controlled_financial_offer)(
        const wl_session_t *, wl_backend_pending_bind_t *pending_out);
    /* Immutable identity of the backend's canonical financial producer.
     * NULL retains the conservative policy for compatibility resolvers. */
    int (*session_source_metadata_canonical_resolver)(
        const struct wl_session_source_metadata_recipe *, unsigned,
        struct wl_session_source_metadata_preparation *);
    /* Optional bootstrap continuation for a selected pending Root. */
    int (*session_controlled_metadata_bind_continue)(wl_session_t *,
        const void *canonical_root);
    /* Optional paired handoff. Observe returns a truthful logical state and
     * leaves selected_out untouched, OR a distinct completion discriminator
     * with the entire matching receipt. Selection requires dispatched=true.
     * COMPLETED_OWNER_PENDING retains admission; only COMPLETION_READY may
     * commit a final result. Ordinary state returns carry no receipt.
     * Commit consumes the matching ticket under admission lock before its
     * lifetime reservation is dropped; no allocation, callback or failure. */
    int (*session_controlled_step_observe)(const wl_session_t *,
        wl_backend_controlled_completion_kind_t, bool dispatched,
        wl_backend_controlled_completion_t *selected_out);
    void (*session_controlled_completion_commit)(wl_session_t *,
        const wl_backend_controlled_completion_t *);
    /* Descriptive current-call Source consume event. The caller has ended
     * the actual observation with its context cleared and still owns the
     * admission reservation. Never transport automatic Source storage. */
    void (*session_controlled_completed_source_end)(wl_session_t *,
        const wl_backend_controlled_completion_t *,
        wl_backend_completed_source_kind_t, int source_result);
    /* Pure preauthorization for the narrowly supported input append that can
     * follow a completed controlled STEP. Called with a public operation
     * reservation active and without the admission mutex held. */
    bool (*session_controlled_step_authorize_insert)(
        const wl_session_t *session, const char *relation,
        uint32_t num_rows, uint32_t num_cols);
    /* Validate a narrow post-completion mutation with an operation reservation
     * active and no admission mutex held. Used after append authorization
     * declines; backends without these mutation hooks remain closed. */
    int (*session_controlled_mutation_admit)(wl_session_t *session,
        bool insert, const char *relation, uint32_t num_rows,
        uint32_t num_cols);
    /* Record a controlled successor mutation after the backend committed it. */
    void (*session_controlled_mutation_committed)(wl_session_t *session,
        bool insert, const char *relation, uint32_t num_rows,
        uint32_t num_cols);
    /* Optional: admit session_make_compound for @functor/@arity after a
     * completed controlled evaluation, as a controlled successor mutation;
     * 0 admits. Without both compound hooks the call returns EBUSY there. */
    int (*session_controlled_compound_admit)(wl_session_t *session,
        const char *functor, uint32_t arity);
    /* Record an admitted compound allocation after the backend made it. */
    void (*session_controlled_compound_committed)(wl_session_t *session,
        const char *functor, uint32_t arity);
    /* Opt in explicitly before a controlled SNAPSHOT may evaluate fresh or
     * dirty inputs. A read-only completed-snapshot backend need not opt in. */
    bool session_controlled_snapshot_evaluates;
    /* Optional read-only host source inspection (Issue #2321).  Called with
     * an inspection reservation held (wl_session_inspection_begin).  Must not
     * allocate history-sized state, evaluate, invoke callbacks, fill caches or
     * change any relation.  Backends without it answer UNSUPPORTED. */
    wirelog_source_query_status_t (*session_source_query)(
        wl_session_t *session, const struct wl_source_query *query,
        struct wl_source_query_result *result);

    /* Optional checked destruction opt-in. Complete all returning controlled
    * and Source obligations without freeing the Session. Success makes the
    * later void commit independent of BANK/Original ownership. Admission
    * remains closed across a refused prepare and a genuine checked retry. */
    int (*session_destroy_prepare)(wl_session_t *session);
    /* Immutable opt-in: Session's descriptive financial head accounts for
    * every offered recipe, pending binder and canonical ready receipt. */
    bool session_controlled_financial_head_complete;
    /* Optional ordinary snapshot immediately following a successful
     * complete STEP. A miss leaves the session and output untouched.
     * On acceptance the backend owns the full Original and payload.
     * Opt-in also requires ending any linked Snapshot entry before
     * starting a BANK action or delivering a callback in session_snapshot. */
    bool (*session_snapshot_repeat)(wl_session_t *, wirelog_on_tuple_fn,
        void *, int *);
} wl_compute_backend_t;

/**
 * wl_backend_columnar:
 *
 * Obtain the singleton static vtable instance for the columnar nanoarrow
 * compute backend.
 *
 * Returns: Pointer to the columnar compute backend vtable.
 */
const wl_compute_backend_t *
wl_backend_columnar(void);

#ifdef __cplusplus
}
#endif

#endif /* WIRELOG_BACKEND_H */
