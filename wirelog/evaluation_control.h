/*
 * evaluation_control.h - internal retained evaluation-control foundation
 *
 * Copyright (C) CleverPlant
 * Licensed under LGPL-3.0
 * INTERNAL HEADER - not installed and not part of the public API.
 */
#ifndef WL_EVALUATION_CONTROL_H
#define WL_EVALUATION_CONTROL_H

#include <stdint.h>
#include <stdbool.h>
#include <stddef.h>

typedef struct wl_evaluation_control wl_evaluation_control_t;

/* Dedicated dispositions: never aliases of errno-based fallback requests. */
typedef enum {
    WL_EVALUATION_CONTROL_NONE = 0,
    WL_EVALUATION_CONTROL_CANCELLED = -2,
    WL_EVALUATION_CONTROL_WORK_LIMIT = -3,
} wl_evaluation_control_stop_t;

/* Downstream engine integration contract, not existing checkpoint coverage. */
#define WL_EVALUATION_CONTROL_QUANTUM UINT64_C(256)

typedef struct {
    uint64_t attempt_id;
    uint64_t limit;
    /* Admitted logical work, not CPU time or necessarily completed work. */
    uint64_t consumed;
    wl_evaluation_control_stop_t stop_reason;
    int execution_status;
    int cleanup_status;
    int result;
} wl_evaluation_control_report_t;

/* One readonly, mutex-serialized generation view of a live allocation.
 * This is completion history, not permission to run or finish Native work.
 * Caller holds a live reference and serializes owner lifecycle transitions.
 * EINVAL leaves both IDs zero. With ENOENT, active_id is valid and there is
 * no completed generation. Existing reports and cancellation are untouched. */
typedef struct {
    uint64_t active_id, completed_id;
    int protocol;
} wl_evaluation_control_completion_generation_t;
wl_evaluation_control_completion_generation_t
wl_evaluation_control_completion_generation_observe(wl_evaluation_control_t *,
    uint64_t expected_allocation_identity);

/* Limit 0 is unlimited. On failure *out is NULL. */
int wl_evaluation_control_create(uint64_t limit, wl_evaluation_control_t **out);

/* Private session pairs share a stable active slot. Only Core may rotate
 * them, after FINISH and retirement of every synchronous borrower and ACK.
 * The dormant member has no outstanding generation authority. */
#define WL_SESSION_K3_RECOVERY_GENERATIONS 6u
int wl_evaluation_control_k3_reserve_create(uint64_t limit,
    wl_evaluation_control_t **slot, wl_evaluation_control_t **out);
int wl_evaluation_control_k3_reserve_rotate(wl_evaluation_control_t **slot,
    wl_evaluation_control_t **spare, uint64_t identity, uint64_t id,
    wl_evaluation_control_t *frame, uint64_t generation);
int wl_evaluation_control_retain(wl_evaluation_control_t *control);
/* The caller holds a live allocation reference. One strong CAS: EAGAIN
 * acquires no reference. Success owns one additional lifetime reference;
 * neither result authorizes Native work or changes the attempt. */
int wl_evaluation_control_retain_try(wl_evaluation_control_t *control);
#ifdef WL_SESSION_TEST_HOOKS
/* Skip dormant counter space before the next genuine BEGIN. */
extern unsigned wl_evaluation_control_test_repeat_recovery;
extern unsigned wl_evaluation_control_test_repeat_emergency;
/* Single-thread test window, from before creation through final CLOSE. */
typedef struct {
    uint64_t issued, bank, finished, empty, paid, reported;
} wl_evaluation_control_test_receipts_t;
/* The window ends at the current positive payment. A caller must supply
 * its first sequence number and prove the entire interval was retained. */
typedef struct {
    uint64_t identity, attempt, lifetime, work;
    bool bank;
} wl_evaluation_control_test_payment_t;
void wl_evaluation_control_test_trace_payments(bool);
uint64_t wl_evaluation_control_test_payment_count(void);
wl_evaluation_control_test_payment_t wl_evaluation_control_test_payment(
    uint64_t);

void wl_evaluation_control_test_receipts_begin(void);
wl_evaluation_control_test_receipts_t wl_evaluation_control_test_receipts_end(
    void);

extern void (*wl_evaluation_control_test_retain_claim)(
    wl_evaluation_control_t *control);
#endif
void wl_evaluation_control_release(wl_evaluation_control_t *control);
/* Relinquish exactly one owned reference while another independent live
 * attachment/reference pins this allocation through the operation. This never
 * performs final destruction. A count invariant violation is fatal after the
 * decrement, not a recoverable refusal. */
void wl_evaluation_control_release_nonfinal(wl_evaluation_control_t *);
/* Stable, never-reused process identity; create returns EOVERFLOW on
 * exhaustion. The caller holds a live reference. */
uint64_t wl_evaluation_control_identity(
    const wl_evaluation_control_t *control);

/*
 * Attach retains one reference and claims a non-NULL, stable logical owner.
 * Detach releases it. A second attach (even the same owner) returns EBUSY.
 * Transfer changes the owner key without changing the owning reference: a
 * future lazy facade can hand its claim to the backend without reattaching.
 * Owner transitions require quiescence. Workers borrow, never attach/detach.
 */
int wl_evaluation_control_attach(wl_evaluation_control_t *control,
    const void *owner);
int wl_evaluation_control_detach(wl_evaluation_control_t *control,
    const void *owner);
int wl_evaluation_control_transfer(wl_evaluation_control_t *control,
    const void *owner, const void *next_owner);

/*
 * Configure/reset only between attempts; EBUSY while active. These do not
 * erase the last completed report. All host calls except request_cancel must
 * be externally serialized with session operations. Independently retained
 * references may be released concurrently. Charge calls by active workers
 * are serialized internally; finish/detach require all workers drained.
 */
int wl_evaluation_control_configure(wl_evaluation_control_t *control,
    uint64_t limit);
int wl_evaluation_control_reset(wl_evaluation_control_t *control);
/* NULL-safe. Takes no mutex. Caller must hold a live reference. */
void wl_evaluation_control_request_cancel(wl_evaluation_control_t *control);

/*
 * Begin requires the attached owner and returns 0 even if pre-cancelled:
 * charge(0) observes that cancellation, and every successful begin needs a
 * finish. Attempt IDs start at 1; exhaustion returns EOVERFLOW before begin.
 */
int wl_evaluation_control_begin(wl_evaluation_control_t *control,
    const void *owner);
/* Publish the genuine generation into the owner's record on success. */
int wl_evaluation_control_begin_record(wl_evaluation_control_t *control,
    const void *owner, uint64_t *record_id);
/*
 * NULL/inactive returns 0; every nonzero uint64_t, including UINT64_MAX, is
 * a valid active attempt ID. One atomic observation, no mutex or work charge.
 * Caller holds a live reference. This does not pin an attempt: host lifecycle
 * still requires external serialization and finish requires workers drained.
 */
uint64_t wl_evaluation_control_active_attempt_id(
    const wl_evaluation_control_t *control);
#ifdef WL_SESSION_TEST_HOOKS
bool wl_evaluation_control_test_recursive_original(
    const wl_evaluation_control_t *, uint64_t);
/* Active unlimited owner only: advance consumed, preserving all dispositions. */
int wl_evaluation_control_test_seed_active_consumed(wl_evaluation_control_t *,
    const void *owner, uint64_t id, uint64_t value);
/* Inactive attached owner only; advance the generator without changing report. */
int wl_evaluation_control_test_seed_attempt_id(wl_evaluation_control_t *control,
    const void *owner, uint64_t value);
/* Caller holds live control and disjoint out. Fixed copied observation only;
 * inactive/stale/overlapping output fails without a write or work charge. */
int wl_evaluation_control_test_active_consumed(wl_evaluation_control_t *control,
    uint64_t expected_attempt_id, uint64_t *out);
/* Isolated test process only; seeds the next process-wide control identity. */
int wl_evaluation_control_test_seed_next_identity(uint64_t value);
/* Caller holds a live reference. Reads the reference count unchanged. */
int wl_evaluation_control_test_references(wl_evaluation_control_t *control,
    uint64_t *out);
/* Caller holds a live reference, and no other thread retains or releases the
 * control until the caller restores *saved through a second call. Stores a
 * count in [1, UINT32_MAX] and returns the replaced count in *saved. */
int wl_evaluation_control_test_seed_references(
    wl_evaluation_control_t *control, uint64_t value, uint64_t *saved);
#endif
/*
 * Charge before work; charge(0) is a poll. Denial does not consume work.
 * Cancellation precedes a new budget denial; a latched disposition persists.
 * Unlimited accounting overflow is a sticky EOVERFLOW execution error.
 */
int wl_evaluation_control_charge(wl_evaluation_control_t *control,
    uint64_t work);
/* Sample cancellation and the sticky outcome of the exact active attempt. */
int wl_evaluation_control_observe_attempt(wl_evaluation_control_t *control,
    uint64_t expected_attempt_id);
/* Between locked checks of a successful support, with no intervening
 * debit, handoff or reconfiguration. Only cancellation can race the owner. */
int wl_evaluation_control_held_sample(wl_evaluation_control_t *, uint64_t);
/* Progress on an exclusively held generation. Before the stop decision,
 * the caller must latch cancellation before handoff or FINISH. After the
 * final decision only irreversible settlement may use this neutral read. */
void wl_evaluation_control_held_progress(wl_evaluation_control_t *, uint64_t);
/* A retained JOIN Original is independent of the current private grant.
 * A neutral cancellation read neither debits nor settles either payer. */
void wl_evaluation_control_join_original_progress(wl_evaluation_control_t *,
    uint64_t);

/* Synchronous only, while the caller owns the live Native generation
 * through predispatch refusal or the committed CHILD return.
 * Neither the private control nor its replacement can be the Native payer. */
typedef struct {
    wl_evaluation_control_t *grant;
    uint64_t id;
} wl_evaluation_control_held_t;
/* Ordinary framed CHILD owns both loans synchronously. These identities
 * authorize no charges, cleanup rights or recursive-host verdicts. */
typedef struct {
    wl_evaluation_control_held_t native, original;
} wl_evaluation_control_join_frame_t;
const wl_evaluation_control_join_frame_t *
wl_evaluation_control_join_frame_exchange(
    const wl_evaluation_control_join_frame_t *);
void wl_evaluation_control_join_frame_cut(const wl_evaluation_control_t *,
    uint64_t);
/* The caller keeps the exact generation active through registration.
 * Cancellation remains visible to FINISH even after the point of no return. */
void wl_evaluation_control_registration_sample(wl_evaluation_control_t *,
    uint64_t);
#ifdef WL_SESSION_TEST_HOOKS
extern unsigned wl_evaluation_control_test_registration_cancel_at;
extern unsigned wl_evaluation_control_test_registration_samples;
uint64_t wl_evaluation_control_test_held_samples(void);
/* Count one generation on this thread. Pass NULL to stop watching. */
void wl_evaluation_control_test_watch_held(const wl_evaluation_control_t *,
    uint64_t);
uint64_t wl_evaluation_control_test_watched_held_samples(void);
uint64_t wl_evaluation_control_test_join_original_samples(void);
extern unsigned wl_evaluation_control_test_registration_stops;
#endif
/* Charge only if expected_attempt_id is still active; stale calls mutate nothing. */
/* A genuine precommit host financial refusal can be claimed only by the
 * attached operation owner for the same live generation. No charge, reset
 * or report operation is permitted on a successor. */
int wl_evaluation_control_host_failure(wl_evaluation_control_t *, const void *,
    uint64_t, int);
int wl_evaluation_control_host_failure_original(wl_evaluation_control_t *,
    const void *, uint64_t, int, int *);
/* A scoped aggregate can owe observations to its synchronous caller while
* continuing to debit its own Original. The callback never receives it. */
typedef struct {
    wl_evaluation_control_t *original, *native;
    const void *issuing_owner;
    uint64_t original_id, native_id;
} wl_evaluation_control_extrema_outer_native_t;
wl_evaluation_control_extrema_outer_native_t *
wl_evaluation_control_extrema_outer_native_exchange(
    wl_evaluation_control_extrema_outer_native_t *);
void wl_evaluation_control_extrema_outer_native_bind(wl_evaluation_control_t *,
    uint64_t,
    wl_evaluation_control_t *, const void *, uint64_t);
void wl_evaluation_control_extrema_outer_native_sample(
    const wl_evaluation_control_t *, uint64_t);

typedef struct wl_evaluation_control_extrema_observer {
    struct wl_evaluation_control_extrema_observer *previous;
    wl_evaluation_control_t *original;
    uint64_t id;
    wl_evaluation_control_t *const *financial;
    const uint64_t *financial_id;
    const void *financial_owner;
    const struct wl_evaluation_control_source_context *issued_context;
    void (*before_sample)(void *);
    void (*sample)(void *, uint64_t);
    void *caller;
} wl_evaluation_control_extrema_observer_t;
bool wl_evaluation_control_extrema_bind(
    wl_evaluation_control_extrema_observer_t *,
    wl_evaluation_control_t *, uint64_t, void (*)(void *, uint64_t), void *);
typedef struct {
    wl_evaluation_control_t *original, *financial;
    uint64_t original_id, financial_id;
} wl_evaluation_control_extrema_parent_t;
int wl_evaluation_control_extrema_parent_charge(wl_evaluation_control_t *,
    uint64_t, uint64_t,
    const wl_evaluation_control_extrema_parent_t *);
void wl_evaluation_control_extrema_parent_cut(
    const wl_evaluation_control_extrema_parent_t *);
void wl_evaluation_control_extrema_writer_progress(wl_evaluation_control_t *,
    uint64_t);
void wl_evaluation_control_extrema_original_progress(wl_evaluation_control_t *,
    uint64_t);
int wl_evaluation_control_extrema_poll_financier(wl_evaluation_control_t *,
    const void *, uint64_t, wl_evaluation_control_t *, uint64_t);
void wl_evaluation_control_extrema_bound_companion(wl_evaluation_control_t *,
    uint64_t, wl_evaluation_control_t *, uint64_t);
void wl_evaluation_control_extrema_financial_companion(
    wl_evaluation_control_t *,
    const void *, uint64_t, wl_evaluation_control_t *, uint64_t);
int wl_evaluation_control_extrema_financial_observe(wl_evaluation_control_t *,
    const void *, uint64_t);
typedef struct wl_evaluation_control_extrema_grant {
    /* Only a registered gateway uses these live lexical locations.
     * Its caller owns the record throughout the synchronous invocation. */
    wl_evaluation_control_t *const *host_source;
    const uint64_t *host_source_id;
    struct wl_evaluation_control_extrema_grant *previous;
    wl_evaluation_control_t *grant, *financial, *original;
    uint64_t id, financial_id, original_id;
    wl_evaluation_control_t *const *financial_slot;
} wl_evaluation_control_extrema_grant_t;
/* Stack-local to a verified 240-unit SNAPSHOT replacement. Each donor and
 * recipient is exclusive until FINISH. The public Original can turn over. */
typedef struct {
    wl_evaluation_control_t *original, *donor, *recipient, *host_native,
        *second_native;
    uint64_t original_id, donor_id, recipient_id;
} wl_evaluation_control_extrema_replacement_t;
int wl_evaluation_control_extrema_replacement_observe(
    const wl_evaluation_control_extrema_replacement_t *);
void wl_evaluation_control_extrema_replacement_cut(
    const wl_evaluation_control_extrema_replacement_t *);
int wl_evaluation_control_extrema_replacement_mark_original(
    const wl_evaluation_control_extrema_replacement_t *, const void *, int);
int wl_evaluation_control_extrema_replacement_report(
    const wl_evaluation_control_extrema_replacement_t *,
    wl_evaluation_control_t *,
    const void *, wl_evaluation_control_report_t *);
void wl_evaluation_control_extrema_replacement_release(
    const wl_evaluation_control_extrema_replacement_t *,
    wl_evaluation_control_t *);
int wl_evaluation_control_extrema_replacement_detach(
    const wl_evaluation_control_extrema_replacement_t *,
    wl_evaluation_control_t *,
    const void *);
int wl_evaluation_control_extrema_replacement_finish(
    wl_evaluation_control_extrema_replacement_t *, const void *);
int wl_evaluation_control_extrema_replacement_ready(
    const wl_evaluation_control_extrema_replacement_t *, const void *);
bool wl_evaluation_control_extrema_grant_begin(
    wl_evaluation_control_extrema_grant_t *, wl_evaluation_control_t *grant,
    const void *owner, uint64_t grant_id, wl_evaluation_control_t *original,
    uint64_t operation_id);
bool wl_evaluation_control_extrema_retirement_grant_begin(
    wl_evaluation_control_extrema_grant_t *,
    wl_evaluation_control_t *native, const void *owner, uint64_t id,
    wl_evaluation_control_t *original, uint64_t original_id);
/* The synchronous SNAPSHOT binding publishes only a proven live financier.
 * Its sole writer withdraws the pointer before FINISH or physical release. */
void wl_evaluation_control_extrema_grant_follow(
    wl_evaluation_control_extrema_grant_t *,
    wl_evaluation_control_t *const *);
void wl_evaluation_control_extrema_grant_end(
    wl_evaluation_control_extrema_grant_t *);
const wl_evaluation_control_extrema_grant_t *
wl_evaluation_control_extrema_host_exchange(
    const wl_evaluation_control_extrema_grant_t *);
const wl_evaluation_control_extrema_grant_t *
wl_evaluation_control_extrema_recursive_exchange(
    const wl_evaluation_control_extrema_grant_t *);
bool wl_evaluation_control_extrema_recursive_host_progress(
    const wl_evaluation_control_t *, uint64_t);
bool wl_evaluation_control_extrema_recursive_progress(
    const wl_evaluation_control_t *, uint64_t);
/* The caller retains the lexical record through every recursive framed
* entry and return; its control and generation may change at FINISH. */
typedef struct {
    wl_evaluation_control_t *original;
    uint64_t original_id;
    wl_evaluation_control_t *const *source;
    const uint64_t *id;
    const void *owner;
    wl_evaluation_control_t *const *financial;
    const uint64_t *financial_id;
    wl_evaluation_control_t *const *native;
} wl_evaluation_control_extrema_bridge_t;
const wl_evaluation_control_extrema_bridge_t *
wl_evaluation_control_extrema_bridge_exchange(
    const wl_evaluation_control_extrema_bridge_t *);
bool wl_evaluation_control_extrema_bridge_cut(wl_evaluation_control_t *,
    uint64_t);
void wl_evaluation_control_extrema_gateway_record(const void *owner);
bool wl_evaluation_control_extrema_enter_source(wl_evaluation_control_t *,
    uint64_t,
    wl_evaluation_control_t *, const void *, uint64_t);
bool wl_evaluation_control_extrema_host_record(wl_evaluation_control_t *,
    const void *, uint64_t);
void wl_evaluation_control_extrema_grant_original_progress(
    const wl_evaluation_control_extrema_grant_t *,
    wl_evaluation_control_t *original, uint64_t id);
bool wl_evaluation_control_extrema_grant_cut(wl_evaluation_control_t *,
    uint64_t);
void wl_evaluation_control_extrema_retirement_native_cut(
    wl_evaluation_control_t *, uint64_t);
int wl_evaluation_control_extrema_retirement_charge(wl_evaluation_control_t *,
    uint64_t id, uint64_t work);
int wl_evaluation_control_extrema_peer_charge(wl_evaluation_control_t *,
    uint64_t, uint64_t,
    wl_evaluation_control_t *native, uint64_t native_id);
bool wl_evaluation_control_extrema_try_peer_charge(wl_evaluation_control_t *,
    uint64_t, uint64_t,
    wl_evaluation_control_t *native, uint64_t native_id, int *result);
int wl_evaluation_control_extrema_grant_charge(wl_evaluation_control_t *,
    uint64_t id, uint64_t work);
int wl_evaluation_control_extrema_outer_observe(wl_evaluation_control_t *,
    uint64_t);
void wl_evaluation_control_extrema_inspect_progress(wl_evaluation_control_t *,
    uint64_t, bool owns_original);
int wl_evaluation_control_extrema_retirement_finish(wl_evaluation_control_t *,
    const void *owner, uint64_t id, wl_evaluation_control_report_t *);
bool wl_evaluation_control_extrema_retirement_owned(const void *, uint64_t);
bool wl_evaluation_control_extrema_retirement_status(const void *, uint64_t);
void wl_evaluation_control_extrema_retirement_progress(
    wl_evaluation_control_t *, uint64_t);
void wl_evaluation_control_extrema_install_progress(wl_evaluation_control_t *,
    uint64_t);
void wl_evaluation_control_extrema_unbind(
    wl_evaluation_control_extrema_observer_t *);
int wl_evaluation_control_extrema_charge(wl_evaluation_control_t *, uint64_t,
    uint64_t);
int wl_evaluation_control_charge_attempt(wl_evaluation_control_t *control,
    uint64_t expected_attempt_id, uint64_t work);
/*
 * Finish does not poll: the integration must make its final charge(0) check
 * before committing publication. Late cancellation remains sticky for the
 * next attempt. Genuine execution error > cleanup error > control stop.
 * Both errors and the independently latched stop remain in the report.
 */
int wl_evaluation_control_finish(wl_evaluation_control_t *control,
    const void *owner, int execution_status, int cleanup_status);
int wl_evaluation_control_finish_observe_parent(
    wl_evaluation_control_t *, const void *owner, uint64_t grant_id,
    const wl_evaluation_control_extrema_parent_t *);
int wl_evaluation_control_finish_observe_original(
    wl_evaluation_control_t *grant, const void *owner, uint64_t grant_id,
    wl_evaluation_control_t *original, uint64_t original_id);
/* ENOENT before first finish; returns the prior completed report if active. */
int wl_evaluation_control_report(wl_evaluation_control_t *control,
    wl_evaluation_control_report_t *out);

/* Financial-only validation for an actual paired lexical Source birth.
 * The Session layer must first authenticate its original-address record,
 * birth scope, issuer and creator thread. These expected values alone do not
 * establish that provenance or confer Native permission. */
typedef struct {
    const void *owner, *scope;
    size_t owner_bytes, scope_bytes;
    uint64_t identity, limit, id, charged;
    bool active;
} wl_evaluation_control_lexical_finance_expectation_t;

typedef struct {
    int protocol, result, checkpoint_result;
    bool closed, report_valid;
    wl_evaluation_control_report_t report;
} wl_evaluation_control_lexical_finance_result_t;

typedef struct {
    int protocol;
    wl_evaluation_control_t *control;
    uint64_t id, identity;
} wl_evaluation_control_lexical_finance_birth_result_t;

/* Borrow only a live admission-owned lifecycle occurrence. Restore the
 * previous borrow before settling or returning from backend dispatch. */
const wl_evaluation_control_lexical_finance_birth_result_t *
wl_evaluation_control_lifecycle_exchange(
    const wl_evaluation_control_lexical_finance_birth_result_t *next);
void wl_evaluation_control_lifecycle_progress(void);

/* Check only a genuine exclusively owned active financial pair. A checked
 * cancellation/work stop still owns both obligations and must be retired.
 * Wrong provenance/owner/ref/id refuses before the controller is polled. */
typedef struct {
    int protocol, checkpoint_result;
    bool checked;
} wl_evaluation_control_lexical_finance_checkpoint_result_t;

wl_evaluation_control_lexical_finance_checkpoint_result_t
    wl_evaluation_control_lexical_finance_checkpoint_owned(
    wl_evaluation_control_t *, const void *, size_t, uint64_t, uint64_t,
    uint64_t, uint64_t);
wl_evaluation_control_lexical_finance_checkpoint_result_t
    wl_evaluation_control_lexical_finance_checkpoint_parent(
    wl_evaluation_control_t *, const void *, size_t, uint64_t, uint64_t,
    uint64_t, uint64_t, const wl_evaluation_control_extrema_parent_t *);

/* Financial completion keeps both real references and owner attachment.
 * Caller proves a genuine live financial record/issuer; these expected values
 * alone confer neither Source provenance nor Native permission. */
typedef struct {
    int protocol, result, checkpoint_result;
    bool finished;
    wl_evaluation_control_report_t report;
} wl_evaluation_control_lexical_finance_finish_result_t;
wl_evaluation_control_lexical_finance_finish_result_t
wl_evaluation_control_lexical_finance_finish_owned(
    wl_evaluation_control_t *control, const void *owner, size_t owner_bytes,
    uint64_t saved_id, uint64_t limit, uint64_t charged);
wl_evaluation_control_lexical_finance_finish_result_t
wl_evaluation_control_lexical_finance_finish_parent(
    wl_evaluation_control_t *control, const void *owner, size_t owner_bytes,
    uint64_t saved_id, uint64_t limit, uint64_t charged,
    const wl_evaluation_control_extrema_parent_t *);

/* Final retirement of a private, unexposed creation/attachment pair. Caller
 * guarantees exclusive lifetime through both real releases, not merely a
 * momentary ref2 observation. The actual completed report survives free by
 * value; this financial-only API supplies no issuer or Native authority. */
wl_evaluation_control_lexical_finance_result_t
wl_evaluation_control_lexical_finance_retire_active_owned(
    wl_evaluation_control_t *control, const void *owner, size_t owner_bytes,
    uint64_t saved_id, uint64_t limit, uint64_t charged);

/* Seal a synchronous private financier after its final successful charge.
 * The completed report reflects the stop already latched at that cutoff.
 * The issuer owns the attachment and the creation reference. Other references
 * remain valid and observe the frozen report after the issuer drops its pair. */
/* After the actual paid cutoff only an exclusive, unstopped reference pair
 * may move to a stable owner. Otherwise the issuer releases both references.
 * The saved report is final in either disposition. */
wl_evaluation_control_lexical_finance_result_t
wl_evaluation_control_lexical_finance_park_paid(wl_evaluation_control_t *,
    const void *owner, size_t owner_bytes, uint64_t id, uint64_t limit,
    uint64_t charged, const void *park_owner, bool *parked);

wl_evaluation_control_lexical_finance_result_t
wl_evaluation_control_lexical_finance_seal_paid(wl_evaluation_control_t *,
    const void *owner, size_t owner_bytes, uint64_t id, uint64_t limit,
    uint64_t charged);

/* Admit the issuer's exact healthy, zero-consumed pair. On a genuine stop
 * or extra reference seal the real unadmitted generation and drop the pair. */
wl_evaluation_control_lexical_finance_result_t
wl_evaluation_control_lexical_finance_predispatch_owned(
    wl_evaluation_control_t *,
    const void *owner, size_t owner_bytes, uint64_t id, uint64_t limit);

/* A pre-gateway payment failed on this exact private generation. Seal its
 * real accepted extent and pre-existing stop while any extra ref survives. */
/* A mandatory private allocation returns to its stable owner even on a
 * sticky stop. Its exclusive prior pair must be reestablished before reuse. */
wl_evaluation_control_lexical_finance_result_t
wl_evaluation_control_lexical_finance_return_reserve(
    wl_evaluation_control_t *, const void *owner, size_t bytes, uint64_t id,
    uint64_t limit, uint64_t charged, int stop, const void *reserve_owner);
wl_evaluation_control_lexical_finance_result_t
wl_evaluation_control_lexical_finance_predispatch_refused(
    wl_evaluation_control_t *,
    const void *owner, size_t owner_bytes, uint64_t id, uint64_t limit,
    uint64_t charged, int stop);
wl_evaluation_control_lexical_finance_result_t
wl_evaluation_control_lexical_finance_predispatch_refused_held(
    wl_evaluation_control_t *,
    const void *owner, size_t owner_bytes, uint64_t id, uint64_t limit,
    uint64_t charged, int stop, const wl_evaluation_control_held_t *);

wl_evaluation_control_lexical_finance_result_t
wl_evaluation_control_lexical_finance_retire_status(
    wl_evaluation_control_t *control, const void *owner, size_t owner_bytes,
    uint64_t saved_id, uint64_t limit, uint64_t charged, uint64_t work,
    wl_evaluation_control_t *original, uint64_t original_id, bool *observed);

/* One immutable-identity claim, no retry loop. Establishes actual creation
 * and owner-attachment references on a fresh private NORMAL control, then
 * performs real BEGIN. The paired Session issuer supplies the empty record. */
wl_evaluation_control_lexical_finance_birth_result_t
wl_evaluation_control_lexical_finance_birth_parent(uint64_t limit,
    const void *owner, const wl_evaluation_control_extrema_parent_t *parent);
wl_evaluation_control_lexical_finance_birth_result_t
wl_evaluation_control_lexical_finance_birth_try(uint64_t limit,
    const void *owner);

/* Same bounded private birth, allowing the legacy unlimited capacity (0).
 * This NORMAL controller is financial ownership, never Native permission.
 * Caller settles FINISH, detaches its actual owner and releases creation.
 * Limit 0 does not satisfy the positive-only lexical Source close contract. */
wl_evaluation_control_lexical_finance_birth_result_t
wl_evaluation_control_private_financier_birth_try(uint64_t limit,
    const void *owner);

wl_evaluation_control_lexical_finance_birth_result_t
wl_evaluation_control_native_birth_observed(uint64_t limit, const void *owner,
    wl_evaluation_control_t *observer, uint64_t observer_id);

wl_evaluation_control_lexical_finance_birth_result_t
wl_evaluation_control_lexical_finance_birth_observed(uint64_t limit,
    const void *owner,
    wl_evaluation_control_t *observer, uint64_t observer_id);

/* Fresh unpublished positive Source only; initializes its actual first
 * generation before returning any pointer. Never resets an existing owner. */
wl_evaluation_control_lexical_finance_birth_result_t
    wl_evaluation_control_lexical_finance_fresh_birth_try(uint64_t,
    const void *);

#ifdef WL_SESSION_TEST_HOOKS
extern void (*wl_evaluation_control_test_finance_birth_claim)(void);
/* One-shot allocator/mutex-init boundary faults, only for birth_try. */
extern unsigned wl_evaluation_control_test_finance_birth_fail;
/* Seed only the actual next unpublished attached allocation's counter before
 * its genuine first BEGIN; no returned id/report/active state is fabricated. */
extern uint64_t wl_evaluation_control_test_finance_birth_attempt_id;

#endif

int wl_evaluation_control_lexical_finance_prove_checked(
    wl_evaluation_control_t *,
    const wl_evaluation_control_lexical_finance_expectation_t *);

/* Requires the same unexposed creation+attachment pair through the entire
 * synchronous operation. Wrong owner, aliases, stale generation or borrowed
 * references refuse before mutation. Returns a value, never writes through a
 * caller-supplied result pointer. Closed means both real refs were released
 * and the financial allocation is gone; do not follow the old pointer.
 * Authenticated active closure performs a real saved-generation financial
 * checkpoint under its mutex before FINISH, including pending cancellation.
 * Inactive closure verifies the prior report and never polls or finishes. */
wl_evaluation_control_lexical_finance_result_t
wl_evaluation_control_lexical_finance_close_checked(
    wl_evaluation_control_t *,
    const wl_evaluation_control_lexical_finance_expectation_t *);

/* Internal financial source class; never an engine/native permission. */
typedef struct wl_evaluation_control_source_bank
    wl_evaluation_control_source_bank_t;

typedef enum {
    WL_EVALUATION_CONTROL_SOURCE_OPERATION = 0,
    WL_EVALUATION_CONTROL_SOURCE_CLOSE = 1
} wl_evaluation_control_source_lane_t;

/* Initialize with {0}, pass by address, never copy or retain across public activations.
 * No underlying controller or saved native attempt ID is exported. */
typedef struct wl_evaluation_control_source_context {
    struct wl_evaluation_control_source_context *identity;
    wl_evaluation_control_source_bank_t *bank;
    unsigned lane;
    const void *thread_cookie;
} wl_evaluation_control_source_context_t;

typedef struct {
    uint64_t bootstrap_work;
    uint64_t current_work;
    uint64_t close_work;
} wl_evaluation_control_source_phase_policy_t;

typedef struct {
    int financial_result;
    int action_result;
    bool action_called;
} wl_evaluation_control_source_phase_result_t;

typedef int (*wl_evaluation_control_source_action_fn)(void *payload);

/* Actual financial-only metadata outcome, at a stable caller-owned address.
 * Initialize before entry; disjoint from BANK, its controllers and context.
 * An uncalled action leaves this record unchanged. It conveys no authority.
 * The sealed action runs with BANK locked: only the designated bounded Normal
 * financial/fixed-metadata bodies, no Native/user/diagnostic/nested issuer. */
typedef struct {
    int action_result;
    bool action_called;
} wl_evaluation_control_source_metadata_outcome_t;
int wl_evaluation_control_source_bank_run_metadata(
    wl_evaluation_control_source_bank_t *, wl_evaluation_control_source_lane_t,
    const wl_evaluation_control_source_phase_policy_t *,
    wl_evaluation_control_source_action_fn, void *,
    wl_evaluation_control_source_metadata_outcome_t *);

/* Trusted automatic preparation for one synchronous sealed recipe issuer.
 * Initialize before entry. None of this storage may escape the admitted call.
 * Groups authenticate the stable recipe, resolve its live financial tuple,
 * then publish the selected action. They receive no BANK/control/id loan.
 * A completed group is retained even if its following actual zero refuses;
 * only action_called proves execution. Prices remain caller policy. */
typedef struct {
    /* checkpoint_result is valid only after an actual begun phase. */
    int checkpoint_result;
    bool begun, settled;
} wl_evaluation_control_source_metadata_entry_t;

typedef struct {
    wl_evaluation_control_source_action_fn action;
    void *payload;
    wl_evaluation_control_source_metadata_outcome_t outcome;
    int preparation_protocol;
    unsigned groups_completed;
    bool result_published;
    /* Only a split issuer can request this neutral parent observation. */
    bool terminal_poll;
    wl_evaluation_control_source_metadata_entry_t entry;
} wl_evaluation_control_source_metadata_preparation_t;
typedef int (*wl_evaluation_control_source_metadata_prepare_fn)(
    const void *, unsigned,
    wl_evaluation_control_source_metadata_preparation_t *);
enum {
    WL_EVALUATION_CONTROL_SOURCE_METADATA_BINDING_PACKET = 3,
    WL_EVALUATION_CONTROL_SOURCE_METADATA_TUPLE_ROUTE_PACKET,
    WL_EVALUATION_CONTROL_SOURCE_METADATA_TUPLE_ORIGIN_PACKET,
    WL_EVALUATION_CONTROL_SOURCE_METADATA_TUPLE_SELECT_PACKET,
    WL_EVALUATION_CONTROL_SOURCE_METADATA_TUPLE_VALIDATE_PACKET,
    WL_EVALUATION_CONTROL_SOURCE_METADATA_ACTION_PACKET,
    WL_EVALUATION_CONTROL_SOURCE_METADATA_RESULT_AUTH_PACKET,
    WL_EVALUATION_CONTROL_SOURCE_METADATA_RESULT_PREPARE_PACKET,
    WL_EVALUATION_CONTROL_SOURCE_METADATA_CLAIM_BIND_PACKET,
    WL_EVALUATION_CONTROL_SOURCE_METADATA_CLAIM_ACTOR_PACKET,
    WL_EVALUATION_CONTROL_SOURCE_METADATA_CLAIM_OFFER_CHECK_PACKET,
    WL_EVALUATION_CONTROL_SOURCE_METADATA_CLAIM_OFFER_PACKET,
    WL_EVALUATION_CONTROL_SOURCE_METADATA_RESULT_READY_PACKET,
    WL_EVALUATION_CONTROL_SOURCE_METADATA_TERMINAL_POLL
};
/* A successful RESULT_READY packet staged the typed READY presentation. */
enum { WL_EVALUATION_CONTROL_SOURCE_METADATA_PRESENTED_READY = 1 };
int wl_evaluation_control_source_bank_run_metadata_recipe(
    wl_evaluation_control_source_bank_t *, wl_evaluation_control_source_lane_t,
    const wl_evaluation_control_source_phase_policy_t *,
    wl_evaluation_control_source_metadata_prepare_fn, const void *,
    wl_evaluation_control_source_metadata_preparation_t *);

/* Separate bootstrap for the four stable role recipes: no recipe exists
 * yet. Only the admitted fresh/reset constructor supplies these no-owner
 * metadata packets. Each successful packet must advance the real cursor
 * exactly once, before the following refusing checkpoint. */
typedef int (*wl_evaluation_control_source_metadata_bind_fn)(void *, unsigned);
int wl_evaluation_control_source_bank_bind_metadata_roles(
    wl_evaluation_control_source_bank_t *, wl_evaluation_control_source_lane_t,
    const wl_evaluation_control_source_phase_policy_t *,
    wl_evaluation_control_source_metadata_bind_fn, void *, unsigned *);
/* Cursor4 completion consumes the caller's authentic initialization lineage.
* This protocol has a genuine saved check/FINISH, and no positive coupons. */
int wl_evaluation_control_source_bank_observe_metadata(
    wl_evaluation_control_source_bank_t *, wl_evaluation_control_source_lane_t,
    wl_evaluation_control_source_metadata_entry_t *);
/* Private issued entry, exclusively from a live owning admission/frame. BANK
 * and fresh automatic context are accessible/disjoint, never copied or loaned
 * to Native/user code. Context is initialized ONLY on OPEN. No policy/recipe
 * is submitted before the first real check. Generic checked APIs stay strict.
 * +1 classifies a genuinely closed CANCEL: its actual report remains -2.
 * Negative errno means no new phase began; it never means a Source stop. */
enum {
    WL_EVALUATION_CONTROL_SOURCE_METADATA_OPEN = 0,
    WL_EVALUATION_CONTROL_SOURCE_METADATA_INITIAL_CANCELLED = 1
};
int wl_evaluation_control_source_metadata_enter_issued(
    wl_evaluation_control_source_bank_t *,
    wl_evaluation_control_source_context_t *);
int wl_evaluation_control_source_metadata_enter_observed(
    wl_evaluation_control_source_bank_t *,
    wl_evaluation_control_source_context_t *,
    wl_evaluation_control_t *original, uint64_t id);
int wl_evaluation_control_source_metadata_enter_close_owned(
    wl_evaluation_control_source_bank_t *,
    wl_evaluation_control_source_context_t *);
/* Source-only fixed OP observation, no callback/payload or Native loan.
 * Caller owns the live BANK/frame. One actual setup-derived coupon10; every
 * actual OPEN settles/unbinds before return. Non-OPEN never reads context. */
#define WL_EVALUATION_CONTROL_SOURCE_OBSERVATION_WORK UINT64_C(10)
int wl_evaluation_control_source_operation_observe_owned(
    wl_evaluation_control_source_bank_t *);

/* C1 Snapshot extends the fixed OP through static guards. On success
 * the final-address context must be ended before the next BANK action. */
int wl_evaluation_control_source_operation_open_owned(
    wl_evaluation_control_source_bank_t *,
    wl_evaluation_control_source_context_t *);

/* Private ordinary STEP observation lifetime. Fresh final-address context and
 * live owning BANK are accessible/disjoint. Only OPEN initializes context;
 * first0/fixed10/post10zero all precede publication. Poll/end have no positive
 * charge; a financial stop settles and invalidates its exact owner. Generic
 * context/metadata operations cannot consume this distinct active family. */
int wl_evaluation_control_source_observation_open_from(
    wl_evaluation_control_source_bank_t *,
    wl_evaluation_control_source_context_t *,
    wl_evaluation_control_t *private_control, uint64_t private_id,
    const wl_evaluation_control_extrema_parent_t *parent);
int wl_evaluation_control_source_observation_open(
    wl_evaluation_control_source_bank_t *,
    wl_evaluation_control_source_context_t *);
/* The generic OPEN owns a sealed controller until END. Recheck its actual
 * published slot under the BANK mutex and sample that same generation. */
/* A synchronous observer is registered on the actual calling thread. Only
 * the registration's identity escapes Core, never a controller or a permit. */
int wl_evaluation_control_source_classifier_bank(
    wl_evaluation_control_source_context_t *,
    const void *observer);
int wl_evaluation_control_source_classifier_normal_parent(
    wl_evaluation_control_t *,
    const void *record, size_t record_bytes, uint64_t identity,
    uint64_t id, uint64_t limit, uint64_t charged, const void *observer,
    const wl_evaluation_control_extrema_parent_t *parent);
int wl_evaluation_control_source_classifier_normal(wl_evaluation_control_t *,
    const void *record, size_t record_bytes, uint64_t identity,
    uint64_t id, uint64_t limit, uint64_t charged, const void *observer);
int wl_evaluation_control_source_classifier_sample(const void *observer);
int wl_evaluation_control_source_rearm_join_parent(
    wl_evaluation_control_source_bank_t *, wl_evaluation_control_t **,
    uint64_t);

void wl_evaluation_control_source_classifier_drop(const void *observer);
/* Borrow only the current thread's linked, active context. This never
 * locks BANK, processes a stop or advances the observation protocol. */
void wl_evaluation_control_source_lexical_progress(
    const wl_evaluation_control_source_bank_t *);
void wl_evaluation_control_source_linked_progress(
    const wl_evaluation_control_source_context_t *);
int wl_evaluation_control_source_observation_tick(
    wl_evaluation_control_source_context_t *);
int wl_evaluation_control_source_observation_poll(
    wl_evaluation_control_source_context_t *);
int wl_evaluation_control_source_observation_continue(
    wl_evaluation_control_source_context_t *, bool finish,
    const wl_evaluation_control_extrema_parent_t *);
int wl_evaluation_control_source_observation_end(
    wl_evaluation_control_source_context_t *);

/* Stable BANK-owned financial generations. No automatic context, controller
 * or Native generation escapes the owner. Only an authenticated attach may
 * publish an automatic frame. Financial refusal and protocol are distinct. */
typedef enum {
    WL_EVALUATION_CONTROL_SOURCE_QUIESCENT,
    WL_EVALUATION_CONTROL_SOURCE_STANDBY,
    WL_EVALUATION_CONTROL_SOURCE_FRAME,
    WL_EVALUATION_CONTROL_SOURCE_METADATA,
    WL_EVALUATION_CONTROL_SOURCE_STOPPED_STANDBY,
    WL_EVALUATION_CONTROL_SOURCE_FINISH_PENDING,
    WL_EVALUATION_CONTROL_SOURCE_PF_FROZEN,
    WL_EVALUATION_CONTROL_SOURCE_PF_HEADER_BUILT,
    WL_EVALUATION_CONTROL_SOURCE_PF_BODY_BUILT,
    WL_EVALUATION_CONTROL_SOURCE_PF_PUBLISHED,
    WL_EVALUATION_CONTROL_SOURCE_PF_HEADER_CHECKED,
    WL_EVALUATION_CONTROL_SOURCE_PF_TOTALS_CHECKED,
    WL_EVALUATION_CONTROL_SOURCE_PF_VERIFIED
} wl_evaluation_control_source_financial_state_t;
typedef struct {
    int financial_result;
    wl_evaluation_control_source_financial_state_t state;
    bool opened, report_verified;
} wl_evaluation_control_source_retained_output_t;
/* Positive protocol errno leaves the exclusive accessible output unchanged.
 * On zero all four fields describe the real transition. Output storage is
 * disjoint from slot, BANK/private controllers and optional context; its
 * pointer never escapes this call. Financial stops remain output values. */
int
wl_evaluation_control_source_standby_prepare_owned(
    wl_evaluation_control_source_bank_t **,
    wl_evaluation_control_source_retained_output_t *);
int
wl_evaluation_control_source_standby_observe_owned(
    wl_evaluation_control_source_bank_t **,
    wl_evaluation_control_source_retained_output_t *);
int
wl_evaluation_control_source_standby_attach_owned(
    wl_evaluation_control_source_bank_t **,
    wl_evaluation_control_source_context_t *,
    wl_evaluation_control_source_retained_output_t *);
/* First call FINISHes and verifies the report; a second owner call ACKs that
 * exact report and reaches QUIESCENT. Neither call rearms a generation. */
int
wl_evaluation_control_source_standby_handoff_owned(
    wl_evaluation_control_source_bank_t **,
    wl_evaluation_control_source_retained_output_t *);
/* Advance exactly one context-free financial packet. Freeze's actual zero is
 * this Source-only FINISH's stop linearization; later cancellation stays sticky
 * for the next observation. BUILD preserves the old completed report. COMMIT
 * publishes inactive, and separate readback packets establish verification
 * before ACK. No positive charge, callback, context or rearm is performed.
 * Q is EINVAL; live FRAME/METADATA or a conflicting protocol is EBUSY. Positive
 * protocol errors leave valid output and actual owner unchanged, including
 * outNULL. Output/storage preconditions match the retained scalar APIs. */
int wl_evaluation_control_source_financial_progress_owned(
    wl_evaluation_control_source_bank_t **,
    wl_evaluation_control_source_retained_output_t *);

/* Retained OP metadata has its own authenticated family; legacy issued and
 * CLOSE continuations cannot consume it. Entry requires an empty context at
 * its final address and the actual BANK birth slot. Initial refusal retains
 * the active zero-work generation without publishing an automatic context.
 * Accessible/aligned/exclusive/disjoint storage is required as above. */
int wl_evaluation_control_source_metadata_enter_retained_owned(
    wl_evaluation_control_source_bank_t **,
    wl_evaluation_control_source_context_t *,
    wl_evaluation_control_source_retained_output_t *);
/* Convert only the genuine uncharged STANDBY generation, under its BANK lock
 * and real saved-generation zero. No BEGIN, FINISH or observation ten is paid.
 * Empty final-address context and output/storage rules match retained entry;
 * protocol rejection leaves both untouched. Later continuation still proves
 * the complete live tuple before actual metadata charges or actions. */
int wl_evaluation_control_source_metadata_attach_retained_owned(
    wl_evaluation_control_source_bank_t **,
    wl_evaluation_control_source_context_t *,
    wl_evaluation_control_source_retained_output_t *);
/* Unowned/copy rejection leaves valid output storage and the owner unchanged;
 * a foreign actor returns EBUSY without settling the rightful actor's context.
 * After authenticating an owned context, even bad parameters (including NULL
 * outputs) settle/unlink it and return positive protocol errno. Valid output
 * storage then records actual FINISH_PENDING/report state, despite that errno;
 * valid prepared/outcome storage records settled. No output may be inspected
 * after an unowned rejection. Preparation/action outcomes remain separate from
 * the real financial stop. Only a later owner handoff ACK reaches QUIESCENT. */
int wl_evaluation_control_source_metadata_continue_retained_owned(
    wl_evaluation_control_source_context_t *,
    const wl_evaluation_control_source_phase_policy_t *,
    wl_evaluation_control_source_metadata_prepare_fn, const void *,
    wl_evaluation_control_source_metadata_preparation_t *,
    wl_evaluation_control_source_retained_output_t *);

/* Continue only the exact owned automatic OPEN context, in the same public
 * frame. Every owned protocol/action/refusal exit settles and unbinds it.
 * A copied/foreign context cannot close its real owner's active phase. */
int wl_evaluation_control_source_metadata_continue_issued(
    wl_evaluation_control_source_context_t *,
    const wl_evaluation_control_source_phase_policy_t *,
    wl_evaluation_control_source_metadata_prepare_fn, const void *,
    wl_evaluation_control_source_metadata_preparation_t *);
/* Only the canonical issued adapter accepts additional preparation packets. */
int wl_evaluation_control_source_metadata_observe_issued(
    wl_evaluation_control_source_context_t *);
int wl_evaluation_control_source_metadata_observe_bind_dispatch(
    wl_evaluation_control_source_context_t *);
/* Adopts the fresh issued generation at the same context address.
 * A financial stop settles it. A protocol error leaves context ownership
 * with the caller. */
int wl_evaluation_control_source_observation_adopt_issued(
    wl_evaluation_control_source_context_t *);
/* Only zero-paid observation authority; no Original or Native permission. */
int wl_evaluation_control_source_observation_adopt_unpaid(
    wl_evaluation_control_source_context_t *);
typedef enum {
    WL_EVALUATION_CONTROL_SOURCE_UNPAID_PROGRESS,
    WL_EVALUATION_CONTROL_SOURCE_UNPAID_ORIGINAL_DISPATCH,
    WL_EVALUATION_CONTROL_SOURCE_UNPAID_MAIN_DISPATCH,
    WL_EVALUATION_CONTROL_SOURCE_UNPAID_NATIVE_SEAL,
    WL_EVALUATION_CONTROL_SOURCE_UNPAID_COMPLETED_DISPATCH,
    WL_EVALUATION_CONTROL_SOURCE_UNPAID_ACK_DISPATCH,
    WL_EVALUATION_CONTROL_SOURCE_UNPAID_ACK_PREPARE,
    WL_EVALUATION_CONTROL_SOURCE_UNPAID_ACK_COMMIT,
    WL_EVALUATION_CONTROL_SOURCE_UNPAID_MAIN_CLASSIFIER,
} wl_evaluation_control_source_unpaid_cut_t;
int wl_evaluation_control_source_observation_unpaid(
    wl_evaluation_control_source_context_t *, bool finish,
    wl_evaluation_control_source_unpaid_cut_t);
/* Move an authenticated generic observation between a public activation
 * and its exclusively admitted continuation. Neither endpoint copies it. */
/* The stable parked slot is supplied at BANK birth. Its admission
 * serializes access to slot storage, including transfer, refusal and destroy. */
typedef struct {
    wl_evaluation_control_t **owner;
    uint64_t id;
    int stopped;
    bool armed;
} wl_evaluation_control_source_ack_reserve_t;
int wl_evaluation_control_source_bank_create_parked(
    wl_evaluation_control_source_bank_t **out,
    wl_evaluation_control_source_context_t *slot,
    wl_evaluation_control_source_ack_reserve_t *ack);
/* Negative filter only. Caller owns idle admission and a live slot. */
bool wl_evaluation_control_source_parked_foreign(
    const wl_evaluation_control_source_context_t *);
int wl_evaluation_control_source_observation_tick_parked(
    wl_evaluation_control_source_bank_t *,
    wl_evaluation_control_source_context_t *);
int wl_evaluation_control_source_observation_move_generic(
    wl_evaluation_control_source_context_t *,
    wl_evaluation_control_source_context_t *);
int wl_evaluation_control_source_observation_repark_unpaid(
    wl_evaluation_control_source_context_t *,
    wl_evaluation_control_source_context_t *parked);
typedef enum {
    WL_EVALUATION_CONTROL_SOURCE_READY_SETUP,
    WL_EVALUATION_CONTROL_SOURCE_READY_DISPATCH,
    WL_EVALUATION_CONTROL_SOURCE_READY_BACKEND_ENTRY,
    WL_EVALUATION_CONTROL_SOURCE_READY_BACKEND_COMPLETED,
    WL_EVALUATION_CONTROL_SOURCE_READY_BACKEND_OWNER,
    WL_EVALUATION_CONTROL_SOURCE_READY_BACKEND_BODY,
    WL_EVALUATION_CONTROL_SOURCE_READY_PROGRESS,
    WL_EVALUATION_CONTROL_SOURCE_READY_FINANCIER_ENTRY,
    WL_EVALUATION_CONTROL_SOURCE_READY_AFTER_TAKE,
    WL_EVALUATION_CONTROL_SOURCE_READY_FINANCIER_RETURN,
    WL_EVALUATION_CONTROL_SOURCE_READY_DEFER_ENTRY,
    WL_EVALUATION_CONTROL_SOURCE_READY_TERMINAL_RETURN,
    WL_EVALUATION_CONTROL_SOURCE_READY_BACKEND_RETURN,
    WL_EVALUATION_CONTROL_SOURCE_READY_COMPLETION_CAPTURE,
    WL_EVALUATION_CONTROL_SOURCE_READY_COMPLETION_RETURN,
    WL_EVALUATION_CONTROL_SOURCE_READY_COMPLETION_BACKEND_PROOF,
    WL_EVALUATION_CONTROL_SOURCE_READY_COMPLETION_SCOPE_PROOF,
    WL_EVALUATION_CONTROL_SOURCE_READY_COMPLETION_VALIDATION,
    WL_EVALUATION_CONTROL_SOURCE_READY_COMPLETION_ENDPOINT,
    WL_EVALUATION_CONTROL_SOURCE_READY_COMPLETION_ENDPOINT_PROOF,
    WL_EVALUATION_CONTROL_SOURCE_READY_COMPLETION_RECAPTURE,
    WL_EVALUATION_CONTROL_SOURCE_READY_COMPLETION_VALUE,
    WL_EVALUATION_CONTROL_SOURCE_READY_COMPLETION_COMPARE,
    WL_EVALUATION_CONTROL_SOURCE_READY_COMPLETION_PENDING,
    WL_EVALUATION_CONTROL_SOURCE_READY_COMPLETION_PIN,
    WL_EVALUATION_CONTROL_SOURCE_READY_NEXT_OFFER,
    WL_EVALUATION_CONTROL_SOURCE_READY_NEXT_OFFER_HEADER,
    WL_EVALUATION_CONTROL_SOURCE_READY_NEXT_OFFER_ACTOR,
    WL_EVALUATION_CONTROL_SOURCE_READY_BEFORE_TAKE,
    WL_EVALUATION_CONTROL_SOURCE_READY_MAIN_RETURN
} wl_evaluation_control_source_ready_cut_t;
int wl_evaluation_control_source_observation_ready_cut(
    wl_evaluation_control_source_context_t *,
    wl_evaluation_control_source_ready_cut_t);
/* Finish the exact adopted READY generation. A validated successor may
 * own a new issued generation at the supplied stable address. */
int wl_evaluation_control_source_observation_ready_finish(
    wl_evaluation_control_source_context_t *,
    wl_evaluation_control_source_context_t *);
typedef int (*wl_evaluation_control_source_ready_proof_fn)(void *);
typedef bool (*wl_evaluation_control_source_ready_deliver_fn)(void *);
int wl_evaluation_control_source_observation_unpaid_progress(
    wl_evaluation_control_source_context_t *);
int wl_evaluation_control_source_observation_unpaid_commit(
    wl_evaluation_control_source_context_t *,
    wl_evaluation_control_source_ready_proof_fn,
    wl_evaluation_control_source_ready_deliver_fn, void *);
/* Deliver commits the receipt under BANK and may request the same live
 * context on success. A stop after delivery settles without retracting it. */
int wl_evaluation_control_source_observation_ready_prove(
    wl_evaluation_control_source_context_t *,
    wl_evaluation_control_source_ready_proof_fn,
    wl_evaluation_control_source_ready_deliver_fn, void *);
int wl_evaluation_control_source_observation_ready_proof_cut(
    wl_evaluation_control_source_context_t *);
typedef enum {
    WL_EVALUATION_CONTROL_SOURCE_READY_VALIDATION_ENVELOPE,
    WL_EVALUATION_CONTROL_SOURCE_READY_VALIDATION_STATE,
    WL_EVALUATION_CONTROL_SOURCE_READY_VALIDATION_ORIGIN,
    WL_EVALUATION_CONTROL_SOURCE_READY_VALIDATION_DISPOSE_FRONTIER,
    WL_EVALUATION_CONTROL_SOURCE_READY_VALIDATION_DISPOSE_BOOTSTRAP,
    WL_EVALUATION_CONTROL_SOURCE_READY_VALIDATION_DISPOSE_TERMINAL,
    WL_EVALUATION_CONTROL_SOURCE_READY_VALIDATION_DEFER_SLOTS,
    WL_EVALUATION_CONTROL_SOURCE_READY_VALIDATION_COMPLETION_FIRST,
    WL_EVALUATION_CONTROL_SOURCE_READY_VALIDATION_COMPLETION_SECOND,
    WL_EVALUATION_CONTROL_SOURCE_READY_VALIDATION_TERMINAL_OWNER,
    WL_EVALUATION_CONTROL_SOURCE_READY_VALIDATION_ACK_INERT,
    WL_EVALUATION_CONTROL_SOURCE_READY_VALIDATION_UNLABELED,
} wl_evaluation_control_source_ready_validation_stage_t;
typedef int (*wl_evaluation_control_source_ready_validate_fn)(
    wl_evaluation_control_source_context_t *, void *);
/* Check a read-only receiver under its adopted or unpaid BANK. The context stays
 * active after validation unless the actual controller stops. */
int wl_evaluation_control_source_observation_ready_validate(
    wl_evaluation_control_source_context_t *,
    wl_evaluation_control_source_ready_validate_fn, void *, int *);
int wl_evaluation_control_source_observation_ready_validation_cut(
    wl_evaluation_control_source_context_t *,
    wl_evaluation_control_source_ready_validation_stage_t);
int wl_evaluation_control_source_metadata_claim_issued(
    wl_evaluation_control_source_context_t *,
    wl_evaluation_control_source_metadata_prepare_fn, const void *,
    wl_evaluation_control_source_metadata_preparation_t *);
int wl_evaluation_control_source_metadata_continue_issued_bound(
    wl_evaluation_control_source_context_t *,
    const wl_evaluation_control_source_phase_policy_t *,
    wl_evaluation_control_source_metadata_prepare_fn, const void *,
    wl_evaluation_control_source_metadata_preparation_t *);
int wl_evaluation_control_source_metadata_finish_issued_ready(
    wl_evaluation_control_source_context_t *,
    wl_evaluation_control_source_metadata_preparation_t *,
    wl_evaluation_control_source_context_t *);
int wl_evaluation_control_source_metadata_attach_issued_ready(
    wl_evaluation_control_source_bank_t *,
    wl_evaluation_control_source_context_t *,
    wl_evaluation_control_source_context_t *);
int wl_evaluation_control_source_metadata_observe_parked_ready(
    wl_evaluation_control_source_bank_t *,
    wl_evaluation_control_source_context_t *, bool at_release);
int wl_evaluation_control_source_metadata_observe_parked_bind(
    wl_evaluation_control_source_bank_t *,
    wl_evaluation_control_source_context_t *);
int wl_evaluation_control_source_metadata_continue_close_owned(
    wl_evaluation_control_source_context_t *,
    const wl_evaluation_control_source_phase_policy_t *,
    wl_evaluation_control_source_metadata_prepare_fn, const void *,
    wl_evaluation_control_source_metadata_preparation_t *);

/* Bootstrap one unpublished canonical role in an owned OP phase. The
 * preparation establishes the real cursor and exact slot before any body.
 * Cursor4 observes completion without a positive charge or role call. */
typedef struct {
    unsigned *cursor;
    unsigned before_cursor, after_cursor;
    int preparation_protocol;
    bool role_called, complete_selected, settled;
} wl_evaluation_control_source_metadata_bind_outcome_t;
/* The bounded form uses these additional read-only preparation groups
 * instead of group 1 when the saved cursor already denotes completion. */
enum {
    WL_EVALUATION_CONTROL_SOURCE_BIND_COMPLETE_HEADER = 2,
    WL_EVALUATION_CONTROL_SOURCE_BIND_COMPLETE_MAIN,
    WL_EVALUATION_CONTROL_SOURCE_BIND_COMPLETE_MAINTENANCE,
    WL_EVALUATION_CONTROL_SOURCE_BIND_COMPLETE_OBSERVER,
    WL_EVALUATION_CONTROL_SOURCE_BIND_COMPLETE_CONSTRUCTOR,
};
typedef int (*wl_evaluation_control_source_metadata_bind_prepare_fn)(
    void *, unsigned,
    wl_evaluation_control_source_metadata_bind_outcome_t *);
typedef struct wl_evaluation_control_source_metadata_bind_role
    wl_evaluation_control_source_metadata_bind_role_t;
struct wl_evaluation_control_source_metadata_bind_role {
    void *recipe, *result;
    bool *busy;
    const unsigned *phase;
    void (*publish)(void *, unsigned,
        const wl_evaluation_control_source_metadata_bind_role_t *);
};
/* Receives the validated cursor and returns its exact slot geometry. The
 * sealed publisher uses the receipt only in this same locked invocation. */
typedef void (*wl_evaluation_control_source_metadata_bind_role_fn)(
    void *, unsigned, wl_evaluation_control_source_metadata_bind_role_t *);
/* Same retained owned-error settlement and disjoint-storage contract above. */
int wl_evaluation_control_source_metadata_bind_continue_retained_owned(
    wl_evaluation_control_source_context_t *,
    wl_evaluation_control_source_metadata_bind_prepare_fn,
    wl_evaluation_control_source_metadata_bind_fn, void *,
    wl_evaluation_control_source_metadata_bind_outcome_t *,
    wl_evaluation_control_source_retained_output_t *);
int wl_evaluation_control_source_metadata_bind_continue_issued(
    wl_evaluation_control_source_context_t *,
    wl_evaluation_control_source_metadata_bind_prepare_fn,
    wl_evaluation_control_source_metadata_bind_fn, void *,
    wl_evaluation_control_source_metadata_bind_outcome_t *);
int wl_evaluation_control_source_metadata_bind_continue_issued_bound(
    wl_evaluation_control_source_context_t *,
    wl_evaluation_control_source_metadata_bind_prepare_fn,
    wl_evaluation_control_source_metadata_bind_role_fn, void *,
    wl_evaluation_control_source_metadata_bind_outcome_t *,
    wl_evaluation_control_source_context_t *);

/* out is NULL-initialized exclusive external owning storage and must
 * outlive BANK. Its address is the immutable owner_slot; never move/copy
 * ownership to another slot. Borrowed opaque handles cannot destroy BANK. */
int wl_evaluation_control_source_bank_create(
    wl_evaluation_control_source_bank_t **out);
int wl_evaluation_control_source_bank_destroy(
    wl_evaluation_control_source_bank_t **bank);
/* context is a complete zeroed external object, disjoint from BANK and
 * its private controllers; genuine public callers use lexical stack storage.
 * Arbitrary cast/overlapping output storage is outside this internal contract. */
int wl_evaluation_control_source_context_begin(
    wl_evaluation_control_source_bank_t *bank,
    wl_evaluation_control_source_lane_t lane,
    wl_evaluation_control_source_context_t *context);
int wl_evaluation_control_source_context_end(
    wl_evaluation_control_source_context_t *context);
/* The complete bounded SOURCE-only action receives no BANK/context/ID.
 * All three positive fees must be <=QUANTUM; policy is private immutable.
 * Constructor action executes immediately after CURRENT and returns before
 * CLOSE/report/rearm. No arbitrary BODY/user callback is an action. */
wl_evaluation_control_source_phase_result_t
wl_evaluation_control_source_bank_run(
    wl_evaluation_control_source_context_t *context,
    const wl_evaluation_control_source_phase_policy_t *policy,
    wl_evaluation_control_source_action_fn action, void *payload);

/* Same SOURCE-only callback contract, with a context owned exclusively by
 * this synchronous activation. No stack-context borrow survives its return.
 * This avoids separate context-begin/run/end source prefixes; actual callers
 * still require their own immutable policy and complete containing proof. */
wl_evaluation_control_source_phase_result_t
wl_evaluation_control_source_bank_run_lexical(
    wl_evaluation_control_source_bank_t *bank,
    wl_evaluation_control_source_lane_t lane,
    const wl_evaluation_control_source_phase_policy_t *policy,
    wl_evaluation_control_source_action_fn action, void *payload);

/* Constructor-only SOURCE callback sibling. BANK/control/context remain
 * private to this synchronous financial activation; completion uses one
 * actual locked checkpoint and validated report publication. */
wl_evaluation_control_source_phase_result_t
wl_evaluation_control_source_bank_run_lexical_constructor(
    wl_evaluation_control_source_bank_t *bank,
    wl_evaluation_control_source_lane_t lane,
    const wl_evaluation_control_source_phase_policy_t *policy,
    wl_evaluation_control_source_action_fn action, void *payload);
wl_evaluation_control_source_phase_result_t
wl_evaluation_control_source_bank_run_lexical_constructor_loan(
    wl_evaluation_control_source_bank_t *bank,
    wl_evaluation_control_source_lane_t lane,
    const wl_evaluation_control_source_phase_policy_t *policy,
    wl_evaluation_control_source_action_fn action, void *payload,
    const wl_evaluation_control_extrema_grant_t *loan,
    const wl_evaluation_control_extrema_parent_t *parent);

typedef struct {
    uint64_t bootstrap_work, first_work, second_work, close_work;
} wl_evaluation_control_source_pair_policy_t;

typedef struct {
    int financial_result, first_result, second_result;
    bool first_called, second_called;
} wl_evaluation_control_source_pair_result_t;

/* Two synchronous SOURCE-only actions under one actual lexical lane. A real
 * saved-generation zero separates the actions, followed by the independent
 * second positive admission. A nonzero first action suppresses the second.
 * No BANK/context/control/ID is lent to either action. Actual caller source
 * and chronological promise accounting require their own qualification. */
wl_evaluation_control_source_pair_result_t
    wl_evaluation_control_source_bank_run_lexical_pair(
    wl_evaluation_control_source_bank_t *, wl_evaluation_control_source_lane_t,
    const wl_evaluation_control_source_pair_policy_t *,
    wl_evaluation_control_source_action_fn, void *,
    wl_evaluation_control_source_action_fn, void *);

/* Sealed FINAL financial siblings. Geometry authenticates only financial
 * storage; the typed caller proves the actual metadata journal and callback.
 * No Source/context/control/ID is lent to either synchronous action. */
typedef struct {
    int financial_result, first_result, second_result;
    bool first_called, second_called, phase_started, phase_finished;
} wl_evaluation_control_source_final_pair_result_t;

typedef struct {
    int financial_result, action_result;
    bool action_called, phase_started, phase_finished;
} wl_evaluation_control_source_final_result_t;

typedef struct {
    const void *base;
    size_t bytes;
} wl_evaluation_control_source_extent_t;

typedef struct {
    wl_evaluation_control_source_extent_t session, record, scope, payload,
        journal;
    wl_evaluation_control_t *source_control;
    wl_evaluation_control_lexical_finance_expectation_t source_expectation;
} wl_evaluation_control_source_final_pair_geometry_t;

typedef struct {
    wl_evaluation_control_source_extent_t session, payload, journal;
} wl_evaluation_control_source_final_geometry_t;

/* MSVC's default C mode has no _Static_assert. Keep the same layout
 * constraints using constant-expression array bounds. */
#if defined(_MSC_VER)
typedef char wl_evaluation_control_financial_scalar_layout_check_
    [(sizeof(int) == 4 && sizeof(bool) == 1) ? 1 : -1];
typedef char wl_evaluation_control_final_pair_layout_check_
    [(sizeof(wl_evaluation_control_source_final_pair_result_t) == 16) ? 1 : -1];
typedef char wl_evaluation_control_final_layout_check_
    [(sizeof(wl_evaluation_control_source_final_result_t) == 12) ? 1 : -1];
typedef char wl_evaluation_control_final_pair_offset_check_
    [(offsetof(wl_evaluation_control_source_final_pair_result_t,
        phase_finished) == 15) ? 1 : -1];
typedef char wl_evaluation_control_final_offset_check_
    [(offsetof(wl_evaluation_control_source_final_result_t,
        phase_finished) == 10) ? 1 : -1];
#else
_Static_assert(sizeof(int) == 4 && sizeof(bool) == 1,
    "financial scalar layout");
_Static_assert(sizeof(wl_evaluation_control_source_final_pair_result_t) == 16,
    "final pair result layout");
_Static_assert(sizeof(wl_evaluation_control_source_final_result_t) == 12,
    "final result layout");
_Static_assert(offsetof(wl_evaluation_control_source_final_pair_result_t,
    phase_finished) == 15,
    "final pair lifecycle offsets");
_Static_assert(offsetof(wl_evaluation_control_source_final_result_t,
    phase_finished) == 10,
    "final lifecycle offsets");
#endif

wl_evaluation_control_source_final_pair_result_t
    wl_evaluation_control_source_bank_run_lexical_pair_final(
    wl_evaluation_control_source_bank_t *, wl_evaluation_control_source_lane_t,
    const wl_evaluation_control_source_pair_policy_t *,
    const wl_evaluation_control_source_final_pair_geometry_t *,
    wl_evaluation_control_source_action_fn,
    wl_evaluation_control_source_action_fn);

wl_evaluation_control_source_final_result_t
    wl_evaluation_control_source_bank_run_lexical_final(
    wl_evaluation_control_source_bank_t *, wl_evaluation_control_source_lane_t,
    const wl_evaluation_control_source_phase_policy_t *,
    const wl_evaluation_control_source_final_geometry_t *,
    wl_evaluation_control_source_action_fn);

/* A real early saved-generation observation with separate ownership facts. */
typedef struct {
    int protocol, begin_protocol, checkpoint_result, financial_result;
    int first_result, second_result;
    bool phase_started, phase_finished, first_called, second_called;
} wl_evaluation_control_source_early_result_t;

#ifdef WL_SESSION_TEST_HOOKS
enum {
    WL_EVALUATION_CONTROL_TEST_SOURCE_CLOSE_ACQUIRE = 1,
    WL_EVALUATION_CONTROL_TEST_SOURCE_CLOSE_PREFINISH,
    WL_EVALUATION_CONTROL_TEST_SOURCE_CLOSE_COMPLETION,
    WL_EVALUATION_CONTROL_TEST_SOURCE_CLOSE_PHYSICAL
};
extern unsigned wl_evaluation_control_test_source_close_cancel_at;
#endif

/* Synchronous financial borrow only. The Session authorizer has proved the
 * original lexical pair, identity/owner/ref2/saved generation, and keeps it
 * unexposed and exclusive until return. Only cancellation may change. These
 * scalar values alone authenticate no arbitrary caller or Native operation. */
typedef struct {
    wl_evaluation_control_t *control;
    uint64_t id, identity;
} wl_evaluation_control_source_close_borrow_t;

typedef struct {
    wl_evaluation_control_source_early_result_t phase;
    int protocol, acquisition_result, unwind_handoff_result;
    bool acquisition_called, unwind_handoff_called;
} wl_evaluation_control_source_close_early_result_t;

wl_evaluation_control_source_close_early_result_t
    wl_evaluation_control_source_bank_run_lexical_close_early(
    wl_evaluation_control_source_bank_t *, wl_evaluation_control_source_lane_t,
    const wl_evaluation_control_source_phase_policy_t *,
    const wl_evaluation_control_source_close_borrow_t *,
    wl_evaluation_control_source_action_fn, void *);

wl_evaluation_control_source_early_result_t
wl_evaluation_control_source_bank_run_lexical_early(
    wl_evaluation_control_source_bank_t *bank,
    wl_evaluation_control_source_lane_t lane,
    const wl_evaluation_control_source_phase_policy_t *policy,
    wl_evaluation_control_source_action_fn action, void *payload);

wl_evaluation_control_source_early_result_t
wl_evaluation_control_source_bank_run_lexical_constructor_early(
    wl_evaluation_control_source_bank_t *bank,
    wl_evaluation_control_source_lane_t lane,
    const wl_evaluation_control_source_phase_policy_t *policy,
    wl_evaluation_control_source_action_fn action, void *payload);

typedef struct {
    wl_evaluation_control_t *control;
    const void *owner;
    uint64_t id;
} wl_evaluation_control_source_status_attempt_t;

/* A real admitted STEP borrows its own OP lane and Original across this
 * single public call. The lease has no authority to issue a BANK action. */
typedef struct wl_evaluation_control_extrema_bank {
    struct wl_evaluation_control_extrema_bank *previous;
    wl_evaluation_control_source_bank_t *bank;
    wl_evaluation_control_source_status_attempt_t original;
    wl_evaluation_control_t *operation;
    bool retirement, operation_locked;
    wl_evaluation_control_t *financial;
    uint64_t financial_id;
    wl_evaluation_control_t *native;
    uint64_t native_id;
} wl_evaluation_control_extrema_bank_t;
void wl_evaluation_control_extrema_retirement_resume(
    wl_evaluation_control_source_bank_t *bank,
    wl_evaluation_control_t *original, uint64_t id,
    wl_evaluation_control_t *native,
    uint64_t native_id);
void wl_evaluation_control_extrema_bank_begin(
    wl_evaluation_control_extrema_bank_t *,
    wl_evaluation_control_source_bank_t *,
    const wl_evaluation_control_source_status_attempt_t *, bool retirement,
    wl_evaluation_control_t *native, uint64_t native_id);
wl_evaluation_control_t *wl_evaluation_control_extrema_replacement_native(
    const wl_evaluation_control_extrema_bank_t *, wl_evaluation_control_t *,
    uint64_t);
void wl_evaluation_control_extrema_bank_end(
    wl_evaluation_control_extrema_bank_t *);
const wl_evaluation_control_extrema_bank_t *
    wl_evaluation_control_extrema_retirement_borrow(
    wl_evaluation_control_t *, uint64_t);
bool wl_evaluation_control_extrema_bank_progress(
    const wl_evaluation_control_extrema_bank_t *);

wl_evaluation_control_source_early_result_t
    wl_evaluation_control_source_bank_run_status_constructor(
    wl_evaluation_control_source_bank_t *, wl_evaluation_control_source_lane_t,
    const wl_evaluation_control_source_phase_policy_t *,
    wl_evaluation_control_source_action_fn, void *,
    const wl_evaluation_control_source_status_attempt_t *);

wl_evaluation_control_source_early_result_t
    wl_evaluation_control_source_bank_run_financed_constructor(
    wl_evaluation_control_source_bank_t *, wl_evaluation_control_source_lane_t,
    const wl_evaluation_control_source_phase_policy_t *,
    wl_evaluation_control_source_action_fn, void *,
    const wl_evaluation_control_source_status_attempt_t *);

wl_evaluation_control_source_early_result_t
    wl_evaluation_control_source_bank_run_lexical_pair_early(
    wl_evaluation_control_source_bank_t *, wl_evaluation_control_source_lane_t,
    const wl_evaluation_control_source_pair_policy_t *,
    wl_evaluation_control_source_action_fn, void *,
    wl_evaluation_control_source_action_fn, void *);

wl_evaluation_control_source_early_result_t
    wl_evaluation_control_source_bank_run_lexical_final_early(
    wl_evaluation_control_source_bank_t *, wl_evaluation_control_source_lane_t,
    const wl_evaluation_control_source_phase_policy_t *,
    const wl_evaluation_control_source_final_geometry_t *,
    wl_evaluation_control_source_action_fn);

wl_evaluation_control_source_early_result_t
    wl_evaluation_control_source_bank_run_lexical_pair_final_early(
    wl_evaluation_control_source_bank_t *, wl_evaluation_control_source_lane_t,
    const wl_evaluation_control_source_pair_policy_t *,
    const wl_evaluation_control_source_final_pair_geometry_t *,
    wl_evaluation_control_source_action_fn,
    wl_evaluation_control_source_action_fn);

#ifdef WL_SESSION_TEST_HOOKS
extern bool wl_evaluation_control_test_source_early_cancel_once;
extern bool wl_evaluation_control_test_source_early_rearm_ref_once;
extern unsigned wl_evaluation_control_test_source_early_report_fault;
int wl_evaluation_control_test_source_early_report(
    wl_evaluation_control_source_bank_t *, wl_evaluation_control_source_lane_t,
    wl_evaluation_control_report_t *);
#endif

#ifdef WL_SESSION_TEST_HOOKS
/* Observation after the real successful between-actions saved0; no loan. */
extern void (*wl_evaluation_control_test_source_pair_checkpoint)(void);
/* Isolated financial component injection: cancel the actual private BANK
 * generation at the named event, without exposing its controller or ID. */
enum {
    WL_EVALUATION_CONTROL_TEST_SOURCE_FINAL_AFTER_BEGIN = 1,
    WL_EVALUATION_CONTROL_TEST_SOURCE_FINAL_AFTER_FIRST,
    WL_EVALUATION_CONTROL_TEST_SOURCE_FINAL_AFTER_SECOND,
    WL_EVALUATION_CONTROL_TEST_SOURCE_FINAL_AFTER_ACTION
};
extern unsigned wl_evaluation_control_test_source_final_cancel_at;
/*1/2 substitutes that real private lane's interior as invalid payload range. */
extern unsigned wl_evaluation_control_test_source_final_geometry_fault;
/* Cancel the actual generic lexical BANK after its next called action. */
extern bool wl_evaluation_control_test_source_lexical_cancel_after_action;
/* Understate the caller's BOOT claim without altering the real BANK. */
extern bool wl_evaluation_control_test_source_wrong_bootstrap;
/* Cancel after actual bootstrap admission, before CURRENT observes its stop. */
extern bool wl_evaluation_control_test_source_lexical_cancel_before_action;
/* Cancel issued metadata after the actual CLOSE payment, before final zero. */
extern bool wl_evaluation_control_test_source_issued_cancel_before_finish;
/* 1 initial saved zero, 2..4 after preparation groups0..2;
 * the role binder also uses 5 after its fourth packet. */
enum {
    WL_EVALUATION_CONTROL_TEST_SOURCE_AFTER_ISSUED_BINDING = 6,
    WL_EVALUATION_CONTROL_TEST_SOURCE_AFTER_ISSUED_TUPLE_ROUTE,
    WL_EVALUATION_CONTROL_TEST_SOURCE_AFTER_ISSUED_TUPLE_ORIGIN,
    WL_EVALUATION_CONTROL_TEST_SOURCE_AFTER_ISSUED_TUPLE_SELECT,
    WL_EVALUATION_CONTROL_TEST_SOURCE_AFTER_ISSUED_TUPLE_VALIDATE,
    WL_EVALUATION_CONTROL_TEST_SOURCE_AFTER_ISSUED_ACTION_SELECTION,
    WL_EVALUATION_CONTROL_TEST_SOURCE_AFTER_ISSUED_RESULT_AUTH,
    WL_EVALUATION_CONTROL_TEST_SOURCE_AFTER_ISSUED_RESULT_PREPARE,
    WL_EVALUATION_CONTROL_TEST_SOURCE_AFTER_ISSUED_CLAIM_BIND,
    WL_EVALUATION_CONTROL_TEST_SOURCE_AFTER_ISSUED_CLAIM_ACTOR,
    WL_EVALUATION_CONTROL_TEST_SOURCE_AFTER_ISSUED_CLAIM_OFFER_CHECK,
    WL_EVALUATION_CONTROL_TEST_SOURCE_AFTER_ISSUED_CLAIM_OFFER,
    WL_EVALUATION_CONTROL_TEST_SOURCE_AFTER_ISSUED_REPORT_FIELDS,
    WL_EVALUATION_CONTROL_TEST_SOURCE_AFTER_BIND_COMPLETE_HEADER,
    WL_EVALUATION_CONTROL_TEST_SOURCE_AFTER_BIND_COMPLETE_MAIN,
    WL_EVALUATION_CONTROL_TEST_SOURCE_AFTER_BIND_COMPLETE_MAINTENANCE,
    WL_EVALUATION_CONTROL_TEST_SOURCE_AFTER_BIND_COMPLETE_OBSERVER,
    WL_EVALUATION_CONTROL_TEST_SOURCE_AFTER_BIND_COMPLETE_CONSTRUCTOR,
    WL_EVALUATION_CONTROL_TEST_SOURCE_AFTER_BIND_ROLE_PREPARE,
    WL_EVALUATION_CONTROL_TEST_SOURCE_AFTER_BIND_ROLE_PAYMENT,
    WL_EVALUATION_CONTROL_TEST_SOURCE_AFTER_ISSUED_PRESENTATION,
    WL_EVALUATION_CONTROL_TEST_SOURCE_AFTER_ISSUED_HANDOFF,
    WL_EVALUATION_CONTROL_TEST_SOURCE_BIND_DISPATCH,
    WL_EVALUATION_CONTROL_TEST_SOURCE_ORIGINAL_ENTRY_DISPATCH,
    WL_EVALUATION_CONTROL_TEST_SOURCE_MAIN_REBEGIN_DISPATCH,
    WL_EVALUATION_CONTROL_TEST_SOURCE_MAIN_REBEGIN_NATIVE_OPEN,
    WL_EVALUATION_CONTROL_TEST_SOURCE_NATIVE_REBEGIN_FINAL,
    WL_EVALUATION_CONTROL_TEST_SOURCE_COMPLETED_REBEGIN_DISPATCH,
    WL_EVALUATION_CONTROL_TEST_SOURCE_COMPLETED_ACK_DISPATCH,
    WL_EVALUATION_CONTROL_TEST_SOURCE_COMPLETED_ACK_PREPARE,
    WL_EVALUATION_CONTROL_TEST_SOURCE_COMPLETED_ACK_COMMIT,
    WL_EVALUATION_CONTROL_TEST_SOURCE_MAIN_REBEGIN_CLASSIFIER,
};
extern bool wl_evaluation_control_test_k3_reserve_cancel;
extern wl_evaluation_control_t *wl_evaluation_control_test_k3_reserve_witness;
extern uint64_t wl_evaluation_control_test_k3_reserve_witness_id;
extern unsigned wl_evaluation_control_test_source_metadata_cancel_at;
/* Separate producer:1 first0,2 before10,3 after10,4 poll,5 final0. */
enum {
    WL_EVALUATION_CONTROL_TEST_SOURCE_READY_PROOF = 7,
    WL_EVALUATION_CONTROL_TEST_SOURCE_READY_TERMINAL_ORIGIN,
    WL_EVALUATION_CONTROL_TEST_SOURCE_READY_AFTER_ACK,
    WL_EVALUATION_CONTROL_TEST_SOURCE_READY_BEFORE_BACKEND,
    WL_EVALUATION_CONTROL_TEST_SOURCE_READY_PARKED_OPEN,
    WL_EVALUATION_CONTROL_TEST_SOURCE_READY_PARKED_RELEASE,
    WL_EVALUATION_CONTROL_TEST_SOURCE_READY_BACKEND_ENTRY,
    WL_EVALUATION_CONTROL_TEST_SOURCE_READY_BACKEND_OWNER,
    WL_EVALUATION_CONTROL_TEST_SOURCE_READY_BACKEND_COMPLETED,
    WL_EVALUATION_CONTROL_TEST_SOURCE_READY_VALIDATION_ENVELOPE,
    WL_EVALUATION_CONTROL_TEST_SOURCE_READY_VALIDATION_STATE,
    WL_EVALUATION_CONTROL_TEST_SOURCE_READY_VALIDATION_ORIGIN,
    WL_EVALUATION_CONTROL_TEST_SOURCE_READY_VALIDATION_DISPOSE_FRONTIER,
    WL_EVALUATION_CONTROL_TEST_SOURCE_READY_VALIDATION_DISPOSE_BOOTSTRAP,
    WL_EVALUATION_CONTROL_TEST_SOURCE_READY_VALIDATION_DISPOSE_TERMINAL,
    WL_EVALUATION_CONTROL_TEST_SOURCE_READY_VALIDATION_DEFER_SLOTS,
    WL_EVALUATION_CONTROL_TEST_SOURCE_READY_VALIDATION_COMPLETION_FIRST,
    WL_EVALUATION_CONTROL_TEST_SOURCE_READY_VALIDATION_COMPLETION_SECOND,
    WL_EVALUATION_CONTROL_TEST_SOURCE_READY_VALIDATION_TERMINAL_OWNER,
    WL_EVALUATION_CONTROL_TEST_SOURCE_READY_VALIDATION_ACK_INERT,
    WL_EVALUATION_CONTROL_TEST_SOURCE_READY_BACKEND_BODY,
    WL_EVALUATION_CONTROL_TEST_SOURCE_READY_FINANCIER_ENTRY,
    WL_EVALUATION_CONTROL_TEST_SOURCE_READY_MAIN_RETURN,
    WL_EVALUATION_CONTROL_TEST_SOURCE_READY_AFTER_TAKE,
    WL_EVALUATION_CONTROL_TEST_SOURCE_READY_FINANCIER_RETURN,
    WL_EVALUATION_CONTROL_TEST_SOURCE_READY_DEFER_ENTRY,
    WL_EVALUATION_CONTROL_TEST_SOURCE_READY_TERMINAL_RETURN,
    WL_EVALUATION_CONTROL_TEST_SOURCE_READY_BACKEND_RETURN,
    WL_EVALUATION_CONTROL_TEST_SOURCE_READY_COMPLETION_CAPTURE,
    WL_EVALUATION_CONTROL_TEST_SOURCE_READY_COMPLETION_RETURN,
    WL_EVALUATION_CONTROL_TEST_SOURCE_READY_COMPLETION_BACKEND_PROOF,
    WL_EVALUATION_CONTROL_TEST_SOURCE_READY_COMPLETION_SCOPE_PROOF,
    WL_EVALUATION_CONTROL_TEST_SOURCE_READY_COMPLETION_VALIDATION,
    WL_EVALUATION_CONTROL_TEST_SOURCE_READY_COMPLETION_ENDPOINT,
    WL_EVALUATION_CONTROL_TEST_SOURCE_READY_COMPLETION_ENDPOINT_PROOF,
    WL_EVALUATION_CONTROL_TEST_SOURCE_READY_COMPLETION_RECAPTURE,
    WL_EVALUATION_CONTROL_TEST_SOURCE_READY_COMPLETION_VALUE,
    WL_EVALUATION_CONTROL_TEST_SOURCE_READY_COMPLETION_COMPARE,
    WL_EVALUATION_CONTROL_TEST_SOURCE_READY_COMPLETION_PENDING,
    WL_EVALUATION_CONTROL_TEST_SOURCE_READY_COMPLETION_PIN,
    WL_EVALUATION_CONTROL_TEST_SOURCE_READY_COMPLETION_RELEASE,
    WL_EVALUATION_CONTROL_TEST_SOURCE_READY_NEXT_OFFER,
    WL_EVALUATION_CONTROL_TEST_SOURCE_READY_NEXT_OFFER_HEADER,
    WL_EVALUATION_CONTROL_TEST_SOURCE_READY_NEXT_OFFER_ACTOR,
};
extern unsigned wl_evaluation_control_test_source_observation_cancel_at;
extern unsigned wl_evaluation_control_test_source_ack_refusals;
extern bool wl_evaluation_control_test_source_bank_destroy_cancel;
/* Deliberately invalid financial callers. Statistics are observations only;
 * no underlying BANK controller, context or usable funding pair is loaned. */
typedef struct {
    uint64_t counter, active_id, consumed, lane_id, charged;
    bool verified;
    wl_evaluation_control_report_t report;
} wl_evaluation_control_source_metadata_probe_state_t;
typedef struct {
    wl_evaluation_control_source_metadata_probe_state_t before, after;
    wl_evaluation_control_source_metadata_entry_t entry;
} wl_evaluation_control_source_metadata_probe_t;
int wl_evaluation_control_test_source_metadata_start_rejection(
    wl_evaluation_control_source_bank_t *, wl_evaluation_control_source_lane_t,
    unsigned fault, wl_evaluation_control_t *foreign, unsigned issuer,
    wl_evaluation_control_source_metadata_probe_t *);
/* Externally serialized test fixture for the observer's REQUIRED runtime
 * class/owner/ref/saved-id/current-id/control checks. It never invalidates
 * projected count/limit/context/report invariants and exports no control. */
int wl_evaluation_control_test_source_standby_rejection(
    wl_evaluation_control_source_bank_t **, unsigned,
    wl_evaluation_control_source_retained_output_t *);
int wl_evaluation_control_test_source_metadata_attach_rejection(
    wl_evaluation_control_source_bank_t **, unsigned,
    wl_evaluation_control_source_retained_output_t *);
/* Serialized diagnostics of prior/published bytes, never a current-report ACK
 * or funding loan. A false verified flag forbids interpreting history as the
 * current generation's completed report. */
typedef struct {
    wl_evaluation_control_source_financial_state_t state;
    uint64_t active_id, charged;
    size_t bank_bytes;
    bool verified;
    wl_evaluation_control_report_t history;
} wl_evaluation_control_source_financial_view_t;
int wl_evaluation_control_test_source_financial_view(
    wl_evaluation_control_source_bank_t **,
    wl_evaluation_control_source_financial_view_t *);
int wl_evaluation_control_test_source_financial_cancel(
    wl_evaluation_control_source_bank_t **);
int wl_evaluation_control_test_source_financial_readback_rejection(
    wl_evaluation_control_source_bank_t **, unsigned,
    wl_evaluation_control_source_retained_output_t *);
int wl_evaluation_control_test_source_financial_rejection(
    wl_evaluation_control_source_bank_t **, unsigned,
    wl_evaluation_control_source_retained_output_t *);

/* Genuine quiescent issuer reset after a completed injected CANCEL only. */
int wl_evaluation_control_test_source_final_reset_cancel(
    wl_evaluation_control_source_bank_t *, wl_evaluation_control_source_lane_t);
#endif

/* Atomic identity siblings for hosts holding a live controller reference and
 * its stable attached owner. Workers must be drained before FINISH. These
 * mutex-serialized transitions do not authorize concurrent session/native
 * mutation or supply native permission. Their complete bodies are ordinary
 * work, outside the exact-nine qualified interiors. */
typedef enum {
    WL_EVALUATION_CONTROL_ATTEMPT_FINISH_REJECTED = 0,
    WL_EVALUATION_CONTROL_ATTEMPT_FINISH_OWN_FINISHED,
    WL_EVALUATION_CONTROL_ATTEMPT_FINISH_ALREADY_ENDED,
    WL_EVALUATION_CONTROL_ATTEMPT_FINISH_SUCCESSOR_MISMATCH
} wl_evaluation_control_attempt_finish_kind_t;

typedef struct {
    wl_evaluation_control_attempt_finish_kind_t kind;
    int protocol;
    bool report_valid;
    wl_evaluation_control_report_t report;
} wl_evaluation_control_attempt_finish_result_t;

/* protocol is structural status, separate from report.result. Read report
 * only when report_valid. A matching active generation finishes once; a
 * matching ended generation returns its original report despite new error
 * arguments. A different generation returns SUCCESSOR_MISMATCH without
 * polling, modifying state or exposing a report. This kind also covers an
 * invalid future expectation: it does not prove a successor is alive.
 * FINISH never polls cancellation, matching the generic finish contract. */
wl_evaluation_control_attempt_finish_result_t
wl_evaluation_control_finish_attempt(wl_evaluation_control_t *control,
    const void *owner, uint64_t expected_attempt_id, int execution_status,
    int cleanup_status);

/* Release only the matching, completed generation's attachment. A stale
 * expectation, including an already-ended successor, leaves ownership intact.
 * The caller independently holds the creation reference through this call. */
int wl_evaluation_control_detach_attempt(wl_evaluation_control_t *,
    const void *owner, uint64_t expected_attempt_id);

typedef struct {
    int protocol;
    uint64_t attempt_id;
} wl_evaluation_control_attempt_begin_result_t;

/* Success copies the genuine new ID before releasing the same BEGIN mutex.
 * Every failure returns ID0. Cancellation persistence, limit capture and
 * monotone exhaustion have the same semantics as generic BEGIN. */
wl_evaluation_control_attempt_begin_result_t
wl_evaluation_control_begin_attempt(wl_evaluation_control_t *control,
    const void *owner);
typedef enum {
    WL_EVALUATION_CONTROL_ORIGINAL_ENTRY_BEGIN = 1,
    WL_EVALUATION_CONTROL_ORIGINAL_ENTRY_RETURN,
    WL_EVALUATION_CONTROL_ORIGINAL_ENTRY_ID,
    WL_EVALUATION_CONTROL_ORIGINAL_ENTRY_ABORT_HEAD,
    WL_EVALUATION_CONTROL_ORIGINAL_ENTRY_ABORT_MIDDLE,
    WL_EVALUATION_CONTROL_ORIGINAL_ENTRY_ABORT_DONE,
    WL_EVALUATION_CONTROL_ORIGINAL_ENTRY_BINDING,
    WL_EVALUATION_CONTROL_ORIGINAL_ENTRY_PARENT,
    WL_EVALUATION_CONTROL_ORIGINAL_ENTRY_BOOKKEEPING,
    WL_EVALUATION_CONTROL_ORIGINAL_ENTRY_DRIVE,
    WL_EVALUATION_CONTROL_ORIGINAL_ENTRY_SELECTOR,
    WL_EVALUATION_CONTROL_ORIGINAL_ENTRY_PRODUCER,
    WL_EVALUATION_CONTROL_ORIGINAL_ENTRY_OWNER,
    WL_EVALUATION_CONTROL_ORIGINAL_ENTRY_WORK
} wl_evaluation_control_original_entry_cut_t;
#ifdef WL_SESSION_TEST_HOOKS
extern unsigned wl_evaluation_control_test_original_entry_cancel_at;
#endif
wl_evaluation_control_attempt_begin_result_t
wl_evaluation_control_extrema_reserve_begin(
    wl_evaluation_control_extrema_replacement_t *, wl_evaluation_control_t *,
    const void *);
wl_evaluation_control_attempt_begin_result_t
wl_evaluation_control_private_source_begin_observed(wl_evaluation_control_t *,
    const void *);
int wl_evaluation_control_join_proof_sample(wl_evaluation_control_t **,
    uint64_t,
    const wl_evaluation_control_source_status_attempt_t *);
int wl_evaluation_control_owned_proof_sample(wl_evaluation_control_t *,
    const void *, uint64_t);
void wl_evaluation_control_private_source_progress(wl_evaluation_control_t **,
    uint64_t);
int wl_evaluation_control_private_source_sample(wl_evaluation_control_t **,
    uint64_t);

wl_evaluation_control_attempt_begin_result_t
wl_evaluation_control_begin_attempt_from_unpaid(wl_evaluation_control_t *,
    const void *owner, wl_evaluation_control_source_context_t *,
    int *source_status);

/* Reuse only an exclusively owned private NORMAL financial allocation's
 * exact completed generation. Configuration, cancel reset and next BEGIN are
 * one mutex transition; failures return ID0 and leave every field unchanged.
 * Caller independently proves all callbacks/borrowers have returned. This
 * supplies neither SOURCE provenance nor Native resource permission. */
wl_evaluation_control_attempt_begin_result_t
wl_evaluation_control_private_financier_rebegin(wl_evaluation_control_t *,
    const void *owner, uint64_t allocation_identity, uint64_t completed_id,
    uint64_t positive_limit);
wl_evaluation_control_attempt_begin_result_t
wl_evaluation_control_extrema_retirement_rebegin(wl_evaluation_control_t *,
    const void *owner, uint64_t allocation_identity, uint64_t completed_id,
    uint64_t limit, wl_evaluation_control_t *original, uint64_t original_id);
/* Reopen the retained K3 Native under exact ownership. Its synchronous
 * caller holds the distinct body generation until the checked return. */
wl_evaluation_control_attempt_begin_result_t
wl_evaluation_control_native_reserve_rebegin(wl_evaluation_control_t *,
    const void *owner, uint64_t allocation_identity, uint64_t completed_id,
    uint64_t positive_limit, wl_evaluation_control_t *body, uint64_t body_id);
wl_evaluation_control_attempt_begin_result_t
wl_evaluation_control_private_financier_rebegin_observed(
    wl_evaluation_control_t *,
    const void *owner, uint64_t allocation_identity, uint64_t completed_id,
    uint64_t positive_limit);
/* Finish the exact unpaid Source lane before acquiring the Native mutex. */
wl_evaluation_control_attempt_begin_result_t
wl_evaluation_control_private_financier_rebegin_from_unpaid(
    wl_evaluation_control_t *, const void *owner, uint64_t allocation_identity,
    uint64_t completed_id, uint64_t positive_limit,
    wl_evaluation_control_source_context_t *, int *source_status,
    bool retirement);

/* Read-only financial proof of an actual inactive positive NORMAL generation
 * and its exact creation+attachment pair. Host independently owns the live
 * allocation and serializes lifecycle/all borrowers through the following
 * callback-free adoption. Success is not a retained permission or a SOURCE/
 * Native capability; no charge, cancel poll, reference or state changes. */
int wl_evaluation_control_private_financier_parked_owned(
    wl_evaluation_control_t *, const void *owner,
    uint64_t allocation_identity, uint64_t completed_id);
/* Read the capacity the following exclusively owned BEGIN will use. */
int wl_evaluation_control_private_financier_parked_limit(
    wl_evaluation_control_t *, const void *owner,
    uint64_t allocation_identity, uint64_t completed_id, uint64_t *next_limit);

/* Additive financial-only transitions. Host serializes lifecycle and proves
 * all workers/borrowers have drained; none supplies Native/SOURCE authority.
 * Output storage is trusted internal caller-owned writable memory, disjoint
 * from the control allocation and all validated owner/id/phase fields. It is
 * written only on success; foreign generations leave it unchanged. */
int wl_evaluation_control_private_source_finish_report(wl_evaluation_control_t *
    *,
    uint64_t, wl_evaluation_control_report_t *);
int wl_evaluation_control_financier_finish_commit(wl_evaluation_control_t *,
    const void *owner, uint64_t expected_id);
int wl_evaluation_control_financier_finish_report(wl_evaluation_control_t *,
    const void *owner, uint64_t expected_id,
    wl_evaluation_control_report_t *out);
int wl_evaluation_control_financier_report_owned(wl_evaluation_control_t *,
    const void *owner, uint64_t expected_id,
    wl_evaluation_control_report_t *out);
/* Positive no-Native construction errors retain generic FINISH precedence.
* SUCCESSOR_MISMATCH classifies only the local constructor result; it conveys
* no report or permission over that foreign active/ended generation.
* Returns strict positive OWN/ALREADY_ENDED/SUCCESSOR_MISMATCH classification;
* negative errno is protocol refusal. Zero is never a successful result. */
int wl_evaluation_control_construction_error_finish_commit(
    wl_evaluation_control_t *, const void *owner, uint64_t expected_id,
    int positive_error);

#endif /* WL_EVALUATION_CONTROL_H */
