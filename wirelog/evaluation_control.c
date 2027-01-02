/*
 * evaluation_control.c - retained evaluation-control primitives (#1819)
 *
 * Copyright (C) CleverPlant
 * Licensed under LGPL-3.0
 */
#if defined(WL_OBSERVATION_METER) && !defined(_GNU_SOURCE)
#define _GNU_SOURCE /* syscall() for perf_event_open */
#endif
#include "evaluation_control.h"
#include "columnar/mem_ledger.h"
#include "thread.h"
#include "util/observation_meter.h"

#include <errno.h>
#include <stddef.h>
#include <stdlib.h>
#ifdef WL_SESSION_TEST_HOOKS
#include <string.h>
#endif

struct wl_evaluation_control {
    wl_mutex_t mutex;
    wl_atomic_u64 references;
    wl_atomic_u64 cancelled;
    wl_atomic_u64 active_attempt_id;
    uint64_t identity;
    const void *owner;
    uint64_t configured_limit;
    uint64_t attempt_id;
    uint64_t attempt_limit;
    uint64_t consumed;
    wl_evaluation_control_stop_t stop;
    int accounting_error;
    bool active;
    wl_evaluation_control_report_t completed;
    const wl_evaluation_control_source_bank_t *source_bank_class;
    const void *k3_home;
};

/* The active-generation and cancellation RMWs address aligned uint64 fields. */
#if defined(_MSC_VER)
typedef char wl_evaluation_control_active_generation_layout_t
    [(sizeof(wl_atomic_u64) == 8 && __alignof(wl_atomic_u64) >= 8
        && offsetof(wl_evaluation_control_t, active_attempt_id) % 8 == 0
        && offsetof(wl_evaluation_control_t, cancelled) % 8 == 0)
    ? 1 : -1];
#define WL_EVALUATION_CONTROL_SAMPLE_CANCEL(control) \
        _InterlockedExchangeAdd64((volatile __int64 *)&(control)->cancelled, 0)
#define WL_EVALUATION_CONTROL_PUBLISH_ACTIVE(control) \
        ((void)_InterlockedExchange64( \
            (volatile __int64 *)&(control)->active_attempt_id, \
            (__int64)(control)->attempt_id))
#else
_Static_assert(sizeof(wl_atomic_u64) == 8 && _Alignof(wl_atomic_u64) >= 8
    && offsetof(wl_evaluation_control_t, active_attempt_id) % 8 == 0
    && offsetof(wl_evaluation_control_t, cancelled) % 8 == 0,
    "Evaluation control RMWs require aligned uint64 fields");
#ifdef WL_OBSERVATION_METER
static _Thread_local int wl_observation_meter_in_charge;
#define WL_EVALUATION_CONTROL_METER_SAMPLE() \
        (wl_observation_meter_in_charge ? (void)0 \
        : WL_OBSERVATION_METER_MARK_INNER())
#else
#define WL_EVALUATION_CONTROL_METER_SAMPLE() ((void)0)
#endif
#define WL_EVALUATION_CONTROL_SAMPLE_CANCEL(control) \
        (WL_EVALUATION_CONTROL_METER_SAMPLE(), \
        atomic_fetch_add_explicit(&(control)->cancelled, 0, \
        memory_order_relaxed))
#define WL_EVALUATION_CONTROL_PUBLISH_ACTIVE(control) \
        ((void)atomic_exchange_explicit(&(control)->active_attempt_id, \
        (control)->attempt_id, memory_order_release))
#endif

/* A neutral read discards the value it reads, so it decides no stop and
 * orders nothing. Observation-meter builds (#2370) keep the sampling RMW and
 * its mark, so a measured interval still ends at it; other builds read with a
 * relaxed load and no lock-prefixed RMW. */
#ifdef WL_OBSERVATION_METER
#define WL_EVALUATION_CONTROL_NEUTRAL_READ(control) \
        ((void)(WL_EVALUATION_CONTROL_SAMPLE_CANCEL(control)))
#else
#define WL_EVALUATION_CONTROL_NEUTRAL_READ(control) \
        ((void)atomic_load_explicit(&(control)->cancelled, \
        memory_order_relaxed))
#endif

#if defined(_MSC_VER)
#define WL_EVALUATION_CONTROL_SOURCE_THREAD_LOCAL __declspec(thread)
#else
#define WL_EVALUATION_CONTROL_SOURCE_THREAD_LOCAL _Thread_local
#endif

#ifdef WL_SESSION_TEST_HOOKS
/* The fixed BANK lane reuses attempt one. A fresh slot lifetime starts at
 * each issuance, including rearm. Staging, parking and reading a completed
 * report never create or retire a slot. No callbacks under the payer lock. */
typedef struct {
    uint64_t identity, attempt, limit, paid, lifetime;
    const void *owner;
    const wl_evaluation_control_source_bank_t *bank;
} wl_evaluation_control_test_slot_t;

static WL_EVALUATION_CONTROL_SOURCE_THREAD_LOCAL struct {
    wl_evaluation_control_test_slot_t slots[128];
    unsigned live;
    bool enabled;
    wl_evaluation_control_test_receipts_t counts;
} wl_receipts;

/* Retain only the selected history's trailing payments. Slot ordinals
 * distinguish BANK attempt-one reissues even when FINISH swaps slots.
 * Owner, attempt and limit have already been matched by wl_receipt_find. */
static WL_EVALUATION_CONTROL_SOURCE_THREAD_LOCAL struct {
    wl_evaluation_control_test_payment_t events[64];
    uint64_t count;
    bool enabled;
} wl_payments;

void
wl_evaluation_control_test_trace_payments(bool enabled)
{
    if (enabled == wl_payments.enabled || wl_receipts.enabled) abort();
    wl_payments.count = 0;
    wl_payments.enabled = enabled;
}

uint64_t
wl_evaluation_control_test_payment_count(void)
{
    if (!wl_payments.enabled || !wl_receipts.enabled) abort();
    return wl_payments.count;
}

wl_evaluation_control_test_payment_t
wl_evaluation_control_test_payment(uint64_t index)
{
    uint64_t end = wl_evaluation_control_test_payment_count();
    /* Never silently truncate an interval to the size of the ring. */
    if (index >= end || end - index > 64) abort();
    return wl_payments.events[index % 64];
}

void
wl_evaluation_control_test_receipts_begin(void)
{
    if (wl_receipts.enabled || wl_receipts.live) abort();
    wl_receipts.counts = (wl_evaluation_control_test_receipts_t){0};
    wl_receipts.enabled = true;
}

wl_evaluation_control_test_receipts_t
wl_evaluation_control_test_receipts_end(void)
{
    if (!wl_receipts.enabled || wl_receipts.live) abort();
    wl_receipts.enabled = false;
    return wl_receipts.counts;
}

static void
wl_receipt_issue(const wl_evaluation_control_t *c)
{
    if (!c->identity || !c->attempt_id || c->consumed ||
        wl_receipts.live >=
        sizeof(wl_receipts.slots) / sizeof(wl_receipts.slots[0]))
        abort();
    for (unsigned i = 0; i < wl_receipts.live; ++i)
        if (wl_receipts.slots[i].identity == c->identity) abort();
    wl_receipts.slots[wl_receipts.live++] = (wl_evaluation_control_test_slot_t){
        c->identity, c->attempt_id, c->attempt_limit, 0,
        wl_receipts.counts.issued + 1, c->owner,
        c->source_bank_class
    };
    ++wl_receipts.counts.issued;
    if (c->source_bank_class) ++wl_receipts.counts.bank;
}

static wl_evaluation_control_test_slot_t *
wl_receipt_find(const wl_evaluation_control_t *c)
{
    for (unsigned i = 0; i < wl_receipts.live; ++i) {
        wl_evaluation_control_test_slot_t *slot = &wl_receipts.slots[i];
        if (slot->identity != c->identity) continue;
        if (!c->active || slot->attempt != c->attempt_id ||
            slot->limit != c->attempt_limit || slot->owner != c->owner ||
            slot->bank != c->source_bank_class) abort();
        return slot;
    }
    abort();
}

static void
wl_receipt_pay(const wl_evaluation_control_t *c, uint64_t work)
{
    wl_evaluation_control_test_slot_t *slot = wl_receipt_find(c);
    if (work > UINT64_MAX - wl_receipts.counts.paid ||
        slot->paid + work != c->consumed) abort();
    if (wl_payments.enabled) {
        if (wl_payments.count == UINT64_MAX) abort();
        wl_payments.events[wl_payments.count++ % 64] =
            (wl_evaluation_control_test_payment_t){
            slot->identity, slot->attempt, slot->lifetime, work,
            slot->bank != NULL
        };
    }
    slot->paid += work;
    wl_receipts.counts.paid += work;
}

static void
wl_receipt_finish(const wl_evaluation_control_t *c)
{
    wl_evaluation_control_test_slot_t *slot = wl_receipt_find(c);
    const wl_evaluation_control_report_t *r = &c->completed;
    if (r->attempt_id != slot->attempt || r->limit != slot->limit ||
        r->consumed != slot->paid || c->consumed != slot->paid ||
        r->stop_reason != c->stop || (slot->limit && slot->paid > slot->limit))
        abort();
    ++wl_receipts.counts.finished;
    if (!slot->paid) ++wl_receipts.counts.empty;
    wl_receipts.counts.reported += r->consumed;
    --wl_receipts.live;
    *slot = wl_receipts.slots[wl_receipts.live];
}

#define WL_RECEIPT_ISSUE(c) do { if (wl_receipts.enabled) wl_receipt_issue(c); \
} while (0)
#define WL_RECEIPT_PAY(c, \
            w) do { if (wl_receipts.enabled && (w)) wl_receipt_pay(c, w); \
} while (0)
#define WL_RECEIPT_FINISH(c) do { if (wl_receipts.enabled) wl_receipt_finish(c); \
} while (0)
#else
#define WL_RECEIPT_ISSUE(c) ((void)0)
#define WL_RECEIPT_PAY(c, w) ((void)0)
#define WL_RECEIPT_FINISH(c) ((void)0)
#endif

static WL_EVALUATION_CONTROL_SOURCE_THREAD_LOCAL
const wl_evaluation_control_join_frame_t *wl_evaluation_control_join_frame;

static WL_EVALUATION_CONTROL_SOURCE_THREAD_LOCAL
const wl_evaluation_control_extrema_grant_t *
    wl_evaluation_control_extrema_recursive_host;

static WL_EVALUATION_CONTROL_SOURCE_THREAD_LOCAL const
wl_evaluation_control_extrema_bridge_t
*wl_evaluation_control_extrema_bridge;

/* A framed request is the sole owner of its freshly issued private grant.
 * The stack record covers request construction, the framed call and the
 * report. FINISH withdraws the grant before the owner can detach it. */
static WL_EVALUATION_CONTROL_SOURCE_THREAD_LOCAL
wl_evaluation_control_extrema_outer_native_t *
    wl_evaluation_control_extrema_outer_native;

wl_evaluation_control_extrema_outer_native_t *
wl_evaluation_control_extrema_outer_native_exchange(
    wl_evaluation_control_extrema_outer_native_t *record)
{
    wl_evaluation_control_extrema_outer_native_t *previous =
        wl_evaluation_control_extrema_outer_native;
    wl_evaluation_control_extrema_outer_native = record;
    return previous;
}

/* BEGIN has just published the winning generation under its own mutex.
 * The slot is armed only around this frame's actual grant issuer. */
static void
wl_evaluation_control_extrema_outer_native_published(
    wl_evaluation_control_t *native, const void *owner)
{
    wl_evaluation_control_extrema_outer_native_t *record =
        wl_evaluation_control_extrema_outer_native;
    if (record && record->issuing_owner == owner) {
        record->native = native;
        record->native_id = native->attempt_id;
        WL_EVALUATION_CONTROL_NEUTRAL_READ(native);
        if (wl_evaluation_control_extrema_bridge)
            wl_evaluation_control_extrema_bridge_cut(record->original,
                record->original_id);
    }
}

void
wl_evaluation_control_extrema_outer_native_bind(
    wl_evaluation_control_t *original, uint64_t operation_id,
    wl_evaluation_control_t *native, const void *owner, uint64_t native_id)
{
    wl_evaluation_control_extrema_outer_native_t *record =
        wl_evaluation_control_extrema_outer_native;
    if (!record || record->original != original ||
        record->original_id != operation_id ||
        !native || !native_id || native->owner != owner ||
        wl_evaluation_control_active_attempt_id(native) != native_id) return;
    WL_EVALUATION_CONTROL_NEUTRAL_READ(native);
    record->native = native;
    record->native_id = native_id;
}

void
wl_evaluation_control_extrema_outer_native_sample(
    const wl_evaluation_control_t *original, uint64_t id)
{
#ifndef WL_OBSERVATION_METER
    /* Observation-only: every effect is a discarded neutral read. */
    (void)original;
    (void)id;
    return;
#else
    const wl_evaluation_control_extrema_outer_native_t *record =
        wl_evaluation_control_extrema_outer_native;
    if (record && record->original == original && record->original_id == id &&
        record->native)
        WL_EVALUATION_CONTROL_NEUTRAL_READ(record->native);
#endif
}

static void
wl_evaluation_control_extrema_outer_native_finish(
    wl_evaluation_control_t *native, uint64_t id)
{
    wl_evaluation_control_extrema_outer_native_t *record =
        wl_evaluation_control_extrema_outer_native;
    if (record && record->native == native && record->native_id == id) {
        WL_EVALUATION_CONTROL_NEUTRAL_READ(native);
        record->native = NULL;
    }
}

static wl_atomic_u64 wl_next_evaluation_control_identity = 1;

static int
wl_evaluation_control_next_identity(uint64_t *identity)
{
    uint64_t observed = atomic_load_explicit(
        &wl_next_evaluation_control_identity, memory_order_relaxed);
    for (;;) {
        if (!observed || observed == UINT64_MAX)
            return EOVERFLOW;
        if (atomic_compare_exchange_weak_explicit(
                &wl_next_evaluation_control_identity, &observed,
                observed + 1, memory_order_relaxed, memory_order_relaxed)) {
            *identity = observed;
            return 0;
        }
    }
}

#ifdef WL_SESSION_TEST_HOOKS
int
wl_evaluation_control_test_seed_next_identity(uint64_t value)
{
    atomic_store_explicit(&wl_next_evaluation_control_identity, value,
        memory_order_relaxed);
    return 0;
}
#endif

int
wl_evaluation_control_create(uint64_t limit, wl_evaluation_control_t **out)
{
    if (!out)
        return EINVAL;
    *out = NULL;
    uint64_t identity;
    int rc = wl_evaluation_control_next_identity(&identity);
    if (rc != 0)
        return rc;
    wl_evaluation_control_t *control = calloc(1, sizeof(*control));
    if (!control)
        return ENOMEM;
    if (wl_mutex_init(&control->mutex) != 0) {
        free(control);
        return ENOMEM;
    }
    atomic_init(&control->references, 1);
    atomic_init(&control->cancelled, 0);
    atomic_init(&control->active_attempt_id, 0);
    control->identity = identity;
    control->configured_limit = limit;
    *out = control;
    return 0;
}

uint64_t
wl_evaluation_control_identity(const wl_evaluation_control_t *control)
{
    return control ? control->identity : 0;
}

int
wl_evaluation_control_retain(wl_evaluation_control_t *control)
{
    if (!control)
        return EINVAL;
    /* RMW read also uses Interlocked on MSVC; no volatile publication. */
    uint64_t count = (uint64_t)atomic_fetch_add_explicit(
        &control->references, 0, memory_order_relaxed);
    do {
        /* Keeps the portability shim's signed RMW arithmetic in range. */
        if (count >= UINT32_MAX)
            return EOVERFLOW;
    } while (!atomic_compare_exchange_weak_explicit(&control->references,
        &count, count + 1, memory_order_relaxed, memory_order_relaxed));
    return 0;
}

#ifdef WL_SESSION_TEST_HOOKS
void (*wl_evaluation_control_test_retain_claim)(wl_evaluation_control_t *);
#endif

int
wl_evaluation_control_retain_try(wl_evaluation_control_t *control)
{
    if (!control)
        return EINVAL;
    uint64_t count = (uint64_t)atomic_fetch_add_explicit(
        &control->references, 0, memory_order_relaxed);
    if (!count)
        return EINVAL;
    if (count >= UINT32_MAX)
        return EOVERFLOW;
#ifdef WL_SESSION_TEST_HOOKS
    if (wl_evaluation_control_test_retain_claim)
        wl_evaluation_control_test_retain_claim(control);
#endif
    return atomic_compare_exchange_strong_explicit(&control->references,
               &count, count + 1, memory_order_relaxed, memory_order_relaxed)
        ? 0 : EAGAIN;
}

void
wl_evaluation_control_release(wl_evaluation_control_t *control)
{
    if (!control)
        return;
    if (atomic_fetch_sub_explicit(&control->references, 1,
        memory_order_release) == 1) {
        (void)atomic_fetch_add_explicit(&control->references, 0,
            memory_order_acquire);
        wl_mutex_destroy(&control->mutex);
        free(control);
    }
}

void
wl_evaluation_control_release_nonfinal(wl_evaluation_control_t *control)
{
    if (!control) abort();
#ifdef _MSC_VER
    uint64_t previous = (uint64_t)_InterlockedExchangeAdd64(
        (volatile __int64 *)&control->references, -1);
#else
    uint64_t previous = atomic_fetch_sub_explicit(&control->references, 1,
            memory_order_release);
#endif
    /* Caller relinquishes its own ref while an independently owned live
     * attachment pins the allocation. Only the returned scalar is read. */
    if (previous < UINT64_C(2)) abort();
}

int
wl_evaluation_control_attach(wl_evaluation_control_t *control,
    const void *owner)
{
    if (!control || !owner)
        return EINVAL;
    wl_mutex_lock(&control->mutex);
    int rc = control->owner ? EBUSY : wl_evaluation_control_retain(control);
    if (rc == 0)
        control->owner = owner;
    wl_mutex_unlock(&control->mutex);
    return rc;
}

/* Both members attach to the same permanent admission slot. Only the
 * current one may be lent to a lexical body. Normal and BANK allocations
 * never receive this constructor seal. */
int
wl_evaluation_control_k3_reserve_create(uint64_t limit,
    wl_evaluation_control_t **slot, wl_evaluation_control_t **out)
{
    if (!slot || !out || *out || (limit != 256 && limit != 672)) return EINVAL;
    if (out != slot && (!*slot || (*slot)->k3_home != (const void *)slot ||
        (*slot)->configured_limit != limit)) return EINVAL;
    wl_evaluation_control_t *control = NULL;
    int rc = wl_evaluation_control_create(limit, &control);
    if (rc) return rc;
    rc = wl_evaluation_control_attach(control, (const void *)slot);
    if (rc) {
        wl_evaluation_control_release(control);
        return rc;
    }
    control->k3_home = (const void *)slot;
    *out = control;
    return 0;
}

/* The admission excludes peer operations. No callback, held record or
 * Native borrower may carry this private generation past its FINISH.
 * A retained reference vetoes reuse even on a stopped generation. */
static bool
wl_evaluation_control_k3_exclusive(const wl_evaluation_control_t *control)
{
#ifdef _MSC_VER
    if (control->active || wl_evaluation_control_active_attempt_id(control))
        return false;
    return _InterlockedCompareExchange64(
        (volatile __int64 *)&control->references, 0, 0) == 2;
#else
    return !control->active &&
           !atomic_load_explicit(&control->active_attempt_id,
               memory_order_acquire) &&
           atomic_load_explicit(&control->references,
               memory_order_acquire) == 2;
#endif
}

#ifdef WL_SESSION_TEST_HOOKS
unsigned wl_evaluation_control_test_repeat_recovery;
unsigned wl_evaluation_control_test_repeat_emergency;
#endif

int
wl_evaluation_control_k3_reserve_rotate(wl_evaluation_control_t **slot,
    wl_evaluation_control_t **spare, uint64_t identity, uint64_t id,
    wl_evaluation_control_t *frame, uint64_t generation)
{
    if (!slot || !spare) return EINVAL;
    wl_evaluation_control_t *old = *slot, *next = *spare;
    const void *home = (const void *)slot;
    if (!old || !next || old == next ||
        old->k3_home != home || next->k3_home != home ||
        old->identity != identity ||
        old->configured_limit != next->configured_limit ||
        (old->configured_limit == 256 ? id != UINT64_MAX :
        id <= UINT64_MAX - WL_SESSION_K3_RECOVERY_GENERATIONS)) return EINVAL;
    /* Only a distinct, synchronously held generation spans the swap.
     * Its caller retains the stop decision. Never sample the retired pair. */
    if (frame) wl_evaluation_control_held_progress(frame, generation);
    /* Core alone holds both sealed controls after synchronous FINISH.
     * Admission exclusion covers the entire swap, including the retired
     * sequence. Neither ref2 alone nor an inactive public ID suffices. */
    if (!wl_evaluation_control_k3_exclusive(next) ||
        !wl_evaluation_control_k3_exclusive(old) ||
        next->owner != home || next->attempt_id || old->owner != home ||
        old->attempt_id != id || old->completed.attempt_id != id ||
        old->completed.limit != old->configured_limit) return EBUSY;
    (void)atomic_exchange_explicit(&old->cancelled, 0, memory_order_relaxed);
    old->attempt_id = 0;
    *spare = old;
    *slot = next;
#ifdef WL_SESSION_TEST_HOOKS
    unsigned *repeat = old->configured_limit == 256 ?
        &wl_evaluation_control_test_repeat_emergency :
        &wl_evaluation_control_test_repeat_recovery;
    if (*repeat) {
        --*repeat;
        if (wl_evaluation_control_test_seed_attempt_id(next, home,
            UINT64_MAX - 1)) abort();
    }
#endif
    return 0;
}

int
wl_evaluation_control_detach(wl_evaluation_control_t *control,
    const void *owner)
{
    if (!control || !owner)
        return EINVAL;
    wl_mutex_lock(&control->mutex);
    int rc = control->owner != owner ? EINVAL : control->active ? EBUSY : 0;
    if (rc == 0)
        control->owner = NULL;
    wl_mutex_unlock(&control->mutex);
    if (rc == 0)
        wl_evaluation_control_release(control);
    return rc;
}

int
wl_evaluation_control_transfer(wl_evaluation_control_t *control,
    const void *owner, const void *next_owner)
{
    if (!control || !owner || !next_owner)
        return EINVAL;
    wl_mutex_lock(&control->mutex);
    int rc = control->owner != owner ? EINVAL : control->active ? EBUSY : 0;
    if (rc == 0)
        control->owner = next_owner;
    wl_mutex_unlock(&control->mutex);
    return rc;
}

int
wl_evaluation_control_configure(wl_evaluation_control_t *control,
    uint64_t limit)
{
    if (!control)
        return EINVAL;
    wl_mutex_lock(&control->mutex);
    int rc = control->active ? EBUSY : 0;
    if (rc == 0)
        control->configured_limit = limit;
    wl_mutex_unlock(&control->mutex);
    return rc;
}

int
wl_evaluation_control_reset(wl_evaluation_control_t *control)
{
    if (!control)
        return EINVAL;
    wl_mutex_lock(&control->mutex);
    int rc = control->active ? EBUSY : 0;
    if (rc == 0)
        atomic_exchange_explicit(&control->cancelled, 0, memory_order_relaxed);
    wl_mutex_unlock(&control->mutex);
    return rc;
}

void
wl_evaluation_control_request_cancel(wl_evaluation_control_t *control)
{
    if (control)
        atomic_exchange_explicit(&control->cancelled, 1, memory_order_relaxed);
}

int
wl_evaluation_control_begin_record(wl_evaluation_control_t *control,
    const void *owner, uint64_t *record_id)
{
    if (!control || !owner)
        return EINVAL;
    const wl_evaluation_control_extrema_grant_t *host =
        wl_evaluation_control_extrema_recursive_host;
    bool lexical = host && host->host_source && *host->host_source == control;
    if (lexical) (void)wl_evaluation_control_extrema_recursive_progress(
            host->grant, host->id);
    const wl_evaluation_control_extrema_outer_native_t *issuer =
        wl_evaluation_control_extrema_outer_native;
    const wl_evaluation_control_extrema_bridge_t *bridge =
        wl_evaluation_control_extrema_bridge;
    bool source_birth = bridge && bridge->owner == owner &&
        *bridge->source == control;
    bool scoped = issuer && (issuer->issuing_owner == owner || source_birth);
    if (scoped) wl_evaluation_control_extrema_bridge_cut(issuer->original,
            issuer->original_id);
    wl_mutex_lock(&control->mutex);
    int rc = control->owner != owner ? EINVAL : control->active ? EBUSY : 0;
    if (rc == 0 && control->attempt_id == UINT64_MAX)
        rc = EOVERFLOW;
    if (rc == 0) {
        if (scoped) wl_evaluation_control_extrema_bridge_cut(issuer->original,
                issuer->original_id);
        control->active = true;
        control->attempt_id++;
        control->attempt_limit = control->configured_limit;
        control->consumed = 0;
        WL_RECEIPT_ISSUE(control);
        control->stop = WL_EVALUATION_CONTROL_NONE;
        control->accounting_error = 0;
        WL_EVALUATION_CONTROL_PUBLISH_ACTIVE(control);
        if (record_id) *record_id = control->attempt_id;
        if (wl_evaluation_control_extrema_outer_native)
            wl_evaluation_control_extrema_outer_native_published(control,
                owner);
        /* Observe every successful publication while the owner and ID
         * are locked, including a reused private slot without a parent.
         * The first payment still decides stop and work independently. */
        WL_EVALUATION_CONTROL_NEUTRAL_READ(control);
    }
    if (scoped) wl_evaluation_control_extrema_bridge_cut(issuer->original,
            issuer->original_id);
    wl_mutex_unlock(&control->mutex);
    if (source_birth && !rc) WL_EVALUATION_CONTROL_NEUTRAL_READ(control);
    if (scoped) wl_evaluation_control_extrema_bridge_cut(issuer->original,
            issuer->original_id);
    if (lexical) {
        if (!rc) WL_EVALUATION_CONTROL_NEUTRAL_READ(control);
        (void)wl_evaluation_control_extrema_recursive_progress(host->grant,
            host->id);
        if (!rc) WL_EVALUATION_CONTROL_NEUTRAL_READ(control);
    }
    if (source_birth && !rc) WL_EVALUATION_CONTROL_NEUTRAL_READ(control);
    return rc;
}

int
wl_evaluation_control_begin(wl_evaluation_control_t *control,
    const void *owner)
{
    return wl_evaluation_control_begin_record(control, owner, NULL);
}

uint64_t
wl_evaluation_control_active_attempt_id(const wl_evaluation_control_t *control)
{
    if (!control)
        return 0;
#ifdef _MSC_VER
    /* Logical const: neutral Interlocked read of privately mutable storage. */
    return (uint64_t)_InterlockedExchangeAdd64(
        (volatile __int64 *)&control->active_attempt_id, 0);
#else
    return atomic_load_explicit(&control->active_attempt_id,
               memory_order_acquire);
#endif
}

#ifdef WL_SESSION_TEST_HOOKS
int
wl_evaluation_control_test_active_consumed(wl_evaluation_control_t *control,
    uint64_t expected_attempt_id, uint64_t *out)
{
    if (!control || !out || !expected_attempt_id) return EINVAL;
    uintptr_t source = (uintptr_t)control, dest = (uintptr_t)out;
    if (source > UINTPTR_MAX - sizeof(*control)
        || dest > UINTPTR_MAX - sizeof(*out)
        || (dest < source + sizeof(*control)
        && source < dest + sizeof(*out))) return EINVAL;
    wl_mutex_lock(&control->mutex);
    int rc = !control->active || control->attempt_id != expected_attempt_id
        ? EINVAL : 0;
    if (!rc) *out = control->consumed;
    wl_mutex_unlock(&control->mutex);
    return rc;
}

int
wl_evaluation_control_test_references(wl_evaluation_control_t *control,
    uint64_t *out)
{
    if (!control || !out) return EINVAL;
    /* RMW read, as in retain, so MSVC also reads through Interlocked. */
    *out = (uint64_t)atomic_fetch_add_explicit(&control->references, 0,
            memory_order_relaxed);
    return 0;
}

int
wl_evaluation_control_test_seed_references(wl_evaluation_control_t *control,
    uint64_t value, uint64_t *saved)
{
    if (!control || !saved || !value || value > UINT32_MAX) return EINVAL;
    *saved = (uint64_t)atomic_exchange_explicit(&control->references, value,
            memory_order_relaxed);
    return 0;
}

/* Accelerate a reachable accounting history without changing the active
 * generation, owner, stop, report, reference count or accounting disposition. */
int
wl_evaluation_control_test_seed_active_consumed(
    wl_evaluation_control_t *control,
    const void *owner, uint64_t id, uint64_t value)
{
    if (!control || !owner || !id) return EINVAL;
    wl_mutex_lock(&control->mutex);
    int rc = control->owner != owner || !control->active
        || control->attempt_id != id || control->attempt_limit
        || control->accounting_error ||
        control->stop != WL_EVALUATION_CONTROL_NONE
        || value < control->consumed ? EINVAL : 0;
    if (!rc) control->consumed = value;
    wl_mutex_unlock(&control->mutex);
    return rc;
}

int
wl_evaluation_control_test_seed_attempt_id(wl_evaluation_control_t *control,
    const void *owner, uint64_t value)
{
    if (!control || !owner)
        return EINVAL;
    wl_mutex_lock(&control->mutex);
    int rc = control->owner != owner ? EINVAL : control->active ? EBUSY
        : value < control->attempt_id ? EINVAL : 0;
    if (rc == 0)
        control->attempt_id = value;
    wl_mutex_unlock(&control->mutex);
    return rc;
}
#endif

static int
wl_evaluation_control_charge_locked(wl_evaluation_control_t *control,
    uint64_t work)
{
    int rc = 0;
#ifdef WL_OBSERVATION_METER
    WL_OBSERVATION_METER_MARK_INNER();
    wl_observation_meter_in_charge = 1;
#endif
    if (!control->active) {
        rc = EINVAL;
    } else if (control->accounting_error) {
        rc = control->accounting_error;
    } else if (control->stop != WL_EVALUATION_CONTROL_NONE) {
        rc = control->stop;
    } else if (WL_EVALUATION_CONTROL_SAMPLE_CANCEL(control) != 0) {
        control->stop = WL_EVALUATION_CONTROL_CANCELLED;
        rc = control->stop;
    } else if (control->attempt_limit != 0
        && work > control->attempt_limit - control->consumed) {
        control->stop = WL_EVALUATION_CONTROL_WORK_LIMIT;
        rc = control->stop;
    } else if (work > UINT64_MAX - control->consumed) {
        control->accounting_error = EOVERFLOW;
        rc = EOVERFLOW;
    } else {
        control->consumed += work;
        WL_RECEIPT_PAY(control, work);
    }
#ifdef WL_OBSERVATION_METER
    wl_observation_meter_in_charge = 0;
#endif
    return rc;
}

int
wl_evaluation_control_charge(wl_evaluation_control_t *control,
    uint64_t work)
{
    WL_OBSERVATION_METER_MARK();
    if (!control)
        return EINVAL;
    wl_mutex_lock(&control->mutex);
    int rc = wl_evaluation_control_charge_locked(control, work);
    wl_mutex_unlock(&control->mutex);
    return rc;
}

int
wl_evaluation_control_host_failure_original(wl_evaluation_control_t *control,
    const void *owner, uint64_t id, int error, int *original)
{
    if (!control || !owner || !id || (error != EOVERFLOW && error != ENOMEM &&
        error != WL_EVALUATION_CONTROL_CANCELLED &&
        error != WL_EVALUATION_CONTROL_WORK_LIMIT)) return EINVAL;
    if (wl_mutex_lock(&control->mutex)) return EIO;
    int rc = 0;
    if (control->source_bank_class || control->owner != owner ||
        !control->active || control->attempt_id != id)
        rc = EBUSY;
    else if (!control->accounting_error && !control->stop) {
        if (error > 0) control->accounting_error = error;
        else control->stop = (wl_evaluation_control_stop_t)error;
    }
    if (!rc && original) {
        *original =
            control->accounting_error ? control->accounting_error :
            (int)control->stop;
    }
    if (wl_mutex_unlock(&control->mutex)) abort();
    return rc;
}

int
wl_evaluation_control_host_failure(wl_evaluation_control_t *control,
    const void *owner, uint64_t id, int error)
{
    return wl_evaluation_control_host_failure_original(control, owner, id,
               error, NULL);
}

/* Host exchange and the interior of a payer lock share these stable
 * attachments. Only the synchronous actor can replace either lexical slot. */
static wl_evaluation_control_t *
wl_evaluation_control_extrema_sample_host_peers(
    const wl_evaluation_control_extrema_grant_t *host)
{
#ifndef WL_OBSERVATION_METER
    /* Observation-only: outside meter builds every caller in this file
     * discards the result, and every effect is a discarded neutral read. */
    (void)host;
    return NULL;
#else
    wl_evaluation_control_t *source =
        host->host_source ? *host->host_source : NULL;
    if (source && *host->host_source_id &&
        wl_evaluation_control_active_attempt_id(source) ==
        *host->host_source_id)
        WL_EVALUATION_CONTROL_NEUTRAL_READ(source);
    else source = NULL;
    wl_evaluation_control_t *financial =
        host->financial_slot ? *host->financial_slot : host->financial;
    if (financial) WL_EVALUATION_CONTROL_NEUTRAL_READ(financial);
    WL_EVALUATION_CONTROL_NEUTRAL_READ(host->grant);
    if (wl_evaluation_control_active_attempt_id(host->original) ==
        host->original_id)
        WL_EVALUATION_CONTROL_NEUTRAL_READ(host->original);
    if (source) WL_EVALUATION_CONTROL_NEUTRAL_READ(source);
    return source;
#endif
}

/* The actor may charge the issued Native or its lexical Source during a
 * framed request. Both slots remain attached until the synchronous return. */
static const wl_evaluation_control_extrema_outer_native_t *
wl_evaluation_control_extrema_outer_payer(
    const wl_evaluation_control_t *control, uint64_t id)
{
    const wl_evaluation_control_extrema_outer_native_t *outer =
        wl_evaluation_control_extrema_outer_native;
    if (!outer) return NULL;
    if (outer->native == control && outer->native_id == id) return outer;
    const wl_evaluation_control_extrema_bridge_t *bridge =
        wl_evaluation_control_extrema_bridge;
    return bridge && bridge->original == outer->original &&
           bridge->original_id == outer->original_id &&
           *bridge->source == control && *bridge->id == id ? outer : NULL;
}

/* The mutex already proved the exact, still-active generation.
 * Match observe_attempt's priority without releasing that generation. */
static int
wl_evaluation_control_observe_locked(wl_evaluation_control_t *control)
{
    if (control->accounting_error) return control->accounting_error;
    if (!control->stop && WL_EVALUATION_CONTROL_SAMPLE_CANCEL(control))
        control->stop = WL_EVALUATION_CONTROL_CANCELLED;
    return control->stop;
}

static int
wl_evaluation_control_extrema_attempt(wl_evaluation_control_t *control,
    uint64_t expected_attempt_id, uint64_t work, bool observe)
{
    bool recursive = wl_evaluation_control_extrema_recursive_host &&
        wl_evaluation_control_extrema_recursive_progress(control,
            expected_attempt_id);
    const wl_evaluation_control_extrema_outer_native_t *outer = !recursive &&
        wl_evaluation_control_extrema_outer_native
        ? wl_evaluation_control_extrema_outer_payer(control,
            expected_attempt_id) : NULL;
    if (outer) wl_evaluation_control_extrema_bridge_cut(outer->original,
            outer->original_id);
    wl_mutex_lock(&control->mutex);
    if (recursive) wl_evaluation_control_extrema_sample_host_peers(
            wl_evaluation_control_extrema_recursive_host);
    if (outer) wl_evaluation_control_extrema_bridge_cut(outer->original,
            outer->original_id);
    int rc = EINVAL;
    if (control->active && control->attempt_id == expected_attempt_id)
        rc = observe ? wl_evaluation_control_observe_locked(control)
                     : wl_evaluation_control_charge_locked(control, work);
    if (recursive && control->active &&
        control->attempt_id == expected_attempt_id)
        WL_EVALUATION_CONTROL_NEUTRAL_READ(control);
    if (recursive) wl_evaluation_control_extrema_sample_host_peers(
            wl_evaluation_control_extrema_recursive_host);
    if (outer) wl_evaluation_control_extrema_bridge_cut(outer->original,
            outer->original_id);
    wl_mutex_unlock(&control->mutex);
    if (recursive) (void)wl_evaluation_control_extrema_recursive_progress(
            control, expected_attempt_id);
    return rc;
}

int
wl_evaluation_control_charge_attempt(wl_evaluation_control_t *control,
    uint64_t expected_attempt_id, uint64_t work)
{
    WL_OBSERVATION_METER_MARK();
    if (!control || !expected_attempt_id) return EINVAL;
    if (wl_evaluation_control_extrema_recursive_host ||
        wl_evaluation_control_extrema_outer_native)
        return wl_evaluation_control_extrema_attempt(control,
                   expected_attempt_id, work, false);

    wl_mutex_lock(&control->mutex);
    int rc = control->active && control->attempt_id == expected_attempt_id
        ? wl_evaluation_control_charge_locked(control, work) : EINVAL;
    wl_mutex_unlock(&control->mutex);
    return rc;
}

/* With work zero, neither unsigned excess check can refuse and the consumed
 * store would keep the same value under this mutex. Preserve the exact
 * generation, accounting-error and sticky-stop order before sampling. */
int
wl_evaluation_control_observe_attempt(wl_evaluation_control_t *control,
    uint64_t expected_attempt_id)
{
    WL_OBSERVATION_METER_MARK();
    if (!control || !expected_attempt_id) return EINVAL;
    if (wl_evaluation_control_extrema_recursive_host ||
        wl_evaluation_control_extrema_outer_native)
        return wl_evaluation_control_extrema_attempt(control,
                   expected_attempt_id, 0, true);

    wl_mutex_lock(&control->mutex);
    int rc = control->active && control->attempt_id == expected_attempt_id
        ? wl_evaluation_control_observe_locked(control) : EINVAL;
    wl_mutex_unlock(&control->mutex);
    return rc;
}

#ifdef WL_SESSION_TEST_HOOKS
unsigned wl_evaluation_control_test_registration_cancel_at;
unsigned wl_evaluation_control_test_registration_samples;
unsigned wl_evaluation_control_test_registration_stops;
#endif

int
wl_evaluation_control_held_sample(wl_evaluation_control_t *control, uint64_t id)
{
    if (!id || wl_evaluation_control_active_attempt_id(control) != id)
        return EINVAL;
    if (!WL_EVALUATION_CONTROL_SAMPLE_CANCEL(control)) return 0;
    return wl_evaluation_control_observe_attempt(control, id);
}

#ifdef WL_SESSION_TEST_HOOKS
static WL_EVALUATION_CONTROL_SOURCE_THREAD_LOCAL uint64_t wl_held_samples;
static WL_EVALUATION_CONTROL_SOURCE_THREAD_LOCAL const wl_evaluation_control_t *
    wl_held_watch_control;
static WL_EVALUATION_CONTROL_SOURCE_THREAD_LOCAL uint64_t wl_held_watch_id;
static WL_EVALUATION_CONTROL_SOURCE_THREAD_LOCAL uint64_t wl_held_watch_samples;

void
wl_evaluation_control_test_watch_held(const wl_evaluation_control_t *control,
    uint64_t id)
{
    wl_held_watch_control = control;
    wl_held_watch_id = id;
    wl_held_watch_samples = 0;
}

uint64_t
wl_evaluation_control_test_watched_held_samples(void)
{
    return wl_held_watch_samples;
}

static WL_EVALUATION_CONTROL_SOURCE_THREAD_LOCAL uint64_t
    wl_join_original_samples;

uint64_t
wl_evaluation_control_test_join_original_samples(void)
{
    return wl_join_original_samples;
}

uint64_t
wl_evaluation_control_test_held_samples(void)
{
    return wl_held_samples;
}
#endif

void
wl_evaluation_control_held_progress(wl_evaluation_control_t *control,
    uint64_t id)
{
    if (!id || wl_evaluation_control_active_attempt_id(control) != id) return;
    /* Keep the actual cancellation read even in optimized non-meter builds.
     * Reset is excluded until FINISH. Registration latches a pending stop.
     * Terminal reads after that decision cannot change the disposition. */
    volatile uint64_t observed = WL_EVALUATION_CONTROL_SAMPLE_CANCEL(control);
    (void)observed;
#ifdef WL_SESSION_TEST_HOOKS
    ++wl_held_samples;
    if (control == wl_held_watch_control && id == wl_held_watch_id)
        ++wl_held_watch_samples;
#endif
}

/* Borrowed only across the synchronous constructor or destructor.
 * An inner backend call shadows the outer borrow even when uncontrolled. */
static WL_EVALUATION_CONTROL_SOURCE_THREAD_LOCAL const
wl_evaluation_control_lexical_finance_birth_result_t *
    wl_evaluation_control_lifecycle;

const wl_evaluation_control_lexical_finance_birth_result_t *
wl_evaluation_control_lifecycle_exchange(
    const wl_evaluation_control_lexical_finance_birth_result_t *next)
{
    const wl_evaluation_control_lexical_finance_birth_result_t *previous =
        wl_evaluation_control_lifecycle;
    wl_evaluation_control_lifecycle = next;
    return previous;
}

void
wl_evaluation_control_lifecycle_progress(void)
{
    const wl_evaluation_control_lexical_finance_birth_result_t *owner =
        wl_evaluation_control_lifecycle;
    if (owner) wl_evaluation_control_held_progress(owner->control, owner->id);
}

/* The Original can coexist with a Native or Source child. Keep their
 * observations separate even when the numeric generation is identical. */
void
wl_evaluation_control_join_original_progress(wl_evaluation_control_t *control,
    uint64_t id)
{
    if (!id || wl_evaluation_control_active_attempt_id(control) != id) return;
    volatile uint64_t observed = WL_EVALUATION_CONTROL_SAMPLE_CANCEL(control);
    (void)observed;
#ifdef WL_SESSION_TEST_HOOKS
    ++wl_join_original_samples;
#endif
}

/* Registration is synchronous and the caller exclusively holds this
 * generation until return. Only cancellation can race it. Sample even
 * after a sticky stop, which observe_locked alone would short-circuit. */
void
wl_evaluation_control_registration_sample(wl_evaluation_control_t *control,
    uint64_t id)
{
    if (!id || wl_evaluation_control_active_attempt_id(control) != id) return;
#ifdef WL_SESSION_TEST_HOOKS
    if (wl_evaluation_control_test_registration_cancel_at &&
        wl_evaluation_control_test_registration_samples + 1 ==
        wl_evaluation_control_test_registration_cancel_at)
        wl_evaluation_control_request_cancel(control);
#endif
    bool cancelled = WL_EVALUATION_CONTROL_SAMPLE_CANCEL(control) != 0;
#ifdef WL_SESSION_TEST_HOOKS
    if (wl_evaluation_control_test_registration_cancel_at) {
        ++wl_evaluation_control_test_registration_samples;
        if (cancelled) ++wl_evaluation_control_test_registration_stops;
    }
#endif
    if (cancelled) (void)wl_evaluation_control_observe_attempt(control, id);
}

static bool
wl_evaluation_control_is_stop(int status)
{
    return status == WL_EVALUATION_CONTROL_CANCELLED
           || status == WL_EVALUATION_CONTROL_WORK_LIMIT;
}

int
wl_evaluation_control_finish(wl_evaluation_control_t *control,
    const void *owner, int execution_status, int cleanup_status)
{
    if (!control || !owner)
        return EINVAL;
    wl_mutex_lock(&control->mutex);
    if (control->owner != owner || !control->active) {
        wl_mutex_unlock(&control->mutex);
        return EINVAL;
    }
    if (wl_evaluation_control_is_stop(execution_status)) {
        if (control->stop == WL_EVALUATION_CONTROL_NONE)
            control->stop = (wl_evaluation_control_stop_t)execution_status;
        execution_status = 0;
    }
    if (execution_status == 0)
        execution_status = control->accounting_error;
    int result = execution_status != 0 ? execution_status
        : cleanup_status != 0 ? cleanup_status : (int)control->stop;
    control->completed = (wl_evaluation_control_report_t){
        .attempt_id = control->attempt_id,
        .limit = control->attempt_limit,
        .consumed = control->consumed,
        .stop_reason = control->stop,
        .execution_status = execution_status,
        .cleanup_status = cleanup_status,
        .result = result,
    };
    wl_evaluation_control_extrema_outer_native_finish(control,
        control->attempt_id);
    /* The report is fixed. Sample the retiring generation before its
     * active ID disappears, without changing that report or its debit. */
    WL_EVALUATION_CONTROL_NEUTRAL_READ(control);
    WL_RECEIPT_FINISH(control);
    control->active = false;
    (void)atomic_exchange_explicit(&control->active_attempt_id, 0,
        memory_order_release);
    wl_mutex_unlock(&control->mutex);
    return result;
}

int
wl_evaluation_control_finish_observe_parent(
    wl_evaluation_control_t *grant, const void *owner, uint64_t grant_id,
    const wl_evaluation_control_extrema_parent_t *parent)
{
    if (!grant || !owner || !grant_id || !parent || !parent->original ||
        parent->original == grant || !parent->original_id) return EINVAL;
    wl_mutex_lock(&grant->mutex);
    if (grant->source_bank_class || grant->owner != owner || !grant->active
        || grant->attempt_id != grant_id) {
        wl_mutex_unlock(&grant->mutex);
        return EINVAL;
    }
    /* Private grant before Original. This observation cannot change the
     * grant's report. Original's charge kernel never enters a grant lock. */
    wl_evaluation_control_extrema_parent_cut(parent);
    int execution_status = grant->accounting_error;
    int result = execution_status ? execution_status : (int)grant->stop;
    grant->completed = (wl_evaluation_control_report_t){
        .attempt_id = grant_id, .limit = grant->attempt_limit,
        .consumed = grant->consumed, .stop_reason = grant->stop,
        .execution_status = execution_status, .cleanup_status = 0,
        .result = result
    };
    wl_evaluation_control_extrema_outer_native_finish(grant, grant_id);
    WL_RECEIPT_FINISH(grant);
    grant->active = false;
    (void)atomic_exchange_explicit(&grant->active_attempt_id, 0,
        memory_order_release);
    wl_mutex_unlock(&grant->mutex);
    if (wl_evaluation_control_extrema_bridge)
        wl_evaluation_control_extrema_bridge_cut(parent->original,
            parent->original_id);
    return result;
}

int
wl_evaluation_control_finish_observe_original(
    wl_evaluation_control_t *grant, const void *owner, uint64_t grant_id,
    wl_evaluation_control_t *original, uint64_t original_id)
{
    const wl_evaluation_control_extrema_parent_t parent = {
        .original = original, .original_id = original_id
    };
    return wl_evaluation_control_finish_observe_parent(grant, owner, grant_id,
               &parent);
}

int
wl_evaluation_control_report(wl_evaluation_control_t *control,
    wl_evaluation_control_report_t *out)
{
    if (!control || !out)
        return EINVAL;
    wl_mutex_lock(&control->mutex);
    int rc = control->completed.attempt_id == 0 ? ENOENT : 0;
    if (rc == 0)
        *out = control->completed;
    wl_mutex_unlock(&control->mutex);
    return rc;
}

wl_evaluation_control_completion_generation_t
wl_evaluation_control_completion_generation_observe(
    wl_evaluation_control_t *control,
    uint64_t expected_allocation_identity)
{
    wl_evaluation_control_completion_generation_t out = {.protocol = EINVAL};
    if (!control || !expected_allocation_identity) return out;
    if (wl_mutex_lock(&control->mutex)) {
        out.protocol = EIO;
        return out;
    }
    if (control->identity == expected_allocation_identity) {
        out.active_id = control->active ? control->attempt_id : 0;
        out.completed_id = control->completed.attempt_id;
        out.protocol = out.completed_id ? 0 : ENOENT;
    }
    wl_mutex_unlock(&control->mutex);
    return out;
}

#ifdef WL_SESSION_TEST_HOOKS
void (*wl_evaluation_control_test_finance_birth_claim)(void);
unsigned wl_evaluation_control_test_finance_birth_fail;
wl_evaluation_control_t *wl_evaluation_control_test_last_rebegin;
uint64_t wl_evaluation_control_test_finance_birth_attempt_id;
#endif

static wl_evaluation_control_t *
wl_evaluation_control_lexical_finance_allocate(void)
{
#ifdef WL_SESSION_TEST_HOOKS
    if (wl_evaluation_control_test_finance_birth_fail == 1) {
        wl_evaluation_control_test_finance_birth_fail = 0;
        return NULL;
    }
#endif
    wl_evaluation_control_t *control = calloc(1, sizeof(*control));
    if (!control) return NULL;
#ifdef WL_SESSION_TEST_HOOKS
    if (wl_evaluation_control_test_finance_birth_fail == 2) {
        wl_evaluation_control_test_finance_birth_fail = 0;
        free(control);
        return NULL;
    }
#endif
    if (wl_mutex_init(&control->mutex)) {
        free(control);
        return NULL;
    }
    return control;
}

static wl_evaluation_control_lexical_finance_birth_result_t
wl_evaluation_control_attached_birth_try(uint64_t limit,
    const void *owner, wl_evaluation_control_t *observer, uint64_t observer_id,
    const wl_evaluation_control_extrema_parent_t *parent)
{
    wl_evaluation_control_lexical_finance_birth_result_t out = {0};
    if (!owner) {
        out.protocol = EINVAL; return out;
    }
    const wl_evaluation_control_extrema_outer_native_t *outer =
        wl_evaluation_control_extrema_outer_native;
    bool framed = outer && outer->issuing_owner == owner;
    if (framed) wl_evaluation_control_extrema_bridge_cut(outer->original,
            outer->original_id);
    if (observer) {
        out.protocol = wl_evaluation_control_extrema_grant_charge(observer,
                observer_id, 0);
        if (out.protocol) return out;
    }
    if (parent) wl_evaluation_control_extrema_parent_cut(parent);
    uint64_t identity =
        atomic_load_explicit(&wl_next_evaluation_control_identity,
            memory_order_relaxed);
    if (!identity || identity == UINT64_MAX) {
        out.protocol = EOVERFLOW; return out;
    }
#ifdef WL_SESSION_TEST_HOOKS
    if (wl_evaluation_control_test_finance_birth_claim)
        wl_evaluation_control_test_finance_birth_claim();
#endif
    if (!atomic_compare_exchange_strong_explicit(
            &wl_next_evaluation_control_identity,
            &identity, identity + 1, memory_order_relaxed,
            memory_order_relaxed)) {
        out.protocol = EAGAIN; return out;
    }
    if (framed) wl_evaluation_control_extrema_bridge_cut(outer->original,
            outer->original_id);
    if (observer) {
        out.protocol = wl_evaluation_control_extrema_grant_charge(observer,
                observer_id, 0);
        if (out.protocol) return out;
    }
    if (parent) wl_evaluation_control_extrema_parent_cut(parent);
    wl_evaluation_control_t *control =
        wl_evaluation_control_lexical_finance_allocate();
    if (!control) {
        out.protocol = ENOMEM; return out;
    }
    if (framed) wl_evaluation_control_extrema_bridge_cut(outer->original,
            outer->original_id);
    if (observer) {
        out.protocol = wl_evaluation_control_extrema_grant_charge(observer,
                observer_id, 0);
        if (out.protocol) {
            wl_mutex_destroy(&control->mutex);
            free(control);
            return out;
        }
    }
    /* Both obligations are established here on this fresh allocation:
     * creation and this exact owner's attachment. No borrowed ref is reset. */
    if (parent) wl_evaluation_control_extrema_parent_cut(parent);
    atomic_init(&control->references, 2);
    atomic_init(&control->cancelled, 0);
    atomic_init(&control->active_attempt_id, 0);
    control->owner = owner; control->identity = identity;
    control->configured_limit = limit;
#ifdef WL_SESSION_TEST_HOOKS
    if (wl_evaluation_control_test_finance_birth_attempt_id) {
        uint64_t seed = wl_evaluation_control_test_finance_birth_attempt_id;
        wl_evaluation_control_test_finance_birth_attempt_id = 0;
        if (wl_evaluation_control_test_seed_attempt_id(control, owner, seed))
            abort();
    }
#endif
    if (framed) wl_evaluation_control_extrema_bridge_cut(outer->original,
            outer->original_id);
    if (observer) {
        out.protocol = wl_evaluation_control_extrema_grant_charge(observer,
                observer_id, 0);
    }
    if (observer) (void)wl_evaluation_control_extrema_grant_cut(observer,
            observer_id);
    if (parent) wl_evaluation_control_extrema_parent_cut(parent);
    if (!out.protocol)
        out.protocol = wl_evaluation_control_begin(control, owner);
    if (observer) (void)wl_evaluation_control_extrema_grant_cut(observer,
            observer_id);
    if (framed) wl_evaluation_control_extrema_bridge_cut(outer->original,
            outer->original_id);
    if (!out.protocol && observer) {
        out.protocol = wl_evaluation_control_extrema_grant_charge(observer,
                observer_id, 0);
        if (out.protocol) {
            /* BEGIN succeeded, but the newly issued Native control has not
             * escaped. Settle its zero-consumption generation before release. */
            if (wl_evaluation_control_finish(control, owner, 0, 0)) abort();
        }
    }
    if (out.protocol) {
        /* Fresh private BEGIN cannot have a foreign owner or active attempt.
         * No allocation or association has been published to the caller. */
        control->owner = NULL;
        wl_evaluation_control_release(control);
        wl_evaluation_control_release(control);
        return out;
    }
    if (framed && outer->native == control)
        wl_evaluation_control_extrema_bridge_cut(outer->original,
            outer->original_id);
    if (parent) wl_evaluation_control_extrema_parent_cut(parent);
    out.control = control; out.identity = identity;
    out.id = wl_evaluation_control_active_attempt_id(control);
    return out;
}

/* The captured Source remains independently cancellable while its child Native
 * grant acquires a fresh identity, storage and owner. Neither lock is nested. */
wl_evaluation_control_lexical_finance_birth_result_t
wl_evaluation_control_native_birth_observed(uint64_t limit, const void *owner,
    wl_evaluation_control_t *observer, uint64_t observer_id)
{
    if (!observer || !observer_id)
        return (wl_evaluation_control_lexical_finance_birth_result_t){ .protocol
                                                                           =
                                                                           EINVAL };
    return wl_evaluation_control_attached_birth_try(limit, owner, observer,
               observer_id, NULL);
}

wl_evaluation_control_lexical_finance_birth_result_t
wl_evaluation_control_lexical_finance_birth_observed(uint64_t limit,
    const void *owner,
    wl_evaluation_control_t *observer, uint64_t observer_id)
{
    if (!limit || !observer || !observer_id)
        return (wl_evaluation_control_lexical_finance_birth_result_t){.protocol
                                                                          =
                                                                          EINVAL};
    return wl_evaluation_control_attached_birth_try(limit, owner, observer,
               observer_id, NULL);
}

/* Positive-only fresh Source generation. No existing controller or prior
 * cancellation/report can enter: the pointer stays private until fully born. */
wl_evaluation_control_lexical_finance_birth_result_t
wl_evaluation_control_lexical_finance_fresh_birth_try(uint64_t limit,
    const void *owner)
{
    wl_evaluation_control_lexical_finance_birth_result_t out = {0};
    if (!owner || !limit) {
        out.protocol = EINVAL; return out;
    }
    uint64_t identity =
        atomic_load_explicit(&wl_next_evaluation_control_identity,
            memory_order_relaxed);
    if (!identity || identity == UINT64_MAX) {
        out.protocol = EOVERFLOW; return out;
    }
#ifdef WL_SESSION_TEST_HOOKS
    if (wl_evaluation_control_test_finance_birth_claim)
        wl_evaluation_control_test_finance_birth_claim();
#endif
    if (!atomic_compare_exchange_strong_explicit(
            &wl_next_evaluation_control_identity,
            &identity, identity + 1, memory_order_relaxed,
            memory_order_relaxed)){
        out.protocol = EAGAIN; return out;
    }
    wl_evaluation_control_t *control =
        wl_evaluation_control_lexical_finance_allocate();
    if (!control) {
        out.protocol = ENOMEM; return out;
    }
    atomic_init(&control->references, 2);
    atomic_init(&control->cancelled, 0);
    control->owner = owner;
    control->identity = identity;
    control->source_bank_class = NULL;
    control->attempt_id = 1;
    control->attempt_limit = limit;
    /* The fresh calloc has no stop and no error. */
    control->consumed = 0;
    control->active = true;
    WL_RECEIPT_ISSUE(control);
    /* The fresh attempt is live, still private, and has no previous
     * report. Observe it before initializing the empty report slot. */
    atomic_init(&control->active_attempt_id, 1);
    WL_EVALUATION_CONTROL_NEUTRAL_READ(control);
    control->configured_limit = limit;
    control->completed = (wl_evaluation_control_report_t){
        .attempt_id = 0, .limit = 0, .consumed = 0,
        .stop_reason = WL_EVALUATION_CONTROL_NONE,
        .execution_status = 0, .cleanup_status = 0, .result = 0
    };
    out.control = control; out.identity = identity; out.id = 1;
    return out;
}

wl_evaluation_control_lexical_finance_birth_result_t
wl_evaluation_control_lexical_finance_birth_parent(uint64_t limit,
    const void *owner, const wl_evaluation_control_extrema_parent_t *parent)
{
    if (!limit) {
        wl_evaluation_control_lexical_finance_birth_result_t out = {
            .protocol = EINVAL,
        };
        return out;
    }
    return wl_evaluation_control_attached_birth_try(limit, owner, NULL, 0,
               parent);
}

wl_evaluation_control_lexical_finance_birth_result_t
wl_evaluation_control_lexical_finance_birth_try(uint64_t limit,
    const void *owner)
{
    return wl_evaluation_control_lexical_finance_birth_parent(limit, owner,
               NULL);
}

wl_evaluation_control_lexical_finance_birth_result_t
wl_evaluation_control_private_financier_birth_try(uint64_t limit,
    const void *owner)
{
    return wl_evaluation_control_attached_birth_try(limit, owner, NULL, 0,
               NULL);
}

wl_evaluation_control_lexical_finance_finish_result_t
wl_evaluation_control_lexical_finance_finish_parent(
    wl_evaluation_control_t *control, const void *owner, size_t owner_bytes,
    uint64_t saved_id, uint64_t limit, uint64_t charged,
    const wl_evaluation_control_extrema_parent_t *parent)
{
    wl_evaluation_control_lexical_finance_finish_result_t out = {0};
    out.protocol = EINVAL;
    if (!control || !owner || !owner_bytes || !saved_id || !limit
        || charged > limit) return out;
    if (parent) wl_evaluation_control_extrema_parent_cut(parent);
    uintptr_t c = (uintptr_t)control, o = (uintptr_t)owner;
    if (sizeof(*control) > UINTPTR_MAX - c || owner_bytes > UINTPTR_MAX - o)
        return out;
    if (c < o + owner_bytes && o < c + sizeof(*control)) return out;
    if (parent) wl_evaluation_control_extrema_parent_cut(parent);
    if (wl_mutex_lock(&control->mutex)) {
        out.protocol = EIO; return out;
    }
    uint64_t references = (uint64_t)atomic_fetch_add_explicit(
        &control->references, 0, memory_order_relaxed);
    if (parent) wl_evaluation_control_extrema_parent_cut(parent);
    bool live = parent && control->owner == owner && control->active &&
        control->attempt_id == saved_id;
    if (live) WL_EVALUATION_CONTROL_NEUTRAL_READ(control);
    if (control->source_bank_class || control->owner != owner
        || control->configured_limit != limit ||
        control->attempt_limit != limit)
        goto refused;
    if (parent && wl_evaluation_control_extrema_outer_native)
        wl_evaluation_control_extrema_bridge_cut(parent->original,
            parent->original_id);
    if (control->consumed != charged || control->accounting_error
        || !control->active || control->attempt_id != saved_id
        || wl_evaluation_control_active_attempt_id(control) != saved_id
        || (control->stop != WL_EVALUATION_CONTROL_NONE
        && control->stop != WL_EVALUATION_CONTROL_CANCELLED
        && control->stop != WL_EVALUATION_CONTROL_WORK_LIMIT)) goto refused;
    if (parent) wl_evaluation_control_extrema_parent_cut(parent);
    if (live) WL_EVALUATION_CONTROL_NEUTRAL_READ(control);
    if (references != 2) {
        out.protocol = EBUSY; goto refused;
    }
    /* This is the actual financial commit authorization. No callback,
     * unlock, new controller or ref handoff separates it from completion. */
    if (parent) wl_evaluation_control_extrema_parent_cut(parent);
    out.checkpoint_result = wl_evaluation_control_charge_locked(control, 0);
    if (parent && wl_evaluation_control_extrema_outer_native)
        wl_evaluation_control_extrema_bridge_cut(parent->original,
            parent->original_id);
    out.result = (int)control->stop;
    control->completed = (wl_evaluation_control_report_t){
        .attempt_id = control->attempt_id, .limit = control->attempt_limit,
        .consumed = control->consumed, .stop_reason = control->stop,
        .execution_status = 0, .cleanup_status = 0, .result = out.result,
    };
    if (parent) wl_evaluation_control_extrema_parent_cut(parent);
    WL_EVALUATION_CONTROL_NEUTRAL_READ(control);
    WL_RECEIPT_FINISH(control);
    control->active = false;
    uint64_t previous = (uint64_t)atomic_exchange_explicit(
        &control->active_attempt_id, 0, memory_order_release);
    if (previous != saved_id || control->completed.attempt_id != saved_id
        || control->completed.limit != limit ||
        control->completed.consumed != charged
        || control->completed.execution_status ||
        control->completed.cleanup_status
        || control->completed.stop_reason != out.result
        || control->completed.result != out.result
        || out.checkpoint_result != out.result) abort();
    if (parent) wl_evaluation_control_extrema_parent_cut(parent);
    out.report = control->completed; out.finished = true; out.protocol = 0;
refused:
    if (parent) wl_evaluation_control_extrema_parent_cut(parent);
    if (wl_mutex_unlock(&control->mutex)) abort();
    return out;
}

wl_evaluation_control_lexical_finance_finish_result_t
wl_evaluation_control_lexical_finance_finish_owned(
    wl_evaluation_control_t *control, const void *owner, size_t owner_bytes,
    uint64_t saved_id, uint64_t limit, uint64_t charged)
{
    return wl_evaluation_control_lexical_finance_finish_parent(control, owner,
               owner_bytes, saved_id, limit, charged, NULL);
}

static wl_evaluation_control_lexical_finance_result_t
wl_evaluation_control_lexical_finance_seal(
    wl_evaluation_control_t *control,
    const void *owner, size_t owner_bytes, uint64_t id, uint64_t limit,
    uint64_t charged, bool predispatch, int partial_stop,
    const void *park_owner, bool *parked,
    const wl_evaluation_control_held_t *held)
{
    wl_evaluation_control_lexical_finance_result_t out = {.protocol = EINVAL};
    if (parked) *parked = false;
    uintptr_t c = (uintptr_t)control, o = (uintptr_t)owner;
    if ((parked && !park_owner) || park_owner == owner || !control || !owner ||
        !owner_bytes || !id ||
        (predispatch ? charged != 0 : !partial_stop && charged == 0 &&
        (!park_owner || parked)) ||
        charged > limit
        || sizeof(*control) > UINTPTR_MAX - c || owner_bytes > UINTPTR_MAX - o
        || (c < o + owner_bytes && o < c + sizeof(*control))) return out;
    if (held) wl_evaluation_control_held_progress(held->grant, held->id);
    if (wl_mutex_lock(&control->mutex)) {
        out.protocol = EIO;
        return out;
    }
    uint64_t refs = atomic_load_explicit(&control->references,
            memory_order_relaxed);
    if (!control->source_bank_class && control->owner == owner &&
        control->active && control->attempt_id == id &&
        wl_evaluation_control_active_attempt_id(control) == id &&
        control->configured_limit == limit && control->attempt_limit == limit &&
        control->consumed == charged && !control->accounting_error &&
        (!partial_stop || (int)control->stop == partial_stop) &&
        refs >= 2) {
        if (held) wl_evaluation_control_held_progress(held->grant, held->id);
        if (predispatch) {
            out.checkpoint_result = wl_evaluation_control_charge_locked(control,
                    0);
            if (!out.checkpoint_result && refs == 2) {
                out.protocol = 0;
                if (wl_mutex_unlock(&control->mutex)) abort();
                return out;
            }
        }
        /* FINISH observes the recorded stop. A newly requested cancellation
         * belongs to the next attempt if another reference survives. */
        out.result = (int)control->stop;
        control->completed = (wl_evaluation_control_report_t){
            .attempt_id = id, .limit = limit, .consumed = charged,
            .stop_reason = control->stop, .result = out.result
        };
        out.report = control->completed;
        WL_RECEIPT_FINISH(control);
        control->active = false;
        (void)atomic_exchange_explicit(&control->active_attempt_id, 0,
            memory_order_release);
        /* A separately provisioned mandatory reserve always returns to its
        * stable slot. Reissue checks the completed generation and refs. */
        bool keep = park_owner && (!parked || (refs == 2 && !out.result &&
            id <= UINT64_MAX / 2 &&
            !atomic_load_explicit(&control->cancelled, memory_order_relaxed)));
        control->owner = keep ? park_owner : NULL;
        if (parked) *parked = keep;
        out.closed = true;
        out.report_valid = true;
        out.protocol = 0;
    }
    if (held) wl_evaluation_control_held_progress(held->grant, held->id);
    if (wl_mutex_unlock(&control->mutex)) abort();
    if (out.closed && (!park_owner || (parked && !*parked))) {
        if (held) wl_evaluation_control_held_progress(held->grant, held->id);
        wl_evaluation_control_release(control);
        wl_evaluation_control_release(control);
    }
    return out;
}

wl_evaluation_control_lexical_finance_result_t
wl_evaluation_control_lexical_finance_seal_paid(
    wl_evaluation_control_t *control,
    const void *owner, size_t owner_bytes, uint64_t id, uint64_t limit,
    uint64_t charged)
{
    return wl_evaluation_control_lexical_finance_seal(control, owner,
               owner_bytes,
               id, limit, charged, false, 0, NULL, NULL, NULL);
}

wl_evaluation_control_lexical_finance_result_t
wl_evaluation_control_lexical_finance_predispatch_owned(
    wl_evaluation_control_t *control, const void *owner, size_t owner_bytes,
    uint64_t id, uint64_t limit)
{
    return wl_evaluation_control_lexical_finance_seal(control, owner,
               owner_bytes,
               id, limit, 0, true, 0, NULL, NULL, NULL);

}

wl_evaluation_control_lexical_finance_result_t
wl_evaluation_control_lexical_finance_park_paid(
    wl_evaluation_control_t *control,
    const void *owner, size_t owner_bytes, uint64_t id, uint64_t limit,
    uint64_t charged, const void *park_owner, bool *parked)
{
    if (park_owner && !parked)
        return (wl_evaluation_control_lexical_finance_result_t){.protocol =
                                                                    EINVAL};
    return wl_evaluation_control_lexical_finance_seal(control, owner,
               owner_bytes,
               id, limit, charged, false, 0, park_owner, parked, NULL);
}

wl_evaluation_control_lexical_finance_result_t
wl_evaluation_control_lexical_finance_return_reserve(
    wl_evaluation_control_t *control, const void *owner, size_t bytes,
    uint64_t id, uint64_t limit, uint64_t charged, int stop,
    const void *reserve_owner)
{
    if (!reserve_owner || (stop && !wl_evaluation_control_is_stop(stop)))
        return (wl_evaluation_control_lexical_finance_result_t){.protocol =
                                                                    EINVAL};
    return wl_evaluation_control_lexical_finance_seal(control, owner, bytes,
               id, limit, charged, false, stop, reserve_owner, NULL, NULL);
}

wl_evaluation_control_lexical_finance_result_t
wl_evaluation_control_lexical_finance_predispatch_refused(
    wl_evaluation_control_t *control,
    const void *owner, size_t owner_bytes, uint64_t id, uint64_t limit,
    uint64_t charged, int stop)
{
    return wl_evaluation_control_lexical_finance_predispatch_refused_held(
        control, owner, owner_bytes, id, limit, charged, stop, NULL);
}

wl_evaluation_control_lexical_finance_result_t
wl_evaluation_control_lexical_finance_predispatch_refused_held(
    wl_evaluation_control_t *control,
    const void *owner, size_t owner_bytes, uint64_t id, uint64_t limit,
    uint64_t charged, int stop, const wl_evaluation_control_held_t *held)
{
    if (!wl_evaluation_control_is_stop(stop))
        return (wl_evaluation_control_lexical_finance_result_t){.protocol =
                                                                    EINVAL};
    return wl_evaluation_control_lexical_finance_seal(control, owner,
               owner_bytes,
               id, limit, charged, false, stop, NULL, NULL, held);
}

#ifdef WL_SESSION_TEST_HOOKS
void (*wl_evaluation_control_test_status_close_paid)(
    wl_evaluation_control_t *, uint64_t, uint64_t);
#endif

wl_evaluation_control_lexical_finance_result_t
wl_evaluation_control_lexical_finance_retire_status(
    wl_evaluation_control_t *control, const void *owner, size_t owner_bytes,
    uint64_t saved_id, uint64_t limit, uint64_t charged, uint64_t work,
    wl_evaluation_control_t *original, uint64_t original_id, bool *observed)
{
    if (!control || !owner || !owner_bytes || !saved_id || !limit
        || charged > limit || work > limit - charged
        || work > WL_EVALUATION_CONTROL_QUANTUM)
        return (wl_evaluation_control_lexical_finance_result_t){
                   .protocol = EINVAL
        };
    if (!work) {
        /* The additive paid completion uses the lexically bound Session
         * record from its actual constructor. The general API verifies
         * disjoint caller storage before it acquires the mutex. */
        uintptr_t c = (uintptr_t)control, o = (uintptr_t)owner;
        if (sizeof(*control) > UINTPTR_MAX - c
            || owner_bytes > UINTPTR_MAX - o
            || (c < o + owner_bytes && o < c + sizeof(*control)))
            return (wl_evaluation_control_lexical_finance_result_t){
                       .protocol = EINVAL
            };
    }
    if (wl_mutex_lock(&control->mutex))
        return (wl_evaluation_control_lexical_finance_result_t){
                   .protocol = EIO
        };
    int protocol = EINVAL;
    uint64_t references = (uint64_t)atomic_fetch_add_explicit(
        &control->references, 0, memory_order_relaxed);
    if (control->source_bank_class || control->owner != owner
        || !control->active || control->attempt_id != saved_id
        || wl_evaluation_control_active_attempt_id(control) != saved_id)
        goto refused;
    if (work && references != 2) {
        protocol = EBUSY; goto refused;
    }
    if (work) {
        protocol = wl_evaluation_control_charge_locked(control, 0);
        if (protocol) goto refused;
        protocol = EINVAL;
    }
    if (control->configured_limit != limit || control->attempt_limit != limit
        || control->consumed != charged || control->accounting_error
        || (control->stop != WL_EVALUATION_CONTROL_NONE
        && control->stop != WL_EVALUATION_CONTROL_CANCELLED
        && control->stop != WL_EVALUATION_CONTROL_WORK_LIMIT)) goto refused;
    if (!work && references != 2) {
        protocol = EBUSY; goto refused;
    }
    if (work) {
        protocol = wl_evaluation_control_charge_locked(control, work);
        if (protocol) goto refused;
#ifdef WL_SESSION_TEST_HOOKS
        if (wl_evaluation_control_test_status_close_paid)
            wl_evaluation_control_test_status_close_paid(control, saved_id,
                control->consumed);
#endif
    }
    /* The private caller keeps the creation/attachment pair unexposed
     * through both drops. This is final financial retirement, never a
     * Native handoff or a transferable two-reference permit. */
    int checkpoint = wl_evaluation_control_charge_locked(control, 0);
    int result = (int)control->stop;
    control->completed = (wl_evaluation_control_report_t){
        .attempt_id = control->attempt_id, .limit = control->attempt_limit,
        .consumed = control->consumed, .stop_reason = control->stop,
        .execution_status = 0, .cleanup_status = 0, .result = result,
    };
    WL_RECEIPT_FINISH(control);
    control->active = false;
    uint64_t previous = (uint64_t)atomic_exchange_explicit(
        &control->active_attempt_id, 0, memory_order_release);
    if (previous != saved_id) abort();
    wl_evaluation_control_report_t report = control->completed;
    control->owner = NULL;
    if (wl_mutex_unlock(&control->mutex)) abort();
    /* The Session owns the saved Original and still holds its real public
     * reservation. The finished private controller cannot publish another
     * payment, and its mutex is no longer held across the Original check. */
    if (original && original_id && original != control && observed
        && !result) {
        int stop = wl_evaluation_control_charge_attempt(original, original_id,
                0);
        *observed = stop != EINVAL;
    }
    wl_evaluation_control_release(control);
    wl_evaluation_control_release(control);
    if (observed && *observed)
        (void)wl_evaluation_control_charge_attempt(original, original_id, 0);
    return (wl_evaluation_control_lexical_finance_result_t){
               .result = result, .checkpoint_result = checkpoint,
               .closed = true,
               .report_valid = true, .report = report
    };
refused:
    if (wl_mutex_unlock(&control->mutex)) abort();
    return (wl_evaluation_control_lexical_finance_result_t){.protocol =
                                                                protocol};
}

wl_evaluation_control_lexical_finance_result_t
wl_evaluation_control_lexical_finance_retire_active_owned(
    wl_evaluation_control_t *control, const void *owner, size_t owner_bytes,
    uint64_t saved_id, uint64_t limit, uint64_t charged)
{
    return wl_evaluation_control_lexical_finance_retire_status(
        control, owner, owner_bytes, saved_id, limit, charged, 0, NULL, 0,
        NULL);
}

static int
wl_evaluation_control_lexical_finance_arguments(
    wl_evaluation_control_t *control,
    const wl_evaluation_control_lexical_finance_expectation_t *e)
{
    if (!control || !e) return EINVAL;
    uintptr_t c = (uintptr_t)control, x = (uintptr_t)e;
    if (sizeof(*control) > UINTPTR_MAX - c || sizeof(*e) > UINTPTR_MAX - x)
        return EINVAL;
    uintptr_t ce = c + sizeof(*control), xe = x + sizeof(*e);
    if (c < xe && x < ce) return EINVAL;
    if (!e->owner || !e->scope || !e->owner_bytes || !e->scope_bytes
        || !e->identity || !e->limit || e->charged > e->limit
        || (e->active ? !e->id : e->id != 0)) return EINVAL;
    uintptr_t o = (uintptr_t)e->owner, s = (uintptr_t)e->scope;
    if (e->owner_bytes > UINTPTR_MAX - o || e->scope_bytes > UINTPTR_MAX - s)
        return EINVAL;
    uintptr_t oe = o + e->owner_bytes, se = s + e->scope_bytes;
    if ((c < oe && o < ce) || (c < se && s < ce)
        || (x < oe && o < xe) || (x < se && s < xe) || (o < se && s < oe))
        return EINVAL;
    return 0;
}

/* The actual mutex is held. Read-only even on refusal: in particular there
 * is no charge(0), report rewrite or detach of a different generation. */
static int
wl_evaluation_control_lexical_finance_prove_locked(
    wl_evaluation_control_t *control,
    const wl_evaluation_control_lexical_finance_expectation_t *e)
{
    if (control->identity != e->identity || control->source_bank_class
        || control->owner != e->owner || control->configured_limit != e->limit
        || control->attempt_limit != e->limit || control->consumed != e->charged
        || control->accounting_error || !control->attempt_id
        || (control->stop != WL_EVALUATION_CONTROL_NONE
        && control->stop != WL_EVALUATION_CONTROL_CANCELLED
        && control->stop != WL_EVALUATION_CONTROL_WORK_LIMIT)) return EINVAL;
    if (atomic_fetch_add_explicit(&control->references, 0,
        memory_order_relaxed) != 2) return EBUSY;
    uint64_t active = (uint64_t)atomic_fetch_add_explicit(
        &control->active_attempt_id, 0, memory_order_relaxed);
    if (e->active)
        return control->active && active == e->id &&
               control->attempt_id == e->id ? 0 : EINVAL;
    const wl_evaluation_control_report_t *report = &control->completed;
    return !control->active && !active &&
           report->attempt_id == control->attempt_id
           && report->limit == e->limit && report->consumed == e->charged
           && report->stop_reason == control->stop && !report->execution_status
           && !report->cleanup_status &&
           report->result == (int)control->stop ? 0 : EINVAL;
}

int
wl_evaluation_control_lexical_finance_prove_checked(
    wl_evaluation_control_t *control,
    const wl_evaluation_control_lexical_finance_expectation_t *e)
{
    int rc = wl_evaluation_control_lexical_finance_arguments(control, e);
    if (rc) return rc;
    if (wl_mutex_lock(&control->mutex)) return EIO;
    rc = wl_evaluation_control_lexical_finance_prove_locked(control, e);
    wl_mutex_unlock(&control->mutex);
    return rc;
}

wl_evaluation_control_lexical_finance_result_t
wl_evaluation_control_lexical_finance_close_checked(
    wl_evaluation_control_t *control,
    const wl_evaluation_control_lexical_finance_expectation_t *e)
{
    wl_evaluation_control_lexical_finance_result_t out = {0};
    out.protocol = wl_evaluation_control_lexical_finance_arguments(control, e);
    if (out.protocol) return out;
    if (wl_mutex_lock(&control->mutex)) {
        out.protocol = EIO; return out;
    }
    out.protocol = wl_evaluation_control_lexical_finance_prove_locked(control,
            e);
    if (out.protocol) {
        wl_mutex_unlock(&control->mutex);
        return out;
    }
    if (e->active) {
        /* Exact owner/ref/id proof above precedes this genuine checkpoint.
         * Holding the same mutex makes the saved generation stable; use the
         * real charge kernel directly, never recursively lock charge_attempt.
         * A sticky stop still requires mandatory financial retirement. */
        out.checkpoint_result = wl_evaluation_control_charge_locked(control, 0);
        control->completed = (wl_evaluation_control_report_t){
            .attempt_id = control->attempt_id,
            .limit = control->attempt_limit,
            .consumed = control->consumed,
            .stop_reason = control->stop,
            .execution_status = 0,
            .cleanup_status = 0,
            .result = (int)control->stop,
        };
        WL_RECEIPT_FINISH(control);
        control->active = false;
        (void)atomic_exchange_explicit(&control->active_attempt_id, 0,
            memory_order_release);
    }
    out.report = control->completed; out.report_valid = true;
    out.result = out.report.result;
    control->owner = NULL;
    wl_mutex_unlock(&control->mutex);
    /* The proven private creation+attachment pair cannot race a borrower.
     * These are the real two reference drops, not a replacement allocation. */
    wl_evaluation_control_release(control);
    wl_evaluation_control_release(control);
    out.closed = true;
    return out;
}

/* Sealed financial class: no controller or saved-ID accessor/loan exists.
 * The original/BODY controller APIs retain their monotone ID contract. */
enum { WL_EVALUATION_CONTROL_SOURCE_LANES = 2 };
#define WL_EVALUATION_CONTROL_SOURCE_PHASE_CAPACITY \
        (UINT64_C(3) * WL_EVALUATION_CONTROL_QUANTUM)

/* The Snapshot admission gate invokes the backend before its session scope
 * exists. Only the current lexical action can borrow this OPERATION lane. */
static WL_EVALUATION_CONTROL_SOURCE_THREAD_LOCAL const
wl_evaluation_control_source_context_t *wl_evaluation_control_lexical_action;

/* Identity cookie only, never a TLS BANK/context/control issuer. */
static WL_EVALUATION_CONTROL_SOURCE_THREAD_LOCAL unsigned char
    wl_evaluation_control_source_thread_cookie;
/* Read-only, zero-priced observation while the authentic automatic
 * classifier is running. This entry cannot issue a BANK, grant or payment. */
static WL_EVALUATION_CONTROL_SOURCE_THREAD_LOCAL struct {
    const void *owner;
    wl_evaluation_control_t *control;
    uint64_t id;
} wl_evaluation_control_classifier_observation;
/* Enforced sealed-callback precondition: no nested BANK of any lane. */
static WL_EVALUATION_CONTROL_SOURCE_THREAD_LOCAL bool
    wl_evaluation_control_locked_metadata_action;

typedef enum {
    WL_EVALUATION_CONTROL_SOURCE_REPORT_UNVERIFIED,
    WL_EVALUATION_CONTROL_SOURCE_REPORT_FACTORY,
    WL_EVALUATION_CONTROL_SOURCE_REPORT_VERIFIED,
    WL_EVALUATION_CONTROL_SOURCE_REPORT_FIXED_REARM
} wl_evaluation_control_source_report_status_t;

typedef enum {
    WL_EVALUATION_CONTROL_SOURCE_OBSERVATION_NONE,
    WL_EVALUATION_CONTROL_SOURCE_OBSERVATION_GENERIC,
    WL_EVALUATION_CONTROL_SOURCE_OBSERVATION_ADOPTED,
    WL_EVALUATION_CONTROL_SOURCE_OBSERVATION_UNPAID,
} wl_evaluation_control_source_observation_t;

typedef struct {
    wl_evaluation_control_t *control;
    wl_evaluation_control_source_context_t *context;
    const wl_evaluation_control_source_metadata_preparation_t *
        pending_issued_report;
    wl_evaluation_control_source_context_t *parked_ready;
    uint64_t id;
    uint64_t charged_total;
    bool running;
    bool callback_active;
    wl_evaluation_control_source_report_status_t report_status;
    wl_evaluation_control_source_observation_t observation;
    wl_evaluation_control_source_financial_state_t retained_state;
} wl_evaluation_control_source_lane_state_t;

/* Borrow the BANK-owned lane only while its lock protects a read-only
* callback. The exact admitted context is the lane's existing link. */
static WL_EVALUATION_CONTROL_SOURCE_THREAD_LOCAL
wl_evaluation_control_source_lane_state_t
*wl_evaluation_control_source_ready_proof_lane;
static WL_EVALUATION_CONTROL_SOURCE_THREAD_LOCAL
wl_evaluation_control_extrema_observer_t *wl_evaluation_control_extrema_observer;
static WL_EVALUATION_CONTROL_SOURCE_THREAD_LOCAL
wl_evaluation_control_extrema_grant_t *wl_evaluation_control_extrema_grant;
static WL_EVALUATION_CONTROL_SOURCE_THREAD_LOCAL
const wl_evaluation_control_extrema_grant_t *wl_evaluation_control_extrema_host;

static WL_EVALUATION_CONTROL_SOURCE_THREAD_LOCAL
wl_evaluation_control_extrema_bank_t *wl_evaluation_control_extrema_bank;
#undef WL_EVALUATION_CONTROL_SOURCE_THREAD_LOCAL

bool
wl_evaluation_control_extrema_bind(wl_evaluation_control_extrema_observer_t *o,
    wl_evaluation_control_t *control, uint64_t id,
    void (*sample)(void *, uint64_t), void *caller)
{
    if (o == wl_evaluation_control_extrema_observer) return false;
    o->previous = wl_evaluation_control_extrema_observer;
    o->original = control;
    o->id = id;
    o->issued_context = NULL;
    o->sample = sample;
    o->caller = caller;
    wl_evaluation_control_extrema_observer = o;
    return true;
}

void
wl_evaluation_control_extrema_unbind(
    wl_evaluation_control_extrema_observer_t *o)
{
    if (o != wl_evaluation_control_extrema_observer) abort();
    wl_evaluation_control_extrema_observer = o->previous;
}

/* Used inside an already admitted, non-interruptible owner transfer. The
* synchronous caller holds this financial record and its generation until
* the next safe return. No mutex, callback, debit or settlement here; the
* normal outer observer records the stop after the transfer completes. */
int
wl_evaluation_control_extrema_financial_observe(wl_evaluation_control_t *source,
    const void *owner, uint64_t id)
{
    if (!source || !owner || !id || source->owner != owner ||
        wl_evaluation_control_active_attempt_id(source) != id) return EINVAL;
    return WL_EVALUATION_CONTROL_SAMPLE_CANCEL(source)
           ? WL_EVALUATION_CONTROL_CANCELLED : 0;
}

/* The gateway fixes Native until its synchronous return. Its lexical
 * Source can FINISH and rebegin there. Read its real slot and generation
 * before every borrow; a stopped but still active Source remains observable. */
typedef struct {
    wl_evaluation_control_t *native, *source;
} wl_evaluation_control_gateway_peers_t;

static wl_evaluation_control_gateway_peers_t
wl_evaluation_control_extrema_host_sample(
    const wl_evaluation_control_t *original,
    uint64_t id)
{
    wl_evaluation_control_gateway_peers_t peers = {0};
#ifndef WL_OBSERVATION_METER
    /* Observation-only: every effect is a discarded neutral read. */
    (void)original;
    (void)id;
    return peers;
#else
    const wl_evaluation_control_extrema_grant_t *host =
        wl_evaluation_control_extrema_host;
    if (!host || host->original != original ||
        host->original_id != id) return peers;
    peers.native = host->grant;
    WL_EVALUATION_CONTROL_NEUTRAL_READ(peers.native);
    if (host->host_source) {
        wl_evaluation_control_t *source = *host->host_source;
        uint64_t saved = *host->host_source_id;
        if (source && saved &&
            wl_evaluation_control_active_attempt_id(source) == saved){
            WL_EVALUATION_CONTROL_NEUTRAL_READ(source);
            peers.source = source;
        }
    }
    return peers;
#endif
}

#ifdef WL_OBSERVATION_METER
static void
wl_evaluation_control_extrema_host_tail(
    wl_evaluation_control_gateway_peers_t peers)
{
    if (peers.native) WL_EVALUATION_CONTROL_NEUTRAL_READ(peers.native);
    if (peers.source) WL_EVALUATION_CONTROL_NEUTRAL_READ(peers.source);
}
#endif

/* A gateway retains the public allocation even if its attempt turns over.
 * This read-only checkpoint observes the sticky bit on that allocation.
 * A generation ending between the two reads has already left its interval.
 * All decisions, charges and stop attribution still validate under mutex. */
#ifdef WL_OBSERVATION_METER
static wl_evaluation_control_t *
wl_evaluation_control_extrema_bridge_record_source(
    const wl_evaluation_control_extrema_bridge_t *bridge)
{
    uint64_t saved = *bridge->id;
    if (!saved) return NULL;
    wl_evaluation_control_t *source = *bridge->source;
    if (!source || source->owner != bridge->owner) return NULL;
    /* The registered owner retains this allocation through the packet. A
     * generation mismatch discards the neutral read and the borrowed slot. */
    WL_EVALUATION_CONTROL_NEUTRAL_READ(source);
    if (wl_evaluation_control_active_attempt_id(source) == saved) {
        WL_EVALUATION_CONTROL_NEUTRAL_READ(source);
        return source;
    }
    return NULL;
}
#endif

#ifdef WL_OBSERVATION_METER
static void
wl_evaluation_control_extrema_bridge_source(wl_evaluation_control_t *original,
    uint64_t id)
{
    const wl_evaluation_control_extrema_bridge_t *bridge =
        wl_evaluation_control_extrema_bridge;
    if (bridge && bridge->original == original && bridge->original_id == id)
        (void)wl_evaluation_control_extrema_bridge_record_source(bridge);
}
#endif

static void
wl_evaluation_control_extrema_public_sample(wl_evaluation_control_t *original,
    uint64_t id)
{
#ifndef WL_OBSERVATION_METER
    /* Observation-only: every effect is a discarded neutral read. */
    (void)original;
    (void)id;
    return;
#else
    const wl_evaluation_control_extrema_bridge_t *bridge =
        wl_evaluation_control_extrema_bridge;
    if (bridge && !wl_evaluation_control_extrema_recursive_host &&
        bridge->original == original && bridge->original_id == id) {
        (void)wl_evaluation_control_extrema_bridge_cut(original, id);
        return;
    }
    if (wl_evaluation_control_extrema_outer_native &&
        !wl_evaluation_control_extrema_recursive_host)
        wl_evaluation_control_extrema_outer_native_sample(original, id);
    if (original && id &&
        wl_evaluation_control_active_attempt_id(original) == id)
        WL_EVALUATION_CONTROL_NEUTRAL_READ(original);
#endif
}

const wl_evaluation_control_extrema_bridge_t *
wl_evaluation_control_extrema_bridge_exchange(
    const wl_evaluation_control_extrema_bridge_t *next)
{
    const wl_evaluation_control_extrema_bridge_t *previous =
        wl_evaluation_control_extrema_bridge;
    wl_evaluation_control_extrema_bridge = next;
    return previous;
}

bool
wl_evaluation_control_extrema_bridge_cut(wl_evaluation_control_t *original,
    uint64_t id)
{
#ifndef WL_OBSERVATION_METER
    /* Without the meter only the verdict remains. */
    const wl_evaluation_control_extrema_bridge_t *verdict =
        wl_evaluation_control_extrema_bridge;
    if (!verdict || verdict->original != original ||
        verdict->original_id != id) return false;
    uint64_t verdict_id = *verdict->id;
    wl_evaluation_control_t *verdict_source =
        verdict_id ? *verdict->source : NULL;
    return verdict_source && verdict_source->owner == verdict->owner &&
           wl_evaluation_control_active_attempt_id(verdict_source) ==
           verdict_id;
#else
    const wl_evaluation_control_extrema_bridge_t *bridge =
        wl_evaluation_control_extrema_bridge;
    if (!bridge || bridge->original != original || bridge->original_id != id) {
        wl_evaluation_control_extrema_outer_native_sample(original, id);
        return false;
    }
    wl_evaluation_control_t *native = bridge->native ? *bridge->native : NULL;
    if (native) WL_EVALUATION_CONTROL_NEUTRAL_READ(native);
    /* The scoped frame retains Original. A neutral read may span turnover;
     * only its matching generation contributes to the enclosing interval. */
    WL_EVALUATION_CONTROL_NEUTRAL_READ(original);
    uint64_t source_id = *bridge->id;
    wl_evaluation_control_t *source = source_id ? *bridge->source : NULL;
    if (source) WL_EVALUATION_CONTROL_NEUTRAL_READ(source);
    wl_evaluation_control_t *financial =
        bridge->financial ? *bridge->financial : NULL;
    if (financial) WL_EVALUATION_CONTROL_NEUTRAL_READ(financial);
    if (native) WL_EVALUATION_CONTROL_NEUTRAL_READ(native);
    if (source && source->owner == bridge->owner &&
        wl_evaluation_control_active_attempt_id(source) == source_id)
        WL_EVALUATION_CONTROL_NEUTRAL_READ(source);
    else source = NULL;
    if (financial && *bridge->financial_id &&
        wl_evaluation_control_active_attempt_id(financial) ==
        *bridge->financial_id)
        WL_EVALUATION_CONTROL_NEUTRAL_READ(financial);
    else financial = NULL;
    if (wl_evaluation_control_active_attempt_id(original) == id)
        WL_EVALUATION_CONTROL_NEUTRAL_READ(original);
    if (native) WL_EVALUATION_CONTROL_NEUTRAL_READ(native);
    if (source) WL_EVALUATION_CONTROL_NEUTRAL_READ(source);
    if (financial) WL_EVALUATION_CONTROL_NEUTRAL_READ(financial);
    return source != NULL;
#endif
}

/* A synchronous private financier stays attached to its verified owner.
 * The public allocation is retained throughout the paired observations. */
void
wl_evaluation_control_extrema_bound_companion(wl_evaluation_control_t *source,
    uint64_t source_id, wl_evaluation_control_t *original, uint64_t id)
{
#ifndef WL_OBSERVATION_METER
    /* Observation-only: every effect is a discarded neutral read. */
    (void)source;
    (void)source_id;
    (void)original;
    (void)id;
    return;
#else
    /* SNAPSHOT bind authenticates the allocation and owner. A detach needs
    * an inactive attempt, and BEGIN never reuses an id on that allocation.
    * The saved nonzero id therefore identifies the original attachment. */
    const wl_evaluation_control_extrema_grant_t *host =
        wl_evaluation_control_extrema_host;
    if (host && host == wl_evaluation_control_extrema_recursive_host &&
        host->original == original && host->original_id == id &&
        host->financial_slot && *host->financial_slot == source && source &&
        source_id){
        WL_EVALUATION_CONTROL_NEUTRAL_READ(source);
        if (wl_evaluation_control_active_attempt_id(original) == id)
            WL_EVALUATION_CONTROL_NEUTRAL_READ(original);
        WL_EVALUATION_CONTROL_NEUTRAL_READ(host->grant);
        wl_evaluation_control_t *lexical =
            wl_evaluation_control_extrema_sample_host_peers(host);
        if (source &&
            wl_evaluation_control_active_attempt_id(source) == source_id)
            WL_EVALUATION_CONTROL_NEUTRAL_READ(source);
        if (wl_evaluation_control_active_attempt_id(original) == id)
            WL_EVALUATION_CONTROL_NEUTRAL_READ(original);
        if (lexical) WL_EVALUATION_CONTROL_NEUTRAL_READ(lexical);
        WL_EVALUATION_CONTROL_NEUTRAL_READ(host->grant);
        WL_EVALUATION_CONTROL_NEUTRAL_READ(source);
        return;
    }
    if (!host) {
        if (wl_evaluation_control_extrema_bridge)
            wl_evaluation_control_extrema_bridge_cut(original, id);
        else if (id && wl_evaluation_control_active_attempt_id(original) == id)
            WL_EVALUATION_CONTROL_NEUTRAL_READ(original);
        const wl_evaluation_control_extrema_bank_t *lease =
            wl_evaluation_control_extrema_bank;
        /* MAIN owns its native until synchronous observer registration returns.
         * SNAPSHOT may already have withdrawn the donor from the BANK lease. */
        wl_evaluation_control_t *native = lease && lease->retirement &&
            lease->original.control == original && lease->original.id == id
            ? lease->native : NULL;
        if (wl_evaluation_control_extrema_bridge)
            wl_evaluation_control_extrema_bridge_cut(original, id);
        if (native) WL_EVALUATION_CONTROL_NEUTRAL_READ(native);
        if (source &&
            source_id) WL_EVALUATION_CONTROL_NEUTRAL_READ(source);
        wl_evaluation_control_extrema_public_sample(original, id);
        if (native) WL_EVALUATION_CONTROL_NEUTRAL_READ(native);
        bool funded = source_id &&
            wl_evaluation_control_active_attempt_id(source) == source_id;
        if (funded) WL_EVALUATION_CONTROL_NEUTRAL_READ(source);
        wl_evaluation_control_extrema_public_sample(original, id);
        if (native) WL_EVALUATION_CONTROL_NEUTRAL_READ(native);
        if (funded) WL_EVALUATION_CONTROL_NEUTRAL_READ(source);
        if (wl_evaluation_control_extrema_bridge)
            wl_evaluation_control_extrema_bridge_cut(original, id);
        return;
    }
    wl_evaluation_control_t *native = NULL;
    if (host->original == original && host->original_id == id) {
        native = host->grant;
        WL_EVALUATION_CONTROL_NEUTRAL_READ(native);
    }
    if (wl_evaluation_control_extrema_bridge)
        (void)wl_evaluation_control_extrema_bridge_source(original, id);
    if (source && source_id) WL_EVALUATION_CONTROL_NEUTRAL_READ(source);
    wl_evaluation_control_extrema_public_sample(original, id);
    bool funded = source_id &&
        wl_evaluation_control_active_attempt_id(source) == source_id;
    wl_evaluation_control_t *lexical = NULL;
    if (native && host->host_source) {
        lexical = *host->host_source;
        uint64_t saved = *host->host_source_id;
        if (lexical && saved) {
            WL_EVALUATION_CONTROL_NEUTRAL_READ(lexical);
            if (wl_evaluation_control_active_attempt_id(lexical) !=
                saved) lexical = NULL;
        } else lexical = NULL;
    }
    if (native) WL_EVALUATION_CONTROL_NEUTRAL_READ(native);
    wl_evaluation_control_extrema_public_sample(original, id);
    if (funded) WL_EVALUATION_CONTROL_NEUTRAL_READ(source);
    if (lexical) WL_EVALUATION_CONTROL_NEUTRAL_READ(lexical);
#endif
}

void
wl_evaluation_control_extrema_financial_companion(
    wl_evaluation_control_t *source, const void *owner, uint64_t source_id,
    wl_evaluation_control_t *original, uint64_t id)
{
#ifndef WL_OBSERVATION_METER
    /* Observation-only: every effect is a discarded neutral read. */
    (void)source;
    (void)owner;
    (void)source_id;
    (void)original;
    (void)id;
    return;
#else
    if (!source || !owner || !original || original == source || !id ||
        !source_id || source->owner != owner ||
        wl_evaluation_control_active_attempt_id(source) != source_id) return;
    wl_evaluation_control_extrema_bound_companion(source, source_id, original,
        id);
#endif
}

void
wl_evaluation_control_extrema_parent_cut(
    const wl_evaluation_control_extrema_parent_t *parent)
{
    if (!parent) return;
#ifndef WL_OBSERVATION_METER
    /* Without the meter the companion is empty and the bridge verdicts are
     * discarded; only the unfunded Original progress remains. */
    if (!parent->financial)
        wl_evaluation_control_extrema_original_progress(parent->original,
            parent->original_id);
#else
    if (parent->financial)
        wl_evaluation_control_extrema_bound_companion(parent->financial,
            parent->financial_id, parent->original, parent->original_id);
    else {
        if (wl_evaluation_control_extrema_bridge)
            wl_evaluation_control_extrema_bridge_cut(parent->original,
                parent->original_id);
        wl_evaluation_control_extrema_original_progress(parent->original,
            parent->original_id);
        if (wl_evaluation_control_extrema_bridge)
            wl_evaluation_control_extrema_bridge_cut(parent->original,
                parent->original_id);
    }
#endif
}

/* The caller owns this private payer and the parent belongs to its active
 * public admission. As in private FINISH, only the distinct Original mutex
 * is taken inside the payer mutex. Neither operation invokes a callback. */
int
wl_evaluation_control_extrema_parent_charge(wl_evaluation_control_t *payer,
    uint64_t id, uint64_t work,
    const wl_evaluation_control_extrema_parent_t *parent)
{
    if (payer == parent->original) return EINVAL;
    if (wl_mutex_lock(&payer->mutex)) abort();
    int rc = EINVAL;
    if (payer->active && payer->attempt_id == id) {
        wl_evaluation_control_extrema_parent_cut(parent);
        rc = wl_evaluation_control_charge_locked(payer, work);
        wl_evaluation_control_extrema_parent_cut(parent);
    }
    if (wl_mutex_unlock(&payer->mutex)) abort();
    return rc;
}

int
wl_evaluation_control_extrema_outer_observe(wl_evaluation_control_t *original,
    uint64_t id)
{
    const wl_evaluation_control_extrema_observer_t *observer =
        wl_evaluation_control_extrema_observer;
    if (!observer || observer->original != original || observer->id != id)
        return 0;
    return wl_evaluation_control_extrema_financial_observe(*observer->financial,
               observer->financial_owner, *observer->financial_id);
}

/* Cleanup may continue after a sticky stop. Keep observing the generation
 * while preserving the first refusal and the zero-work accounting result. */
void
wl_evaluation_control_extrema_original_progress(
    wl_evaluation_control_t *control,
    uint64_t id)
{
    const wl_evaluation_control_extrema_grant_t *host =
        wl_evaluation_control_extrema_host;
    wl_evaluation_control_t *native = NULL;
    if (host && host->original == control && host->original_id == id) {
        native = host->grant;
#ifdef WL_OBSERVATION_METER
        WL_EVALUATION_CONTROL_NEUTRAL_READ(native);
#endif
    }
    if (!id || wl_evaluation_control_active_attempt_id(control) != id) return;
    /* Without the meter the bridge verdicts, the host sample and its tail
     * are skipped: they decide nothing. All three cancellation samples
     * remain. */
#ifdef WL_OBSERVATION_METER
    bool bridged = wl_evaluation_control_extrema_bridge &&
        !wl_evaluation_control_extrema_recursive_host;
    if (bridged) (void)wl_evaluation_control_extrema_bridge_cut(control, id);
    else if (wl_evaluation_control_extrema_outer_native &&
        !wl_evaluation_control_extrema_recursive_host)
        wl_evaluation_control_extrema_outer_native_sample(control, id);
#endif
    bool cancelled = WL_EVALUATION_CONTROL_SAMPLE_CANCEL(control) != 0;
    if (!native && !cancelled) return;
#ifdef WL_OBSERVATION_METER
    wl_evaluation_control_gateway_peers_t peers;
#endif
    if (native) {
#ifdef WL_OBSERVATION_METER
        peers = wl_evaluation_control_extrema_host_sample(control, id);
#endif
        if (wl_evaluation_control_active_attempt_id(control) == id &&
            WL_EVALUATION_CONTROL_SAMPLE_CANCEL(control)) cancelled = true;
    }
    if (cancelled) {
        if (wl_mutex_lock(&control->mutex)) abort();
#ifdef WL_OBSERVATION_METER
        if (bridged) (void)wl_evaluation_control_extrema_bridge_cut(control,
                id);
#endif
        if (control->active && control->attempt_id == id &&
            WL_EVALUATION_CONTROL_SAMPLE_CANCEL(control) &&
            !control->stop && !control->accounting_error)
            control->stop = WL_EVALUATION_CONTROL_CANCELLED;
        if (wl_mutex_unlock(&control->mutex)) abort();
    }
#ifdef WL_OBSERVATION_METER
    if (native) wl_evaluation_control_extrema_host_tail(peers);
    wl_evaluation_control_extrema_public_sample(control, id);
#endif
}

/* Only the private financier reports a refusal. Its locked verdict has
 * observe_attempt priority, including accounting errors before sticky stops.
 * Enclosing generations contribute read-only observations. */
int
wl_evaluation_control_extrema_poll_financier(wl_evaluation_control_t *source,
    const void *owner, uint64_t source_id, wl_evaluation_control_t *original,
    uint64_t id)
{
    wl_evaluation_control_extrema_bound_companion(source, source_id, original,
        id);
    if (wl_mutex_lock(&source->mutex)) abort();
    int rc = EINVAL;
    if (source->active && source->owner == owner &&
        source->attempt_id == source_id){
        wl_evaluation_control_extrema_bound_companion(source, source_id,
            original, id);
        rc = wl_evaluation_control_observe_locked(source);
    }
    if (wl_mutex_unlock(&source->mutex)) abort();
    wl_evaluation_control_extrema_bound_companion(source, source_id, original,
        id);
    return rc;
}

/* A saved donor remains allocated until the replacement driver clears its
 * slot before releasing its last reference. A newborn reserve joins only
 * after BEGIN has returned its actual id. No observation uses the transient
 * binding during this exclusive handoff. */
void
wl_evaluation_control_extrema_replacement_cut(
    const wl_evaluation_control_extrema_replacement_t *handoff)
{
    /* Both passes visit the private accounts in the same order. Across the
    * useful interval each private account therefore crosses one pass, even
    * with two separate enclosing Natives. They cannot turn over while the
    * synchronous replacement driver holds their actual enclosing loans. */
    wl_evaluation_control_t *original = handoff->original;
    if (wl_mutex_lock(&original->mutex)) abort();
    bool live = original->active &&
        original->attempt_id == handoff->original_id;
    if (live) WL_EVALUATION_CONTROL_NEUTRAL_READ(original);
    wl_evaluation_control_t *old = handoff->donor, *fresh = handoff->recipient;
    wl_evaluation_control_t *native = handoff->host_native,
        *second = handoff->second_native;
    if (old) WL_EVALUATION_CONTROL_NEUTRAL_READ(old);
    if (fresh) WL_EVALUATION_CONTROL_NEUTRAL_READ(fresh);
    if (native) WL_EVALUATION_CONTROL_NEUTRAL_READ(native);
    if (second) WL_EVALUATION_CONTROL_NEUTRAL_READ(second);
    if (live) WL_EVALUATION_CONTROL_NEUTRAL_READ(original);
    if (old) WL_EVALUATION_CONTROL_NEUTRAL_READ(old);
    if (fresh) WL_EVALUATION_CONTROL_NEUTRAL_READ(fresh);
    if (native) WL_EVALUATION_CONTROL_NEUTRAL_READ(native);
    if (second) WL_EVALUATION_CONTROL_NEUTRAL_READ(second);
    if (live) WL_EVALUATION_CONTROL_NEUTRAL_READ(original);
    if (wl_mutex_unlock(&original->mutex)) abort();
}

/* The reserve already belongs to this synchronous handoff. Observe its
 * real stop and generation under its lock while the donor is still live. */
int
wl_evaluation_control_extrema_replacement_observe(
    const wl_evaluation_control_extrema_replacement_t *handoff)
{
    wl_evaluation_control_t *reserve = handoff->recipient;
    if (!reserve || !handoff->recipient_id) return EINVAL;
    if (wl_mutex_lock(&reserve->mutex)) abort();
    wl_evaluation_control_extrema_replacement_cut(handoff);
    int rc = reserve->active && reserve->attempt_id == handoff->recipient_id
        ? wl_evaluation_control_observe_locked(reserve) : EINVAL;
    if (wl_mutex_unlock(&reserve->mutex)) abort();
    wl_evaluation_control_extrema_replacement_cut(handoff);
    return rc;
}

/* Record only the verified private stop, under the public owner's original
 * generation. A successor is never sampled or marked. */
int
wl_evaluation_control_extrema_replacement_mark_original(
    const wl_evaluation_control_extrema_replacement_t *handoff,
    const void *owner, int stopped)
{
    wl_evaluation_control_t *original = handoff->original;
    if (stopped != WL_EVALUATION_CONTROL_CANCELLED &&
        stopped != WL_EVALUATION_CONTROL_WORK_LIMIT) return EINVAL;
    if (wl_mutex_lock(&original->mutex)) return EIO;
    int rc = 0;
    if (original->source_bank_class || original->owner != owner
        || !original->active || original->attempt_id != handoff->original_id) {
        rc = EBUSY;
    } else {
        WL_EVALUATION_CONTROL_NEUTRAL_READ(original);
        if (handoff->host_native)
            WL_EVALUATION_CONTROL_NEUTRAL_READ(handoff->host_native);
        if (handoff->second_native)
            WL_EVALUATION_CONTROL_NEUTRAL_READ(handoff->second_native);
        WL_EVALUATION_CONTROL_NEUTRAL_READ(handoff->donor);
        WL_EVALUATION_CONTROL_NEUTRAL_READ(handoff->recipient);
        if (!original->accounting_error && !original->stop)
            original->stop = (wl_evaluation_control_stop_t)stopped;
        WL_EVALUATION_CONTROL_NEUTRAL_READ(original);
    }
    if (wl_mutex_unlock(&original->mutex)) abort();
    return rc;
}

/* The stopped donor remains owned until this sealed report is read. */
int
wl_evaluation_control_extrema_replacement_report(
    const wl_evaluation_control_extrema_replacement_t *handoff,
    wl_evaluation_control_t *old, const void *owner,
    wl_evaluation_control_report_t *report)
{
    if (wl_mutex_lock(&old->mutex)) return EIO;
    int rc = old->source_bank_class || old->owner != owner ? EINVAL :
        old->active || old->attempt_id != handoff->donor_id
        || old->completed.attempt_id != handoff->donor_id ? EBUSY : 0;
    wl_evaluation_control_extrema_replacement_cut(handoff);
    if (!rc) *report = old->completed;
    if (wl_mutex_unlock(&old->mutex)) abort();
    return rc;
}

void
wl_evaluation_control_extrema_replacement_release(
    const wl_evaluation_control_extrema_replacement_t *handoff,
    wl_evaluation_control_t *old)
{
    if (atomic_fetch_sub_explicit(&old->references, 1,
        memory_order_release) == 1){
        (void)atomic_fetch_add_explicit(&old->references, 0,
            memory_order_acquire);
        wl_evaluation_control_extrema_replacement_cut(handoff);
        wl_mutex_destroy(&old->mutex);
        free(old);
    }
}

/* FINISH leaves both actual old references owned. Clearing its
 * attachment and dropping that reference are distinct operations. The
 * driver's creation reference still protects the nonfinal release. */
int
wl_evaluation_control_extrema_replacement_detach(
    const wl_evaluation_control_extrema_replacement_t *handoff,
    wl_evaluation_control_t *old, const void *owner)
{
    if (wl_mutex_lock(&old->mutex)) return EIO;
    if (old->owner != owner || old->active ||
        old->attempt_id != handoff->donor_id
        || old->completed.attempt_id != handoff->donor_id) {
        wl_mutex_unlock(&old->mutex);
        return EINVAL;
    }
    wl_evaluation_control_extrema_replacement_cut(handoff);
    old->owner = NULL;
    if (wl_mutex_unlock(&old->mutex)) abort();
    wl_evaluation_control_extrema_replacement_cut(handoff);
    wl_evaluation_control_release_nonfinal(old);
    return 0;
}

/* The persistent admission slot created this separate allocation and
 * attached its second reference before any operation began. Transfer and
 * BEGIN have now moved only that slot's owner to the stable lexical record.
 * The reserve is still unpublished, so no other actor can change its owner,
 * generation, configuration or charges. Preserve the fresh finance checks
 * in two bounded inspections, then perform the usual zero on the actual id. */
int
wl_evaluation_control_extrema_replacement_ready(
    const wl_evaluation_control_extrema_replacement_t *handoff,
    const void *owner)
{
    wl_evaluation_control_t *fresh = handoff->recipient;
    if (!fresh || !owner || !handoff->recipient_id || !fresh->identity
        || fresh->source_bank_class || fresh->owner != owner
        || fresh->configured_limit != 240 || fresh->attempt_limit != 240
        || !fresh->active || fresh->attempt_id != handoff->recipient_id)
        return EINVAL;
    wl_evaluation_control_extrema_replacement_cut(handoff);
    if (fresh->consumed || fresh->stop || fresh->accounting_error ||
        atomic_fetch_add_explicit(&fresh->references, 0, memory_order_relaxed)
        != 2) return EINVAL;
    wl_evaluation_control_extrema_replacement_cut(handoff);
    return wl_evaluation_control_observe_attempt(fresh, handoff->recipient_id);
}

/* The actor already proved this packet's resource and funding owners. No
 * callback, settlement or grant rebegin can occur inside the sealed physical
 * operation. Save their actual generations for cheap interior observations. */
bool
wl_evaluation_control_extrema_grant_begin(
    wl_evaluation_control_extrema_grant_t *g,
    wl_evaluation_control_t *grant, const void *owner, uint64_t grant_id,
    wl_evaluation_control_t *original, uint64_t operation_id)
{
    if (!grant || !owner || !grant_id || grant->owner != owner ||
        wl_evaluation_control_active_attempt_id(grant) !=
        grant_id) return false;
    const wl_evaluation_control_extrema_grant_t *outer =
        wl_evaluation_control_extrema_grant;
    if (outer && outer->original == original &&
        outer->original_id == operation_id){
        wl_evaluation_control_t *financial =
            outer->financial_slot ? *outer->financial_slot : outer->financial;
        if (financial) WL_EVALUATION_CONTROL_NEUTRAL_READ(financial);
        wl_evaluation_control_extrema_public_sample(original, operation_id);
    }
    if (wl_evaluation_control_extrema_bridge)
        wl_evaluation_control_extrema_bridge_cut(original, operation_id);
    (void)wl_evaluation_control_extrema_recursive_progress(original,
        operation_id);
    g->grant = grant; g->id = grant_id;
    g->financial = NULL; g->financial_id = 0;
    g->original = NULL; g->original_id = 0;
    g->financial_slot = NULL;
    const wl_evaluation_control_extrema_observer_t *o =
        wl_evaluation_control_extrema_observer;
    if (o && o->original == original && o->id == operation_id) {
        if (wl_evaluation_control_extrema_bridge)
            wl_evaluation_control_extrema_bridge_cut(original, operation_id);
        (void)wl_evaluation_control_extrema_recursive_progress(original,
            operation_id);
        wl_evaluation_control_t *source = *o->financial;
        if (!source || source->owner != o->financial_owner ||
            wl_evaluation_control_active_attempt_id(source) != *o->financial_id)
            return false;
        wl_evaluation_control_extrema_bound_companion(source, *o->financial_id,
            original, operation_id);
        g->financial = source; g->financial_id = *o->financial_id;
    }
    g->previous = wl_evaluation_control_extrema_grant;
    wl_evaluation_control_extrema_grant = g;
    if (wl_evaluation_control_extrema_bridge)
        wl_evaluation_control_extrema_bridge_cut(original, operation_id);
    return true;
}

/* End the fixed financial borrow before the host may replace or free it. */
void
wl_evaluation_control_extrema_grant_follow(
    wl_evaluation_control_extrema_grant_t *g,
    wl_evaluation_control_t *const *slot)
{
    g->financial = NULL;
    g->financial_id = 0;
    g->financial_slot = slot;
}

void
wl_evaluation_control_extrema_grant_end(
    wl_evaluation_control_extrema_grant_t *g)
{
    if (g != wl_evaluation_control_extrema_grant) abort();
    wl_evaluation_control_extrema_grant = g->previous;
}

/* The framed actor owns its Native until the gateway returns. Shorter
 * funding scopes can occupy the ordinary grant slot during that call. */
const wl_evaluation_control_extrema_grant_t *
wl_evaluation_control_extrema_host_exchange(
    const wl_evaluation_control_extrema_grant_t *host)
{
    const wl_evaluation_control_extrema_grant_t *previous =
        wl_evaluation_control_extrema_host;
    wl_evaluation_control_extrema_host = host;
    if (host) {
        wl_evaluation_control_extrema_public_sample(host->original,
            host->original_id);
        wl_evaluation_control_extrema_sample_host_peers(host);
    }
    return previous;
}

/* The synchronous host owns this record and its attachment. A finished
 * generation cannot contribute an observation to the following action. */
bool
wl_evaluation_control_extrema_host_record(wl_evaluation_control_t *control,
    const void *owner, uint64_t id)
{
    if (!control || !owner || !id || control->owner != owner ||
        wl_evaluation_control_active_attempt_id(control) != id) return false;
#ifdef WL_OBSERVATION_METER
    WL_EVALUATION_CONTROL_NEUTRAL_READ(control);
#endif
    return true;
}

/* Keep both live entrants observable while Core constructs the lexical bridge.
 * Their allocations remain retained by the invoking session and finance record. */
bool
wl_evaluation_control_extrema_enter_source(wl_evaluation_control_t *original,
    uint64_t operation, wl_evaluation_control_t *source, const void *owner,
    uint64_t id)
{
    if (!operation || !original ||
        wl_evaluation_control_active_attempt_id(original) != operation)
        return false;
    WL_EVALUATION_CONTROL_NEUTRAL_READ(original);
    if (source && id && source->owner == owner &&
        wl_evaluation_control_active_attempt_id(source) == id)
        WL_EVALUATION_CONTROL_NEUTRAL_READ(source);
    return true;
}

/* The terminal writer retains Original and its current financial binding
 * throughout gate release. The checked outer dispatch settles cancellation. */
void
wl_evaluation_control_extrema_writer_progress(wl_evaluation_control_t *original,
    uint64_t id)
{
#ifndef WL_OBSERVATION_METER
    /* Observation-only: every effect is a discarded neutral read. */
    (void)original;
    (void)id;
    return;
#else
    const wl_evaluation_control_extrema_observer_t *observer =
        wl_evaluation_control_extrema_observer;
    if (!observer || observer->original != original || observer->id != id) {
        wl_evaluation_control_extrema_public_sample(original, id);
        return;
    }
    wl_evaluation_control_t *financial = *observer->financial;
    if (financial) WL_EVALUATION_CONTROL_NEUTRAL_READ(financial);
    (void)wl_evaluation_control_extrema_enter_source(original, id, financial,
        observer->financial_owner, *observer->financial_id);
#endif
}

/* Only the lexical record of this synchronous gateway can lend its live
 * Source here. FINISH/rebegin changes the contents of the registered slot. */
void
wl_evaluation_control_extrema_gateway_record(const void *owner)
{
#ifndef WL_OBSERVATION_METER
    /* Observation-only: every effect is a discarded neutral read. */
    (void)owner;
    return;
#else
    const wl_evaluation_control_extrema_grant_t *host =
        wl_evaluation_control_extrema_host;
    if (!host || !host->host_source || !owner) return;
    wl_evaluation_control_t *source = *host->host_source;
    if (!source || source->owner != owner) return;
    if (host == wl_evaluation_control_extrema_recursive_host &&
        host == wl_evaluation_control_extrema_grant) {
        (void)wl_evaluation_control_extrema_recursive_host_progress(host->grant,
            host->id);
        return;
    }
    wl_evaluation_control_t *native = host->grant, *original = host->original;
    WL_EVALUATION_CONTROL_NEUTRAL_READ(native);
    /* The registered record retains this allocation. FINISH can retire its
     * generation, so only an unchanged published id earns this observation. */
    uint64_t id = *host->host_source_id;
    if (id) WL_EVALUATION_CONTROL_NEUTRAL_READ(source);
    if (!id ||
        wl_evaluation_control_active_attempt_id(source) != id) source = NULL;
    wl_evaluation_control_extrema_public_sample(original, host->original_id);
    wl_evaluation_control_t *financial =
        host->financial_slot ? *host->financial_slot : NULL;
    if (financial) WL_EVALUATION_CONTROL_NEUTRAL_READ(financial);
    WL_EVALUATION_CONTROL_NEUTRAL_READ(native);
    wl_evaluation_control_extrema_public_sample(original, host->original_id);
    if (source) WL_EVALUATION_CONTROL_NEUTRAL_READ(source);
    if (financial) WL_EVALUATION_CONTROL_NEUTRAL_READ(financial);
#endif
}

typedef struct {
    wl_evaluation_control_t *financial;
    wl_evaluation_control_gateway_peers_t host;
} wl_evaluation_control_payment_peers_t;

/* Return the private generations actually sampled. They remain borrowed
 * across a single charge_attempt or observe_attempt: neither operation
 * releases a reference, rotates a generation or invokes a callback. */
static wl_evaluation_control_payment_peers_t
wl_evaluation_control_extrema_open_payment(
    const wl_evaluation_control_extrema_grant_t *g)
{
    wl_evaluation_control_payment_peers_t peers;
#ifndef WL_OBSERVATION_METER
    /* Observation-only: every effect is a discarded neutral read. */
    (void)g;
    peers.financial = NULL;
    peers.host.native = NULL;
    peers.host.source = NULL;
    return peers;
#else
    wl_evaluation_control_t *original = g->original;
    WL_EVALUATION_CONTROL_NEUTRAL_READ(g->grant);
    if (original) WL_EVALUATION_CONTROL_NEUTRAL_READ(original);
    peers.host.native = NULL;
    peers.host.source = NULL;
    const wl_evaluation_control_extrema_grant_t *host =
        wl_evaluation_control_extrema_host;
    if (!host && !wl_evaluation_control_extrema_bridge &&
        !wl_evaluation_control_extrema_outer_native) {
        peers.financial = g->financial_slot ? *g->financial_slot : g->financial;
        if (peers.financial) WL_EVALUATION_CONTROL_NEUTRAL_READ(
                peers.financial);
        WL_EVALUATION_CONTROL_NEUTRAL_READ(g->grant);
        if (original &&
            wl_evaluation_control_active_attempt_id(original) == g->original_id)
            WL_EVALUATION_CONTROL_NEUTRAL_READ(original);
        if (peers.financial) WL_EVALUATION_CONTROL_NEUTRAL_READ(
                peers.financial);
        return peers;
    }
    if (g == host) {
        peers.host.native = g->grant;
        if (g->host_source) {
            wl_evaluation_control_t *source = *g->host_source;
            uint64_t id = *g->host_source_id;
            if (source && id) {
                /* The host owns this attachment across both reads. A retired
                 * id supplies no credit and cannot escape this packet. */
                WL_EVALUATION_CONTROL_NEUTRAL_READ(source);
                if (wl_evaluation_control_active_attempt_id(source) == id)
                    peers.host.source = source;
            }
        }
    }
    peers.financial = g->financial_slot ? *g->financial_slot : g->financial;
    if (peers.financial) WL_EVALUATION_CONTROL_NEUTRAL_READ(
            peers.financial);
    wl_evaluation_control_extrema_public_sample(original, g->original_id);
    if (host && host != g) {
        peers.host = wl_evaluation_control_extrema_host_sample(original,
                g->original_id);
    }
    if (host && host != g && peers.host.native)
        WL_EVALUATION_CONTROL_NEUTRAL_READ(peers.host.native);
    WL_EVALUATION_CONTROL_NEUTRAL_READ(g->grant);
    wl_evaluation_control_extrema_public_sample(original, g->original_id);
    if (peers.host.source) WL_EVALUATION_CONTROL_NEUTRAL_READ(
            peers.host.source);
    if (peers.financial) WL_EVALUATION_CONTROL_NEUTRAL_READ(
            peers.financial);
    return peers;
#endif
}

const wl_evaluation_control_extrema_grant_t *
wl_evaluation_control_extrema_recursive_exchange(
    const wl_evaluation_control_extrema_grant_t *host)
{
    const wl_evaluation_control_extrema_grant_t *previous =
        wl_evaluation_control_extrema_recursive_host;
    wl_evaluation_control_extrema_recursive_host = host;
    return previous;
}

#ifdef WL_SESSION_TEST_HOOKS
bool
wl_evaluation_control_test_recursive_original(
    const wl_evaluation_control_t *control, uint64_t id)
{
    const wl_evaluation_control_extrema_grant_t *host =
        wl_evaluation_control_extrema_recursive_host;
    return host && host->original == control && host->original_id == id;
}
#endif

static bool
wl_evaluation_control_extrema_recursive_payer(
    const wl_evaluation_control_extrema_grant_t *host,
    const wl_evaluation_control_t *control, uint64_t id)
{
    if (!host || !control || !id) return false;
    if ((host->original == control && host->original_id == id) ||
        (host->grant == control && host->id == id)) return true;
    if (host->host_source && *host->host_source == control &&
        *host->host_source_id == id){
        WL_EVALUATION_CONTROL_NEUTRAL_READ(host->original);
        WL_EVALUATION_CONTROL_NEUTRAL_READ(host->grant);
        if (wl_evaluation_control_active_attempt_id(control) == id) {
            WL_EVALUATION_CONTROL_NEUTRAL_READ(*host->host_source);
            return true;
        }
    }
    if (host->financial_slot && *host->financial_slot == control &&
        wl_evaluation_control_active_attempt_id(control) == id) {
        WL_EVALUATION_CONTROL_NEUTRAL_READ(*host->financial_slot);
        return true;
    }
    const wl_evaluation_control_extrema_grant_t *child =
        wl_evaluation_control_extrema_grant;
    return child && child->grant == control && child->id == id &&
           child->original == host->original &&
           child->original_id == host->original_id;
}

/* All four allocations are retained by this callback-free gateway. Load
 * the two mutable slots anew, as FINISH and rebegin can replace either. */
static void
wl_evaluation_control_extrema_registered_sample(
    const wl_evaluation_control_extrema_grant_t *host)
{
#ifndef WL_OBSERVATION_METER
    /* Observation-only: every effect is a discarded neutral read. */
    (void)host;
    return;
#else
    WL_EVALUATION_CONTROL_NEUTRAL_READ(host->grant);
    WL_EVALUATION_CONTROL_NEUTRAL_READ(host->original);
    wl_evaluation_control_t *financial =
        host->financial_slot ? *host->financial_slot : host->financial;
    if (financial) WL_EVALUATION_CONTROL_NEUTRAL_READ(financial);
    wl_evaluation_control_t *source =
        host->host_source ? *host->host_source : NULL;
    uint64_t source_id = source ? *host->host_source_id : 0;
    if (source_id) WL_EVALUATION_CONTROL_NEUTRAL_READ(source);
    if (!source_id ||
        wl_evaluation_control_active_attempt_id(source) !=
        source_id) source = NULL;
    WL_EVALUATION_CONTROL_NEUTRAL_READ(host->original);
    if (source) WL_EVALUATION_CONTROL_NEUTRAL_READ(source);
    if (financial) WL_EVALUATION_CONTROL_NEUTRAL_READ(financial);
    WL_EVALUATION_CONTROL_NEUTRAL_READ(host->grant);
#endif
}

/* Only the currently executing gateway may use this shortcut. A nested
 * grant leaves its parent in the recursive slot but owns its own cuts. */
bool
wl_evaluation_control_extrema_recursive_host_progress(
    const wl_evaluation_control_t *native, uint64_t id)
{
    const wl_evaluation_control_extrema_grant_t *host =
        wl_evaluation_control_extrema_recursive_host;
    if (!host || host != wl_evaluation_control_extrema_grant ||
        host->grant != native || host->id != id) return false;
    wl_evaluation_control_extrema_registered_sample(host);
    return true;
}

const wl_evaluation_control_join_frame_t *
wl_evaluation_control_join_frame_exchange(
    const wl_evaluation_control_join_frame_t *frame)
{
    const wl_evaluation_control_join_frame_t *previous =
        wl_evaluation_control_join_frame;
    wl_evaluation_control_join_frame = frame;
    return previous;
}

/* Ordinary JOIN reaches the same frame checkpoints without installing
 * a recursive grant. Sample only a matching, still-published generation. */
void
wl_evaluation_control_join_frame_cut(const wl_evaluation_control_t *control,
    uint64_t id)
{
    const wl_evaluation_control_join_frame_t *frame =
        wl_evaluation_control_join_frame;
    if (!frame) return;
    /* These are frame observations, separate from the held-grant
     * protocol (and its exact retry counters). */
    const wl_evaluation_control_held_t *loan = control == frame->native.grant
        ? &frame->native : &frame->original;
    if (!id || control != loan->grant || id != loan->id ||
        wl_evaluation_control_active_attempt_id(control) != id) return;
    WL_EVALUATION_CONTROL_NEUTRAL_READ(loan->grant);
}

bool
wl_evaluation_control_extrema_recursive_progress(
    const wl_evaluation_control_t *control, uint64_t id)
{
    if (wl_evaluation_control_join_frame)
        wl_evaluation_control_join_frame_cut(control, id);
#ifndef WL_OBSERVATION_METER
    /* Without the meter only the verdict remains. */
    const wl_evaluation_control_extrema_grant_t *verdict =
        wl_evaluation_control_extrema_recursive_host;
    if (!verdict) return false;
    if ((control == verdict->grant && id == verdict->id) ||
        (verdict == wl_evaluation_control_extrema_grant &&
        control == verdict->original && id == verdict->original_id))
        return true;
    return wl_evaluation_control_extrema_recursive_payer(verdict, control, id);
#else
    const wl_evaluation_control_extrema_grant_t *host =
        wl_evaluation_control_extrema_recursive_host;
    if (!host) return false;
    if (host == wl_evaluation_control_extrema_grant &&
        ((control == host->grant && id == host->id) ||
        (control == host->original && id == host->original_id))) {
        wl_evaluation_control_extrema_registered_sample(host);
        return true;
    }
    if (control == host->grant && id == host->id) {
        WL_EVALUATION_CONTROL_NEUTRAL_READ(host->grant);
        if (wl_evaluation_control_active_attempt_id(host->original) ==
            host->original_id)
            WL_EVALUATION_CONTROL_NEUTRAL_READ(host->original);
    } else if (!wl_evaluation_control_extrema_recursive_payer(host, control,
        id)){
        return false;
    }
    /* The gateway owns its Native until exchange restores the prior host.
     * The only mutable borrowed peers are the two lexical slots. Load them
     * anew at each boundary. No action in this packet can run user code. */
    WL_EVALUATION_CONTROL_NEUTRAL_READ(host->grant);
    wl_evaluation_control_t *financial =
        host->financial_slot ? *host->financial_slot : host->financial;
    if (financial) WL_EVALUATION_CONTROL_NEUTRAL_READ(financial);
    bool original_live =
        wl_evaluation_control_active_attempt_id(host->original) ==
        host->original_id;
    if (original_live)
        WL_EVALUATION_CONTROL_NEUTRAL_READ(host->original);
    wl_evaluation_control_t *source =
        host->host_source ? *host->host_source : NULL;
    if (source && *host->host_source_id &&
        wl_evaluation_control_active_attempt_id(source) ==
        *host->host_source_id)
        WL_EVALUATION_CONTROL_NEUTRAL_READ(source);
    else source = NULL;
    const wl_evaluation_control_extrema_grant_t *child =
        wl_evaluation_control_extrema_grant;
    if (child && child != host && child->original == host->original &&
        child->original_id == host->original_id) {
        WL_EVALUATION_CONTROL_NEUTRAL_READ(child->grant);
        wl_evaluation_control_t *payer =
            child->financial_slot ? *child->financial_slot : child->financial;
        if (payer &&
            payer !=
            financial) WL_EVALUATION_CONTROL_NEUTRAL_READ(payer);
    }
    WL_EVALUATION_CONTROL_NEUTRAL_READ(host->grant);
    if (original_live)
        WL_EVALUATION_CONTROL_NEUTRAL_READ(host->original);
    if (source) WL_EVALUATION_CONTROL_NEUTRAL_READ(source);
    if (financial) WL_EVALUATION_CONTROL_NEUTRAL_READ(financial);
    WL_EVALUATION_CONTROL_NEUTRAL_READ(host->grant);
    if (original_live)
        WL_EVALUATION_CONTROL_NEUTRAL_READ(host->original);
    return true;
#endif
}

/* The enrolled Native cannot finish until its caller relinquishes this grant.
 * Keep it visible while the public Original processes a sticky stop. */
void
wl_evaluation_control_extrema_grant_original_progress(
    const wl_evaluation_control_extrema_grant_t *grant,
    wl_evaluation_control_t *original, uint64_t id)
{
    wl_evaluation_control_t *native = NULL;
    if (grant && grant == wl_evaluation_control_extrema_grant &&
        grant->original == original && grant->original_id == id) {
        native = grant->grant;
        WL_EVALUATION_CONTROL_NEUTRAL_READ(native);
    }
    wl_evaluation_control_extrema_original_progress(original, id);
    if (native) WL_EVALUATION_CONTROL_NEUTRAL_READ(native);
}

bool
wl_evaluation_control_extrema_grant_cut(wl_evaluation_control_t *control,
    uint64_t id)
{
    if (wl_evaluation_control_join_frame)
        wl_evaluation_control_join_frame_cut(control, id);
    const wl_evaluation_control_extrema_grant_t *g =
        wl_evaluation_control_extrema_grant;
    if (!g || g->grant != control || g->id != id) return false;
    if (g == wl_evaluation_control_extrema_recursive_host)
        return wl_evaluation_control_extrema_recursive_host_progress(control,
                   id);
    (void)wl_evaluation_control_extrema_open_payment(g);
    return true;
}

static void
wl_evaluation_control_extrema_sealed_payment_cut(
    const wl_evaluation_control_extrema_grant_t *g,
    wl_evaluation_control_payment_peers_t peers)
{
#ifndef WL_OBSERVATION_METER
    /* Observation-only: every effect is a discarded neutral read. */
    (void)g;
    (void)peers;
    return;
#else
    if (peers.financial) WL_EVALUATION_CONTROL_NEUTRAL_READ(
            peers.financial);
    WL_EVALUATION_CONTROL_NEUTRAL_READ(g->grant);
    wl_evaluation_control_extrema_public_sample(g->original, g->original_id);
    if (peers.host.native) wl_evaluation_control_extrema_host_tail(peers.host);
    if (peers.financial) WL_EVALUATION_CONTROL_NEUTRAL_READ(
            peers.financial);
#endif
}

static int
wl_evaluation_control_extrema_pay(
    const wl_evaluation_control_extrema_grant_t *g,
    wl_evaluation_control_t *payer, uint64_t id, uint64_t work)
{
    wl_evaluation_control_payment_peers_t peers =
        wl_evaluation_control_extrema_open_payment(g);
    if (g->financial_slot) wl_evaluation_control_extrema_sealed_payment_cut(g,
            peers);
    int rc = work ? wl_evaluation_control_charge_attempt(payer, id, work) :
        wl_evaluation_control_observe_attempt(payer, id);
    wl_evaluation_control_extrema_sealed_payment_cut(g, peers);
    return rc;
}

bool
wl_evaluation_control_extrema_try_peer_charge(wl_evaluation_control_t *payer,
    uint64_t id, uint64_t work, wl_evaluation_control_t *native,
    uint64_t native_id,
    int *result)
{
    const wl_evaluation_control_extrema_grant_t *g =
        wl_evaluation_control_extrema_grant;
    if (!g || g->grant != native || g->id != native_id || !g->original ||
        g->original == payer)
        return false;
    *result = wl_evaluation_control_extrema_pay(g, payer, id, work);
    return true;
}

int
wl_evaluation_control_extrema_peer_charge(wl_evaluation_control_t *payer,
    uint64_t id, uint64_t work, wl_evaluation_control_t *native,
    uint64_t native_id)
{
    int rc;
    if (wl_evaluation_control_extrema_try_peer_charge(payer, id, work, native,
        native_id, &rc))
        return rc;
    return wl_evaluation_control_charge_attempt(payer, id, work);
}

int
wl_evaluation_control_extrema_grant_charge(wl_evaluation_control_t *control,
    uint64_t id, uint64_t work)
{
    const wl_evaluation_control_extrema_grant_t *g =
        wl_evaluation_control_extrema_grant;
    if (g && g->grant == control && g->id == id && g->original)
        return wl_evaluation_control_extrema_pay(g, control, id, work);
    bool matched = wl_evaluation_control_extrema_grant_cut(control, id);
    int rc = work ? wl_evaluation_control_charge_attempt(control, id, work) :
        wl_evaluation_control_observe_attempt(control, id);
    if (matched) (void)wl_evaluation_control_extrema_grant_cut(control, id);
    return rc;
}

static void
wl_evaluation_control_extrema_neutral(wl_evaluation_control_t *control,
    uint64_t id, bool admitted, bool owns_original)
{
    const wl_evaluation_control_extrema_observer_t *observer =
        wl_evaluation_control_extrema_observer;
    bool recursive = wl_evaluation_control_extrema_recursive_progress(control,
            id);
    if (!observer || observer->original != control || observer->id != id) {
        if (!recursive && wl_evaluation_control_extrema_host)
            (void)wl_evaluation_control_extrema_host_sample(control, id);
        if (admitted) (void)wl_evaluation_control_observe_attempt(control, id);
        else if (owns_original) wl_evaluation_control_extrema_public_sample(
                control, id);
        return;
    }
    wl_evaluation_control_t *source = *observer->financial;
    if (!source || source == control ||
        source->owner != observer->financial_owner
        || wl_evaluation_control_active_attempt_id(source) !=
        *observer->financial_id)
        abort();
    /* Both authorities stay pinned. Inspection before admission may read
     * cancellation, but only an admitted transfer can publish a stop. */
    WL_EVALUATION_CONTROL_NEUTRAL_READ(source);
    if (wl_mutex_lock(&control->mutex)) abort();
    if (control->active && control->attempt_id == id) {
        if (admitted) (void)wl_evaluation_control_observe_locked(control);
        else WL_EVALUATION_CONTROL_NEUTRAL_READ(control);
        if (recursive)
            wl_evaluation_control_extrema_sample_host_peers(
                wl_evaluation_control_extrema_recursive_host);
        else (void)wl_evaluation_control_extrema_host_sample(control, id);
        WL_EVALUATION_CONTROL_NEUTRAL_READ(source);
        if (recursive)
            wl_evaluation_control_extrema_sample_host_peers(
                wl_evaluation_control_extrema_recursive_host);
        else (void)wl_evaluation_control_extrema_host_sample(control, id);
        if (admitted) (void)wl_evaluation_control_observe_locked(control);
        else WL_EVALUATION_CONTROL_NEUTRAL_READ(control);
    }
    if (wl_mutex_unlock(&control->mutex)) abort();
    WL_EVALUATION_CONTROL_NEUTRAL_READ(source);
    if (recursive) (void)wl_evaluation_control_extrema_recursive_progress(
            control, id);
}

void
wl_evaluation_control_extrema_inspect_progress(wl_evaluation_control_t *control,
    uint64_t id, bool owns_original)
{
    wl_evaluation_control_extrema_neutral(control, id, false, owns_original);
}

void
wl_evaluation_control_extrema_install_progress(wl_evaluation_control_t *control,
    uint64_t id)
{
    wl_evaluation_control_extrema_neutral(control, id, true, true);
}

/* Only the selected recursive MAIN owns the private loans. A healthy
 * Original needs a neutral sample. Sticky publication always checks the
 * generation under its own mutex, independent of the fixed BANK operation. */
static inline void
wl_evaluation_control_extrema_retirement_sample(
    const wl_evaluation_control_extrema_bank_t *lease,
    wl_evaluation_control_t *observed_bank)
{
    wl_evaluation_control_t *original = lease->original.control;
    uint64_t id = lease->original.id;
    bool live = wl_evaluation_control_active_attempt_id(original) == id;
    bool cancelled = live && WL_EVALUATION_CONTROL_SAMPLE_CANCEL(original);
    wl_evaluation_control_t *native = lease->native;
    if (native) WL_EVALUATION_CONTROL_NEUTRAL_READ(native);
    wl_evaluation_control_t *source = lease->financial;
    if (source) WL_EVALUATION_CONTROL_NEUTRAL_READ(source);
    wl_evaluation_control_t *bank = observed_bank;
    if (!bank) {
        bank = lease->operation;
        if (bank && !lease->operation_locked &&
            wl_evaluation_control_active_attempt_id(bank) != 1)
            bank = NULL;
    }
    if (bank) WL_EVALUATION_CONTROL_NEUTRAL_READ(bank);
    if (source) WL_EVALUATION_CONTROL_NEUTRAL_READ(source);
    if (native) WL_EVALUATION_CONTROL_NEUTRAL_READ(native);
    if (live && wl_evaluation_control_active_attempt_id(original) == id) {
        bool last = WL_EVALUATION_CONTROL_SAMPLE_CANCEL(original) != 0;
        if (last || cancelled) {
            if (wl_mutex_lock(&original->mutex)) abort();
            if (original->active && original->attempt_id == id) {
                if (!original->accounting_error && !original->stop)
                    original->stop = WL_EVALUATION_CONTROL_CANCELLED;
                WL_EVALUATION_CONTROL_NEUTRAL_READ(original);
            }
            if (wl_mutex_unlock(&original->mutex)) abort();
        }
    }
    if (bank) WL_EVALUATION_CONTROL_NEUTRAL_READ(bank);
    if (source) WL_EVALUATION_CONTROL_NEUTRAL_READ(source);
    if (native) WL_EVALUATION_CONTROL_NEUTRAL_READ(native);
}

/* A live role-2 MAIN may lend its other subjects to this exact BANK.
 * A parked OP slot can be inactive, so the sampler checks its saved ID. */
static inline void
wl_evaluation_control_extrema_retirement_bank_cut(
    wl_evaluation_control_source_bank_t *bank)
{
    const wl_evaluation_control_extrema_bank_t *lease =
        wl_evaluation_control_extrema_bank;
    if (lease && lease->retirement && lease->bank == bank)
        wl_evaluation_control_extrema_retirement_sample(lease, NULL);
}

bool
wl_evaluation_control_extrema_retirement_owned(const void *owner, uint64_t id)
{
    const wl_evaluation_control_extrema_bank_t *lease =
        wl_evaluation_control_extrema_bank;
    return lease && lease->retirement && lease->original.owner == owner &&
           lease->original.id == id;
}

bool
wl_evaluation_control_extrema_retirement_status(const void *owner, uint64_t id)
{
    const wl_evaluation_control_extrema_bank_t *lease =
        wl_evaluation_control_extrema_bank;
    if (!lease || lease->original.owner != owner ||
        lease->original.id != id) return false;
    if (lease->retirement)
        (void)wl_evaluation_control_extrema_retirement_sample(lease, NULL);
    else
        wl_evaluation_control_extrema_original_progress(lease->original.control,
            id);
    return true;
}

void
wl_evaluation_control_extrema_retirement_progress(
    wl_evaluation_control_t *original,
    uint64_t id)
{
    const wl_evaluation_control_extrema_bank_t *lease =
        wl_evaluation_control_extrema_bank;
    if (lease && lease->retirement && lease->original.control == original &&
        lease->original.id == id) {
        wl_evaluation_control_extrema_retirement_sample(lease, NULL);
        return;
    }
    const wl_evaluation_control_extrema_observer_t *observer =
        wl_evaluation_control_extrema_observer;
    if (!observer || observer->original != original || observer->id != id) {
        if (original &&
            id) wl_evaluation_control_extrema_original_progress(original, id);
        return;
    }
    wl_evaluation_control_t *source = *observer->financial;
    if (!source || source == original ||
        source->owner != observer->financial_owner ||
        wl_evaluation_control_active_attempt_id(source) !=
        *observer->financial_id)
        abort();
    WL_EVALUATION_CONTROL_NEUTRAL_READ(source);
    if (wl_mutex_lock(&original->mutex)) abort();
    if (original->active && original->attempt_id == id) {
        bool first = WL_EVALUATION_CONTROL_SAMPLE_CANCEL(original) != 0;
        WL_EVALUATION_CONTROL_NEUTRAL_READ(source);
        bool last = WL_EVALUATION_CONTROL_SAMPLE_CANCEL(original) != 0;
        if ((first || last) && !original->stop && !original->accounting_error)
            original->stop = WL_EVALUATION_CONTROL_CANCELLED;
    }
    if (wl_mutex_unlock(&original->mutex)) abort();
    WL_EVALUATION_CONTROL_NEUTRAL_READ(source);
}

void
wl_evaluation_control_extrema_retirement_native_cut(
    wl_evaluation_control_t *native,
    uint64_t id)
{
    const wl_evaluation_control_extrema_bank_t *lease =
        wl_evaluation_control_extrema_bank;
    if (lease && lease->retirement && native && id && lease->native == native &&
        lease->native_id == id)
        wl_evaluation_control_extrema_retirement_sample(lease, NULL);
}

int
wl_evaluation_control_extrema_retirement_charge(
    wl_evaluation_control_t *control,
    uint64_t id, uint64_t work)
{
    const wl_evaluation_control_extrema_bank_t *lease =
        wl_evaluation_control_extrema_bank;
    if (!control || !id || !lease || !lease->retirement)
        return wl_evaluation_control_extrema_grant_charge(control, id, work);
    if (lease->native != control || lease->native_id != id) {
        if (!work && lease->original.control == control &&
            lease->original.id == id){
            wl_evaluation_control_extrema_retirement_sample(lease, NULL);
            return wl_evaluation_control_observe_attempt(control, id);
        }
        if (work || lease->financial != control || lease->financial_id != id)
            return wl_evaluation_control_extrema_grant_charge(control, id,
                       work);
    }
    /* The private Native mutex may take the distinct Original mutex. No
     * Original operation calls back into this Native (or its BANK) under lock. */
    wl_evaluation_control_extrema_retirement_sample(lease, NULL);
    if (wl_mutex_lock(&control->mutex)) return EIO;
    int rc = EINVAL;
    if (control->active && control->attempt_id == id) {
        wl_evaluation_control_extrema_retirement_sample(lease, NULL);
        rc = work ? wl_evaluation_control_charge_locked(control, work) :
            wl_evaluation_control_observe_locked(control);
        wl_evaluation_control_extrema_retirement_sample(lease, NULL);
    }
    if (wl_mutex_unlock(&control->mutex)) abort();
    return rc;
}

const wl_evaluation_control_extrema_bank_t *
wl_evaluation_control_extrema_retirement_borrow(
    wl_evaluation_control_t *control, uint64_t id)
{
    const wl_evaluation_control_extrema_bank_t *lease =
        wl_evaluation_control_extrema_bank;
    return lease && lease->retirement && lease->original.control == control &&
           lease->original.id == id ? lease : NULL;
}

bool
wl_evaluation_control_extrema_bank_progress(
    const wl_evaluation_control_extrema_bank_t *lease)
{
    if (lease != wl_evaluation_control_extrema_bank || !lease) return false;
    if (lease->retirement) wl_evaluation_control_extrema_retirement_sample(
            lease, NULL);
    else wl_evaluation_control_extrema_original_progress(
            lease->original.control, lease->original.id);
    return true;
}

bool
wl_evaluation_control_extrema_retirement_grant_begin(
    wl_evaluation_control_extrema_grant_t *grant,
    wl_evaluation_control_t *native, const void *owner, uint64_t id,
    wl_evaluation_control_t *original, uint64_t original_id)
{
    const wl_evaluation_control_extrema_bank_t *lease =
        wl_evaluation_control_extrema_bank;
    if (!lease || !lease->retirement || lease->native != native ||
        lease->native_id != id ||
        lease->original.control != original ||
        lease->original.id != original_id ||
        !native || native->owner != owner) return false;
    wl_evaluation_control_extrema_retirement_sample(lease, NULL);
    *grant = (wl_evaluation_control_extrema_grant_t){
        .grant = native, .id = id, .original = original,
        .original_id = original_id,
        .previous = wl_evaluation_control_extrema_grant
    };
    if (lease->financial) {
        wl_evaluation_control_t *financial = lease->financial;
        uint64_t financial_id = lease->financial_id;
        if (financial && financial_id &&
            wl_evaluation_control_active_attempt_id(financial) ==
            financial_id){
            grant->financial = financial;
            grant->financial_id = financial_id;
        }
    }
    wl_evaluation_control_extrema_grant = grant;
    (void)wl_evaluation_control_extrema_grant_cut(native, id);
    return true;
}

int
wl_evaluation_control_extrema_charge(wl_evaluation_control_t *control,
    uint64_t id, uint64_t work)
{
    wl_evaluation_control_extrema_observer_t *observer =
        wl_evaluation_control_extrema_observer;
    if (!observer || observer->original != control || observer->id != id)
        return wl_evaluation_control_charge_attempt(control, id, work);
    for (;;) {
        bool recursive =
            wl_evaluation_control_extrema_recursive_progress(control, id);
        wl_evaluation_control_t *source = *observer->financial;
        if (!source || source == control ||
            source->owner != observer->financial_owner ||
            wl_evaluation_control_active_attempt_id(source) !=
            *observer->financial_id)
            return EINVAL;
#ifdef WL_SESSION_TEST_HOOKS
        if (observer->before_sample) observer->before_sample(observer->caller);
#endif
        if (WL_EVALUATION_CONTROL_SAMPLE_CANCEL(source)) {
            observer->sample(observer->caller, id);
            continue;
        }
        /* Each public generation can turn over independently. The lexical
         * financier cannot be replaced during this synchronous section, and
         * only cancellation can change it from another actor. Keep Original
         * locked through its two observations and its single normal debit. */
        if (wl_mutex_lock(&control->mutex)) return EIO;
        if (!control->active || control->attempt_id != id) {
            wl_mutex_unlock(&control->mutex);
            return EINVAL;
        }
        int rc = wl_evaluation_control_observe_locked(control);
        if (recursive)
            wl_evaluation_control_extrema_sample_host_peers(
                wl_evaluation_control_extrema_recursive_host);
        else (void)wl_evaluation_control_extrema_host_sample(control, id);
        bool stopped_before = WL_EVALUATION_CONTROL_SAMPLE_CANCEL(source) != 0;
        if (!rc && !stopped_before)
            rc = wl_evaluation_control_charge_locked(control, work);
        bool stopped_after = WL_EVALUATION_CONTROL_SAMPLE_CANCEL(source) != 0;
        if (recursive)
            wl_evaluation_control_extrema_sample_host_peers(
                wl_evaluation_control_extrema_recursive_host);
        else (void)wl_evaluation_control_extrema_host_sample(control, id);
        if (!rc) rc = wl_evaluation_control_observe_locked(control);
        wl_mutex_unlock(&control->mutex);
        if (stopped_before || stopped_after)
            observer->sample(observer->caller, id);
        /* A stop before the debit requires a new live financier. A stop
        * after the debit never replays the accepted Original charge. */
        if (recursive) (void)wl_evaluation_control_extrema_recursive_progress(
                control, id);
        if (rc || !stopped_before) return rc;
    }
}

struct wl_evaluation_control_source_bank {
    struct wl_evaluation_control_source_bank *identity;
    struct wl_evaluation_control_source_bank **owner_slot;
    wl_evaluation_control_source_context_t *parked_slot;
    uint64_t parked_id;
    wl_evaluation_control_source_ack_reserve_t *ack;
    wl_mutex_t mutex;
    bool closing;
    wl_evaluation_control_source_lane_state_t
        lanes[WL_EVALUATION_CONTROL_SOURCE_LANES];
    /* OP only. Each BUILD packet initializes its members before publishing
     * their phase; no pending member is read in Q or before its BUILD. */
    wl_evaluation_control_report_t pending_report;
};

/* STEP has retained the admitted actor and the exact preceding MAIN. All
 * three published ids remain independent before installing the stack lease. */
void
wl_evaluation_control_extrema_retirement_resume(
    wl_evaluation_control_source_bank_t *bank,
    wl_evaluation_control_t *original, uint64_t id,
    wl_evaluation_control_t *native,
    uint64_t native_id)
{
    if (wl_evaluation_control_active_attempt_id(original) == id && id)
        WL_EVALUATION_CONTROL_NEUTRAL_READ(original);
    if (native &&
        wl_evaluation_control_active_attempt_id(native) == native_id &&
        native_id)
        WL_EVALUATION_CONTROL_NEUTRAL_READ(native);
    wl_evaluation_control_t *op =
        bank ? bank->lanes[WL_EVALUATION_CONTROL_SOURCE_OPERATION].control :
        NULL;
    if (op && wl_evaluation_control_active_attempt_id(op) == 1)
        WL_EVALUATION_CONTROL_NEUTRAL_READ(op);
}

void
wl_evaluation_control_extrema_bank_begin(
    wl_evaluation_control_extrema_bank_t *lease,
    wl_evaluation_control_source_bank_t *bank,
    const wl_evaluation_control_source_status_attempt_t *original,
    bool retirement,
    wl_evaluation_control_t *native, uint64_t native_id)
{
    if (!bank || !lease || !original || !original->control || !original->id ||
        lease == wl_evaluation_control_extrema_bank) return;
    if (native && native_id &&
        wl_evaluation_control_active_attempt_id(native) == native_id)
        WL_EVALUATION_CONTROL_NEUTRAL_READ(native);
    else native = NULL;
    wl_evaluation_control_t *op =
        bank->lanes[WL_EVALUATION_CONTROL_SOURCE_OPERATION].control;
    if (retirement) {
        wl_evaluation_control_t *parent = original->control;
        if (wl_mutex_lock(&parent->mutex)) abort();
        bool live = parent->active && parent->attempt_id == original->id;
        if (live) WL_EVALUATION_CONTROL_NEUTRAL_READ(parent);
        bool active = op && wl_evaluation_control_active_attempt_id(op) == 1;
        if (active) WL_EVALUATION_CONTROL_NEUTRAL_READ(op);
        if (wl_evaluation_control_extrema_observer)
            (void)wl_evaluation_control_extrema_outer_observe(parent,
                original->id);
        if (live) WL_EVALUATION_CONTROL_NEUTRAL_READ(parent);
        if (native) WL_EVALUATION_CONTROL_NEUTRAL_READ(native);
        if (active) WL_EVALUATION_CONTROL_NEUTRAL_READ(op);
        if (wl_mutex_unlock(&parent->mutex)) abort();
    }
    lease->bank = bank;
    lease->original = *original;
    lease->operation = op;
    lease->retirement = retirement;
    lease->operation_locked = false;
    lease->financial = NULL;
    lease->financial_id = 0;
    lease->native = native;
    lease->native_id = native ? native_id : 0;
    lease->previous = wl_evaluation_control_extrema_bank;
    wl_evaluation_control_extrema_bank = lease;
}

/* The public call's registered BANK holds this private MAIN grant through
 * the synchronous financial handoff, including a stopped Original. */
wl_evaluation_control_t *
wl_evaluation_control_extrema_replacement_native(
    const wl_evaluation_control_extrema_bank_t *lease,
    wl_evaluation_control_t *original, uint64_t id)
{
    if (!lease || lease != wl_evaluation_control_extrema_bank ||
        !lease->retirement
        || lease->original.control != original || lease->original.id != id
        || !lease->native || !lease->native_id
        || wl_evaluation_control_active_attempt_id(lease->native) !=
        lease->native_id)
        return NULL;
    WL_EVALUATION_CONTROL_NEUTRAL_READ(lease->native);
    return lease->native;
}

void
wl_evaluation_control_extrema_bank_end(
    wl_evaluation_control_extrema_bank_t *lease)
{
    if (!lease || lease != wl_evaluation_control_extrema_bank) return;
    wl_evaluation_control_extrema_bank = lease->previous;
    lease->retirement = false;
    lease->bank = NULL;
}

static int
wl_evaluation_control_source_bank_lock(
    wl_evaluation_control_source_bank_t *bank)
{
    if (wl_evaluation_control_locked_metadata_action) return EBUSY;
    return wl_mutex_lock(&bank->mutex) == 0 ? 0 : EIO;
}

static void
wl_evaluation_control_source_bank_unlock(
    wl_evaluation_control_source_bank_t *bank)
{
    if (wl_mutex_unlock(&bank->mutex)) abort();
}

/* BANK mutex is held. This private entry accepts a genuine BANK and lane,
 * never a native-control/owner pair supplied by an original/BODY caller.
 * Class marker, lane membership, real owner/ref2 and quiescence all agree.
 * New native/mutex/atomic fronts here are ordinary source, not exact-nine. */
static int wl_evaluation_control_source_status_observe(
    const wl_evaluation_control_source_status_attempt_t *);

static int
wl_evaluation_control_source_bank_rearm_phase_status(
    wl_evaluation_control_source_bank_t *bank, unsigned index,
    const wl_evaluation_control_source_status_attempt_t *original)
{
    if (!bank || bank->identity != bank
        || index >= WL_EVALUATION_CONTROL_SOURCE_LANES) return EINVAL;
    wl_evaluation_control_source_lane_state_t *lane = &bank->lanes[index];
    wl_evaluation_control_t *control = lane->control;
    if (lane->retained_state != WL_EVALUATION_CONTROL_SOURCE_QUIESCENT
        || !control || !lane->context || lane->running || lane->callback_active
        || (lane->id && !lane->report_status)) return EBUSY;
    if (original) wl_evaluation_control_source_status_observe(original);
    if (wl_mutex_lock(&control->mutex)) return EIO;
#ifdef _MSC_VER
    uint64_t references = (uint64_t)atomic_fetch_add_explicit(
        &control->references, UINT64_C(0), memory_order_acquire);
#else
    uint64_t references = atomic_load_explicit(&control->references,
            memory_order_acquire);
#endif
    int rc = control->source_bank_class != bank || control->owner != lane
        || control->active || references != UINT64_C(2)
        || wl_evaluation_control_active_attempt_id(control) != 0
        ? EBUSY : 0;
    if (!rc) {
        /* No raw control/ID has ever left this sealed class. The preceding
         * phase's actual report was checked and every callback returned.
         * Generic/original/BODY instances have markerNULL and cannot enter. */
        control->attempt_id = 0;
        lane->id = 0;
        lane->charged_total = 0;
        lane->report_status = WL_EVALUATION_CONTROL_SOURCE_REPORT_UNVERIFIED;
    }
    if (wl_mutex_unlock(&control->mutex)) abort();
    return rc;
}

static int
wl_evaluation_control_source_bank_rearm_phase(
    wl_evaluation_control_source_bank_t *bank, unsigned index)
{
    return wl_evaluation_control_source_bank_rearm_phase_status(bank, index,
               NULL);
}

#ifdef WL_SESSION_TEST_HOOKS
bool wl_evaluation_control_test_source_early_rearm_ref_once;

static int
wl_evaluation_control_source_bank_test_early_rearm(
    wl_evaluation_control_source_bank_t *bank, unsigned index)
{
    bool extra = wl_evaluation_control_test_source_early_rearm_ref_once;
    wl_evaluation_control_test_source_early_rearm_ref_once = false;
    wl_evaluation_control_t *control = bank->lanes[index].control;
    if (extra) {
        int rc = wl_evaluation_control_retain(control);
        if (rc) return rc;
    }
    int rc = wl_evaluation_control_source_bank_rearm_phase(bank, index);
    if (extra) wl_evaluation_control_release(control);
    return rc;
}
#define WL_SOURCE_EARLY_REARM(bank, index) \
        wl_evaluation_control_source_bank_test_early_rearm((bank), (index))
#else
#define WL_SOURCE_EARLY_REARM(bank, index) \
        wl_evaluation_control_source_bank_rearm_phase((bank), (index))
#endif

/* BANK mutex held. Each successful actual charge is recorded exactly once. */
static int
wl_evaluation_control_source_bank_charge(
    wl_evaluation_control_source_lane_state_t *lane, uint64_t work)
{
    int rc = wl_evaluation_control_charge_attempt(lane->control, lane->id,
            work);
    if (!rc) lane->charged_total += work;
    return rc;
}

static int
wl_evaluation_control_source_bank_charge_loan(
    wl_evaluation_control_source_lane_state_t *lane,
    uint64_t work, const wl_evaluation_control_extrema_grant_t *loan)
{
    if (!loan) return wl_evaluation_control_source_bank_charge(lane, work);
    int rc;
    if (!wl_evaluation_control_extrema_try_peer_charge(lane->control, lane->id,
        work,
        loan->grant, loan->id,
        &rc)) return wl_evaluation_control_source_bank_charge(lane, work);
    if (!rc) lane->charged_total += work;
    return rc;
}

#ifdef WL_SESSION_TEST_HOOKS
bool wl_evaluation_control_test_source_wrong_bootstrap;
#endif

/* BANK is locked. Authorize the action against this invocation's actual
 * bootstrap receipt before committing CURRENT. An old verified report or
 * spare capacity cannot authorize a callback on a recycled lane. */
static int
wl_evaluation_control_source_bank_current(
    const wl_evaluation_control_source_bank_t *bank,
    wl_evaluation_control_source_lane_state_t *lane,
    const wl_evaluation_control_source_context_t *context,
    const wl_evaluation_control_source_phase_policy_t *policy)
{
    uint64_t expected = policy->bootstrap_work;
#ifdef WL_SESSION_TEST_HOOKS
    if (wl_evaluation_control_test_source_wrong_bootstrap) {
        wl_evaluation_control_test_source_wrong_bootstrap = false;
        --expected;
    }
#endif
    if (lane->context != context || context->identity != context ||
        context->bank != bank ||
        context->thread_cookie != &wl_evaluation_control_source_thread_cookie ||
        lane->report_status != WL_EVALUATION_CONTROL_SOURCE_REPORT_UNVERIFIED ||
        lane->charged_total != expected || !lane->id ||
        wl_evaluation_control_active_attempt_id(lane->control) != lane->id)
        return EINVAL;
    return wl_evaluation_control_source_bank_charge(lane, policy->current_work);
}

static int
wl_evaluation_control_source_bank_finish_phase(
    wl_evaluation_control_source_lane_state_t *lane)
{
    /* The lane remains active even after a refused payment. This real
     * financial checkpoint preserves that diagnostic and adds no payment. */
    (void)wl_evaluation_control_charge_attempt(lane->control, lane->id, 0);
    int finished = wl_evaluation_control_finish(lane->control, lane, 0, 0);
    wl_evaluation_control_report_t report;
    if (wl_evaluation_control_report(lane->control, &report)
        || wl_evaluation_control_active_attempt_id(lane->control)
        || report.attempt_id != lane->id
        || report.limit != WL_EVALUATION_CONTROL_SOURCE_PHASE_CAPACITY
        || report.consumed != lane->charged_total
        || report.execution_status || report.cleanup_status
        || report.stop_reason != finished || report.result != finished)
        abort();
    lane->report_status = WL_EVALUATION_CONTROL_SOURCE_REPORT_VERIFIED;
    lane->running = false;
    return finished;
}

/* A STEP has a public generation even when it has no private financier. */
static void
wl_evaluation_control_constructor_progress(
    const wl_evaluation_control_extrema_grant_t *loan,
    const wl_evaluation_control_extrema_parent_t *parent)
{
    if (loan && loan == wl_evaluation_control_extrema_grant)
        (void)wl_evaluation_control_extrema_open_payment(loan);
    else if (parent) wl_evaluation_control_extrema_parent_cut(parent);
}

/* Financial commit for constructors and unhosted lexical calls.
 * The canonical BANK mutex is held throughout this operation and
 * neither this lane nor its control is a Native loan. Keep its actual
 * checkpoint, publication and report readback under one control lock. */
static int
wl_evaluation_control_source_bank_finish_observed_constructor_phase(
    wl_evaluation_control_source_bank_t *bank, unsigned index,
    const wl_evaluation_control_source_context_t *context,
    const wl_evaluation_control_extrema_grant_t *loan,
    const wl_evaluation_control_extrema_parent_t *parent)
{
    if (!bank || bank->identity != bank
        || index >= WL_EVALUATION_CONTROL_SOURCE_LANES || !context
        || context->identity != context || context->bank != bank
        || context->lane != index
        || context->thread_cookie !=
        &wl_evaluation_control_source_thread_cookie)
        abort();
    wl_evaluation_control_constructor_progress(loan, parent);
    wl_evaluation_control_source_lane_state_t *lane = &bank->lanes[index];
    wl_evaluation_control_t *control = lane->control;
    if (lane->context != context || !lane->running || lane->callback_active
        || !lane->id || !control) abort();
    wl_evaluation_control_constructor_progress(loan, parent);
    if (wl_mutex_lock(&control->mutex)) abort();
    uint64_t references = (uint64_t)atomic_fetch_add_explicit(
        &control->references, 0, memory_order_relaxed);
    if (control->source_bank_class != bank || control->owner != lane
        || !control->active || control->attempt_id != lane->id
        || wl_evaluation_control_active_attempt_id(control) != lane->id
        || control->configured_limit !=
        WL_EVALUATION_CONTROL_SOURCE_PHASE_CAPACITY
        || control->attempt_limit != WL_EVALUATION_CONTROL_SOURCE_PHASE_CAPACITY
        || control->consumed != lane->charged_total
        || control->consumed > control->attempt_limit || references != 2
        || control->accounting_error
        || (control->stop != WL_EVALUATION_CONTROL_NONE
        && control->stop != WL_EVALUATION_CONTROL_CANCELLED
        && control->stop != WL_EVALUATION_CONTROL_WORK_LIMIT)) abort();
    wl_evaluation_control_constructor_progress(loan, parent);
    /* Same lock order and real saved-generation observation as the old
     * phase, without a second FINISH/report lock or inactive-ID read. */
    (void)wl_evaluation_control_charge_locked(control, 0);
    int execution_status = control->accounting_error;
    int finished = execution_status ? execution_status : (int)control->stop;
    wl_evaluation_control_constructor_progress(loan, parent);
    control->completed = (wl_evaluation_control_report_t){
        .attempt_id = control->attempt_id,
        .limit = control->attempt_limit,
        .consumed = control->consumed,
        .stop_reason = control->stop,
        .execution_status = execution_status,
        .cleanup_status = 0,
        .result = finished,
    };
    wl_evaluation_control_constructor_progress(loan, parent);
    if (control->completed.attempt_id != lane->id
        || control->completed.limit !=
        WL_EVALUATION_CONTROL_SOURCE_PHASE_CAPACITY
        || control->completed.consumed != lane->charged_total
        || control->completed.execution_status ||
        control->completed.cleanup_status
        || control->completed.stop_reason != finished
        || control->completed.result != finished) abort();
    if (!loan && !parent) WL_EVALUATION_CONTROL_NEUTRAL_READ(control);
    WL_RECEIPT_FINISH(control);
    control->active = false;
    uint64_t previous = (uint64_t)atomic_exchange_explicit(
        &control->active_attempt_id, 0, memory_order_release);
    if (previous != lane->id) abort();
    /* Both issuers start at one on the sealed lane. This report and
     * exchange confirm its fixed capacity and inactivity while BANK
     * still owns the reference pair. */
    lane->report_status = WL_EVALUATION_CONTROL_SOURCE_REPORT_FIXED_REARM;
    lane->running = false;
    if (wl_mutex_unlock(&control->mutex)) abort();
    return finished;
}

static int
wl_evaluation_control_source_bank_finish_constructor_phase(
    wl_evaluation_control_source_bank_t *bank, unsigned index,
    const wl_evaluation_control_source_context_t *context)
{
    return wl_evaluation_control_source_bank_finish_observed_constructor_phase(
        bank, index, context, NULL, NULL);
}

/* Used only while BANK birth is unpublished and no BEGIN has occurred. */
static void
wl_evaluation_control_source_bank_unwind_birth(
    wl_evaluation_control_source_bank_t *bank, unsigned created)
{
    for (unsigned i = 0; i < created; ++i) {
        wl_evaluation_control_source_lane_state_t *lane = &bank->lanes[i];
        if (wl_evaluation_control_detach(lane->control, lane)) abort();
        wl_evaluation_control_release(lane->control);
    }
    wl_mutex_destroy(&bank->mutex);
    free(bank);
}

int
wl_evaluation_control_source_bank_create_parked(
    wl_evaluation_control_source_bank_t **out,
    wl_evaluation_control_source_context_t *slot,
    wl_evaluation_control_source_ack_reserve_t *ack)
{
    if (!out || *out) return EINVAL;
    wl_evaluation_control_source_bank_t *bank = calloc(1, sizeof(*bank));
    if (!bank) return ENOMEM;
    if (wl_mutex_init(&bank->mutex)) {
        free(bank);
        return ENOMEM;
    }
    bank->identity = bank;
    bank->owner_slot = out;
    bank->parked_slot = slot;
    bank->ack = ack;
    for (unsigned i = 0; i < WL_EVALUATION_CONTROL_SOURCE_LANES; ++i) {
        wl_evaluation_control_source_lane_state_t *lane = &bank->lanes[i];
        int rc = wl_evaluation_control_create(
            WL_EVALUATION_CONTROL_SOURCE_PHASE_CAPACITY, &lane->control);
        if (rc) {
            wl_evaluation_control_source_bank_unwind_birth(bank, i);
            return rc;
        }
        rc = wl_evaluation_control_attach(lane->control, lane);
        if (rc) {
            wl_evaluation_control_release(lane->control);
            wl_evaluation_control_source_bank_unwind_birth(bank, i);
            return rc;
        }
        /* The only marker writer: fresh controller, stable private owner,
         * no BEGIN, raw controller/ID still unpublished and never exported. */
        lane->control->source_bank_class = bank;
        /* The attached private control is unpublished and inactive.
         * No attempt has advanced and no report exists. */
        lane->control->attempt_limit =
            WL_EVALUATION_CONTROL_SOURCE_PHASE_CAPACITY;
        lane->report_status = WL_EVALUATION_CONTROL_SOURCE_REPORT_FACTORY;
        wl_evaluation_control_lifecycle_progress();
    }
    *out = bank;
    return 0;
}

int
wl_evaluation_control_source_bank_create(
    wl_evaluation_control_source_bank_t **out)
{
    return wl_evaluation_control_source_bank_create_parked(out, NULL, NULL);
}

int
wl_evaluation_control_source_context_begin(
    wl_evaluation_control_source_bank_t *bank,
    wl_evaluation_control_source_lane_t index,
    wl_evaluation_control_source_context_t *context)
{
    if (!bank || bank->identity != bank || !context
        || context->identity || context->bank || context->lane
        || context->thread_cookie
        || (unsigned)index >= WL_EVALUATION_CONTROL_SOURCE_LANES)
        return EINVAL;
    int rc = wl_evaluation_control_source_bank_lock(bank);
    if (rc) return rc;
    wl_evaluation_control_source_lane_state_t *lane = &bank->lanes[index];
    if (lane->retained_state != WL_EVALUATION_CONTROL_SOURCE_QUIESCENT
        || bank->closing || lane->context || lane->running
        || lane->callback_active) rc = EBUSY;
    if (!rc) {
        context->identity = context;
        context->bank = bank;
        context->lane = (unsigned)index;
        context->thread_cookie = &wl_evaluation_control_source_thread_cookie;
        lane->context = context;
    }
    wl_evaluation_control_source_bank_unlock(bank);
    return rc;
}

/* The admitted borrower owns the link until synchronous settlement.
 * A sealed resolver can already hold BANK here. Other threads cannot
 * replace this lane's controller or generation while it is linked. */
void
wl_evaluation_control_source_linked_progress(
    const wl_evaluation_control_source_context_t *context)
{
    if (!context || context->identity != context || !context->bank ||
        context->thread_cookie != &wl_evaluation_control_source_thread_cookie ||
        (context->lane != WL_EVALUATION_CONTROL_SOURCE_OPERATION &&
        context->lane != WL_EVALUATION_CONTROL_SOURCE_CLOSE)) return;
    const wl_evaluation_control_source_lane_state_t *lane =
        &context->bank->lanes[context->lane];
    if (lane->context == context && lane->control)
        wl_evaluation_control_held_progress(lane->control, lane->id);
}

int
wl_evaluation_control_source_context_end(
    wl_evaluation_control_source_context_t *context)
{
    if (!context || context->identity != context || !context->bank
        || context->lane >= WL_EVALUATION_CONTROL_SOURCE_LANES
        || context->thread_cookie !=
        &wl_evaluation_control_source_thread_cookie)
        return EINVAL;
    wl_evaluation_control_source_bank_t *bank = context->bank;
    if (bank->identity != bank) return EINVAL;
    int rc = wl_evaluation_control_source_bank_lock(bank);
    if (rc) return rc;
    wl_evaluation_control_source_lane_state_t *lane =
        &bank->lanes[context->lane];
    if (lane->context != context) rc = EINVAL;
    else if (lane->running || lane->callback_active
        || wl_evaluation_control_active_attempt_id(lane->control)
        || (lane->id && !lane->report_status)) rc = EBUSY;
    if (!rc) {
        lane->context = NULL;
        context->identity = NULL;
        context->bank = NULL;
        context->lane = 0;
        context->thread_cookie = NULL;
    }
    wl_evaluation_control_source_bank_unlock(bank);
    return rc;
}

wl_evaluation_control_source_phase_result_t
wl_evaluation_control_source_bank_run(
    wl_evaluation_control_source_context_t *context,
    const wl_evaluation_control_source_phase_policy_t *policy,
    wl_evaluation_control_source_action_fn action, void *payload)
{
    wl_evaluation_control_source_phase_result_t result = {EINVAL, 0, false};
    if (!context || context->identity != context || !context->bank
        || context->lane >= WL_EVALUATION_CONTROL_SOURCE_LANES
        || context->thread_cookie != &wl_evaluation_control_source_thread_cookie
        || !policy || !action || !policy->bootstrap_work
        || !policy->current_work || !policy->close_work
        || policy->bootstrap_work > WL_EVALUATION_CONTROL_QUANTUM
        || policy->current_work > WL_EVALUATION_CONTROL_QUANTUM
        || policy->close_work > WL_EVALUATION_CONTROL_QUANTUM)
        return result;
    wl_evaluation_control_source_bank_t *bank = context->bank;
    if (bank->identity != bank || payload == bank || payload == context)
        return result;
    int rc = wl_evaluation_control_source_bank_lock(bank);
    if (rc) {
        result.financial_result = rc; return result;
    }
    wl_evaluation_control_source_lane_state_t *lane =
        &bank->lanes[context->lane];
    if (bank->closing || lane->context != context || lane->running
        || lane->callback_active) {
        wl_evaluation_control_source_bank_unlock(bank);
        result.financial_result = EBUSY;
        return result;
    }
    rc = wl_evaluation_control_source_bank_rearm_phase(bank, context->lane);
    if (!rc) rc = wl_evaluation_control_begin(lane->control, lane);
    if (rc) {
        wl_evaluation_control_source_bank_unlock(bank);
        result.financial_result = rc;
        return result;
    }
    lane->id = wl_evaluation_control_active_attempt_id(lane->control);
    if (!lane->id) abort();
    lane->running = true;
    rc = wl_evaluation_control_source_bank_charge(lane, policy->bootstrap_work);
    if (!rc) rc = wl_evaluation_control_source_bank_current(bank, lane,
                context, policy);
    if (!rc) {
        lane->callback_active = true;
        wl_evaluation_control_source_bank_unlock(bank);
        /* SOURCE-only action: no bank/context/native-ID is an argument or
         * stored callback. A constructor executes immediately after CURRENT.
         * No BODY/user hook may be called by the admitted action. */
        result.action_result = action(payload);
        result.action_called = true;
        if (wl_evaluation_control_source_bank_lock(bank)) abort();
        lane->callback_active = false;
        rc = wl_evaluation_control_source_bank_charge(lane, policy->close_work);
    }
    int finished = wl_evaluation_control_source_bank_finish_phase(lane);
    result.financial_result = rc ? rc : finished;
    wl_evaluation_control_source_bank_unlock(bank);
    return result;
}

static int wl_evaluation_control_source_metadata_start(
    wl_evaluation_control_source_bank_t *bank, unsigned index,
    wl_evaluation_control_source_metadata_entry_t *entry, bool observe_only);

static bool
wl_evaluation_control_source_bank_unhosted(void)
{
    return !wl_evaluation_control_extrema_recursive_host
           && !wl_evaluation_control_extrema_outer_native
           && !wl_evaluation_control_extrema_bridge;
}

/* Synchronous SOURCE constructor activation. The canonical context never
 * leaves this stack; its lane association is cleared under the same mutex
 * after real phase settlement, including failed admissions/actions. */
#ifdef WL_SESSION_TEST_HOOKS
bool wl_evaluation_control_test_source_lexical_cancel_after_action;
bool wl_evaluation_control_test_source_lexical_cancel_before_action;
#endif

void
wl_evaluation_control_source_lexical_progress(
    const wl_evaluation_control_source_bank_t *bank)
{
    const wl_evaluation_control_source_context_t *context =
        wl_evaluation_control_lexical_action;
    if (context && context->bank == bank &&
        context->lane == WL_EVALUATION_CONTROL_SOURCE_OPERATION)
        wl_evaluation_control_source_linked_progress(context);
}

wl_evaluation_control_source_phase_result_t
wl_evaluation_control_source_bank_run_lexical(
    wl_evaluation_control_source_bank_t *bank,
    wl_evaluation_control_source_lane_t index,
    const wl_evaluation_control_source_phase_policy_t *policy,
    wl_evaluation_control_source_action_fn action, void *payload)
{
    wl_evaluation_control_source_phase_result_t result = {EINVAL, 0, false};
    if (!bank || bank->identity != bank
        || (unsigned)index >= WL_EVALUATION_CONTROL_SOURCE_LANES
        || !policy || !action || payload == bank
        || !policy->bootstrap_work || !policy->current_work
        || !policy->close_work
        || policy->bootstrap_work > WL_EVALUATION_CONTROL_QUANTUM
        || policy->current_work > WL_EVALUATION_CONTROL_QUANTUM
        || policy->close_work > WL_EVALUATION_CONTROL_QUANTUM)
        return result;
    int rc = wl_evaluation_control_source_bank_lock(bank);
    if (rc) {
        result.financial_result = rc; return result;
    }
    wl_evaluation_control_source_lane_state_t *lane = &bank->lanes[index];
    if (lane->retained_state != WL_EVALUATION_CONTROL_SOURCE_QUIESCENT
        || bank->closing || lane->context || lane->running
        || lane->callback_active) {
        wl_evaluation_control_source_bank_unlock(bank);
        result.financial_result = EBUSY;
        return result;
    }
    wl_evaluation_control_source_context_t context = {
        .identity = &context, .bank = bank, .lane = (unsigned)index,
        .thread_cookie = &wl_evaluation_control_source_thread_cookie
    };
    bool direct = wl_evaluation_control_source_bank_unhosted();
    if (direct) {
        rc = wl_evaluation_control_source_metadata_start(bank,
                (unsigned)index, NULL, false);
        if (!rc) lane->context = &context;
    } else {
        lane->context = &context;
        rc = wl_evaluation_control_source_bank_rearm_phase(bank,
                (unsigned)index);
        if (!rc) rc = wl_evaluation_control_begin(lane->control, lane);
    }
    if (rc) {
        lane->context = NULL;
        wl_evaluation_control_source_bank_unlock(bank);
        result.financial_result = rc;
        return result;
    }
    lane->id = wl_evaluation_control_active_attempt_id(lane->control);
    if (!lane->id) abort();
    lane->running = true;
    rc = wl_evaluation_control_source_bank_charge(lane, policy->bootstrap_work);
#ifdef WL_SESSION_TEST_HOOKS
    if (!rc && wl_evaluation_control_test_source_lexical_cancel_before_action) {
        wl_evaluation_control_test_source_lexical_cancel_before_action = false;
        wl_evaluation_control_request_cancel(lane->control);
    }
#endif
    if (!rc) rc = wl_evaluation_control_source_bank_current(bank, lane,
                &context, policy);
    if (!rc) {
        lane->callback_active = true;
        wl_evaluation_control_source_bank_unlock(bank);
        const wl_evaluation_control_source_context_t *previous =
            wl_evaluation_control_lexical_action;
        wl_evaluation_control_lexical_action = &context;
        result.action_result = action(payload);
        wl_evaluation_control_lexical_action = previous;
        result.action_called = true;
#ifdef WL_SESSION_TEST_HOOKS
        if (wl_evaluation_control_test_source_lexical_cancel_after_action) {
            wl_evaluation_control_test_source_lexical_cancel_after_action =
                false;
            wl_evaluation_control_request_cancel(lane->control);
        }
#endif
        if (wl_evaluation_control_source_bank_lock(bank)) abort();
        lane->callback_active = false;
        rc = wl_evaluation_control_source_bank_charge(lane, policy->close_work);
    }
    /* Recheck after the callback. Hosted settlement must still use
     * the full FINISH path with its outer progress callbacks. */
    int finished = direct && wl_evaluation_control_source_bank_unhosted() ?
        wl_evaluation_control_source_bank_finish_observed_constructor_phase(
        bank, (unsigned)index, &context, NULL, NULL) :
        wl_evaluation_control_source_bank_finish_phase(lane);
    result.financial_result = rc ? rc : finished;
    lane->context = NULL;
    wl_evaluation_control_source_bank_unlock(bank);
    return result;
}

/* Scalar sibling for the public STEP financial-continuation handoff. The
 * same generic FINISH/report verification and lexical BANK lifetime remain. */
int
wl_evaluation_control_source_bank_run_metadata(
    wl_evaluation_control_source_bank_t *bank,
    wl_evaluation_control_source_lane_t index,
    const wl_evaluation_control_source_phase_policy_t *policy,
    wl_evaluation_control_source_action_fn action, void *payload,
    wl_evaluation_control_source_metadata_outcome_t *outcome)
{
    if (!bank || bank->identity != bank
        || (unsigned)index >= WL_EVALUATION_CONTROL_SOURCE_LANES
        || !policy || !action || !outcome || payload == bank
        || !policy->bootstrap_work || !policy->current_work
        || !policy->close_work
        || policy->bootstrap_work > WL_EVALUATION_CONTROL_QUANTUM
        || policy->current_work > WL_EVALUATION_CONTROL_QUANTUM
        || policy->close_work > WL_EVALUATION_CONTROL_QUANTUM)
        return EINVAL;
    int rc = wl_evaluation_control_source_bank_lock(bank);
    if (rc) {
        return rc;
    }
    wl_evaluation_control_source_lane_state_t *lane = &bank->lanes[index];
    if (lane->retained_state != WL_EVALUATION_CONTROL_SOURCE_QUIESCENT
        || bank->closing || lane->context || lane->running
        || lane->callback_active) {
        wl_evaluation_control_source_bank_unlock(bank);
        return EBUSY;
    }
    wl_evaluation_control_source_context_t context = {
        .identity = &context, .bank = bank, .lane = (unsigned)index,
        .thread_cookie = &wl_evaluation_control_source_thread_cookie
    };
    lane->context = &context;
    rc = wl_evaluation_control_source_bank_rearm_phase(bank, (unsigned)index);
    if (!rc) rc = wl_evaluation_control_begin(lane->control, lane);
    if (rc) {
        lane->context = NULL;
        wl_evaluation_control_source_bank_unlock(bank);
        return rc;
    }
    lane->id = wl_evaluation_control_active_attempt_id(lane->control);
    if (!lane->id) abort();
    lane->running = true;
    rc = wl_evaluation_control_source_bank_charge(lane, policy->bootstrap_work);
#ifdef WL_SESSION_TEST_HOOKS
    if (!rc && wl_evaluation_control_test_source_lexical_cancel_before_action) {
        wl_evaluation_control_test_source_lexical_cancel_before_action = false;
        wl_evaluation_control_request_cancel(lane->control);
    }
#endif
    if (!rc) rc = wl_evaluation_control_source_bank_current(bank, lane,
                &context, policy);
    if (!rc) {
        lane->callback_active = true;
        wl_evaluation_control_locked_metadata_action = true;
        outcome->action_result = action(payload);
        wl_evaluation_control_locked_metadata_action = false;
        outcome->action_called = true;
#ifdef WL_SESSION_TEST_HOOKS
        if (wl_evaluation_control_test_source_lexical_cancel_after_action) {
            wl_evaluation_control_test_source_lexical_cancel_after_action =
                false;
            wl_evaluation_control_request_cancel(lane->control);
        }
#endif
        lane->callback_active = false;
        rc = wl_evaluation_control_source_bank_charge(lane, policy->close_work);
    }
    int finished = wl_evaluation_control_source_bank_finish_phase(lane);
    lane->context = NULL;
    wl_evaluation_control_source_bank_unlock(bank);
    return rc ? rc : finished;
}

#ifdef WL_SESSION_TEST_HOOKS
bool wl_evaluation_control_test_k3_reserve_cancel;
wl_evaluation_control_t *wl_evaluation_control_test_k3_reserve_witness;
uint64_t wl_evaluation_control_test_k3_reserve_witness_id;
unsigned wl_evaluation_control_test_source_metadata_cancel_at;
unsigned wl_evaluation_control_test_source_observation_cancel_at;
unsigned wl_evaluation_control_test_source_ack_refusals;
unsigned wl_evaluation_control_test_original_entry_cancel_at;
bool wl_evaluation_control_test_source_issued_cancel_before_finish;

static void
wl_evaluation_control_source_observation_test_cancel(
    wl_evaluation_control_source_lane_state_t *lane, unsigned checkpoint)
{
    if (wl_evaluation_control_test_source_observation_cancel_at == checkpoint) {
        wl_evaluation_control_test_source_observation_cancel_at = 0;
        wl_evaluation_control_request_cancel(lane->control);
    }
}

static void
wl_evaluation_control_source_metadata_test_cancel(
    wl_evaluation_control_source_lane_state_t *lane, unsigned checkpoint)
{
    if (wl_evaluation_control_test_source_metadata_cancel_at == checkpoint) {
        wl_evaluation_control_test_source_metadata_cancel_at = 0;
        wl_evaluation_control_request_cancel(lane->control);
    }
}
#endif

/* The actual uint64 field has the width/alignment assertions in mem_ledger.h.
 * Publishing inactive needs release ordering, not a returned old RMW value.
 * MSVC's exact-width Interlocked exchange supplies at least that ordering. */
static void
wl_evaluation_control_financier_publish_inactive(
    wl_evaluation_control_t *control)
{
    WL_RECEIPT_FINISH(control);
    control->active = false;
#ifdef _MSC_VER
    (void)_InterlockedExchange64(
        (volatile __int64 *)&control->active_attempt_id, 0);
#else
    atomic_store_explicit(&control->active_attempt_id, 0, memory_order_release);
#endif
}

/* The old private financier has already returned its sticky stop. Keep it
 * live through the report write and its last cut, then clear the donor
 * pointer under its own mutex before observing the recipient alone. */
int
wl_evaluation_control_extrema_replacement_finish(
    wl_evaluation_control_extrema_replacement_t *handoff, const void *owner)
{
    wl_evaluation_control_t *old = handoff->donor;
    if (wl_mutex_lock(&old->mutex)) return EIO;
    if (old->owner != owner || old->source_bank_class || !old->active
        || old->attempt_id != handoff->donor_id || old->accounting_error
        || (old->stop != WL_EVALUATION_CONTROL_CANCELLED
        && old->stop != WL_EVALUATION_CONTROL_WORK_LIMIT)) {
        wl_mutex_unlock(&old->mutex);
        return EINVAL;
    }
    wl_evaluation_control_extrema_replacement_cut(handoff);
    old->completed = (wl_evaluation_control_report_t){
        .attempt_id = handoff->donor_id, .limit = old->attempt_limit,
        .consumed = old->consumed, .stop_reason = old->stop,
        .execution_status = 0, .cleanup_status = 0, .result = (int)old->stop
    };
    wl_evaluation_control_extrema_replacement_cut(handoff);
    WL_EVALUATION_CONTROL_NEUTRAL_READ(old);
    wl_evaluation_control_financier_publish_inactive(old);
    handoff->donor = NULL;
    if (wl_mutex_unlock(&old->mutex)) abort();
    return 0;
}

/* BANK is locked and its actual lane was selected by the checked issuer.
 * This shares the real controller critical section for owned private rearm,
 * BEGIN, the first locked zero and its refusal FINISH/readback. Ordinary
 * counted source throughout; it is not an exact-nine Native interior. */
static int
wl_evaluation_control_source_metadata_start(
    wl_evaluation_control_source_bank_t *bank, unsigned index,
    wl_evaluation_control_source_metadata_entry_t *entry, bool observe_only)
{
    wl_evaluation_control_source_lane_state_t *lane = &bank->lanes[index];
    wl_evaluation_control_t *control = lane->control;
    /* Lexical and destroy callers have already checked quiescence
     * under this BANK lock. Only a sealed, settled report retains
     * the fixed id, owner pair and capacity across this handoff. */
    bool fixed = !entry && lane->report_status ==
        WL_EVALUATION_CONTROL_SOURCE_REPORT_FIXED_REARM;
    if (!fixed) {
        if (lane->retained_state != WL_EVALUATION_CONTROL_SOURCE_QUIESCENT
            || !control || lane->context || lane->running ||
            lane->callback_active
            || (lane->id && !lane->report_status)) return EBUSY;
        if (wl_mutex_lock(&control->mutex)) return EIO;
#ifdef _MSC_VER
        uint64_t references = (uint64_t)atomic_fetch_add_explicit(
            &control->references, UINT64_C(0), memory_order_acquire);
#else
        uint64_t references = atomic_load_explicit(&control->references,
                memory_order_acquire);
#endif
        if (control->source_bank_class != bank || control->owner != lane
            || references != UINT64_C(2) || control->active
            || wl_evaluation_control_active_attempt_id(control)
            || control->configured_limit !=
            WL_EVALUATION_CONTROL_SOURCE_PHASE_CAPACITY) {
            if (wl_mutex_unlock(&control->mutex)) abort();
            return EBUSY;
        }
        /* This exact Source class alone may reuse its private id space, after
         * the prior actual report and ref2/quiescence proof. No Original reset. */
        control->attempt_id = 1;
        control->attempt_limit = control->configured_limit;
        control->accounting_error = 0;
        lane->id = 1;
    }
    control->active = true;
    control->stop = WL_EVALUATION_CONTROL_NONE;
    control->consumed = 0;
    WL_RECEIPT_ISSUE(control);
    (void)atomic_exchange_explicit(&control->active_attempt_id,
        control->attempt_id, memory_order_release);
    /* Only cancellation can race the active publication. BOOT owns
     * the disposition. The BANK lock excludes accounting readers. */
    if (!entry) WL_EVALUATION_CONTROL_NEUTRAL_READ(control);
    lane->charged_total = 0;
    lane->report_status = WL_EVALUATION_CONTROL_SOURCE_REPORT_UNVERIFIED;
    lane->running = true;
    if (!entry) {
        if (!fixed && wl_mutex_unlock(&control->mutex)) abort();
        return 0;
    }
    entry->begun = true;
#ifdef WL_SESSION_TEST_HOOKS
    wl_evaluation_control_source_metadata_test_cancel(lane, 1);
#endif
    /* Same actual locked charge as charge_attempt after the exact generation
     * was just published under this still-held mutex. Cancellation is sticky. */
    int rc = wl_evaluation_control_charge_locked(control, 0);
    entry->checkpoint_result = rc;
    if (rc || observe_only) {
        int execution = control->accounting_error;
        int result = execution ? execution : (int)control->stop;
        control->completed = (wl_evaluation_control_report_t){
            .attempt_id = control->attempt_id, .limit = control->attempt_limit,
            .consumed = control->consumed, .stop_reason = control->stop,
            .execution_status = execution, .cleanup_status = 0, .result = result
        };
        wl_evaluation_control_financier_publish_inactive(control);
        const wl_evaluation_control_report_t *report = &control->completed;
        if (report->attempt_id != lane->id
            || report->limit != WL_EVALUATION_CONTROL_SOURCE_PHASE_CAPACITY
            || report->consumed != lane->charged_total
            || report->stop_reason != rc || report->execution_status
            || report->cleanup_status || report->result != rc
            || control->active ||
            wl_evaluation_control_active_attempt_id(control))
            abort();
        lane->report_status = WL_EVALUATION_CONTROL_SOURCE_REPORT_VERIFIED;
        lane->running = false;
        entry->settled = true;
    }
    if (wl_mutex_unlock(&control->mutex)) abort();
    return rc;
}

/* Only a live issued BANK is accepted here; no arbitrary controller input.
 * All non-atomic state of these private controllers is serialized by BANK:
 * no API loans a callable control/owner/id pair, unlocked ordinary callbacks
 * retain running/context/callback exclusion, and unlocked cancellation touches
 * only the atomic flag. Creation is unpublished; teardown first marks closing.
 * Generic controller/BANK methods retain their existing mutexes/readbacks. */
int
wl_evaluation_control_source_metadata_enter_observed(
    wl_evaluation_control_source_bank_t *bank,
    wl_evaluation_control_source_context_t *context,
    wl_evaluation_control_t *original, uint64_t id)
{
    if (original) wl_evaluation_control_extrema_retirement_progress(original,
            id);
    if (wl_evaluation_control_locked_metadata_action) return -EBUSY;
    if (wl_mutex_lock(&bank->mutex)) return -EIO;
    if (original) wl_evaluation_control_extrema_retirement_bank_cut(bank);
    wl_evaluation_control_source_lane_state_t *lane =
        &bank->lanes[WL_EVALUATION_CONTROL_SOURCE_OPERATION];
    if (lane->retained_state != WL_EVALUATION_CONTROL_SOURCE_QUIESCENT
        || bank->closing || !lane->control || lane->context || lane->running
        || lane->callback_active || lane->observation
        || (lane->id && !lane->report_status)) {
        wl_evaluation_control_source_bank_unlock(bank); return -EBUSY;
    }
    if (original) wl_evaluation_control_extrema_retirement_bank_cut(bank);
    wl_evaluation_control_t *control = lane->control;
    /* Fixed settlement publishes inactivity under this same lock. It
     * retains the sealed owner, ref pair, fixed id and capacity. Other
     * settled reports retain the full rearm path. */
    if (lane->report_status !=
        WL_EVALUATION_CONTROL_SOURCE_REPORT_FIXED_REARM) {
        if (lane->report_status !=
            WL_EVALUATION_CONTROL_SOURCE_REPORT_FACTORY) {
#ifdef _MSC_VER
            uint64_t references = (uint64_t)_InterlockedCompareExchange64(
                (volatile __int64 *)&control->references, 0, 0);
#else
            uint64_t references = atomic_load_explicit(&control->references,
                    memory_order_acquire);
#endif
            if (control->source_bank_class != bank || control->owner != lane
                || references != UINT64_C(2) || control->active
                || wl_evaluation_control_active_attempt_id(control)
                || control->configured_limit !=
                WL_EVALUATION_CONTROL_SOURCE_PHASE_CAPACITY) {
                wl_evaluation_control_source_bank_unlock(bank); return -EBUSY;
            }
            control->attempt_limit =
                WL_EVALUATION_CONTROL_SOURCE_PHASE_CAPACITY;
            control->accounting_error = 0;
        }
        control->attempt_id = 1; lane->id = 1;
    }
    if (original) {
        const wl_evaluation_control_extrema_bank_t *lease =
            wl_evaluation_control_extrema_bank;
        if (lease && lease->retirement && lease->bank == bank)
            (void)wl_evaluation_control_extrema_retirement_sample(lease, NULL);
        else
            wl_evaluation_control_extrema_retirement_progress(original, id);
    }
    /* Actual proved Source-only private rearm/BEGIN, not an Original reset. */
    control->active = true;
    control->stop = WL_EVALUATION_CONTROL_NONE;
#ifdef _MSC_VER
    (void)_InterlockedExchange64(
        (volatile __int64 *)&control->active_attempt_id, 1);
#else
    atomic_store_explicit(&control->active_attempt_id, 1, memory_order_release);
#endif
    lane->running = true;
#ifdef WL_SESSION_TEST_HOOKS
    wl_evaluation_control_source_metadata_test_cancel(lane, 1);
#endif
    /* The real generation is active. This cancellation observation does
     * not read consumption. BANK still excludes every reader of the private
     * report and accounting fields until their initialization below. */
#ifdef _MSC_VER
    uint64_t cancelled = (uint64_t)_InterlockedExchangeAdd64(
        (volatile __int64 *)&control->cancelled, 0);
#else
    uint64_t cancelled = atomic_fetch_add_explicit(&control->cancelled, 0,
            memory_order_relaxed);
#endif
    lane->charged_total = 0;
    lane->report_status = WL_EVALUATION_CONTROL_SOURCE_REPORT_UNVERIFIED;
    control->consumed = 0;
    WL_RECEIPT_ISSUE(control);
    if (cancelled) {
        control->stop = WL_EVALUATION_CONTROL_CANCELLED;
        /* Every field is the real just-initialized/observed state, under
         * BANK exclusion with no intervening callback or non-atomic writer. */
        control->completed = (wl_evaluation_control_report_t){
            .attempt_id = 1,
            .limit = WL_EVALUATION_CONTROL_SOURCE_PHASE_CAPACITY,
            .consumed = 0, .stop_reason = WL_EVALUATION_CONTROL_CANCELLED,
            .execution_status = 0, .cleanup_status = 0,
            .result = WL_EVALUATION_CONTROL_CANCELLED
        };
        WL_RECEIPT_FINISH(control);
        control->active = false;
#ifdef _MSC_VER
        (void)_InterlockedExchange64(
            (volatile __int64 *)&control->active_attempt_id, 0);
#else
        atomic_store_explicit(&control->active_attempt_id, 0,
            memory_order_release);
#endif
        lane->report_status = WL_EVALUATION_CONTROL_SOURCE_REPORT_VERIFIED;
        lane->running = false;
        if (wl_mutex_unlock(&bank->mutex)) abort();
        return WL_EVALUATION_CONTROL_SOURCE_METADATA_INITIAL_CANCELLED;
    }
    if (original) {
        WL_EVALUATION_CONTROL_NEUTRAL_READ(control);
        const wl_evaluation_control_extrema_bank_t *lease =
            wl_evaluation_control_extrema_bank;
        if (lease && lease->retirement && lease->bank == bank)
            (void)wl_evaluation_control_extrema_retirement_sample(lease,
                control);
        else
            wl_evaluation_control_extrema_retirement_progress(original, id);
        WL_EVALUATION_CONTROL_NEUTRAL_READ(control);
    }
    context->identity = context; context->bank = bank;
    context->lane = WL_EVALUATION_CONTROL_SOURCE_OPERATION;
    context->thread_cookie = &wl_evaluation_control_source_thread_cookie;
    lane->context = context;
    if (original) wl_evaluation_control_extrema_retirement_bank_cut(bank);
    wl_evaluation_control_source_bank_unlock(bank);
    return WL_EVALUATION_CONTROL_SOURCE_METADATA_OPEN;
}

int
wl_evaluation_control_source_metadata_enter_issued(
    wl_evaluation_control_source_bank_t *bank,
    wl_evaluation_control_source_context_t *context)
{
    return wl_evaluation_control_source_metadata_enter_observed(bank, context,
               NULL, 0);
}

/* BANK alone serializes this unloaned fixed family. Generic Normal and
 * Original APIs retain their independent mutex and accounting contracts. */
static int
wl_evaluation_control_source_observation_zero_locked(
    wl_evaluation_control_source_lane_state_t *lane)
{
    wl_evaluation_control_t *control = lane->control;
    const wl_evaluation_control_extrema_bank_t *lease =
        wl_evaluation_control_extrema_bank;
    if (lease && lease->retirement && lease->operation == control &&
        control->active){
        wl_evaluation_control_extrema_retirement_sample(lease, control);
        if (WL_EVALUATION_CONTROL_SAMPLE_CANCEL(control) && !control->stop)
            control->stop = WL_EVALUATION_CONTROL_CANCELLED;
        return (int)control->stop;
    }
    if (control->stop != WL_EVALUATION_CONTROL_NONE) return (int)control->stop;
    if (lease &&
        lane == &lease->bank->lanes[WL_EVALUATION_CONTROL_SOURCE_OPERATION]){
        wl_evaluation_control_t *original = lease->original.control;
        if (WL_EVALUATION_CONTROL_SAMPLE_CANCEL(control))
            return control->stop = WL_EVALUATION_CONTROL_CANCELLED;
        /* BANK is held and the attached Original's mutex cannot enter BANK.
         * An intervening FINISH/BEGIN makes this exact prior generation inert. */
        if (wl_mutex_lock(&original->mutex)) abort();
        bool live = original->owner == lease->original.owner &&
            original->active &&
            original->attempt_id == lease->original.id;
        if (live) WL_EVALUATION_CONTROL_NEUTRAL_READ(original);
        if (WL_EVALUATION_CONTROL_SAMPLE_CANCEL(control))
            control->stop = WL_EVALUATION_CONTROL_CANCELLED;
        if (live) WL_EVALUATION_CONTROL_NEUTRAL_READ(original);
        if (wl_mutex_unlock(&original->mutex)) abort();
    }
    if (WL_EVALUATION_CONTROL_SAMPLE_CANCEL(control))
        control->stop = WL_EVALUATION_CONTROL_CANCELLED;
    return (int)control->stop;
}

static void
wl_evaluation_control_source_observation_settle_locked(
    wl_evaluation_control_source_lane_state_t *lane,
    wl_evaluation_control_source_context_t *context)
{
    wl_evaluation_control_t *control = lane->control;
    /* The real final receipt arms this exclusive generic OPERATION. Open the
     * already attached Normal reserve before publishing the stopped BANK
     * report. No reverse private-to-BANK nesting exists for this subject. */
    wl_evaluation_control_source_ack_reserve_t *ack =
        context &&
        lane->observation == WL_EVALUATION_CONTROL_SOURCE_OBSERVATION_GENERIC ?
        context->bank->ack : NULL;
    bool opened = false;
    if (ack && ack->armed) {
        ack->armed = false;
        if (control->stop && !ack->id) {
            wl_evaluation_control_attempt_begin_result_t next;
#ifdef WL_SESSION_TEST_HOOKS
            if (wl_evaluation_control_test_source_ack_refusals) {
                --wl_evaluation_control_test_source_ack_refusals;
                next = (wl_evaluation_control_attempt_begin_result_t){
                    .protocol = EBUSY
                };
            } else
#endif
            next = wl_evaluation_control_private_source_begin_observed(
                *ack->owner, (const void *)ack->owner);
            /* The stop outlives this context even when BEGIN refuses.
             * A zero ID conveys no payment authority. */
            ack->stopped = (int)control->stop;
            if (!next.protocol) {
                ack->id = next.attempt_id;
                opened = true;
                (void)wl_evaluation_control_private_source_sample(ack->owner,
                    ack->id);
            }
        }
    }
    if (context) wl_evaluation_control_extrema_retirement_bank_cut(
            context->bank);
    if (wl_evaluation_control_classifier_observation.control == control)
        wl_evaluation_control_classifier_observation.control = NULL;
    control->completed = (wl_evaluation_control_report_t){
        .attempt_id = 1, .limit = WL_EVALUATION_CONTROL_SOURCE_PHASE_CAPACITY,
        .consumed = lane->charged_total, .stop_reason = control->stop,
        .execution_status = 0, .cleanup_status = 0, .result = (int)control->stop
    };
    lane->report_status = WL_EVALUATION_CONTROL_SOURCE_REPORT_FIXED_REARM;
    lane->running = false;
    lane->observation = WL_EVALUATION_CONTROL_SOURCE_OBSERVATION_NONE;
    lane->context = NULL;
    if (context) {
        if (context == context->bank->parked_slot) context->bank->parked_id = 0;
        wl_evaluation_control_extrema_retirement_bank_cut(context->bank);
        context->identity = NULL;
    }
    /* Hold the real OPERATION until both the fixed report and the
     * context retirement are complete under BANK exclusion. */
    WL_EVALUATION_CONTROL_NEUTRAL_READ(control);
    wl_evaluation_control_financier_publish_inactive(control);
    if (opened) (void)wl_evaluation_control_private_source_sample(ack->owner,
            ack->id);
}

/* Success holds BANK exclusion. The birth slot is part of the proof, so an
* alias containing the same BANK pointer cannot settle the stable owner. */
static int
wl_evaluation_control_source_retained_lock(
    wl_evaluation_control_source_bank_t **slot,
    wl_evaluation_control_source_lane_state_t **out)
{
    if (!slot || !*slot || (*slot)->identity != *slot
        || (*slot)->owner_slot != slot) return EINVAL;
    wl_evaluation_control_source_bank_t *bank = *slot;
    int rc = wl_evaluation_control_source_bank_lock(bank);
    if (rc) return rc;
    wl_evaluation_control_source_lane_state_t *lane =
        &bank->lanes[WL_EVALUATION_CONTROL_SOURCE_OPERATION];
    wl_evaluation_control_t *control = lane->control;
    if (bank->closing || !control || control->source_bank_class != bank
        || control->owner != lane
        || atomic_load_explicit(&control->references, memory_order_acquire) != 2
        || control->configured_limit !=
        WL_EVALUATION_CONTROL_SOURCE_PHASE_CAPACITY
        || lane->context || lane->callback_active || lane->observation) {
        wl_evaluation_control_source_bank_unlock(bank); return EBUSY;
    }
    *out = lane;
    return 0;
}

static bool
wl_evaluation_control_source_retained_active(
    const wl_evaluation_control_source_lane_state_t *lane)
{
    const wl_evaluation_control_t *control = lane->control;
    return lane->running && !lane->report_status && lane->id == 1
           && control->active && control->attempt_id == lane->id
           && wl_evaluation_control_active_attempt_id(lane->control) == lane->id
           && control->attempt_limit ==
           WL_EVALUATION_CONTROL_SOURCE_PHASE_CAPACITY
           && control->consumed == lane->charged_total
           && control->consumed <= control->attempt_limit
           && !control->accounting_error;
}

int
wl_evaluation_control_source_standby_prepare_owned(
    wl_evaluation_control_source_bank_t **slot,
    wl_evaluation_control_source_retained_output_t *out)
{
    if (!out) return EINVAL;
    wl_evaluation_control_source_lane_state_t *lane;
    int rc = wl_evaluation_control_source_retained_lock(slot, &lane);
    if (rc) return rc;
    wl_evaluation_control_source_bank_t *bank = *slot;
    wl_evaluation_control_t *control = lane->control;
    if (lane->retained_state != WL_EVALUATION_CONTROL_SOURCE_QUIESCENT
        || lane->running || control->active
        || wl_evaluation_control_active_attempt_id(control)
        || (lane->id && !lane->report_status)) {
        wl_evaluation_control_source_bank_unlock(bank); return EBUSY;
    }
    control->attempt_id = 1; lane->id = 1;
    lane->charged_total = 0;
    lane->report_status = WL_EVALUATION_CONTROL_SOURCE_REPORT_UNVERIFIED;
    control->active = true;
    control->attempt_limit = WL_EVALUATION_CONTROL_SOURCE_PHASE_CAPACITY;
    control->consumed = 0; control->stop = WL_EVALUATION_CONTROL_NONE;
    WL_RECEIPT_ISSUE(control);
    control->accounting_error = 0;
    atomic_store_explicit(&control->active_attempt_id, 1, memory_order_release);
    lane->running = true;
    lane->retained_state = WL_EVALUATION_CONTROL_SOURCE_STANDBY;
#ifdef WL_SESSION_TEST_HOOKS
    wl_evaluation_control_source_observation_test_cancel(lane, 1);
#endif
    rc = wl_evaluation_control_source_observation_zero_locked(lane);
    if (rc) lane->retained_state =
            WL_EVALUATION_CONTROL_SOURCE_STOPPED_STANDBY;
    out->financial_result = rc;
    out->state = lane->retained_state;
    out->opened = !rc;
    out->report_verified = lane->report_status >=
        WL_EVALUATION_CONTROL_SOURCE_REPORT_VERIFIED;
    wl_evaluation_control_source_bank_unlock(bank);
    return 0;
}

int
wl_evaluation_control_source_metadata_enter_retained_owned(
    wl_evaluation_control_source_bank_t **slot,
    wl_evaluation_control_source_context_t *context,
    wl_evaluation_control_source_retained_output_t *out)
{
    if (!out || !context || context->identity || context->bank
        || context->lane || context->thread_cookie) return EINVAL;
    wl_evaluation_control_source_lane_state_t *lane;
    int rc = wl_evaluation_control_source_retained_lock(slot, &lane);
    if (rc) return rc;
    wl_evaluation_control_source_bank_t *bank = *slot;
    wl_evaluation_control_t *control = lane->control;
    if (lane->retained_state != WL_EVALUATION_CONTROL_SOURCE_QUIESCENT
        || lane->running || control->active
        || wl_evaluation_control_active_attempt_id(control)
        || (lane->id && !lane->report_status)) {
        wl_evaluation_control_source_bank_unlock(bank); return EBUSY;
    }
    control->attempt_id = 1; lane->id = 1;
    lane->charged_total = 0;
    lane->report_status = WL_EVALUATION_CONTROL_SOURCE_REPORT_UNVERIFIED;
    control->active = true;
    control->attempt_limit = WL_EVALUATION_CONTROL_SOURCE_PHASE_CAPACITY;
    control->consumed = 0; control->stop = WL_EVALUATION_CONTROL_NONE;
    WL_RECEIPT_ISSUE(control);
    control->accounting_error = 0;
    atomic_store_explicit(&control->active_attempt_id, 1, memory_order_release);
    lane->running = true;
    lane->retained_state = WL_EVALUATION_CONTROL_SOURCE_METADATA;
#ifdef WL_SESSION_TEST_HOOKS
    wl_evaluation_control_source_metadata_test_cancel(lane, 1);
#endif
    rc = wl_evaluation_control_source_observation_zero_locked(lane);
    if (rc) lane->retained_state = WL_EVALUATION_CONTROL_SOURCE_STOPPED_STANDBY;
    else {
        context->identity = context; context->bank = bank;
        context->lane = WL_EVALUATION_CONTROL_SOURCE_OPERATION;
        context->thread_cookie = &wl_evaluation_control_source_thread_cookie;
        lane->context = context;
    }
    out->financial_result = rc;
    out->state = lane->retained_state;
    out->opened = !rc;
    out->report_verified = false;
    wl_evaluation_control_source_bank_unlock(bank);
    return 0;
}

/* Continue only an actual retained metadata activation. The ordinary active
 * proof admits its real metadata extent, not just observation's fixed ten. */
static bool
wl_evaluation_control_source_retained_metadata_valid(
    const wl_evaluation_control_source_bank_t *bank,
    const wl_evaluation_control_source_lane_state_t *lane)
{
    const wl_evaluation_control_t *control = lane->control;
    return bank->identity == bank && !bank->closing && bank->owner_slot
           && *bank->owner_slot == bank
           && control && control->source_bank_class == bank
           && control->owner == lane
           && atomic_load_explicit(&control->references,
               memory_order_acquire) == 2
           && control->configured_limit ==
           WL_EVALUATION_CONTROL_SOURCE_PHASE_CAPACITY
           && wl_evaluation_control_source_retained_active(lane);
}

/* Only zero observation projects the closed STANDBY invariant. Every writer
 * into that variant proves the full tuple; legacy writers require Q before
 * mutation. Positive attach, FRAME and FINISH/ACK still check the full tuple. */
int
wl_evaluation_control_source_standby_observe_owned(
    wl_evaluation_control_source_bank_t **slot,
    wl_evaluation_control_source_retained_output_t *out)
{
    if (!out || !slot) return EINVAL;
    wl_evaluation_control_source_bank_t *bank = *slot;
    if (!bank || bank->identity != bank ||
        bank->owner_slot != slot) return EINVAL;
    int rc = wl_evaluation_control_source_bank_lock(bank);
    if (rc) return rc;
    wl_evaluation_control_source_lane_state_t *lane =
        &bank->lanes[WL_EVALUATION_CONTROL_SOURCE_OPERATION];
    wl_evaluation_control_t *control = lane->control;
    if (bank->closing || !control || control->source_bank_class != bank
        || control->owner != lane
        || atomic_load_explicit(&control->references,
        memory_order_acquire) != UINT64_C(2)) {
        wl_evaluation_control_source_bank_unlock(bank); return EBUSY;
    }
    wl_evaluation_control_source_financial_state_t state = lane->retained_state;
    if (state != WL_EVALUATION_CONTROL_SOURCE_STANDBY
        && state != WL_EVALUATION_CONTROL_SOURCE_STOPPED_STANDBY) {
        /* Preserve the legacy busy-before-variant refusal, including a real
        * FRAME context. A mode tag cannot hide an occupied legacy owner. */
        rc = lane->context || lane->callback_active || lane->observation
            || control->configured_limit !=
            WL_EVALUATION_CONTROL_SOURCE_PHASE_CAPACITY
            ? EBUSY : EINVAL;
        wl_evaluation_control_source_bank_unlock(bank); return rc;
    }
    if (lane->id != 1) {
        wl_evaluation_control_source_bank_unlock(bank); return EINVAL;
    }
#ifdef _MSC_VER
    uint64_t active = (uint64_t)_InterlockedCompareExchange64(
        (volatile __int64 *)&control->active_attempt_id, 0, 0);
#else
    uint64_t active = atomic_load_explicit(&control->active_attempt_id,
            memory_order_acquire);
#endif
    if (active != lane->id) {
        wl_evaluation_control_source_bank_unlock(bank); return EINVAL;
    }
#ifdef WL_SESSION_TEST_HOOKS
    wl_evaluation_control_source_observation_test_cancel(lane, 4);
#endif
    rc = wl_evaluation_control_source_observation_zero_locked(lane);
    if (rc) {
        lane->retained_state = WL_EVALUATION_CONTROL_SOURCE_STOPPED_STANDBY;
        out->financial_result = rc;
        out->state = WL_EVALUATION_CONTROL_SOURCE_STOPPED_STANDBY;
        out->opened = false;
    } else {
        out->financial_result = 0;
        out->state = state;
        out->opened = true;
    }
    /* Both real active variants have no FINISH report. Report ACK is proved
     * only in full handoff; no negative result stands in for that receipt. */
    out->report_verified = false;
    wl_evaluation_control_source_bank_unlock(bank);
    return 0;
}

/* STANDBY is the closed, uncharged variant: only full checked prepare enters
 * it. Legacy and fresh metadata writers require Q, ordinary attach leaves it
 * for FRAME, and this zero-only conversion leaves it for METADATA. No writer
 * may alter its extent/accounting/report or automatic-context facts in place.
 * Actual class/ref/owner/saved/current checks remain mandatory here; the full
 * positive metadata continuation independently authenticates its live tuple. */
int
wl_evaluation_control_source_metadata_attach_retained_owned(
    wl_evaluation_control_source_bank_t **slot,
    wl_evaluation_control_source_context_t *context,
    wl_evaluation_control_source_retained_output_t *out)
{
    if (!out || !context || context->identity || context->bank
        || context->lane || context->thread_cookie || !slot) return EINVAL;
    wl_evaluation_control_source_bank_t *bank = *slot;
    if (!bank || bank->identity != bank ||
        bank->owner_slot != slot) return EINVAL;
    int rc = wl_evaluation_control_source_bank_lock(bank);
    if (rc) return rc;
    wl_evaluation_control_source_lane_state_t *lane =
        &bank->lanes[WL_EVALUATION_CONTROL_SOURCE_OPERATION];
    wl_evaluation_control_t *control = lane->control;
    if (bank->closing || !control || control->source_bank_class != bank
        || control->owner != lane
        || atomic_load_explicit(&control->references,
        memory_order_acquire) != 2) {
        wl_evaluation_control_source_bank_unlock(bank); return EBUSY;
    }
    if (lane->retained_state != WL_EVALUATION_CONTROL_SOURCE_STANDBY) {
        wl_evaluation_control_source_bank_unlock(bank); return EBUSY;
    }
    if (lane->id != 1) {
        wl_evaluation_control_source_bank_unlock(bank); return EINVAL;
    }
#ifdef _MSC_VER
    uint64_t active = (uint64_t)_InterlockedCompareExchange64(
        (volatile __int64 *)&control->active_attempt_id, 0, 0);
#else
    uint64_t active = atomic_load_explicit(&control->active_attempt_id,
            memory_order_acquire);
#endif
    if (active != lane->id) {
        wl_evaluation_control_source_bank_unlock(bank); return EINVAL;
    }
#ifdef WL_SESSION_TEST_HOOKS
    wl_evaluation_control_source_metadata_test_cancel(lane, 1);
#endif
    rc = wl_evaluation_control_source_observation_zero_locked(lane);
    if (rc) lane->retained_state = WL_EVALUATION_CONTROL_SOURCE_STOPPED_STANDBY;
    else {
        context->identity = context; context->bank = bank;
        context->lane = WL_EVALUATION_CONTROL_SOURCE_OPERATION;
        context->thread_cookie = &wl_evaluation_control_source_thread_cookie;
        lane->context = context;
        lane->retained_state = WL_EVALUATION_CONTROL_SOURCE_METADATA;
    }
    out->financial_result = rc;
    out->state = lane->retained_state;
    out->opened = !rc;
    out->report_verified = false;
    wl_evaluation_control_source_bank_unlock(bank);
    return 0;
}

#ifdef WL_SESSION_TEST_HOOKS
static int
wl_evaluation_control_test_source_retained_rejection(
    wl_evaluation_control_source_bank_t **slot, unsigned fault,
    wl_evaluation_control_source_retained_output_t *out, unsigned target)
{
    if (!out || fault < 1 || fault > 6) return EINVAL;
    wl_evaluation_control_source_lane_state_t *lane;
    int rc = wl_evaluation_control_source_retained_lock(slot, &lane);
    if (rc) return rc;
    wl_evaluation_control_source_bank_t *bank = *slot;
    bool allowed = target == 2 ?
        lane->retained_state >= WL_EVALUATION_CONTROL_SOURCE_PF_FROZEN
        && lane->retained_state <= WL_EVALUATION_CONTROL_SOURCE_PF_VERIFIED :
        (lane->retained_state == WL_EVALUATION_CONTROL_SOURCE_STANDBY
        || lane->retained_state == WL_EVALUATION_CONTROL_SOURCE_STOPPED_STANDBY)
        && wl_evaluation_control_source_retained_active(lane);
    if (!allowed || target > 2) {
        wl_evaluation_control_source_bank_unlock(bank); return EBUSY;
    }
    wl_evaluation_control_t *control = lane->control;
    const wl_evaluation_control_source_bank_t *original_class =
        control->source_bank_class;
    const void *owner = control->owner;
    uint64_t id = lane->id, consumed = control->consumed, active = 0;
    wl_evaluation_control_stop_t stop = control->stop;
    wl_evaluation_control_source_report_status_t report_status =
        lane->report_status;
    wl_evaluation_control_source_financial_state_t state = lane->retained_state;
    int other_owner = 0;
    if (fault == 1) control->source_bank_class = NULL;
    if (fault == 2) control->owner = &other_owner;
    if (fault == 3 && wl_evaluation_control_retain(control)) abort();
    if (fault == 4) lane->id = 2;
    if (fault ==
        5) active = atomic_exchange_explicit(&control->active_attempt_id,
                UINT64_C(2), memory_order_release);
    if (fault == 6) lane->control = NULL;
    wl_evaluation_control_source_bank_unlock(bank);
    /* Actual API locks BANK; only this test owns the temporary bad tuple. */
    if (target == 2)
        rc = wl_evaluation_control_source_financial_progress_owned(slot, out);
    else if (target == 1) {
        wl_evaluation_control_source_context_t context = {0};
        rc = wl_evaluation_control_source_metadata_attach_retained_owned(slot,
                &context, out);
        if (context.identity || context.bank || context.thread_cookie
            || context.lane) abort();
    } else rc = wl_evaluation_control_source_standby_observe_owned(slot, out);
    if (wl_evaluation_control_source_bank_lock(bank)) abort();
    control->source_bank_class = original_class; control->owner = owner;
    if (fault == 3) wl_evaluation_control_release(control);
    lane->id = id; lane->control = control;
    if (fault == 5) (void)atomic_exchange_explicit(&control->active_attempt_id,
            active, memory_order_release);
    if (control->consumed != consumed || control->stop != stop
        || lane->retained_state != state || lane->context ||
        lane->report_status != report_status
        || lane->observation || lane->callback_active || !lane->running)
        abort();
    wl_evaluation_control_source_bank_unlock(bank);
    return rc;
}

int
wl_evaluation_control_test_source_standby_rejection(
    wl_evaluation_control_source_bank_t **slot, unsigned fault,
    wl_evaluation_control_source_retained_output_t *out)
{
    return wl_evaluation_control_test_source_retained_rejection(slot, fault,
               out, 0);
}

int
wl_evaluation_control_test_source_metadata_attach_rejection(
    wl_evaluation_control_source_bank_t **slot, unsigned fault,
    wl_evaluation_control_source_retained_output_t *out)
{
    return wl_evaluation_control_test_source_retained_rejection(slot, fault,
               out, 1);
}

int
wl_evaluation_control_test_source_financial_rejection(
    wl_evaluation_control_source_bank_t **slot, unsigned fault,
    wl_evaluation_control_source_retained_output_t *out)
{
    return wl_evaluation_control_test_source_retained_rejection(slot, fault,
               out, 2);
}
#endif

int
wl_evaluation_control_source_standby_attach_owned(
    wl_evaluation_control_source_bank_t **slot,
    wl_evaluation_control_source_context_t *context,
    wl_evaluation_control_source_retained_output_t *out)
{
    if (!out) return EINVAL;
    if (!context || context->identity || context->bank || context->lane
        || context->thread_cookie) return EINVAL;
    wl_evaluation_control_source_lane_state_t *lane;
    int rc = wl_evaluation_control_source_retained_lock(slot, &lane);
    if (rc) return rc;
    wl_evaluation_control_source_bank_t *bank = *slot;
    if (lane->retained_state != WL_EVALUATION_CONTROL_SOURCE_STANDBY
        || !wl_evaluation_control_source_retained_active(lane)
        || lane->charged_total) {
        wl_evaluation_control_source_bank_unlock(bank); return EINVAL;
    } else {
#ifdef WL_SESSION_TEST_HOOKS
        wl_evaluation_control_source_observation_test_cancel(lane, 2);
#endif
        rc = wl_evaluation_control_source_observation_zero_locked(lane);
        if (!rc) {
            lane->control->consumed =
                WL_EVALUATION_CONTROL_SOURCE_OBSERVATION_WORK;
            WL_RECEIPT_PAY(lane->control,
                WL_EVALUATION_CONTROL_SOURCE_OBSERVATION_WORK);
            lane->charged_total = WL_EVALUATION_CONTROL_SOURCE_OBSERVATION_WORK;
#ifdef WL_SESSION_TEST_HOOKS
            wl_evaluation_control_source_observation_test_cancel(lane, 3);
#endif
            rc = wl_evaluation_control_source_observation_zero_locked(lane);
        }
        if (rc) {
            lane->retained_state = WL_EVALUATION_CONTROL_SOURCE_STOPPED_STANDBY;
        } else {
            context->bank = bank;
            context->lane = WL_EVALUATION_CONTROL_SOURCE_OPERATION;
            context->thread_cookie =
                &wl_evaluation_control_source_thread_cookie;
            context->identity = context;
            lane->context = context;
            lane->observation =
                WL_EVALUATION_CONTROL_SOURCE_OBSERVATION_GENERIC;
            lane->retained_state = WL_EVALUATION_CONTROL_SOURCE_FRAME;
        }
        out->financial_result = rc;
        out->state = lane->retained_state;
        out->opened = !rc;
        out->report_verified = lane->report_status >=
            WL_EVALUATION_CONTROL_SOURCE_REPORT_VERIFIED;
    }
    wl_evaluation_control_source_bank_unlock(bank);
    return 0;
}

int
wl_evaluation_control_source_standby_handoff_owned(
    wl_evaluation_control_source_bank_t **slot,
    wl_evaluation_control_source_retained_output_t *out)
{
    if (!out) return EINVAL;
    wl_evaluation_control_source_lane_state_t *lane;
    int rc = wl_evaluation_control_source_retained_lock(slot, &lane);
    if (rc) return rc;
    wl_evaluation_control_source_bank_t *bank = *slot;
    wl_evaluation_control_t *control = lane->control;
    int financial;
    if (lane->retained_state >= WL_EVALUATION_CONTROL_SOURCE_PF_FROZEN
        && lane->retained_state <= WL_EVALUATION_CONTROL_SOURCE_PF_VERIFIED) {
        wl_evaluation_control_source_bank_unlock(bank); return EBUSY;
    }
    if (lane->retained_state == WL_EVALUATION_CONTROL_SOURCE_FINISH_PENDING) {
        const wl_evaluation_control_report_t *r = &control->completed;
        if (!lane->running || !lane->report_status || control->active
            || wl_evaluation_control_active_attempt_id(control)
            || r->attempt_id != lane->id || r->limit != control->attempt_limit
            || r->consumed != lane->charged_total ||
            r->stop_reason != control->stop
            || r->execution_status || r->cleanup_status ||
            r->result != (int)control->stop) {
            wl_evaluation_control_source_bank_unlock(bank); return EINVAL;
        }
        financial = r->result;
        lane->running = false;
        lane->retained_state = WL_EVALUATION_CONTROL_SOURCE_QUIESCENT;
    } else if ((lane->retained_state == WL_EVALUATION_CONTROL_SOURCE_STANDBY
        || lane->retained_state == WL_EVALUATION_CONTROL_SOURCE_STOPPED_STANDBY)
        && wl_evaluation_control_source_retained_active(lane)) {
        financial = wl_evaluation_control_source_observation_zero_locked(lane);
        wl_evaluation_control_source_observation_settle_locked(lane, NULL);
        lane->retained_state = WL_EVALUATION_CONTROL_SOURCE_FINISH_PENDING;
        /* Keep legacy issuers excluded until this report is really ACKed. */
        lane->running = true;
    } else {
        wl_evaluation_control_source_bank_unlock(bank); return EINVAL;
    }
    out->financial_result = financial;
    out->state = lane->retained_state;
    out->opened = false;
    out->report_verified = lane->report_status >=
        WL_EVALUATION_CONTROL_SOURCE_REPORT_VERIFIED;
    wl_evaluation_control_source_bank_unlock(bank);
    return 0;
}

/* Each PF publisher closes its complete phase invariant under BANK. Legacy
 * writers and readers require Q; retained FRAME/METADATA and old handoff cannot
 * enter a claimed PF phase. Only atomic cancellation may change after freeze;
 * it does not mutate the frozen stop or the unloaned controller/report facts. */
int
wl_evaluation_control_source_financial_progress_owned(
    wl_evaluation_control_source_bank_t **slot,
    wl_evaluation_control_source_retained_output_t *out)
{
    if (!out || !slot) return EINVAL;
    wl_evaluation_control_source_bank_t *bank = *slot;
    if (!bank || bank->identity != bank ||
        bank->owner_slot != slot) return EINVAL;
    int rc = wl_evaluation_control_source_bank_lock(bank);
    if (rc) return rc;
    wl_evaluation_control_source_lane_state_t *lane =
        &bank->lanes[WL_EVALUATION_CONTROL_SOURCE_OPERATION];
    wl_evaluation_control_t *control = lane->control;
    if (bank->closing || !control || control->source_bank_class != bank
        || control->owner != lane
        || atomic_load_explicit(&control->references,
        memory_order_acquire) != 2) {
        wl_evaluation_control_source_bank_unlock(bank); return EBUSY;
    }
    wl_evaluation_control_source_financial_state_t state = lane->retained_state;
    bool active;
    switch (state) {
    case WL_EVALUATION_CONTROL_SOURCE_STANDBY:
    case WL_EVALUATION_CONTROL_SOURCE_STOPPED_STANDBY:
    case WL_EVALUATION_CONTROL_SOURCE_PF_FROZEN:
    case WL_EVALUATION_CONTROL_SOURCE_PF_HEADER_BUILT:
    case WL_EVALUATION_CONTROL_SOURCE_PF_BODY_BUILT:
        active = true; break;
    case WL_EVALUATION_CONTROL_SOURCE_FINISH_PENDING:
    case WL_EVALUATION_CONTROL_SOURCE_PF_PUBLISHED:
    case WL_EVALUATION_CONTROL_SOURCE_PF_HEADER_CHECKED:
    case WL_EVALUATION_CONTROL_SOURCE_PF_TOTALS_CHECKED:
    case WL_EVALUATION_CONTROL_SOURCE_PF_VERIFIED:
        active = false; break;
    default:
        wl_evaluation_control_source_bank_unlock(bank);
        return state == WL_EVALUATION_CONTROL_SOURCE_QUIESCENT ? EINVAL : EBUSY;
    }
    if (lane->id != 1) {
        wl_evaluation_control_source_bank_unlock(bank); return EINVAL;
    }
#ifdef _MSC_VER
    uint64_t current = (uint64_t)_InterlockedCompareExchange64(
        (volatile __int64 *)&control->active_attempt_id, 0, 0);
#else
    uint64_t current = atomic_load_explicit(&control->active_attempt_id,
            memory_order_acquire);
#endif
    if (current != (active ? lane->id : 0)) {
        wl_evaluation_control_source_bank_unlock(bank); return EINVAL;
    }
    wl_evaluation_control_report_t *pending = &bank->pending_report;
    wl_evaluation_control_report_t *report = &control->completed;
    switch (state) {
    case WL_EVALUATION_CONTROL_SOURCE_STANDBY:
        (void)wl_evaluation_control_source_observation_zero_locked(lane);
        lane->retained_state = WL_EVALUATION_CONTROL_SOURCE_PF_FROZEN;
        break;
    case WL_EVALUATION_CONTROL_SOURCE_STOPPED_STANDBY:
        lane->retained_state = WL_EVALUATION_CONTROL_SOURCE_PF_FROZEN;
        break;
    case WL_EVALUATION_CONTROL_SOURCE_PF_FROZEN:
        pending->attempt_id = control->attempt_id;
        pending->limit = control->attempt_limit;
        pending->consumed = control->consumed;
        lane->retained_state = WL_EVALUATION_CONTROL_SOURCE_PF_HEADER_BUILT;
        break;
    case WL_EVALUATION_CONTROL_SOURCE_PF_HEADER_BUILT:
        pending->stop_reason = control->stop;
        pending->execution_status = 0;
        pending->cleanup_status = 0;
        pending->result = (int)control->stop;
        lane->retained_state = WL_EVALUATION_CONTROL_SOURCE_PF_BODY_BUILT;
        break;
    case WL_EVALUATION_CONTROL_SOURCE_PF_BODY_BUILT:
        report->attempt_id = pending->attempt_id;
        report->limit = pending->limit;
        report->consumed = pending->consumed;
        report->stop_reason = pending->stop_reason;
        report->execution_status = pending->execution_status;
        report->cleanup_status = pending->cleanup_status;
        report->result = pending->result;
        wl_evaluation_control_financier_publish_inactive(control);
        lane->retained_state = WL_EVALUATION_CONTROL_SOURCE_PF_PUBLISHED;
        break;
    case WL_EVALUATION_CONTROL_SOURCE_PF_PUBLISHED:
        if (report->attempt_id != lane->id ||
            report->limit != control->attempt_limit) {
            wl_evaluation_control_source_bank_unlock(bank); return EINVAL;
        }
        lane->retained_state = WL_EVALUATION_CONTROL_SOURCE_PF_HEADER_CHECKED;
        break;
    case WL_EVALUATION_CONTROL_SOURCE_PF_HEADER_CHECKED:
        if (report->consumed != lane->charged_total ||
            report->stop_reason != control->stop) {
            wl_evaluation_control_source_bank_unlock(bank); return EINVAL;
        }
        lane->retained_state = WL_EVALUATION_CONTROL_SOURCE_PF_TOTALS_CHECKED;
        break;
    case WL_EVALUATION_CONTROL_SOURCE_PF_TOTALS_CHECKED:
        if (report->execution_status || report->cleanup_status
            || report->result != (int)control->stop) {
            wl_evaluation_control_source_bank_unlock(bank); return EINVAL;
        }
        lane->report_status = WL_EVALUATION_CONTROL_SOURCE_REPORT_VERIFIED;
        lane->retained_state = WL_EVALUATION_CONTROL_SOURCE_PF_VERIFIED;
        break;
    case WL_EVALUATION_CONTROL_SOURCE_FINISH_PENDING:
        lane->retained_state = WL_EVALUATION_CONTROL_SOURCE_PF_VERIFIED;
        break;
    case WL_EVALUATION_CONTROL_SOURCE_PF_VERIFIED:
        lane->running = false;
        lane->retained_state = WL_EVALUATION_CONTROL_SOURCE_QUIESCENT;
        break;
    default: abort(); /* The locked phase selector above proved this row. */
    }
    out->financial_result = (int)control->stop;
    out->state = lane->retained_state;
    out->opened = false;
    out->report_verified = lane->report_status >=
        WL_EVALUATION_CONTROL_SOURCE_REPORT_VERIFIED;
    wl_evaluation_control_source_bank_unlock(bank);
    return 0;
}

#ifdef WL_SESSION_TEST_HOOKS
int
wl_evaluation_control_test_source_financial_view(
    wl_evaluation_control_source_bank_t **slot,
    wl_evaluation_control_source_financial_view_t *out)
{
    if (!out || !slot || !*slot || (*slot)->identity != *slot
        || (*slot)->owner_slot != slot) return EINVAL;
    wl_evaluation_control_source_bank_t *bank = *slot;
    int rc = wl_evaluation_control_source_bank_lock(bank);
    if (rc) return rc;
    wl_evaluation_control_source_lane_state_t *lane =
        &bank->lanes[WL_EVALUATION_CONTROL_SOURCE_OPERATION];
    if (!lane->control || lane->context || lane->callback_active
        || lane->observation || bank->closing) {
        wl_evaluation_control_source_bank_unlock(bank); return EBUSY;
    }
    out->state = lane->retained_state;
    out->active_id = wl_evaluation_control_active_attempt_id(lane->control);
    out->charged = lane->charged_total;
    out->bank_bytes = sizeof(*bank);
    out->verified = lane->report_status >=
        WL_EVALUATION_CONTROL_SOURCE_REPORT_VERIFIED;
    out->history = lane->control->completed;
    wl_evaluation_control_source_bank_unlock(bank);
    return 0;
}

int
wl_evaluation_control_test_source_financial_cancel(
    wl_evaluation_control_source_bank_t **slot)
{
    if (!slot || !*slot || (*slot)->identity != *slot
        || (*slot)->owner_slot != slot) return EINVAL;
    wl_evaluation_control_source_bank_t *bank = *slot;
    int rc = wl_evaluation_control_source_bank_lock(bank);
    if (rc) return rc;
    wl_evaluation_control_source_lane_state_t *lane =
        &bank->lanes[WL_EVALUATION_CONTROL_SOURCE_OPERATION];
    if (!lane->control || lane->control->source_bank_class != bank
        || bank->closing) {
        wl_evaluation_control_source_bank_unlock(bank); return EBUSY;
    }
    wl_evaluation_control_request_cancel(lane->control);
    wl_evaluation_control_source_bank_unlock(bank);
    return 0;
}

/* Only corrupt the field this exact readback packet has not yet checked.
 * Earlier closed predicates and all runtime identity facts stay intact. */
int
wl_evaluation_control_test_source_financial_readback_rejection(
    wl_evaluation_control_source_bank_t **slot, unsigned fault,
    wl_evaluation_control_source_retained_output_t *out)
{
    if (!out || fault < 1 || fault > 7) return EINVAL;
    wl_evaluation_control_source_lane_state_t *lane;
    int rc = wl_evaluation_control_source_retained_lock(slot, &lane);
    if (rc) return rc;
    wl_evaluation_control_source_bank_t *bank = *slot;
    wl_evaluation_control_source_financial_state_t state = lane->retained_state;
    if (state != (fault <= 2 ? WL_EVALUATION_CONTROL_SOURCE_PF_PUBLISHED :
        fault <= 4 ? WL_EVALUATION_CONTROL_SOURCE_PF_HEADER_CHECKED :
        WL_EVALUATION_CONTROL_SOURCE_PF_TOTALS_CHECKED)) {
        wl_evaluation_control_source_bank_unlock(bank); return EINVAL;
    }
    wl_evaluation_control_report_t *r = &lane->control->completed;
    uint64_t saved_count = 0;
    int saved_status = 0;
    wl_evaluation_control_stop_t saved_stop = r->stop_reason;
    switch (fault) {
    case 1: saved_count = r->attempt_id; r->attempt_id = saved_count + 1; break;
    case 2: saved_count = r->limit; r->limit = saved_count + 1; break;
    case 3: saved_count = r->consumed; r->consumed = saved_count + 1; break;
    case 4: r->stop_reason = saved_stop == WL_EVALUATION_CONTROL_NONE ?
            WL_EVALUATION_CONTROL_CANCELLED : WL_EVALUATION_CONTROL_NONE; break;
    case 5: saved_status = r->execution_status; r->execution_status = EINVAL;
        break;
    case 6: saved_status = r->cleanup_status; r->cleanup_status = EINVAL; break;
    case 7: saved_status = r->result; r->result = EINVAL; break;
    default: abort();
    }
    wl_evaluation_control_source_bank_unlock(bank);
    rc = wl_evaluation_control_source_financial_progress_owned(slot, out);
    if (wl_evaluation_control_source_bank_lock(bank)) abort();
    if (rc != EINVAL || lane->retained_state != state || lane->report_status
        || wl_evaluation_control_active_attempt_id(lane->control)) abort();
    switch (fault) {
    case 1: r->attempt_id = saved_count; break;
    case 2: r->limit = saved_count; break;
    case 3: r->consumed = saved_count; break;
    case 4: r->stop_reason = saved_stop; break;
    case 5: r->execution_status = saved_status; break;
    case 6: r->cleanup_status = saved_status; break;
    case 7: r->result = saved_status; break;
    default: abort();
    }
    wl_evaluation_control_source_bank_unlock(bank);
    return rc;
}
#endif

int
wl_evaluation_control_source_observation_open_from(
    wl_evaluation_control_source_bank_t *bank,
    wl_evaluation_control_source_context_t *context,
    wl_evaluation_control_t *private_control, uint64_t private_id,
    const wl_evaluation_control_extrema_parent_t *parent)
{
    if (private_control)
        (void)wl_evaluation_control_observe_attempt(private_control,
            private_id);
    if (parent) wl_evaluation_control_extrema_parent_cut(parent);
    if (wl_evaluation_control_locked_metadata_action) return -EBUSY;
    if (wl_mutex_lock(&bank->mutex)) return -EIO;
    wl_evaluation_control_source_lane_state_t *lane =
        &bank->lanes[WL_EVALUATION_CONTROL_SOURCE_OPERATION];
    if (lane->retained_state != WL_EVALUATION_CONTROL_SOURCE_QUIESCENT
        || bank->closing || !lane->control || lane->context || lane->running
        || lane->callback_active || (lane->id && !lane->report_status)) {
        wl_evaluation_control_source_bank_unlock(bank); return -EBUSY;
    }
    wl_evaluation_control_t *control = lane->control;
#ifdef _MSC_VER
    uint64_t references = (uint64_t)_InterlockedCompareExchange64(
        (volatile __int64 *)&control->references, 0, 0);
#else
    uint64_t references = atomic_load_explicit(&control->references,
            memory_order_acquire);
#endif
    if (private_control)
        (void)wl_evaluation_control_observe_attempt(private_control,
            private_id);
    if (parent) wl_evaluation_control_extrema_parent_cut(parent);
    if (control->source_bank_class != bank || control->owner != lane
        || references != UINT64_C(2) || control->active
        || wl_evaluation_control_active_attempt_id(control)
        || control->configured_limit !=
        WL_EVALUATION_CONTROL_SOURCE_PHASE_CAPACITY) {
        wl_evaluation_control_source_bank_unlock(bank); return -EBUSY;
    }
    /* Actual proved Source-only private rearm/BEGIN, not an Original reset. */
    control->attempt_id = 1;
    control->active = true; control->attempt_limit =
        WL_EVALUATION_CONTROL_SOURCE_PHASE_CAPACITY;
    control->consumed = 0; control->stop = WL_EVALUATION_CONTROL_NONE;
    WL_RECEIPT_ISSUE(control);
    control->accounting_error = 0;
#ifdef _MSC_VER
    (void)_InterlockedExchange64(
        (volatile __int64 *)&control->active_attempt_id, 1);
#else
    atomic_store_explicit(&control->active_attempt_id, 1, memory_order_release);
#endif
    if (parent) wl_evaluation_control_extrema_parent_cut(parent);
    WL_EVALUATION_CONTROL_NEUTRAL_READ(control);
    /* BANK still excludes all lane readers across publication. */
    lane->id = 1;
    lane->charged_total = 0;
    lane->report_status = WL_EVALUATION_CONTROL_SOURCE_REPORT_UNVERIFIED;
    lane->running = true;
#ifdef WL_SESSION_TEST_HOOKS
    wl_evaluation_control_source_observation_test_cancel(lane, 1);
#endif
    int rc = wl_evaluation_control_source_observation_zero_locked(lane);
    if (parent) wl_evaluation_control_extrema_parent_cut(parent);
    if (!rc) {
#ifdef WL_SESSION_TEST_HOOKS
        wl_evaluation_control_source_observation_test_cancel(lane, 2);
#endif
        /* This real zero is the fixed positive10's cancellation observation.
         * Exclusive fresh0/limit768 prove its arithmetic cannot deny. */
        rc = wl_evaluation_control_source_observation_zero_locked(lane);
    }
    if (parent) wl_evaluation_control_extrema_parent_cut(parent);
    if (!rc) {
        control->consumed = WL_EVALUATION_CONTROL_SOURCE_OBSERVATION_WORK;
        WL_RECEIPT_PAY(control, WL_EVALUATION_CONTROL_SOURCE_OBSERVATION_WORK);
        lane->charged_total = WL_EVALUATION_CONTROL_SOURCE_OBSERVATION_WORK;
#ifdef WL_SESSION_TEST_HOOKS
        wl_evaluation_control_source_observation_test_cancel(lane, 3);
#endif
        rc = wl_evaluation_control_source_observation_zero_locked(lane);
    }
    if (parent) wl_evaluation_control_extrema_parent_cut(parent);
    if (rc) {
        wl_evaluation_control_source_observation_settle_locked(lane, NULL);
        if (wl_mutex_unlock(&bank->mutex)) abort();
        return WL_EVALUATION_CONTROL_SOURCE_METADATA_INITIAL_CANCELLED;
    }
    if (parent) wl_evaluation_control_extrema_parent_cut(parent);
    context->bank = bank;
    context->lane = WL_EVALUATION_CONTROL_SOURCE_OPERATION;
    context->thread_cookie = &wl_evaluation_control_source_thread_cookie;
    context->identity = context;
    lane->context = context;
    lane->observation = WL_EVALUATION_CONTROL_SOURCE_OBSERVATION_GENERIC;
    WL_EVALUATION_CONTROL_NEUTRAL_READ(control);
    wl_evaluation_control_source_bank_unlock(bank);
    return WL_EVALUATION_CONTROL_SOURCE_METADATA_OPEN;
}

int
wl_evaluation_control_source_observation_open(
    wl_evaluation_control_source_bank_t *bank,
    wl_evaluation_control_source_context_t *context)
{
    return wl_evaluation_control_source_observation_open_from(bank, context,
               NULL, 0, NULL);
}

int
wl_evaluation_control_source_observation_continue(
    wl_evaluation_control_source_context_t *context, bool finish,
    const wl_evaluation_control_extrema_parent_t *parent)
{
    if (!context || context->identity != context || !context->bank
        || context->lane !=
        WL_EVALUATION_CONTROL_SOURCE_OPERATION) return EINVAL;
    if (context->thread_cookie != &wl_evaluation_control_source_thread_cookie)
        return EBUSY;
    wl_evaluation_control_source_bank_t *bank = context->bank;
    if (bank->identity != bank) return EINVAL;
    if (parent) wl_evaluation_control_extrema_parent_cut(parent);
    int rc = wl_evaluation_control_source_bank_lock(bank);
    if (rc) return rc;
    wl_evaluation_control_source_lane_state_t *lane =
        &bank->lanes[WL_EVALUATION_CONTROL_SOURCE_OPERATION];
    wl_evaluation_control_t *control = lane->control;
    if (parent) wl_evaluation_control_extrema_parent_cut(parent);
    if (bank->closing || !lane->observation || lane->context != context
        || !lane->running || lane->callback_active || lane->id != 1
        || !control || control->source_bank_class != bank ||
        control->owner != lane
        || !control->active || control->attempt_id != lane->id
        || wl_evaluation_control_active_attempt_id(control) != lane->id
        || control->consumed != WL_EVALUATION_CONTROL_SOURCE_OBSERVATION_WORK
        || lane->charged_total != control->consumed
        || control->attempt_limit != WL_EVALUATION_CONTROL_SOURCE_PHASE_CAPACITY
        || control->configured_limit !=
        WL_EVALUATION_CONTROL_SOURCE_PHASE_CAPACITY
        || control->accounting_error) {
        wl_evaluation_control_source_bank_unlock(bank); return EINVAL;
    }
#ifdef WL_SESSION_TEST_HOOKS
    wl_evaluation_control_source_observation_test_cancel(lane, finish ? 5 : 4);
#endif
    if (parent) wl_evaluation_control_extrema_parent_cut(parent);
    rc = wl_evaluation_control_source_observation_zero_locked(lane);
    if (parent) wl_evaluation_control_extrema_parent_cut(parent);
    if (lane->retained_state == WL_EVALUATION_CONTROL_SOURCE_FRAME) {
        if (rc) {
            /* Preserve the genuine active generation and exact admitted
             * extent, while unlinking this still-live automatic frame. */
            lane->context = NULL;
            lane->observation = WL_EVALUATION_CONTROL_SOURCE_OBSERVATION_NONE;
            context->identity = NULL;
            lane->retained_state = WL_EVALUATION_CONTROL_SOURCE_STOPPED_STANDBY;
        } else if (finish) {
            wl_evaluation_control_source_observation_settle_locked(lane,
                context);
            lane->retained_state = WL_EVALUATION_CONTROL_SOURCE_FINISH_PENDING;
            lane->running = true;
        }
    } else if (rc || finish) {
        wl_evaluation_control_source_observation_settle_locked(lane, context);
    }
    if (parent) wl_evaluation_control_extrema_parent_cut(parent);
    wl_evaluation_control_source_bank_unlock(bank);
    return rc;
}

static int
wl_evaluation_control_source_observation_tick_bound(
    wl_evaluation_control_source_context_t *context, const void *observer)
{
    if (!context || context->identity != context || !context->bank ||
        context->lane != WL_EVALUATION_CONTROL_SOURCE_OPERATION) return EINVAL;
    if (context->thread_cookie !=
        &wl_evaluation_control_source_thread_cookie) return EBUSY;
    wl_evaluation_control_source_bank_t *bank = context->bank;
    int rc = wl_evaluation_control_source_bank_lock(bank);
    if (rc) return rc;
    wl_evaluation_control_source_lane_state_t *lane =
        &bank->lanes[WL_EVALUATION_CONTROL_SOURCE_OPERATION];
    /* The creator checked the real class, exclusive reference pair and saved
     * id before publishing this slot. While this exact generic context is
     * published, the BANK excludes rearm, payments, replace and release. */
    if (lane->retained_state != WL_EVALUATION_CONTROL_SOURCE_QUIESCENT ||
        lane->context != context || lane->observation !=
        WL_EVALUATION_CONTROL_SOURCE_OBSERVATION_GENERIC) {
        wl_evaluation_control_source_bank_unlock(bank);
        return EINVAL;
    }
#ifdef WL_SESSION_TEST_HOOKS
    wl_evaluation_control_source_observation_test_cancel(lane, 4);
#endif
    rc = wl_evaluation_control_source_observation_zero_locked(lane);
    if (rc) wl_evaluation_control_source_observation_settle_locked(lane,
            context);
    if (!rc && observer) {
        wl_evaluation_control_classifier_observation.control = lane->control;
        wl_evaluation_control_classifier_observation.id = lane->id;
        wl_evaluation_control_classifier_observation.owner = observer;
    }
    wl_evaluation_control_source_bank_unlock(bank);
    return rc;
}

int
wl_evaluation_control_source_observation_tick(
    wl_evaluation_control_source_context_t *context)
{
    return wl_evaluation_control_source_observation_tick_bound(context, NULL);
}

int
wl_evaluation_control_source_classifier_bank(
    wl_evaluation_control_source_context_t *context,
    const void *observer)
{
    if (!observer ||
        wl_evaluation_control_classifier_observation.owner) return EBUSY;
    return wl_evaluation_control_source_observation_tick_bound(context,
               observer);
}

int
wl_evaluation_control_source_classifier_normal_parent(
    wl_evaluation_control_t *control,
    const void *record, size_t record_bytes, uint64_t identity, uint64_t id,
    uint64_t limit, uint64_t charged, const void *observer,
    const wl_evaluation_control_extrema_parent_t *parent)
{
    if (!observer ||
        wl_evaluation_control_classifier_observation.owner) return EBUSY;
    wl_evaluation_control_lexical_finance_checkpoint_result_t checked =
        wl_evaluation_control_lexical_finance_checkpoint_parent(control, record,
            record_bytes, identity, id, limit, charged, parent);
    if (checked.protocol || !checked.checked || checked.checkpoint_result)
        return checked.protocol ? checked.protocol : checked.checked ?
               checked.checkpoint_result : EINVAL;
    wl_evaluation_control_classifier_observation.control = control;
    wl_evaluation_control_classifier_observation.id = id;
    wl_evaluation_control_classifier_observation.owner = observer;
    return 0;
}

int
wl_evaluation_control_source_classifier_normal(wl_evaluation_control_t *control,
    const void *record, size_t record_bytes, uint64_t identity, uint64_t id,
    uint64_t limit, uint64_t charged, const void *observer)
{
    return wl_evaluation_control_source_classifier_normal_parent(control,
               record,
               record_bytes, identity, id, limit, charged, observer, NULL);
}

#ifdef WL_SESSION_TEST_HOOKS
bool wl_evaluation_control_test_join_parent_cancel;
#endif

int
wl_evaluation_control_source_classifier_sample(const void *observer)
{
    if (!observer ||
        wl_evaluation_control_classifier_observation.owner != observer)
        return EINVAL;
    wl_evaluation_control_t *control =
        wl_evaluation_control_classifier_observation.control;
    if (!control || wl_evaluation_control_active_attempt_id(control) !=
        wl_evaluation_control_classifier_observation.id) return EINVAL;
#ifdef WL_SESSION_TEST_HOOKS
    if (wl_evaluation_control_test_join_parent_cancel) {
        wl_evaluation_control_test_join_parent_cancel = false;
        wl_evaluation_control_request_cancel(control);
    }
#endif
    /* OPERATION holds its exclusive registered generic slot. SNAPSHOT holds its
    * attested pair. Neither owner pays, releases or hands off this subject
    * during classification. Only cancellation can change from another actor. */
    return WL_EVALUATION_CONTROL_SAMPLE_CANCEL(control) ?
           WL_EVALUATION_CONTROL_CANCELLED : 0;
}

/* The public STEP has returned its last receipt. Keep the stopped report
* readable. Clear only the cancellation of the admission's private,
* quiescent OPERATION lane while the bank excludes another generation. */
int
wl_evaluation_control_source_rearm_join_parent(
    wl_evaluation_control_source_bank_t *bank,
    wl_evaluation_control_t **funding, uint64_t id)
{
    if (!bank || bank->identity != bank) return EINVAL;
    int rc = wl_evaluation_control_private_source_sample(funding, id);
    if (rc) return rc;
    wl_evaluation_control_t *source = *funding;
    rc = wl_evaluation_control_source_bank_lock(bank);
    if (rc) return rc;
    wl_evaluation_control_source_lane_state_t *lane =
        &bank->lanes[WL_EVALUATION_CONTROL_SOURCE_OPERATION];
    wl_evaluation_control_t *control = lane->control;
    if (!control || bank->closing || lane->context || lane->running ||
        lane->callback_active || lane->retained_state !=
        WL_EVALUATION_CONTROL_SOURCE_QUIESCENT || !lane->id ||
        !lane->report_status) rc = EBUSY;
    else if (source == control) rc = EINVAL;
    else if (WL_EVALUATION_CONTROL_SAMPLE_CANCEL(source))
        rc = WL_EVALUATION_CONTROL_CANCELLED;
    else if (wl_mutex_lock(&control->mutex)) rc = EIO;
    else {
        if (control->source_bank_class != bank || control->owner != lane ||
            control->active ||
            wl_evaluation_control_active_attempt_id(control) ||
            control->attempt_id != lane->id ||
            control->completed.attempt_id != lane->id ||
            control->completed.result != WL_EVALUATION_CONTROL_CANCELLED ||
            control->completed.stop_reason != WL_EVALUATION_CONTROL_CANCELLED ||
            control->completed.execution_status ||
            control->completed.cleanup_status ||
            control->completed.consumed != lane->charged_total) rc = EINVAL;
        else if (WL_EVALUATION_CONTROL_SAMPLE_CANCEL(source))
            rc = WL_EVALUATION_CONTROL_CANCELLED;
        else (void)atomic_exchange_explicit(&control->cancelled, 0,
                memory_order_relaxed);
        if (wl_mutex_unlock(&control->mutex)) abort();
    }
    wl_evaluation_control_source_bank_unlock(bank);
    /* The slow stop path can take the Normal mutex after dropping BANK. */
    int after = wl_evaluation_control_private_source_sample(funding, id);
    return after ? after : rc;
}

void
wl_evaluation_control_source_classifier_drop(const void *observer)
{
    if (!observer ||
        wl_evaluation_control_classifier_observation.owner != observer) abort();
    wl_evaluation_control_classifier_observation.owner = NULL;
    wl_evaluation_control_classifier_observation.control = NULL;
    wl_evaluation_control_classifier_observation.id = 0;
}

int
wl_evaluation_control_source_observation_poll(
    wl_evaluation_control_source_context_t *context)
{
    return wl_evaluation_control_source_observation_continue(context, false,
               NULL);
}

int
wl_evaluation_control_source_observation_move_generic(
    wl_evaluation_control_source_context_t *from,
    wl_evaluation_control_source_context_t *to)
{
    if (!from || from->identity != from || !from->bank ||
        from->lane != WL_EVALUATION_CONTROL_SOURCE_OPERATION ||
        !to || to == from || to->identity) return EINVAL;
    if (from->thread_cookie !=
        &wl_evaluation_control_source_thread_cookie) return EBUSY;
    wl_evaluation_control_source_bank_t *bank = from->bank;
    int rc = wl_evaluation_control_source_bank_lock(bank);
    if (rc) return rc;
    wl_evaluation_control_source_lane_state_t *lane =
        &bank->lanes[WL_EVALUATION_CONTROL_SOURCE_OPERATION];
    if (bank->closing || lane->context != from || lane->retained_state !=
        WL_EVALUATION_CONTROL_SOURCE_QUIESCENT || lane->callback_active ||
        lane->observation !=
        WL_EVALUATION_CONTROL_SOURCE_OBSERVATION_GENERIC) rc = EINVAL;
    else {
        rc = wl_evaluation_control_source_observation_zero_locked(lane);
        if (rc) wl_evaluation_control_source_observation_settle_locked(lane,
                from);
        else {
            to->bank = bank;
            to->lane = WL_EVALUATION_CONTROL_SOURCE_OPERATION;
            to->thread_cookie = from->thread_cookie;
            to->identity = to;
            lane->context = to;
            if (from == bank->parked_slot) bank->parked_id = 0;
            else if (to == bank->parked_slot) bank->parked_id = lane->id;
            from->identity = NULL;
        }
    }
    wl_evaluation_control_source_bank_unlock(bank);
    return rc;
}

/* Caller exclusively owns the admitted slot. Only the authenticated generic
 * move can publish its saved generation. BANK's OPERATION control was created
 * before the session escaped and cannot be replaced or destroyed with this
 * context parked. A copy, another bank and another thread cannot sample it. */
bool
wl_evaluation_control_source_parked_foreign(
    const wl_evaluation_control_source_context_t *slot)
{
    return slot->thread_cookie != &wl_evaluation_control_source_thread_cookie;
}

int
wl_evaluation_control_source_observation_tick_parked(
    wl_evaluation_control_source_bank_t *bank,
    wl_evaluation_control_source_context_t *slot)
{
    if (!bank || !slot || slot != bank->parked_slot || slot->identity != slot ||
        slot->bank != bank ||
        slot->lane != WL_EVALUATION_CONTROL_SOURCE_OPERATION)
        return EINVAL;
    if (slot->thread_cookie !=
        &wl_evaluation_control_source_thread_cookie) return EBUSY;
    wl_evaluation_control_source_lane_state_t *lane =
        &bank->lanes[WL_EVALUATION_CONTROL_SOURCE_OPERATION];
    if (!bank->parked_id ||
        wl_evaluation_control_active_attempt_id(lane->control) !=
        bank->parked_id)
        return EINVAL;
#ifdef WL_SESSION_TEST_HOOKS
    wl_evaluation_control_source_observation_test_cancel(lane, 4);
#endif
    if (!WL_EVALUATION_CONTROL_SAMPLE_CANCEL(lane->control)) return 0;
    /* The successful hot operation is a real private zero. A stop must be
     * latched and physically settled under the authoritative generic lock. */
    return wl_evaluation_control_source_observation_tick(slot);
}

int
wl_evaluation_control_source_observation_end(
    wl_evaluation_control_source_context_t *context)
{
    return wl_evaluation_control_source_observation_continue(context, true,
               NULL);
}

/* Fixed CLOSE sibling: an actual destroy owner never relabels OP. */
int
wl_evaluation_control_source_metadata_enter_close_owned(
    wl_evaluation_control_source_bank_t *bank,
    wl_evaluation_control_source_context_t *context)
{
    if (wl_evaluation_control_locked_metadata_action) return -EBUSY;
    if (wl_mutex_lock(&bank->mutex)) return -EIO;
    wl_evaluation_control_source_lane_state_t *lane =
        &bank->lanes[WL_EVALUATION_CONTROL_SOURCE_CLOSE];
    if (lane->retained_state != WL_EVALUATION_CONTROL_SOURCE_QUIESCENT
        || bank->closing || !lane->control || lane->context || lane->running
        || lane->callback_active || (lane->id && !lane->report_status)) {
        wl_evaluation_control_source_bank_unlock(bank); return -EBUSY;
    }
    wl_evaluation_control_t *control = lane->control;
#ifdef _MSC_VER
    uint64_t references = (uint64_t)_InterlockedCompareExchange64(
        (volatile __int64 *)&control->references, 0, 0);
#else
    uint64_t references = atomic_load_explicit(&control->references,
            memory_order_acquire);
#endif
    if (control->source_bank_class != bank || control->owner != lane
        || references != UINT64_C(2) || control->active
        || wl_evaluation_control_active_attempt_id(control)
        || control->configured_limit !=
        WL_EVALUATION_CONTROL_SOURCE_PHASE_CAPACITY) {
        wl_evaluation_control_source_bank_unlock(bank); return -EBUSY;
    }
    /* Actual proved Source-only private rearm/BEGIN, not an Original reset. */
    control->attempt_id = 1; lane->id = 1;
    lane->charged_total = 0;
    lane->report_status = WL_EVALUATION_CONTROL_SOURCE_REPORT_UNVERIFIED;
    control->active = true; control->attempt_limit =
        WL_EVALUATION_CONTROL_SOURCE_PHASE_CAPACITY;
    control->consumed = 0; control->stop = WL_EVALUATION_CONTROL_NONE;
    WL_RECEIPT_ISSUE(control);
    control->accounting_error = 0;
#ifdef _MSC_VER
    (void)_InterlockedExchange64(
        (volatile __int64 *)&control->active_attempt_id, 1);
#else
    atomic_store_explicit(&control->active_attempt_id, 1, memory_order_release);
#endif
    lane->running = true;
#ifdef WL_SESSION_TEST_HOOKS
    wl_evaluation_control_source_metadata_test_cancel(lane, 1);
#endif
    /* The exclusive fresh stores prove active/id/limit/count/accounting and
     * zero price. This actual RMW is the remaining charge0 observation. */
#ifdef _MSC_VER
    uint64_t cancelled = (uint64_t)_InterlockedExchangeAdd64(
        (volatile __int64 *)&control->cancelled, 0);
#else
    uint64_t cancelled = atomic_fetch_add_explicit(&control->cancelled, 0,
            memory_order_relaxed);
#endif
    if (cancelled) {
        control->stop = WL_EVALUATION_CONTROL_CANCELLED;
        /* Every field is the real just-initialized/observed state, under
         * BANK exclusion with no intervening callback or non-atomic writer. */
        control->completed = (wl_evaluation_control_report_t){
            .attempt_id = 1,
            .limit = WL_EVALUATION_CONTROL_SOURCE_PHASE_CAPACITY,
            .consumed = 0, .stop_reason = WL_EVALUATION_CONTROL_CANCELLED,
            .execution_status = 0, .cleanup_status = 0,
            .result = WL_EVALUATION_CONTROL_CANCELLED
        };
        WL_RECEIPT_FINISH(control);
        control->active = false;
#ifdef _MSC_VER
        (void)_InterlockedExchange64(
            (volatile __int64 *)&control->active_attempt_id, 0);
#else
        atomic_store_explicit(&control->active_attempt_id, 0,
            memory_order_release);
#endif
        lane->report_status = WL_EVALUATION_CONTROL_SOURCE_REPORT_VERIFIED;
        lane->running = false;
        if (wl_mutex_unlock(&bank->mutex)) abort();
        return WL_EVALUATION_CONTROL_SOURCE_METADATA_INITIAL_CANCELLED;
    }
    context->identity = context; context->bank = bank;
    context->lane = WL_EVALUATION_CONTROL_SOURCE_CLOSE;
    context->thread_cookie = &wl_evaluation_control_source_thread_cookie;
    lane->context = context;
    wl_evaluation_control_source_bank_unlock(bank);
    return WL_EVALUATION_CONTROL_SOURCE_METADATA_OPEN;
}

static int
wl_evaluation_control_source_operation_begin_owned(
    wl_evaluation_control_source_bank_t *bank,
    wl_evaluation_control_source_context_t *context, bool keep)
{
    int entered = wl_evaluation_control_source_metadata_enter_issued(bank,
            context);
    if (entered) return entered <
               0 ? -entered : WL_EVALUATION_CONTROL_CANCELLED;
    /* OPEN must settle before this automatic context dies. Lock failure is
     * an infrastructure invariant failure, never a dangling public return. */
    if (wl_evaluation_control_source_bank_lock(bank)) abort();
    wl_evaluation_control_source_lane_state_t *lane =
        &bank->lanes[WL_EVALUATION_CONTROL_SOURCE_OPERATION];
    if (lane->context != context || !lane->running || lane->callback_active
        || context->identity != context) abort();
#ifdef WL_SESSION_TEST_HOOKS
    wl_evaluation_control_source_metadata_test_cancel(lane, 2);
#endif
    int rc = wl_evaluation_control_source_bank_charge(lane,
            WL_EVALUATION_CONTROL_SOURCE_OBSERVATION_WORK);
#ifdef WL_SESSION_TEST_HOOKS
    if (!rc) wl_evaluation_control_source_metadata_test_cancel(lane, 3);
#endif
    /* Snapshot alone may retain the successful fixed payment across
     * backend preflight. A stop at exit preserves the cold-input seal.
     * Never publish this loan on a failed checkpoint. */
    if (keep && !rc) {
        rc = wl_evaluation_control_source_observation_zero_locked(lane);
        if (!rc) {
            lane->observation =
                WL_EVALUATION_CONTROL_SOURCE_OBSERVATION_GENERIC;
            wl_evaluation_control_source_bank_unlock(bank);
            return 0;
        }
    }
    int finished = wl_evaluation_control_source_bank_unhosted() ?
        wl_evaluation_control_source_bank_finish_observed_constructor_phase(
        bank, WL_EVALUATION_CONTROL_SOURCE_OPERATION, context, NULL, NULL) :
        wl_evaluation_control_source_bank_finish_phase(lane);
    lane->context = NULL;
    context->identity = NULL;
    wl_evaluation_control_source_bank_unlock(bank);
    return rc ? rc : finished;
}

int
wl_evaluation_control_source_operation_observe_owned(
    wl_evaluation_control_source_bank_t *bank)
{
    wl_evaluation_control_source_context_t context;
    return wl_evaluation_control_source_operation_begin_owned(bank, &context,
               false);
}

int
wl_evaluation_control_source_operation_open_owned(
    wl_evaluation_control_source_bank_t *bank,
    wl_evaluation_control_source_context_t *context)
{
    return wl_evaluation_control_source_operation_begin_owned(bank, context,
               true);
}

#ifdef WL_SESSION_TEST_HOOKS
static int
wl_evaluation_control_source_unreachable_action(void *payload)
{
    (void)payload;
    abort();
}

static void
wl_evaluation_control_source_metadata_probe_state(
    wl_evaluation_control_source_lane_state_t *lane,
    wl_evaluation_control_source_metadata_probe_state_t *out)
{
    wl_evaluation_control_t *control = lane->control;
    if (wl_mutex_lock(&control->mutex)) abort();
    out->counter = control->attempt_id;
    out->active_id = wl_evaluation_control_active_attempt_id(control);
    out->consumed = control->consumed;
    out->report = control->completed;
    if (wl_mutex_unlock(&control->mutex)) abort();
    out->lane_id = lane->id; out->charged = lane->charged_total;
    out->verified = lane->report_status >=
        WL_EVALUATION_CONTROL_SOURCE_REPORT_VERIFIED;
}

int
wl_evaluation_control_test_source_metadata_start_rejection(
    wl_evaluation_control_source_bank_t *bank,
    wl_evaluation_control_source_lane_t index, unsigned fault,
    wl_evaluation_control_t *foreign, unsigned issuer,
    wl_evaluation_control_source_metadata_probe_t *out)
{
    if (!bank || bank->identity != bank || !out || fault < 1 || fault > 6
        || (unsigned)index >= WL_EVALUATION_CONTROL_SOURCE_LANES
        || (fault == 5 && !foreign) || issuer > 4) return EINVAL;
    int rc = wl_evaluation_control_source_bank_lock(bank);
    if (rc) return rc;
    wl_evaluation_control_source_lane_state_t *lane = &bank->lanes[index];
    wl_evaluation_control_t *owned = lane->control;
    if (lane->retained_state != WL_EVALUATION_CONTROL_SOURCE_QUIESCENT) {
        wl_evaluation_control_source_bank_unlock(bank); return EBUSY;
    }
    if (lane->context || lane->running || lane->callback_active
        || !lane->id || !lane->report_status) abort();
    /* Actual private counter changed by the existing test API. A refused
     * proof must not silently reset it while preserving an old id1 report. */
    /* The artificial tuple replaces the fixed counter. Keep the real
     * old report verified, but drop the issued rearm proof before mutation. */
    lane->report_status = WL_EVALUATION_CONTROL_SOURCE_REPORT_VERIFIED;
    if (wl_evaluation_control_test_seed_attempt_id(owned, lane, 7)) abort();
    int other_owner = 0;
    wl_evaluation_control_source_report_status_t report_status =
        lane->report_status;
    if (fault == 1 && wl_evaluation_control_retain(owned)) abort();
    if (fault == 2 && wl_evaluation_control_transfer(owned, lane, &other_owner))
        abort();
    if (fault == 3 && wl_evaluation_control_begin(owned, lane)) abort();
    if (fault ==
        4) lane->report_status = WL_EVALUATION_CONTROL_SOURCE_REPORT_UNVERIFIED;
    if (fault == 5) lane->control = foreign; /* Invalid borrowed Normal class. */
    if (fault == 6 && wl_evaluation_control_configure(owned,
        WL_EVALUATION_CONTROL_SOURCE_PHASE_CAPACITY - 1)) abort();
    wl_evaluation_control_source_metadata_probe_state(lane, &out->before);
    if (issuer) {
        /* Setup and snapshots still mutate/read under BANK. The actual
         * externally serialized invalid fixture is then presented through
         * the real issued entry, which acquires the same BANK exclusion. */
        if (index != WL_EVALUATION_CONTROL_SOURCE_OPERATION) abort();
        wl_evaluation_control_source_bank_unlock(bank);
        wl_evaluation_control_source_context_t context = {0};
        if (issuer == 3 || issuer == 4) {
            const wl_evaluation_control_source_phase_policy_t policy = {1, 1,
                                                                        1};
            wl_evaluation_control_source_phase_result_t result = issuer == 3 ?
                wl_evaluation_control_source_bank_run_lexical(bank, index,
                    &policy, wl_evaluation_control_source_unreachable_action,
                    NULL) :
                wl_evaluation_control_source_bank_run_lexical_constructor(
                bank, index, &policy,
                wl_evaluation_control_source_unreachable_action, NULL);
            if (result.action_called) abort();
            rc = -result.financial_result;
        } else if (issuer == 1)
            rc = wl_evaluation_control_source_metadata_enter_issued(bank,
                    &context);
        else {
            wl_evaluation_control_source_retained_output_t retained;
            unsigned char unchanged[sizeof(retained)];
            memset(&retained, 0x5a, sizeof(retained));
            memcpy(unchanged, &retained, sizeof(retained));
            rc = -wl_evaluation_control_source_metadata_enter_retained_owned(
                bank->owner_slot, &context, &retained);
            if (context.identity || memcmp(unchanged, &retained,
                sizeof(retained))) abort();
        }
        if (rc >= 0) abort(); /* Every fixture must refuse before BEGIN. */
        if (wl_evaluation_control_source_bank_lock(bank)) abort();
    } else rc = wl_evaluation_control_source_metadata_start(bank,
                (unsigned)index,
                &out->entry, false);
    wl_evaluation_control_source_metadata_probe_state(lane, &out->after);
    /* Restore actual invalid fixture transitions honestly, after observing
     * the refusal. No such transition is a positive SOURCE/Native issuer. */
    if (fault == 1) wl_evaluation_control_release(owned);
    if (fault == 2 && wl_evaluation_control_transfer(owned, &other_owner, lane))
        abort();
    if (fault == 3) {
        if (wl_evaluation_control_finish(owned, lane, 0, 0)) abort();
        wl_evaluation_control_report_t report;
        if (wl_evaluation_control_report(owned, &report)
            || wl_evaluation_control_active_attempt_id(owned)
            || report.limit != WL_EVALUATION_CONTROL_SOURCE_PHASE_CAPACITY
            || report.consumed || report.stop_reason || report.execution_status
            || report.cleanup_status || report.result) abort();
        lane->id = report.attempt_id; lane->charged_total = report.consumed;
        lane->report_status = WL_EVALUATION_CONTROL_SOURCE_REPORT_VERIFIED;
    }
    if (fault == 4) lane->report_status = report_status;
    if (fault == 5) lane->control = owned;
    if (fault == 6 && wl_evaluation_control_configure(owned,
        WL_EVALUATION_CONTROL_SOURCE_PHASE_CAPACITY)) abort();
    wl_evaluation_control_source_bank_unlock(bank);
    return rc;
}
#endif

/* Unlike the compatibility full-request issuer, this entry observes the real
 * saved BANK generation before preparing the live semantic tuple. Preparation
 * is sealed fixed metadata, never Native/user work. Every zero is an actual
 * charge_attempt on this generation; a refused zero supplies no cut. */
int
wl_evaluation_control_source_bank_run_metadata_recipe(
    wl_evaluation_control_source_bank_t *bank,
    wl_evaluation_control_source_lane_t index,
    const wl_evaluation_control_source_phase_policy_t *policy,
    wl_evaluation_control_source_metadata_prepare_fn prepare,
    const void *recipe,
    wl_evaluation_control_source_metadata_preparation_t *prepared)
{
    if (!bank || bank->identity != bank
        || (unsigned)index >= WL_EVALUATION_CONTROL_SOURCE_LANES
        || !policy || !prepare || !recipe || recipe == bank || !prepared
        || !policy->bootstrap_work || !policy->current_work
        || !policy->close_work
        || policy->bootstrap_work > WL_EVALUATION_CONTROL_QUANTUM
        || policy->current_work > WL_EVALUATION_CONTROL_QUANTUM
        || policy->close_work > WL_EVALUATION_CONTROL_QUANTUM)
        return EINVAL;
    int rc = wl_evaluation_control_source_bank_lock(bank);
    if (rc) return rc;
    wl_evaluation_control_source_lane_state_t *lane = &bank->lanes[index];
    if (lane->retained_state != WL_EVALUATION_CONTROL_SOURCE_QUIESCENT
        || bank->closing || lane->context || lane->running
        || lane->callback_active) {
        wl_evaluation_control_source_bank_unlock(bank);
        return EBUSY;
    }
    rc = wl_evaluation_control_source_metadata_start(bank, (unsigned)index,
            &prepared->entry, false);
    if (rc) {
        /* Every begun refusal was really settled. No context was published,
         * no BOOT was paid, and no preparation/action ran. */
        wl_evaluation_control_source_bank_unlock(bank);
        return rc;
    }
    wl_evaluation_control_source_context_t context = {
        .identity = &context, .bank = bank, .lane = (unsigned)index,
        .thread_cookie = &wl_evaluation_control_source_thread_cookie
    };
    lane->context = &context;
    if (!rc) rc = wl_evaluation_control_source_bank_charge(lane,
                policy->bootstrap_work);
    for (unsigned group = 0; !rc && group < 3; ++group) {
        lane->callback_active = true;
        wl_evaluation_control_locked_metadata_action = true;
        prepared->preparation_protocol = prepare(recipe, group, prepared);
        wl_evaluation_control_locked_metadata_action = false;
        lane->callback_active = false;
        if (prepared->preparation_protocol) {
            rc = prepared->preparation_protocol;
            break;
        }
        prepared->groups_completed = group + 1;
#ifdef WL_SESSION_TEST_HOOKS
        wl_evaluation_control_source_metadata_test_cancel(lane, group + 2);
#endif
        rc = wl_evaluation_control_source_bank_charge(lane, 0);
    }
#ifdef WL_SESSION_TEST_HOOKS
    if (!rc && wl_evaluation_control_test_source_lexical_cancel_before_action) {
        wl_evaluation_control_test_source_lexical_cancel_before_action = false;
        wl_evaluation_control_request_cancel(lane->control);
    }
#endif
    if (!rc && (!prepared->action || !prepared->result_published)) rc = EINVAL;
    if (!rc) rc = wl_evaluation_control_source_bank_charge(lane,
                policy->current_work);
    if (!rc) {
        lane->callback_active = true;
        wl_evaluation_control_locked_metadata_action = true;
        prepared->outcome.action_result = prepared->action(prepared->payload);
        wl_evaluation_control_locked_metadata_action = false;
        prepared->outcome.action_called = true;
#ifdef WL_SESSION_TEST_HOOKS
        if (wl_evaluation_control_test_source_lexical_cancel_after_action) {
            wl_evaluation_control_test_source_lexical_cancel_after_action =
                false;
            wl_evaluation_control_request_cancel(lane->control);
        }
#endif
        lane->callback_active = false;
        rc = wl_evaluation_control_source_bank_charge(lane, policy->close_work);
    }
    int finished = wl_evaluation_control_source_bank_finish_phase(lane);
    prepared->entry.settled = true;
    lane->context = NULL;
    wl_evaluation_control_source_bank_unlock(bank);
    return rc ? rc : finished;
}

/* The unretained issued context owns a private active generation under BANK.
 * OPEN clears accounting_error and the finite charge kernel keeps consumed
 * within lane capacity. A preparation zero can only observe the stop. */
static int
wl_evaluation_control_source_metadata_charge_locked(
    wl_evaluation_control_source_lane_state_t *lane, uint64_t work,
    bool retained)
{
    if (retained) return wl_evaluation_control_source_bank_charge(lane, work);
    if (!work) return wl_evaluation_control_source_observation_zero_locked(
            lane);

    const wl_evaluation_control_extrema_bank_t *lease =
        wl_evaluation_control_extrema_bank;
    bool observed = lease && lease->retirement &&
        lease->operation == lane->control;
    if (observed) wl_evaluation_control_extrema_retirement_sample(lease,
            lane->control);
    int rc = wl_evaluation_control_charge_locked(lane->control, work);
    if (!rc) lane->charged_total += work;
    if (observed) wl_evaluation_control_extrema_retirement_sample(lease,
            lane->control);
    return rc;
}

/* continue_mode has authenticated an issued OP context under BANK. The
 * private controller established by enter_issued is never loaned. BANK
 * serializes report and lifetime operations, while cancellation is atomic. */
static void
wl_evaluation_control_source_bank_stage_issued_report_locked(
    wl_evaluation_control_source_lane_state_t *lane)
{
    wl_evaluation_control_t *control = lane->control;
    if (control->owner != lane || !control->active
        || control->attempt_id != lane->id
        || control->attempt_limit != WL_EVALUATION_CONTROL_SOURCE_PHASE_CAPACITY
        || control->consumed != lane->charged_total
        || control->consumed > control->attempt_limit
        || control->accounting_error) abort();

    /* This private report stays behind BANK exclusion until the final
     * observation and inactive publication. The status remains live while
     * the invariant fields are stored. */
    (void)wl_evaluation_control_source_observation_zero_locked(lane);
    control->completed.attempt_id = control->attempt_id;
    control->completed.limit = control->attempt_limit;
    control->completed.consumed = control->consumed;
    control->completed.execution_status = 0;
    control->completed.cleanup_status = 0;
}

static int
wl_evaluation_control_source_bank_publish_staged_report_locked(
    wl_evaluation_control_source_lane_state_t *lane)
{
    wl_evaluation_control_t *control = lane->control;
    int finished = wl_evaluation_control_source_observation_zero_locked(lane);
    control->completed.stop_reason = control->stop;
    control->completed.result = finished;
    wl_evaluation_control_financier_publish_inactive(control);
    lane->report_status = WL_EVALUATION_CONTROL_SOURCE_REPORT_FIXED_REARM;
    lane->running = false;
    const wl_evaluation_control_extrema_bank_t *lease =
        wl_evaluation_control_extrema_bank;
    if (lease && lease->retirement && lease->operation == control)
        wl_evaluation_control_extrema_retirement_sample(lease, NULL);
    return finished;
}

static int
wl_evaluation_control_source_bank_publish_issued_report_locked(
    wl_evaluation_control_source_lane_state_t *lane)
{
#ifdef WL_SESSION_TEST_HOOKS
    wl_evaluation_control_source_metadata_test_cancel(lane,
        WL_EVALUATION_CONTROL_TEST_SOURCE_AFTER_ISSUED_REPORT_FIELDS);
#endif
    return wl_evaluation_control_source_bank_publish_staged_report_locked(lane);
}

static int
wl_evaluation_control_source_bank_finish_issued_metadata_locked(
    wl_evaluation_control_source_lane_state_t *lane)
{
    wl_evaluation_control_source_bank_stage_issued_report_locked(lane);
    return wl_evaluation_control_source_bank_publish_issued_report_locked(lane);
}

static int
wl_evaluation_control_source_metadata_prepare_locked(
    wl_evaluation_control_source_lane_state_t *lane,
    wl_evaluation_control_source_metadata_prepare_fn prepare,
    const void *recipe, unsigned group,
    wl_evaluation_control_source_metadata_preparation_t *prepared)
{
    wl_evaluation_control_extrema_bank_t *lease =
        wl_evaluation_control_extrema_bank;
    bool observed = lease && lease->retirement &&
        lease->operation == lane->control;
    if (observed) wl_evaluation_control_extrema_retirement_sample(lease,
            lane->control);
    if (observed) lease->operation_locked = true;
    lane->callback_active = true;
    wl_evaluation_control_locked_metadata_action = true;
    int protocol = prepare(recipe, group, prepared);
    wl_evaluation_control_locked_metadata_action = false;
    lane->callback_active = false;
    if (observed) lease->operation_locked = false;
    if (observed) wl_evaluation_control_extrema_retirement_sample(lease,
            lane->control);
    return protocol;
}

/* Validate the automatic context before touching its actual private lane.
 * A successful lookup returns with BANK held. */
static int
wl_evaluation_control_source_metadata_lock_context(
    wl_evaluation_control_source_context_t *context, bool retained,
    wl_evaluation_control_source_lane_state_t **out)
{
    if (!context || context->identity != context || !context->bank
        || context->lane != WL_EVALUATION_CONTROL_SOURCE_OPERATION)
        return EINVAL;
    if (context->thread_cookie != &wl_evaluation_control_source_thread_cookie)
        return retained ? EBUSY : EINVAL;
    wl_evaluation_control_source_bank_t *bank = context->bank;
    wl_evaluation_control_extrema_retirement_bank_cut(bank);
    int rc = wl_evaluation_control_source_bank_lock(bank);
    if (rc) return rc;
    wl_evaluation_control_source_lane_state_t *lane =
        &bank->lanes[WL_EVALUATION_CONTROL_SOURCE_OPERATION];
    wl_evaluation_control_extrema_retirement_bank_cut(bank);
    if (lane->retained_state !=
        (retained ? WL_EVALUATION_CONTROL_SOURCE_METADATA
            : WL_EVALUATION_CONTROL_SOURCE_QUIESCENT)
        || lane->context != context || !lane->running || lane->callback_active
        || lane->observation || (retained &&
        !wl_evaluation_control_source_retained_metadata_valid(bank, lane))) {
        wl_evaluation_control_source_bank_unlock(bank); return EBUSY;
    }
    wl_evaluation_control_extrema_retirement_bank_cut(bank);
    *out = lane;
    return 0;
}

int
wl_evaluation_control_source_metadata_observe_issued(
    wl_evaluation_control_source_context_t *context)
{
    wl_evaluation_control_source_lane_state_t *lane;
    int rc = wl_evaluation_control_source_metadata_lock_context(context, false,
            &lane);
    if (rc) return rc;
    (void)wl_evaluation_control_source_observation_zero_locked(lane);
    wl_evaluation_control_source_bank_unlock(context->bank);
    return 0;
}

int
wl_evaluation_control_source_metadata_observe_bind_dispatch(
    wl_evaluation_control_source_context_t *context)
{
    wl_evaluation_control_source_lane_state_t *lane;
    int rc = wl_evaluation_control_source_metadata_lock_context(context, false,
            &lane);
    if (rc) return rc;
#ifdef WL_SESSION_TEST_HOOKS
    wl_evaluation_control_source_metadata_test_cancel(lane,
        WL_EVALUATION_CONTROL_TEST_SOURCE_BIND_DISPATCH);
#endif
    (void)wl_evaluation_control_source_observation_zero_locked(lane);
    wl_evaluation_control_source_bank_unlock(context->bank);
    return 0;
}

int
wl_evaluation_control_source_observation_adopt_unpaid(
    wl_evaluation_control_source_context_t *context)
{
    wl_evaluation_control_source_lane_state_t *lane;
    int rc = wl_evaluation_control_source_metadata_lock_context(context, false,
            &lane);
    if (rc) return rc;
    if (lane->charged_total || lane->control->consumed || lane->id != 1)
        abort();
    rc = wl_evaluation_control_source_observation_zero_locked(lane);
    if (rc) wl_evaluation_control_source_observation_settle_locked(lane,
            context);
    else lane->observation =
            WL_EVALUATION_CONTROL_SOURCE_OBSERVATION_UNPAID;
    wl_evaluation_control_source_bank_unlock(context->bank);
    return rc;
}

int
wl_evaluation_control_source_observation_unpaid(
    wl_evaluation_control_source_context_t *context, bool finish,
    wl_evaluation_control_source_unpaid_cut_t cut)
{
    if (!context || context->identity != context || !context->bank
        || context->lane != WL_EVALUATION_CONTROL_SOURCE_OPERATION
        || context->thread_cookie !=
        &wl_evaluation_control_source_thread_cookie) return EINVAL;
    wl_evaluation_control_source_bank_t *bank = context->bank;
    wl_evaluation_control_extrema_retirement_bank_cut(bank);
    int rc = wl_evaluation_control_source_bank_lock(bank);
    if (rc) return rc;
    wl_evaluation_control_source_lane_state_t *lane =
        &bank->lanes[WL_EVALUATION_CONTROL_SOURCE_OPERATION];
    if (bank->closing || lane->context != context || lane->callback_active
        || lane->observation !=
        WL_EVALUATION_CONTROL_SOURCE_OBSERVATION_UNPAID) {
        wl_evaluation_control_source_bank_unlock(bank);
        return EINVAL;
    }
#ifdef WL_SESSION_TEST_HOOKS
    if (cut == WL_EVALUATION_CONTROL_SOURCE_UNPAID_ORIGINAL_DISPATCH)
        wl_evaluation_control_source_observation_test_cancel(lane,
            WL_EVALUATION_CONTROL_TEST_SOURCE_ORIGINAL_ENTRY_DISPATCH);
    if (cut == WL_EVALUATION_CONTROL_SOURCE_UNPAID_MAIN_DISPATCH)
        wl_evaluation_control_source_observation_test_cancel(lane,
            WL_EVALUATION_CONTROL_TEST_SOURCE_MAIN_REBEGIN_DISPATCH);
    if (cut == WL_EVALUATION_CONTROL_SOURCE_UNPAID_COMPLETED_DISPATCH)
        wl_evaluation_control_source_observation_test_cancel(lane,
            WL_EVALUATION_CONTROL_TEST_SOURCE_COMPLETED_REBEGIN_DISPATCH);
    if (cut == WL_EVALUATION_CONTROL_SOURCE_UNPAID_MAIN_CLASSIFIER)
        wl_evaluation_control_source_observation_test_cancel(lane,
            WL_EVALUATION_CONTROL_TEST_SOURCE_MAIN_REBEGIN_CLASSIFIER);
#endif
#ifdef WL_SESSION_TEST_HOOKS
    if (cut >= WL_EVALUATION_CONTROL_SOURCE_UNPAID_ACK_DISPATCH
        && cut <= WL_EVALUATION_CONTROL_SOURCE_UNPAID_ACK_COMMIT)
        wl_evaluation_control_source_observation_test_cancel(lane,
            WL_EVALUATION_CONTROL_TEST_SOURCE_COMPLETED_ACK_DISPATCH
            + cut - WL_EVALUATION_CONTROL_SOURCE_UNPAID_ACK_DISPATCH);
#endif
    rc = wl_evaluation_control_source_observation_zero_locked(lane);
    if (!rc && finish &&
        cut == WL_EVALUATION_CONTROL_SOURCE_UNPAID_NATIVE_SEAL) {
        wl_evaluation_control_source_bank_stage_issued_report_locked(lane);
#ifdef WL_SESSION_TEST_HOOKS
        wl_evaluation_control_source_observation_test_cancel(lane,
            WL_EVALUATION_CONTROL_TEST_SOURCE_NATIVE_REBEGIN_FINAL);
#endif
        rc = wl_evaluation_control_source_bank_publish_staged_report_locked(
            lane);
        lane->observation = WL_EVALUATION_CONTROL_SOURCE_OBSERVATION_NONE;
        lane->context = NULL;
        context->identity = NULL;
    } else if (rc || finish)
        wl_evaluation_control_source_observation_settle_locked(lane, context);
    wl_evaluation_control_source_bank_unlock(bank);
    return rc;
}

int
wl_evaluation_control_source_observation_repark_unpaid(
    wl_evaluation_control_source_context_t *context,
    wl_evaluation_control_source_context_t *parked)
{
    if (!parked || parked->identity || !context || context->identity != context
        || !context->bank
        || context->lane != WL_EVALUATION_CONTROL_SOURCE_OPERATION
        || context->thread_cookie !=
        &wl_evaluation_control_source_thread_cookie) return EINVAL;
    wl_evaluation_control_source_bank_t *bank = context->bank;
    wl_evaluation_control_extrema_retirement_bank_cut(bank);
    int rc = wl_evaluation_control_source_bank_lock(bank);
    if (rc) return rc;
    wl_evaluation_control_source_lane_state_t *lane =
        &bank->lanes[WL_EVALUATION_CONTROL_SOURCE_OPERATION];
    if (bank->closing || lane->context != context || lane->callback_active
        || lane->parked_ready
        || lane->observation !=
        WL_EVALUATION_CONTROL_SOURCE_OBSERVATION_UNPAID) {
        wl_evaluation_control_source_bank_unlock(bank);
        return EINVAL;
    }
    rc = wl_evaluation_control_source_observation_zero_locked(lane);
    if (rc) wl_evaluation_control_source_observation_settle_locked(lane,
            context);
    else {
        /* Transfer the live zero-work lane. The prior paid report remains
         * the readable record until this observation actually settles. */
        parked->identity = parked;
        parked->bank = bank;
        parked->lane = WL_EVALUATION_CONTROL_SOURCE_OPERATION;
        parked->thread_cookie = context->thread_cookie;
        wl_evaluation_control_extrema_retirement_bank_cut(bank);
        lane->observation = WL_EVALUATION_CONTROL_SOURCE_OBSERVATION_NONE;
        lane->context = parked;
        lane->parked_ready = parked;
        context->identity = NULL;
    }
    wl_evaluation_control_source_bank_unlock(bank);
    return rc;
}

int
wl_evaluation_control_source_observation_adopt_issued(
    wl_evaluation_control_source_context_t *context)
{
    wl_evaluation_control_source_lane_state_t *lane;
    int rc = wl_evaluation_control_source_metadata_lock_context(context, false,
            &lane);
    if (rc) return rc;
    wl_evaluation_control_source_bank_t *bank = context->bank;
    rc = wl_evaluation_control_source_observation_zero_locked(lane);
#ifdef WL_SESSION_TEST_HOOKS
    if (!rc) wl_evaluation_control_source_observation_test_cancel(lane, 2);
#endif
    if (lane->charged_total || lane->control->consumed || lane->id != 1)
        abort();
    if (!rc) rc = wl_evaluation_control_source_metadata_charge_locked(lane,
                WL_EVALUATION_CONTROL_SOURCE_OBSERVATION_WORK, false);
    if (!rc) {
#ifdef WL_SESSION_TEST_HOOKS
        wl_evaluation_control_source_observation_test_cancel(lane, 3);
#endif
        rc = wl_evaluation_control_source_observation_zero_locked(lane);
    }
    if (rc) wl_evaluation_control_source_observation_settle_locked(lane,
            context);
    else lane->observation = WL_EVALUATION_CONTROL_SOURCE_OBSERVATION_ADOPTED;
    wl_evaluation_control_source_bank_unlock(bank);
    return rc;
}

int
wl_evaluation_control_source_observation_ready_cut(
    wl_evaluation_control_source_context_t *context,
    wl_evaluation_control_source_ready_cut_t cut)
{
    if (!context || context->identity != context || !context->bank
        || context->lane != WL_EVALUATION_CONTROL_SOURCE_OPERATION
        || context->thread_cookie !=
        &wl_evaluation_control_source_thread_cookie)
        return EINVAL;
    wl_evaluation_control_source_bank_t *bank = context->bank;
    wl_evaluation_control_extrema_retirement_bank_cut(bank);
    int rc = wl_evaluation_control_source_bank_lock(bank);
    if (rc) return rc;
    wl_evaluation_control_source_lane_state_t *lane =
        &bank->lanes[WL_EVALUATION_CONTROL_SOURCE_OPERATION];
    /* Only successful issued adoption installs this kind. The exact
     * still-linked context prevents another issuer/retained transition. */
    if (bank->closing || lane->context != context || lane->callback_active
        || lane->observation !=
        WL_EVALUATION_CONTROL_SOURCE_OBSERVATION_ADOPTED) {
        wl_evaluation_control_source_bank_unlock(bank); return EINVAL;
    }
    /* The live admitted context keeps the same private fixed controller
     * and the adopted observation charge until this context settles. */
#ifdef WL_SESSION_TEST_HOOKS
    if (cut != WL_EVALUATION_CONTROL_SOURCE_READY_SETUP)
        wl_evaluation_control_source_observation_test_cancel(lane,
            cut == WL_EVALUATION_CONTROL_SOURCE_READY_DISPATCH ?
            WL_EVALUATION_CONTROL_TEST_SOURCE_READY_BEFORE_BACKEND :
            cut == WL_EVALUATION_CONTROL_SOURCE_READY_BACKEND_ENTRY ?
            WL_EVALUATION_CONTROL_TEST_SOURCE_READY_BACKEND_ENTRY :
            cut == WL_EVALUATION_CONTROL_SOURCE_READY_BACKEND_OWNER ?
            WL_EVALUATION_CONTROL_TEST_SOURCE_READY_BACKEND_OWNER :
            cut == WL_EVALUATION_CONTROL_SOURCE_READY_BACKEND_COMPLETED ?
            WL_EVALUATION_CONTROL_TEST_SOURCE_READY_BACKEND_COMPLETED :
            cut == WL_EVALUATION_CONTROL_SOURCE_READY_BACKEND_BODY ?
            WL_EVALUATION_CONTROL_TEST_SOURCE_READY_BACKEND_BODY :
            cut == WL_EVALUATION_CONTROL_SOURCE_READY_FINANCIER_ENTRY ?
            WL_EVALUATION_CONTROL_TEST_SOURCE_READY_FINANCIER_ENTRY :
            cut == WL_EVALUATION_CONTROL_SOURCE_READY_MAIN_RETURN ?
            WL_EVALUATION_CONTROL_TEST_SOURCE_READY_MAIN_RETURN :
            cut == WL_EVALUATION_CONTROL_SOURCE_READY_AFTER_TAKE ?
            WL_EVALUATION_CONTROL_TEST_SOURCE_READY_AFTER_TAKE :
            cut == WL_EVALUATION_CONTROL_SOURCE_READY_FINANCIER_RETURN ?
            WL_EVALUATION_CONTROL_TEST_SOURCE_READY_FINANCIER_RETURN :
            cut == WL_EVALUATION_CONTROL_SOURCE_READY_DEFER_ENTRY ?
            WL_EVALUATION_CONTROL_TEST_SOURCE_READY_DEFER_ENTRY :
            cut == WL_EVALUATION_CONTROL_SOURCE_READY_TERMINAL_RETURN ?
            WL_EVALUATION_CONTROL_TEST_SOURCE_READY_TERMINAL_RETURN :
            cut == WL_EVALUATION_CONTROL_SOURCE_READY_BACKEND_RETURN ?
            WL_EVALUATION_CONTROL_TEST_SOURCE_READY_BACKEND_RETURN :
            cut == WL_EVALUATION_CONTROL_SOURCE_READY_COMPLETION_CAPTURE ?
            WL_EVALUATION_CONTROL_TEST_SOURCE_READY_COMPLETION_CAPTURE :
            cut == WL_EVALUATION_CONTROL_SOURCE_READY_COMPLETION_RETURN ?
            WL_EVALUATION_CONTROL_TEST_SOURCE_READY_COMPLETION_RETURN :
            cut == WL_EVALUATION_CONTROL_SOURCE_READY_COMPLETION_BACKEND_PROOF ?
            WL_EVALUATION_CONTROL_TEST_SOURCE_READY_COMPLETION_BACKEND_PROOF :
            cut == WL_EVALUATION_CONTROL_SOURCE_READY_COMPLETION_SCOPE_PROOF ?
            WL_EVALUATION_CONTROL_TEST_SOURCE_READY_COMPLETION_SCOPE_PROOF :
            cut == WL_EVALUATION_CONTROL_SOURCE_READY_COMPLETION_VALIDATION ?
            WL_EVALUATION_CONTROL_TEST_SOURCE_READY_COMPLETION_VALIDATION :
            cut == WL_EVALUATION_CONTROL_SOURCE_READY_COMPLETION_ENDPOINT ?
            WL_EVALUATION_CONTROL_TEST_SOURCE_READY_COMPLETION_ENDPOINT :
            cut ==
            WL_EVALUATION_CONTROL_SOURCE_READY_COMPLETION_ENDPOINT_PROOF ?
            WL_EVALUATION_CONTROL_TEST_SOURCE_READY_COMPLETION_ENDPOINT_PROOF :
            cut == WL_EVALUATION_CONTROL_SOURCE_READY_COMPLETION_RECAPTURE ?
            WL_EVALUATION_CONTROL_TEST_SOURCE_READY_COMPLETION_RECAPTURE :
            cut == WL_EVALUATION_CONTROL_SOURCE_READY_COMPLETION_VALUE ?
            WL_EVALUATION_CONTROL_TEST_SOURCE_READY_COMPLETION_VALUE :
            cut == WL_EVALUATION_CONTROL_SOURCE_READY_COMPLETION_COMPARE ?
            WL_EVALUATION_CONTROL_TEST_SOURCE_READY_COMPLETION_COMPARE :
            cut == WL_EVALUATION_CONTROL_SOURCE_READY_COMPLETION_PENDING ?
            WL_EVALUATION_CONTROL_TEST_SOURCE_READY_COMPLETION_PENDING :
            cut == WL_EVALUATION_CONTROL_SOURCE_READY_COMPLETION_PIN ?
            WL_EVALUATION_CONTROL_TEST_SOURCE_READY_COMPLETION_PIN :
            cut == WL_EVALUATION_CONTROL_SOURCE_READY_NEXT_OFFER ?
            WL_EVALUATION_CONTROL_TEST_SOURCE_READY_NEXT_OFFER :
            cut == WL_EVALUATION_CONTROL_SOURCE_READY_NEXT_OFFER_HEADER ?
            WL_EVALUATION_CONTROL_TEST_SOURCE_READY_NEXT_OFFER_HEADER :
            cut == WL_EVALUATION_CONTROL_SOURCE_READY_NEXT_OFFER_ACTOR ?
            WL_EVALUATION_CONTROL_TEST_SOURCE_READY_NEXT_OFFER_ACTOR :
            cut == WL_EVALUATION_CONTROL_SOURCE_READY_PROGRESS ? 6 : 4);
#endif
    rc = wl_evaluation_control_source_observation_zero_locked(lane);
    if (rc)
        wl_evaluation_control_source_observation_settle_locked(lane, context);
    wl_evaluation_control_source_bank_unlock(bank);
    return rc;
}

/* Compact actual progress on a linked zero-paid continuation. */
int
wl_evaluation_control_source_observation_unpaid_progress(
    wl_evaluation_control_source_context_t *context)
{
    if (!context || context->identity != context || !context->bank
        || context->lane != WL_EVALUATION_CONTROL_SOURCE_OPERATION
        || context->thread_cookie !=
        &wl_evaluation_control_source_thread_cookie)
        return EINVAL;
    wl_evaluation_control_source_bank_t *bank = context->bank;
    wl_evaluation_control_extrema_retirement_bank_cut(bank);
    int rc = wl_evaluation_control_source_bank_lock(bank);
    if (rc) return rc;
    wl_evaluation_control_source_lane_state_t *lane =
        &bank->lanes[WL_EVALUATION_CONTROL_SOURCE_OPERATION];
    /* Only successful issued adoption installs this kind. The exact
     * still-linked context prevents another issuer/retained transition. */
    if (bank->closing || lane->context != context || lane->callback_active
        || lane->observation !=
        WL_EVALUATION_CONTROL_SOURCE_OBSERVATION_UNPAID) {
        wl_evaluation_control_source_bank_unlock(bank); return EINVAL;
    }
    /* The live admitted context keeps the same private fixed controller
     * and the adopted observation charge until this context settles. */

    rc = wl_evaluation_control_source_observation_zero_locked(lane);
    if (rc)
        wl_evaluation_control_source_observation_settle_locked(lane, context);
    wl_evaluation_control_source_bank_unlock(bank);
    return rc;
}

/* The fixed predecessor report is already sealed under BANK. Start the
 * next actual phase while its admission owns the stable context address. */
static void
wl_evaluation_control_source_metadata_park_locked(
    wl_evaluation_control_source_bank_t *bank,
    wl_evaluation_control_source_lane_state_t *lane,
    wl_evaluation_control_source_context_t *parked)
{
    wl_evaluation_control_t *control = lane->control;
    control->active = true;
    control->stop = WL_EVALUATION_CONTROL_NONE;
#ifdef _MSC_VER
    (void)_InterlockedExchange64(
        (volatile __int64 *)&control->active_attempt_id, 1);
#else
    atomic_store_explicit(&control->active_attempt_id, 1, memory_order_release);
#endif
    lane->running = true;
#ifdef WL_SESSION_TEST_HOOKS
    wl_evaluation_control_source_observation_test_cancel(lane,
        WL_EVALUATION_CONTROL_TEST_SOURCE_READY_PARKED_OPEN);
#endif
    (void)wl_evaluation_control_source_observation_zero_locked(lane);
    lane->charged_total = 0;
    lane->report_status = WL_EVALUATION_CONTROL_SOURCE_REPORT_UNVERIFIED;
    control->consumed = 0;
    WL_RECEIPT_ISSUE(control);
    wl_evaluation_control_extrema_retirement_bank_cut(bank);
    parked->identity = parked;
    parked->bank = bank;
    parked->lane = WL_EVALUATION_CONTROL_SOURCE_OPERATION;
    parked->thread_cookie = &wl_evaluation_control_source_thread_cookie;
    lane->context = parked;
    lane->parked_ready = parked;
}

int
wl_evaluation_control_source_observation_ready_finish(
    wl_evaluation_control_source_context_t *context,
    wl_evaluation_control_source_context_t *parked)
{
    if ((parked && parked->identity) || !context
        || context->identity != context || !context->bank
        || context->lane != WL_EVALUATION_CONTROL_SOURCE_OPERATION
        || context->thread_cookie !=
        &wl_evaluation_control_source_thread_cookie)
        return EINVAL;
    wl_evaluation_control_source_bank_t *bank = context->bank;
    int rc = wl_evaluation_control_source_bank_lock(bank);
    if (rc) return rc;
    wl_evaluation_control_extrema_retirement_bank_cut(bank);
    wl_evaluation_control_source_lane_state_t *lane =
        &bank->lanes[WL_EVALUATION_CONTROL_SOURCE_OPERATION];
    /* As for READY progress, successful adoption proved the fixed running
     * state for this linked context and quiescent lane. */
    if (bank->closing || lane->context != context || lane->callback_active
        || lane->observation !=
        WL_EVALUATION_CONTROL_SOURCE_OBSERVATION_ADOPTED) {
        wl_evaluation_control_source_bank_unlock(bank); return EINVAL;
    }
#ifdef WL_SESSION_TEST_HOOKS
    wl_evaluation_control_source_observation_test_cancel(lane,
        WL_EVALUATION_CONTROL_TEST_SOURCE_READY_COMPLETION_RELEASE);
#endif
    rc = wl_evaluation_control_source_observation_zero_locked(lane);
    wl_evaluation_control_source_observation_settle_locked(lane, context);
    if (!rc && parked)
        wl_evaluation_control_source_metadata_park_locked(bank, lane, parked);
    wl_evaluation_control_source_bank_unlock(bank);
    return rc;
}

/* Only the admitted read-only TAKE proof can reach this observation while
 * its BANK lock is held. Settlement and unlock belong to its runner. */
int
wl_evaluation_control_source_observation_ready_proof_cut(
    wl_evaluation_control_source_context_t *context)
{
    wl_evaluation_control_source_lane_state_t *lane =
        wl_evaluation_control_source_ready_proof_lane;
    if (!lane || lane->context != context) return EINVAL;
#ifdef WL_SESSION_TEST_HOOKS
    wl_evaluation_control_source_observation_test_cancel(lane,
        WL_EVALUATION_CONTROL_TEST_SOURCE_READY_PROOF);
#endif
    return wl_evaluation_control_source_observation_zero_locked(lane);
}

int
wl_evaluation_control_source_observation_ready_prove(
    wl_evaluation_control_source_context_t *context,
    wl_evaluation_control_source_ready_proof_fn prove,
    wl_evaluation_control_source_ready_deliver_fn deliver, void *receipt)
{
    if (wl_evaluation_control_source_ready_proof_lane) return EBUSY;
    if (!prove || !deliver || !receipt || !context ||
        context->identity != context
        || !context->bank ||
        context->lane != WL_EVALUATION_CONTROL_SOURCE_OPERATION
        || context->thread_cookie !=
        &wl_evaluation_control_source_thread_cookie)
        return EINVAL;
    wl_evaluation_control_source_bank_t *bank = context->bank;
    wl_evaluation_control_extrema_retirement_bank_cut(bank);
    int rc = wl_evaluation_control_source_bank_lock(bank);
    if (rc) return rc;
    wl_evaluation_control_source_lane_state_t *lane =
        &bank->lanes[WL_EVALUATION_CONTROL_SOURCE_OPERATION];
    if (bank->closing || lane->context != context || lane->callback_active
        || lane->observation !=
        WL_EVALUATION_CONTROL_SOURCE_OBSERVATION_ADOPTED) {
        wl_evaluation_control_source_bank_unlock(bank); return EINVAL;
    }
    rc = wl_evaluation_control_source_observation_zero_locked(lane);
    bool continued = false;
    if (!rc) {
        lane->callback_active = true;
        wl_evaluation_control_locked_metadata_action = true;
        wl_evaluation_control_source_ready_proof_lane = lane;
        wl_evaluation_control_extrema_bank_t *lease =
            wl_evaluation_control_extrema_bank;
        bool observed = lease && lease->retirement &&
            lease->operation == lane->control;
        if (observed) lease->operation_locked = true;
        rc = prove(receipt);
        if (observed) lease->operation_locked = false;
        wl_evaluation_control_source_ready_proof_lane = NULL;
#ifdef WL_SESSION_TEST_HOOKS
        if (!rc) wl_evaluation_control_source_observation_test_cancel(lane, 5);
#endif
        int stopped =
            wl_evaluation_control_source_observation_zero_locked(lane);
        if (!rc && !stopped) {
            continued = deliver(receipt);
#ifdef WL_SESSION_TEST_HOOKS
            wl_evaluation_control_source_observation_test_cancel(lane,
                WL_EVALUATION_CONTROL_TEST_SOURCE_READY_AFTER_ACK);
#endif
            if (wl_evaluation_control_source_observation_zero_locked(lane))
                continued = false;
        }
        wl_evaluation_control_locked_metadata_action = false;
        lane->callback_active = false;
        if (!rc) rc = stopped;
    }
    if (!continued)
        wl_evaluation_control_source_observation_settle_locked(lane, context);
    wl_evaluation_control_source_bank_unlock(bank);
    return rc;
}

/* Sealed scalar commit of an authenticated completed ACK, never Native work. */
int
wl_evaluation_control_source_observation_unpaid_commit(
    wl_evaluation_control_source_context_t *context,
    wl_evaluation_control_source_ready_proof_fn prove,
    wl_evaluation_control_source_ready_deliver_fn deliver, void *receipt)
{
    if (wl_evaluation_control_source_ready_proof_lane) return EBUSY;
    if (!prove || !deliver || !receipt || !context ||
        context->identity != context
        || !context->bank ||
        context->lane != WL_EVALUATION_CONTROL_SOURCE_OPERATION
        || context->thread_cookie !=
        &wl_evaluation_control_source_thread_cookie)
        return EINVAL;
    wl_evaluation_control_source_bank_t *bank = context->bank;
    int rc = wl_evaluation_control_source_bank_lock(bank);
    if (rc) return rc;
    wl_evaluation_control_source_lane_state_t *lane =
        &bank->lanes[WL_EVALUATION_CONTROL_SOURCE_OPERATION];
    if (bank->closing || lane->context != context || lane->callback_active
        || lane->observation !=
        WL_EVALUATION_CONTROL_SOURCE_OBSERVATION_UNPAID) {
        wl_evaluation_control_source_bank_unlock(bank); return EINVAL;
    }
    rc = wl_evaluation_control_source_observation_zero_locked(lane);
    bool continued = false;
    if (!rc) {
        lane->callback_active = true;
        wl_evaluation_control_locked_metadata_action = true;
        wl_evaluation_control_source_ready_proof_lane = lane;
        rc = prove(receipt);
        wl_evaluation_control_source_ready_proof_lane = NULL;
#ifdef WL_SESSION_TEST_HOOKS
        if (!rc) wl_evaluation_control_source_observation_test_cancel(lane, 5);
#endif
        int stopped =
            wl_evaluation_control_source_observation_zero_locked(lane);
        if (!rc && !stopped) {
            continued = deliver(receipt);
#ifdef WL_SESSION_TEST_HOOKS
            wl_evaluation_control_source_observation_test_cancel(lane,
                WL_EVALUATION_CONTROL_TEST_SOURCE_COMPLETED_ACK_COMMIT);
#endif
            if (wl_evaluation_control_source_observation_zero_locked(lane))
                continued = false;
        }
        wl_evaluation_control_locked_metadata_action = false;
        lane->callback_active = false;
        if (!rc) rc = stopped;
    }
    if (!continued)
        wl_evaluation_control_source_observation_settle_locked(lane, context);
    wl_evaluation_control_source_bank_unlock(bank);
    return rc;
}

int
wl_evaluation_control_source_observation_ready_validation_cut(
    wl_evaluation_control_source_context_t *context,
    wl_evaluation_control_source_ready_validation_stage_t stage)
{
    wl_evaluation_control_source_lane_state_t *lane =
        wl_evaluation_control_source_ready_proof_lane;
    if (!lane || lane->context != context) return EINVAL;
#ifdef WL_SESSION_TEST_HOOKS
    if (stage != WL_EVALUATION_CONTROL_SOURCE_READY_VALIDATION_UNLABELED)
        wl_evaluation_control_source_observation_test_cancel(lane,
            WL_EVALUATION_CONTROL_TEST_SOURCE_READY_VALIDATION_ENVELOPE +
            stage);
#else
    (void)stage;
#endif
    return wl_evaluation_control_source_observation_zero_locked(lane);
}

int
wl_evaluation_control_source_observation_ready_validate(
    wl_evaluation_control_source_context_t *context,
    wl_evaluation_control_source_ready_validate_fn validate, void *data,
    int *stopped)
{
    if (wl_evaluation_control_locked_metadata_action) return EBUSY;
    if (!validate || !stopped || !context || context->identity != context
        || !context->bank
        || context->lane != WL_EVALUATION_CONTROL_SOURCE_OPERATION
        || context->thread_cookie !=
        &wl_evaluation_control_source_thread_cookie)
        return EINVAL;
    wl_evaluation_control_source_bank_t *bank = context->bank;
    wl_evaluation_control_extrema_retirement_bank_cut(bank);
    int rc = wl_evaluation_control_source_bank_lock(bank);
    if (rc) return rc;
    wl_evaluation_control_source_lane_state_t *lane =
        &bank->lanes[WL_EVALUATION_CONTROL_SOURCE_OPERATION];
    if (bank->closing || lane->context != context || lane->callback_active
        || (lane->observation !=
        WL_EVALUATION_CONTROL_SOURCE_OBSERVATION_ADOPTED
        && lane->observation !=
        WL_EVALUATION_CONTROL_SOURCE_OBSERVATION_UNPAID)) {
        wl_evaluation_control_source_bank_unlock(bank); return EINVAL;
    }
    *stopped = wl_evaluation_control_source_observation_zero_locked(lane);
    if (!*stopped) {
        lane->callback_active = true;
        wl_evaluation_control_locked_metadata_action = true;
        wl_evaluation_control_source_ready_proof_lane = lane;
        rc = validate(context, data);
        wl_evaluation_control_source_ready_proof_lane = NULL;
        wl_evaluation_control_locked_metadata_action = false;
        lane->callback_active = false;
        *stopped = wl_evaluation_control_source_observation_zero_locked(lane);
        if (rc == *stopped) rc = 0;
    }
    if (*stopped)
        wl_evaluation_control_source_observation_settle_locked(lane, context);
    wl_evaluation_control_source_bank_unlock(bank);
    return rc;
}

int
wl_evaluation_control_source_metadata_claim_issued(
    wl_evaluation_control_source_context_t *context,
    wl_evaluation_control_source_metadata_prepare_fn prepare,
    const void *recipe,
    wl_evaluation_control_source_metadata_preparation_t *prepared)
{
    if (!prepare || !recipe || !prepared) return -EINVAL;
    wl_evaluation_control_source_lane_state_t *lane;
    int rc = wl_evaluation_control_source_metadata_lock_context(context, false,
            &lane);
    if (rc) return -rc;
    /* The saved stop affects later preparation, not CLAIM's protocol. */
    (void)wl_evaluation_control_source_observation_zero_locked(lane);
    for (unsigned packet =
        WL_EVALUATION_CONTROL_SOURCE_METADATA_CLAIM_BIND_PACKET;
        packet <= WL_EVALUATION_CONTROL_SOURCE_METADATA_CLAIM_OFFER_PACKET;
        ++packet) {
        rc = wl_evaluation_control_source_metadata_prepare_locked(lane, prepare,
                recipe, packet, prepared);
        if (rc) break;
#ifdef WL_SESSION_TEST_HOOKS
        wl_evaluation_control_source_metadata_test_cancel(lane,
            WL_EVALUATION_CONTROL_TEST_SOURCE_AFTER_ISSUED_CLAIM_BIND
            + packet - WL_EVALUATION_CONTROL_SOURCE_METADATA_CLAIM_BIND_PACKET);
#endif
        (void)wl_evaluation_control_source_observation_zero_locked(lane);
    }
    wl_evaluation_control_source_bank_unlock(context->bank);
    return rc;
}

/* The only active context returned to a caller belongs to issued entry.
 * Authentication precedes parameter rejection: an actual owned phase must
 * settle even when the continuation recipe/policy is refused. */
static int
wl_evaluation_control_source_metadata_continue_mode(
    wl_evaluation_control_source_context_t *context,
    const wl_evaluation_control_source_phase_policy_t *policy,
    wl_evaluation_control_source_metadata_prepare_fn prepare,
    const void *recipe,
    wl_evaluation_control_source_metadata_preparation_t *prepared,
    bool retained, wl_evaluation_control_source_retained_output_t *out,
    bool split_preparation)
{
    const wl_evaluation_control_extrema_observer_t *outer =
        wl_evaluation_control_extrema_observer;
    if (outer && outer->issued_context != context) outer = NULL;
    if (outer) wl_evaluation_control_extrema_retirement_progress(
            outer->original, outer->id);
    wl_evaluation_control_source_lane_state_t *lane;
    int rc = wl_evaluation_control_source_metadata_lock_context(context,
            retained,
            &lane);
    if (rc) return rc;
    wl_evaluation_control_source_bank_t *bank = context->bank;
    const wl_evaluation_control_extrema_bank_t *lease =
        wl_evaluation_control_extrema_bank;
    if (lease && lease->bank != bank) lease = NULL;
    if (lease && lease->retirement)
        wl_evaluation_control_extrema_retirement_sample(lease, lane->control);
    wl_evaluation_control_t *original = outer ? outer->original :
        lease ? lease->original.control : NULL;
    uint64_t original_id = outer ? outer->id : lease ? lease->original.id : 0;
    if (original && (!lease || !lease->retirement))
        wl_evaluation_control_extrema_retirement_progress(original,
            original_id);
    if (lane->pending_issued_report) {
        wl_evaluation_control_source_bank_unlock(bank);
        return EBUSY;
    }
    if (split_preparation)
        (void)wl_evaluation_control_source_observation_zero_locked(lane);
    int protocol = 0;
    bool prepare_result = false;
    if (prepared) {
        prepared->entry.begun = true;
        prepared->entry.checkpoint_result = 0; /* Actual prior OPEN. */
        if (retained) {
            prepared->entry.settled = false;
            prepared->groups_completed = 0; prepared->preparation_protocol = 0;
            prepared->action = NULL; prepared->payload = NULL;
            prepared->outcome.action_result = 0;
            prepared->outcome.action_called = false;
            prepared->result_published = false;
        }
    }
    if (lease &&
        lease->retirement) wl_evaluation_control_extrema_retirement_sample(
            lease, lane->control);
    else if (original) wl_evaluation_control_extrema_retirement_progress(
            original, original_id);
    if (!policy || !prepare || !recipe || recipe == bank || !prepared
        || !policy->bootstrap_work || !policy->current_work ||
        !policy->close_work
        || policy->bootstrap_work > WL_EVALUATION_CONTROL_QUANTUM
        || policy->current_work > WL_EVALUATION_CONTROL_QUANTUM
        || policy->close_work > WL_EVALUATION_CONTROL_QUANTUM
        || (retained && !out)) {
        protocol = EINVAL; rc = EINVAL; goto settle;
    }
    if (lease &&
        lease->retirement) wl_evaluation_control_extrema_retirement_sample(
            lease, lane->control);
    else if (original) wl_evaluation_control_extrema_retirement_progress(
            original, original_id);
    /* The real first zero covered the BANK. Observe the terminal parent
     * separately before bootstrap. No group, payment or verdict advances. */
    if (split_preparation && prepared->terminal_poll) {
        protocol = wl_evaluation_control_source_metadata_prepare_locked(lane,
                prepare, recipe,
                WL_EVALUATION_CONTROL_SOURCE_METADATA_TERMINAL_POLL, prepared);
        if (protocol) {
            rc = protocol;
            goto settle;
        }
    }
    prepare_result = split_preparation;
    if (!rc) rc = wl_evaluation_control_source_metadata_charge_locked(lane,
                policy->bootstrap_work, retained);
    if (!rc && split_preparation) {
        rc = wl_evaluation_control_source_metadata_prepare_locked(lane, prepare,
                recipe, WL_EVALUATION_CONTROL_SOURCE_METADATA_BINDING_PACKET,
                prepared);
        if (rc) {
            prepared->preparation_protocol = rc;
            goto settle;
        }
#ifdef WL_SESSION_TEST_HOOKS
        wl_evaluation_control_source_metadata_test_cancel(lane,
            WL_EVALUATION_CONTROL_TEST_SOURCE_AFTER_ISSUED_BINDING);
#endif
        rc = wl_evaluation_control_source_observation_zero_locked(lane);
    }
    for (unsigned group = 0; !rc && group < 3; ++group) {
        if (split_preparation && group == 1) {
            for (unsigned packet =
                WL_EVALUATION_CONTROL_SOURCE_METADATA_TUPLE_ROUTE_PACKET;
                !rc && packet <=
                WL_EVALUATION_CONTROL_SOURCE_METADATA_TUPLE_VALIDATE_PACKET;
                ++packet) {
                rc = wl_evaluation_control_source_metadata_prepare_locked(lane,
                        prepare, recipe, packet, prepared);
                if (rc) {
                    prepared->preparation_protocol = rc;
                    break;
                }
#ifdef WL_SESSION_TEST_HOOKS
                wl_evaluation_control_source_metadata_test_cancel(lane,
                    WL_EVALUATION_CONTROL_TEST_SOURCE_AFTER_ISSUED_TUPLE_ROUTE
                    + packet -
                    WL_EVALUATION_CONTROL_SOURCE_METADATA_TUPLE_ROUTE_PACKET);
#endif
                rc = wl_evaluation_control_source_observation_zero_locked(lane);
            }
            if (rc) break;
        }
        if (split_preparation && group == 2) {
            rc = wl_evaluation_control_source_metadata_prepare_locked(lane,
                    prepare, recipe,
                    WL_EVALUATION_CONTROL_SOURCE_METADATA_ACTION_PACKET,
                    prepared);
            if (rc) {
                prepared->preparation_protocol = rc;
                break;
            }
#ifdef WL_SESSION_TEST_HOOKS
            wl_evaluation_control_source_metadata_test_cancel(lane,
                WL_EVALUATION_CONTROL_TEST_SOURCE_AFTER_ISSUED_ACTION_SELECTION);
#endif
            rc = wl_evaluation_control_source_observation_zero_locked(lane);
            if (rc) break;
        }
        if (lease &&
            lease->retirement) wl_evaluation_control_extrema_retirement_sample(
                lease, lane->control);
        else if (original) wl_evaluation_control_extrema_retirement_progress(
                original, original_id);
        prepared->preparation_protocol =
            wl_evaluation_control_source_metadata_prepare_locked(lane, prepare,
                recipe, group, prepared);
        if (prepared->preparation_protocol) {
            protocol = prepared->preparation_protocol > 0 ?
                prepared->preparation_protocol : EINVAL;
            rc = prepared->preparation_protocol;
            break;
        }
        prepared->groups_completed = group + 1;
#ifdef WL_SESSION_TEST_HOOKS
        wl_evaluation_control_source_metadata_test_cancel(lane, group + 2);
#endif
        rc = wl_evaluation_control_source_metadata_charge_locked(lane, 0,
                retained);
    }
#ifdef WL_SESSION_TEST_HOOKS
    if (!rc && wl_evaluation_control_test_source_lexical_cancel_before_action) {
        wl_evaluation_control_test_source_lexical_cancel_before_action = false;
        wl_evaluation_control_request_cancel(lane->control);
    }
#endif
    if (lease &&
        lease->retirement) wl_evaluation_control_extrema_retirement_sample(
            lease, lane->control);
    else if (original) wl_evaluation_control_extrema_retirement_progress(
            original, original_id);
    if (!rc && (!prepared->action || !prepared->result_published)) {
        protocol = EINVAL; rc = EINVAL;
    }
    if (!rc) rc = wl_evaluation_control_source_metadata_charge_locked(lane,
                policy->current_work, retained);
    if (!rc) {
        lane->callback_active = true;
        wl_evaluation_control_locked_metadata_action = true;
        if (lease && lease->retirement)
            wl_evaluation_control_extrema_retirement_sample(lease,
                lane->control);
        else if (original) wl_evaluation_control_extrema_retirement_progress(
                original, original_id);
        prepared->outcome.action_result = prepared->action(prepared->payload);
        if (lease && lease->retirement)
            wl_evaluation_control_extrema_retirement_sample(lease,
                lane->control);
        wl_evaluation_control_locked_metadata_action = false;
        prepared->outcome.action_called = true;
#ifdef WL_SESSION_TEST_HOOKS
        if (wl_evaluation_control_test_source_lexical_cancel_after_action) {
            wl_evaluation_control_test_source_lexical_cancel_after_action =
                false;
            wl_evaluation_control_request_cancel(lane->control);
        }
#endif
        lane->callback_active = false;
        if (lease && lease->retirement)
            wl_evaluation_control_extrema_retirement_sample(lease,
                lane->control);
        else if (original) wl_evaluation_control_extrema_retirement_progress(
                original, original_id);
        rc = wl_evaluation_control_source_metadata_charge_locked(lane,
                policy->close_work, retained);
#ifdef WL_SESSION_TEST_HOOKS
        if (!retained && !rc
            && wl_evaluation_control_test_source_issued_cancel_before_finish) {
            wl_evaluation_control_test_source_issued_cancel_before_finish =
                false;
            wl_evaluation_control_request_cancel(lane->control);
        }
#endif
    }
settle:;
    if (lease &&
        lease->retirement) wl_evaluation_control_extrema_retirement_sample(
            lease, lane->control);
    else if (original) wl_evaluation_control_extrema_retirement_progress(
            original, original_id);
    bool defer_report = false;
    if (prepare_result) {
        int stop = wl_evaluation_control_source_observation_zero_locked(lane);
        if (!rc) rc = stop;
        if (!wl_evaluation_control_source_metadata_prepare_locked(lane, prepare,
            recipe, WL_EVALUATION_CONTROL_SOURCE_METADATA_RESULT_AUTH_PACKET,
            prepared)) {
#ifdef WL_SESSION_TEST_HOOKS
            wl_evaluation_control_source_metadata_test_cancel(lane,
                WL_EVALUATION_CONTROL_TEST_SOURCE_AFTER_ISSUED_RESULT_AUTH);
#endif
            stop = wl_evaluation_control_source_observation_zero_locked(lane);
            if (!rc) rc = stop;
            (void)wl_evaluation_control_source_metadata_prepare_locked(lane,
                prepare, recipe,
                WL_EVALUATION_CONTROL_SOURCE_METADATA_RESULT_PREPARE_PACKET,
                prepared);
#ifdef WL_SESSION_TEST_HOOKS
            wl_evaluation_control_source_metadata_test_cancel(lane,
                WL_EVALUATION_CONTROL_TEST_SOURCE_AFTER_ISSUED_RESULT_PREPARE);
#endif
            stop = wl_evaluation_control_source_observation_zero_locked(lane);
            if (!rc) rc = stop;
            int staged =
                wl_evaluation_control_source_metadata_prepare_locked(lane,
                    prepare, recipe,
                    WL_EVALUATION_CONTROL_SOURCE_METADATA_RESULT_READY_PACKET,
                    prepared);
#ifdef WL_SESSION_TEST_HOOKS
            if (!staged || staged ==
                WL_EVALUATION_CONTROL_SOURCE_METADATA_PRESENTED_READY)
                wl_evaluation_control_source_metadata_test_cancel(lane,
                    WL_EVALUATION_CONTROL_TEST_SOURCE_AFTER_ISSUED_PRESENTATION);
#endif
            defer_report = !rc && staged ==
                WL_EVALUATION_CONTROL_SOURCE_METADATA_PRESENTED_READY;
        }
    }
    int finished;
    if (defer_report) {
        wl_evaluation_control_source_bank_stage_issued_report_locked(lane);
        if (!wl_evaluation_control_source_observation_zero_locked(lane)) {
            /* Same automatic context and preparation, no public handoff. */
            lane->pending_issued_report = prepared;
            wl_evaluation_control_source_bank_unlock(bank);
            return 0;
        }
        finished =
            wl_evaluation_control_source_bank_publish_issued_report_locked(
            lane);
    } else if (outer) {
        wl_evaluation_control_source_bank_stage_issued_report_locked(lane);
        wl_evaluation_control_extrema_retirement_progress(outer->original,
            outer->id);
        finished =
            wl_evaluation_control_source_bank_publish_issued_report_locked(
            lane);
    } else finished =
            retained ? wl_evaluation_control_source_bank_finish_phase(lane)
            : wl_evaluation_control_source_bank_finish_issued_metadata_locked(
            lane);
    if (prepared) prepared->entry.settled = true;
    lane->context = NULL;
    context->identity = NULL;
    if (retained) {
        lane->retained_state = WL_EVALUATION_CONTROL_SOURCE_FINISH_PENDING;
        lane->running = true;
        if (out) {
            out->financial_result = finished;
            out->state = lane->retained_state;
            out->opened = false;
            out->report_verified = lane->report_status >=
                WL_EVALUATION_CONTROL_SOURCE_REPORT_VERIFIED;
        }
    }
    wl_evaluation_control_source_bank_unlock(bank);
    return retained ? protocol : rc ? rc : finished;
}

int
wl_evaluation_control_source_metadata_continue_issued(
    wl_evaluation_control_source_context_t *context,
    const wl_evaluation_control_source_phase_policy_t *policy,
    wl_evaluation_control_source_metadata_prepare_fn prepare,
    const void *recipe,
    wl_evaluation_control_source_metadata_preparation_t *prepared)
{
    return wl_evaluation_control_source_metadata_continue_mode(context, policy,
               prepare, recipe, prepared, false, NULL, false);
}

int
wl_evaluation_control_source_metadata_continue_issued_bound(
    wl_evaluation_control_source_context_t *context,
    const wl_evaluation_control_source_phase_policy_t *policy,
    wl_evaluation_control_source_metadata_prepare_fn prepare,
    const void *recipe,
    wl_evaluation_control_source_metadata_preparation_t *prepared)
{
    return wl_evaluation_control_source_metadata_continue_mode(context, policy,
               prepare, recipe, prepared, false, NULL, true);
}

int
wl_evaluation_control_source_metadata_finish_issued_ready(
    wl_evaluation_control_source_context_t *context,
    wl_evaluation_control_source_metadata_preparation_t *prepared,
    wl_evaluation_control_source_context_t *parked)
{
    if (!prepared || !parked || parked->identity || !context
        || context->identity != context || !context->bank
        || context->lane != WL_EVALUATION_CONTROL_SOURCE_OPERATION
        || context->thread_cookie !=
        &wl_evaluation_control_source_thread_cookie)
        return EINVAL;
    wl_evaluation_control_source_bank_t *bank = context->bank;
    wl_evaluation_control_extrema_retirement_bank_cut(bank);
    int rc = wl_evaluation_control_source_bank_lock(bank);
    if (rc) return rc;
    wl_evaluation_control_source_lane_state_t *lane =
        &bank->lanes[WL_EVALUATION_CONTROL_SOURCE_OPERATION];
    if (bank->closing || lane->context != context || lane->callback_active
        || lane->pending_issued_report != prepared) {
        wl_evaluation_control_source_bank_unlock(bank);
        return EINVAL;
    }
    lane->pending_issued_report = NULL;
#ifdef WL_SESSION_TEST_HOOKS
    wl_evaluation_control_source_metadata_test_cancel(lane,
        WL_EVALUATION_CONTROL_TEST_SOURCE_AFTER_ISSUED_HANDOFF);
#endif
    rc = wl_evaluation_control_source_bank_publish_issued_report_locked(lane);
    prepared->entry.settled = true;
    lane->context = NULL;
    context->identity = NULL;
    if (!rc)
        wl_evaluation_control_source_metadata_park_locked(bank, lane, parked);
    wl_evaluation_control_source_bank_unlock(bank);
    return rc;
}

static int
wl_evaluation_control_source_metadata_lock_parked_ready(
    wl_evaluation_control_source_bank_t *bank,
    wl_evaluation_control_source_context_t *parked,
    wl_evaluation_control_source_lane_state_t **out)
{
    /* Admission owns the standby. A successful BIND role uses the
     * owning BANK as its cookie because the next role may change threads.
     * Only the exact linked context can observe or transfer the standby. */
    if (parked->thread_cookie != &wl_evaluation_control_source_thread_cookie
        && parked->thread_cookie != bank) return EBUSY;
    wl_evaluation_control_extrema_retirement_bank_cut(bank);
    int rc = wl_evaluation_control_source_bank_lock(bank);
    if (rc) return rc;
    wl_evaluation_control_source_lane_state_t *lane =
        &bank->lanes[WL_EVALUATION_CONTROL_SOURCE_OPERATION];
    if (lane->parked_ready != parked || lane->context != parked) {
        wl_evaluation_control_source_bank_unlock(bank);
        return EINVAL;
    }
    /* Both links still designate the parked generation under BANK. */
    WL_EVALUATION_CONTROL_NEUTRAL_READ(lane->control);
    *out = lane;
    return 0;
}

int
wl_evaluation_control_source_metadata_observe_parked_ready(
    wl_evaluation_control_source_bank_t *bank,
    wl_evaluation_control_source_context_t *parked, bool at_release)
{
    wl_evaluation_control_source_lane_state_t *lane;
    int rc = wl_evaluation_control_source_metadata_lock_parked_ready(bank,
            parked,
            &lane);
    if (rc) return rc;
#ifdef WL_SESSION_TEST_HOOKS
    if (at_release) wl_evaluation_control_source_observation_test_cancel(lane,
            WL_EVALUATION_CONTROL_TEST_SOURCE_READY_PARKED_RELEASE);
#else
    (void)at_release;
#endif
    rc = wl_evaluation_control_source_observation_zero_locked(lane);
    wl_evaluation_control_source_bank_unlock(bank);
    wl_evaluation_control_extrema_retirement_bank_cut(bank);
    return rc;
}

int
wl_evaluation_control_source_metadata_observe_parked_bind(
    wl_evaluation_control_source_bank_t *bank,
    wl_evaluation_control_source_context_t *parked)
{
    if (parked->thread_cookie != bank) return EINVAL;
    wl_evaluation_control_source_lane_state_t *lane;
    int rc = wl_evaluation_control_source_metadata_lock_parked_ready(bank,
            parked, &lane);
    if (rc) return rc;
    rc = wl_evaluation_control_source_observation_zero_locked(lane);
    wl_evaluation_control_source_bank_unlock(bank);
    return rc;
}

int
wl_evaluation_control_source_metadata_attach_issued_ready(
    wl_evaluation_control_source_bank_t *bank,
    wl_evaluation_control_source_context_t *parked,
    wl_evaluation_control_source_context_t *context)
{
    if (!context || context == parked) return EINVAL;
    wl_evaluation_control_source_lane_state_t *lane;
    int rc = wl_evaluation_control_source_metadata_lock_parked_ready(bank,
            parked,
            &lane);
    if (rc) return rc;
#ifdef WL_SESSION_TEST_HOOKS
    /* A transferred bind has already begun its standby. Target its
     * actual entry observation before attaching the receiving actor. */
    if (parked->thread_cookie == bank)
        wl_evaluation_control_source_metadata_test_cancel(lane, 1);
#endif
    rc = wl_evaluation_control_source_observation_zero_locked(lane);
    lane->parked_ready = NULL;
    if (rc) wl_evaluation_control_source_observation_settle_locked(lane,
            parked);
    else {
        context->identity = context;
        context->bank = bank;
        context->lane = WL_EVALUATION_CONTROL_SOURCE_OPERATION;
        context->thread_cookie = &wl_evaluation_control_source_thread_cookie;
        lane->context = context;
        parked->identity = NULL;
    }
    wl_evaluation_control_source_bank_unlock(bank);
    return rc;
}

int
wl_evaluation_control_source_metadata_continue_retained_owned(
    wl_evaluation_control_source_context_t *context,
    const wl_evaluation_control_source_phase_policy_t *policy,
    wl_evaluation_control_source_metadata_prepare_fn prepare,
    const void *recipe,
    wl_evaluation_control_source_metadata_preparation_t *prepared,
    wl_evaluation_control_source_retained_output_t *out)
{
    return wl_evaluation_control_source_metadata_continue_mode(context, policy,
               prepare, recipe, prepared, true, out, false);
}

/* Authenticate and settle the actual fixed CLOSE lane. */
int
wl_evaluation_control_source_metadata_continue_close_owned(
    wl_evaluation_control_source_context_t *context,
    const wl_evaluation_control_source_phase_policy_t *policy,
    wl_evaluation_control_source_metadata_prepare_fn prepare,
    const void *recipe,
    wl_evaluation_control_source_metadata_preparation_t *prepared)
{
    if (!context || context->identity != context || !context->bank
        || context->lane != WL_EVALUATION_CONTROL_SOURCE_CLOSE
        || context->thread_cookie !=
        &wl_evaluation_control_source_thread_cookie)
        return EINVAL;
    wl_evaluation_control_source_bank_t *bank = context->bank;
    int rc = wl_evaluation_control_source_bank_lock(bank);
    if (rc) return rc;
    wl_evaluation_control_source_lane_state_t *lane =
        &bank->lanes[WL_EVALUATION_CONTROL_SOURCE_CLOSE];
    if (lane->context != context || !lane->running || lane->callback_active) {
        wl_evaluation_control_source_bank_unlock(bank); return EBUSY;
    }
    if (prepared) {
        prepared->entry.begun = true;
        prepared->entry.checkpoint_result = 0; /* Actual prior OPEN. */
    }
    if (!policy || !prepare || !recipe || recipe == bank || !prepared
        || !policy->bootstrap_work || !policy->current_work ||
        !policy->close_work
        || policy->bootstrap_work > WL_EVALUATION_CONTROL_QUANTUM
        || policy->current_work > WL_EVALUATION_CONTROL_QUANTUM
        || policy->close_work > WL_EVALUATION_CONTROL_QUANTUM) {
        rc = EINVAL; goto settle;
    }
    if (!rc) rc = wl_evaluation_control_source_bank_charge(lane,
                policy->bootstrap_work);
    for (unsigned group = 0; !rc && group < 3; ++group) {
        lane->callback_active = true;
        wl_evaluation_control_locked_metadata_action = true;
        prepared->preparation_protocol = prepare(recipe, group, prepared);
        wl_evaluation_control_locked_metadata_action = false;
        lane->callback_active = false;
        if (prepared->preparation_protocol) {
            rc = prepared->preparation_protocol;
            break;
        }
        prepared->groups_completed = group + 1;
#ifdef WL_SESSION_TEST_HOOKS
        wl_evaluation_control_source_metadata_test_cancel(lane, group + 2);
#endif
        rc = wl_evaluation_control_source_bank_charge(lane, 0);
    }
#ifdef WL_SESSION_TEST_HOOKS
    if (!rc && wl_evaluation_control_test_source_lexical_cancel_before_action) {
        wl_evaluation_control_test_source_lexical_cancel_before_action = false;
        wl_evaluation_control_request_cancel(lane->control);
    }
#endif
    /* A checked preparation can enclose this lexical action. BANK
     * remains locked across both samples. A foreign or detached lane
     * is never a substitute for the owning thread's live context. */
    wl_evaluation_control_source_lane_state_t *parent =
        &bank->lanes[WL_EVALUATION_CONTROL_SOURCE_OPERATION];
    if (!parent->context || parent->context->thread_cookie !=
        &wl_evaluation_control_source_thread_cookie ||
        parent->observation != WL_EVALUATION_CONTROL_SOURCE_OBSERVATION_GENERIC)
        parent = NULL;
    if (!rc && (!prepared->action || !prepared->result_published)) rc = EINVAL;
    if (!rc) rc = wl_evaluation_control_source_bank_charge(lane,
                policy->current_work);
    if (parent) wl_evaluation_control_held_progress(parent->control,
            parent->id);
    if (!rc) {
        lane->callback_active = true;
        wl_evaluation_control_locked_metadata_action = true;
        prepared->outcome.action_result = prepared->action(prepared->payload);
        wl_evaluation_control_locked_metadata_action = false;
        prepared->outcome.action_called = true;
#ifdef WL_SESSION_TEST_HOOKS
        if (wl_evaluation_control_test_source_lexical_cancel_after_action) {
            wl_evaluation_control_test_source_lexical_cancel_after_action =
                false;
            wl_evaluation_control_request_cancel(lane->control);
        }
#endif
        if (parent) wl_evaluation_control_held_progress(parent->control,
                parent->id);
        lane->callback_active = false;
        rc = wl_evaluation_control_source_bank_charge(lane, policy->close_work);
    }
settle:;
    int finished = wl_evaluation_control_source_bank_finish_phase(lane);
    if (prepared) prepared->entry.settled = true;
    lane->context = NULL;
    context->identity = NULL;
    wl_evaluation_control_source_bank_unlock(bank);
    return rc ? rc : finished;
}

static int
wl_evaluation_control_source_metadata_bind_continue_mode(
    wl_evaluation_control_source_context_t *context,
    wl_evaluation_control_source_metadata_bind_prepare_fn prepare,
    wl_evaluation_control_source_metadata_bind_fn bind,
    wl_evaluation_control_source_metadata_bind_role_fn prepare_role, void *root,
    wl_evaluation_control_source_metadata_bind_outcome_t *out, bool retained,
    bool bounded,
    wl_evaluation_control_source_retained_output_t *retained_out,
    wl_evaluation_control_source_context_t *parked)
{
    if ((parked && parked->identity)
        || !context || context->identity != context || !context->bank
        || context->lane !=
        WL_EVALUATION_CONTROL_SOURCE_OPERATION) return EINVAL;
    if (context->thread_cookie != &wl_evaluation_control_source_thread_cookie)
        return retained ? EBUSY : EINVAL;
    wl_evaluation_control_source_bank_t *bank = context->bank;
    int rc = wl_evaluation_control_source_bank_lock(bank);
    if (rc) return rc;
    wl_evaluation_control_source_lane_state_t *lane =
        &bank->lanes[WL_EVALUATION_CONTROL_SOURCE_OPERATION];
    if (lane->retained_state !=
        (retained ? WL_EVALUATION_CONTROL_SOURCE_METADATA
            : WL_EVALUATION_CONTROL_SOURCE_QUIESCENT)
        || lane->context != context || !lane->running || lane->callback_active
        || lane->observation || (retained &&
        !wl_evaluation_control_source_retained_metadata_valid(bank, lane))) {
        wl_evaluation_control_source_bank_unlock(bank); return EBUSY;
    }
    /* Sample the authenticated lane without moving the cancellation
     * decision ahead of preparation or changing protocol precedence. */
    if (!bounded) WL_EVALUATION_CONTROL_NEUTRAL_READ(lane->control);
    if (bounded) (void)wl_evaluation_control_source_observation_zero_locked(
            lane);
    int protocol = 0;
    if (out) {
        out->cursor = NULL; out->before_cursor = 0; out->after_cursor = 0;
        out->preparation_protocol = 0; out->role_called = false;
        out->complete_selected = false; out->settled = false;
    }
    if (!prepare || (bounded ? !prepare_role : !bind)
        || !root || root == bank || !out
        || (retained && !retained_out)) {
        protocol = EINVAL; rc = EINVAL; goto settle;
    }
    /* Keep slot validation and its protocol precedence after the cut. */
    if (bounded) (void)wl_evaluation_control_source_observation_zero_locked(
            lane);
    unsigned last_group = 1;
    for (unsigned group = 0; !rc && group <= last_group; ++group) {
        lane->callback_active = true;
        wl_evaluation_control_locked_metadata_action = true;
        /* The BANK still excludes replacement of this OPERATION. */
        WL_EVALUATION_CONTROL_NEUTRAL_READ(lane->control);
        out->preparation_protocol = prepare(root, group, out);
        wl_evaluation_control_locked_metadata_action = false;
        lane->callback_active = false;
        if (out->preparation_protocol) {
            protocol = out->preparation_protocol > 0 ?
                out->preparation_protocol : EINVAL;
            rc = out->preparation_protocol; break;
        }
#ifdef WL_SESSION_TEST_HOOKS
        if (group >= WL_EVALUATION_CONTROL_SOURCE_BIND_COMPLETE_HEADER)
            wl_evaluation_control_source_metadata_test_cancel(lane,
                WL_EVALUATION_CONTROL_TEST_SOURCE_AFTER_BIND_COMPLETE_HEADER
                + group - WL_EVALUATION_CONTROL_SOURCE_BIND_COMPLETE_HEADER);
        if (group == 0 || group == last_group)
            wl_evaluation_control_source_metadata_test_cancel(lane,
                group ? 3 : 2);
#endif
        rc = wl_evaluation_control_source_metadata_charge_locked(lane, 0,
                !bounded);
        if (!rc && bounded && group == 0 && out->before_cursor == 4) {
            group = WL_EVALUATION_CONTROL_SOURCE_BIND_COMPLETE_HEADER - 1;
            last_group = WL_EVALUATION_CONTROL_SOURCE_BIND_COMPLETE_CONSTRUCTOR;
        }
    }
    if (!rc && (!out->cursor || out->before_cursor > 4
        || *out->cursor != out->before_cursor)) {
        protocol = EINVAL; rc = EINVAL;
    }
    if (!rc && out->before_cursor < 4) {
        wl_evaluation_control_source_metadata_bind_role_t role;
        if (bounded) {
            role.publish = NULL;
            lane->callback_active = true;
            wl_evaluation_control_locked_metadata_action = true;
            prepare_role(root, out->before_cursor, &role);
            wl_evaluation_control_locked_metadata_action = false;
            lane->callback_active = false;
            if (!role.publish) {
                protocol = EINVAL; rc = EINVAL; goto settle;
            }
#ifdef WL_SESSION_TEST_HOOKS
            wl_evaluation_control_source_metadata_test_cancel(lane,
                WL_EVALUATION_CONTROL_TEST_SOURCE_AFTER_BIND_ROLE_PREPARE);
#endif
            rc = wl_evaluation_control_source_observation_zero_locked(lane);
        }
        if (!rc) rc = wl_evaluation_control_source_metadata_charge_locked(lane,
                    10, !bounded);
        if (bounded && !rc) {
#ifdef WL_SESSION_TEST_HOOKS
            wl_evaluation_control_source_metadata_test_cancel(lane,
                WL_EVALUATION_CONTROL_TEST_SOURCE_AFTER_BIND_ROLE_PAYMENT);
#endif
            rc = wl_evaluation_control_source_observation_zero_locked(lane);
        }
        if (!rc) {
            lane->callback_active = true;
            wl_evaluation_control_locked_metadata_action = true;
            if (bounded) role.publish(root, out->before_cursor, &role);
            else out->preparation_protocol = bind(root, out->before_cursor);
            wl_evaluation_control_locked_metadata_action = false;
            lane->callback_active = false;
            if (!bounded) WL_EVALUATION_CONTROL_NEUTRAL_READ(lane->control);
            out->role_called = true;
            out->after_cursor = *out->cursor;
            if (out->preparation_protocol) {
                protocol = out->preparation_protocol > 0 ?
                    out->preparation_protocol : EINVAL;
                rc = out->preparation_protocol;
            } else if (out->after_cursor != out->before_cursor + 1) {
                protocol = EINVAL; rc = EINVAL;
            }
#ifdef WL_SESSION_TEST_HOOKS
            wl_evaluation_control_source_metadata_test_cancel(lane, 4);
#endif
            if (!rc) rc = wl_evaluation_control_source_metadata_charge_locked(
                    lane, 0, !bounded);
        }
    } else if (!rc) {
        out->after_cursor = out->before_cursor;
        out->complete_selected = true;
    }
settle:;
    int finished = retained ? wl_evaluation_control_source_bank_finish_phase(
        lane) : wl_evaluation_control_source_bank_finish_issued_metadata_locked(
        lane);
    if (out) out->settled = true;
    lane->context = NULL; context->identity = NULL;
    if (parked && !rc && !finished
        && (out->role_called || out->complete_selected)) {
        wl_evaluation_control_source_metadata_park_locked(bank, lane, parked);
        parked->thread_cookie = bank;
    }
    if (retained) {
        lane->retained_state = WL_EVALUATION_CONTROL_SOURCE_FINISH_PENDING;
        lane->running = true;
        if (retained_out) {
            retained_out->financial_result = finished;
            retained_out->state = lane->retained_state;
            retained_out->opened = false;
            retained_out->report_verified = lane->report_status >=
                WL_EVALUATION_CONTROL_SOURCE_REPORT_VERIFIED;
        }
    }
    wl_evaluation_control_source_bank_unlock(bank);
    return retained ? protocol : rc ? rc : finished;
}

int
wl_evaluation_control_source_metadata_bind_continue_issued(
    wl_evaluation_control_source_context_t *context,
    wl_evaluation_control_source_metadata_bind_prepare_fn prepare,
    wl_evaluation_control_source_metadata_bind_fn bind, void *root,
    wl_evaluation_control_source_metadata_bind_outcome_t *out)
{
    return wl_evaluation_control_source_metadata_bind_continue_mode(context,
               prepare, bind, NULL, root, out, false, false, NULL, NULL);
}

int
wl_evaluation_control_source_metadata_bind_continue_issued_bound(
    wl_evaluation_control_source_context_t *context,
    wl_evaluation_control_source_metadata_bind_prepare_fn prepare,
    wl_evaluation_control_source_metadata_bind_role_fn prepare_role, void *root,
    wl_evaluation_control_source_metadata_bind_outcome_t *out,
    wl_evaluation_control_source_context_t *parked)
{
    return wl_evaluation_control_source_metadata_bind_continue_mode(context,
               prepare, NULL, prepare_role, root, out, false, true, NULL,
               parked);
}

int
wl_evaluation_control_source_metadata_bind_continue_retained_owned(
    wl_evaluation_control_source_context_t *context,
    wl_evaluation_control_source_metadata_bind_prepare_fn prepare,
    wl_evaluation_control_source_metadata_bind_fn bind, void *root,
    wl_evaluation_control_source_metadata_bind_outcome_t *outcome,
    wl_evaluation_control_source_retained_output_t *out)
{
    return wl_evaluation_control_source_metadata_bind_continue_mode(context,
               prepare, bind, NULL, root, outcome, true, false, out, NULL);
}

/* Bootstrap recipes before any private financier/resource birth. Cursor
 * progress is real caller-owned metadata and never a Native permission. The
 * bank activation/context remains automatic and settled on every return. */
int
wl_evaluation_control_source_bank_bind_metadata_roles(
    wl_evaluation_control_source_bank_t *bank,
    wl_evaluation_control_source_lane_t index,
    const wl_evaluation_control_source_phase_policy_t *policy,
    wl_evaluation_control_source_metadata_bind_fn bind, void *root,
    unsigned *cursor)
{
    if (!bank || bank->identity != bank
        || (unsigned)index >= WL_EVALUATION_CONTROL_SOURCE_LANES
        || !policy || !bind || !root || root == bank || !cursor || *cursor >= 4
        || !policy->bootstrap_work || !policy->current_work
        || !policy->close_work
        || policy->bootstrap_work > WL_EVALUATION_CONTROL_QUANTUM
        || policy->current_work > WL_EVALUATION_CONTROL_QUANTUM
        || policy->close_work > WL_EVALUATION_CONTROL_QUANTUM) return EINVAL;
    int rc = wl_evaluation_control_source_bank_lock(bank);
    if (rc) return rc;
    wl_evaluation_control_source_lane_state_t *lane = &bank->lanes[index];
    if (lane->retained_state != WL_EVALUATION_CONTROL_SOURCE_QUIESCENT
        || bank->closing || lane->context || lane->running
        || lane->callback_active) {
        wl_evaluation_control_source_bank_unlock(bank);
        return EBUSY;
    }
    wl_evaluation_control_source_metadata_entry_t entry = {0};
    rc = wl_evaluation_control_source_metadata_start(bank, (unsigned)index,
            &entry, false);
    if (rc) {
        wl_evaluation_control_source_bank_unlock(bank);
        return rc;
    }
    wl_evaluation_control_source_context_t context = {
        .identity = &context, .bank = bank, .lane = (unsigned)index,
        .thread_cookie = &wl_evaluation_control_source_thread_cookie
    };
    lane->context = &context;
    if (!rc) rc = wl_evaluation_control_source_bank_charge(lane,
                policy->bootstrap_work);
    /* Always select CURRENT once, including resumed cursors2..4. */
    for (unsigned packet = 0; !rc && packet < 4; ++packet) {
        if (packet == 2) rc = wl_evaluation_control_source_bank_charge(lane,
                    policy->current_work);
        if (rc || packet != *cursor) continue;
        lane->callback_active = true;
        wl_evaluation_control_locked_metadata_action = true;
        WL_EVALUATION_CONTROL_NEUTRAL_READ(lane->control);
        rc = bind(root, packet);
        wl_evaluation_control_locked_metadata_action = false;
        lane->callback_active = false;
        if (!rc && *cursor != packet + 1) rc = EINVAL;
        if (rc) break;
#ifdef WL_SESSION_TEST_HOOKS
        wl_evaluation_control_source_metadata_test_cancel(lane, packet + 2);
#endif
        rc = wl_evaluation_control_source_bank_charge(lane, 0);
    }
    if (!rc) rc = wl_evaluation_control_source_bank_charge(lane,
                policy->close_work);
    int finished = wl_evaluation_control_source_bank_finish_phase(lane);
    lane->context = NULL;
    wl_evaluation_control_source_bank_unlock(bank);
    return rc ? rc : finished;
}

/* A real no-coupon financial observation, not the positive policy runner
* with invented zero fees. Every begun path settles under the same mutex;
* no context or action is published, including successful observation. */
int
wl_evaluation_control_source_bank_observe_metadata(
    wl_evaluation_control_source_bank_t *bank,
    wl_evaluation_control_source_lane_t index,
    wl_evaluation_control_source_metadata_entry_t *entry)
{
    if (!bank || bank->identity != bank || !entry
        || (unsigned)index >= WL_EVALUATION_CONTROL_SOURCE_LANES) return EINVAL;
    int rc = wl_evaluation_control_source_bank_lock(bank);
    if (rc) return rc;
    if (bank->closing) {
        wl_evaluation_control_source_bank_unlock(bank); return EBUSY;
    }
    rc = wl_evaluation_control_source_metadata_start(bank, (unsigned)index,
            entry, true);
    wl_evaluation_control_source_bank_unlock(bank);
    return rc;
}

#ifdef WL_SESSION_TEST_HOOKS
void (*wl_evaluation_control_test_source_pair_checkpoint)(void);
#endif

/* Private Source construction uses this additive issuer; the general
 * lexical and pair kernels retain their literal lifecycle. */
wl_evaluation_control_source_phase_result_t
wl_evaluation_control_source_bank_run_lexical_constructor_loan(
    wl_evaluation_control_source_bank_t *bank,
    wl_evaluation_control_source_lane_t index,
    const wl_evaluation_control_source_phase_policy_t *policy,
    wl_evaluation_control_source_action_fn action, void *payload,
    const wl_evaluation_control_extrema_grant_t *loan,
    const wl_evaluation_control_extrema_parent_t *parent)
{
    wl_evaluation_control_source_phase_result_t result = {EINVAL, 0, false};
    if (!bank || bank->identity != bank
        || (unsigned)index >= WL_EVALUATION_CONTROL_SOURCE_LANES
        || !policy || !action || payload == bank
        || !policy->bootstrap_work || !policy->current_work
        || !policy->close_work
        || policy->bootstrap_work > WL_EVALUATION_CONTROL_QUANTUM
        || policy->current_work > WL_EVALUATION_CONTROL_QUANTUM
        || policy->close_work > WL_EVALUATION_CONTROL_QUANTUM)
        return result;
    wl_evaluation_control_constructor_progress(loan, parent);
    int rc = wl_evaluation_control_source_bank_lock(bank);
    if (rc) {
        result.financial_result = rc; return result;
    }
    wl_evaluation_control_source_lane_state_t *lane = &bank->lanes[index];
    if (lane->retained_state != WL_EVALUATION_CONTROL_SOURCE_QUIESCENT
        || bank->closing || lane->context || lane->running
        || lane->callback_active) {
        wl_evaluation_control_source_bank_unlock(bank);
        result.financial_result = EBUSY;
        return result;
    }
    wl_evaluation_control_source_context_t context = {
        .identity = &context, .bank = bank, .lane = (unsigned)index,
        .thread_cookie = &wl_evaluation_control_source_thread_cookie
    };
    if (!loan && !parent && wl_evaluation_control_source_bank_unhosted()) {
        rc = wl_evaluation_control_source_metadata_start(bank,
                (unsigned)index, NULL, false);
        if (!rc) lane->context = &context;
    } else {
        lane->context = &context;
        wl_evaluation_control_source_status_attempt_t status;
        if (loan) {
            status = (wl_evaluation_control_source_status_attempt_t){
                loan->grant, loan->grant->owner, loan->id
            };
        }
        wl_evaluation_control_constructor_progress(loan, parent);
        rc = wl_evaluation_control_source_bank_rearm_phase_status(bank,
                (unsigned)index,
                loan ? &status : NULL);
        wl_evaluation_control_constructor_progress(loan, parent);
        if (!rc) rc = wl_evaluation_control_begin(lane->control, lane);
    }
    if (rc) {
        lane->context = NULL;
        wl_evaluation_control_source_bank_unlock(bank);
        result.financial_result = rc;
        return result;
    }
    wl_evaluation_control_constructor_progress(loan, parent);
    lane->id = wl_evaluation_control_active_attempt_id(lane->control);
    if (!lane->id) abort();
    lane->running = true;
    wl_evaluation_control_constructor_progress(loan, parent);
    rc = wl_evaluation_control_source_bank_charge_loan(lane,
            policy->bootstrap_work, loan);
    wl_evaluation_control_constructor_progress(loan, parent);
    if (!rc) rc = wl_evaluation_control_source_bank_charge_loan(lane,
                policy->current_work, loan);
    if (!rc) {
        wl_evaluation_control_constructor_progress(loan, parent);
        lane->callback_active = true;
        wl_evaluation_control_source_bank_unlock(bank);
        wl_evaluation_control_constructor_progress(loan, parent);
        /* Callback ownership excludes rearm through this synchronous
         * handoff. CURRENT was paid before releasing BANK. */
        if (!loan && !parent) WL_EVALUATION_CONTROL_NEUTRAL_READ(lane->control);
        result.action_result = action(payload);
        wl_evaluation_control_constructor_progress(loan, parent);
        result.action_called = true;
        if (wl_evaluation_control_source_bank_lock(bank)) abort();
        lane->callback_active = false;
        wl_evaluation_control_constructor_progress(loan, parent);
        rc = wl_evaluation_control_source_bank_charge_loan(lane,
                policy->close_work, loan);
    }
    wl_evaluation_control_constructor_progress(loan, parent);
    int finished =
        wl_evaluation_control_source_bank_finish_observed_constructor_phase(
        bank, (unsigned)index, &context, loan, parent);
    result.financial_result = rc ? rc : finished;
    lane->context = NULL;
    wl_evaluation_control_constructor_progress(loan, parent);
    wl_evaluation_control_source_bank_unlock(bank);
    wl_evaluation_control_constructor_progress(loan, parent);
    return result;
}

wl_evaluation_control_source_phase_result_t
wl_evaluation_control_source_bank_run_lexical_constructor(
    wl_evaluation_control_source_bank_t *bank,
    wl_evaluation_control_source_lane_t index,
    const wl_evaluation_control_source_phase_policy_t *policy,
    wl_evaluation_control_source_action_fn action, void *payload)
{
    return wl_evaluation_control_source_bank_run_lexical_constructor_loan(bank,
               index,
               policy, action, payload, NULL, NULL);
}

wl_evaluation_control_source_pair_result_t
wl_evaluation_control_source_bank_run_lexical_pair(
    wl_evaluation_control_source_bank_t *bank,
    wl_evaluation_control_source_lane_t index,
    const wl_evaluation_control_source_pair_policy_t *policy,
    wl_evaluation_control_source_action_fn first, void *first_payload,
    wl_evaluation_control_source_action_fn second, void *second_payload)
{
    wl_evaluation_control_source_pair_result_t result = {EINVAL, 0, 0, false,
                                                         false};
    if (!bank || bank->identity != bank
        || (unsigned)index >= WL_EVALUATION_CONTROL_SOURCE_LANES
        || !policy || !first || !second || first_payload == bank ||
        second_payload == bank
        || !policy->bootstrap_work || !policy->first_work ||
        !policy->second_work || !policy->close_work
        || policy->bootstrap_work > WL_EVALUATION_CONTROL_QUANTUM
        || policy->first_work > WL_EVALUATION_CONTROL_QUANTUM
        || policy->second_work > WL_EVALUATION_CONTROL_QUANTUM
        || policy->close_work > WL_EVALUATION_CONTROL_QUANTUM) return result;
    /* Each validated term is at most Q. Their first three terms fit 3Q
     * without overflow; subtraction tests the fourth before adding it. */
    uint64_t first_three = policy->bootstrap_work + policy->first_work +
        policy->second_work;
    if (policy->close_work >
        WL_EVALUATION_CONTROL_SOURCE_PHASE_CAPACITY - first_three)
        return result;
    int rc = wl_evaluation_control_source_bank_lock(bank);
    if (rc) {
        result.financial_result = rc; return result;
    }
    wl_evaluation_control_source_lane_state_t *lane = &bank->lanes[index];
    if (lane->retained_state != WL_EVALUATION_CONTROL_SOURCE_QUIESCENT
        || bank->closing || lane->context || lane->running ||
        lane->callback_active){
        wl_evaluation_control_source_bank_unlock(bank);
        result.financial_result = EBUSY; return result;
    }
    wl_evaluation_control_source_context_t context = {
        .identity = &context, .bank = bank, .lane = (unsigned)index,
        .thread_cookie = &wl_evaluation_control_source_thread_cookie
    };
    lane->context = &context;
    rc = wl_evaluation_control_source_bank_rearm_phase(bank, (unsigned)index);
    if (!rc) rc = wl_evaluation_control_begin(lane->control, lane);
    if (rc) {
        lane->context = NULL;
        wl_evaluation_control_source_bank_unlock(bank);
        result.financial_result = rc; return result;
    }
    lane->id = wl_evaluation_control_active_attempt_id(lane->control);
    if (!lane->id) abort();
    lane->running = true;
    rc = wl_evaluation_control_source_bank_charge(lane, policy->bootstrap_work);
    if (!rc) rc = wl_evaluation_control_source_bank_charge(lane,
                policy->first_work);
    if (!rc) {
        lane->callback_active = true;
        wl_evaluation_control_source_bank_unlock(bank);
        result.first_result = first(first_payload);
        result.first_called = true;
        if (wl_evaluation_control_source_bank_lock(bank)) abort();
        lane->callback_active = false;
        /* This is an actual check on the same still-active saved BANK
         * generation. Neither FINISH nor report/rearm stands in for it. */
        rc = wl_evaluation_control_source_bank_charge(lane, 0);
#ifdef WL_SESSION_TEST_HOOKS
        if (!rc && wl_evaluation_control_test_source_pair_checkpoint)
            wl_evaluation_control_test_source_pair_checkpoint();
#endif
        if (!rc && !result.first_result) {
            rc = wl_evaluation_control_source_bank_charge(lane,
                    policy->second_work);
            if (!rc) {
                lane->callback_active = true;
                wl_evaluation_control_source_bank_unlock(bank);
                result.second_result = second(second_payload);
                result.second_called = true;
                if (wl_evaluation_control_source_bank_lock(bank)) abort();
                lane->callback_active = false;
            }
        }
        if (!rc) rc = wl_evaluation_control_source_bank_charge(lane,
                    policy->close_work);
    }
    int finished = wl_evaluation_control_source_bank_finish_phase(lane);
    result.financial_result = rc ? rc : finished;
    lane->context = NULL;
    wl_evaluation_control_source_bank_unlock(bank);
    return result;
}

#ifdef WL_SESSION_TEST_HOOKS
unsigned wl_evaluation_control_test_source_final_cancel_at;
unsigned wl_evaluation_control_test_source_final_geometry_fault;

static void
wl_evaluation_control_source_final_test_geometry(
    const wl_evaluation_control_source_bank_t *bank,
    wl_evaluation_control_source_extent_t *payload)
{
    unsigned fault = wl_evaluation_control_test_source_final_geometry_fault;
    if (fault && fault <= WL_EVALUATION_CONTROL_SOURCE_LANES) {
        wl_evaluation_control_test_source_final_geometry_fault = 0;
        payload->base = (const unsigned char *)bank->lanes[fault - 1].control +
            1;
        payload->bytes = 1;
    }
}
#define WL_SOURCE_FINAL_GEOMETRY(type, name, input, bank) \
        type name = *(input); \
        (wl_evaluation_control_source_final_test_geometry)((bank), \
        &name.payload)
static bool
wl_evaluation_control_source_final_test_closed(
    const wl_evaluation_control_source_bank_t *bank,
    const wl_evaluation_control_source_lane_state_t *lane,
    unsigned cancelled)
{
    wl_evaluation_control_t *control = lane->control;
    const wl_evaluation_control_report_t *r = &control->completed;
    return control->source_bank_class == bank && control->owner == lane
           && !control->active &&
           !wl_evaluation_control_active_attempt_id(control)
           && control->identity && control->attempt_id == lane->id
           && control->configured_limit ==
           WL_EVALUATION_CONTROL_SOURCE_PHASE_CAPACITY
           && control->attempt_limit ==
           WL_EVALUATION_CONTROL_SOURCE_PHASE_CAPACITY
           && control->consumed == lane->charged_total &&
           !control->accounting_error
           && control->stop == WL_EVALUATION_CONTROL_CANCELLED
           && atomic_fetch_add_explicit(&control->references, 0,
               memory_order_relaxed) == 2
           && atomic_fetch_add_explicit(&control->cancelled, 0,
               memory_order_relaxed) == cancelled
           && r->attempt_id == lane->id && r->limit == control->attempt_limit
           && r->consumed == lane->charged_total && !r->execution_status &&
           !r->cleanup_status
           && r->stop_reason == WL_EVALUATION_CONTROL_CANCELLED
           && r->result == WL_EVALUATION_CONTROL_CANCELLED;
}

unsigned wl_evaluation_control_test_source_early_report_fault;

int
wl_evaluation_control_test_source_early_report(
    wl_evaluation_control_source_bank_t *bank,
    wl_evaluation_control_source_lane_t index,
    wl_evaluation_control_report_t *out)
{
    if (!bank || bank->identity != bank || !out
        || (unsigned)index >= WL_EVALUATION_CONTROL_SOURCE_LANES) return EINVAL;
    int rc = wl_evaluation_control_source_bank_lock(bank);
    if (rc) return rc;
    unsigned fault = wl_evaluation_control_test_source_early_report_fault;
    wl_evaluation_control_test_source_early_report_fault = 0;
    if (fault == 1 || fault == 2)
        out =
            (wl_evaluation_control_report_t *)((unsigned char *)bank->lanes[
                fault - 1].control + 1);
    uintptr_t begin = (uintptr_t)out;
    if (sizeof(*out) > UINTPTR_MAX - begin) {
        wl_evaluation_control_source_bank_unlock(bank); return EINVAL;
    }
    uintptr_t end = begin + sizeof(*out);
    const void *allocations[3] = {bank, bank->lanes[0].control,
                                  bank->lanes[1].control};
    const size_t sizes[3] = {sizeof(*bank), sizeof(wl_evaluation_control_t),
                             sizeof(wl_evaluation_control_t)};
    for (unsigned i = 0; i < 3; ++i) {
        uintptr_t address = (uintptr_t)allocations[i];
        if (!address || sizes[i] > UINTPTR_MAX - address
            || (begin < address + sizes[i] && address < end)) {
            wl_evaluation_control_source_bank_unlock(bank); return EINVAL;
        }
    }
    wl_evaluation_control_source_lane_state_t *lane = &bank->lanes[index];
    if (!fault && lane->parked_ready && lane->context == lane->parked_ready
        && !bank->closing) {
        /* The pending generation did not modify the last settled report. */
        *out = lane->control->completed;
        wl_evaluation_control_source_bank_unlock(bank);
        return 0;
    }
    if (lane->retained_state != WL_EVALUATION_CONTROL_SOURCE_QUIESCENT
        || bank->closing || lane->context || lane->running ||
        lane->callback_active
        || !lane->control || !lane->id || !lane->report_status) {
        wl_evaluation_control_source_bank_unlock(bank); return EBUSY;
    }
    wl_evaluation_control_t *control = lane->control;
    if (wl_mutex_lock(&control->mutex)) {
        wl_evaluation_control_source_bank_unlock(bank); return EIO;
    }
    bool extra_ref = false;
    if (fault == 3) {
        rc = wl_evaluation_control_retain(control);
        if (rc) {
            if (wl_mutex_unlock(&control->mutex)) abort();
            wl_evaluation_control_source_bank_unlock(bank); return rc;
        }
        extra_ref = true;
    }
    const wl_evaluation_control_report_t *r = &control->completed;
    bool valid = control->source_bank_class == bank && control->owner == lane
        && atomic_fetch_add_explicit(&control->references, 0,
            memory_order_relaxed) == 2
        && !control->active && !wl_evaluation_control_active_attempt_id(control)
        && control->identity && control->attempt_id == lane->id
        && control->configured_limit ==
        WL_EVALUATION_CONTROL_SOURCE_PHASE_CAPACITY
        && control->attempt_limit == WL_EVALUATION_CONTROL_SOURCE_PHASE_CAPACITY
        && control->consumed == lane->charged_total &&
        control->consumed <= control->attempt_limit
        && !control->accounting_error
        && (control->stop == WL_EVALUATION_CONTROL_NONE
        || control->stop == WL_EVALUATION_CONTROL_CANCELLED
        || control->stop == WL_EVALUATION_CONTROL_WORK_LIMIT)
        && r->attempt_id == lane->id && r->limit == control->attempt_limit
        && r->consumed == control->consumed && !r->execution_status &&
        !r->cleanup_status
        && r->stop_reason == control->stop && r->result == (int)control->stop;
    if (valid) *out = *r;
    if (wl_mutex_unlock(&control->mutex)) abort();
    if (extra_ref) wl_evaluation_control_release(control);
    wl_evaluation_control_source_bank_unlock(bank);
    return valid ? 0 : EINVAL;
}

int
wl_evaluation_control_test_source_final_reset_cancel(
    wl_evaluation_control_source_bank_t *bank,
    wl_evaluation_control_source_lane_t index)
{
    if (!bank || bank->identity != bank
        || (unsigned)index >= WL_EVALUATION_CONTROL_SOURCE_LANES) return EINVAL;
    int rc = wl_evaluation_control_source_bank_lock(bank);
    if (rc) return rc;
    wl_evaluation_control_source_lane_state_t *lane = &bank->lanes[index];
    if (lane->retained_state != WL_EVALUATION_CONTROL_SOURCE_QUIESCENT
        || bank->closing || lane->context || lane->running ||
        lane->callback_active
        || !lane->control || !lane->id || !lane->report_status) {
        wl_evaluation_control_source_bank_unlock(bank); return EBUSY;
    }
    wl_evaluation_control_t *control = lane->control;
    if (wl_mutex_lock(&control->mutex)) {
        wl_evaluation_control_source_bank_unlock(bank); return EIO;
    }
    bool valid = wl_evaluation_control_source_final_test_closed(bank, lane, 1);
    uint64_t identity = control->identity;
    wl_evaluation_control_report_t frozen = control->completed;
    if (wl_mutex_unlock(&control->mutex)) abort();
    /* reset acquires the control mutex itself. BANK remains locked, so no
     * other phase can start between actual validation, reset and readback. */
    rc = valid ? wl_evaluation_control_reset(control) : EINVAL;
    if (!rc) {
        if (wl_mutex_lock(&control->mutex)) abort();
        const wl_evaluation_control_report_t *r = &control->completed;
        if (!wl_evaluation_control_source_final_test_closed(bank, lane, 0)
            || control->identity != identity ||
            r->attempt_id != frozen.attempt_id
            || r->limit != frozen.limit || r->consumed != frozen.consumed
            || r->stop_reason != frozen.stop_reason ||
            r->result != frozen.result
            || r->execution_status != frozen.execution_status
            || r->cleanup_status != frozen.cleanup_status) abort();
        if (wl_mutex_unlock(&control->mutex)) abort();
    }
    wl_evaluation_control_source_bank_unlock(bank);
    return rc;
}

static void
wl_evaluation_control_source_final_test_event(
    wl_evaluation_control_source_lane_state_t *lane,
    unsigned event)
{
    if (wl_evaluation_control_test_source_final_cancel_at == event) {
        wl_evaluation_control_test_source_final_cancel_at = 0;
        wl_evaluation_control_request_cancel(lane->control);
    }
}
#define WL_SOURCE_FINAL_TEST_EVENT(lane, event) \
        wl_evaluation_control_source_final_test_event(lane, event)
#else
#define WL_SOURCE_FINAL_TEST_EVENT(lane, event) ((void)0)
#define WL_SOURCE_FINAL_GEOMETRY(type, name, input, \
            bank) const type name = *(input)
#endif

/* FINAL geometry is fixed financial metadata, not Native authority.  Each
 * group is followed by the real saved BANK checkpoint before the next group.
 * Inputs are accessible immutable typed objects throughout this call. */
static bool
wl_evaluation_control_source_extent_valid(
    wl_evaluation_control_source_extent_t e)
{
    return e.base && e.bytes && e.bytes <= UINTPTR_MAX - (uintptr_t)e.base;
}

static bool
wl_evaluation_control_source_extent_overlap(
    wl_evaluation_control_source_extent_t a,
    wl_evaluation_control_source_extent_t b)
{
    uintptr_t x = (uintptr_t)a.base, y = (uintptr_t)b.base;
    return x < y + b.bytes && y < x + a.bytes;
}

static int
wl_evaluation_control_source_final_cut(
    wl_evaluation_control_source_lane_state_t *lane,
    int *financial)
{
    int rc = wl_evaluation_control_source_bank_charge(lane, 0);
    if (rc) *financial = rc;
    return rc;
}

static int
wl_evaluation_control_source_final_geometry(
    wl_evaluation_control_source_bank_t *bank,
    wl_evaluation_control_source_lane_state_t *lane,
    const wl_evaluation_control_source_extent_t *objects, unsigned count,
    wl_evaluation_control_source_extent_t geometry,
    wl_evaluation_control_source_extent_t policy,
    wl_evaluation_control_t *normal_source,
    const wl_evaluation_control_lexical_finance_expectation_t *expectation,
    int *financial)
{
    if (!wl_evaluation_control_source_extent_valid(geometry)
        || !wl_evaluation_control_source_extent_valid(policy)) return EINVAL;
    for (unsigned i = 0; i < count; ++i) {
        if (!wl_evaluation_control_source_extent_valid(
                objects[i])) return EINVAL;
        int rc = wl_evaluation_control_source_final_cut(lane, financial);
        if (rc) return rc;
    }
    /* Snapshot storage and immutable input policy must not alias writable
     * objects. Their complete values are copied before any callback too. */
    for (unsigned i = 0; i < count; ++i) {
        if (wl_evaluation_control_source_extent_overlap(objects[i], geometry)
            || wl_evaluation_control_source_extent_overlap(objects[i],
            policy)) return EINVAL;
        for (unsigned j = 0; j < i; ++j)
            if (wl_evaluation_control_source_extent_overlap(objects[i],
                objects[j])) return EINVAL;
        int rc = wl_evaluation_control_source_final_cut(lane, financial);
        if (rc) return rc;
    }
    wl_evaluation_control_source_extent_t private_objects[4] = {
        {bank, sizeof(*bank)},
        {bank->lanes[0].control, sizeof(wl_evaluation_control_t)},
        {bank->lanes[1].control, sizeof(wl_evaluation_control_t)},
        {normal_source, normal_source ? sizeof(*normal_source) : 0}
    };
    unsigned private_count = normal_source ? 4u : 3u;
    for (unsigned i = 0; i < private_count; ++i) {
        if (!wl_evaluation_control_source_extent_valid(
                private_objects[i])) return EINVAL;
        if (wl_evaluation_control_source_extent_overlap(private_objects[i],
            geometry)
            || wl_evaluation_control_source_extent_overlap(private_objects[i],
            policy)) return EINVAL;
        for (unsigned j = 0; j < count; ++j)
            if (wl_evaluation_control_source_extent_overlap(private_objects[i],
                objects[j])) return EINVAL;
        int rc = wl_evaluation_control_source_final_cut(lane, financial);
        if (rc) return rc;
    }
    if (normal_source) {
        int rc =
            wl_evaluation_control_lexical_finance_prove_checked(normal_source,
                expectation);
        if (rc) return rc;
        return wl_evaluation_control_source_final_cut(lane, financial);
    }
    return 0;
}

wl_evaluation_control_source_final_pair_result_t
wl_evaluation_control_source_bank_run_lexical_pair_final(
    wl_evaluation_control_source_bank_t *bank,
    wl_evaluation_control_source_lane_t index,
    const wl_evaluation_control_source_pair_policy_t *policy,
    const wl_evaluation_control_source_final_pair_geometry_t *geometry,
    wl_evaluation_control_source_action_fn first,
    wl_evaluation_control_source_action_fn second)
{
    wl_evaluation_control_source_final_pair_result_t result =
    {.financial_result = EINVAL};
    if (!bank || bank->identity != bank
        || (unsigned)index >= WL_EVALUATION_CONTROL_SOURCE_LANES
        || !policy || !geometry || !first || !second
        || !policy->bootstrap_work || !policy->first_work
        || !policy->second_work || !policy->close_work
        || policy->bootstrap_work > WL_EVALUATION_CONTROL_QUANTUM
        || policy->first_work > WL_EVALUATION_CONTROL_QUANTUM
        || policy->second_work > WL_EVALUATION_CONTROL_QUANTUM
        || policy->close_work > WL_EVALUATION_CONTROL_QUANTUM) return result;
    uint64_t first_three = policy->bootstrap_work + policy->first_work +
        policy->second_work;
    if (policy->close_work >
        WL_EVALUATION_CONTROL_SOURCE_PHASE_CAPACITY - first_three)
        return result;
    int rc = wl_evaluation_control_source_bank_lock(bank);
    if (rc) {
        result.financial_result = rc; return result;
    }
    wl_evaluation_control_source_lane_state_t *lane = &bank->lanes[index];
    if (lane->retained_state != WL_EVALUATION_CONTROL_SOURCE_QUIESCENT
        || bank->closing || lane->context || lane->running ||
        lane->callback_active){
        wl_evaluation_control_source_bank_unlock(bank);
        result.financial_result = EBUSY; return result;
    }
    wl_evaluation_control_source_context_t context = {
        .identity = &context, .bank = bank, .lane = (unsigned)index,
        .thread_cookie = &wl_evaluation_control_source_thread_cookie
    };
    lane->context = &context;
    rc = wl_evaluation_control_source_bank_rearm_phase(bank, (unsigned)index);
    if (!rc) rc = wl_evaluation_control_begin(lane->control, lane);
    if (rc) {
        lane->context = NULL;
        wl_evaluation_control_source_bank_unlock(bank);
        result.financial_result = rc; return result;
    }
    result.phase_started = true;
    lane->id = wl_evaluation_control_active_attempt_id(lane->control);
    if (!lane->id) abort();
    lane->running = true;
    WL_SOURCE_FINAL_TEST_EVENT(lane,
        WL_EVALUATION_CONTROL_TEST_SOURCE_FINAL_AFTER_BEGIN);
    rc = wl_evaluation_control_source_bank_charge(lane, policy->bootstrap_work);
    if (!rc) rc = wl_evaluation_control_source_bank_charge(lane,
                policy->first_work);
    if (!rc) {
        WL_SOURCE_FINAL_GEOMETRY(
            wl_evaluation_control_source_final_pair_geometry_t, g, geometry,
            bank);
        const wl_evaluation_control_source_pair_policy_t paid = *policy;
        const wl_evaluation_control_source_extent_t objects[5] = {
            g.session, g.record, g.scope, g.payload, g.journal
        };
        int check = !g.source_control
            || g.source_expectation.owner != g.record.base
            || g.source_expectation.owner_bytes != g.record.bytes
            || g.source_expectation.scope != g.scope.base
            || g.source_expectation.scope_bytes != g.scope.bytes ? EINVAL : 0;
        if (!check) check = wl_evaluation_control_source_final_geometry(bank,
                    lane,
                    objects, 5,
                    (wl_evaluation_control_source_extent_t){geometry,
                                                            sizeof(*geometry)},
                    (wl_evaluation_control_source_extent_t){policy,
                                                            sizeof(*policy)},
                    g.source_control, &g.source_expectation, &rc);
        if (check) result.first_result = check;
        else {
            lane->callback_active = true;
            wl_evaluation_control_source_bank_unlock(bank);
            result.first_result = first((void *)g.scope.base);
            result.first_called = true;
            if (wl_evaluation_control_source_bank_lock(bank)) abort();
            lane->callback_active = false;
            WL_SOURCE_FINAL_TEST_EVENT(lane,
                WL_EVALUATION_CONTROL_TEST_SOURCE_FINAL_AFTER_FIRST);
            /* A may have freed the normal Source. Never follow that saved
             * control again. Only BANK owns this real bridge checkpoint. */
            rc = wl_evaluation_control_source_bank_charge(lane, 0);
#ifdef WL_SESSION_TEST_HOOKS
            if (!rc && wl_evaluation_control_test_source_pair_checkpoint)
                wl_evaluation_control_test_source_pair_checkpoint();
#endif
            if (!rc && !result.first_result) {
                rc = wl_evaluation_control_source_bank_charge(lane,
                        paid.second_work);
                if (!rc) {
                    lane->callback_active = true;
                    wl_evaluation_control_source_bank_unlock(bank);
                    result.second_result = second((void *)g.payload.base);
                    result.second_called = true;
                    if (wl_evaluation_control_source_bank_lock(bank)) abort();
                    lane->callback_active = false;
                    WL_SOURCE_FINAL_TEST_EVENT(lane,
                        WL_EVALUATION_CONTROL_TEST_SOURCE_FINAL_AFTER_SECOND);
                }
            }
            if (!rc) rc = wl_evaluation_control_source_bank_charge(lane,
                        paid.close_work);
        }
    }
    int finished =
        wl_evaluation_control_source_bank_finish_constructor_phase(bank,
            (unsigned)index, &context);
    result.financial_result = rc ? rc : finished;
    lane->context = NULL;
    result.phase_finished = true;
    wl_evaluation_control_source_bank_unlock(bank);
    return result;
}

wl_evaluation_control_source_final_result_t
wl_evaluation_control_source_bank_run_lexical_final(
    wl_evaluation_control_source_bank_t *bank,
    wl_evaluation_control_source_lane_t index,
    const wl_evaluation_control_source_phase_policy_t *policy,
    const wl_evaluation_control_source_final_geometry_t *geometry,
    wl_evaluation_control_source_action_fn action)
{
    wl_evaluation_control_source_final_result_t result =
    {.financial_result = EINVAL};
    if (!bank || bank->identity != bank
        || (unsigned)index >= WL_EVALUATION_CONTROL_SOURCE_LANES
        || !policy || !geometry || !action
        || !policy->bootstrap_work || !policy->current_work ||
        !policy->close_work
        || policy->bootstrap_work > WL_EVALUATION_CONTROL_QUANTUM
        || policy->current_work > WL_EVALUATION_CONTROL_QUANTUM
        || policy->close_work > WL_EVALUATION_CONTROL_QUANTUM) return result;
    int rc = wl_evaluation_control_source_bank_lock(bank);
    if (rc) {
        result.financial_result = rc; return result;
    }
    wl_evaluation_control_source_lane_state_t *lane = &bank->lanes[index];
    if (lane->retained_state != WL_EVALUATION_CONTROL_SOURCE_QUIESCENT
        || bank->closing || lane->context || lane->running ||
        lane->callback_active){
        wl_evaluation_control_source_bank_unlock(bank);
        result.financial_result = EBUSY; return result;
    }
    wl_evaluation_control_source_context_t context = {
        .identity = &context, .bank = bank, .lane = (unsigned)index,
        .thread_cookie = &wl_evaluation_control_source_thread_cookie
    };
    lane->context = &context;
    rc = wl_evaluation_control_source_bank_rearm_phase(bank, (unsigned)index);
    if (!rc) rc = wl_evaluation_control_begin(lane->control, lane);
    if (rc) {
        lane->context = NULL;
        wl_evaluation_control_source_bank_unlock(bank);
        result.financial_result = rc; return result;
    }
    result.phase_started = true;
    lane->id = wl_evaluation_control_active_attempt_id(lane->control);
    if (!lane->id) abort();
    lane->running = true;
    WL_SOURCE_FINAL_TEST_EVENT(lane,
        WL_EVALUATION_CONTROL_TEST_SOURCE_FINAL_AFTER_BEGIN);
    rc = wl_evaluation_control_source_bank_charge(lane, policy->bootstrap_work);
    if (!rc) rc = wl_evaluation_control_source_bank_charge(lane,
                policy->current_work);
    if (!rc) {
        WL_SOURCE_FINAL_GEOMETRY(wl_evaluation_control_source_final_geometry_t,
            g, geometry, bank);
        const wl_evaluation_control_source_phase_policy_t paid = *policy;
        const wl_evaluation_control_source_extent_t objects[3] = {g.session,
                                                                  g.payload,
                                                                  g.journal};
        int check = wl_evaluation_control_source_final_geometry(bank, lane,
                objects, 3,
                (wl_evaluation_control_source_extent_t){geometry,
                                                        sizeof(*geometry)},
                (wl_evaluation_control_source_extent_t){policy,
                                                        sizeof(*policy)}, NULL,
                NULL, &rc);
        if (check) result.action_result = check;
        else {
            lane->callback_active = true;
            wl_evaluation_control_source_bank_unlock(bank);
            result.action_result = action((void *)g.payload.base);
            result.action_called = true;
            if (wl_evaluation_control_source_bank_lock(bank)) abort();
            lane->callback_active = false;
            WL_SOURCE_FINAL_TEST_EVENT(lane,
                WL_EVALUATION_CONTROL_TEST_SOURCE_FINAL_AFTER_ACTION);
            rc = wl_evaluation_control_source_bank_charge(lane,
                    paid.close_work);
        }
    }
    int finished =
        wl_evaluation_control_source_bank_finish_constructor_phase(bank,
            (unsigned)index, &context);
    result.financial_result = rc ? rc : finished;
    lane->context = NULL;
    result.phase_finished = true;
    wl_evaluation_control_source_bank_unlock(bank);
    return result;
}

/* Additive sealed issuer. Rearm has proved this actual private lane while
 * the BANK mutex remains held. The new check observes its own real BEGIN. */
typedef struct {
    int protocol, checkpoint;
    bool started;
} wl_evaluation_control_source_early_begin_t;

#ifdef WL_SESSION_TEST_HOOKS
bool wl_evaluation_control_test_source_early_cancel_once;
#endif

static wl_evaluation_control_source_early_begin_t
wl_evaluation_control_source_bank_begin_checkpoint(
    wl_evaluation_control_source_lane_state_t *lane,
    const wl_evaluation_control_source_status_attempt_t *funding)
{
    wl_evaluation_control_source_early_begin_t result = {0};
    if (lane->retained_state != WL_EVALUATION_CONTROL_SOURCE_QUIESCENT) {
        result.protocol = EBUSY; return result;
    }
    wl_evaluation_control_t *control = lane->control;
    wl_mutex_lock(&control->mutex);
    int rc = control->owner != lane ? EINVAL : control->active ? EBUSY : 0;
    if (!rc && control->attempt_id == UINT64_MAX) rc = EOVERFLOW;
    if (!rc) {
        control->active = true;
        ++control->attempt_id;
        control->attempt_limit = control->configured_limit;
        control->consumed = 0;
        WL_RECEIPT_ISSUE(control);
        control->stop = WL_EVALUATION_CONTROL_NONE;
        control->accounting_error = 0;
        (void)atomic_exchange_explicit(&control->active_attempt_id,
            control->attempt_id, memory_order_release);
#ifdef WL_SESSION_TEST_HOOKS
        if (wl_evaluation_control_test_source_early_cancel_once) {
            wl_evaluation_control_test_source_early_cancel_once = false;
            wl_evaluation_control_request_cancel(control);
        }
#endif
        if (funding) (void)wl_evaluation_control_extrema_grant_cut(
                funding->control, funding->id);
        result.checkpoint = wl_evaluation_control_charge_locked(control, 0);
        lane->id = control->attempt_id;
        lane->running = true;
        result.started = true;
    }
    result.protocol = rc;
    wl_mutex_unlock(&control->mutex);
    return result;
}

wl_evaluation_control_source_early_result_t
wl_evaluation_control_source_bank_run_lexical_early(
    wl_evaluation_control_source_bank_t *bank,
    wl_evaluation_control_source_lane_t index,
    const wl_evaluation_control_source_phase_policy_t *policy,
    wl_evaluation_control_source_action_fn action, void *payload)
{
    wl_evaluation_control_source_early_result_t result = {
        .protocol = EINVAL, .financial_result = EINVAL
    };
    if (!bank || bank->identity != bank
        || (unsigned)index >= WL_EVALUATION_CONTROL_SOURCE_LANES
        || !policy || !action || payload == bank
        || !policy->bootstrap_work || !policy->current_work
        || !policy->close_work
        || policy->bootstrap_work > WL_EVALUATION_CONTROL_QUANTUM
        || policy->current_work > WL_EVALUATION_CONTROL_QUANTUM
        || policy->close_work > WL_EVALUATION_CONTROL_QUANTUM)
        return result;
    result.protocol = 0;
    int rc = wl_evaluation_control_source_bank_lock(bank);
    if (rc) {
        result.protocol = rc; result.financial_result = rc; return result;
    }
    wl_evaluation_control_source_lane_state_t *lane = &bank->lanes[index];
    if (lane->retained_state != WL_EVALUATION_CONTROL_SOURCE_QUIESCENT
        || bank->closing || lane->context || lane->running
        || lane->callback_active) {
        wl_evaluation_control_source_bank_unlock(bank);
        result.protocol = EBUSY; result.financial_result = EBUSY;
        return result;
    }
    wl_evaluation_control_source_context_t context = {
        .identity = &context, .bank = bank, .lane = (unsigned)index,
        .thread_cookie = &wl_evaluation_control_source_thread_cookie
    };
    lane->context = &context;
    rc = WL_SOURCE_EARLY_REARM(bank, (unsigned)index);
    if (rc) {
        lane->context = NULL;
        wl_evaluation_control_source_bank_unlock(bank);
        result.protocol = rc; result.financial_result = rc;
        return result;
    }
    wl_evaluation_control_source_early_begin_t begun =
        wl_evaluation_control_source_bank_begin_checkpoint(lane, NULL);
    result.begin_protocol = begun.protocol;
    result.checkpoint_result = begun.checkpoint;
    if (!begun.started) {
        lane->context = NULL;
        wl_evaluation_control_source_bank_unlock(bank);
        result.protocol = begun.protocol;
        result.financial_result = begun.protocol;
        return result;
    }
    result.phase_started = true;
    rc = begun.checkpoint;
    if (!rc) rc = wl_evaluation_control_source_bank_charge(lane,
                policy->bootstrap_work);
    if (!rc) rc = wl_evaluation_control_source_bank_charge(lane,
                policy->current_work);
    if (!rc) {
        lane->callback_active = true;
        wl_evaluation_control_source_bank_unlock(bank);
        result.first_result = action(payload);
        result.first_called = true;
        if (wl_evaluation_control_source_bank_lock(bank)) abort();
        lane->callback_active = false;
        WL_SOURCE_FINAL_TEST_EVENT(lane,
            WL_EVALUATION_CONTROL_TEST_SOURCE_FINAL_AFTER_ACTION);
        rc = wl_evaluation_control_source_bank_charge(lane, policy->close_work);
    }
    int finished = wl_evaluation_control_source_bank_finish_phase(lane);
    result.financial_result = rc ? rc : finished;
    lane->context = NULL;
    result.phase_finished = true;
    wl_evaluation_control_source_bank_unlock(bank);
    return result;
}

static int
wl_evaluation_control_source_status_observe(
    const wl_evaluation_control_source_status_attempt_t *original)
{
    /* Session retains this caller-owned Original for the whole call. While
     * BANK is held, Original is the only additional lock. Its predicates,
     * charge and unlock cannot invoke BANK or a callback. */
    wl_evaluation_control_t *control = original->control;
    bool matched = wl_evaluation_control_extrema_grant_cut(control,
            original->id);
    if (wl_mutex_lock(&control->mutex)) abort();
    int rc = EINVAL;
    if (control->owner == original->owner && control->active
        && control->attempt_id == original->id)
        rc = matched ? wl_evaluation_control_observe_locked(control) :
            wl_evaluation_control_charge_locked(control, 0);
    if (wl_mutex_unlock(&control->mutex)) abort();
    (void)wl_evaluation_control_extrema_grant_cut(control, original->id);
    return rc;
}

static wl_evaluation_control_source_early_result_t
wl_evaluation_control_source_bank_run_observed_constructor(
    wl_evaluation_control_source_bank_t *bank,
    wl_evaluation_control_source_lane_t index,
    const wl_evaluation_control_source_phase_policy_t *policy,
    wl_evaluation_control_source_action_fn action, void *payload,
    const wl_evaluation_control_source_status_attempt_t *original,
    bool financial)
{
    if (financial && original && wl_evaluation_control_extrema_grant)
        (void)wl_evaluation_control_extrema_grant_cut(original->control,
            original->id);
    if (!bank || bank->identity != bank
        || (unsigned)index >= WL_EVALUATION_CONTROL_SOURCE_LANES
        || !policy || !action || payload == bank
        || !policy->bootstrap_work || !policy->current_work
        || !policy->close_work
        || policy->bootstrap_work > WL_EVALUATION_CONTROL_QUANTUM
        || policy->current_work > WL_EVALUATION_CONTROL_QUANTUM
        || policy->close_work > WL_EVALUATION_CONTROL_QUANTUM)
        return (wl_evaluation_control_source_early_result_t){
                   .protocol = EINVAL, .financial_result = EINVAL
        };
    if (original) {
        if (wl_evaluation_control_locked_metadata_action)
            return (wl_evaluation_control_source_early_result_t){
                       .protocol = EBUSY, .financial_result = EBUSY
            };
        if (!original->control || !original->owner || !original->id
            || original->control->source_bank_class)
            return (wl_evaluation_control_source_early_result_t){
                       .protocol = EINVAL, .financial_result = EINVAL
            };
        int sampled = wl_evaluation_control_source_status_observe(original);
        if (financial && sampled)
            return (wl_evaluation_control_source_early_result_t){
                       .protocol = sampled, .financial_result = sampled
            };
    }
    if (financial) (void)wl_evaluation_control_extrema_grant_cut(
            original->control, original->id);
    wl_evaluation_control_source_early_result_t result = {0};
    int rc = wl_evaluation_control_source_bank_lock(bank);
    if (rc) {
        result.protocol = rc; result.financial_result = rc; return result;
    }
    wl_evaluation_control_source_lane_state_t *lane = &bank->lanes[index];
    if (lane->retained_state != WL_EVALUATION_CONTROL_SOURCE_QUIESCENT
        || bank->closing || lane->context || lane->running
        || lane->callback_active) {
        wl_evaluation_control_source_bank_unlock(bank);
        result.protocol = EBUSY; result.financial_result = EBUSY;
        return result;
    }
    if (financial) (void)wl_evaluation_control_extrema_grant_cut(
            original->control, original->id);
    wl_evaluation_control_source_context_t context = {
        .identity = &context, .bank = bank, .lane = (unsigned)index,
        .thread_cookie = &wl_evaluation_control_source_thread_cookie
    };
    lane->context = &context;
    if (original) {
        int sampled = wl_evaluation_control_source_status_observe(original);
        if (financial) rc = sampled;
    }
    if (!rc) rc =
            original ? wl_evaluation_control_source_bank_rearm_phase_status(
            bank, (unsigned)index, original)
        : WL_SOURCE_EARLY_REARM(bank, (unsigned)index);
    if (rc) {
        lane->context = NULL;
        wl_evaluation_control_source_bank_unlock(bank);
        result.protocol = rc; result.financial_result = rc;
        return result;
    }
    if (original) {
        int sampled = wl_evaluation_control_source_status_observe(original);
        if (financial && sampled) {
            lane->context = NULL;
            wl_evaluation_control_source_bank_unlock(bank);
            result.protocol = result.financial_result = sampled;
            return result;
        }
    }
    if (financial) (void)wl_evaluation_control_extrema_grant_cut(
            original->control, original->id);
    wl_evaluation_control_source_early_begin_t begun =
        wl_evaluation_control_source_bank_begin_checkpoint(lane,
            financial ? original : NULL);
    result.begin_protocol = begun.protocol;
    result.checkpoint_result = begun.checkpoint;
    if (!begun.started) {
        lane->context = NULL;
        wl_evaluation_control_source_bank_unlock(bank);
        result.protocol = begun.protocol;
        result.financial_result = begun.protocol;
        return result;
    }
    if (financial) (void)wl_evaluation_control_extrema_grant_cut(
            original->control, original->id);
    const wl_evaluation_control_extrema_grant_t *loan =
        wl_evaluation_control_extrema_grant;
    if (!financial || !loan || loan->grant != original->control ||
        loan->id != original->id)
        loan = NULL;
    result.phase_started = true;
    rc = begun.checkpoint;
    if (!rc) rc = wl_evaluation_control_source_bank_charge_loan(lane,
                policy->bootstrap_work, loan);
    if (financial) (void)wl_evaluation_control_extrema_grant_cut(
            original->control, original->id);
    if (!rc) rc = wl_evaluation_control_source_bank_charge_loan(lane,
                policy->current_work, loan);
    if (financial) (void)wl_evaluation_control_extrema_grant_cut(
            original->control, original->id);
    if (!rc) {
        lane->callback_active = true;
        wl_evaluation_control_source_bank_unlock(bank);
        if (financial) (void)wl_evaluation_control_extrema_grant_cut(
                original->control, original->id);
        result.first_result = action(payload);
        if (financial) (void)wl_evaluation_control_extrema_grant_cut(
                original->control, original->id);
        result.first_called = true;
        if (wl_evaluation_control_source_bank_lock(bank)) abort();
        lane->callback_active = false;
        WL_SOURCE_FINAL_TEST_EVENT(lane,
            WL_EVALUATION_CONTROL_TEST_SOURCE_FINAL_AFTER_ACTION);
        if (financial) (void)wl_evaluation_control_extrema_grant_cut(
                original->control, original->id);
        rc = wl_evaluation_control_source_bank_charge_loan(lane,
                policy->close_work, loan);
    }
    if (financial) (void)wl_evaluation_control_extrema_grant_cut(
            original->control, original->id);
    int finished =
        wl_evaluation_control_source_bank_finish_observed_constructor_phase(
        bank, (unsigned)index, &context, loan, NULL);
    result.financial_result = rc ? rc : finished;
    lane->context = NULL;
    result.phase_finished = true;
    wl_evaluation_control_constructor_progress(loan, NULL);
    wl_evaluation_control_source_bank_unlock(bank);
    if (financial) {
        (void)wl_evaluation_control_extrema_grant_cut(original->control,
            original->id);
        int sampled = wl_evaluation_control_source_status_observe(original);
        if (!result.financial_result) result.financial_result = sampled;
    }
    return result;
}

wl_evaluation_control_source_early_result_t
wl_evaluation_control_source_bank_run_status_constructor(
    wl_evaluation_control_source_bank_t *bank,
    wl_evaluation_control_source_lane_t lane,
    const wl_evaluation_control_source_phase_policy_t *policy,
    wl_evaluation_control_source_action_fn action, void *payload,
    const wl_evaluation_control_source_status_attempt_t *original)
{
    return wl_evaluation_control_source_bank_run_observed_constructor(bank,
               lane,
               policy, action, payload, original, false);
}

wl_evaluation_control_source_early_result_t
wl_evaluation_control_source_bank_run_financed_constructor(
    wl_evaluation_control_source_bank_t *bank,
    wl_evaluation_control_source_lane_t lane,
    const wl_evaluation_control_source_phase_policy_t *policy,
    wl_evaluation_control_source_action_fn action, void *payload,
    const wl_evaluation_control_source_status_attempt_t *source)
{
    if (!source)
        return (wl_evaluation_control_source_early_result_t){
                   .protocol = EINVAL, .financial_result = EINVAL
        };
    return wl_evaluation_control_source_bank_run_observed_constructor(bank,
               lane,
               policy, action, payload, source, true);
}

wl_evaluation_control_source_early_result_t
wl_evaluation_control_source_bank_run_lexical_constructor_early(
    wl_evaluation_control_source_bank_t *bank,
    wl_evaluation_control_source_lane_t index,
    const wl_evaluation_control_source_phase_policy_t *policy,
    wl_evaluation_control_source_action_fn action, void *payload)
{
    return wl_evaluation_control_source_bank_run_status_constructor(
        bank, index, policy, action, payload, NULL);
}

wl_evaluation_control_source_early_result_t
wl_evaluation_control_source_bank_run_lexical_pair_early(
    wl_evaluation_control_source_bank_t *bank,
    wl_evaluation_control_source_lane_t index,
    const wl_evaluation_control_source_pair_policy_t *policy,
    wl_evaluation_control_source_action_fn first, void *first_payload,
    wl_evaluation_control_source_action_fn second, void *second_payload)
{
    wl_evaluation_control_source_early_result_t result = {
        .protocol = EINVAL, .financial_result = EINVAL
    };
    if (!bank || bank->identity != bank
        || (unsigned)index >= WL_EVALUATION_CONTROL_SOURCE_LANES
        || !policy || !first || !second || first_payload == bank ||
        second_payload == bank
        || !policy->bootstrap_work || !policy->first_work ||
        !policy->second_work || !policy->close_work
        || policy->bootstrap_work > WL_EVALUATION_CONTROL_QUANTUM
        || policy->first_work > WL_EVALUATION_CONTROL_QUANTUM
        || policy->second_work > WL_EVALUATION_CONTROL_QUANTUM
        || policy->close_work > WL_EVALUATION_CONTROL_QUANTUM) return result;
    /* Each validated term is at most Q. Their first three terms fit 3Q
     * without overflow; subtraction tests the fourth before adding it. */
    uint64_t first_three = policy->bootstrap_work + policy->first_work +
        policy->second_work;
    if (policy->close_work >
        WL_EVALUATION_CONTROL_SOURCE_PHASE_CAPACITY - first_three)
        return result;
    result.protocol = 0;
    int rc = wl_evaluation_control_source_bank_lock(bank);
    if (rc) {
        result.protocol = rc; result.financial_result = rc; return result;
    }
    wl_evaluation_control_source_lane_state_t *lane = &bank->lanes[index];
    if (lane->retained_state != WL_EVALUATION_CONTROL_SOURCE_QUIESCENT
        || bank->closing || lane->context || lane->running ||
        lane->callback_active){
        wl_evaluation_control_source_bank_unlock(bank);
        result.protocol = EBUSY; result.financial_result = EBUSY; return result;
    }
    wl_evaluation_control_source_context_t context = {
        .identity = &context, .bank = bank, .lane = (unsigned)index,
        .thread_cookie = &wl_evaluation_control_source_thread_cookie
    };
    lane->context = &context;
    rc = WL_SOURCE_EARLY_REARM(bank, (unsigned)index);
    if (rc) {
        lane->context = NULL;
        wl_evaluation_control_source_bank_unlock(bank);
        result.protocol = rc; result.financial_result = rc;
        return result;
    }
    wl_evaluation_control_source_early_begin_t begun =
        wl_evaluation_control_source_bank_begin_checkpoint(lane, NULL);
    result.begin_protocol = begun.protocol;
    result.checkpoint_result = begun.checkpoint;
    if (!begun.started) {
        lane->context = NULL;
        wl_evaluation_control_source_bank_unlock(bank);
        result.protocol = begun.protocol;
        result.financial_result = begun.protocol;
        return result;
    }
    result.phase_started = true;
    rc = begun.checkpoint;
    if (!rc) rc = wl_evaluation_control_source_bank_charge(lane,
                policy->bootstrap_work);
    if (!rc) rc = wl_evaluation_control_source_bank_charge(lane,
                policy->first_work);
    if (!rc) {
        lane->callback_active = true;
        wl_evaluation_control_source_bank_unlock(bank);
        result.first_result = first(first_payload);
        result.first_called = true;
        if (wl_evaluation_control_source_bank_lock(bank)) abort();
        lane->callback_active = false;
        WL_SOURCE_FINAL_TEST_EVENT(lane,
            WL_EVALUATION_CONTROL_TEST_SOURCE_FINAL_AFTER_FIRST);
        /* This is an actual check on the same still-active saved BANK
         * generation. Neither FINISH nor report/rearm stands in for it. */
        rc = wl_evaluation_control_source_bank_charge(lane, 0);
#ifdef WL_SESSION_TEST_HOOKS
        if (!rc && wl_evaluation_control_test_source_pair_checkpoint)
            wl_evaluation_control_test_source_pair_checkpoint();
#endif
        if (!rc && !result.first_result) {
            rc = wl_evaluation_control_source_bank_charge(lane,
                    policy->second_work);
            if (!rc) {
                lane->callback_active = true;
                wl_evaluation_control_source_bank_unlock(bank);
                result.second_result = second(second_payload);
                result.second_called = true;
                if (wl_evaluation_control_source_bank_lock(bank)) abort();
                lane->callback_active = false;
            }
        }
        if (!rc) rc = wl_evaluation_control_source_bank_charge(lane,
                    policy->close_work);
    }
    int finished = wl_evaluation_control_source_bank_finish_phase(lane);
    result.financial_result = rc ? rc : finished;
    lane->context = NULL;
    result.phase_finished = true;
    wl_evaluation_control_source_bank_unlock(bank);
    return result;
}

wl_evaluation_control_source_early_result_t
wl_evaluation_control_source_bank_run_lexical_final_early(
    wl_evaluation_control_source_bank_t *bank,
    wl_evaluation_control_source_lane_t index,
    const wl_evaluation_control_source_phase_policy_t *policy,
    const wl_evaluation_control_source_final_geometry_t *geometry,
    wl_evaluation_control_source_action_fn action)
{
    wl_evaluation_control_source_early_result_t result = {
        .protocol = EINVAL, .financial_result = EINVAL
    };
    if (!bank || bank->identity != bank
        || (unsigned)index >= WL_EVALUATION_CONTROL_SOURCE_LANES
        || !policy || !geometry || !action
        || !policy->bootstrap_work || !policy->current_work ||
        !policy->close_work
        || policy->bootstrap_work > WL_EVALUATION_CONTROL_QUANTUM
        || policy->current_work > WL_EVALUATION_CONTROL_QUANTUM
        || policy->close_work > WL_EVALUATION_CONTROL_QUANTUM) return result;
    result.protocol = 0;
    int rc = wl_evaluation_control_source_bank_lock(bank);
    if (rc) {
        result.protocol = rc; result.financial_result = rc; return result;
    }
    wl_evaluation_control_source_lane_state_t *lane = &bank->lanes[index];
    if (lane->retained_state != WL_EVALUATION_CONTROL_SOURCE_QUIESCENT
        || bank->closing || lane->context || lane->running ||
        lane->callback_active){
        wl_evaluation_control_source_bank_unlock(bank);
        result.protocol = EBUSY; result.financial_result = EBUSY; return result;
    }
    wl_evaluation_control_source_context_t context = {
        .identity = &context, .bank = bank, .lane = (unsigned)index,
        .thread_cookie = &wl_evaluation_control_source_thread_cookie
    };
    lane->context = &context;
    rc = WL_SOURCE_EARLY_REARM(bank, (unsigned)index);
    if (rc) {
        lane->context = NULL;
        wl_evaluation_control_source_bank_unlock(bank);
        result.protocol = rc; result.financial_result = rc;
        return result;
    }
    wl_evaluation_control_source_early_begin_t begun =
        wl_evaluation_control_source_bank_begin_checkpoint(lane, NULL);
    result.begin_protocol = begun.protocol;
    result.checkpoint_result = begun.checkpoint;
    if (!begun.started) {
        lane->context = NULL;
        wl_evaluation_control_source_bank_unlock(bank);
        result.protocol = begun.protocol;
        result.financial_result = begun.protocol;
        return result;
    }
    result.phase_started = true;
    rc = begun.checkpoint;
    WL_SOURCE_FINAL_TEST_EVENT(lane,
        WL_EVALUATION_CONTROL_TEST_SOURCE_FINAL_AFTER_BEGIN);
    if (!rc) rc = wl_evaluation_control_source_bank_charge(lane,
                policy->bootstrap_work);
    if (!rc) rc = wl_evaluation_control_source_bank_charge(lane,
                policy->current_work);
    if (!rc) {
        WL_SOURCE_FINAL_GEOMETRY(wl_evaluation_control_source_final_geometry_t,
            g, geometry, bank);
        const wl_evaluation_control_source_phase_policy_t paid = *policy;
        const wl_evaluation_control_source_extent_t objects[3] = {g.session,
                                                                  g.payload,
                                                                  g.journal};
        int check = wl_evaluation_control_source_final_geometry(bank, lane,
                objects, 3,
                (wl_evaluation_control_source_extent_t){geometry,
                                                        sizeof(*geometry)},
                (wl_evaluation_control_source_extent_t){policy,
                                                        sizeof(*policy)}, NULL,
                NULL, &rc);
        if (check) result.first_result = check;
        else {
            lane->callback_active = true;
            wl_evaluation_control_source_bank_unlock(bank);
            result.first_result = action((void *)g.payload.base);
            result.first_called = true;
            if (wl_evaluation_control_source_bank_lock(bank)) abort();
            lane->callback_active = false;
            WL_SOURCE_FINAL_TEST_EVENT(lane,
                WL_EVALUATION_CONTROL_TEST_SOURCE_FINAL_AFTER_ACTION);
            rc = wl_evaluation_control_source_bank_charge(lane,
                    paid.close_work);
        }
    }
    int finished =
        wl_evaluation_control_source_bank_finish_constructor_phase(bank,
            (unsigned)index, &context);
    result.financial_result = rc ? rc : finished;
    lane->context = NULL;
    result.phase_finished = true;
    wl_evaluation_control_source_bank_unlock(bank);
    return result;
}

wl_evaluation_control_source_early_result_t
wl_evaluation_control_source_bank_run_lexical_pair_final_early(
    wl_evaluation_control_source_bank_t *bank,
    wl_evaluation_control_source_lane_t index,
    const wl_evaluation_control_source_pair_policy_t *policy,
    const wl_evaluation_control_source_final_pair_geometry_t *geometry,
    wl_evaluation_control_source_action_fn first,
    wl_evaluation_control_source_action_fn second)
{
    wl_evaluation_control_source_early_result_t result = {
        .protocol = EINVAL, .financial_result = EINVAL
    };
    if (!bank || bank->identity != bank
        || (unsigned)index >= WL_EVALUATION_CONTROL_SOURCE_LANES
        || !policy || !geometry || !first || !second
        || !policy->bootstrap_work || !policy->first_work
        || !policy->second_work || !policy->close_work
        || policy->bootstrap_work > WL_EVALUATION_CONTROL_QUANTUM
        || policy->first_work > WL_EVALUATION_CONTROL_QUANTUM
        || policy->second_work > WL_EVALUATION_CONTROL_QUANTUM
        || policy->close_work > WL_EVALUATION_CONTROL_QUANTUM) return result;
    uint64_t first_three = policy->bootstrap_work + policy->first_work +
        policy->second_work;
    if (policy->close_work >
        WL_EVALUATION_CONTROL_SOURCE_PHASE_CAPACITY - first_three)
        return result;
    result.protocol = 0;
    int rc = wl_evaluation_control_source_bank_lock(bank);
    if (rc) {
        result.protocol = rc; result.financial_result = rc; return result;
    }
    wl_evaluation_control_source_lane_state_t *lane = &bank->lanes[index];
    if (lane->retained_state != WL_EVALUATION_CONTROL_SOURCE_QUIESCENT
        || bank->closing || lane->context || lane->running ||
        lane->callback_active){
        wl_evaluation_control_source_bank_unlock(bank);
        result.protocol = EBUSY; result.financial_result = EBUSY; return result;
    }
    wl_evaluation_control_source_context_t context = {
        .identity = &context, .bank = bank, .lane = (unsigned)index,
        .thread_cookie = &wl_evaluation_control_source_thread_cookie
    };
    lane->context = &context;
    rc = WL_SOURCE_EARLY_REARM(bank, (unsigned)index);
    if (rc) {
        lane->context = NULL;
        wl_evaluation_control_source_bank_unlock(bank);
        result.protocol = rc; result.financial_result = rc;
        return result;
    }
    wl_evaluation_control_source_early_begin_t begun =
        wl_evaluation_control_source_bank_begin_checkpoint(lane, NULL);
    result.begin_protocol = begun.protocol;
    result.checkpoint_result = begun.checkpoint;
    if (!begun.started) {
        lane->context = NULL;
        wl_evaluation_control_source_bank_unlock(bank);
        result.protocol = begun.protocol;
        result.financial_result = begun.protocol;
        return result;
    }
    result.phase_started = true;
    rc = begun.checkpoint;
    WL_SOURCE_FINAL_TEST_EVENT(lane,
        WL_EVALUATION_CONTROL_TEST_SOURCE_FINAL_AFTER_BEGIN);
    if (!rc) rc = wl_evaluation_control_source_bank_charge(lane,
                policy->bootstrap_work);
    if (!rc) rc = wl_evaluation_control_source_bank_charge(lane,
                policy->first_work);
    if (!rc) {
        WL_SOURCE_FINAL_GEOMETRY(
            wl_evaluation_control_source_final_pair_geometry_t, g, geometry,
            bank);
        const wl_evaluation_control_source_pair_policy_t paid = *policy;
        const wl_evaluation_control_source_extent_t objects[5] = {
            g.session, g.record, g.scope, g.payload, g.journal
        };
        int check = !g.source_control
            || g.source_expectation.owner != g.record.base
            || g.source_expectation.owner_bytes != g.record.bytes
            || g.source_expectation.scope != g.scope.base
            || g.source_expectation.scope_bytes != g.scope.bytes ? EINVAL : 0;
        if (!check) check = wl_evaluation_control_source_final_geometry(bank,
                    lane,
                    objects, 5,
                    (wl_evaluation_control_source_extent_t){geometry,
                                                            sizeof(*geometry)},
                    (wl_evaluation_control_source_extent_t){policy,
                                                            sizeof(*policy)},
                    g.source_control, &g.source_expectation, &rc);
        if (check) result.first_result = check;
        else {
            lane->callback_active = true;
            wl_evaluation_control_source_bank_unlock(bank);
            result.first_result = first((void *)g.scope.base);
            result.first_called = true;
            if (wl_evaluation_control_source_bank_lock(bank)) abort();
            lane->callback_active = false;
            WL_SOURCE_FINAL_TEST_EVENT(lane,
                WL_EVALUATION_CONTROL_TEST_SOURCE_FINAL_AFTER_FIRST);
            /* A may have freed the normal Source. Never follow that saved
             * control again. Only BANK owns this real bridge checkpoint. */
            rc = wl_evaluation_control_source_bank_charge(lane, 0);
#ifdef WL_SESSION_TEST_HOOKS
            if (!rc && wl_evaluation_control_test_source_pair_checkpoint)
                wl_evaluation_control_test_source_pair_checkpoint();
#endif
            if (!rc && !result.first_result) {
                rc = wl_evaluation_control_source_bank_charge(lane,
                        paid.second_work);
                if (!rc) {
                    lane->callback_active = true;
                    wl_evaluation_control_source_bank_unlock(bank);
                    result.second_result = second((void *)g.payload.base);
                    result.second_called = true;
                    if (wl_evaluation_control_source_bank_lock(bank)) abort();
                    lane->callback_active = false;
                    WL_SOURCE_FINAL_TEST_EVENT(lane,
                        WL_EVALUATION_CONTROL_TEST_SOURCE_FINAL_AFTER_SECOND);
                }
            }
            if (!rc) rc = wl_evaluation_control_source_bank_charge(lane,
                        paid.close_work);
        }
    }
    int finished =
        wl_evaluation_control_source_bank_finish_constructor_phase(bank,
            (unsigned)index, &context);
    result.financial_result = rc ? rc : finished;
    lane->context = NULL;
    result.phase_finished = true;
    wl_evaluation_control_source_bank_unlock(bank);
    return result;
}

#ifdef WL_SESSION_TEST_HOOKS
bool wl_evaluation_control_test_source_bank_destroy_cancel;
#endif

int
wl_evaluation_control_source_bank_destroy(
    wl_evaluation_control_source_bank_t **slot)
{
    if (!slot) return EINVAL;
    wl_evaluation_control_source_bank_t *bank = *slot;
    if (!bank) return 0;
    if (bank->identity != bank || bank->owner_slot != slot) return EINVAL;
    int rc = wl_evaluation_control_source_bank_lock(bank);
    if (rc) return rc;
    for (unsigned i = 0; i < WL_EVALUATION_CONTROL_SOURCE_LANES; ++i) {
        wl_evaluation_control_source_lane_state_t *lane = &bank->lanes[i];
        if (lane->retained_state != WL_EVALUATION_CONTROL_SOURCE_QUIESCENT
            || lane->context || lane->running || lane->callback_active
            || wl_evaluation_control_active_attempt_id(lane->control)
            || (lane->id && !lane->report_status)) {
            wl_evaluation_control_source_bank_unlock(bank);
            return EBUSY;
        }
        if (lane->control->source_bank_class != bank ||
            lane->control->owner != lane) abort();
    }
    /* Candidate source ownership: BOOT256 covers actual incoming/rearm;
     * CURRENT24 covers its separate monetary transition; CLOSE160 covers
     * report/retirement and the fixed admission tail. All source intervals
     * and simultaneous slack are re-audited against this complete literal.
     * Capacity3Q is configuration, not payment. No Session is read here. */
    wl_evaluation_control_source_context_t final_context = {0};
    unsigned index = WL_EVALUATION_CONTROL_SOURCE_CLOSE;
    wl_evaluation_control_source_lane_state_t *lane = &bank->lanes[index];
    final_context.identity = &final_context;
    final_context.bank = bank;
    final_context.lane = index;
    final_context.thread_cookie = &wl_evaluation_control_source_thread_cookie;
    bool direct = wl_evaluation_control_source_bank_unhosted();
    if (direct) {
        rc = wl_evaluation_control_source_metadata_start(bank, index, NULL,
                false);
        if (!rc) lane->context = &final_context;
    } else {
        lane->context = &final_context;
        rc = wl_evaluation_control_source_bank_rearm_phase(bank, index);
        if (!rc) rc = wl_evaluation_control_begin(lane->control, lane);
    }
    if (rc) {
        lane->context = NULL;
        wl_evaluation_control_source_bank_unlock(bank);
        return rc;
    }
    lane->id = wl_evaluation_control_active_attempt_id(lane->control);
    if (!lane->id) abort();
    lane->running = true;
#ifdef WL_SESSION_TEST_HOOKS
    if (wl_evaluation_control_test_source_bank_destroy_cancel) {
        wl_evaluation_control_test_source_bank_destroy_cancel = false;
        wl_evaluation_control_request_cancel(lane->control);
    }
#endif
    rc = wl_evaluation_control_source_bank_charge(lane,
            WL_EVALUATION_CONTROL_QUANTUM);
    if (!rc) rc = wl_evaluation_control_source_bank_charge(lane,
                UINT64_C(24));
    if (!rc) rc = wl_evaluation_control_source_bank_charge(lane,
                UINT64_C(160));
    int finished = direct ?
        wl_evaluation_control_source_bank_finish_observed_constructor_phase(
        bank, index, &final_context, NULL, NULL) :
        wl_evaluation_control_source_bank_finish_phase(lane);
    lane->context = NULL;
    if (rc || finished) {
        wl_evaluation_control_source_bank_unlock(bank);
        return rc ? rc : finished;
    }
    bank->closing = true;
    wl_evaluation_control_source_bank_unlock(bank);
    for (unsigned i = 0; i < WL_EVALUATION_CONTROL_SOURCE_LANES; ++i) {
        lane = &bank->lanes[i];
        wl_evaluation_control_t *control = lane->control;
        /* BANK quiescence, checked under exclusion before closing,
         * precludes new borrowers. Only the final action ran since
         * checking ownership. Release the allocation and attachment
         * together. An independent holder still owns its reference. */
        if (control->active) abort();
        control->owner = NULL;
        uint64_t prior = atomic_fetch_sub_explicit(&control->references, 2,
                memory_order_release);
        if (prior < 2) abort();
        if (prior == 2) {
            (void)atomic_fetch_add_explicit(&control->references, 0,
                memory_order_acquire);
            wl_mutex_destroy(&control->mutex);
            free(control);
        }
    }
    bank->identity = NULL;
    wl_mutex_destroy(&bank->mutex);
    free(bank);
    *slot = NULL;
    return 0;
}

/* Generation-bound siblings; existing generic transitions remain unchanged. */
/* Separate fully counted entry. Generic finish ABI/semantics are unchanged. */
wl_evaluation_control_attempt_finish_result_t
wl_evaluation_control_finish_attempt(wl_evaluation_control_t *control,
    const void *owner, uint64_t expected_id, int execution_status,
    int cleanup_status)
{
    /* Explicit semantic fields bound fixed FINISH bookkeeping without a
     * bytewise aggregate initializer or padding-byte contract. */
    wl_evaluation_control_attempt_finish_result_t out;
    out.kind = WL_EVALUATION_CONTROL_ATTEMPT_FINISH_REJECTED;
    out.protocol = 0;
    out.report_valid = false;
    out.report.attempt_id = 0;
    out.report.limit = 0;
    out.report.consumed = 0;
    out.report.stop_reason = 0;
    out.report.execution_status = 0;
    out.report.cleanup_status = 0;
    out.report.result = 0;
    if (!control || !owner || !expected_id) {
        out.protocol = EINVAL;
        return out;
    }
    wl_mutex_lock(&control->mutex);
    if (control->owner != owner) {
        out.protocol = EINVAL;
        wl_mutex_unlock(&control->mutex);
        return out;
    }
    if (control->attempt_id != expected_id) {
        out.kind = WL_EVALUATION_CONTROL_ATTEMPT_FINISH_SUCCESSOR_MISMATCH;
        wl_mutex_unlock(&control->mutex);
        return out;
    }
    if (!control->active) {
        if (control->completed.attempt_id != expected_id) {
            out.protocol = EINVAL;
        } else {
            out.kind = WL_EVALUATION_CONTROL_ATTEMPT_FINISH_ALREADY_ENDED;
            out.report.attempt_id = control->completed.attempt_id;
            out.report.limit = control->completed.limit;
            out.report.consumed = control->completed.consumed;
            out.report.stop_reason = control->completed.stop_reason;
            out.report.execution_status = control->completed.execution_status;
            out.report.cleanup_status = control->completed.cleanup_status;
            out.report.result = control->completed.result;
            out.report_valid = true;
        }
        wl_mutex_unlock(&control->mutex);
        return out;
    }
    if (wl_evaluation_control_is_stop(execution_status)) {
        if (control->stop == WL_EVALUATION_CONTROL_NONE)
            control->stop = (wl_evaluation_control_stop_t)execution_status;
        execution_status = 0;
    }
    if (execution_status == 0)
        execution_status = control->accounting_error;
    int result = execution_status != 0 ? execution_status
        : cleanup_status != 0 ? cleanup_status : (int)control->stop;
    control->completed = (wl_evaluation_control_report_t){
        .attempt_id = control->attempt_id,
        .limit = control->attempt_limit,
        .consumed = control->consumed,
        .stop_reason = control->stop,
        .execution_status = execution_status,
        .cleanup_status = cleanup_status,
        .result = result,
    };
    WL_EVALUATION_CONTROL_NEUTRAL_READ(control);
    WL_RECEIPT_FINISH(control);
    control->active = false;
    (void)atomic_exchange_explicit(&control->active_attempt_id, 0,
        memory_order_release);
    out.kind = WL_EVALUATION_CONTROL_ATTEMPT_FINISH_OWN_FINISHED;
    out.report.attempt_id = control->completed.attempt_id;
    out.report.limit = control->completed.limit;
    out.report.consumed = control->completed.consumed;
    out.report.stop_reason = control->completed.stop_reason;
    out.report.execution_status = control->completed.execution_status;
    out.report.cleanup_status = control->completed.cleanup_status;
    out.report.result = control->completed.result;
    out.report_valid = true;
    wl_mutex_unlock(&control->mutex);
    return out;
}

int
wl_evaluation_control_detach_attempt(wl_evaluation_control_t *control,
    const void *owner, uint64_t expected_id)
{
    if (!control || !owner || !expected_id) return EINVAL;
    wl_mutex_lock(&control->mutex);
    int rc = control->owner != owner ? EINVAL
        : control->attempt_id != expected_id ? EBUSY
        : control->active ? EBUSY
        : control->completed.attempt_id != expected_id ? EINVAL : 0;
    if (!rc) control->owner = NULL;
    wl_mutex_unlock(&control->mutex);
    if (!rc) wl_evaluation_control_release(control);
    return rc;
}

/* Fully counted sibling. The produced ID is copied before mutex release. */
static wl_evaluation_control_attempt_begin_result_t
wl_evaluation_control_begin_attempt_mode(wl_evaluation_control_t *control,
    const void *owner, bool observe, bool private_source)
{
    wl_evaluation_control_attempt_begin_result_t out = {0};
    if (!control || !owner) {
        out.protocol = EINVAL;
        return out;
    }
    wl_mutex_lock(&control->mutex);
    int rc = control->owner != owner ? EINVAL : control->active ? EBUSY : 0;
    if (rc == 0 && control->attempt_id == UINT64_MAX)
        rc = EOVERFLOW;
    if (rc == 0) {
        control->active = true;
        control->attempt_id++;
        control->attempt_limit = control->configured_limit;
        control->consumed = 0;
        WL_RECEIPT_ISSUE(control);
        control->stop = WL_EVALUATION_CONTROL_NONE;
        control->accounting_error = 0;
        WL_EVALUATION_CONTROL_PUBLISH_ACTIVE(control);
        /* Plain BEGIN publishes an id without latching a stop. Leave
        * that decision with its original first charged operation. */
        if (!observe) WL_EVALUATION_CONTROL_NEUTRAL_READ(control);
        if (wl_evaluation_control_extrema_outer_native)
            wl_evaluation_control_extrema_outer_native_published(control,
                owner);
        if (observe) {
#ifdef WL_SESSION_TEST_HOOKS
            if (!private_source &&
                wl_evaluation_control_test_original_entry_cancel_at ==
                WL_EVALUATION_CONTROL_ORIGINAL_ENTRY_BEGIN) {
                wl_evaluation_control_test_original_entry_cancel_at = 0;
                wl_evaluation_control_request_cancel(control);
            }
#else
            (void)private_source;
#endif
            /* BEGIN still succeeds when pre-cancelled. The real zero only
             * latches the sticky runtime result for the existing first work. */
            (void)wl_evaluation_control_charge_locked(control, 0);
        }
        out.attempt_id = control->attempt_id;
    }
    out.protocol = rc;
    wl_mutex_unlock(&control->mutex);
    return out;
}

wl_evaluation_control_attempt_begin_result_t
wl_evaluation_control_begin_attempt(wl_evaluation_control_t *control,
    const void *owner)
{
    return wl_evaluation_control_begin_attempt_mode(control, owner, false,
               false);
}

/* The caller holds the private admission-owned Normal subject. The first
* genuine cancellation sample precedes the release of its BEGIN mutex. */
/* The reserve remains private during BEGIN. Its mutex can be held across
 * a neutral handoff cut: other actors cannot acquire it, and the caller has
 * released the independently mutable Original before entering replacement. */
wl_evaluation_control_attempt_begin_result_t
wl_evaluation_control_extrema_reserve_begin(
    wl_evaluation_control_extrema_replacement_t *handoff,
    wl_evaluation_control_t *fresh, const void *owner)
{
    wl_evaluation_control_attempt_begin_result_t result = {0};
    if (wl_mutex_lock(&fresh->mutex)) {
        result.protocol = EIO;
        return result;
    }
    result.protocol = fresh->owner != owner ? EINVAL
        : fresh->active ? EBUSY : fresh->attempt_id == UINT64_MAX
        ? EOVERFLOW : 0;
    wl_evaluation_control_extrema_replacement_cut(handoff);
    if (!result.protocol) {
        fresh->active = true;
        ++fresh->attempt_id;
        fresh->attempt_limit = fresh->configured_limit;
        fresh->consumed = 0;
        WL_RECEIPT_ISSUE(fresh);
        fresh->stop = WL_EVALUATION_CONTROL_NONE;
        fresh->accounting_error = 0;
        WL_EVALUATION_CONTROL_PUBLISH_ACTIVE(fresh);
        WL_EVALUATION_CONTROL_NEUTRAL_READ(fresh);
        result.attempt_id = fresh->attempt_id;
        handoff->recipient = fresh;
        handoff->recipient_id = result.attempt_id;
        wl_evaluation_control_extrema_replacement_cut(handoff);
        (void)wl_evaluation_control_charge_locked(fresh, 0);
    }
    if (wl_mutex_unlock(&fresh->mutex)) abort();
    return result;
}

wl_evaluation_control_attempt_begin_result_t
wl_evaluation_control_private_source_begin_observed(
    wl_evaluation_control_t *control,
    const void *owner)
{
    return wl_evaluation_control_begin_attempt_mode(control, owner, true, true);
}

/* The checked BEGIN fixed this private generation. Admission exclusion keeps
 * the slot and allocation attached. The caller has either not charged yet
 * or has just paid for one mandatory action. In both cases there is no
 * competing charge, FINISH or reset. Only asynchronous cancellation can
 * change the result. The slow path records it under the control mutex.
 * A paid caller must still journal the action and run its normal footer. */
int
wl_evaluation_control_owned_proof_sample(wl_evaluation_control_t *control,
    const void *owner, uint64_t id)
{
    if (!control || !owner || !id || control->owner != owner ||
        wl_evaluation_control_active_attempt_id(control) != id) return EINVAL;
    if (!WL_EVALUATION_CONTROL_SAMPLE_CANCEL(control)) return 0;
    return wl_evaluation_control_observe_attempt(control, id);
}

/* A separate private payment can outlive the host decision. Observe
 * its exact active generation without changing that decision or counting
 * this as a read of the held Native grant. The caller owns the slot. */
void
wl_evaluation_control_private_source_progress(wl_evaluation_control_t **slot,
    uint64_t id)
{
    wl_evaluation_control_t *control = *slot;
    if (!control || !id || control->owner != (const void *)slot ||
        wl_evaluation_control_active_attempt_id(control) != id) abort();
    WL_EVALUATION_CONTROL_NEUTRAL_READ(control);
}

int
wl_evaluation_control_private_source_sample(wl_evaluation_control_t **slot,
    uint64_t id)
{
    if (!slot || !*slot || !id) return EINVAL;
    wl_evaluation_control_t *control = *slot;
    if (control->owner != (const void *)slot ||
        wl_evaluation_control_active_attempt_id(control) != id) return EINVAL;
    if (!WL_EVALUATION_CONTROL_SAMPLE_CANCEL(control)) return 0;
    return wl_evaluation_control_observe_attempt(control, id);
}

/* Core has authenticated the two exclusively attached, synchronous private
 * generations. No charge, release, handoff or callback can reconfigure
 * either during the proof. Only their independent cancellation words can
 * change. Keep each saved id for the authoritative locked negative. */
int
wl_evaluation_control_join_proof_sample(wl_evaluation_control_t **slot,
    uint64_t id,
    const wl_evaluation_control_source_status_attempt_t *body)
{
    if (!slot || !body || !id || !body->id) return EINVAL;
    wl_evaluation_control_t *mandatory = *slot, *lexical = body->control;
    if (!mandatory || !lexical || mandatory == lexical ||
        mandatory->owner != (const void *)slot ||
        lexical->owner != body->owner ||
        wl_evaluation_control_active_attempt_id(mandatory) != id ||
        wl_evaluation_control_active_attempt_id(lexical) !=
        body->id) return EINVAL;
    bool private_stop = WL_EVALUATION_CONTROL_SAMPLE_CANCEL(lexical);
    bool mandatory_stop = WL_EVALUATION_CONTROL_SAMPLE_CANCEL(mandatory);
    if (private_stop) return wl_evaluation_control_observe_attempt(lexical,
                   body->id);
    if (mandatory_stop) return wl_evaluation_control_observe_attempt(mandatory,
                   id);
    return 0;
}

wl_evaluation_control_attempt_begin_result_t
wl_evaluation_control_begin_attempt_from_unpaid(
    wl_evaluation_control_t *control,
    const void *owner, wl_evaluation_control_source_context_t *source,
    int *source_status)
{
    *source_status = wl_evaluation_control_source_observation_unpaid(source,
            true, WL_EVALUATION_CONTROL_SOURCE_UNPAID_NATIVE_SEAL);
    if (*source_status)
        return (wl_evaluation_control_attempt_begin_result_t){0};
    return wl_evaluation_control_begin_attempt_mode(control, owner, true,
               false);
}

wl_evaluation_control_lexical_finance_checkpoint_result_t
wl_evaluation_control_lexical_finance_checkpoint_parent(
    wl_evaluation_control_t *control, const void *owner, size_t owner_bytes,
    uint64_t identity, uint64_t id, uint64_t limit, uint64_t charged,
    const wl_evaluation_control_extrema_parent_t *parent)
{
    wl_evaluation_control_lexical_finance_checkpoint_result_t out = {
        .protocol = EINVAL
    };
    if (!control || !owner || !owner_bytes || !identity || !id || !limit
        || charged > limit) return out;
    if (parent) wl_evaluation_control_extrema_parent_cut(parent);
    uintptr_t c = (uintptr_t)control, o = (uintptr_t)owner;
    if (sizeof(*control) > UINTPTR_MAX - c || owner_bytes > UINTPTR_MAX - o
        || (c < o + owner_bytes && o < c + sizeof(*control))) return out;
    if (parent) wl_evaluation_control_extrema_parent_cut(parent);
    if (wl_mutex_lock(&control->mutex)) {
        out.protocol = EIO; return out;
    }
    if (control->identity != identity || control->source_bank_class
        || control->owner != owner || control->configured_limit != limit
        || control->attempt_limit != limit || control->consumed != charged
        || control->accounting_error || !control->active
        || control->attempt_id != id
        || wl_evaluation_control_active_attempt_id(control) != id
        || (control->stop != WL_EVALUATION_CONTROL_NONE
        && control->stop != WL_EVALUATION_CONTROL_CANCELLED
        && control->stop != WL_EVALUATION_CONTROL_WORK_LIMIT)) goto done;
    if (parent) wl_evaluation_control_extrema_parent_cut(parent);
    if (atomic_fetch_add_explicit(&control->references, 0,
        memory_order_relaxed) != 2){
        out.protocol = EBUSY; goto done;
    }
    if (parent) wl_evaluation_control_extrema_parent_cut(parent);
    out.checkpoint_result = wl_evaluation_control_charge_locked(control, 0);
    out.checked = true; out.protocol = 0;
done:
    if (parent) wl_evaluation_control_extrema_parent_cut(parent);
    if (wl_mutex_unlock(&control->mutex)) abort();
    return out;
}

wl_evaluation_control_lexical_finance_checkpoint_result_t
wl_evaluation_control_lexical_finance_checkpoint_owned(
    wl_evaluation_control_t *control, const void *owner, size_t owner_bytes,
    uint64_t identity, uint64_t id, uint64_t limit, uint64_t charged)
{
    return wl_evaluation_control_lexical_finance_checkpoint_parent(control,
               owner, owner_bytes, identity, id, limit, charged, NULL);
}

#ifdef WL_SESSION_TEST_HOOKS
unsigned wl_evaluation_control_test_source_close_cancel_at;

static void
wl_evaluation_control_source_close_test_cancel(
    const wl_evaluation_control_source_close_borrow_t *borrow, unsigned event)
{
    if (wl_evaluation_control_test_source_close_cancel_at == event) {
        wl_evaluation_control_test_source_close_cancel_at = 0;
        wl_evaluation_control_request_cancel(borrow->control);
    }
}
#endif

wl_evaluation_control_source_close_early_result_t
wl_evaluation_control_source_bank_run_lexical_close_early(
    wl_evaluation_control_source_bank_t *bank,
    wl_evaluation_control_source_lane_t index,
    const wl_evaluation_control_source_phase_policy_t *policy,
    const wl_evaluation_control_source_close_borrow_t *borrow,
    wl_evaluation_control_source_action_fn action, void *payload)
{
    wl_evaluation_control_source_close_early_result_t out = {0};
    out.protocol = EINVAL;
    if (!bank || bank->identity != bank
        || (unsigned)index >= WL_EVALUATION_CONTROL_SOURCE_LANES
        || !policy || !borrow || !action || payload == bank
        || !borrow->control || !borrow->id || !borrow->identity
        || (const void *)borrow->control == (const void *)bank
        || borrow->control->source_bank_class
        || wl_evaluation_control_identity(borrow->control) != borrow->identity
        || !policy->bootstrap_work || !policy->current_work ||
        !policy->close_work
        || policy->bootstrap_work > WL_EVALUATION_CONTROL_QUANTUM
        || policy->current_work > WL_EVALUATION_CONTROL_QUANTUM
        || policy->close_work > WL_EVALUATION_CONTROL_QUANTUM) return out;
    out.protocol = 0;
    int rc = wl_evaluation_control_source_bank_lock(bank);
    if (rc) {
        out.protocol = rc; out.phase.protocol = rc;
        out.phase.financial_result = rc; return out;
    }
    wl_evaluation_control_source_lane_state_t *lane = &bank->lanes[index];
    if (lane->retained_state != WL_EVALUATION_CONTROL_SOURCE_QUIESCENT
        || bank->closing || lane->context || lane->running ||
        lane->callback_active){
        wl_evaluation_control_source_bank_unlock(bank);
        out.protocol = EBUSY; out.phase.protocol = EBUSY;
        out.phase.financial_result = EBUSY; return out;
    }
    wl_evaluation_control_source_context_t context = {
        .identity = &context, .bank = bank, .lane = (unsigned)index,
        .thread_cookie = &wl_evaluation_control_source_thread_cookie
    };
    lane->context = &context;
    /* This same-activation borrow remains private and exclusively owned.
     * A source stop never creates a BANK BEGIN or work permission. */
#ifdef WL_SESSION_TEST_HOOKS
    wl_evaluation_control_source_close_test_cancel(borrow,
        WL_EVALUATION_CONTROL_TEST_SOURCE_CLOSE_ACQUIRE);
#endif
    out.acquisition_called = true;
    out.acquisition_result = wl_evaluation_control_charge_attempt(
        borrow->control, borrow->id, 0);
    if (out.acquisition_result) goto unlock;
    rc = WL_SOURCE_EARLY_REARM(bank, (unsigned)index);
    if (rc) {
        out.protocol = rc; out.phase.protocol = rc;
        out.phase.financial_result = rc; goto unbegun_handoff;
    }
    wl_evaluation_control_source_early_begin_t begun =
        wl_evaluation_control_source_bank_begin_checkpoint(lane, NULL);
    out.phase.begin_protocol = begun.protocol;
    out.phase.checkpoint_result = begun.checkpoint;
    if (!begun.started) {
        out.protocol = begun.protocol; out.phase.protocol = begun.protocol;
        out.phase.financial_result = begun.protocol; goto unbegun_handoff;
    }
    out.phase.phase_started = true;
    rc = begun.checkpoint;
    if (!rc) rc = wl_evaluation_control_source_bank_charge(lane,
                policy->bootstrap_work);
    if (!rc) rc = wl_evaluation_control_source_bank_charge(lane,
                policy->current_work);
    if (!rc) {
        lane->callback_active = true;
        wl_evaluation_control_source_bank_unlock(bank);
        out.phase.first_result = action(payload);
        out.phase.first_called = true;
        if (wl_evaluation_control_source_bank_lock(bank)) abort();
        lane->callback_active = false;
        /* A may already have freed Source. Never follow its borrowed pointer
         * after entry, including a strict A refusal with ownership retained. */
        WL_SOURCE_FINAL_TEST_EVENT(lane,
            WL_EVALUATION_CONTROL_TEST_SOURCE_FINAL_AFTER_ACTION);
        rc = wl_evaluation_control_source_bank_charge(lane, policy->close_work);
    } else {
#ifdef WL_SESSION_TEST_HOOKS
        wl_evaluation_control_source_close_test_cancel(borrow,
            WL_EVALUATION_CONTROL_TEST_SOURCE_CLOSE_PREFINISH);
#endif
        out.unwind_handoff_called = true;
        out.unwind_handoff_result = wl_evaluation_control_charge_attempt(
            borrow->control, borrow->id, 0);
    }
    {
        int finished =
            wl_evaluation_control_source_bank_finish_constructor_phase(
            bank, (unsigned)index, &context);
        out.phase.financial_result = rc ? rc : finished;
        out.phase.phase_finished = true;
    }
    goto unlock;
unbegun_handoff:
#ifdef WL_SESSION_TEST_HOOKS
    wl_evaluation_control_source_close_test_cancel(borrow,
        WL_EVALUATION_CONTROL_TEST_SOURCE_CLOSE_PREFINISH);
#endif
    out.unwind_handoff_called = true;
    out.unwind_handoff_result = wl_evaluation_control_charge_attempt(
        borrow->control, borrow->id, 0);
unlock:
    lane->context = NULL;
    wl_evaluation_control_source_bank_unlock(bank);
    return out;
}

static wl_evaluation_control_attempt_begin_result_t
wl_evaluation_control_private_financier_rebegin_mode(
    wl_evaluation_control_t *control,
    const void *owner, uint64_t allocation_identity, uint64_t completed_id,
    uint64_t positive_limit, bool observe, wl_evaluation_control_t *body,
    uint64_t body_id, wl_evaluation_control_t *original, uint64_t original_id,
    bool retirement)
{
    wl_evaluation_control_attempt_begin_result_t out = {EINVAL, 0};
    if (!control || !owner || !allocation_identity || !completed_id
        || !positive_limit) return out;
    wl_evaluation_control_extrema_bank_t *lease =
        retirement ? wl_evaluation_control_extrema_bank : NULL;
    if (lease && (!lease->retirement || lease->original.control != original ||
        lease->original.id != original_id)) lease = NULL;
    if (lease) wl_evaluation_control_extrema_retirement_sample(lease, NULL);
    if (wl_mutex_lock(&control->mutex)) {
        out.protocol = EIO; return out;
    }
    if (control->source_bank_class || control->identity != allocation_identity
        || control->owner != owner || control->attempt_id != completed_id
        || control->completed.attempt_id != completed_id) goto done;
    if (body) {
#ifdef WL_SESSION_TEST_HOOKS
        if (wl_evaluation_control_test_k3_reserve_cancel) {
            wl_evaluation_control_test_k3_reserve_cancel = false;
            if (wl_evaluation_control_retain_try(body)) abort();
            wl_evaluation_control_test_k3_reserve_witness = body;
            wl_evaluation_control_test_k3_reserve_witness_id = body_id;
            wl_evaluation_control_request_cancel(body);
        }
#endif
        /* The synchronous lexical record owns this independent generation.
         * Never take its mutex while holding the Native reserve. Resolve a
         * sampled cancellation against its exact sticky status after unlock. */
        if (wl_evaluation_control_active_attempt_id(body) != body_id) goto done;
        if (WL_EVALUATION_CONTROL_SAMPLE_CANCEL(body)) {
            out.protocol = WL_EVALUATION_CONTROL_CANCELLED; goto done;
        }
    }
    if (lease) wl_evaluation_control_extrema_retirement_sample(lease, NULL);
    else if (original) wl_evaluation_control_extrema_retirement_progress(
            original, original_id);
    if (control->active || atomic_load_explicit(&control->active_attempt_id,
        memory_order_acquire) || atomic_load_explicit(&control->references,
        memory_order_acquire) != UINT64_C(2)) {
        out.protocol = EBUSY; goto done;
    }
    if (completed_id == UINT64_MAX) {
        out.protocol = EOVERFLOW; goto done;
    }
    if (lease) wl_evaluation_control_extrema_retirement_sample(lease, NULL);
    control->configured_limit = control->attempt_limit = positive_limit;
    control->consumed = 0;
    control->stop = WL_EVALUATION_CONTROL_NONE;
    control->accounting_error = 0;
#ifdef _MSC_VER
    (void)_InterlockedExchange64((volatile __int64 *)&control->cancelled, 0);
#else
    (void)atomic_exchange_explicit(&control->cancelled, 0,
        memory_order_relaxed);
#endif
    control->attempt_id = completed_id + 1;
#ifdef WL_SESSION_TEST_HOOKS
    if (control == wl_evaluation_control_test_last_rebegin) {
        wl_evaluation_control_test_last_rebegin = NULL;
        control->attempt_id = UINT64_MAX;
    }
#endif
    control->active = true;
    WL_RECEIPT_ISSUE(control);
    WL_EVALUATION_CONTROL_PUBLISH_ACTIVE(control);
    WL_EVALUATION_CONTROL_NEUTRAL_READ(control);
    if (wl_evaluation_control_extrema_outer_native)
        wl_evaluation_control_extrema_outer_native_published(control, owner);
    if (lease) {
        if (lease->native) abort();
        lease->native = control;
        lease->native_id = control->attempt_id;
        WL_EVALUATION_CONTROL_NEUTRAL_READ(control);
        wl_evaluation_control_extrema_retirement_sample(lease, NULL);
    }
    /* A real observation of this newly active Native generation. Its sticky
     * stop is reported by the unchanged first payment, after protocol proof. */
    if (observe) {
#ifdef WL_SESSION_TEST_HOOKS
        if (wl_evaluation_control_test_source_observation_cancel_at ==
            WL_EVALUATION_CONTROL_TEST_SOURCE_MAIN_REBEGIN_NATIVE_OPEN) {
            wl_evaluation_control_test_source_observation_cancel_at = 0;
            wl_evaluation_control_request_cancel(control);
        }
#endif
        (void)wl_evaluation_control_charge_locked(control, 0);
        if (lease) wl_evaluation_control_extrema_retirement_sample(lease, NULL);
    }
    out.protocol = 0; out.attempt_id = control->attempt_id;
done:
    wl_mutex_unlock(&control->mutex);
    return out;
}

wl_evaluation_control_attempt_begin_result_t
wl_evaluation_control_private_financier_rebegin(
    wl_evaluation_control_t *control, const void *owner,
    uint64_t allocation_identity, uint64_t completed_id,
    uint64_t positive_limit)
{
    return wl_evaluation_control_private_financier_rebegin_mode(control, owner,
               allocation_identity, completed_id, positive_limit, false, NULL,
               0, NULL, 0, false);
}

wl_evaluation_control_attempt_begin_result_t
wl_evaluation_control_extrema_retirement_rebegin(
    wl_evaluation_control_t *control,
    const void *owner, uint64_t allocation_identity, uint64_t completed_id,
    uint64_t limit, wl_evaluation_control_t *original, uint64_t original_id)
{
    if (!original || original == control || !original_id)
        return (wl_evaluation_control_attempt_begin_result_t){EINVAL, 0};
    wl_evaluation_control_extrema_retirement_progress(original, original_id);
    return wl_evaluation_control_private_financier_rebegin_mode(control, owner,
               allocation_identity, completed_id, limit, false, NULL, 0,
               original, original_id, true);
}

wl_evaluation_control_attempt_begin_result_t
wl_evaluation_control_native_reserve_rebegin(wl_evaluation_control_t *control,
    const void *owner, uint64_t allocation_identity, uint64_t completed_id,
    uint64_t positive_limit, wl_evaluation_control_t *body, uint64_t body_id)
{
    if (!body || !body_id || body == control)
        return (wl_evaluation_control_attempt_begin_result_t){EINVAL, 0};
    int rc = wl_evaluation_control_observe_attempt(body, body_id);
    if (rc) return (wl_evaluation_control_attempt_begin_result_t){rc, 0};
    wl_evaluation_control_attempt_begin_result_t result =
        wl_evaluation_control_private_financier_rebegin_mode(control, owner,
            allocation_identity, completed_id, positive_limit, false, body,
            body_id, NULL, 0, false);
    if (result.protocol == WL_EVALUATION_CONTROL_CANCELLED)
        result.protocol = wl_evaluation_control_observe_attempt(body, body_id);
    return result;
}

wl_evaluation_control_attempt_begin_result_t
wl_evaluation_control_private_financier_rebegin_observed(
    wl_evaluation_control_t *control, const void *owner,
    uint64_t allocation_identity, uint64_t completed_id,
    uint64_t positive_limit)
{
    return wl_evaluation_control_private_financier_rebegin_mode(control, owner,
               allocation_identity, completed_id, positive_limit, true, NULL,
               0, NULL, 0, false);
}

wl_evaluation_control_attempt_begin_result_t
wl_evaluation_control_private_financier_rebegin_from_unpaid(
    wl_evaluation_control_t *control, const void *owner,
    uint64_t allocation_identity, uint64_t completed_id,
    uint64_t positive_limit,
    wl_evaluation_control_source_context_t *source, int *source_status,
    bool retirement)
{
    const wl_evaluation_control_extrema_bank_t *lease =
        wl_evaluation_control_extrema_bank;
    if (lease &&
        (!source || source->bank != lease->bank ||
        control == lease->original.control))
        lease = NULL;
    if (lease && retirement) wl_evaluation_control_extrema_bank_progress(lease);
    /* The Source helper releases BANK before Native takes its own mutex. */
    *source_status = wl_evaluation_control_source_observation_unpaid(source,
            true, WL_EVALUATION_CONTROL_SOURCE_UNPAID_NATIVE_SEAL);
    if (*source_status)
        return (wl_evaluation_control_attempt_begin_result_t){0};
    if (lease) wl_evaluation_control_extrema_bank_progress(lease);
    wl_evaluation_control_attempt_begin_result_t result =
        wl_evaluation_control_private_financier_rebegin_mode(control, owner,
            allocation_identity, completed_id, positive_limit, true, NULL,
            0, lease ? lease->original.control : NULL,
            lease ? lease->original.id : 0, retirement);
    if (lease) wl_evaluation_control_extrema_bank_progress(lease);
    return result;
}

int
wl_evaluation_control_private_financier_parked_limit(
    wl_evaluation_control_t *control, const void *owner,
    uint64_t allocation_identity, uint64_t completed_id, uint64_t *next_limit)
{
    if (!control || !owner || !allocation_identity || !completed_id)
        return EINVAL;
    if (wl_mutex_lock(&control->mutex)) return EIO;
    int rc = EINVAL;
    if (control->source_bank_class || control->identity != allocation_identity
        || control->owner != owner) goto done;
    if (control->active || atomic_load_explicit(&control->active_attempt_id,
        memory_order_acquire) || atomic_load_explicit(&control->references,
        memory_order_acquire) != UINT64_C(2)) {
        rc = EBUSY; goto done;
    }
    if (control->attempt_id != completed_id
        || control->completed.attempt_id != completed_id
        || !control->configured_limit || !control->attempt_limit) goto done;
    if (next_limit) *next_limit = control->configured_limit;
    rc = 0;
done:
    wl_mutex_unlock(&control->mutex);
    return rc;
}

int
wl_evaluation_control_private_financier_parked_owned(
    wl_evaluation_control_t *control, const void *owner,
    uint64_t allocation_identity, uint64_t completed_id)
{
    return wl_evaluation_control_private_financier_parked_limit(control, owner,
               allocation_identity, completed_id, NULL);
}

static int
wl_evaluation_control_financier_finish_report_mode(
    wl_evaluation_control_t *control,
    const void *owner, uint64_t expected_id,
    wl_evaluation_control_report_t *observed,
    wl_evaluation_control_extrema_bank_t *lease)
{
    if (!control || !owner || !expected_id) return EINVAL;
    if (lease) wl_evaluation_control_extrema_retirement_sample(lease, NULL);
    if (wl_mutex_lock(&control->mutex)) return EIO;
    if (control->source_bank_class || control->owner != owner) {
        wl_mutex_unlock(&control->mutex);
        return EINVAL;
    }
    if (control->attempt_id != expected_id) {
        wl_mutex_unlock(&control->mutex);
        return EBUSY;
    }
    if (!control->active) {
        if (control->completed.attempt_id != expected_id) {
            wl_mutex_unlock(&control->mutex);
            return EINVAL;
        }
    } else {
        if (lease) wl_evaluation_control_extrema_retirement_sample(lease, NULL);
        /* The private public-return disposition takes its last real sample
         * while this exact generation is still active. */
        if (lease &&
            observed) (void)wl_evaluation_control_observe_locked(control);
        else if (observed) (void)wl_evaluation_control_charge_locked(control,
                0);
        control->completed = (wl_evaluation_control_report_t){
            .attempt_id = expected_id, .limit = control->attempt_limit,
            .consumed = control->consumed, .stop_reason = control->stop,
            .execution_status = control->accounting_error, .cleanup_status = 0,
            .result = control->accounting_error ? control->accounting_error
                : (int)control->stop,
        };
        if (lease) {
            wl_evaluation_control_extrema_retirement_sample(lease, NULL);
        }
        if (!observed) WL_EVALUATION_CONTROL_NEUTRAL_READ(control);
        wl_evaluation_control_financier_publish_inactive(control);
    }
    if (lease) {
        lease->native = NULL;
        lease->native_id = 0;
        wl_evaluation_control_extrema_retirement_sample(lease, NULL);
    }
    if (observed) *observed = control->completed;
    wl_mutex_unlock(&control->mutex);
    return 0;
}
int
wl_evaluation_control_financier_finish_report(wl_evaluation_control_t *control,
    const void *owner, uint64_t expected_id,
    wl_evaluation_control_report_t *observed)
{
    return wl_evaluation_control_financier_finish_report_mode(control, owner,
               expected_id,
               observed, NULL);
}

int
wl_evaluation_control_extrema_retirement_finish(
    wl_evaluation_control_t *control,
    const void *owner, uint64_t id, wl_evaluation_control_report_t *observed)
{
    wl_evaluation_control_extrema_bank_t *lease =
        wl_evaluation_control_extrema_bank;
    if (lease &&
        (!lease->retirement || lease->native != control ||
        lease->native_id != id))
        lease = NULL;
    return wl_evaluation_control_financier_finish_report_mode(control, owner,
               id, observed, lease);
}

int
wl_evaluation_control_financier_finish_commit(wl_evaluation_control_t *control,
    const void *owner, uint64_t expected_id)
{
    return wl_evaluation_control_financier_finish_report(control, owner,
               expected_id, NULL);
}

int
wl_evaluation_control_private_source_finish_report(
    wl_evaluation_control_t **slot,
    uint64_t id, wl_evaluation_control_report_t *report)
{
    if (!slot || !report) return EINVAL;
    return wl_evaluation_control_financier_finish_report(*slot,
               (const void *)slot, id,
               report);
}

int
wl_evaluation_control_financier_report_owned(wl_evaluation_control_t *control,
    const void *owner, uint64_t expected_id,
    wl_evaluation_control_report_t *out)
{
    if (!control || !owner || !expected_id || !out) return EINVAL;
    if (wl_mutex_lock(&control->mutex)) return EIO;
    if (control->source_bank_class || control->owner != owner) {
        wl_mutex_unlock(&control->mutex);
        return EINVAL;
    }
    if (control->active || control->attempt_id != expected_id
        || control->completed.attempt_id != expected_id) {
        wl_mutex_unlock(&control->mutex);
        return EBUSY;
    }
    *out = control->completed;
    wl_mutex_unlock(&control->mutex);
    return 0;
}

int
wl_evaluation_control_construction_error_finish_commit(
    wl_evaluation_control_t *control, const void *owner, uint64_t expected_id,
    int positive_error)
{
    if (!control || !owner || !expected_id || positive_error <= 0)
        return -EINVAL;
    if (wl_mutex_lock(&control->mutex)) return -EIO;
    if (control->source_bank_class || control->owner != owner) {
        wl_mutex_unlock(&control->mutex);
        return -EINVAL;
    }
    if (control->attempt_id != expected_id) {
        wl_mutex_unlock(&control->mutex);
        return WL_EVALUATION_CONTROL_ATTEMPT_FINISH_SUCCESSOR_MISMATCH;
    }
    if (!control->active) {
        if (control->completed.attempt_id != expected_id) {
            wl_mutex_unlock(&control->mutex);
            return -EINVAL;
        }
        wl_mutex_unlock(&control->mutex);
        return WL_EVALUATION_CONTROL_ATTEMPT_FINISH_ALREADY_ENDED;
    }
    control->completed = (wl_evaluation_control_report_t){
        .attempt_id = expected_id, .limit = control->attempt_limit,
        .consumed = control->consumed, .stop_reason = control->stop,
        .execution_status = positive_error, .cleanup_status = 0,
        .result = positive_error,
    };
    WL_RECEIPT_FINISH(control);
    control->active = false;
#ifdef _MSC_VER
    (void)_InterlockedExchange64(
        (volatile __int64 *)&control->active_attempt_id, 0);
#else
    atomic_store_explicit(&control->active_attempt_id, 0, memory_order_release);
#endif
    wl_mutex_unlock(&control->mutex);
    return WL_EVALUATION_CONTROL_ATTEMPT_FINISH_OWN_FINISHED;
}

#ifdef WL_OBSERVATION_METER
/* Measurement-only interval meter (#2370); see util/observation_meter.h.
 * Linux perf_event_open counts user-space instructions of the first thread
 * that records an observation; other threads are ignored. */
#include <linux/perf_event.h>
#include <stdio.h>
#include <string.h>
#include <sys/syscall.h>
#include <unistd.h>

#define WL_OBSERVATION_METER_SLOTS 262144u

typedef struct {
    const void *from, *to;
    uint64_t max, count, sum;
} wl_observation_meter_slot_t;

static wl_observation_meter_slot_t *wl_observation_meter_table;
static atomic_int wl_observation_meter_claimed;
static _Thread_local int wl_observation_meter_role; /* 0 new, 1 owner, 2 skip */
static int wl_observation_meter_fd = -1;
static const void *wl_observation_meter_prev;
static uint64_t wl_observation_meter_prev_count, wl_observation_meter_overhead;
static int wl_observation_meter_public_pending;

static uint64_t
wl_observation_meter_read(void)
{
    uint64_t value = 0;
    if (read(wl_observation_meter_fd, &value, sizeof(value))
        != (ssize_t)sizeof(value)) return 0;
    return value;
}

static void
wl_observation_meter_dump(void)
{
    const char *path = getenv("WL_OBSERVATION_METER_OUT");
    FILE *out = path ? fopen(path, "w") : NULL;
    if (!out) return;
    fprintf(out, "# overhead %llu\n# anchor %p\n",
        (unsigned long long)wl_observation_meter_overhead,
        (void *)(uintptr_t)wl_observation_meter_mark);
    for (unsigned i = 0; i < WL_OBSERVATION_METER_SLOTS; i++) {
        const wl_observation_meter_slot_t *s = &wl_observation_meter_table[i];
        if (s->count)
            fprintf(out, "%p %p %llu %llu %llu\n", s->from, s->to,
                (unsigned long long)s->max, (unsigned long long)s->count,
                (unsigned long long)s->sum);
    }
    fclose(out);
}

static bool
wl_observation_meter_ready(void)
{
    if (wl_observation_meter_role == 0) {
        int expected = 0;
        wl_observation_meter_role = 2;
        if (!getenv("WL_OBSERVATION_METER_OUT")
            || !atomic_compare_exchange_strong(&wl_observation_meter_claimed,
            &expected, 1)) return false;
        struct perf_event_attr attr;
        memset(&attr, 0, sizeof(attr));
        attr.type = PERF_TYPE_HARDWARE;
        attr.size = sizeof(attr);
        attr.config = PERF_COUNT_HW_INSTRUCTIONS;
        attr.exclude_kernel = 1;
        attr.exclude_hv = 1;
        wl_observation_meter_fd = (int)syscall(SYS_perf_event_open, &attr, 0,
                -1, -1, 0);
        wl_observation_meter_table = calloc(WL_OBSERVATION_METER_SLOTS,
                sizeof(*wl_observation_meter_table));
        if (wl_observation_meter_fd < 0 || !wl_observation_meter_table) {
            fprintf(stderr, "observation meter unavailable\n");
            return false;
        }
        uint64_t first = wl_observation_meter_read();
        (void)wl_observation_meter_read();
        wl_observation_meter_overhead = (wl_observation_meter_read() - first)
            / 2;
        atexit(wl_observation_meter_dump);
        wl_observation_meter_role = 1;
    }
    return wl_observation_meter_role == 1;
}

static void
wl_observation_meter_record(const void *site, bool inner)
{
    if (!wl_observation_meter_ready()) return;
    uint64_t now = wl_observation_meter_read();
    if (inner && wl_observation_meter_public_pending) {
        /* The locked sample of a public charge: the same observation. */
        wl_observation_meter_public_pending = 0;
        wl_observation_meter_prev_count = wl_observation_meter_read();
        return;
    }
    wl_observation_meter_public_pending = !inner;
    if (wl_observation_meter_prev) {
        uint64_t spent = now - wl_observation_meter_prev_count;
        spent = spent > wl_observation_meter_overhead
            ? spent - wl_observation_meter_overhead : 0;
        uintptr_t hash = ((uintptr_t)wl_observation_meter_prev * 31u)
            ^ (uintptr_t)site;
        unsigned i = (unsigned)((hash ^ (hash >> 17))
            % WL_OBSERVATION_METER_SLOTS);
        for (unsigned probes = 0; wl_observation_meter_table[i].count
            && (wl_observation_meter_table[i].from != wl_observation_meter_prev
            || wl_observation_meter_table[i].to != site); probes++) {
            if (probes == WL_OBSERVATION_METER_SLOTS) abort();
            i = (i + 1) % WL_OBSERVATION_METER_SLOTS;
        }
        wl_observation_meter_slot_t *s = &wl_observation_meter_table[i];
        s->from = wl_observation_meter_prev;
        s->to = site;
        s->count++;
        s->sum += spent;
        if (spent > s->max) s->max = spent;
    }
    wl_observation_meter_prev = site;
    wl_observation_meter_prev_count = wl_observation_meter_read();
}

__attribute__((noinline)) void
wl_observation_meter_mark(const void *site)
{
    wl_observation_meter_record(site, false);
}

__attribute__((noinline)) void
wl_observation_meter_mark_inner(const void *site)
{
    wl_observation_meter_record(site, true);
}

void
wl_observation_meter_reset(void)
{
    if (wl_observation_meter_role == 1) {
        wl_observation_meter_prev = NULL;
        wl_observation_meter_public_pending = 0;
    }
}
#endif /* WL_OBSERVATION_METER */
