/*
 * columnar/arrangement.c - wirelog Arrangement Layer (Phase 3C)
 *
 * Copyright (C) CleverPlant
 * Licensed under LGPL-3.0
 * For commercial licenses, contact: inquiry@cleverplant.com
 *
 * Hash-indexed arrangement registry for columnar relations.
 * Extracted from backend/columnar_nanoarrow.c for modular compilation.
 */

#include "columnar/internal.h"
#include "../session.h"

#include "../wirelog-internal.h"

#include <errno.h>
#ifndef _MSC_VER
#include <stdatomic.h>
#endif
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#define ARR_HEAD_ROW(value) ((uint32_t)((value)&UINT64_C(0xFFFFFFFF)))
#define ARR_HEAD_GENERATION(value) ((uint32_t)((value) >> 32))
#define ARR_MAKE_HEAD(generation, row) \
        (((uint64_t)(generation) << 32) | (uint64_t)(row))

static void diff_entry_reset(col_diff_arr_entry_t *entry);

static int
wl_columnar_arrangement_diff_admission_error(
    wl_columnar_memory_admission_status_t status)
{
    return status == WL_COLUMNAR_MEMORY_ADMISSION_DENIED ? ENOSPC
        : status == WL_COLUMNAR_MEMORY_ADMISSION_OVERFLOW ? EOVERFLOW
        : status == WL_COLUMNAR_MEMORY_ADMISSION_INVALID ? EINVAL : ENOMEM;
}

/* ======================================================================== */
/* Arrangement Layer (Phase 3C)                                             */
/* ======================================================================== */

/*
 * arr_hash_key: legacy FNV-1a hash over key columns of a single row.
 *
 * This is the untyped arrangement API.  The 32-bit arithmetic is the
 * low-32 projection of the historical 64-bit FNV-1a chain: the low 32 bits
 * of its basis and prime are 0x84222325 and 435 respectively.
 * nbuckets MUST be a power of 2.
 */
static uint32_t
arr_hash_key(const int64_t *row, const uint32_t *key_cols, uint32_t key_count,
    uint32_t nbuckets)
{
    uint32_t h = (uint32_t)14695981039346656037ULL;
    for (uint32_t k = 0; k < key_count; k++) {
        uint64_t v = (uint64_t)row[key_cols[k]];
        for (uint32_t b = 0; b < sizeof(v); b++) {
            h ^= (uint32_t)(v & 0xffu);
            h *= 435u;
            v >>= 8;
        }
    }
    return h & (nbuckets - 1u);
}

static uint32_t
arr_hash_key_typed(const col_rel_t *rel, const int64_t *row,
    const uint32_t *key_cols, uint32_t key_count, uint32_t nbuckets)
{
    uint32_t h = (uint32_t)14695981039346656037ULL;
    for (uint32_t k = 0; k < key_count; k++) {
        uint64_t v = wl_columnar_value_key(rel, key_cols[k],
                row[key_cols[k]]);
        for (uint32_t b = 0; b < 8u; b++) {
            h ^= (uint32_t)(v & 0xffu);
            h *= 435u;
            v >>= 8;
        }
    }
    return h & (nbuckets - 1u);
}

/*
 * arr_hash_rows_batch:
 * Hash a contiguous run of rows in one call, for the arrangement build.
 *
 * Returns the low-32 value of the same legacy FNV-1a chain as arr_hash_key(),
 * after applying the typed value-key canonicalization used by
 * arr_hash_key_typed().  Typed arrangement probes must use
 * col_arrangement_find_first_typed(), so build and probe canonicalize keys
 * identically.  Callers apply `& (nbuckets - 1)` themselves.
 */
void
arr_hash_rows_batch(const col_rel_t *rel, uint32_t row_begin, uint32_t row_end,
    const uint32_t *key_cols, uint32_t key_count, uint32_t *out_hashes)
{
    if (row_begin >= row_end)
        return;

    const uint32_t n = row_end - row_begin;
    /* Keep one scalar implementation as the canonical typed path.  In
     * particular, use the low-32 legacy constants rather than the ordinary
     * 32-bit FNV constants: the arrangement contract is the low 32 bits of
     * the historical 64-bit chain. */
    for (uint32_t r = 0; r < n; r++) {
        uint32_t h = (uint32_t)14695981039346656037ULL;
        for (uint32_t k = 0; k < key_count; k++) {
            uint64_t v = wl_columnar_value_key(rel, key_cols[k],
                    rel->columns[key_cols[k]][row_begin + r]);
            for (uint32_t b = 0; b < 8u; b++) {
                h ^= (uint32_t)(v & 0xffu);
                h *= 435u;
                v >>= 8;
            }
        }
        out_hashes[r] = h;
    }
}

/*
 * arr_index_rows:
 * Hash rows [@begin, @nrows) in batches and prepend each to its bucket chain.
 *
 * Chains use a UINT32_MAX empty sentinel and store the row index in the low
 * half of a tagged bucket head.
 * Rows are inserted in ascending order exactly as the per-row loop did, so
 * chain order is preserved bucket for bucket.
 *
 * The scratch tile is on the stack (ARR_HASH_TILE * 4 bytes), so this adds no
 * allocation and no failure path to the arrangement build.
 */
static void
arr_index_rows(col_arrangement_t *arr, const col_rel_t *rel, uint32_t begin,
    uint32_t nrows, uint32_t nbuckets)
{
    uint32_t scratch[ARR_HASH_TILE];

    for (uint32_t base = begin; base < nrows;) {
        uint32_t chunk = nrows - base;
        if (chunk > ARR_HASH_TILE)
            chunk = ARR_HASH_TILE;

        arr_hash_rows_batch(rel, base, base + chunk, arr->key_cols,
            arr->key_count, scratch);

        for (uint32_t j = 0; j < chunk; j++) {
            uint32_t row = base + j;
            uint32_t bucket = scratch[j] & (nbuckets - 1);
            uint64_t head = arr->ht_head[bucket];
            if (ARR_HEAD_GENERATION(head) != arr->generation)
                head = ARR_MAKE_HEAD(arr->generation, UINT32_MAX);
            arr->ht_next[row] = ARR_HEAD_ROW(head);
            arr->ht_head[bucket] = ARR_MAKE_HEAD(arr->generation, row);
        }

        /* Advance by the clamped chunk so base cannot wrap past UINT32_MAX. */
        base += chunk;
    }
}

static bool
arr_key_cols_valid(const col_rel_t *rel, const uint32_t *key_cols,
    uint32_t key_count)
{
    if (!rel || !key_cols || key_count == 0)
        return false;
    for (uint32_t k = 0; k < key_count; k++) {
        if (key_cols[k] >= rel->ncols)
            return false;
    }
    return true;
}

/*
 * Round n up to the next power of 2; minimum 16.
 *
 * Returns 0 -- not a saturated value -- for every n above 0x80000000: the
 * smear fills to 0xFFFFFFFF and `n + 1u` wraps.  Callers must reject that
 * themselves; both in this file do, below.  The byte-identical
 * wl_columnar_filter_next_pow2 in filter.c has the same return and more
 * callers.  See follow-up issue #1192 for the remaining queue-capacity
 * arithmetic paths.
 */
static uint32_t
arr_next_pow2(uint32_t n)
{
    if (n < 16u)
        return 16u;
    n--;
    n |= n >> 1;
    n |= n >> 2;
    n |= n >> 4;
    n |= n >> 8;
    n |= n >> 16;
    return n + 1u;
}

static bool
arr_memory_bytes(const col_arrangement_t *arr, size_t *out)
{
    size_t head_bytes = (size_t)arr->nbuckets * sizeof(uint64_t);
    size_t next_bytes = (size_t)arr->ht_cap * sizeof(uint32_t);
    if ((arr->nbuckets != 0
        && head_bytes / sizeof(uint64_t) != arr->nbuckets)
        || (arr->ht_cap != 0
        && next_bytes / sizeof(uint32_t) != arr->ht_cap)
        || head_bytes > SIZE_MAX - next_bytes)
        return false;
    *out = head_bytes + next_bytes;
    return true;
}

/*
 * arr_free_contents: free hash table arrays only.
 * key_cols is NOT freed here — it is always owned by the registry entry
 * (col_arr_entry_t.key_cols) and freed separately in col_session_destroy.
 */
/*
 * arr_ledger_bytes: current ht_head + ht_next footprint for accounting;
 * 0 when the size is not representable (arr_memory_bytes already rejects
 * such tables at build time).
 */
static uint64_t
arr_ledger_bytes(const col_arrangement_t *arr)
{
    size_t bytes = 0;
    if (!arr || !arr_memory_bytes(arr, &bytes))
        return 0;
    return (uint64_t)bytes;
}

#ifdef WL_SESSION_TEST_HOOKS
/* Serial test observation only; never changes admission or failure handling. */
void (*wl_columnar_arrangement_test_reserve_denied)(
    wl_columnar_memory_governor_t *, uint64_t, uint64_t);
#endif

static bool
arr_reserve_bytes(col_arrangement_t *arr, uint64_t bytes,
    wl_columnar_memory_reservation_t *pending)
{
    wl_columnar_memory_governor_t *governor;

    if (!arr || !pending || bytes == 0)
        return bytes == 0;
    governor = wl_columnar_memory_governor_ref_get(arr->memory_governor);
    if (!governor)
        return true;
    wl_columnar_memory_reservation_init(pending);
    bool admitted = wl_columnar_memory_reserve(governor, bytes, pending);
#ifdef WL_SESSION_TEST_HOOKS
    if (!admitted && wl_columnar_arrangement_test_reserve_denied)
        wl_columnar_arrangement_test_reserve_denied(governor, bytes,
            wl_columnar_memory_reserved(governor));
#endif
    if (!admitted || !wl_columnar_memory_commit(pending, arr)) {
        (void)wl_columnar_memory_release(pending);
        return false;
    }
    return true;
}

static bool
arr_publish_reservation(col_arrangement_t *arr,
    wl_columnar_memory_reservation_t *pending, uint64_t bytes)
{
    if (!arr || !arr->memory_governor)
        return true;
    if (bytes == arr->reserved_bytes) {
        return wl_columnar_memory_release(pending);
    }
    wl_columnar_memory_reservation_t previous;
    wl_columnar_memory_reservation_init(&previous);
    uint64_t old_state = atomic_load_explicit(&arr->reservation.state,
            memory_order_acquire);
    bool old_active = old_state == WL_COLUMNAR_MEMORY_RESERVATION_RESERVED
        || old_state == WL_COLUMNAR_MEMORY_RESERVATION_COMMITTED;
    if (old_active
        && !wl_columnar_memory_reservation_move(&previous,
        &arr->reservation)) {
        (void)wl_columnar_memory_release(pending);
        return false;
    }
    if (!wl_columnar_memory_reservation_move(&arr->reservation, pending)) {
        (void)wl_columnar_memory_release(pending);
        if (old_active)
            (void)wl_columnar_memory_reservation_move(&arr->reservation,
                &previous);
        return false;
    }
    if (old_active && !wl_columnar_memory_release(&previous)) {
        wl_columnar_memory_reservation_t replacement;
        wl_columnar_memory_reservation_init(&replacement);
        (void)wl_columnar_memory_reservation_move(&replacement,
            &arr->reservation);
        (void)wl_columnar_memory_reservation_move(&arr->reservation,
            &previous);
        (void)wl_columnar_memory_release(&replacement);
        return false;
    }
    arr->reserved_bytes = bytes;
    return true;
}

/* Registry entries embed non-copyable reservation tokens.  A flat-array
 * relocation must move each token deliberately; realloc would leave identity
 * pointing into the old array and lose accounting. */
static bool
arr_entry_relocate(col_arr_entry_t *dst, col_arr_entry_t *src)
{
    uint64_t state = atomic_load_explicit(&src->arr.reservation.state,
            memory_order_acquire);
    if (src->arr.reservation.identity != &src->arr.reservation)
        return false;
    memcpy(dst, src, sizeof(*dst));
    wl_columnar_memory_reservation_init(&dst->arr.reservation);
    dst->arr.key_cols = dst->key_cols;
    if (state == WL_COLUMNAR_MEMORY_RESERVATION_EMPTY
        || state == WL_COLUMNAR_MEMORY_RESERVATION_RELEASED)
        return true;
    if (state != WL_COLUMNAR_MEMORY_RESERVATION_RESERVED
        && state != WL_COLUMNAR_MEMORY_RESERVATION_COMMITTED)
        return false;
    if (!wl_columnar_memory_reservation_move(&dst->arr.reservation,
        &src->arr.reservation))
        return false;
    state = atomic_load_explicit(&dst->arr.reservation.state,
            memory_order_acquire);
    if ((state == WL_COLUMNAR_MEMORY_RESERVATION_RESERVED
        || state == WL_COLUMNAR_MEMORY_RESERVATION_COMMITTED)
        && !wl_columnar_memory_transfer(&dst->arr.reservation, &dst->arr)) {
        (void)wl_columnar_memory_reservation_move(
            &src->arr.reservation, &dst->arr.reservation);
        return false;
    }
    return true;
}

static bool
filt_arr_entry_relocate(col_filt_arr_entry_t *dst, col_filt_arr_entry_t *src)
{
    uint64_t state = atomic_load_explicit(&src->arr.reservation.state,
            memory_order_acquire);
    if (src->arr.reservation.identity != &src->arr.reservation)
        return false;
    memcpy(dst, src, sizeof(*dst));
    wl_columnar_memory_reservation_init(&dst->arr.reservation);
    dst->arr.key_cols = dst->key_cols;
    if (state == WL_COLUMNAR_MEMORY_RESERVATION_EMPTY
        || state == WL_COLUMNAR_MEMORY_RESERVATION_RELEASED)
        return true;
    if (state != WL_COLUMNAR_MEMORY_RESERVATION_RESERVED
        && state != WL_COLUMNAR_MEMORY_RESERVATION_COMMITTED)
        return false;
    if (!wl_columnar_memory_reservation_move(&dst->arr.reservation,
        &src->arr.reservation))
        return false;
    state = atomic_load_explicit(&dst->arr.reservation.state,
            memory_order_acquire);
    if ((state == WL_COLUMNAR_MEMORY_RESERVATION_RESERVED
        || state == WL_COLUMNAR_MEMORY_RESERVATION_COMMITTED)
        && !wl_columnar_memory_transfer(&dst->arr.reservation, &dst->arr)) {
        (void)wl_columnar_memory_reservation_move(
            &src->arr.reservation, &dst->arr.reservation);
        return false;
    }
    return true;
}

static bool
arr_entries_grow(col_arr_entry_t **entries, uint32_t *capacity,
    uint32_t count, uint32_t new_capacity)
{
    col_arr_entry_t *old = *entries;
    col_arr_entry_t *grown = (col_arr_entry_t *)calloc(new_capacity,
            sizeof(*grown));
    if (!grown)
        return false;
    for (uint32_t i = 0; i < count; i++) {
        if (!arr_entry_relocate(&grown[i], &old[i])) {
            for (uint32_t j = 0; j < i; j++) {
                if (wl_columnar_memory_reservation_move(
                        &old[j].arr.reservation,
                        &grown[j].arr.reservation))
                    (void)wl_columnar_memory_transfer(
                        &old[j].arr.reservation, &old[j].arr);
            }
            free(grown);
            return false;
        }
    }
    free(old);
    *entries = grown;
    *capacity = new_capacity;
    return true;
}

static bool
filt_arr_entries_grow(col_filt_arr_entry_t **entries, uint32_t *capacity,
    uint32_t count, uint32_t new_capacity)
{
    col_filt_arr_entry_t *old = *entries;
    col_filt_arr_entry_t *grown = (col_filt_arr_entry_t *)calloc(new_capacity,
            sizeof(*grown));
    if (!grown)
        return false;
    for (uint32_t i = 0; i < count; i++) {
        if (!filt_arr_entry_relocate(&grown[i], &old[i])) {
            for (uint32_t j = 0; j < i; j++) {
                if (wl_columnar_memory_reservation_move(
                        &old[j].arr.reservation,
                        &grown[j].arr.reservation))
                    (void)wl_columnar_memory_transfer(
                        &old[j].arr.reservation, &old[j].arr);
            }
            free(grown);
            return false;
        }
    }
    free(old);
    *entries = grown;
    *capacity = new_capacity;
    return true;
}

/*
 * arr_ledger_sync: charge or credit the difference between @before and the
 * arrangement's current footprint under ARRANGEMENT (Issue #1380).
 */
static void
arr_ledger_sync(col_arrangement_t *arr, uint64_t before)
{
    if (!arr || !arr->ledger)
        return;
    uint64_t after = arr_ledger_bytes(arr);
    if (after > before)
        wl_mem_ledger_alloc(arr->ledger, WL_MEM_SUBSYS_ARRANGEMENT,
            after - before);
    else if (before > after)
        wl_mem_ledger_free(arr->ledger, WL_MEM_SUBSYS_ARRANGEMENT,
            before - after);
}

void
col_arr_attach_ledger(col_arrangement_t *arr, wl_mem_ledger_t *ledger)
{
    if (!arr || arr->ledger || !ledger)
        return;
    arr->ledger = ledger;
    arr_ledger_sync(arr, 0);
}

void
col_arr_attach_memory_governor(col_arrangement_t *arr,
    wl_columnar_memory_governor_ref_t *memory_governor)
{
    if (!arr || arr->memory_governor || !memory_governor)
        return;
    arr->memory_governor = memory_governor;
    wl_columnar_memory_governor_ref_retain(memory_governor);
}

void
col_arr_detach_memory_governor(col_arrangement_t *arr)
{
    if (!arr)
        return;
    (void)wl_columnar_memory_release(&arr->reservation);
    arr->reserved_bytes = 0;
    wl_columnar_memory_governor_ref_release(arr->memory_governor);
    arr->memory_governor = NULL;
}

void
arr_free_contents(col_arrangement_t *arr)
{
    if (!arr)
        return;
    if (arr->ledger) {
        uint64_t bytes = arr_ledger_bytes(arr);
        if (bytes > 0)
            wl_mem_ledger_free(arr->ledger, WL_MEM_SUBSYS_ARRANGEMENT,
                bytes);
    }
    free(arr->ht_head);
    free(arr->ht_next);
    (void)wl_columnar_memory_release(&arr->reservation);
    arr->reserved_bytes = 0;
    arr->ht_head = NULL;
    arr->ht_next = NULL;
    arr->nbuckets = 0;
    arr->ht_cap = 0;
    arr->indexed_rows = 0;
    arr->generation = 0;
}

/* A primary registry entry is unbuilt exactly when its buffers are freed
 * (arr_free_contents zeroes nbuckets) or its source token was cleared by
 * invalidation, deferred release or eviction (Issue #1500).  A built empty
 * index (16 buckets, no chain array, fresh token) is not unbuilt: it is
 * handed out as is, leased or not.  indexed_rows == 0 is therefore no
 * longer the primary registry's "unbuilt" marker; the delta, filtered,
 * sorted and differential arrangements keep it as theirs. */
static inline bool
arr_entry_unbuilt(const col_arr_entry_t *e)
{
    return e->arr.nbuckets == 0
           || !wl_columnar_relation_snapshot_valid(e->source_snapshot);
}

static inline void
arr_entry_mark_unbuilt(col_arr_entry_t *e)
{
    e->arr.indexed_rows = 0;
    e->source_snapshot = (col_relation_snapshot_t){ 0, 0, 0 };
}

/**
 * col_arr_entry_clone - Deep-copy one arrangement registry entry (#260).
 *
 * Only rel_name and key_cols are copied; hash storage is built lazily.
 * arr.key_cols is set to the new entry's key_cols (shared alias,
 * not a separate allocation — matches arrangement.c creation convention).
 * Returns 0 on success; dst is memset-zeroed before returning on failure.
 */
static int
col_arr_entry_clone(const col_arr_entry_t *src, col_arr_entry_t *dst,
    wl_columnar_memory_governor_ref_t *memory_governor)
{
    memset(dst, 0, sizeof(*dst));

    /* A registry slot may carry no name or keys (defence in depth, #1515);
     * it clones to an equally empty slot. */
    dst->rel_name = src->rel_name ? wl_strdup(src->rel_name) : NULL;
    if (src->rel_name && !dst->rel_name)
        return ENOMEM;

    if (src->key_count > 0 && src->key_cols) {
        dst->key_cols = (uint32_t *)malloc(src->key_count * sizeof(uint32_t));
        if (!dst->key_cols) {
            free(dst->rel_name);
            memset(dst, 0, sizeof(*dst));
            return ENOMEM;
        }
        memcpy(dst->key_cols, src->key_cols, src->key_count * sizeof(uint32_t));
    }
    dst->key_count = src->key_count;

    /* arr.key_cols is a shared alias of entry.key_cols (not separately owned).
    * Mirrors the convention in col_session_get_arrangement (arrangement.c). */
    dst->arr.key_cols = dst->key_cols;
    dst->arr.key_count = src->arr.key_count;
    /* Only schema metadata crosses into the worker. Storage, progress,
     * freshness and byte accounting stay zero until its first rebuild. */
    wl_columnar_memory_reservation_init(&dst->arr.reservation);
    col_arr_attach_memory_governor(&dst->arr, memory_governor);
    dst->lru_clock = src->lru_clock;
    return 0;
}

/**
 * col_arr_entries_clone - Deep-copy an arrangement registry array (#260).
 *
 * Creates an independent copy of `count` entries for a K-fusion worker.
 * On success, *out_entries owns all allocations and *out_cap equals count.
 * On failure, *out_entries is NULL.
 */
int
col_arr_entries_clone(const col_arr_entry_t *src, uint32_t count,
    col_arr_entry_t **out_entries, uint32_t *out_cap,
    wl_columnar_memory_governor_ref_t *memory_governor)
{
    *out_entries = NULL;
    *out_cap = 0;

    if (count == 0)
        return 0;

    col_arr_entry_t *cloned
        = (col_arr_entry_t *)calloc(count, sizeof(col_arr_entry_t));
    if (!cloned)
        return ENOMEM;

    for (uint32_t i = 0; i < count; i++) {
        int clone_rc = col_arr_entry_clone(&src[i], &cloned[i],
                memory_governor);
        if (clone_rc != 0) {
            for (uint32_t j = 0; j < i; j++) {
                free(cloned[j].rel_name);
                free(cloned[j].key_cols);
                arr_free_contents(&cloned[j].arr);
                col_arr_detach_memory_governor(&cloned[j].arr);
            }
            free(cloned);
            return clone_rc;
        }
    }

    *out_entries = cloned;
    *out_cap = count;
    return 0;
}

/* Full rebuild: index all nrows rows in rel into arr. */
static int
arr_build_full_impl(col_arrangement_t *arr, const col_rel_t *rel)
{
    uint32_t nrows = rel->nrows;
    uint32_t nbuckets;

    /* Keep the load-factor multiplication representable before sizing either
     * the bucket table or its row chains. */
    if (nrows > UINT32_MAX / 2u)
        return ENOMEM;
    nbuckets = arr_next_pow2(nrows > 0 ? nrows * 2u : 16u);

    /*
     * arr_next_pow2 returns 0 above 0x80000000, so nbuckets is 0 for nrows
     * in [0x40000001, 0x7FFFFFFF] -- 1,073,741,823 row counts. A zero value
     * would pass the "size changed" test below against a zeroed arrangement, skip
     * the allocation, and leave arr_index_rows to load ht_head[hash & ~0u]
     * through a NULL pointer.
     *
     * Test the bucket count, not the row count.  Beyond being this file's
     * own invalid-arrangement predicate -- col_arrangement_find_first uses
     * `arr->nbuckets == 0`, where `< 16u` would invent a second and
     * unstated minimum -- it is the form the analyzer can use.  It clears
     * the memset below when non-zero-ness is established by a test on the
     * value flowing into it, or on its producer's output, and not when the
     * test is on the producer's input domain.  So the same guard written
     * against nrows here still reports the diagnostic, as does making
     * arr_next_pow2 saturate by rejecting its input; a saturation applied
     * after the smear, which constrains what it returns, does clear it.
     * A primitive-only fix was available; this one is preferred because it
     * rejects the relation rather than silently resizing it.
     *
     * Counts above UINT32_MAX / 2 are refused before the load-factor
     * multiplication can wrap and undersize the bucket or row-chain arrays.
     * This full-build path is used whenever a cache index is stale or
     * incomplete; there is no separate partial-index sizing path.
     *
     * ENOMEM is reused deliberately: the relation is unrepresentable rather
     * than out of memory, and EOVERFLOW would say so.  It is not that
     * EOVERFLOW is unavailable -- join.c, which consumes these
     * arrangements, returns it as rc=84 in nine places. It is that all
     * call sites of this function discard the value and collapse to NULL,
     * so the distinction could never reach a caller.
     */
    if (nbuckets == 0)
        return ENOMEM;

    uint64_t *new_head = NULL;
    uint32_t *new_next = NULL;
    uint32_t new_cap = arr->ht_cap;
    size_t prospective_head_bytes;
    size_t prospective_next_bytes;
    uint64_t prospective_bytes;
    wl_columnar_memory_reservation_t pending;
    bool pending_valid = false;

    /* Prepare every potentially failing allocation before publishing any
     * part of the new arrangement.  This keeps a failed rebuild usable. */
    if (nbuckets != arr->nbuckets) {
        size_t head_bytes = (size_t)nbuckets * sizeof(uint64_t);
        if (nbuckets != 0 && head_bytes / sizeof(uint64_t) != nbuckets)
            return ENOMEM;
    }
    /* Grow chain array if needed. */
    if (nrows > arr->ht_cap) {
        uint32_t doubled = arr->ht_cap > UINT32_MAX / 2u
            ? UINT32_MAX : arr->ht_cap * 2u;
        new_cap = nrows > doubled ? nrows : doubled;
        if (new_cap < 16u)
            new_cap = 16u;
        size_t next_bytes = (size_t)new_cap * sizeof(uint32_t);
        if (new_cap != 0 && next_bytes / sizeof(uint32_t) != new_cap) {
            free(new_head);
            return ENOMEM;
        }
    }

    prospective_head_bytes = (size_t)nbuckets * sizeof(uint64_t);
    prospective_next_bytes = (size_t)new_cap * sizeof(uint32_t);
    if ((nbuckets != 0
        && prospective_head_bytes / sizeof(uint64_t) != nbuckets)
        || (new_cap != 0
        && prospective_next_bytes / sizeof(uint32_t) != new_cap)
        || prospective_head_bytes > SIZE_MAX - prospective_next_bytes) {
        free(new_head);
        return ENOMEM;
    }
    prospective_bytes = (uint64_t)(prospective_head_bytes
        + prospective_next_bytes);
    if (nbuckets != arr->nbuckets || new_cap != arr->ht_cap) {
        if (!arr_reserve_bytes(arr, prospective_bytes, &pending)) {
            free(new_head);
            return ENOMEM;
        }
        pending_valid = arr->memory_governor != NULL;
    }
    if (nbuckets != arr->nbuckets) {
        new_head = (uint64_t *)malloc(prospective_head_bytes);
        if (!new_head) {
            if (pending_valid)
                (void)wl_columnar_memory_release(&pending);
            return ENOMEM;
        }
        /* Zero has generation zero, which cannot match a live generation. */
        memset(new_head, 0, prospective_head_bytes);
    }
    if (new_cap != arr->ht_cap) {
        size_t next_bytes = prospective_next_bytes;
        new_next = (uint32_t *)malloc(next_bytes);
        if (!new_next) {
            free(new_head);
            if (pending_valid)
                (void)wl_columnar_memory_release(&pending);
            return ENOMEM;
        }
    }

    if (new_head) {
        free(arr->ht_head);
        arr->ht_head = new_head;
        arr->nbuckets = nbuckets;
    }
    if (new_next) {
        free(arr->ht_next);
        arr->ht_next = new_next;
        arr->ht_cap = new_cap;
    }
    if (pending_valid
        && !arr_publish_reservation(arr, &pending, prospective_bytes)) {
        arr_free_contents(arr);
        return ENOMEM;
    }

    /* Start a new epoch.  Only wraparound needs a full clear; normal rebuilds
     * lazily replace each bucket head as that bucket receives its first row. */
    if (arr->generation == UINT32_MAX) {
        memset(arr->ht_head, 0, nbuckets * sizeof(uint64_t));
        arr->generation = 1;
    } else {
        arr->generation++;
        if (arr->generation == 0)
            arr->generation = 1;
    }

    arr_index_rows(arr, rel, 0, nrows, nbuckets);
    arr->indexed_rows = nrows;
    return 0;
}

/* #2201: the bytes arr_build_full_impl allocates when it builds a zeroed
 * arrangement over @nrows rows -- the bucket heads, plus a row chain of
 * max(nrows, 16) entries when there is any row -- or EOVERFLOW for a row
 * count it refuses. */
int
col_arrangement_owned_bytes(uint32_t nrows, uint64_t *bytes)
{
    uint32_t nbuckets;
    uint32_t cap;

    if (!bytes)
        return EINVAL;
    *bytes = 0;
    if (nrows > UINT32_MAX / 2u)
        return EOVERFLOW;
    nbuckets = arr_next_pow2(nrows > 0 ? nrows * 2u : 16u);
    if (nbuckets == 0)
        return EOVERFLOW;
    cap = nrows == 0 ? 0u : nrows < 16u ? 16u : nrows;
    *bytes = (uint64_t)nbuckets * sizeof(uint64_t)
        + (uint64_t)cap * sizeof(uint32_t);
    return 0;
}

int
col_arrangement_build_owned(col_arrangement_t *arr, const col_rel_t *rel,
    uint32_t *key_cols, uint32_t key_count)
{
    uint64_t expected = 0;
    int rc;

    if (!arr || arr->ht_head || arr->ht_next || arr->nbuckets
        || arr->ht_cap || arr->ledger || arr->memory_governor
        || !arr_key_cols_valid(rel, key_cols, key_count))
        return EINVAL;
    rc = col_arrangement_owned_bytes(rel->nrows, &expected);
    if (rc != 0)
        return rc;
    arr->key_cols = key_cols;
    arr->key_count = key_count;
    rc = arr_build_full_impl(arr, rel);
    if (rc != 0) {
        arr_free_contents(arr);
        return rc;
    }
    /* The caller admitted @expected bytes before the build; a build that
     * allocated anything else would leave the admission wrong. */
    if (arr_ledger_bytes(arr) != expected) {
        arr_free_contents(arr);
        return EINVAL;
    }
    return 0;
}

void
col_arrangement_owned_release(col_arrangement_t *arr)
{
    arr_free_contents(arr);
}

/* Ledger-aware wrapper: the build may free and reallocate ht_head/ht_next
 * on several paths, so the charge is reconciled once from the before/after
 * footprint instead of at each malloc (Issue #1380). */
static int
arr_build_full(col_arrangement_t *arr, const col_rel_t *rel)
{
    uint64_t before = arr->ledger ? arr_ledger_bytes(arr) : 0;
    int rc = arr_build_full_impl(arr, rel);
    arr_ledger_sync(arr, before);
    return rc;
}

/* ======================================================================== */
/* Arrangement Cache LRU Eviction (Issue #216)                              */
/* ======================================================================== */

/*
 * col_arr_cache_evict_lru: evict arrangement cache entries until arr_total_bytes
 * drops below target_bytes, or until no more evictable entries remain.
 *
 * Priority:
 *   1. unbuilt entries (token cleared by invalidation) that still hold
 *      buffers: nothing readable is lost
 *   2. smallest lru_clock (least recently used)
 *
 * Eviction is a tombstone: arr_free_contents clears ht_head/ht_next and the
 * entry's source token is cleared, so the entry reads as unbuilt.  The slot
 * (rel_name, key_cols) is retained so the next access can rebuild without
 * re-allocating the entry.
 */
static void
col_arr_cache_evict_lru(wl_col_session_t *cs, size_t target_bytes)
{
    /* Keep evicting until we meet the target or have nothing left to evict. */
    for (;;) {
        if (cs->arr_total_bytes <= target_bytes)
            break;

        /* Find the best eviction candidate. */
        int victim = -1;
        uint64_t min_clock = UINT64_MAX;

        for (uint32_t i = 0; i < cs->arr_count; i++) {
            col_arr_entry_t *e = &cs->arr_entries[i];
            if (e->mem_bytes == 0)
                continue; /* already tombstoned, nothing to free */
            if (e->pin_count > 0) {
                e->evict_deferred = true;
                continue;
            }

            /* Prefer invalidated (unbuilt) entries first. */
            if (arr_entry_unbuilt(e)) {
                victim = (int)i;
                break;
            }

            if (e->lru_clock < min_clock) {
                min_clock = e->lru_clock;
                victim = (int)i;
            }
        }

        if (victim < 0)
            break; /* nothing evictable */

        col_arr_entry_t *e = &cs->arr_entries[victim];
        cs->arr_total_bytes -= e->mem_bytes;
        arr_free_contents(&e->arr);
        arr_entry_mark_unbuilt(e);
        e->mem_bytes = 0;
        e->evict_deferred = false;
    }
}

static col_arr_entry_t *
col_arr_entry_for_arr(wl_col_session_t *cs, const col_arrangement_t *arr)
{
    if (!cs || !arr)
        return NULL;
    for (uint32_t i = 0; i < cs->arr_count; i++) {
        if (&cs->arr_entries[i].arr == arr)
            return &cs->arr_entries[i];
    }
    return NULL;
}

/* ======================================================================== */
/* Arrangement Accessors (Phase 3C)                                         */
/* ======================================================================== */

static bool
col_arr_entry_key_match(const col_arr_entry_t *e, const char *rel_name,
    const uint32_t *key_cols, uint32_t key_count)
{
    if (!e || !rel_name || !key_cols || e->key_count != key_count
        || !e->rel_name || strcmp(e->rel_name, rel_name) != 0)
        return false;
    for (uint32_t k = 0; k < key_count; k++) {
        if (e->key_cols[k] != key_cols[k])
            return false;
    }
    return true;
}

static int
col_session_get_arrangement_for_source(wl_col_session_t *cs, col_rel_t *rel,
    const char *rel_name, const uint32_t *key_cols, uint32_t key_count,
    col_arrangement_t **out_arr)
{
    if (!cs || !rel || !rel_name || !key_cols || key_count == 0 || !out_arr)
        return EINVAL;
    *out_arr = NULL;
    if (!arr_key_cols_valid(rel, key_cols, key_count))
        return ENOENT;

    /* Search registry for matching (rel_name, key_cols) entry. */
    for (uint32_t i = 0; i < cs->arr_count; i++) {
        col_arr_entry_t *e = &cs->arr_entries[i];
        if (!col_arr_entry_key_match(e, rel_name, key_cols, key_count))
            continue;

        /* A token mismatch invalidates the complete index. */
        bool snapshot_match = wl_columnar_relation_snapshot_equal(
            e->source_snapshot, wl_columnar_relation_snapshot(rel));
        /* Even a same-capacity rebuild rewrites bucket generations/chains.
         * Keep every index mutation behind the last reader's release.  A
         * built empty index (Issue #1500) is fresh and is returned below;
         * the unbuilt term mirrors the rebuild clause for symmetry, since
         * no path frees a leased entry's buffers. */
        if (e->pin_count > 0
            && (!snapshot_match || arr_entry_unbuilt(e)
            || e->arr.indexed_rows != rel->nrows
            || e->rebuild_deferred)) {
            e->rebuild_deferred = true;
            return EBUSY;
        }
        if (!snapshot_match || arr_entry_unbuilt(e)
            || e->arr.indexed_rows != rel->nrows) {
            /* Deduct stale bytes before rebuild; restore on failure. */
            cs->arr_total_bytes -= e->mem_bytes;
            if (arr_build_full(&e->arr, rel) != 0) {
                cs->arr_total_bytes += e->mem_bytes;
                return ENOMEM;
            }
            if (!arr_memory_bytes(&e->arr, &e->mem_bytes)) {
                arr_free_contents(&e->arr);
                arr_entry_mark_unbuilt(e);
                e->mem_bytes = 0;
                return ENOMEM;
            }
            cs->arr_total_bytes += e->mem_bytes;
            e->source_snapshot = wl_columnar_relation_snapshot(rel);
        }
        /* Bump LRU clock on every access. */
        e->lru_clock = ++cs->arr_clock;
        *out_arr = &e->arr;
        return 0;
    }

    /* Not found: evict if count or byte limits exceeded. */
    if (cs->arr_count >= COL_ARR_CACHE_MAX
        || cs->arr_total_bytes >= cs->arr_cache_limit_bytes) {
        /* Target: drop to 75% of limit to amortize eviction overhead. */
        size_t target = (cs->arr_cache_limit_bytes / 4u) * 3u;
        col_arr_cache_evict_lru(cs, target);
    }

    /* Prefer reusing a tombstone slot to keep arr_count bounded at
     * COL_ARR_CACHE_MAX.  A tombstone has mem_bytes == 0 (hash tables
     * freed; a build never yields zero bytes); rel_name/key_cols are still
     * valid and must be replaced below. */
    uint32_t slot = cs->arr_count; /* default: append */
    for (uint32_t i = 0; i < cs->arr_count; i++) {
        if (cs->arr_entries[i].mem_bytes == 0
            && cs->arr_entries[i].pin_count == 0) {
            slot = i;
            break;
        }
    }

    const bool appended = slot == cs->arr_count;

    if (appended && cs->arr_count >= cs->arr_cap) {
        /* No tombstone available: grow the registry.  A lease contains
         * pointers into this flat registry.  Do not move it underneath an
         * active borrower; callers can fall back to an ephemeral
         * arrangement until the lease is released. */
        for (uint32_t i = 0; i < cs->arr_count; i++) {
            if (cs->arr_entries[i].pin_count > 0)
                return EBUSY;
        }
        uint32_t new_cap = cs->arr_cap ? cs->arr_cap * 2u : 8u;
        if (!arr_entries_grow(&cs->arr_entries, &cs->arr_cap,
            cs->arr_count, new_cap))
            return ENOMEM;
    }

    /* Issue #1515: take every allocation that can fail before disturbing
     * the registry, so a failure leaves an appended count untouched and a
     * reused tombstone exactly as it was. */
    char *new_name = wl_strdup(rel_name);
    if (!new_name)
        return ENOMEM;
    uint32_t *new_keys = (uint32_t *)malloc(key_count * sizeof(uint32_t));
    if (!new_keys) {
        free(new_name);
        return ENOMEM;
    }

    if (appended) {
        cs->arr_count++;
    } else {
        /* Reuse tombstone: free its old ownership before overwriting. */
        free(cs->arr_entries[slot].rel_name);
        free(cs->arr_entries[slot].key_cols);
        col_arr_detach_memory_governor(&cs->arr_entries[slot].arr);
    }

    col_arr_entry_t *e = &cs->arr_entries[slot];
    memset(e, 0, sizeof(*e));
    wl_columnar_memory_reservation_init(&e->arr.reservation);
    e->rel_name = new_name;
    e->key_cols = new_keys;
    memcpy(e->key_cols, key_cols, key_count * sizeof(uint32_t));
    e->key_count = key_count;
    e->arr.key_cols = e->key_cols; /* shared view; key_cols owned by entry */
    e->arr.key_count = key_count;
    e->arr.ledger = &cs->mem_ledger; /* Issue #1380: ARRANGEMENT accounting */
    col_arr_attach_memory_governor(&e->arr, cs->memory_governor);

    /* Initial build. */
    if (arr_build_full(&e->arr, rel) != 0
        || !arr_memory_bytes(&e->arr, &e->mem_bytes)) {
        arr_free_contents(&e->arr);
        e->mem_bytes = 0;
        if (appended) {
            col_arr_detach_memory_governor(&e->arr);
            free(e->rel_name);
            free(e->key_cols);
            memset(e, 0, sizeof(*e));
            cs->arr_count--; /* roll back append */
        } else {
            /* Issue #1515: a reused slot stays a well-formed tombstone
             * keyed on the new (rel_name, key_cols), shaped exactly like an
             * evicted entry: name, keys, ledger and the attached governor
             * remain, and an invalid token forces a rebuild on the next
             * hit.  Every registry scan keeps working and the next miss
             * can reuse the slot again. */
            e->source_snapshot = wl_columnar_relation_snapshot(NULL);
        }
        return ENOMEM;
    }
    e->source_snapshot = wl_columnar_relation_snapshot(rel);
    cs->arr_total_bytes += e->mem_bytes;
    e->lru_clock = ++cs->arr_clock;
    *out_arr = &e->arr;
    return 0;
}

col_arrangement_t *
col_session_get_arrangement(wl_session_t *sess, const char *rel_name,
    const uint32_t *key_cols, uint32_t key_count)
{
    wl_col_session_t *cs;
    col_rel_t *rel = NULL;
    col_arrangement_t *arr = NULL;

    if (!sess || !rel_name || !key_cols || key_count == 0)
        return NULL;

    cs = COL_SESSION(sess);
    for (uint32_t i = 0; i < cs->nrels; i++) {
        if (cs->rels[i] && cs->rels[i]->name
            && strcmp(cs->rels[i]->name, rel_name) == 0) {
            rel = cs->rels[i];
            break;
        }
    }
    if (!rel)
        return NULL;
    if (col_session_get_arrangement_for_source(cs, rel, rel_name, key_cols,
        key_count, &arr)
        != 0)
        return NULL;
    return arr;
}

static int
col_arrangement_pin_entry(wl_col_session_t *session, col_arr_entry_t *entry,
    col_arrangement_t *arr, col_arrangement_pin_t *pin)
{
    if (!session || !entry || !arr || !pin || &entry->arr != arr)
        return EINVAL;
    memset(pin, 0, sizeof(*pin));
    if (entry->pin_count == UINT32_MAX)
        return EOVERFLOW;
    entry->pin_count++;
    pin->entry = entry;
    pin->arr = arr;
    pin->session = session;
    pin->active = true;
    return 0;
}

int
col_session_pin_existing_arrangement(wl_session_t *sess,
    const col_rel_t *source, const uint32_t *key_cols, uint32_t key_count,
    col_arrangement_pin_t *pin,
    wl_columnar_source_access_reader_t *source_reader)
{
    if (pin)
        memset(pin, 0, sizeof(*pin));
    if (source_reader)
        memset(source_reader, 0, sizeof(*source_reader));
    if (!sess || !source || !key_cols || !key_count || !pin || !source_reader)
        return EINVAL;

    int rc = col_rel_source_reader_acquire(source, source_reader);
    if (rc)
        return rc;

    wl_col_session_t *session = COL_SESSION(sess);
    col_relation_snapshot_t snapshot = wl_columnar_relation_snapshot(source);
    if (!source->name || !col_session_has_exact_relation(session, source,
        source->name) || !arr_key_cols_valid(source, key_cols, key_count)
        || !wl_columnar_relation_snapshot_valid(snapshot)) {
        rc = EBUSY;
        goto failed;
    }

    col_arr_entry_t *entry = NULL;
    for (uint32_t i = 0; i < session->arr_count; i++) {
        col_arr_entry_t *candidate = &session->arr_entries[i];
        if (col_arr_entry_key_match(candidate, source->name, key_cols,
            key_count)) {
            entry = candidate;
            break;
        }
    }
    if (!entry) {
        rc = ENOENT;
        goto failed;
    }
    if (!wl_columnar_relation_snapshot_equal(entry->source_snapshot,
        snapshot) || arr_entry_unbuilt(entry)
        || entry->arr.indexed_rows != source->nrows
        || entry->rebuild_deferred) {
        rc = EBUSY;
        goto failed;
    }
    rc = col_arrangement_pin_entry(session, entry, &entry->arr, pin);
    if (rc)
        goto failed;

    /* The source reader freezes the storage while the exact entry is pinned.
     * Recheck identity and snapshot after pinning before handing either lease
     * to a long-lived continuation. */
    if (!col_session_has_exact_relation(session, source, entry->rel_name)
        || col_arr_entry_for_arr(session, &entry->arr) != entry
        || !wl_columnar_relation_snapshot_equal(
            wl_columnar_relation_snapshot(source), snapshot)
        || !wl_columnar_relation_snapshot_equal(entry->source_snapshot,
        snapshot)) {
        rc = EBUSY;
        col_arrangement_pin_release(pin);
        goto failed;
    }
    return 0;

failed:
    (void)col_rel_source_reader_release(source_reader);
    return rc;
}

int
col_session_pin_arrangement(wl_session_t *sess, const char *rel_name,
    const uint32_t *key_cols, uint32_t key_count, col_arrangement_pin_t *pin)
{
    col_arrangement_t *arr;
    col_arr_entry_t *entry;

    if (!pin)
        return EINVAL;
    memset(pin, 0, sizeof(*pin));
    arr = col_session_get_arrangement(sess, rel_name, key_cols, key_count);
    if (!arr)
        return ENOMEM;
    entry = col_arr_entry_for_arr(COL_SESSION(sess), arr);
    if (!entry)
        return EINVAL;
    return col_arrangement_pin_entry(COL_SESSION(sess), entry, arr, pin);
}

bool
col_session_has_exact_relation(const wl_col_session_t *session,
    const col_rel_t *source, const char *name)
{
    if (!session || !source || !name)
        return false;
    for (uint32_t i = 0; i < session->nrels; i++) {
        const col_rel_t *candidate = session->rels[i];
        if (candidate && candidate->name
            && strcmp(candidate->name, name) == 0)
            return candidate == source;
    }
    return false;
}

static int
col_arrangement_probe_storage_owner_resolve(const col_rel_t *source,
    col_rel_t **out_owner, uint64_t *out_identity, uint64_t *out_generation)
{
    col_rel_t *owner = NULL;
    int rc;

    if (!source || !out_owner || !out_identity || !out_generation)
        return EINVAL;
    rc = col_rel_storage_owner_resolve(source, &owner);
    if (rc != 0)
        return rc;
    if (!owner || owner->storage_owner != owner
        || owner->storage_owner_identity != owner->relation_identity
        || owner->storage_owner_generation != owner->storage_generation
        || !wl_columnar_relation_generation_valid(
            owner->storage_owner_generation))
        return EINVAL;
    if (source->storage_owner != owner
        || source->storage_owner_identity != owner->relation_identity
        || source->storage_owner_generation != owner->storage_generation)
        return EBUSY;
    *out_owner = owner;
    *out_identity = owner->relation_identity;
    *out_generation = owner->storage_owner_generation;
    return 0;
}

int
col_session_acquire_arrangement_probe(wl_session_t *sess,
    col_arrangement_t *arr, const col_rel_t *source,
    col_arrangement_probe_t *probe)
{
    col_relation_snapshot_t snapshot;
    col_arr_entry_t *entry;
    col_rel_t *storage_owner = NULL;
    col_rel_t *post_storage_owner = NULL;
    wl_col_session_t *session;
    uint64_t storage_owner_identity = 0;
    uint64_t storage_owner_generation = 0;
    uint64_t post_storage_owner_identity = 0;
    uint64_t post_storage_owner_generation = 0;
    int rc;

    if (!sess || !arr || !source || !probe || probe->active
        || probe->identity != 0 || probe->arr || probe->source
        || probe->storage_owner || probe->storage_owner_identity != 0
        || probe->storage_owner_generation != 0
        || probe->arrangement_pin.active || probe->source_reader.owner)
        return EINVAL;
    session = COL_SESSION(sess);
    entry = col_arr_entry_for_arr(session, arr);
    snapshot = wl_columnar_relation_snapshot(source);
    if (!entry || !source->name || !entry->rel_name
        || strcmp(entry->rel_name, source->name) != 0)
        return EINVAL;
    if (!col_session_has_exact_relation(session, source, entry->rel_name)
        || !wl_columnar_relation_snapshot_valid(snapshot)
        || !wl_columnar_relation_snapshot_equal(entry->source_snapshot,
        snapshot) || arr_entry_unbuilt(entry) || entry->rebuild_deferred)
        return EBUSY;

    rc = col_arrangement_probe_storage_owner_resolve(source, &storage_owner,
            &storage_owner_identity, &storage_owner_generation);
    if (rc != 0)
        return rc;

    rc = col_rel_source_reader_acquire(source, &probe->source_reader);
    if (rc != 0)
        return rc;

    /* Admission freezes source storage, but identity and registry membership
     * are checked again so a future concurrent session registry cannot turn
     * this exact-source API back into a name-only lookup. */
    if (!col_session_has_exact_relation(session, source, entry->rel_name)
        || col_arr_entry_for_arr(session, arr) != entry
        || col_arrangement_probe_storage_owner_resolve(source,
        &post_storage_owner, &post_storage_owner_identity,
        &post_storage_owner_generation)
        != 0
        || post_storage_owner != storage_owner
        || post_storage_owner_identity != storage_owner_identity
        || post_storage_owner_generation != storage_owner_generation
        || !wl_columnar_relation_snapshot_equal(
            wl_columnar_relation_snapshot(source), snapshot)
        || !wl_columnar_relation_snapshot_equal(entry->source_snapshot,
        snapshot)) {
        rc = col_rel_source_reader_release(&probe->source_reader);
        return rc == 0 ? EBUSY : rc;
    }

    /* Pin the exact entry already validated under source admission.  Calling
     * the name-based getter here could rebuild, relocate, or otherwise mutate
     * registry state before a replacement race is rejected. */
    rc = col_arrangement_pin_entry(session, entry, arr,
            &probe->arrangement_pin);
    if (rc != 0) {
        int release_rc
            = col_rel_source_reader_release(&probe->source_reader);
        return release_rc == 0 ? rc : release_rc;
    }
    if (probe->arrangement_pin.arr != arr
        || probe->arrangement_pin.entry != entry
        || !col_session_has_exact_relation(session, source, entry->rel_name)
        || col_arrangement_probe_storage_owner_resolve(source,
        &post_storage_owner, &post_storage_owner_identity,
        &post_storage_owner_generation)
        != 0
        || post_storage_owner != storage_owner
        || post_storage_owner_identity != storage_owner_identity
        || post_storage_owner_generation != storage_owner_generation
        || !wl_columnar_relation_snapshot_equal(entry->source_snapshot,
        snapshot)) {
        col_arrangement_pin_release(&probe->arrangement_pin);
        rc = col_rel_source_reader_release(&probe->source_reader);
        return rc == 0 ? EBUSY : rc;
    }

    probe->arr = arr;
    probe->source = source;
    probe->source_snapshot = snapshot;
    probe->storage_owner = storage_owner;
    probe->storage_owner_identity = storage_owner_identity;
    probe->storage_owner_generation = storage_owner_generation;
    probe->identity = (uintptr_t)probe;
    probe->active = true;
    return 0;
}

int
col_session_acquire_primary_arrangement_probe(wl_session_t *sess,
    const col_rel_t *source, const uint32_t *key_cols, uint32_t key_count,
    col_arrangement_probe_t *probe)
{
    col_relation_snapshot_t snapshot;
    col_arrangement_t *arr = NULL;
    col_arr_entry_t *entry;
    col_rel_t *storage_owner = NULL;
    col_rel_t *post_storage_owner = NULL;
    wl_col_session_t *session;
    uint64_t storage_owner_identity = 0;
    uint64_t storage_owner_generation = 0;
    uint64_t post_storage_owner_identity = 0;
    uint64_t post_storage_owner_generation = 0;
    int rc;

    if (!sess || !source || !source->name || !key_cols || key_count == 0
        || !probe || probe->active || probe->identity != 0 || probe->arr
        || probe->source || probe->storage_owner
        || probe->storage_owner_identity != 0
        || probe->storage_owner_generation != 0
        || probe->arrangement_pin.active || probe->source_reader.owner)
        return EINVAL;
    session = COL_SESSION(sess);
    if (!col_session_has_exact_relation(session, source, source->name))
        return EBUSY;

    rc = col_arrangement_probe_storage_owner_resolve(source, &storage_owner,
            &storage_owner_identity, &storage_owner_generation);
    if (rc != 0)
        return rc;

    rc = col_rel_source_reader_acquire(source, &probe->source_reader);
    if (rc != 0)
        return rc;

    snapshot = wl_columnar_relation_snapshot(source);
    if (!wl_columnar_relation_snapshot_valid(snapshot)
        || !col_session_has_exact_relation(session, source, source->name)) {
        rc = col_rel_source_reader_release(&probe->source_reader);
        return rc == 0 ? EBUSY : rc;
    }

    rc = col_session_get_arrangement_for_source(session, (col_rel_t *)source,
            source->name, key_cols, key_count, &arr);
    if (rc != 0) {
        int release_rc = col_rel_source_reader_release(&probe->source_reader);
        return release_rc == 0 ? rc : release_rc;
    }
    entry = col_arr_entry_for_arr(session, arr);
    if (!entry) {
        rc = col_rel_source_reader_release(&probe->source_reader);
        return rc == 0 ? EINVAL : rc;
    }
    if (col_arrangement_probe_storage_owner_resolve(source,
        &post_storage_owner, &post_storage_owner_identity,
        &post_storage_owner_generation)
        != 0
        || post_storage_owner != storage_owner
        || post_storage_owner_identity != storage_owner_identity
        || post_storage_owner_generation != storage_owner_generation
        || !col_session_has_exact_relation(session, source, entry->rel_name)
        || !wl_columnar_relation_snapshot_equal(
            wl_columnar_relation_snapshot(source), snapshot)
        || !wl_columnar_relation_snapshot_equal(entry->source_snapshot,
        snapshot)) {
        rc = col_rel_source_reader_release(&probe->source_reader);
        return rc == 0 ? EBUSY : rc;
    }

    rc = col_arrangement_pin_entry(session, entry, arr,
            &probe->arrangement_pin);
    if (rc != 0) {
        int release_rc = col_rel_source_reader_release(&probe->source_reader);
        return release_rc == 0 ? rc : release_rc;
    }
    if (probe->arrangement_pin.arr != arr
        || probe->arrangement_pin.entry != entry
        || col_arrangement_probe_storage_owner_resolve(source,
        &post_storage_owner, &post_storage_owner_identity,
        &post_storage_owner_generation)
        != 0
        || post_storage_owner != storage_owner
        || post_storage_owner_identity != storage_owner_identity
        || post_storage_owner_generation != storage_owner_generation
        || !wl_columnar_relation_snapshot_equal(entry->source_snapshot,
        snapshot)) {
        col_arrangement_pin_release(&probe->arrangement_pin);
        rc = col_rel_source_reader_release(&probe->source_reader);
        return rc == 0 ? EBUSY : rc;
    }

    probe->arr = arr;
    probe->source = source;
    probe->source_snapshot = snapshot;
    probe->storage_owner = storage_owner;
    probe->storage_owner_identity = storage_owner_identity;
    probe->storage_owner_generation = storage_owner_generation;
    probe->identity = (uintptr_t)probe;
    probe->active = true;
    return 0;
}

void
col_arrangement_pin_release(col_arrangement_pin_t *pin)
{
    col_arr_entry_t *entry;
    wl_col_session_t *cs;
    bool evict_deferred;

    if (!pin || !pin->active || !pin->entry)
        return;
    entry = pin->entry;
    cs = pin->session;
    if (entry->pin_count > 0)
        entry->pin_count--;
    if (entry->pin_count == 0 && entry->rebuild_deferred) {
        /* Apply the deferred invalidation without rebuilding: the next
         * lookup sees an unbuilt entry and rebuilds lazily. */
        arr_entry_mark_unbuilt(entry);
        entry->rebuild_deferred = false;
    }
    evict_deferred = entry->pin_count == 0 && entry->evict_deferred;
    if (evict_deferred)
        entry->evict_deferred = false;
    memset(pin, 0, sizeof(*pin));
    if (evict_deferred && cs) {
        size_t target = (cs->arr_cache_limit_bytes / 4u) * 3u;
        col_arr_cache_evict_lru(cs, target);
    }
}

static int
col_arrangement_probe_release_ready(const col_arrangement_probe_t *probe);

int
col_arrangement_probe_release(col_arrangement_probe_t *probe)
{
    int rc;

    rc = col_arrangement_probe_release_ready(probe);
    if (rc != 0)
        return rc;
    col_arrangement_pin_release(&probe->arrangement_pin);
    rc = col_rel_source_reader_release(&probe->source_reader);
    if (rc != 0)
        return rc;
    memset(probe, 0, sizeof(*probe));
    return 0;
}

static int
col_arrangement_probe_release_ready(const col_arrangement_probe_t *probe)
{
    const wl_columnar_source_access_reader_t *reader;
    col_rel_t *storage_owner = NULL;
    uint64_t storage_owner_identity = 0;
    uint64_t storage_owner_generation = 0;

    if (!probe || !probe->active || probe->identity != (uintptr_t)probe
        || !probe->arr || !probe->source || !probe->storage_owner)
        return EINVAL;
    reader = &probe->source_reader;
    /* Validate every source-reader precondition before changing the index
     * pin.  The reader itself keeps the gate nonzero between this check and
     * release, so a successful precheck makes the two releases atomic with
     * respect to all supported token states. */
    if (col_arrangement_probe_storage_owner_resolve(probe->source,
        &storage_owner, &storage_owner_identity, &storage_owner_generation)
        != 0
        || storage_owner != probe->storage_owner
        || storage_owner_identity != probe->storage_owner_identity
        || storage_owner_generation != probe->storage_owner_generation
        || reader->owner != &storage_owner->source_access
        || reader->identity != (uintptr_t)reader || !reader->owner
        || (!reader->transferable
        && !wl_columnar_source_access_reader_thread_equal(reader))
        || (reader->transferable && reader->thread_valid)
        || !wl_columnar_source_access_gate_busy(reader->owner))
        return EINVAL;
    return 0;
}

void
col_arrangement_probe_bundle_init(col_arrangement_probe_bundle_t *bundle)
{
    if (!bundle)
        return;
    memset(bundle, 0, sizeof(*bundle));
    bundle->identity = (uintptr_t)bundle;
    bundle->active = true;
}

#ifdef WL_COLUMNAR_ARRANGEMENT_PROBE_TEST_HOOKS
static int wl_columnar_arrangement_probe_test_failure_rc;

void
wl_columnar_arrangement_probe_test_fail_next_acquire(int rc)
{
    wl_columnar_arrangement_probe_test_failure_rc = rc;
}

void
wl_columnar_arrangement_probe_test_clear(void)
{
    wl_columnar_arrangement_probe_test_failure_rc = 0;
}

void
wl_columnar_arrangement_test_force_stale(wl_col_session_t *sess,
    const char *rel_name)
{
    if (!sess || !rel_name)
        return;
    /* Change only the generation observed by an active producer.  The lease
     * and indexed storage remain intact so cleanup can be asserted. */
    for (uint32_t i = 0; i < sess->arr_count; i++) {
        col_arr_entry_t *entry = &sess->arr_entries[i];
        if (entry->rel_name && strcmp(entry->rel_name, rel_name) == 0) {
            entry->arr.generation++;
            if (entry->arr.generation == 0)
                entry->arr.generation = 1;
            return;
        }
    }
}

static int
wl_columnar_arrangement_probe_test_take_failure(void)
{
    int rc = wl_columnar_arrangement_probe_test_failure_rc;
    wl_columnar_arrangement_probe_test_failure_rc = 0;
    return rc;
}
#endif

int
col_arrangement_probe_bundle_acquire_primary(
    col_arrangement_probe_bundle_t *bundle, wl_session_t *sess,
    const col_rel_t *source, const uint32_t *key_cols, uint32_t key_count,
    col_arrangement_probe_t **out_probe)
{
    col_arrangement_probe_t acquired = { 0 };
    col_arrangement_probe_bundle_slot_t *slot;
    int rc;

    if (!bundle || !sess || !source || !key_cols || key_count == 0
        || !out_probe || bundle->identity != (uintptr_t)bundle
        || !bundle->active)
        return EINVAL;
    *out_probe = NULL;
#ifdef WL_COLUMNAR_ARRANGEMENT_PROBE_TEST_HOOKS
    rc = wl_columnar_arrangement_probe_test_take_failure();
    if (rc != 0)
        return rc;
#endif
    if (bundle->count >= COL_ARRANGEMENT_PROBE_BUNDLE_MAX) {
        rc = col_arrangement_probe_bundle_release(bundle);
        if (rc != 0)
            return rc;
        col_arrangement_probe_bundle_init(bundle);
        return EOVERFLOW;
    }
    rc = col_session_acquire_primary_arrangement_probe(sess, source,
            key_cols, key_count, &acquired);
    if (rc != 0)
        return rc;
    slot = &bundle->slots[bundle->count];
    slot->probe = acquired;
    /* The primary helper binds address-sensitive tokens to its caller's
     * stack object. Rebase both identities after moving the lease into the
     * operation-owned bundle slot. */
    slot->probe.identity = (uintptr_t)&slot->probe;
    slot->probe.source_reader.identity
        = (uintptr_t)&slot->probe.source_reader;
    slot->ref_count = 1;
    bundle->count++;
    *out_probe = &slot->probe;
    return 0;
}

int
col_arrangement_probe_bundle_acquire(col_arrangement_probe_bundle_t *bundle,
    wl_session_t *sess, col_arrangement_t *arr, const col_rel_t *source,
    col_arrangement_probe_t **out_probe)
{
    col_arrangement_probe_bundle_slot_t *slot;
    int rc;

    if (out_probe)
        *out_probe = NULL;
    if (!bundle || bundle->identity != (uintptr_t)bundle || !bundle->active
        || !sess || !arr || !source)
        return EINVAL;
    for (uint32_t i = 0; i < bundle->count; i++) {
        slot = &bundle->slots[i];
        if (slot->probe.active && slot->probe.arr == arr
            && slot->probe.source == source) {
            if (slot->ref_count == UINT32_MAX)
                return EOVERFLOW;
            slot->ref_count++;
            if (out_probe)
                *out_probe = &slot->probe;
            return 0;
        }
    }
    if (bundle->count >= COL_ARRANGEMENT_PROBE_BUNDLE_MAX) {
        int rollback_rc = col_arrangement_probe_bundle_release(bundle);
        if (rollback_rc != 0)
            return rollback_rc;
        col_arrangement_probe_bundle_init(bundle);
        return EOVERFLOW;
    }

    slot = &bundle->slots[bundle->count];
    memset(slot, 0, sizeof(*slot));
    rc = col_session_acquire_arrangement_probe(sess, arr, source,
            &slot->probe);
    if (rc != 0) {
        if (slot->probe.active)
            (void)col_arrangement_probe_release(&slot->probe);
        memset(slot, 0, sizeof(*slot));
        /* Bundle acquisition is transactional: a later dependency failure
         * must not leave earlier operation leases live. */
        if (bundle->count > 0) {
            int rollback_rc = col_arrangement_probe_bundle_release(bundle);
            if (rollback_rc != 0)
                return rollback_rc;
            col_arrangement_probe_bundle_init(bundle);
        }
        return rc;
    }
    slot->ref_count = 1;
    bundle->count++;
    if (out_probe)
        *out_probe = &slot->probe;
    return 0;
}

static int
col_arrangement_probe_dependency_release_ready(
    const col_arrangement_probe_dependency_t *dependency)
{
    col_rel_t *owner = NULL;
    if (!dependency || dependency->ref_count == 0 || !dependency->relation
        || !dependency->storage_owner
        || col_rel_storage_owner_resolve(dependency->relation, &owner) != 0
        || owner != dependency->storage_owner
        || owner->relation_identity != dependency->storage_owner_identity
        || owner->storage_generation
        != dependency->storage_owner_generation)
        return EINVAL;
    if (dependency->reader.identity != (uintptr_t)&dependency->reader
        || dependency->reader.owner != &owner->source_access
        || (!dependency->reader.transferable
        && !wl_columnar_source_access_reader_thread_equal(
            &dependency->reader))
        || (dependency->reader.transferable && dependency->reader.thread_valid)
        || !wl_columnar_source_access_gate_busy(dependency->reader.owner))
        return EINVAL;
    return 0;
}

int
col_arrangement_probe_bundle_acquire_dependency(
    col_arrangement_probe_bundle_t *bundle, const col_rel_t *relation)
{
    col_rel_t *owner = NULL;
    int rc;

    if (!bundle || bundle->identity != (uintptr_t)bundle || !bundle->active
        || !relation)
        return EINVAL;
#ifdef WL_COLUMNAR_ARRANGEMENT_PROBE_TEST_HOOKS
    rc = wl_columnar_arrangement_probe_test_take_failure();
    if (rc != 0)
        return rc;
#endif
    rc = col_rel_storage_owner_resolve(relation, &owner);
    if (rc != 0)
        return rc;
    for (uint32_t i = 0; i < bundle->dependency_count; i++) {
        col_arrangement_probe_dependency_t *dependency
            = &bundle->dependencies[i];
        if (dependency->ref_count > 0
            && dependency->storage_owner == owner) {
            if (dependency->ref_count == UINT32_MAX)
                return EOVERFLOW;
            dependency->ref_count++;
            return 0;
        }
    }
    if (bundle->dependency_count >= COL_ARRANGEMENT_PROBE_DEPENDENCY_MAX) {
        rc = col_arrangement_probe_bundle_release(bundle);
        if (rc != 0)
            return rc;
        col_arrangement_probe_bundle_init(bundle);
        return EOVERFLOW;
    }
    col_arrangement_probe_dependency_t *dependency
        = &bundle->dependencies[bundle->dependency_count];
    memset(dependency, 0, sizeof(*dependency));
    rc = col_rel_source_reader_acquire(relation, &dependency->reader);
    if (rc != 0)
        goto rollback;
    if (col_rel_storage_owner_resolve(relation, &owner) != 0
        || owner->relation_identity == 0
        || owner->storage_generation == 0) {
        rc = EBUSY;
        (void)col_rel_source_reader_release(&dependency->reader);
        goto rollback;
    }
    dependency->relation = relation;
    dependency->storage_owner = owner;
    dependency->storage_owner_identity = owner->relation_identity;
    dependency->storage_owner_generation = owner->storage_generation;
    dependency->ref_count = 1;
    bundle->dependency_count++;
    return 0;

rollback:
    memset(dependency, 0, sizeof(*dependency));
    if (bundle->count > 0 || bundle->dependency_count > 0) {
        int rollback_rc = col_arrangement_probe_bundle_release(bundle);
        if (rollback_rc != 0)
            return rollback_rc;
        col_arrangement_probe_bundle_init(bundle);
    }
    return rc;
}

int
col_arrangement_probe_bundle_release(col_arrangement_probe_bundle_t *bundle)
{
    int rc;

    if (!bundle || bundle->identity != (uintptr_t)bundle || !bundle->active)
        return EINVAL;
    for (uint32_t i = bundle->count; i > 0; i--) {
        col_arrangement_probe_bundle_slot_t *slot = &bundle->slots[i - 1u];
        if (slot->ref_count == 0 || !slot->probe.active)
            continue;
        rc = col_arrangement_probe_release_ready(&slot->probe);
        if (rc != 0)
            return rc;
    }
    for (uint32_t i = bundle->dependency_count; i > 0; i--) {
        if (bundle->dependencies[i - 1u].ref_count == 0)
            continue;
        rc = col_arrangement_probe_dependency_release_ready(
            &bundle->dependencies[i - 1u]);
        if (rc != 0)
            return rc;
    }
    for (uint32_t i = bundle->count; i > 0; i--) {
        col_arrangement_probe_bundle_slot_t *slot = &bundle->slots[i - 1u];
        if (slot->ref_count == 0 || !slot->probe.active)
            continue;
        rc = col_arrangement_probe_release(&slot->probe);
        if (rc != 0)
            return rc;
        memset(slot, 0, sizeof(*slot));
    }
    for (uint32_t i = bundle->dependency_count; i > 0; i--) {
        col_arrangement_probe_dependency_t *dependency
            = &bundle->dependencies[i - 1u];
        if (dependency->ref_count == 0)
            continue;
        rc = col_rel_source_reader_release(&dependency->reader);
        if (rc != 0)
            return rc;
        memset(dependency, 0, sizeof(*dependency));
    }
    memset(bundle, 0, sizeof(*bundle));
    return 0;
}

uint32_t
col_arrangement_find_first(const col_arrangement_t *arr,
    int64_t *const *columns, uint32_t rel_ncols,
    const int64_t *key_row)
{
    if (!arr || !columns || !key_row || arr->nbuckets == 0
        || arr->indexed_rows == 0)
        return UINT32_MAX;

    (void)rel_ncols; /* used for bounds checking in debug builds */

    uint32_t bucket
        = arr_hash_key(key_row, arr->key_cols, arr->key_count, arr->nbuckets);
    uint64_t head = arr->ht_head[bucket];
    uint32_t row = ARR_HEAD_GENERATION(head) == arr->generation
        ? ARR_HEAD_ROW(head) : UINT32_MAX;
    while (row != UINT32_MAX) {
        bool match = true;
        for (uint32_t k = 0; k < arr->key_count; k++) {
            if (columns[arr->key_cols[k]][row]
                != key_row[arr->key_cols[k]]) {
                match = false;
                break;
            }
        }
        if (match)
            return row;
        row = arr->ht_next[row];
    }
    return UINT32_MAX;
}

uint32_t
col_arrangement_bucket_head_typed(const col_arrangement_t *arr,
    const col_rel_t *rel, const int64_t *key_row)
{
    if (!arr || !rel || !rel->columns || !key_row || arr->nbuckets == 0
        || arr->indexed_rows == 0 || !arr->ht_head)
        return UINT32_MAX;
    uint32_t bucket = arr_hash_key_typed(rel, key_row, arr->key_cols,
            arr->key_count, arr->nbuckets);
    uint64_t head = arr->ht_head[bucket];
    return ARR_HEAD_GENERATION(head) == arr->generation
        ? ARR_HEAD_ROW(head) : UINT32_MAX;
}

uint32_t
col_arrangement_find_first_typed(const col_arrangement_t *arr,
    const col_rel_t *rel, const int64_t *key_row)
{
    if (!arr || !rel || !rel->columns || !key_row || arr->nbuckets == 0
        || arr->indexed_rows == 0)
        return UINT32_MAX;

    uint32_t bucket = arr_hash_key_typed(rel, key_row, arr->key_cols,
            arr->key_count, arr->nbuckets);
    uint64_t head = arr->ht_head[bucket];
    uint32_t row = ARR_HEAD_GENERATION(head) == arr->generation
        ? ARR_HEAD_ROW(head) : UINT32_MAX;
    while (row != UINT32_MAX) {
        bool match = true;
        for (uint32_t k = 0; k < arr->key_count; k++) {
            uint32_t col = arr->key_cols[k];
            if (!wl_columnar_value_equal(rel, col, rel->columns[col][row],
                rel, col, key_row[col])) {
                match = false;
                break;
            }
        }
        if (match)
            return row;
        row = arr->ht_next[row];
    }
    return UINT32_MAX;
}

uint32_t
col_arrangement_find_next(const col_arrangement_t *arr, uint32_t row_idx)
{
    if (!arr || row_idx >= arr->ht_cap)
        return UINT32_MAX;
    return arr->ht_next[row_idx];
}

static void sarr_release(col_sorted_arr_t *sarr);
static void sarr_mark_deferred(col_sorted_arr_t *sarr);

void
col_session_invalidate_arrangements(wl_session_t *sess, const char *rel_name)
{
    if (!sess || !rel_name)
        return;
    wl_col_session_t *cs = COL_SESSION(sess);
    for (uint32_t i = 0; i < cs->arr_count; i++) {
        if (cs->arr_entries[i].rel_name
            && strcmp(cs->arr_entries[i].rel_name, rel_name) == 0) {
            if (cs->arr_entries[i].pin_count > 0)
                cs->arr_entries[i].rebuild_deferred = true;
            else
                arr_entry_mark_unbuilt(&cs->arr_entries[i]);
        }
    }

    /* Sorted LFTJ copies have the same lifetime contract as primary
     * arrangements: preserve a pinned buffer, otherwise retire it now. */
    for (uint32_t i = 0; i < cs->sarr_count; i++) {
        col_sorted_arr_entry_t *entry = &cs->sarr_entries[i];
        if (!entry->rel_name || strcmp(entry->rel_name, rel_name) != 0)
            continue;
        if (entry->sarr.pin_count > 0) {
            sarr_mark_deferred(&entry->sarr);
        } else {
            sarr_release(&entry->sarr);
            entry->sarr.nrows = 0;
            entry->sarr.indexed_rows = 0;
            memset(&entry->sarr.source_snapshot, 0,
                sizeof(entry->sarr.source_snapshot));
        }
    }

    /* Issue #433: Also invalidate filtered arrangement cache entries.
     * When a relation changes, its cached filtered arrangement is stale. */
    for (uint32_t i = 0; i < cs->filt_arr_count; i++) {
        if (strcmp(cs->filt_arr_entries[i].rel_name, rel_name) == 0)
            cs->filt_arr_entries[i].arr.indexed_rows = 0;
    }

    /* Issue #275: Also invalidate differential arrangement cache.
     * After consolidation permutes physical row order, row-index-based
     * hash tables in diff_arr become stale. Reset indexed_rows and
     * hash table state to force re-indexing on next access. */
    for (uint32_t i = 0; i < cs->diff_arr_count; i++) {
        if (strcmp(cs->diff_arr_entries[i].rel_name, rel_name) == 0) {
            col_diff_arr_entry_t *entry = &cs->diff_arr_entries[i];
            if (entry->pin_count > 0 || entry->transaction_pending
                || entry->generation == UINT64_MAX)
                entry->invalidation_deferred = true;
            else
                diff_entry_reset(entry);
        }
    }
}

/* ======================================================================== */
/* Delta Arrangement Cache (Phase 3C-001-Ext)                               */
/* ======================================================================== */

/*
 * col_session_free_delta_arrangements:
 *
 * Free all entries in the delta arrangement cache and reset the cache.
 * Called at the start of each semi-naive iteration (sequential path) and
 * by col_op_k_fusion after each dispatch to clean up worker copies.
 *
 * Safe to call on a zeroed session (darr_count == 0, darr_entries == NULL).
 */
void
col_session_free_delta_arrangements(wl_col_session_t *cs)
{
    for (uint32_t i = 0; i < cs->darr_count; i++) {
        col_arr_entry_t *e = &cs->darr_entries[i];
        free(e->rel_name);
        free(e->key_cols);
        arr_free_contents(&e->arr);
        col_arr_detach_memory_governor(&e->arr);
    }
    free(cs->darr_entries);
    cs->darr_entries = NULL;
    cs->darr_count = 0;
    cs->darr_cap = 0;
}

/*
 * col_session_get_delta_arrangement:
 *
 * Return (or lazily create) a delta arrangement for `delta_rel` keyed on
 * `key_cols[0..key_count)`.  Stored in cs->darr_entries (the per-worker
 * delta cache) and keyed by (rel_name, key_cols[]).
 *
 * Unlike full arrangements (which persist across iterations for EDB
 * relations), delta arrangements are rebuilt from scratch if stale
 * (indexed_rows != delta_rel->nrows).  This handles the case where the
 * same delta relation grows between iterations.
 *
 * Returns NULL on allocation failure or if key_count == 0.
 */
col_arrangement_t *
col_session_get_delta_arrangement(wl_col_session_t *cs, const char *rel_name,
    const col_rel_t *delta_rel,
    const uint32_t *key_cols, uint32_t key_count)
{
    if (!cs || !rel_name || !delta_rel || !key_cols || key_count == 0)
        return NULL;
    if (!arr_key_cols_valid(delta_rel, key_cols, key_count))
        return NULL;

    /* Search existing cache entries. */
    for (uint32_t i = 0; i < cs->darr_count; i++) {
        col_arr_entry_t *e = &cs->darr_entries[i];
        if (e->key_count != key_count)
            continue;
        if (strcmp(e->rel_name, rel_name) != 0)
            continue;
        bool match = true;
        for (uint32_t k = 0; k < key_count; k++) {
            if (e->key_cols[k] != key_cols[k]) {
                match = false;
                break;
            }
        }
        if (!match)
            continue;
        /* A changed source token requires a complete rebuild even when the
         * row count is unchanged. */
        bool snapshot_match = wl_columnar_relation_snapshot_equal(
            e->source_snapshot, wl_columnar_relation_snapshot(delta_rel));
        if (!snapshot_match || e->arr.indexed_rows != delta_rel->nrows) {
            if (delta_rel->nrows > 0) {
                if (arr_build_full(&e->arr, delta_rel) != 0)
                    return NULL;
            } else {
                arr_free_contents(&e->arr);
            }
            e->source_snapshot = wl_columnar_relation_snapshot(delta_rel);
        }
        return &e->arr;
    }

    /* Not found: grow cache and create new entry. */
    if (cs->darr_count >= cs->darr_cap) {
        uint32_t new_cap = cs->darr_cap ? cs->darr_cap * 2u : 4u;
        if (!arr_entries_grow(&cs->darr_entries, &cs->darr_cap,
            cs->darr_count, new_cap))
            return NULL;
    }

    col_arr_entry_t *e = &cs->darr_entries[cs->darr_count];
    memset(e, 0, sizeof(*e));
    wl_columnar_memory_reservation_init(&e->arr.reservation);

    e->rel_name = wl_strdup(rel_name);
    if (!e->rel_name)
        return NULL;

    e->key_cols = (uint32_t *)malloc(key_count * sizeof(uint32_t));
    if (!e->key_cols) {
        free(e->rel_name);
        e->rel_name = NULL;
        return NULL;
    }
    memcpy(e->key_cols, key_cols, key_count * sizeof(uint32_t));
    e->key_count = key_count;
    e->arr.key_cols = e->key_cols; /* shared view; owned by entry */
    e->arr.key_count = key_count;
    e->arr.ledger = &cs->mem_ledger; /* Issue #1380 */
    col_arr_attach_memory_governor(&e->arr, cs->memory_governor);
    cs->darr_count++;

    /* Initial build. */
    if (delta_rel->nrows > 0 && arr_build_full(&e->arr, delta_rel) != 0) {
        arr_free_contents(&e->arr);
        col_arr_detach_memory_governor(&e->arr);
        cs->darr_count--;
        free(e->rel_name);
        free(e->key_cols);
        memset(e, 0, sizeof(*e));
        return NULL;
    }
    e->source_snapshot = wl_columnar_relation_snapshot(delta_rel);
    return &e->arr;
}

/*
 * col_session_get_darr_count:
 *
 * Return the number of delta arrangement cache entries in the session.
 * Expected to be 0 on the main session after K-fusion evaluation
 * (delta caches are per-worker and freed after each dispatch).
 *
 * Used by tests to verify per-worker isolation invariant.
 */
uint32_t
col_session_get_darr_count(wl_session_t *sess)
{
    if (!sess)
        return 0;
    return COL_SESSION(sess)->darr_count;
}

/* ======================================================================== */
/* Filtered Arrangement Cache (Issue #433)                                  */
/* ======================================================================== */

/*
 * col_session_get_filt_arrangement:
 *
 * Return (or lazily create) a persistent arrangement for `filtered_rel`
 * keyed on `key_cols[0..key_count)`.  The entry is keyed by
 * (rel_name, filter_hash, key_cols[]) and persists across semi-naive
 * sub-passes (unlike darr_entries which are cleared per sub-pass).
 *
 * Stale detection: if `e->arr.indexed_rows != filtered_rel->nrows`, the
 * arrangement is rebuilt.  This handles the case where filt_cache rebuilt
 * the filtered relation because its source token changed (Issue #1438;
 * the row-count check is the second guard, not the contract).
 *
 * Returns NULL on allocation failure or if key_count == 0.
 */
col_arrangement_t *
col_session_get_filt_arrangement(wl_col_session_t *cs, const char *rel_name,
    uint64_t filter_hash, const col_rel_t *filtered_rel,
    const uint32_t *key_cols, uint32_t key_count)
{
    if (!cs || !rel_name || !filtered_rel || !key_cols || key_count == 0)
        return NULL;
    if (!arr_key_cols_valid(filtered_rel, key_cols, key_count))
        return NULL;

    /* Search existing entries. */
    for (uint32_t i = 0; i < cs->filt_arr_count; i++) {
        col_filt_arr_entry_t *e = &cs->filt_arr_entries[i];
        if (e->filter_hash != filter_hash || e->key_count != key_count)
            continue;
        if (strcmp(e->rel_name, rel_name) != 0)
            continue;
        bool match = true;
        for (uint32_t k = 0; k < key_count; k++) {
            if (e->key_cols[k] != key_cols[k]) {
                match = false;
                break;
            }
        }
        if (!match)
            continue;
        bool snapshot_match = wl_columnar_relation_snapshot_equal(
            e->source_snapshot, wl_columnar_relation_snapshot(filtered_rel));
        if (!snapshot_match || e->arr.indexed_rows != filtered_rel->nrows) {
            if (filtered_rel->nrows > 0) {
                if (arr_build_full(&e->arr, filtered_rel) != 0)
                    return NULL;
            } else {
                arr_free_contents(&e->arr);
            }
            e->source_snapshot = wl_columnar_relation_snapshot(filtered_rel);
        }
        return &e->arr;
    }

    /* Not found: grow cache and create new entry. */
    if (cs->filt_arr_count >= cs->filt_arr_cap) {
        uint32_t new_cap = cs->filt_arr_cap ? cs->filt_arr_cap * 2u : 4u;
        if (!filt_arr_entries_grow(&cs->filt_arr_entries,
            &cs->filt_arr_cap, cs->filt_arr_count, new_cap))
            return NULL;
    }

    col_filt_arr_entry_t *e = &cs->filt_arr_entries[cs->filt_arr_count];
    memset(e, 0, sizeof(*e));
    wl_columnar_memory_reservation_init(&e->arr.reservation);

    e->rel_name = wl_strdup(rel_name);
    if (!e->rel_name)
        return NULL;

    e->key_cols = (uint32_t *)malloc(key_count * sizeof(uint32_t));
    if (!e->key_cols) {
        free(e->rel_name);
        e->rel_name = NULL;
        return NULL;
    }
    memcpy(e->key_cols, key_cols, key_count * sizeof(uint32_t));
    e->key_count = key_count;
    e->filter_hash = filter_hash;
    e->arr.key_cols = e->key_cols; /* shared view; owned by entry */
    e->arr.key_count = key_count;
    e->arr.ledger = &cs->mem_ledger; /* Issue #1380 */
    col_arr_attach_memory_governor(&e->arr, cs->memory_governor);
    cs->filt_arr_count++;

    if (filtered_rel->nrows > 0
        && arr_build_full(&e->arr, filtered_rel) != 0) {
        arr_free_contents(&e->arr);
        col_arr_detach_memory_governor(&e->arr);
        cs->filt_arr_count--;
        free(e->rel_name);
        free(e->key_cols);
        memset(e, 0, sizeof(*e));
        return NULL;
    }
    e->source_snapshot = wl_columnar_relation_snapshot(filtered_rel);
    return &e->arr;
}

/*
 * col_session_free_filt_arrangements:
 *
 * Free all entries in the filtered arrangement cache and reset the cache.
 * Called from col_session_destroy.
 */
void
col_session_free_filt_arrangements(wl_col_session_t *cs)
{
    if (!cs)
        return;
    for (uint32_t i = 0; i < cs->filt_arr_count; i++) {
        free(cs->filt_arr_entries[i].rel_name);
        free(cs->filt_arr_entries[i].key_cols);
        arr_free_contents(&cs->filt_arr_entries[i].arr);
        col_arr_detach_memory_governor(&cs->filt_arr_entries[i].arr);
    }
    free(cs->filt_arr_entries);
    cs->filt_arr_entries = NULL;
    cs->filt_arr_count = 0;
    cs->filt_arr_cap = 0;
}

/*
 * col_session_get_frontier:
 *
 * Copy frontiers[stratum_idx] into *out_frontier.
 * Returns EINVAL for NULL args or out-of-range stratum_idx.
 */
int
col_session_get_frontier(wl_session_t *session, uint32_t stratum_idx,
    col_frontier_2d_t *out_frontier)
{
    if (!session || !out_frontier || stratum_idx >= MAX_STRATA)
        return EINVAL;
    *out_frontier = COL_SESSION(session)->frontiers[stratum_idx];
    return 0;
}

/* ======================================================================== */
/* Sorted Arrangement Cache (Issue #195)                                    */
/* ======================================================================== */

/*
 * sarr_build: (re)build sorted copy from rel into sarr.
 * Frees any previous sorted buffer and allocates a fresh one.
 * Returns 0 on success, ENOMEM on allocation failure.
 */
/*
 * sarr_release: free sorted[] and credit its ARRANGEMENT charge
 * (Issue #1380).
 */
static void
sarr_release(col_sorted_arr_t *sarr)
{
    if (!sarr || sarr->pin_count != 0)
        return;
    if (sarr->ledger && sarr->ledger_bytes > 0)
        wl_mem_ledger_free(sarr->ledger, WL_MEM_SUBSYS_ARRANGEMENT,
            sarr->ledger_bytes);
    sarr->ledger_bytes = 0;
    free(sarr->sorted);
    sarr->sorted = NULL;
}

static int
sarr_build(col_sorted_arr_t *sarr, const col_rel_t *rel, uint32_t key_col)
{
    col_sorted_arr_t fresh;
    int64_t *old_sorted;
    uint64_t old_ledger_bytes;

    if (!sarr || !rel || sarr->pin_count != 0)
        return EBUSY;
    memset(&fresh, 0, sizeof(fresh));
    fresh.ncols = rel->ncols;
    fresh.key_col = key_col;
    fresh.ledger = sarr->ledger;

    if (rel->nrows == 0) {
        fresh.source_snapshot = wl_columnar_relation_snapshot(rel);
        old_sorted = sarr->sorted;
        old_ledger_bytes = sarr->ledger_bytes;
        sarr->sorted = NULL;
        sarr->ledger_bytes = 0;
        free(old_sorted);
        if (sarr->ledger && old_ledger_bytes > 0)
            wl_mem_ledger_free(sarr->ledger, WL_MEM_SUBSYS_ARRANGEMENT,
                old_ledger_bytes);
        *sarr = fresh;
        return 0;
    }

    size_t bytes = (size_t)rel->nrows * rel->ncols * sizeof(int64_t);
    fresh.sorted = (int64_t *)malloc(bytes);
    if (!fresh.sorted)
        return ENOMEM;
    if (fresh.ledger) {
        wl_mem_ledger_alloc(fresh.ledger, WL_MEM_SUBSYS_ARRANGEMENT, bytes);
        fresh.ledger_bytes = bytes;
    }

    for (uint32_t r = 0; r < rel->nrows; r++)
        col_rel_row_copy_out(rel, r, fresh.sorted + (size_t)r * rel->ncols);
    /* #465: stable LSD radix sort by the single key column replaces the
     * platform-specific qsort_r path that did not exist on Android NDK
     * bionic libc.  Failure here is malloc-fail in the radix scratch
     * buffer; on that path sarr->sorted is unmodified and we propagate
     * ENOMEM so the caller can react. */
    if (col_radix_sort_rows_by_key(fresh.sorted, rel->nrows, rel->ncols,
        key_col) != 0) {
        sarr_release(&fresh);
        return ENOMEM;
    }
    fresh.nrows = rel->nrows;
    fresh.indexed_rows = rel->nrows;
    fresh.source_snapshot = wl_columnar_relation_snapshot(rel);
    old_sorted = sarr->sorted;
    old_ledger_bytes = sarr->ledger_bytes;
    sarr->sorted = NULL;
    sarr->ledger_bytes = 0;
    free(old_sorted);
    if (sarr->ledger && old_ledger_bytes > 0)
        wl_mem_ledger_free(sarr->ledger, WL_MEM_SUBSYS_ARRANGEMENT,
            old_ledger_bytes);
    *sarr = fresh;
    return 0;
}

static col_sorted_arr_entry_t *
sarr_find_entry(wl_col_session_t *cs, const char *rel_name, uint32_t key_col)
{
    if (!cs || !rel_name)
        return NULL;
    for (uint32_t i = 0; i < cs->sarr_count; i++) {
        col_sorted_arr_entry_t *entry = &cs->sarr_entries[i];
        if (entry->key_col == key_col
            && strcmp(entry->rel_name, rel_name) == 0)
            return entry;
    }
    return NULL;
}

static void
sarr_mark_deferred(col_sorted_arr_t *sarr)
{
    if (!sarr)
        return;
    sarr->rebuild_deferred = true;
}

/*
 * col_session_get_sorted_arrangement:
 *
 * Return (or lazily build) a sorted arrangement for `rel_name` keyed on
 * `key_col`.  Rebuilds the sorted copy when indexed_rows != rel->nrows
 * (data was appended since last build).
 *
 * Returns NULL on allocation failure or if the relation is not found.
 */
col_sorted_arr_t *
col_session_get_sorted_arrangement(wl_col_session_t *cs, const char *rel_name,
    uint32_t key_col)
{
    if (!cs || !rel_name)
        return NULL;

    /* Look up the source relation. */
    col_rel_t *rel = session_find_rel(cs, rel_name);
    if (!rel)
        return NULL;

    /* Search existing cache entries. */
    col_sorted_arr_entry_t *e = sarr_find_entry(cs, rel_name, key_col);
    if (e) {
        /* indexed_rows is only a progress marker; freshness is the source
         * snapshot. */
        if (!wl_columnar_relation_snapshot_equal(e->sarr.source_snapshot,
            wl_columnar_relation_snapshot(rel))
            || e->sarr.indexed_rows != rel->nrows
            || e->sarr.rebuild_deferred) {
            if (e->sarr.pin_count != 0) {
                sarr_mark_deferred(&e->sarr);
                return NULL;
            }
            if (sarr_build(&e->sarr, rel, key_col) != 0)
                return NULL;
        }
        return &e->sarr;
    }

    /* Not found: grow cache and create new entry. */
    if (cs->sarr_count >= cs->sarr_cap) {
        if (cs->sarr_active_pins != 0)
            return NULL;
        uint32_t new_cap = cs->sarr_cap ? cs->sarr_cap * 2u : 4u;
        col_sorted_arr_entry_t *ne = (col_sorted_arr_entry_t *)realloc(
            cs->sarr_entries, new_cap * sizeof(col_sorted_arr_entry_t));
        if (!ne)
            return NULL;
        cs->sarr_entries = ne;
        cs->sarr_cap = new_cap;
    }

    col_sorted_arr_entry_t *new_entry = &cs->sarr_entries[cs->sarr_count];
    memset(new_entry, 0, sizeof(*new_entry));

    new_entry->rel_name = wl_strdup(rel_name);
    if (!new_entry->rel_name)
        return NULL;

    new_entry->key_col = key_col;
    new_entry->sarr.key_col = key_col;
    new_entry->sarr.ledger = &cs->mem_ledger; /* Issue #1380 */
    cs->sarr_count++;

    if (sarr_build(&new_entry->sarr, rel, key_col) != 0) {
        cs->sarr_count--;
        free(new_entry->rel_name);
        memset(new_entry, 0, sizeof(*new_entry));
        return NULL;
    }
    return &new_entry->sarr;
}

/*
 * col_session_free_sorted_arrangements:
 *
 * Free all entries in the sorted arrangement cache and reset it.
 * Called from col_session_destroy.
 */
int
col_sorted_arrangement_probe_release(col_sorted_arrangement_probe_t *probe)
{
    col_sorted_arr_entry_t *entry;
    wl_col_session_t *session;
    int rc;

    if (!probe || !probe->active || probe->identity != (uintptr_t)probe
        || !probe->entry || !probe->arr || !probe->session
        || probe->entry->sarr.pin_count == 0
        || probe->entry->sarr.pin_count > probe->session->sarr_active_pins)
        return EINVAL;
    if (!probe->source_reader.owner
        || probe->source_reader.identity != (uintptr_t)&probe->source_reader)
        return EINVAL;
    entry = probe->entry;
    session = probe->session;
    /* Release the source gate first.  This is the only fallible part of
     * probe release; do not mutate pin/deferred-generation state until it has
     * succeeded, so a caller can retry a failed release transactionally. */
    rc = col_rel_source_reader_release(&probe->source_reader);
    if (rc != 0)
        return rc;
    if (entry->sarr.pin_count > 0)
        entry->sarr.pin_count--;
    if (session->sarr_active_pins > 0)
        session->sarr_active_pins--;
    if (entry->sarr.pin_count == 0 && entry->sarr.rebuild_deferred) {
        entry->sarr.rebuild_deferred = false;
        entry->sarr.indexed_rows = 0;
        entry->sarr.nrows = 0;
        memset(&entry->sarr.source_snapshot, 0,
            sizeof(entry->sarr.source_snapshot));
    }
    memset(probe, 0, sizeof(*probe));
    return 0;
}

static int
col_sorted_arrangement_probe_source_reader_ready(
    const col_rel_t *source, const wl_columnar_source_access_reader_t *reader)
{
    col_rel_t *storage_owner = NULL;
    wl_columnar_source_access_gate_t *descriptor_access;
    int rc;

    if (!source || !reader || !reader->owner)
        return EINVAL;
    rc = col_rel_storage_owner_resolve(source, &storage_owner);
    if (rc != 0)
        return rc;
    descriptor_access
        = (wl_columnar_source_access_gate_t *)&source->descriptor_access;
    if (!storage_owner || reader->owner != &storage_owner->source_access
        || reader->secondary_owner != descriptor_access
        || reader->identity != (uintptr_t)reader
        || (!reader->transferable
        && !wl_columnar_source_access_reader_thread_equal(reader))
        || (reader->transferable && reader->thread_valid)
        || !wl_columnar_source_access_gate_busy(reader->owner)
        || !wl_columnar_source_access_gate_busy(reader->secondary_owner))
        return EINVAL;
    return 0;
}

int
col_session_acquire_sorted_arrangement_probe_with_source_reader(
    wl_session_t *session, const col_rel_t *source, uint32_t key_col,
    col_sorted_arrangement_probe_t *probe,
    wl_columnar_source_access_reader_t *source_reader)
{
    wl_col_session_t *cs;
    col_sorted_arr_entry_t *entry;
    col_rel_t *resolved;
    col_relation_snapshot_t snapshot;
    wl_columnar_source_access_reader_t *reader = NULL;
    int rc;

    if (!session || !source || !source->name || !probe
        || probe->active || probe->identity != 0
        || probe->source_reader.owner
        || probe->source_reader.identity != 0
        || probe->source_reader.thread_valid
        || probe->source_reader.transferable)
        return EINVAL;
    cs = COL_SESSION(session);
    resolved = session_find_rel(cs, source->name);
    if (resolved != source)
        return EBUSY;
    if (key_col >= source->ncols)
        return EINVAL;
    if (source_reader) {
        rc = col_sorted_arrangement_probe_source_reader_ready(source,
                source_reader);
        if (rc != 0)
            return rc;
        reader = source_reader;
    } else {
        reader = &probe->source_reader;
    }
    memset(probe, 0, sizeof(*probe));
    if (!source_reader) {
        rc = col_rel_source_reader_acquire(source, &probe->source_reader);
        if (rc != 0)
            return rc;
    }
    snapshot = wl_columnar_relation_snapshot(source);
    entry = sarr_find_entry(cs, source->name, key_col);
    if (entry) {
        bool stale = !wl_columnar_relation_snapshot_equal(
            entry->sarr.source_snapshot, snapshot)
            || entry->sarr.indexed_rows != source->nrows
            || entry->sarr.rebuild_deferred;
        if (stale && entry->sarr.pin_count != 0) {
            sarr_mark_deferred(&entry->sarr);
            rc = EBUSY;
            goto fail_reader;
        }
        if (stale && sarr_build(&entry->sarr, source, key_col) != 0) {
            rc = ENOMEM;
            goto fail_reader;
        }
    } else {
        if (cs->sarr_count >= cs->sarr_cap && cs->sarr_active_pins != 0) {
            rc = EBUSY;
            goto fail_reader;
        }
        if (col_session_get_sorted_arrangement(cs, source->name, key_col)
            == NULL) {
            rc = ENOMEM;
            goto fail_reader;
        }
        entry = sarr_find_entry(cs, source->name, key_col);
        if (!entry) {
            rc = EINVAL;
            goto fail_reader;
        }
    }
    if (!wl_columnar_relation_snapshot_equal(
            entry->sarr.source_snapshot, snapshot)) {
        rc = EBUSY;
        goto fail_reader;
    }
    if (entry->sarr.pin_count == UINT32_MAX
        || cs->sarr_active_pins == UINT32_MAX) {
        rc = EOVERFLOW;
        goto fail_reader;
    }
    entry->sarr.pin_count++;
    cs->sarr_active_pins++;
    probe->entry = entry;
    probe->arr = &entry->sarr;
    probe->session = cs;
    probe->source = source;
    probe->source_snapshot = snapshot;
    if (source_reader) {
        probe->source_reader = *reader;
        probe->source_reader.identity = (uintptr_t)&probe->source_reader;
        memset(reader, 0, sizeof(*reader));
    }
    probe->identity = (uintptr_t)probe;
    probe->active = true;
    return 0;

fail_reader:
    if (!source_reader && probe->source_reader.owner) {
        int release_rc = col_rel_source_reader_release(&probe->source_reader);
        if (release_rc != 0)
            return release_rc;
    }
    memset(probe, 0, sizeof(*probe));
    return rc;
}

int
col_session_acquire_sorted_arrangement_probe(wl_session_t *session,
    const col_rel_t *source, uint32_t key_col,
    col_sorted_arrangement_probe_t *probe)
{
    return col_session_acquire_sorted_arrangement_probe_with_source_reader(
        session, source, key_col, probe, NULL);
}

void
col_session_free_sorted_arrangements(wl_col_session_t *cs)
{
    if (!cs)
        return;
    if (cs->sarr_active_pins != 0) {
        fprintf(stderr,
            "wirelog: fatal sorted-arrangement teardown with %u active "
            "probe(s)\n", cs->sarr_active_pins);
        abort();
    }
    for (uint32_t i = 0; i < cs->sarr_count; i++) {
        free(cs->sarr_entries[i].rel_name);
        sarr_release(&cs->sarr_entries[i].sarr);
    }
    free(cs->sarr_entries);
    cs->sarr_entries = NULL;
    cs->sarr_count = 0;
    cs->sarr_cap = 0;
}

/* ======================================================================== */
/* Differential Arrangement Registry (Issue #263)                           */
/* ======================================================================== */

static bool
diff_registry_has_pins(const wl_col_session_t *cs)
{
    if (!cs)
        return false;
    for (uint32_t i = 0; i < cs->diff_arr_count; i++)
        if (cs->diff_arr_entries[i].pin_count > 0)
            return true;
    return false;
}

static uint64_t
diff_entry_next_generation(uint64_t generation)
{
    return generation == UINT64_MAX ? UINT64_MAX : generation + 1u;
}

static int
diff_registry_entry_metadata_size(const char *rel_name, uint32_t key_count,
    uint64_t *bytes)
{
    uint64_t name_bytes;
    uint64_t key_bytes;
    if (!rel_name || !bytes)
        return EINVAL;
    size_t name_length = strlen(rel_name);
    if (name_length >= UINT64_MAX
        || !wl_columnar_memory_size_add((uint64_t)name_length, 1u,
        &name_bytes)
        || !wl_columnar_memory_size_mul(key_count, sizeof(uint32_t),
        &key_bytes)
        || !wl_columnar_memory_size_add(name_bytes, key_bytes, bytes)
        || *bytes > SIZE_MAX)
        return EOVERFLOW;
    return 0;
}

static int
diff_registry_metadata_begin(wl_col_session_t *cs, uint64_t bytes,
    bool *governed)
{
    uint64_t expected_bytes;
    wl_columnar_memory_admission_status_t status;
    if (!cs || !governed)
        return EINVAL;
    *governed = false;
    if (bytes == 0 || !cs->memory_governor)
        return 0;
    if (!wl_columnar_memory_size_add(cs->diff_arr_registry_reserved_bytes,
        cs->diff_arr_registry_metadata_reserved_bytes, &expected_bytes)
        || cs->diff_arr_registry_reservation.identity
        != &cs->diff_arr_registry_reservation
        || cs->diff_arr_registry_reservation.bytes != expected_bytes
        || atomic_load_explicit(&cs->diff_arr_registry_reservation.state,
        memory_order_acquire)
        != WL_COLUMNAR_MEMORY_RESERVATION_COMMITTED)
        return EBUSY;
    status = wl_columnar_memory_begin_growth(
        &cs->diff_arr_registry_reservation, bytes);
    if (status == WL_COLUMNAR_MEMORY_ADMISSION_DENIED)
        cs->memory_budget_denied = true;
    if (status != WL_COLUMNAR_MEMORY_ADMISSION_OK
        && status != WL_COLUMNAR_MEMORY_ADMISSION_ADVISORY)
        return status == WL_COLUMNAR_MEMORY_ADMISSION_DENIED ? ENOSPC
            : status == WL_COLUMNAR_MEMORY_ADMISSION_OVERFLOW ? EOVERFLOW
            : EINVAL;
    *governed = true;
    return 0;
}

static void
diff_registry_metadata_rollback(wl_col_session_t *cs, bool governed)
{
    if (governed
        && !wl_columnar_memory_rollback_growth(
            &cs->diff_arr_registry_reservation))
        abort();
}

static void
diff_registry_metadata_commit(wl_col_session_t *cs, uint64_t bytes,
    bool governed)
{
    uint64_t metadata_bytes;
    if (!wl_columnar_memory_size_add(
            cs->diff_arr_registry_metadata_reserved_bytes, bytes,
            &metadata_bytes))
        abort();
    if (governed
        && !wl_columnar_memory_commit_growth(
            &cs->diff_arr_registry_reservation))
        abort();
    cs->diff_arr_registry_metadata_reserved_bytes = metadata_bytes;
    wl_mem_ledger_alloc(&cs->mem_ledger, WL_MEM_SUBSYS_ARRANGEMENT, bytes);
}

static void
diff_registry_metadata_release(wl_col_session_t *cs, uint64_t bytes)
{
    uint64_t metadata_bytes;
    uint64_t reservation_bytes;
    if (!cs || bytes > cs->diff_arr_registry_metadata_reserved_bytes)
        abort();
    metadata_bytes = cs->diff_arr_registry_metadata_reserved_bytes - bytes;
    if (cs->memory_governor) {
        if (!wl_columnar_memory_size_add(
                cs->diff_arr_registry_reserved_bytes, metadata_bytes,
                &reservation_bytes)
            || !wl_columnar_memory_reservation_downsize(
                &cs->diff_arr_registry_reservation, reservation_bytes))
            abort();
    }
    cs->diff_arr_registry_metadata_reserved_bytes = metadata_bytes;
    wl_mem_ledger_free(&cs->mem_ledger, WL_MEM_SUBSYS_ARRANGEMENT, bytes);
}

static int
diff_registry_grow(wl_col_session_t *cs, uint32_t new_capacity)
{
    uint64_t bytes;
    uint64_t old_bytes;
    uint64_t old_total_bytes;
    uint64_t new_total_bytes;
    bool has_reservation;
    bool growing_reservation;
    wl_columnar_memory_reservation_t pending;
    if (!cs || new_capacity <= cs->diff_arr_cap
        || diff_registry_has_pins(cs) || cs->diff_txn_count != 0)
        return EBUSY;
    if (cs->base.evaluation_control
        && wl_evaluation_control_active_attempt_id(
            cs->base.evaluation_control) != 0)
        return ENOTSUP;
    if (!wl_columnar_memory_size_mul(new_capacity,
        sizeof(*cs->diff_arr_entries), &bytes) || bytes > SIZE_MAX
        || !wl_columnar_memory_size_add(
            cs->diff_arr_registry_reserved_bytes,
            cs->diff_arr_registry_metadata_reserved_bytes,
            &old_total_bytes)
        || !wl_columnar_memory_size_add(bytes,
        cs->diff_arr_registry_metadata_reserved_bytes,
        &new_total_bytes))
        return EOVERFLOW;

    wl_columnar_memory_reservation_init(&pending);
    old_bytes = cs->diff_arr_registry_reserved_bytes;
    growing_reservation = cs->memory_governor && old_total_bytes > 0;
    has_reservation = cs->memory_governor != NULL;
    if (growing_reservation) {
        if (cs->diff_arr_registry_reservation.identity
            != &cs->diff_arr_registry_reservation
            || cs->diff_arr_registry_reservation.bytes != old_total_bytes)
            return EINVAL;
        uint64_t old_state = atomic_load_explicit(
            &cs->diff_arr_registry_reservation.state, memory_order_acquire);
        if (old_state != WL_COLUMNAR_MEMORY_RESERVATION_COMMITTED)
            return EBUSY;
    } else if (has_reservation
        && cs->diff_arr_registry_reservation.identity
        != &cs->diff_arr_registry_reservation) {
        wl_columnar_memory_reservation_init(
            &cs->diff_arr_registry_reservation);
    }
    if (has_reservation) {
        wl_columnar_memory_admission_status_t status;
        if (growing_reservation)
            status = wl_columnar_memory_begin_growth(
                &cs->diff_arr_registry_reservation, bytes);
        else
            status = wl_columnar_memory_reserve_checked(
                wl_columnar_memory_governor_ref_get(cs->memory_governor),
                bytes, &pending);
        if (status != WL_COLUMNAR_MEMORY_ADMISSION_OK
            && status != WL_COLUMNAR_MEMORY_ADMISSION_ADVISORY) {
            if (status == WL_COLUMNAR_MEMORY_ADMISSION_DENIED)
                cs->memory_budget_denied = true;
            return status == WL_COLUMNAR_MEMORY_ADMISSION_DENIED ? ENOSPC
                : status == WL_COLUMNAR_MEMORY_ADMISSION_OVERFLOW
                ? EOVERFLOW : EINVAL;
        }
    }

    col_diff_arr_entry_t *entries = (col_diff_arr_entry_t *)calloc(
        new_capacity, sizeof(*entries));
    if (!entries) {
        if (growing_reservation) {
            if (!wl_columnar_memory_rollback_growth(
                    &cs->diff_arr_registry_reservation))
                abort();
        } else if (pending.identity == &pending
            && atomic_load_explicit(&pending.state, memory_order_acquire)
            == WL_COLUMNAR_MEMORY_RESERVATION_RESERVED
            && !wl_columnar_memory_rollback(&pending)) {
            abort();
        }
        return ENOMEM;
    }
    if (cs->diff_arr_count > 0)
        memcpy(entries, cs->diff_arr_entries,
            (size_t)cs->diff_arr_count * sizeof(*entries));

    if (growing_reservation) {
        if (!wl_columnar_memory_commit_growth(
                &cs->diff_arr_registry_reservation))
            abort();
    } else if (has_reservation) {
        if (!wl_columnar_memory_reservation_move(
                &cs->diff_arr_registry_reservation, &pending))
            abort();
        if (!wl_columnar_memory_commit(
                &cs->diff_arr_registry_reservation, cs))
            abort();
    }

    free(cs->diff_arr_entries);
    cs->diff_arr_entries = entries;
    cs->diff_arr_cap = new_capacity;
    cs->diff_arr_registry_reserved_bytes = bytes;
    if (cs->memory_governor
        && !wl_columnar_memory_reservation_downsize(
            &cs->diff_arr_registry_reservation, new_total_bytes))
        abort();
    wl_mem_ledger_alloc(&cs->mem_ledger, WL_MEM_SUBSYS_ARRANGEMENT, bytes);
    wl_mem_ledger_free(&cs->mem_ledger, WL_MEM_SUBSYS_ARRANGEMENT,
        old_bytes);
    return 0;
}

void
wl_columnar_arrangement_diff_reset_state(col_diff_arrangement_t *arr)
{
    if (!arr)
        return;
    if (arr->ht_head)
        memset(arr->ht_head, 0,
            (size_t)arr->nbuckets * sizeof(*arr->ht_head));
    if (arr->ht_next)
        memset(arr->ht_next, 0,
            (size_t)arr->ht_cap * sizeof(*arr->ht_next));
    arr->base_nrows = 0;
    arr->current_nrows = 0;
    arr->indexed_rows = 0;
    arr->source_snapshot = (col_relation_snapshot_t){ 0, 0, 0 };
}

static void
diff_entry_reset(col_diff_arr_entry_t *entry)
{
    if (!entry || !entry->diff_arr)
        return;
    wl_columnar_arrangement_diff_reset_state(entry->diff_arr);
    entry->generation = diff_entry_next_generation(entry->generation);
}

/*
 * col_session_get_diff_arrangement:
 *
 * Return (or lazily create) a differential arrangement for `rel_name`
 * keyed on `key_cols[0..key_count)`.  The arrangement persists across
 * iterations within an epoch and the caller indexes only rows beyond
 * `indexed_rows`, but only while its freshness token still matches
 * `source_rel`: on a relation identity or generation mismatch the hash
 * chains and progress counters are cleared and the token is poisoned, so
 * the caller re-indexes from row 0 (Issue #1438).
 *
 * Returns NULL on failure and reports the typed failure through status_out.
 */
col_diff_arrangement_t *
col_session_get_diff_arrangement(wl_col_session_t *cs, const char *rel_name,
    const col_rel_t *source_rel,
    const uint32_t *key_cols, uint32_t key_count, int *status_out)
{
    if (status_out)
        *status_out = 0;
    if (!cs || !rel_name || !source_rel || !key_cols || key_count == 0) {
        if (status_out)
            *status_out = EINVAL;
        return NULL;
    }
    if (cs->diff_txn_count > 0) {
        if (status_out)
            *status_out = EBUSY;
        return NULL;
    }

    /* Search existing entries. */
    for (uint32_t i = 0; i < cs->diff_arr_count; i++) {
        col_diff_arr_entry_t *e = &cs->diff_arr_entries[i];
        if (e->key_count != key_count)
            continue;
        if (strcmp(e->rel_name, rel_name) != 0)
            continue;
        bool match = true;
        for (uint32_t k = 0; k < key_count; k++) {
            if (e->key_cols[k] != key_cols[k]) {
                match = false;
                break;
            }
        }
        if (match) {
            if (e->transaction_pending) {
                if (status_out)
                    *status_out = EBUSY;
                return NULL;
            }
            if (e->generation == UINT64_MAX) {
                if (status_out)
                    *status_out = EOVERFLOW;
                return NULL;
            }
            col_diff_arrangement_t *arr = e->diff_arr;
            if (!wl_columnar_relation_snapshot_equal(
                    arr->source_snapshot,
                    wl_columnar_relation_snapshot(source_rel))) {
                if (e->pin_count > 0) {
                    e->invalidation_deferred = true;
                    if (status_out)
                        *status_out = EBUSY;
                    return NULL;
                }
                diff_entry_reset(e);
            }
            return e->diff_arr;
        }
    }

    /* Not found: grow registry and create new entry.  A differential pin
     * stores an entry address, so never relocate the flat registry beneath
     * an active lease. */
    if (cs->diff_arr_count >= cs->diff_arr_cap) {
        if (diff_registry_has_pins(cs)) {
            if (status_out)
                *status_out = EBUSY;
            return NULL;
        }
        if (cs->diff_arr_cap > UINT32_MAX / 2u) {
            if (status_out)
                *status_out = EOVERFLOW;
            return NULL;
        }
        int grow_rc = diff_registry_grow(cs, cs->diff_arr_cap
            ? cs->diff_arr_cap * 2u : WL_DIFF_ARR_REGISTRY_INITIAL_CAP);
        if (grow_rc != 0) {
            if (status_out)
                *status_out = grow_rc;
            return NULL;
        }
    }

    uint64_t metadata_bytes;
    int metadata_rc = diff_registry_entry_metadata_size(rel_name, key_count,
            &metadata_bytes);
    if (metadata_rc != 0) {
        if (status_out)
            *status_out = metadata_rc;
        return NULL;
    }
    bool metadata_governed;
    metadata_rc = diff_registry_metadata_begin(cs, metadata_bytes,
            &metadata_governed);
    if (metadata_rc != 0) {
        if (status_out)
            *status_out = metadata_rc;
        return NULL;
    }

    col_diff_arr_entry_t *e = &cs->diff_arr_entries[cs->diff_arr_count];
    memset(e, 0, sizeof(*e));

    e->rel_name = wl_strdup(rel_name);
    if (!e->rel_name) {
        diff_registry_metadata_rollback(cs, metadata_governed);
        if (status_out)
            *status_out = ENOMEM;
        return NULL;
    }

    e->key_cols = (uint32_t *)malloc(
        (size_t)key_count * sizeof(uint32_t));
    if (!e->key_cols) {
        free(e->rel_name);
        e->rel_name = NULL;
        diff_registry_metadata_rollback(cs, metadata_governed);
        if (status_out)
            *status_out = ENOMEM;
        return NULL;
    }
    memcpy(e->key_cols, key_cols,
        (size_t)key_count * sizeof(uint32_t));
    e->key_count = key_count;
    e->generation = 1u;

    wl_columnar_memory_admission_status_t admission_status =
        WL_COLUMNAR_MEMORY_ADMISSION_OK;
    e->diff_arr = col_diff_arrangement_create_with_memory_governor_status(
        key_cols, key_count, 0, cs->memory_governor, &admission_status);
    if (!e->diff_arr) {
        if (admission_status == WL_COLUMNAR_MEMORY_ADMISSION_DENIED)
            cs->memory_budget_denied = true;
        free(e->rel_name);
        free(e->key_cols);
        memset(e, 0, sizeof(*e));
        diff_registry_metadata_rollback(cs, metadata_governed);
        if (status_out)
            *status_out =
                wl_columnar_arrangement_diff_admission_error(admission_status);
        return NULL;
    }
    diff_registry_metadata_commit(cs, metadata_bytes, metadata_governed);
    e->diff_arr->source_snapshot = (col_relation_snapshot_t){ 0, 0, 0 };
    col_diff_arrangement_attach_ledger(e->diff_arr, &cs->mem_ledger);
    cs->diff_arr_count++;
    return e->diff_arr;
}

int
col_session_pin_diff_arrangement(wl_col_session_t *cs, const char *rel_name,
    const col_rel_t *source_rel, const uint32_t *key_cols, uint32_t key_count,
    col_diff_arrangement_pin_t *pin)
{
    col_diff_arr_entry_t *entry = NULL;
    col_diff_arrangement_t *arr;
    col_relation_snapshot_t snapshot;

    if (!cs || !rel_name || !source_rel || !key_cols || key_count == 0
        || !pin)
        return EINVAL;
    if (!col_session_has_exact_relation(cs, source_rel, rel_name))
        return EINVAL;
    memset(pin, 0, sizeof(*pin));
    if (col_rel_source_reader_acquire(source_rel, &pin->source_reader) != 0)
        return EBUSY;
    int get_rc = 0;
    arr = col_session_get_diff_arrangement(cs, rel_name, source_rel,
            key_cols, key_count, &get_rc);
    if (!arr) {
        (void)col_rel_source_reader_release(&pin->source_reader);
        return get_rc ? get_rc : EBUSY;
    }
    for (uint32_t i = 0; i < cs->diff_arr_count; i++) {
        col_diff_arr_entry_t *candidate = &cs->diff_arr_entries[i];
        if (candidate->diff_arr == arr) {
            entry = candidate;
            break;
        }
    }
    if (!entry || entry->pin_count == UINT32_MAX) {
        (void)col_rel_source_reader_release(&pin->source_reader);
        return entry ? EOVERFLOW : EINVAL;
    }
    snapshot = wl_columnar_relation_snapshot(source_rel);
    if (arr->source_snapshot.relation_identity == 0)
        arr->source_snapshot = snapshot;
    if (!wl_columnar_relation_snapshot_equal(arr->source_snapshot, snapshot)
        || entry->generation == UINT64_MAX) {
        (void)col_rel_source_reader_release(&pin->source_reader);
        return EBUSY;
    }
    entry->pin_count++;
    pin->entry = entry;
    pin->arr = arr;
    pin->session = cs;
    pin->source = source_rel;
    pin->source_snapshot = snapshot;
    pin->generation = entry->generation;
    pin->active = true;
    return 0;
}

void
col_diff_arrangement_pin_release(col_diff_arrangement_pin_t *pin)
{
    col_diff_arr_entry_t *entry;
    int rc;

    if (!pin || !pin->active || !pin->entry)
        return;
    entry = pin->entry;
    if (entry->pin_count > 0)
        entry->pin_count--;
    if (entry->pin_count == 0 && entry->invalidation_deferred) {
        entry->invalidation_deferred = false;
        diff_entry_reset(entry);
    }
    rc = col_rel_source_reader_release(&pin->source_reader);
    (void)rc;
    memset(pin, 0, sizeof(*pin));
}

int
wl_columnar_arrangement_diff_txn_begin(wl_col_session_t *cs,
    const char *rel_name, const col_rel_t *source_rel,
    const uint32_t *key_cols, uint32_t key_count,
    wl_columnar_arrangement_diff_txn_t *txn)
{
    col_diff_arrangement_t **slot = NULL;
    uint32_t entry_index = UINT32_MAX;
    col_diff_arr_entry_t *entry = NULL;

    if (!cs || !rel_name || !source_rel || !key_cols || key_count == 0
        || !txn)
        return EINVAL;
    if (!col_session_has_exact_relation(cs, source_rel, rel_name))
        return EINVAL;
    if (cs->diff_txn_count > 0)
        return EBUSY;
    memset(txn, 0, sizeof(*txn));

    for (uint32_t i = 0; i < cs->diff_arr_count; i++) {
        entry = &cs->diff_arr_entries[i];
        if (entry->key_count != key_count
            || strcmp(entry->rel_name, rel_name) != 0)
            continue;
        bool match = true;
        for (uint32_t k = 0; k < key_count; k++) {
            if (entry->key_cols[k] != key_cols[k]) {
                match = false;
                break;
            }
        }
        if (match) {
            if (entry->pin_count > 0 || entry->transaction_pending)
                return EBUSY;
            entry->transaction_pending = true;
            entry_index = i;
            txn->entry = entry;
            slot = &entry->diff_arr;
            break;
        }
    }

    if (!slot) {
        if (cs->diff_arr_count >= cs->diff_arr_cap) {
            if (diff_registry_has_pins(cs))
                return EBUSY;
            if (cs->diff_arr_cap > UINT32_MAX / 2u)
                return EOVERFLOW;
            int grow_rc = diff_registry_grow(cs, cs->diff_arr_cap
                ? cs->diff_arr_cap * 2u : 4u);
            if (grow_rc != 0)
                return grow_rc;
        }
        uint64_t metadata_bytes;
        int metadata_rc = diff_registry_entry_metadata_size(rel_name,
                key_count, &metadata_bytes);
        if (metadata_rc != 0)
            return metadata_rc;
        bool metadata_governed;
        metadata_rc = diff_registry_metadata_begin(cs, metadata_bytes,
                &metadata_governed);
        if (metadata_rc != 0)
            return metadata_rc;
        entry_index = cs->diff_arr_count;
        entry = &cs->diff_arr_entries[entry_index];
        memset(entry, 0, sizeof(*entry));
        entry->rel_name = wl_strdup(rel_name);
        entry->key_cols = (uint32_t *)malloc(
            (size_t)key_count * sizeof(*entry->key_cols));
        if (!entry->rel_name || !entry->key_cols) {
            free(entry->rel_name);
            free(entry->key_cols);
            memset(entry, 0, sizeof(*entry));
            diff_registry_metadata_rollback(cs, metadata_governed);
            return ENOMEM;
        }
        memcpy(entry->key_cols, key_cols,
            (size_t)key_count * sizeof(*entry->key_cols));
        entry->key_count = key_count;
        entry->generation = 1u;
        entry->transaction_pending = true;
        wl_columnar_memory_admission_status_t admission_status =
            WL_COLUMNAR_MEMORY_ADMISSION_OK;
        entry->diff_arr =
            col_diff_arrangement_create_with_memory_governor_status(
            key_cols, key_count, 0, cs->memory_governor,
            &admission_status);
        if (!entry->diff_arr) {
            if (admission_status == WL_COLUMNAR_MEMORY_ADMISSION_DENIED)
                cs->memory_budget_denied = true;
            free(entry->rel_name);
            free(entry->key_cols);
            memset(entry, 0, sizeof(*entry));
            diff_registry_metadata_rollback(cs, metadata_governed);
            return wl_columnar_arrangement_diff_admission_error(
                admission_status);
        }
        diff_registry_metadata_commit(cs, metadata_bytes,
            metadata_governed);
        txn->entry = entry;
        txn->pending_entry = true;
        slot = &entry->diff_arr;
        cs->diff_arr_count++;
    }

    /* Both registry paths above establish the entry/slot pair.  Keep the
     * invariant explicit for static analysis before dereferencing either. */
    if (!entry || !slot)
        return EINVAL;

    txn->session = cs;
    txn->entry_index = entry_index;
    txn->entry_generation = txn->entry->generation;
    txn->persistent = *slot;
    wl_columnar_memory_admission_status_t admission_status =
        WL_COLUMNAR_MEMORY_ADMISSION_OK;
    txn->working = col_diff_arrangement_deep_copy_with_memory_governor_status(
        txn->persistent, cs->memory_governor, &admission_status);
    if (!txn->working) {
        if (admission_status == WL_COLUMNAR_MEMORY_ADMISSION_DENIED)
            cs->memory_budget_denied = true;
        if (txn->pending_entry) {
            uint64_t metadata_bytes;
            if (diff_registry_entry_metadata_size(entry->rel_name,
                entry->key_count, &metadata_bytes) != 0)
                abort();
            free(entry->rel_name);
            free(entry->key_cols);
            diff_registry_metadata_release(cs, metadata_bytes);
            col_diff_arrangement_destroy(txn->persistent);
            memset(entry, 0, sizeof(*entry));
            cs->diff_arr_count--;
        } else {
            entry->transaction_pending = false;
        }
        memset(txn, 0, sizeof(*txn));
        return wl_columnar_arrangement_diff_admission_error(admission_status);
    }
    col_diff_arrangement_attach_ledger(txn->working,
        txn->pending_entry ? &cs->mem_ledger : txn->persistent->ledger);
    txn->slot = slot;
    cs->diff_txn_count++;

    if (!wl_columnar_relation_snapshot_equal(txn->working->source_snapshot,
        wl_columnar_relation_snapshot(source_rel))) {
        wl_columnar_arrangement_diff_reset_state(txn->working);
    }
    return 0;
}

int
wl_columnar_arrangement_diff_txn_commit(
    wl_columnar_arrangement_diff_txn_t *txn)
{
    col_diff_arr_entry_t *entry;

    if (!txn || !txn->session || !txn->persistent || !txn->working
        || txn->entry_index >= txn->session->diff_arr_cap)
        return EINVAL;
    entry = &txn->session->diff_arr_entries[txn->entry_index];
    if (entry->generation != txn->entry_generation
        || entry->pin_count > 0 || !entry->transaction_pending
        || entry->invalidation_deferred
        || entry->diff_arr != txn->persistent)
        return EBUSY;
    if (entry->generation == UINT64_MAX)
        return EOVERFLOW;
    entry->diff_arr = txn->working;
    col_diff_arrangement_destroy(txn->persistent);
    entry->transaction_pending = false;
    entry->generation++;
    if (txn->session->diff_txn_count > 0)
        txn->session->diff_txn_count--;
    memset(txn, 0, sizeof(*txn));
    return 0;
}

void
wl_columnar_arrangement_diff_txn_abort(
    wl_columnar_arrangement_diff_txn_t *txn)
{
    if (!txn)
        return;
    col_diff_arrangement_destroy(txn->working);
    if (txn->pending_entry && txn->session
        && txn->entry_index < txn->session->diff_arr_cap) {
        col_diff_arr_entry_t *entry
            = &txn->session->diff_arr_entries[txn->entry_index];
        uint64_t metadata_bytes;
        if (diff_registry_entry_metadata_size(entry->rel_name,
            entry->key_count, &metadata_bytes) != 0)
            abort();
        free(entry->rel_name);
        free(entry->key_cols);
        diff_registry_metadata_release(txn->session, metadata_bytes);
        col_diff_arrangement_destroy(txn->persistent);
        memset(entry, 0, sizeof(*entry));
        txn->session->diff_arr_count--;
    } else if (txn->session
        && txn->entry_index < txn->session->diff_arr_count) {
        col_diff_arr_entry_t *entry
            = &txn->session->diff_arr_entries[txn->entry_index];
        entry->transaction_pending = false;
        if (entry->invalidation_deferred) {
            entry->invalidation_deferred = false;
            diff_entry_reset(entry);
        }
    }
    if (txn->session && txn->session->diff_txn_count > 0)
        txn->session->diff_txn_count--;
    memset(txn, 0, sizeof(*txn));
}

/*
 * col_session_free_diff_arrangements:
 *
 * Free all entries in the differential arrangement registry and reset it.
 * Called from col_session_destroy and when switching evaluation modes.
 */
int
col_session_free_diff_arrangements(wl_col_session_t *cs)
{
    if (!cs)
        return EINVAL;
    if (diff_registry_has_pins(cs) || cs->diff_txn_count > 0)
        return EBUSY;
    for (uint32_t i = 0; i < cs->diff_arr_count; i++) {
        wl_session_source_close_progress(&cs->base);
        free(cs->diff_arr_entries[i].rel_name);
        free(cs->diff_arr_entries[i].key_cols);
        col_diff_arrangement_t *arr = cs->diff_arr_entries[i].diff_arr;
        if (arr && arr->ledger) {
            wl_mem_ledger_free(arr->ledger, WL_MEM_SUBSYS_ARRANGEMENT,
                col_diff_arrangement_bytes(arr));
            arr->ledger = NULL;
            wl_session_source_close_progress(&cs->base);
        }
        col_diff_arrangement_destroy(arr);
    }
    wl_session_source_close_progress(&cs->base);
    free(cs->diff_arr_entries);
    uint64_t metadata_and_array_bytes;
    if (!wl_columnar_memory_size_add(
            cs->diff_arr_registry_reserved_bytes,
            cs->diff_arr_registry_metadata_reserved_bytes,
            &metadata_and_array_bytes))
        abort();
    if (metadata_and_array_bytes > 0)
        wl_mem_ledger_free(&cs->mem_ledger, WL_MEM_SUBSYS_ARRANGEMENT,
            metadata_and_array_bytes);
    if (cs->diff_arr_registry_reservation.identity
        == &cs->diff_arr_registry_reservation) {
        uint64_t state = atomic_load_explicit(
            &cs->diff_arr_registry_reservation.state, memory_order_acquire);
        if (state == WL_COLUMNAR_MEMORY_RESERVATION_RESERVED) {
            if (!wl_columnar_memory_rollback(
                    &cs->diff_arr_registry_reservation))
                abort();
        } else if (state == WL_COLUMNAR_MEMORY_RESERVATION_COMMITTED) {
            if (!wl_columnar_memory_release(
                    &cs->diff_arr_registry_reservation))
                abort();
        }
    }
    wl_columnar_memory_reservation_init(
        &cs->diff_arr_registry_reservation);
    cs->diff_arr_registry_reserved_bytes = 0;
    cs->diff_arr_registry_metadata_reserved_bytes = 0;
    cs->diff_arr_entries = NULL;
    cs->diff_arr_count = 0;
    cs->diff_arr_cap = 0;
    return 0;
}

/*
 * col_diff_arr_entry_clone - Deep-copy a single differential arrangement entry.
 *
 * Clones rel_name, key_cols, and the diff_arrangement for a K-fusion worker (#274).
 * On success, dst owns all allocations. On failure, dst is zeroed.
 *
 * Returns: 0 on success, ENOMEM on allocation failure.
 */
static int
col_diff_arr_entry_clone(const col_diff_arr_entry_t *src,
    col_diff_arr_entry_t *dst,
    wl_columnar_memory_governor_ref_t *memory_governor)
{
    memset(dst, 0, sizeof(*dst));

    if (!src || !src->rel_name)
        return ENOMEM;

    dst->rel_name = wl_strdup(src->rel_name);
    if (!dst->rel_name)
        return ENOMEM;

    if (src->key_count > 0) {
        dst->key_cols = (uint32_t *)malloc(src->key_count * sizeof(uint32_t));
        if (!dst->key_cols) {
            free(dst->rel_name);
            memset(dst, 0, sizeof(*dst));
            return ENOMEM;
        }
        memcpy(dst->key_cols, src->key_cols, src->key_count * sizeof(uint32_t));
    }
    dst->key_count = src->key_count;

    if (src->diff_arr) {
        col_diff_arrangement_t cold = { 0 };
        wl_columnar_memory_admission_status_t status =
            WL_COLUMNAR_MEMORY_ADMISSION_OK;
        cold.key_cols = src->diff_arr->key_cols;
        cold.key_count = src->diff_arr->key_count;
        cold.worker_id = src->diff_arr->worker_id;
        dst->diff_arr =
            col_diff_arrangement_deep_copy_with_memory_governor_status(
            &cold, memory_governor, &status);
        if (!dst->diff_arr) {
            free(dst->key_cols);
            free(dst->rel_name);
            memset(dst, 0, sizeof(*dst));
            return status
                   == WL_COLUMNAR_MEMORY_ADMISSION_DENIED ? ENOSPC
                : status
                   == WL_COLUMNAR_MEMORY_ADMISSION_OVERFLOW ? EOVERFLOW
                : ENOMEM;
        }
        dst->diff_arr->source_snapshot
            = (col_relation_snapshot_t){ 0, 0, 0 };
        dst->diff_arr->indexed_rows = 0;
        dst->diff_arr->base_nrows = 0;
        dst->diff_arr->current_nrows = 0;
    }
    dst->generation = src->generation ? src->generation : 1u;
    dst->pin_count = 0;
    dst->invalidation_deferred = false;

    return 0;
}

int
col_diff_arr_entries_registry_size(const col_diff_arr_entry_t *src,
    uint32_t count, uint64_t *array_bytes, uint64_t *metadata_bytes)
{
    uint64_t array_size;
    uint64_t metadata_size = 0;
    if (!array_bytes || !metadata_bytes || (count > 0 && !src)
        || !wl_columnar_memory_size_mul(count, sizeof(*src), &array_size)
        || array_size > SIZE_MAX)
        return EOVERFLOW;
    for (uint32_t i = 0; i < count; i++) {
        uint64_t name_size;
        uint64_t key_size;
        uint64_t entry_size;
        if (!src[i].rel_name
            || (src[i].key_count > 0 && !src[i].key_cols))
            return EINVAL;
        size_t name_length = strlen(src[i].rel_name);
        if (name_length >= UINT64_MAX
            || !wl_columnar_memory_size_add((uint64_t)name_length, 1u,
            &name_size)
            || !wl_columnar_memory_size_mul(src[i].key_count,
            sizeof(*src[i].key_cols), &key_size)
            || !wl_columnar_memory_size_add(name_size, key_size,
            &entry_size)
            || !wl_columnar_memory_size_add(metadata_size, entry_size,
            &metadata_size))
            return EOVERFLOW;
        if (src[i].diff_arr
            && src[i].diff_arr->key_count > 0
            && !src[i].diff_arr->key_cols)
            return EINVAL;
    }
    if (metadata_size > SIZE_MAX)
        return EOVERFLOW;
    *array_bytes = array_size;
    *metadata_bytes = metadata_size;
    return 0;
}

/*
 * col_diff_arr_entries_clone - Deep-copy a differential arrangement registry (#274).
 *
 * Creates an independent copy of `count` entries for a K-fusion worker.
 * On success, *out_entries owns all allocations and *out_cap equals count.
 * On failure, *out_entries is NULL.
 *
 * Returns: 0 on success, ENOMEM on allocation failure.
 */
int
col_diff_arr_entries_clone(const col_diff_arr_entry_t *src, uint32_t count,
    col_diff_arr_entry_t **out_entries, uint32_t *out_cap,
    wl_columnar_memory_governor_ref_t *memory_governor)
{
    uint64_t array_bytes;
    uint64_t metadata_bytes;
    int size_rc = col_diff_arr_entries_registry_size(src, count,
            &array_bytes, &metadata_bytes);
    (void)array_bytes;
    (void)metadata_bytes;
    if (size_rc != 0)
        return size_rc;
    if (!out_entries || !out_cap)
        return EINVAL;
    *out_entries = NULL;
    *out_cap = 0;

    if (count == 0)
        return 0;

    col_diff_arr_entry_t *cloned
        = (col_diff_arr_entry_t *)calloc(count, sizeof(col_diff_arr_entry_t));
    if (!cloned)
        return ENOMEM;

    for (uint32_t i = 0; i < count; i++) {
        int clone_rc = col_diff_arr_entry_clone(&src[i], &cloned[i],
                memory_governor);
        if (clone_rc != 0) {
            for (uint32_t j = 0; j < i; j++) {
                free(cloned[j].rel_name);
                free(cloned[j].key_cols);
                col_diff_arrangement_destroy(cloned[j].diff_arr);
            }
            free(cloned);
            return clone_rc;
        }
    }

    *out_entries = cloned;
    *out_cap = count;
    return 0;
}

/* Controlled session image: raw differential APIs retain their own protocol. */
#ifdef WL_SESSION_TEST_HOOKS
void (*wl_columnar_arrangement_test_diff_checkpoint)(wl_evaluation_control_t *,
    unsigned, uint64_t);
bool (*wl_columnar_arrangement_test_diff_fail_allocation)(
    wl_evaluation_control_t *, uint64_t,
    wl_columnar_arrangement_test_diff_alloc_site_t, size_t);

static void *
wl_columnar_arrangement_diff_allocate(size_t bytes,
    wl_columnar_arrangement_test_diff_alloc_site_t site,
    wl_evaluation_control_t *control, uint64_t id)
{
    if (wl_columnar_arrangement_test_diff_fail_allocation
        && wl_columnar_arrangement_test_diff_fail_allocation(control, id,
        site, bytes)) return NULL;
    return malloc(bytes);
}
#else
/* Drop test descriptors entirely from the ordinary production malloc path. */
#define wl_columnar_arrangement_diff_allocate(bytes, site, control, \
            id) malloc(bytes)
#endif

static int
wl_columnar_arrangement_diff_pay(wl_evaluation_control_t *control, uint64_t id,
    unsigned phase, uint64_t progress)
{
    int rc = wl_evaluation_control_charge_attempt(control, id,
            WL_COLUMNAR_ARRANGEMENT_DIFF_PAY_WORK);
    if (rc) return rc;
#ifdef WL_SESSION_TEST_HOOKS
    if (wl_columnar_arrangement_test_diff_checkpoint)
        wl_columnar_arrangement_test_diff_checkpoint(control, phase, progress);
#else
    (void)phase; (void)progress;
#endif
    return wl_evaluation_control_charge_attempt(control, id, 0);
}

static int
wl_columnar_arrangement_diff_reserve(wl_col_session_t *sess,
    wl_columnar_memory_reservation_t *credit, uint64_t bytes,
    wl_evaluation_control_t *control, uint64_t id)
{
    wl_columnar_memory_reservation_init(credit);
    if (!sess->memory_governor) return 0;
    wl_columnar_memory_admission_status_t status;
    int rc = wl_columnar_memory_governor_reserve_checked_attempt_controlled(
        wl_columnar_memory_governor_ref_get(sess->memory_governor), bytes,
        credit, &status, control, id);
    if (rc) return rc;
    if (status == WL_COLUMNAR_MEMORY_ADMISSION_OK ||
        status == WL_COLUMNAR_MEMORY_ADMISSION_ADVISORY) return 0;
    /* Denied admission leaves RELEASED diagnostic payload (bytes/governor),
    * not owned credit. Restore this fresh token before generic draining. */
    wl_columnar_memory_reservation_init(credit);
    if (status == WL_COLUMNAR_MEMORY_ADMISSION_DENIED) {
        sess->memory_budget_denied = true; return ENOSPC;
    }
    return status == WL_COLUMNAR_MEMORY_ADMISSION_OVERFLOW ? EOVERFLOW : EINVAL;
}

static int
wl_columnar_arrangement_diff_credit_commit(wl_col_session_t *sess,
    wl_columnar_memory_reservation_t *credit, const void *owner,
    wl_evaluation_control_t *control, uint64_t id)
{
    if (!sess->memory_governor) return 0;
    bool committed = false;
    int rc = wl_columnar_memory_governor_commit_attempt_controlled(credit,
            owner, &committed, control, id);
    return rc ? rc : committed ? 0 : EINVAL;
}

static int
wl_columnar_arrangement_diff_name_bytes(const char *name, uint64_t *bytes,
    wl_evaluation_control_t *control, uint64_t id)
{
    if (!name) return EINVAL;
    for (size_t i = 0; ; ++i) {
        int rc = wl_columnar_arrangement_diff_pay(control, id, 1, i);
        if (rc) return rc;
        if (*bytes == UINT64_MAX || i == SIZE_MAX) return EOVERFLOW;
        ++*bytes;
        if (!name[i]) return 0;
    }
}

static int
wl_columnar_arrangement_diff_metadata(
    wl_columnar_arrangement_diff_attempt_t *tx, wl_col_session_t *sess,
    uint32_t slot, const char *name, const uint32_t *keys, uint32_t count,
    wl_evaluation_control_t *control, uint64_t id)
{
    uint64_t length = 0, key_bytes = 0, total = 0;
    int rc = wl_columnar_arrangement_diff_name_bytes(name, &length, control,
            id);
    if (rc) return rc;
    if (!wl_columnar_memory_size_mul(count, sizeof(uint32_t), &key_bytes)
        || !wl_columnar_memory_size_add(length, key_bytes, &total)
        || total > tx->metadata_limit - tx->metadata_bytes
        || !length || length > SIZE_MAX ||
        key_bytes > SIZE_MAX) return EOVERFLOW;
    col_diff_arr_entry_t *entry = &tx->image[slot];
    rc = wl_columnar_arrangement_diff_pay(control, id, 2, slot);
    if (rc) return rc;
    entry->rel_name = wl_columnar_arrangement_diff_allocate((size_t)length,
            WL_COLUMNAR_ARRANGEMENT_TEST_DIFF_ALLOC_NAME, control, id);
    if (!entry->rel_name) return ENOMEM;
    tx->metadata_bytes += length;
    wl_mem_ledger_alloc(&sess->mem_ledger, WL_MEM_SUBSYS_ARRANGEMENT, length);
    for (size_t i = 0; i < length; ++i) {
        rc = wl_columnar_arrangement_diff_pay(control, id, 3, i);
        if (rc) return rc;
        entry->rel_name[i] = i + 1 == length ? 0 : name[i];
    }
    rc = wl_columnar_arrangement_diff_pay(control, id, 2, slot);
    if (rc) return rc;
    entry->key_cols = wl_columnar_arrangement_diff_allocate((size_t)key_bytes,
            WL_COLUMNAR_ARRANGEMENT_TEST_DIFF_ALLOC_METADATA_KEYS, control, id);
    if (!entry->key_cols) return ENOMEM;
    tx->metadata_bytes += key_bytes;
    wl_mem_ledger_alloc(&sess->mem_ledger, WL_MEM_SUBSYS_ARRANGEMENT,
        key_bytes);
    entry->key_count = count;
    for (uint32_t i = 0; i < count; ++i) {
        rc = wl_columnar_arrangement_diff_pay(control, id, 4, i);
        if (rc) return rc;
        entry->key_cols[i] = keys[i];
    }
    return 0;
}

static int
wl_columnar_arrangement_diff_image(
    wl_columnar_arrangement_diff_attempt_t *tx, wl_col_session_t *sess,
    const wl_plan_op_t *ops, uint32_t op_count,
    wl_evaluation_control_t *control, uint64_t id)
{
    int rc = wl_columnar_arrangement_diff_pay(control, id, 0, 0);
    if (rc) return rc;
    if (sess->diff_txn_count) return ENOTSUP;
    if (sess->diff_arr_count > sess->diff_arr_cap
        || (sess->diff_arr_count && !sess->diff_arr_entries)) return EINVAL;
    if (op_count > UINT32_MAX - sess->diff_arr_count) return EOVERFLOW;
    tx->started = true;
    sess->diff_txn_count = 1; /* excludes raw get/pin/grow/free until drain */
    tx->original = sess->diff_arr_entries;
    tx->old_count = sess->diff_arr_count; tx->old_capacity = sess->diff_arr_cap;
    tx->capacity = tx->old_count + op_count;
    if (!wl_columnar_memory_size_add(sess->diff_arr_registry_reserved_bytes,
        sess->diff_arr_registry_metadata_reserved_bytes, &tx->old_bytes))
        return EOVERFLOW;
    wl_columnar_memory_reservation_init(&tx->old_credit);
    wl_columnar_memory_reservation_init(&tx->retire_credit);
    if (!tx->capacity || !wl_columnar_memory_size_mul(tx->capacity,
        sizeof(*tx->image), &tx->array_bytes)
        || !wl_columnar_memory_size_mul(tx->capacity, sizeof(*tx->slots),
        &tx->slots_bytes)
        || tx->array_bytes > SIZE_MAX || tx->slots_bytes > SIZE_MAX)
        return EOVERFLOW;
    for (uint32_t i = 0; i < tx->old_count; ++i) {
        rc = wl_columnar_arrangement_diff_pay(control, id, 0, i);
        if (rc) return rc;
        const col_diff_arr_entry_t *entry = &tx->original[i];
        if (entry->pin_count || entry->transaction_pending ||
            entry->invalidation_deferred) return ENOTSUP;
        if (!entry->diff_arr || !entry->key_count || !entry->key_cols
            || !entry->generation || entry->generation == UINT64_MAX)
            return EINVAL;
        if (sess->controlled_denial_report)
            entry->diff_arr->memory_budget_denial_pending = false;
        for (uint32_t j = 0; j < i; ++j) {
            rc = wl_columnar_arrangement_diff_pay(control, id, 0, j);
            if (rc) return rc;
            if (tx->original[j].diff_arr == entry->diff_arr) return EINVAL;
        }
        rc = wl_columnar_arrangement_diff_name_bytes(entry->rel_name,
                &tx->metadata_limit, control, id);
        if (rc) return rc;
        if (!wl_columnar_memory_size_add(tx->metadata_limit,
            (uint64_t)entry->key_count * sizeof(uint32_t),
            &tx->metadata_limit)) return EOVERFLOW;
    }
    /* All copied JOIN spellings are an admitted upper bound, including
     * ineligible or repeated requests. Unallocated slack is retired in prepare. */
    for (uint32_t i = 0; i < op_count; ++i) {
        rc = wl_columnar_arrangement_diff_pay(control, id, 0, i);
        if (rc) return rc;
        if (ops[i].op != WL_PLAN_OP_JOIN || !ops[i].key_count
            || !ops[i].right_relation) continue;
        rc = wl_columnar_arrangement_diff_name_bytes(ops[i].right_relation,
                &tx->metadata_limit, control, id);
        if (rc) return rc;
        if (!wl_columnar_memory_size_add(tx->metadata_limit,
            (uint64_t)ops[i].key_count * sizeof(uint32_t),
            &tx->metadata_limit)) return EOVERFLOW;
    }
    uint64_t total = 0;
    if (!wl_columnar_memory_size_add(tx->array_bytes, tx->metadata_limit,
        &total)) return EOVERFLOW;
    rc = wl_columnar_arrangement_diff_reserve(sess, &tx->image_credit, total,
            control, id);
    if (rc) return rc;
    rc = wl_columnar_arrangement_diff_pay(control, id, 2, tx->array_bytes);
    if (rc) return rc;
    tx->image = wl_columnar_arrangement_diff_allocate((size_t)tx->array_bytes,
            WL_COLUMNAR_ARRANGEMENT_TEST_DIFF_ALLOC_IMAGE, control, id);
    if (!tx->image) return ENOMEM;
    tx->image_charged = true;
    wl_mem_ledger_alloc(&sess->mem_ledger, WL_MEM_SUBSYS_ARRANGEMENT,
        tx->array_bytes);
    for (size_t i = 0; i < tx->array_bytes; ++i) {
        rc = wl_columnar_arrangement_diff_pay(control, id, 5, i);
        if (rc) return rc;
        ((unsigned char *)tx->image)[i] = 0;
    }
    rc = wl_columnar_arrangement_diff_reserve(sess, &tx->slots_credit,
            tx->slots_bytes, control, id);
    if (rc) return rc;
    rc = wl_columnar_arrangement_diff_pay(control, id, 2, tx->slots_bytes);
    if (rc) return rc;
    const size_t allocated_slots = (size_t)tx->slots_bytes;
    tx->slots = wl_columnar_arrangement_diff_allocate(allocated_slots,
            WL_COLUMNAR_ARRANGEMENT_TEST_DIFF_ALLOC_SLOTS, control, id);
    if (!tx->slots) return ENOMEM;
    tx->slots_charged = true;
    wl_mem_ledger_alloc(&sess->mem_ledger, WL_MEM_SUBSYS_ARRANGEMENT,
        tx->slots_bytes);
    rc = wl_columnar_arrangement_diff_credit_commit(sess, &tx->slots_credit,
            tx, control, id);
    if (rc) return rc;
    for (size_t i = 0; i < tx->slots_bytes; ++i) {
        rc = wl_columnar_arrangement_diff_pay(control, id, 5, i);
        if (rc) return rc;
        ((unsigned char *)tx->slots)[i] = 0;
    }
    for (uint32_t i = 0; i < tx->old_count; ++i) {
        rc = wl_columnar_arrangement_diff_pay(control, id, 6, i);
        if (rc) return rc;
        if (i >= allocated_slots / sizeof(*tx->slots)) return EINVAL;
        tx->count = i + 1;
        tx->image[i].diff_arr = tx->original[i].diff_arr;
        tx->image[i].generation = tx->original[i].generation;
        tx->slots[i].generation = tx->original[i].generation;
        rc = wl_columnar_arrangement_diff_metadata(tx, sess, i,
                tx->original[i].rel_name, tx->original[i].key_cols,
                tx->original[i].key_count, control, id);
        if (rc) return rc;
    }
    tx->ready = true;
    return 0;
}

static int
wl_columnar_arrangement_diff_build(
    wl_columnar_arrangement_diff_attempt_t *tx, wl_col_session_t *sess,
    uint32_t slot, const uint32_t *keys, uint32_t key_count, uint32_t rows,
    wl_evaluation_control_t *control, uint64_t id)
{
    uint32_t buckets = 1;
    while (buckets < (uint64_t)rows * 2) {
        int rc = wl_columnar_arrangement_diff_pay(control, id, 7, buckets);
        if (rc) return rc;
        if (buckets > UINT32_MAX / 2) return EOVERFLOW;
        buckets *= 2;
    }
    uint64_t key_bytes = (uint64_t)key_count * sizeof(uint32_t);
    uint64_t head_bytes = (uint64_t)buckets * sizeof(uint32_t);
    uint64_t next_bytes = (uint64_t)rows * sizeof(uint32_t), total = 0;
    if (key_bytes > SIZE_MAX || head_bytes > SIZE_MAX || next_bytes > SIZE_MAX
        || !wl_columnar_memory_size_add(sizeof(col_diff_arrangement_t),
        key_bytes + head_bytes + next_bytes, &total)) return EOVERFLOW;
    int rc = wl_columnar_arrangement_diff_reserve(sess, &tx->build_credit,
            total, control, id);
    if (rc) return rc;
    rc = wl_columnar_arrangement_diff_pay(control, id, 2, total);
    if (rc) return rc;
    tx->building = wl_columnar_arrangement_diff_allocate(sizeof(*tx->building),
            WL_COLUMNAR_ARRANGEMENT_TEST_DIFF_ALLOC_HEADER, control, id);
    if (!tx->building) return ENOMEM;
    tx->building_initialized = false;
    for (size_t i = 0; i < sizeof(*tx->building); ++i) {
        rc = wl_columnar_arrangement_diff_pay(control, id, 8, i);
        if (rc) return rc;
        ((unsigned char *)tx->building)[i] = 0;
    }
    col_diff_arrangement_t *arr = tx->building;
    rc = wl_columnar_arrangement_diff_pay(control, id, 8, sizeof(*arr));
    if (rc) return rc;
    wl_columnar_memory_reservation_init(&arr->reservation);
    tx->building_initialized = true;
    arr->memory_governor = sess->memory_governor;
    wl_columnar_memory_governor_ref_retain(arr->memory_governor);
    if (sess->memory_governor && !wl_columnar_memory_reservation_move(
            &arr->reservation, &tx->build_credit)) return EINVAL;
    rc = wl_columnar_arrangement_diff_credit_commit(sess, &arr->reservation,
            arr, control, id);
    if (rc) return rc;
    arr->reserved_bytes = total;
    arr->key_count = key_count; arr->nbuckets = buckets; arr->ht_cap = rows;
    rc = wl_columnar_arrangement_diff_pay(control, id, 2, key_bytes);
    if (rc) return rc;
    arr->key_cols = wl_columnar_arrangement_diff_allocate((size_t)key_bytes,
            WL_COLUMNAR_ARRANGEMENT_TEST_DIFF_ALLOC_KEYS, control, id);
    if (!arr->key_cols) return ENOMEM;
    rc = wl_columnar_arrangement_diff_pay(control, id, 2, head_bytes);
    if (rc) return rc;
    arr->ht_head = wl_columnar_arrangement_diff_allocate((size_t)head_bytes,
            WL_COLUMNAR_ARRANGEMENT_TEST_DIFF_ALLOC_HEADS, control, id);
    if (!arr->ht_head) return ENOMEM;
    rc = wl_columnar_arrangement_diff_pay(control, id, 2, next_bytes);
    if (rc) return rc;
    arr->ht_next = wl_columnar_arrangement_diff_allocate((size_t)next_bytes,
            WL_COLUMNAR_ARRANGEMENT_TEST_DIFF_ALLOC_NEXT, control, id);
    if (!arr->ht_next) return ENOMEM;
    for (uint32_t i = 0; i < key_count; ++i) {
        rc = wl_columnar_arrangement_diff_pay(control, id, 4, i);
        if (rc) return rc;
        arr->key_cols[i] = keys[i];
    }
    for (uint32_t i = 0; i < buckets; ++i) {
        rc = wl_columnar_arrangement_diff_pay(control, id, 9, i);
        if (rc) return rc;
        arr->ht_head[i] = 0;
    }
    for (uint32_t i = 0; i < rows; ++i) {
        rc = wl_columnar_arrangement_diff_pay(control, id, 9, i);
        if (rc) return rc;
        arr->ht_next[i] = 0;
    }
    rc = wl_columnar_arrangement_diff_pay(control, id, 10, slot);
    if (rc) return rc;
    col_diff_arrangement_attach_ledger(arr, &sess->mem_ledger);
    wl_evaluation_control_held_progress(control, id);
    tx->image[slot].diff_arr = arr; tx->slots[slot].owned = true;
    tx->image[slot].generation = tx->slots[slot].generation + 1;
    tx->building = NULL; tx->building_initialized = false;
    return 0;
}

int
wl_columnar_arrangement_diff_attempt_index(
    wl_columnar_arrangement_diff_attempt_t *tx, wl_col_session_t *sess,
    const wl_plan_op_t *ops, uint32_t op_count, const col_rel_t *source,
    const char *name, const uint32_t *keys, uint32_t count,
    wl_evaluation_control_t *control, uint64_t id,
    col_diff_arrangement_t **out, bool *build)
{
    *out = NULL; *build = false;
    int rc;
    if (!tx->started) {
        rc = wl_columnar_arrangement_diff_image(tx, sess, ops, op_count,
                control, id);
        if (rc) return rc;
    }
    if (!tx->ready || tx->prepared || tx->committed) return EINVAL;
    uint32_t slot = tx->count;
    for (uint32_t i = 0; i < tx->count; ++i) {
        rc = wl_columnar_arrangement_diff_pay(control, id, 11, i);
        if (rc) return rc;
        if (tx->image[i].key_count != count) continue;
        bool equal = true;
        for (size_t c = 0; ; ++c) {
            rc = wl_columnar_arrangement_diff_pay(control, id, 11, c);
            if (rc) return rc;
            if (name[c] != tx->image[i].rel_name[c]) {
                equal = false; break;
            }
            if (!name[c]) break;
        }
        if (!equal) continue;
        for (uint32_t c = 0; c < count; ++c) {
            rc = wl_columnar_arrangement_diff_pay(control, id, 11, c);
            if (rc) return rc;
            if (keys[c] != tx->image[i].key_cols[c]) {
                equal = false; break;
            }
        }
        if (equal) {
            slot = i; break;
        }
    }
    col_relation_snapshot_t snapshot = wl_columnar_relation_snapshot(source);
    if (slot == tx->count) {
        if (slot == tx->capacity) return EOVERFLOW;
        ++tx->count;
        rc = wl_columnar_arrangement_diff_metadata(tx, sess, slot, name,
                keys, count, control, id);
        if (rc) return rc;
    }
    col_diff_arrangement_t *arr = tx->image[slot].diff_arr;
    bool valid = arr && arr->worker_id == 0 && arr->key_count == count
        && arr->key_cols && arr->ht_head && arr->ht_next && arr->nbuckets
        && !(arr->nbuckets & (arr->nbuckets - 1))
        && arr->ht_cap >= source->nrows && arr->indexed_rows == source->nrows
        && arr->current_nrows == source->nrows
        && wl_columnar_relation_snapshot_equal(arr->source_snapshot, snapshot);
    if (tx->slots[slot].source && (tx->slots[slot].source != source ||
        !wl_columnar_relation_snapshot_equal(tx->slots[slot].snapshot,
        snapshot)))
        return EINVAL;
    if (valid && !tx->slots[slot].source) {
        for (uint32_t k = 0; k < count; ++k) {
            rc = wl_columnar_arrangement_diff_pay(control, id, 12, k);
            if (rc) return rc;
            if (arr->key_cols[k] != keys[k]) valid = false;
        }
        for (uint32_t b = 0; b < arr->nbuckets; ++b) {
            rc = wl_columnar_arrangement_diff_pay(control, id, 12, b);
            if (rc) return rc;
            if (arr->ht_head[b] > source->nrows) valid = false;
        }
        for (uint32_t r = 0; r < source->nrows; ++r) {
            rc = wl_columnar_arrangement_diff_pay(control, id, 12, r);
            if (rc) return rc;
            /* Native builders index in ascending order: links strictly
             * decrease, excluding cycles as well as out-of-range rows. */
            if (arr->ht_next[r] > r) valid = false;
        }
    }
    if (!valid) {
        if (tx->slots[slot].owned) return EINVAL;
        rc = wl_columnar_arrangement_diff_build(tx, sess, slot, keys, count,
                source->nrows, control, id);
        if (rc) return rc;
        arr = tx->image[slot].diff_arr; *build = true;
    }
    rc = wl_columnar_arrangement_diff_pay(control, id, valid ? 13 : 14, slot);
    if (rc) return rc;
    tx->slots[slot].source = source; tx->slots[slot].snapshot = snapshot;
    *out = arr;
    return 0;
}

int
wl_columnar_arrangement_diff_attempt_prepare(
    wl_columnar_arrangement_diff_attempt_t *tx, wl_col_session_t *sess,
    wl_evaluation_control_t *control, uint64_t id)
{
    if (!tx->started || tx->prepared) return 0;
    int rc = wl_columnar_arrangement_diff_pay(control, id, 15, tx->validate);
    if (rc) return rc;
    if (!tx->ready || sess->diff_txn_count != 1
        || sess->diff_arr_entries != tx->original
        || sess->diff_arr_count != tx->old_count
        || sess->diff_arr_cap != tx->old_capacity) return EINVAL;
    if (tx->validate < tx->old_count) {
        uint32_t i = tx->validate;
        const col_diff_arr_entry_t *entry = &tx->original[i];
        if (entry->generation != tx->slots[i].generation || entry->pin_count
            || entry->transaction_pending || entry->invalidation_deferred)
            return EINVAL;
        ++tx->validate; return EAGAIN;
    }
    if (tx->validate - tx->old_count < tx->count) {
        uint32_t i = tx->validate - tx->old_count;
        const col_rel_t *source = tx->slots[i].source;
        if (source && (!wl_columnar_relation_snapshot_equal(
                tx->slots[i].snapshot, wl_columnar_relation_snapshot(source))
            || !tx->image[i].diff_arr
            || !wl_columnar_relation_snapshot_equal(tx->slots[i].snapshot,
            tx->image[i].diff_arr->source_snapshot)
            || tx->image[i].diff_arr->indexed_rows != source->nrows))
            return EINVAL;
        ++tx->validate; return EAGAIN;
    }
    uint64_t total = tx->array_bytes + tx->metadata_bytes;
    if (sess->memory_governor) {
        if (tx->prepare_phase == 0) {
            if (tx->image_credit.bytes > total) {
                rc = wl_columnar_memory_reserved_trim_begin(&tx->image_credit,
                        total, &tx->trim);
                if (rc) return rc;
            }
            tx->prepare_phase = 1; return EAGAIN;
        }
        if (tx->prepare_phase == 1) {
            if (tx->trim.identity) {
                rc = wl_columnar_memory_reserved_trim_advance(&tx->trim);
                if (rc) return rc;
            }
            tx->prepare_phase = 2; return EAGAIN;
        }
        if (tx->prepare_phase == 2) {
            rc = wl_columnar_arrangement_diff_credit_commit(sess,
                    &tx->image_credit, sess, control, id);
            if (rc) return rc;
            tx->prepare_phase = 3; return EAGAIN;
        }
        if (tx->old_bytes &&
            (sess->diff_arr_registry_reservation.identity !=
            &sess->diff_arr_registry_reservation ||
            sess->diff_arr_registry_reservation.bytes != tx->old_bytes ||
            atomic_load_explicit(&sess->diff_arr_registry_reservation.state,
            memory_order_acquire) != WL_COLUMNAR_MEMORY_RESERVATION_COMMITTED))
            return EINVAL;
    }
    tx->prepared = true;
    return 0;
}

void
wl_columnar_arrangement_diff_attempt_commit(
    wl_columnar_arrangement_diff_attempt_t *tx, wl_col_session_t *sess)
{
    if (!tx->started) return;
    if (!tx->prepared || tx->committed) abort();
    /* The host's prepaid cutoff owns these fixed moves and pointer stores.
     * No callbacks, allocation, credit refunds or reclamation occur here. */
    if (sess->memory_governor) {
        if (tx->old_bytes && !wl_columnar_memory_reservation_move(
                &tx->old_credit, &sess->diff_arr_registry_reservation)) abort();
        if (!wl_columnar_memory_reservation_move(
                &sess->diff_arr_registry_reservation,
                &tx->image_credit)) abort();
    }
    sess->diff_arr_entries = tx->image;
    sess->diff_arr_count = tx->count; sess->diff_arr_cap = tx->capacity;
    sess->diff_arr_registry_reserved_bytes = tx->array_bytes;
    sess->diff_arr_registry_metadata_reserved_bytes = tx->metadata_bytes;
    tx->committed = true;
}

static int
wl_columnar_arrangement_diff_finish_credit(
    wl_columnar_memory_reservation_t *credit)
{
    if (!credit->identity || !credit->governor || !credit->bytes) return 0;
    bool done = false;
    int rc = wl_columnar_memory_reservation_finish_step(credit, false, &done);
    return rc ? rc : done ? 0 : EAGAIN;
}

enum {
    WL_COLUMNAR_ARRANGEMENT_DIFF_RETIRE_SNAPSHOT,
    WL_COLUMNAR_ARRANGEMENT_DIFF_RETIRE_HEAD_FREE,
    WL_COLUMNAR_ARRANGEMENT_DIFF_RETIRE_NEXT_FREE,
    WL_COLUMNAR_ARRANGEMENT_DIFF_RETIRE_KEYS_FREE,
    WL_COLUMNAR_ARRANGEMENT_DIFF_RETIRE_HEADER_FREE,
    WL_COLUMNAR_ARRANGEMENT_DIFF_RETIRE_LEDGER,
    WL_COLUMNAR_ARRANGEMENT_DIFF_RETIRE_CREDIT,
    WL_COLUMNAR_ARRANGEMENT_DIFF_RETIRE_GOVERNOR,
    WL_COLUMNAR_ARRANGEMENT_DIFF_RETIRE_ACK,
};

enum {
    WL_COLUMNAR_ARRANGEMENT_DIFF_TAIL_ARRAY_FREE,
    WL_COLUMNAR_ARRANGEMENT_DIFF_TAIL_ARRAY_LEDGER,
    WL_COLUMNAR_ARRANGEMENT_DIFF_TAIL_ARRAY_CREDIT,
    WL_COLUMNAR_ARRANGEMENT_DIFF_TAIL_SLOTS_FREE,
    WL_COLUMNAR_ARRANGEMENT_DIFF_TAIL_SLOTS_LEDGER,
    WL_COLUMNAR_ARRANGEMENT_DIFF_TAIL_SLOTS_CREDIT,
    WL_COLUMNAR_ARRANGEMENT_DIFF_TAIL_ACK,
};

static int
wl_columnar_arrangement_diff_retire(wl_columnar_arrangement_diff_attempt_t *tx,
    wl_evaluation_control_t *control, uint64_t id)
{
    col_diff_arrangement_t *arr = tx->retiring;
    if (tx->retire_phase <= WL_COLUMNAR_ARRANGEMENT_DIFF_RETIRE_HEADER_FREE &&
        !arr) return EINVAL;
    switch (tx->retire_phase) {
    case WL_COLUMNAR_ARRANGEMENT_DIFF_RETIRE_SNAPSHOT:
        tx->retire_governor = arr->memory_governor;
        tx->retire_ledger = arr->ledger;
        tx->retire_bytes = col_diff_arrangement_bytes(arr);
        wl_evaluation_control_held_progress(control, id);
        if (arr->reservation.identity && arr->reservation.bytes
            && !wl_columnar_memory_reservation_move(&tx->retire_credit,
            &arr->reservation)) return EBUSY;
        tx->retire_phase = WL_COLUMNAR_ARRANGEMENT_DIFF_RETIRE_HEAD_FREE;
        return EAGAIN;
    case WL_COLUMNAR_ARRANGEMENT_DIFF_RETIRE_HEAD_FREE: free(arr->ht_head);
        arr->ht_head = NULL;
        tx->retire_phase = WL_COLUMNAR_ARRANGEMENT_DIFF_RETIRE_NEXT_FREE;
        return EAGAIN;
    case WL_COLUMNAR_ARRANGEMENT_DIFF_RETIRE_NEXT_FREE: free(arr->ht_next);
        arr->ht_next = NULL;
        tx->retire_phase = WL_COLUMNAR_ARRANGEMENT_DIFF_RETIRE_KEYS_FREE;
        return EAGAIN;
    case WL_COLUMNAR_ARRANGEMENT_DIFF_RETIRE_KEYS_FREE: free(arr->key_cols);
        arr->key_cols = NULL;
        tx->retire_phase = WL_COLUMNAR_ARRANGEMENT_DIFF_RETIRE_HEADER_FREE;
        return EAGAIN;
    case WL_COLUMNAR_ARRANGEMENT_DIFF_RETIRE_HEADER_FREE: free(arr);
        tx->retiring = NULL;
        /* The external journal, rather than the freed descriptor, owns all
         * remaining accounting, credit and governor obligations. */
        tx->retire_phase = WL_COLUMNAR_ARRANGEMENT_DIFF_RETIRE_LEDGER;
        return EAGAIN;
    case WL_COLUMNAR_ARRANGEMENT_DIFF_RETIRE_LEDGER:
        if (tx->retire_ledger) wl_mem_ledger_free(tx->retire_ledger,
                WL_MEM_SUBSYS_ARRANGEMENT, tx->retire_bytes);
        tx->retire_ledger = NULL; tx->retire_bytes = 0;
        tx->retire_phase = WL_COLUMNAR_ARRANGEMENT_DIFF_RETIRE_CREDIT;
        return EAGAIN;
    case WL_COLUMNAR_ARRANGEMENT_DIFF_RETIRE_CREDIT: {
        int rc = wl_columnar_arrangement_diff_finish_credit(&tx->retire_credit);
        if (rc) return rc;
        tx->retire_phase = WL_COLUMNAR_ARRANGEMENT_DIFF_RETIRE_GOVERNOR;
        return EAGAIN;
    }
    case WL_COLUMNAR_ARRANGEMENT_DIFF_RETIRE_GOVERNOR:
        wl_columnar_memory_governor_ref_release(tx->retire_governor);
        tx->retire_governor = NULL;
        tx->retire_phase = WL_COLUMNAR_ARRANGEMENT_DIFF_RETIRE_ACK;
        return EAGAIN;
    case WL_COLUMNAR_ARRANGEMENT_DIFF_RETIRE_ACK:
        tx->retire_phase = WL_COLUMNAR_ARRANGEMENT_DIFF_RETIRE_SNAPSHOT;
        return 0;
    default: return EINVAL;
    }
}

/* These selectors never follow an arrangement or registry after its physical
 * free. The actual serialized parent proves the owning Tx before entry. */
typedef enum {
    WL_COLUMNAR_ARRANGEMENT_DIFF_LEDGER_NONE,
    WL_COLUMNAR_ARRANGEMENT_DIFF_LEDGER_RETIRED,
    WL_COLUMNAR_ARRANGEMENT_DIFF_LEDGER_ARRAY,
    WL_COLUMNAR_ARRANGEMENT_DIFF_LEDGER_SLOTS
} wl_columnar_arrangement_diff_ledger_target_t;

static wl_columnar_arrangement_diff_ledger_target_t
wl_columnar_arrangement_diff_ledger_target(
    const wl_columnar_arrangement_diff_attempt_t *tx)
{
    uint32_t count = tx->committed ? tx->old_count : tx->count;
    if (((tx->building && tx->building_initialized)
        || (tx->cleanup_index < count && tx->cleanup_phase == 1))
        && tx->retire_phase == WL_COLUMNAR_ARRANGEMENT_DIFF_RETIRE_LEDGER)
        return WL_COLUMNAR_ARRANGEMENT_DIFF_LEDGER_RETIRED;
    if (tx->building || tx->cleanup_index != count)
        return WL_COLUMNAR_ARRANGEMENT_DIFF_LEDGER_NONE;
    if (tx->cleanup_phase == WL_COLUMNAR_ARRANGEMENT_DIFF_TAIL_ARRAY_LEDGER)
        return WL_COLUMNAR_ARRANGEMENT_DIFF_LEDGER_ARRAY;
    if (tx->cleanup_phase == WL_COLUMNAR_ARRANGEMENT_DIFF_TAIL_SLOTS_LEDGER)
        return WL_COLUMNAR_ARRANGEMENT_DIFF_LEDGER_SLOTS;
    return WL_COLUMNAR_ARRANGEMENT_DIFF_LEDGER_NONE;
}

static void
wl_columnar_arrangement_diff_ledger_advance(
    wl_columnar_arrangement_diff_attempt_t *tx,
    wl_columnar_arrangement_diff_ledger_target_t target)
{
    if (target == WL_COLUMNAR_ARRANGEMENT_DIFF_LEDGER_RETIRED) {
        tx->retire_ledger = NULL; tx->retire_bytes = 0;
        tx->retire_phase = WL_COLUMNAR_ARRANGEMENT_DIFF_RETIRE_CREDIT;
    } else if (target == WL_COLUMNAR_ARRANGEMENT_DIFF_LEDGER_ARRAY) {
        if (!tx->committed) tx->image_charged = false;
        tx->cleanup_phase = WL_COLUMNAR_ARRANGEMENT_DIFF_TAIL_ARRAY_CREDIT;
    } else {
        tx->slots_charged = false;
        tx->cleanup_phase = WL_COLUMNAR_ARRANGEMENT_DIFF_TAIL_SLOTS_CREDIT;
    }
}

static int
wl_columnar_arrangement_diff_ledger_finite(
    wl_columnar_arrangement_diff_attempt_t *tx, wl_col_session_t *sess,
    wl_columnar_arrangement_diff_ledger_target_t target,
    wl_evaluation_control_t *control, uint64_t id)
{
    wl_mem_ledger_t *ledger = &sess->mem_ledger;
    uint64_t bytes;
    if (target == WL_COLUMNAR_ARRANGEMENT_DIFF_LEDGER_RETIRED) {
        ledger = tx->retire_ledger; bytes = tx->retire_bytes;
    } else if (target == WL_COLUMNAR_ARRANGEMENT_DIFF_LEDGER_ARRAY) {
        bytes = tx->committed ? tx->old_bytes : tx->image_charged
            ? tx->array_bytes + tx->metadata_bytes : 0;
    } else bytes = tx->slots_charged ? tx->slots_bytes : 0;
    wl_columnar_mem_ledger_retirement_journal_t *j = &tx->ledger_journal;
    wl_columnar_mem_ledger_description_t *d = &j->description;
    if (!ledger || !bytes) {
        if (d->identity || j->report_valid) return EINVAL;
        int rc = wl_columnar_arrangement_diff_pay(control, id,
                tx->committed ? 17 : 16, tx->cleanup_index);
        if (rc) return rc;
        wl_columnar_arrangement_diff_ledger_advance(tx, target);
        return EAGAIN;
    }
    wl_columnar_mem_ledger_publication_request_t request = {
        WL_MEM_SUBSYS_ARRANGEMENT,
        WL_COLUMNAR_MEM_LEDGER_PUBLICATION_FREE, bytes
    };
    if (d->phase == WL_COLUMNAR_MEM_LEDGER_DESCRIPTION_INERT) {
        if (j->report_valid) return EINVAL;
        wl_evaluation_control_held_progress(control, id);
        int rc = wl_columnar_mem_ledger_publication_describe_controlled(d,
                tx, ledger, &request, 1, control, id);
        return rc ? rc : EAGAIN;
    }
    if (d->identity != d || d->parent != tx || d->ledger != ledger
        || d->control != control || d->count != 1
        || d->requests[0].subsystem != request.subsystem
        || d->requests[0].kind != request.kind
        || d->requests[0].bytes != request.bytes) return EINVAL;
    if (d->phase == WL_COLUMNAR_MEM_LEDGER_DESCRIPTION_DESCRIBED) {
        if (j->report_valid) return EINVAL;
        int rc =
            wl_columnar_mem_ledger_publication_try_commit_described_controlled(
            d, tx, control, id);
        return rc ? rc : EAGAIN;
    }
    if (d->phase != WL_COLUMNAR_MEM_LEDGER_DESCRIPTION_CONSUMED
        || !j->report_valid) return EBUSY;
    /* This is the existing physical/metadata128 action, now exclusively
     * completing the real prior ledger report. No128 surrounds COMMIT194. */
    int rc = wl_columnar_arrangement_diff_pay(control, id,
            tx->committed ? 17 : 16, tx->cleanup_index);
    if (rc) return rc;
    bool applied;
    wl_evaluation_control_held_progress(control, id);
    rc = wl_columnar_mem_ledger_retirement_ack_prepaid_owned(j, tx, control,
            id, &applied);
    if (rc) return rc;
    wl_evaluation_control_held_progress(control, id);
    if (applied) wl_columnar_arrangement_diff_ledger_advance(tx, target);
    return EAGAIN;
}

int
wl_columnar_arrangement_diff_attempt_ledger_capture_owned(
    wl_columnar_arrangement_diff_attempt_t *tx,
    wl_evaluation_control_t *control, uint64_t completed_id)
{
    if (!tx) return EINVAL;
    wl_columnar_mem_ledger_retirement_journal_t *j = &tx->ledger_journal;
    if (!tx->started || tx->drained)
        return j->description.identity || j->report_valid ? EINVAL : 0;
    if (j->description.phase != WL_COLUMNAR_MEM_LEDGER_DESCRIPTION_CONSUMED)
        return 0;
    return wl_columnar_mem_ledger_retirement_capture_owned(j, tx, control,
               completed_id);
}

static int
wl_columnar_arrangement_diff_attempt_drain_internal(
    wl_columnar_arrangement_diff_attempt_t *tx, wl_col_session_t *sess,
    wl_evaluation_control_t *control, uint64_t id, bool finite)
{
    if (!tx->started || tx->drained) return 0;
    if (finite) {
        wl_columnar_arrangement_diff_ledger_target_t target =
            wl_columnar_arrangement_diff_ledger_target(tx);
        wl_evaluation_control_held_progress(control, id);
        if (target != WL_COLUMNAR_ARRANGEMENT_DIFF_LEDGER_NONE)
            return wl_columnar_arrangement_diff_ledger_finite(tx, sess,
                       target, control, id);
        if (tx->ledger_journal.description.identity
            || tx->ledger_journal.report_valid) return EBUSY;
    } else if (tx->ledger_journal.description.identity
        || tx->ledger_journal.report_valid) return EBUSY;
    int rc = wl_columnar_arrangement_diff_pay(control, id,
            tx->committed ? 17 : 16, tx->cleanup_index);
    if (rc) return rc;
    /* A claimed trim is mandatory cleanup, including cancellation between
     * claim and credit. Its terminal receipt survives later token release. */
    if (tx->trim.identity &&
        tx->trim.phase != WL_COLUMNAR_MEMORY_DOWNSIZE_DONE
        && tx->trim.phase != WL_COLUMNAR_MEMORY_DOWNSIZE_FAILED) {
        rc = wl_columnar_memory_reserved_trim_advance(&tx->trim);
        return rc ? rc : EAGAIN;
    }
    if (tx->building) {
        if (!tx->building_initialized) {
            free(tx->building); tx->building = NULL; return EAGAIN;
        }
        if (!tx->retiring && !tx->retire_phase) tx->retiring = tx->building;
        rc = wl_columnar_arrangement_diff_retire(tx, control, id);
        if (rc) return rc;
        tx->building = NULL; tx->building_initialized = false;
        return EAGAIN;
    }
    rc = wl_columnar_arrangement_diff_finish_credit(&tx->build_credit);
    if (rc) return rc;
    wl_evaluation_control_held_progress(control, id);
    uint32_t count = tx->committed ? tx->old_count : tx->count;
    col_diff_arr_entry_t *entries = tx->committed ? tx->original : tx->image;
    if (tx->cleanup_index < count) {
        uint32_t i = tx->cleanup_index;
        col_diff_arr_entry_t *entry = &entries[i];
        if (tx->cleanup_phase == 0) {
            bool owned = tx->committed
                ? entry->diff_arr != tx->image[i].diff_arr : tx->slots[i].owned;
            if (owned && entry->diff_arr) {
                tx->retiring = entry->diff_arr; tx->cleanup_phase = 1;
            } else tx->cleanup_phase = 2;
            return EAGAIN;
        }
        if (tx->cleanup_phase == 1) {
            rc = wl_columnar_arrangement_diff_retire(tx, control, id);
            if (rc) return rc;
            entry->diff_arr = NULL; tx->cleanup_phase = 2;
            return EAGAIN;
        }
        if (tx->cleanup_phase == 2) {
            free(entry->rel_name); entry->rel_name = NULL;
            tx->cleanup_phase = 3; return EAGAIN;
        }
        free(entry->key_cols); entry->key_cols = NULL;
        tx->cleanup_phase = 0; ++tx->cleanup_index;
        return EAGAIN;
    }
    if (tx->cleanup_phase == WL_COLUMNAR_ARRANGEMENT_DIFF_TAIL_ARRAY_FREE) {
        if (tx->committed) {
            free(tx->original); tx->original = NULL;
        } else {
            free(tx->image); tx->image = NULL;
        }
        tx->cleanup_phase = WL_COLUMNAR_ARRANGEMENT_DIFF_TAIL_ARRAY_LEDGER;
        return EAGAIN;
    }
    if (tx->cleanup_phase == WL_COLUMNAR_ARRANGEMENT_DIFF_TAIL_ARRAY_LEDGER) {
        if (tx->committed) {
            wl_mem_ledger_free(&sess->mem_ledger, WL_MEM_SUBSYS_ARRANGEMENT,
                tx->old_bytes);
        } else {
            if (tx->image_charged) wl_mem_ledger_free(&sess->mem_ledger,
                    WL_MEM_SUBSYS_ARRANGEMENT,
                    tx->array_bytes + tx->metadata_bytes);
            tx->image_charged = false;
        }
        tx->cleanup_phase = WL_COLUMNAR_ARRANGEMENT_DIFF_TAIL_ARRAY_CREDIT;
        return EAGAIN;
    }
    if (tx->cleanup_phase == WL_COLUMNAR_ARRANGEMENT_DIFF_TAIL_ARRAY_CREDIT) {
        rc = wl_columnar_arrangement_diff_finish_credit(tx->committed
                ? &tx->old_credit : &tx->image_credit);
        if (rc) return rc;
        tx->cleanup_phase = WL_COLUMNAR_ARRANGEMENT_DIFF_TAIL_SLOTS_FREE;
        return EAGAIN;
    }
    if (tx->cleanup_phase == WL_COLUMNAR_ARRANGEMENT_DIFF_TAIL_SLOTS_FREE) {
        free(tx->slots); tx->slots = NULL;
        tx->cleanup_phase = WL_COLUMNAR_ARRANGEMENT_DIFF_TAIL_SLOTS_LEDGER;
        return EAGAIN;
    }
    if (tx->cleanup_phase == WL_COLUMNAR_ARRANGEMENT_DIFF_TAIL_SLOTS_LEDGER) {
        if (tx->slots_charged) wl_mem_ledger_free(&sess->mem_ledger,
                WL_MEM_SUBSYS_ARRANGEMENT, tx->slots_bytes);
        tx->slots_charged = false;
        tx->cleanup_phase = WL_COLUMNAR_ARRANGEMENT_DIFF_TAIL_SLOTS_CREDIT;
        return EAGAIN;
    }
    if (tx->cleanup_phase == WL_COLUMNAR_ARRANGEMENT_DIFF_TAIL_SLOTS_CREDIT) {
        rc = wl_columnar_arrangement_diff_finish_credit(&tx->slots_credit);
        if (rc) return rc;
        tx->cleanup_phase = WL_COLUMNAR_ARRANGEMENT_DIFF_TAIL_ACK;
        return EAGAIN;
    }
    if (tx->cleanup_phase !=
        WL_COLUMNAR_ARRANGEMENT_DIFF_TAIL_ACK) return EINVAL;
    if (sess->diff_txn_count != 1) return EINVAL;
    sess->diff_txn_count = 0; tx->drained = true;
    return 0;
}

int
wl_columnar_arrangement_diff_attempt_drain(
    wl_columnar_arrangement_diff_attempt_t *tx, wl_col_session_t *sess,
    wl_evaluation_control_t *control, uint64_t id)
{
    return wl_columnar_arrangement_diff_attempt_drain_internal(tx, sess,
               control, id, false);
}

int
wl_columnar_arrangement_diff_attempt_drain_finite(
    wl_columnar_arrangement_diff_attempt_t *tx, wl_col_session_t *sess,
    wl_evaluation_control_t *control, uint64_t id)
{
    return wl_columnar_arrangement_diff_attempt_drain_internal(tx, sess,
               control, id, true);
}
