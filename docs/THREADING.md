# wirelog Threading and Concurrency

This document is the **canonical reference for wirelog's concurrency
model**: backend selection, the thread abstraction surface, the
atomics audit, the lock-free delta queue, the K-fusion parallel
dispatch threshold, the compound-arena epoch contract under
worker-borrow semantics, and the signal-safety stance.

It is the deliverable for issue **#734** under epic **#681**
(v0.41 ABI Infrastructure).

Status: Current. Pinned at v0.40.99; any drift between this document
and the source is mechanically caught by
`scripts/ci/check-threading-doc.sh` (`meson test --suite abi:threading_doc`).

---

## 1. Scope and audience

Audience: **downstream embedders** integrating `libwirelog.so.1` into
multi-threaded host processes; **internal contributors** changing
worker-loop code, atomic state, or arena ownership.

**In scope:** every `atomic_*` call site in `wirelog/` production
sources, the threading backend selection chain, K-fusion dispatch
gating, the compound-arena epoch boundary contract, signal-safety.

**Out of scope (explicitly):**

- `examples/`: consumer code, not part of the library.
- `subprojects/` (nanoarrow, xxhash, mbedtls): third-party deps,
  audited under their own projects.
- `tests/`: test scaffolding, not part of the shipped surface.
- `bench/`: benchmark harness; perf numbers are cited, not reproduced.
- `build*/`: artifact directories.

**There is no `wirelog/util/atomics.h` header.** The issue body
referenced one; in fact the atomics surface is layered as documented
in [§4](#4-atomics-layering). Creating a consolidated header is not
part of #734 and would be a separate atomic-commit-sized API change.

### Terminology disambiguation

In this document and in the source tree, **"TDD"** means **"Tuple-at-a-
time Differential Dataflow"** (the differential-dataflow-style
worker model that drives recursive evaluation). It is **not** related
to Test-Driven Development (the methodology mandated by the project's
`CLAUDE.md`). The collision is real and unfortunate; this document
always means the former. Look for `tdd_init_workers_hybrid`,
`tdd_exchange_deltas`, and the `tdd_*_ns` profiling counters in
`wirelog/columnar/internal.h` and `wirelog/columnar/eval.c` for the
implementation.

---

## 2. Threading backend selection

wirelog ships three threading backends in `wirelog/thread.{h,c11.c,
posix.c,msvc.c}`:

| Backend | Source | Selected when |
|---|---|---|
| C11 `<threads.h>` | `wirelog/thread_c11.c` | `WL_HAVE_C11_THREADS` defined (probed via `cc.links()`) |
| Windows MSVC | `wirelog/thread_msvc.c` | `_WIN32` and `WL_HAVE_C11_THREADS` not defined |
| POSIX pthreads | `wirelog/thread_posix.c` | Default fallback |

The detection precedence at compile time (`wirelog/thread.h:62-94`)
is `WL_HAVE_C11_THREADS > _WIN32 > POSIX`. This is the **auto-detected
order** under the default build option `-Dthreads=native`.

### Build-time override

`meson_options.txt:14-19` exposes a `threads` combo option:

```
option('threads', type: 'combo', choices: ['native', 'posix'],
       value: 'native',
       description: 'Threading backend: native (auto-detect C11/POSIX) or
                     posix (force pthreads, required for TSan)')
```

- `-Dthreads=native` (default): `wirelog/meson.build:57-72` runs a
  `cc.links()` probe for `<threads.h>` and sets `-DWL_HAVE_C11_THREADS`
  if the probe succeeds; otherwise the macro is omitted and the header
  falls back to pthreads (or Windows on `_WIN32`).
- `-Dthreads=posix`: the probe is skipped and `pthreads` is forced
  unconditionally. **This is required for ThreadSanitizer** because
  TSan only provides reliable race diagnostics for wirelog when the
  worker threads are created through the pthread backend. The gating
  TSan CI leg at `.github/workflows/ci-pr.yml` invokes meson with
  `-Dthreads=posix`.

### Public API

Every thread/sync primitive that wirelog uses internally is wrapped
behind `wl_thread_t`, `wl_mutex_t`, `wl_cond_t` defined in
`wirelog/thread.h:82-130`. These typedefs are **internal**; they are
not part of the installed public surface, and downstream embedders
must use the threading primitives of their own host process to drive
the library's `wirelog_session_*` calls.

### Mutex semantics

All `wl_mutex_t` instances are **non-recursive** (`wirelog/thread.h:104`).
Windows `CRITICAL_SECTION` is recursive by default; wirelog code
nevertheless must not rely on self-reentrance — the C11 and POSIX
backends would deadlock.

---

## 3. Thread abstraction surface

The 11 internal functions in `wirelog/thread.h` (which is an internal
header, despite the qualifier "public" appearing in the doc comment):

```
int  wl_thread_create(wl_thread_t *t, void *(*fn)(void *), void *arg);
int  wl_thread_join(wl_thread_t *t);

int  wl_mutex_init(wl_mutex_t *m);
void wl_mutex_destroy(wl_mutex_t *m);
int  wl_mutex_lock(wl_mutex_t *m);
int  wl_mutex_unlock(wl_mutex_t *m);

int  wl_cond_init(wl_cond_t *c);
void wl_cond_destroy(wl_cond_t *c);
int  wl_cond_wait(wl_cond_t *c, wl_mutex_t *m);
int  wl_cond_signal(wl_cond_t *c);
int  wl_cond_broadcast(wl_cond_t *c);
```

The return-code contract follows pthread conventions: `0` on success,
non-zero on failure. The three backend implementations
(`thread_c11.c`, `thread_posix.c`, `thread_msvc.c`) are structurally
identical wrappers; behavioural divergences are confined to the
mutex-recursion note in §2.

---

## 4. Atomics layering

There is no single atomics header. Atomic operations reach the
hardware through three layers:

### 4.1 Direct `<stdatomic.h>` (GCC/Clang)

On GCC/Clang, every site reads `<stdatomic.h>` directly through
`atomic_load_explicit`, `atomic_store_explicit`,
`atomic_fetch_add_explicit`, `atomic_compare_exchange_weak_explicit`,
`atomic_load`, and `atomic_store`. Each site picks its memory order
explicitly (audit in [§5](#5-atomics-audit)).

### 4.2 MSVC shim in `mem_ledger.h`

`wirelog/columnar/mem_ledger.h:24-89` reimplements the subset of C11
atomics that `mem_ledger.c` needs by routing through
`_InterlockedCompareExchange64`. Notes:

- `atomic_load_explicit(ptr, order)` expands to `(*(ptr))` (a plain
  read of a `volatile uint64_t`). On x86, x86-64, and ARM64 this is
  safe because aligned 64-bit reads are atomic and the volatile
  qualifier prevents the compiler from caching the value.
- `atomic_store_explicit(ptr, val, order)` expands to `(*(ptr) = (val))`
  under the same constraints.
- `atomic_fetch_add_explicit` and `atomic_fetch_sub_explicit` use a
  `_InterlockedCompareExchange64` retry loop; this gives acquire+release
  semantics regardless of the requested order.
- `atomic_compare_exchange_weak_explicit` is `_InterlockedCompareExchange64`
  with one comparison, returning `true` on success.
- **Memory orders are ignored** under this shim. The macros at
  `mem_ledger.h:87-89` define `memory_order_relaxed`/`_release`/`_acquire`
  as integer constants only; the intrinsics provide the order the
  hardware already gives. The portable code in `mem_ledger.c` continues
  to pass explicit orders so the GCC/Clang path is correct; the MSVC
  path is a no-op decoration.

### 4.3 MSVC shim in `lockfree_queue.c`

`wirelog/util/lockfree_queue.c:22-37` provides a smaller shim for
`uint32_t` atomic ring-buffer indices:

- `WL_ATOMIC_LOAD_RELAXED(p)` / `WL_ATOMIC_LOAD_ACQUIRE(p)` both expand
  to `(*(p))` on MSVC.
- `WL_ATOMIC_STORE_RELAXED(p, v)` expands to a plain assignment.
- `WL_ATOMIC_STORE_RELEASE(p, v)` expands to `_WriteBarrier();
  *(p) = (v);`. The `_WriteBarrier` intrinsic is a compiler barrier
  only (not a hardware fence), which is sufficient on x86/x86-64
  (TSO) and ARM64 with sequentially-consistent memory ordering of
  aligned 32-bit stores.

On non-MSVC builds the same macros expand to
`atomic_load_explicit(p, memory_order_relaxed)` and friends
(`lockfree_queue.c:47-57`).

### 4.4 MSVC shim in `intern_private.h`

`wirelog/intern_private.h:10-37` provides the same shape of shim for the
`uint32_t` published-entry counter of the shared symbol table
(Issue #958):

- `WL_INTERN_LOAD_ACQUIRE(p)` / `WL_INTERN_LOAD_RELAXED(p)` both expand
  to `(*(p))` on MSVC, a plain read of a `volatile uint32_t`.
- `WL_INTERN_STORE_RELEASE(p, v)` expands to a plain assignment.
  Aligned 32-bit accesses are atomic on x86/x86-64 and ARM64, and
  under MSVC's `/volatile:ms` model -- the default on x86/x64, but not
  on ARM64, where MSVC defaults to `/volatile:iso` -- a volatile store
  carries release
  semantics -- the same assumption `mem_ledger.h` already makes.

On non-MSVC builds (including the MinGW GCC Windows job) the macros
expand to `atomic_load_explicit` / `atomic_store_explicit` with the
orders named above.

### 4.5 Type aliases

- `wirelog/columnar/mem_ledger.h:33-42` defines `wl_atomic_u64`,
  `atomic_bool`, `atomic_uint_fast64_t` as MSVC-compatible aliases.
- `wirelog/util/lockfree_queue.c:31,48` defines `wl_atomic_u32` per
  branch.
- `wirelog/intern_private.h:24,30` defines `wl_intern_atomic_u32` per branch.

These exist so struct fields can be declared portably; the audit in
§5 below covers only call sites, not type-declaration sites.

---

## 5. Atomics audit

Every `atomic_*` call site in `wirelog/` production sources. Counted
mechanically by `scripts/ci/check-threading-doc.sh`; row count must
match the script's count.

Format: `file:function[#N]` | field | operation | order | justification.

### 5.1 `wirelog/columnar/mem_ledger.c` — accounting (30 rows)

| Anchor (`file:function[#N]`) | Field | Op | Order | Justification |
|---|---|---|---|---|
| `mem_ledger.c:wl_columnar_mem_ledger_writer_acquire` | `ledger->writer_gate` | `atomic_compare_exchange_weak_explicit` | `acquire/relaxed` | Acquire exclusive accounting writer authority; failed attempts retry |
| `mem_ledger.c:wl_columnar_mem_ledger_writer_acquire#2` | `ledger->writer_gate` | `atomic_load_explicit` | `relaxed` | Read-only waiting while a peer owns writer authority; no counter access until acquire succeeds |
| `mem_ledger.c:wl_columnar_mem_ledger_writer_release` | `ledger->writer_gate` | `atomic_exchange_explicit` | `release` | MSVC Interlocked release publishes protected accounting writes |
| `mem_ledger.c:wl_columnar_mem_ledger_writer_release#2` | `ledger->writer_gate` | `atomic_store_explicit` | `release` | C11 release publishes protected accounting writes before the next writer acquires |
| `mem_ledger.c:wl_columnar_mem_ledger_saturating_add` | `*counter` | `atomic_load_explicit` | `relaxed` | Protected counter read; ledger writer authority prevents competing writes |
| `mem_ledger.c:wl_columnar_mem_ledger_saturating_add#2` | `*counter` | `atomic_store_explicit` | `relaxed` | Publish saturated increment under writer authority; no retry loop |
| `mem_ledger.c:wl_columnar_mem_ledger_update_peak` | `*counter` | `atomic_load_explicit` | `relaxed` | Protected counter read; ledger writer authority prevents competing writes |
| `mem_ledger.c:wl_columnar_mem_ledger_update_peak#2` | `*counter` | `atomic_store_explicit` | `relaxed` | Publish monotone peak under writer authority; readers remain atomic |
| `mem_ledger.c:wl_columnar_mem_ledger_counter_sub_clamped` | `*counter` | `atomic_load_explicit` | `relaxed` | Protected counter read; ledger writer authority prevents competing writes |
| `mem_ledger.c:wl_columnar_mem_ledger_counter_sub_clamped#2` | `*counter` | `atomic_store_explicit` | `relaxed` | Publish clamped subtraction under writer authority; no retry loop |
| `mem_ledger.c:wl_mem_ledger_init` | `ledger->writer_gate` | `atomic_store_explicit` | `relaxed` | Quiescent initialization before publication; reset must not race readers or writers |
| `mem_ledger.c:wl_mem_ledger_init#2` | `ledger->total_budget` | `atomic_store_explicit` | `relaxed` | Quiescent initialization before publication; reset must not race readers or writers |
| `mem_ledger.c:wl_mem_ledger_set_gauge` | `ledger->subsys_bytes[subsys]` | `atomic_load_explicit` | `relaxed` | Read prior gauge under writer authority for signed total delta |
| `mem_ledger.c:wl_mem_ledger_set_gauge#2` | `ledger->subsys_bytes[subsys]` | `atomic_store_explicit` | `relaxed` | Publish absolute gauge under writer authority; atomic readers may observe intermediate accounting skew |
| `mem_ledger.c:wl_columnar_mem_ledger_clone_unpublished` | `destination->current_bytes` | `atomic_store_explicit` | `relaxed` | Initialize independent unpublished numeric snapshot; parent writer authority and reclaimers are excluded |
| `mem_ledger.c:wl_columnar_mem_ledger_clone_unpublished#2` | `destination->peak_bytes` | `atomic_store_explicit` | `relaxed` | Initialize independent unpublished numeric snapshot; parent writer authority and reclaimers are excluded |
| `mem_ledger.c:wl_columnar_mem_ledger_clone_unpublished#3` | `destination->subsys_bytes[i]` | `atomic_store_explicit` | `relaxed` | Initialize independent unpublished numeric snapshot; parent writer authority and reclaimers are excluded |
| `mem_ledger.c:wl_columnar_mem_ledger_clone_unpublished#4` | `destination->subsys_peak[i]` | `atomic_store_explicit` | `relaxed` | Initialize independent unpublished numeric snapshot; parent writer authority and reclaimers are excluded |
| `mem_ledger.c:wl_mem_ledger_over_budget` | `ledger->total_budget` | `atomic_load_explicit` | `relaxed` | Query path; no edge required |
| `mem_ledger.c:wl_mem_ledger_over_budget#2` | `ledger->current_bytes` | `atomic_load_explicit` | `relaxed` | Query path |
| `mem_ledger.c:wl_mem_ledger_subsys_over_budget` | `ledger->total_budget` | `atomic_load_explicit` | `relaxed` | Query path |
| `mem_ledger.c:wl_mem_ledger_subsys_over_budget#2` | `ledger->subsys_bytes[subsys]` | `atomic_load_explicit` | `relaxed` | Query path |
| `mem_ledger.c:wl_mem_ledger_should_backpressure` | `ledger->total_budget` | `atomic_load_explicit` | `relaxed` | Query path |
| `mem_ledger.c:wl_mem_ledger_should_backpressure#2` | `ledger->subsys_bytes[subsys]` | `atomic_load_explicit` | `relaxed` | Query path |
| `mem_ledger.c:wl_mem_ledger_bytes_remaining` | `ledger->total_budget` | `atomic_load_explicit` | `relaxed` | Snapshot path |
| `mem_ledger.c:wl_mem_ledger_bytes_remaining#2` | `ledger->current_bytes` | `atomic_load_explicit` | `relaxed` | Snapshot path |
| `mem_ledger.c:wl_mem_ledger_snapshot` | `ledger->total_budget` | `atomic_load_explicit` | `relaxed` | Reporter/stats snapshot path (Issue #1380); `wl_mem_ledger_report` consumes the plain copy |
| `mem_ledger.c:wl_mem_ledger_snapshot#2` | `ledger->current_bytes` | `atomic_load_explicit` | `relaxed` | Snapshot path |
| `mem_ledger.c:wl_mem_ledger_snapshot#3` | `ledger->peak_bytes` | `atomic_load_explicit` | `relaxed` | Snapshot path |
| `mem_ledger.c:wl_mem_ledger_snapshot#4` | `ledger->subsys_bytes[i]` | `atomic_load_explicit` | `relaxed` | Snapshot per-subsys path |
| `mem_ledger.c:wl_mem_ledger_snapshot#5` | `ledger->subsys_peak[i]` | `atomic_load_explicit` | `relaxed` | Snapshot per-subsys path |

All accounting writers (`alloc`, `free`, `set_gauge`) acquire the ledger-local
writer gate before changing current or peak counters. Their protected helpers
perform finite atomic loads/stores and saturating/clamped arithmetic, without
callbacks, allocation, reclaimers, nested ledger APIs or other lock acquisition.
Raw gate admission may wait and has no fairness or cancellation guarantee;
read-only waiting reduces write contention. Controlled gate admission and
publication are a subsequent dependency, not implemented by this raw foundation.

Snapshots retain relaxed atomic reads and may observe intermediate accounting
skew between subsystem and total counters. Independent saturation/clamping can
also lose magnitude, so totals need not equal the sum of subsystem counters.
Initialization/reset and reclaimer registry mutation remain quiescent operations.
K-Fusion and TDD session copies exclude the entire embedded ledger from byte
copying. K-Fusion initializes independent authority and copies atomic numeric
snapshots; TDD initializes its attribution-only ledger before any cleanup/use
and applies its existing worker budget later. Neither path reads or inherits the
parent writer gate or reclaimer ownership. Non-ledger shallow fields retain the
existing immutable-source lifetime contract.


### 5.2 `wirelog/util/lockfree_queue.c` — SPSC ring buffer (4 rows)

| Anchor (`file:function[#N]`) | Field | Op | Order | Justification |
|---|---|---|---|---|
| `lockfree_queue.c:WL_ATOMIC_LOAD_RELAXED` | (macro `WL_ATOMIC_LOAD_RELAXED`) | `atomic_load_explicit` | `relaxed` | Producer reading its own `tail` cursor / consumer reading own `head` cursor (no synchronization edge needed for own cursor) |
| `lockfree_queue.c:WL_ATOMIC_LOAD_ACQUIRE` | (macro `WL_ATOMIC_LOAD_ACQUIRE`) | `atomic_load_explicit` | `acquire` | Producer reading consumer's `head` cursor (or vice versa) to determine free slots; pairs with peer's release-store and acquires every slot the peer published |
| `lockfree_queue.c:WL_ATOMIC_STORE_RELAXED` | (macro `WL_ATOMIC_STORE_RELAXED`) | `atomic_store_explicit` | `relaxed` | Producer writing its own `tail` (or consumer writing own `head`) **when no slot is being published** in the same step |
| `lockfree_queue.c:WL_ATOMIC_STORE_RELEASE` | (macro `WL_ATOMIC_STORE_RELEASE`) | `atomic_store_explicit` | `release` | Producer publishing a new slot (writes `slots[i]` then `tail`); the release ordering ensures the consumer that acquire-loads `tail` sees the slot contents |

The 64-byte padding between `tail` and `head`
(`lockfree_queue.c:69-81`) prevents false sharing; without it the
cache-line ping-pong between producer and consumer collapses
throughput by 2-10x.

### 5.3 Relation identity/nonce allocators (17 rows)

| Anchor (`file:function[#N]`) | Field | Op | Order | Justification |
|---|---|---|---|---|
| `relation.c:col_rel_new_identity` | `wl_next_relation_identity` | `atomic_load_explicit` | `relaxed` | Read the candidate identity before the non-wrapping CAS reservation loop; the counter only has to hand out distinct values, no other memory is published through it |
| `relation.c:col_rel_new_identity#2` | `wl_next_relation_identity` | `atomic_compare_exchange_weak_explicit` | `relaxed`/`relaxed` | Reserve a unique relation identity and retry with the observed value after a lost race; uniqueness comes from the RMW, not from ordering |
| `relation.c:wl_columnar_relation_constructor_identity` | `wl_next_relation_identity` | `atomic_load_explicit` | `relaxed` | Charged initial observation for fresh controlled construction; identity uniqueness does not publish payload |
| `relation.c:wl_columnar_relation_constructor_identity#2` | `wl_next_relation_identity` | `atomic_compare_exchange_weak_explicit` | `relaxed`/`relaxed` | MSVC Interlocked-backed strong reservation, charged per attempt; successful identities remain consumed on cancellation |
| `relation.c:wl_columnar_relation_constructor_identity#3` | `wl_next_relation_identity` | `atomic_compare_exchange_strong_explicit` | `relaxed`/`relaxed` | Non-MSVC charged strong reservation; retry with observed counter on contention, never wrap or roll back |
| `relation.c:col_rel_test_set_next_identity` | `wl_next_relation_identity` | `atomic_store_explicit` | `relaxed` | Test-only seam for selecting the terminal allocator state; production allocation is not concurrent with this reset |
| `relation.c:wl_columnar_relation_test_single_nonce_replace` | `wl_next_mutation_set_nonce` | `atomic_load_explicit` | `relaxed` | Test-only quiescent snapshot before temporarily exercising nonce exhaustion; never used by production callers |
| `relation.c:wl_columnar_relation_test_single_nonce_replace#2` | `wl_next_mutation_set_nonce` | `atomic_store_explicit` | `relaxed` | Test-only quiescent nonce boundary installation and restoration; no concurrent nonce allocator may run |
| `relation.c:wl_columnar_relation_nonce_controlled` | `wl_next_mutation_set_nonce` | `atomic_load_explicit` | `relaxed` | Charged initial candidate observation; nonce uniqueness publishes no relation payload |
| `relation.c:wl_columnar_relation_nonce_controlled#2` | `wl_next_mutation_set_nonce` | `atomic_compare_exchange_weak_explicit` | `relaxed`/`relaxed` | MSVC strong Interlocked-backed reservation, charged once per round; never wrap zero or terminal nonce |
| `relation.c:wl_columnar_relation_nonce_controlled#3` | `wl_next_mutation_set_nonce` | `atomic_compare_exchange_strong_explicit` | `relaxed`/`relaxed` | C11 strong unique nonce reservation; each lost race consumes another admitted round |
| `relation.c:wl_columnar_relation_mutation_single_acquire_controlled` | `relation->storage_alias_borrows` | `atomic_store_explicit` | `relaxed` | Initialize legacy private owner metadata only while its descriptor writer is held, with prior fields journaled for failure rollback |
| `relation.c:wl_columnar_relation_single_finish_observed` | `r->storage_alias_borrows` | `atomic_store_explicit` | `relaxed` | Restore unpublished lazy-owner journal after owner writers retire and before descriptor writer release; retry clears this obligation exactly once |
| `relation.c:col_rel_mutation_set_nonce_allocate` | `wl_next_mutation_set_nonce` | `atomic_load_explicit` | `relaxed` | Read the candidate nonce before the nonwrapping CAS reservation loop; the counter only supplies unique admission provenance and publishes no other state |
| `relation.c:col_rel_mutation_set_nonce_allocate#2` | `wl_next_mutation_set_nonce` | `atomic_compare_exchange_weak_explicit` | `relaxed`/`relaxed` | Reserve a unique nonzero mutation-set nonce and retry with the observed value after a lost race; the RMW provides uniqueness without publishing payload state |
| `relation.c:wl_columnar_relation_test_set_mutation_nonce` | `wl_next_mutation_set_nonce` | `atomic_store_explicit` | `relaxed` | Test-only seam selects allocator exhaustion or retry states before test admissions; tests do not race this reset with nonce allocation |
| `relation.c:wl_columnar_relation_test_mutation_nonce_peek` | `wl_next_mutation_set_nonce` | `atomic_load_explicit` | `relaxed` | Test-only seam reads the next nonce so a single-threaded window can count the mutation sets acquired in it; only the delta matters, and no other state is read through it |

The relation identity and mutation-set nonce allocator rows use the
explicit relaxed order shown in the table: their CAS
operations reserve unique nonwrapping values and do not publish payload state.
The test-only stores reset allocator state before tests and do not race with
allocation.

### 5.4 `wirelog/columnar/join.c` — keyed-join cancel/budget and typed output (20 rows)

| Anchor (`file:function[#N]`) | Field | Op | Order | Justification |
|---|---|---|---|---|
| `join.c:wl_columnar_join_original_is_accounted` | `source->retained_reservation.state` | `atomic_load_explicit` | `acquire` | Observe the committed reservation before accepting the existing relation as an accounted single-owner fallback; pairs with the governor's release publication |
| `join.c:col_join_pair_cache_append` | `wl_columnar_join_test_fail_pair_commit` | `atomic_exchange_explicit` | `acq_rel` | Consume the one-shot test-only pair-commit failure flag without racing its setter |
| `join.c:wl_columnar_join_output_count_limit` | `sess->join_output_shared_count` | `atomic_load_explicit` | `relaxed` | Observe the committed-row counter shared by JOIN workers; counter only, no payload publication |
| `join.c:wl_columnar_join_output_count_limit#2` | `sess->join_output_shared_count` | `atomic_compare_exchange_weak_explicit` | `relaxed` / `relaxed` | Add newly committed rows, saturating at UINT64_MAX without exposing wraparound; counter only, no payload publication |
| `join.c:col_join_keyed_count_worker_fn` | `*ctx->stop` | `atomic_load_explicit` | `relaxed` | Cancellation poll; eventual visibility is acceptable for cooperative cancel |
| `join.c:col_join_keyed_count_worker_fn#2` | `*ctx->stop` | `atomic_load_explicit` | `relaxed` | Cancellation poll |
| `join.c:col_join_keyed_count_worker_fn#3` | `*ctx->shared_count` | `atomic_fetch_add_explicit` | `relaxed` | Cross-worker counter increment |
| `join.c:col_join_keyed_count_worker_fn#4` | `*ctx->stop` | `atomic_store_explicit` | `relaxed` | Cooperative cancel flag — best-effort signal, **not a synchronization point**; readers may observe the previous value for a bounded period |
| `join.c:col_join_keyed_count_worker_fn#5` | `*ctx->shared_count` | `atomic_fetch_add_explicit` | `relaxed` | Cross-worker counter increment |
| `join.c:col_join_keyed_count_worker_fn#6` | `*ctx->stop` | `atomic_store_explicit` | `relaxed` | Cooperative cancel flag (see the preceding cancellation note) |
| `join.c:wl_columnar_join_diff_op` | `stop` (local) | `atomic_load_explicit` | `relaxed` | Compaction-loop cancel poll |
| `join.c:col_semijoin_fill_worker_fn` | `*ctx->write_error` | `atomic_load_explicit` | `relaxed` | Cooperative fill cancellation after another worker reports a typed write failure |
| `join.c:col_semijoin_fill_worker_fn#2` | `*ctx->write_error` | `atomic_store_explicit` | `relaxed` | Publish the first typed output-write failure to sibling workers and the coordinator |
| `join.c:col_semijoin_fill_worker_fn#3` | `*ctx->write_error` | `atomic_store_explicit` | `relaxed` | Publish a failure from a later projected column in the same output row |
| `join.c:col_join_cross_fill_worker_fn` | `*ctx->write_error` | `atomic_load_explicit` | `relaxed` | Stop cooperative cross-product filling after a sibling reports a typed write failure |
| `join.c:col_join_cross_fill_worker_fn#2` | `*ctx->write_error` | `atomic_store_explicit` | `relaxed` | Publish a typed output-write failure to sibling workers and the coordinator |
| `join.c:col_join_cross_fill_worker_fn#3` | `*ctx->write_error` | `atomic_store_explicit` | `relaxed` | Publish a failure from a later left-side output column |
| `join.c:col_join_cross_fill_worker_fn#4` | `*ctx->write_error` | `atomic_store_explicit` | `relaxed` | Publish a failure from a right-side output column |
| `join.c:col_join_parallel_cross` | `write_error` | `atomic_load_explicit` | `relaxed` | Coordinator observes worker write status after the workqueue barrier |
| `join.c:wl_columnar_semijoin_emit#2` | `write_error` | `atomic_load_explicit` | `relaxed` | Coordinator observes typed semijoin fill status after the workqueue barrier |

### 5.5 `wirelog/columnar/kfusion.c` — K-fusion shared counter and reservation (2 rows)

| Anchor (`file:function[#N]`) | Field | Op | Order | Justification |
|---|---|---|---|---|
| `kfusion.c:col_op_k_fusion_dispatch` | `scratch_reservation.state` | `atomic_load_explicit` | `acquire` | Inspect reservation ownership state before moving the address-bound token into the cohort; acquire pairs with reservation-state publication |
| `kfusion.c:col_op_k_fusion_dispatch#2` | `shared_join_count` | `atomic_store_explicit` | `relaxed` | Issue #959: zeroed before branch tasks are submitted, so the happens-before edge comes from task submission itself -- same argument as `eval.c:399`, which resets the TDD counter before `wl_thread_create()` |

The `stop` flag's `memory_order_relaxed` store is deliberate:
cancellation is **cooperative**, not preemptive. A worker may observe
the previous value for up to one cache-line propagation interval; that
is acceptable because each worker re-polls before every tuple batch
and the wasted work is bounded.

### 5.6 `wirelog/columnar/eval.c` — shared counter and replacement reservation (2 rows)

| Anchor (`file:function[#N]`) | Field | Op | Order | Justification |
|---|---|---|---|---|
| `eval.c:wl_columnar_eval_nonrec_relation_parallel` | `shared_join_count` | `atomic_store_explicit` | `relaxed` | Reset before workers spawn; happens-before edge is provided by `wl_thread_create()` itself |
| `eval.c:wl_columnar_eval_owner_publication_validate_replacement` | `replacement.reservation.state` | `atomic_load_explicit` | `acquire` | Validate the staged reservation state before the commit preflight permits any replacement publication |

### 5.7 `wirelog/columnar/session.c` and `session_hash.c` — budget and registry tokens (4 rows)

| Anchor (`file:function[#N]`) | Field | Op | Order | Justification |
|---|---|---|---|---|
| `session.c:col_worker_session_create` | per-worker view of `ledger->total_budget` | `atomic_load_explicit` | `relaxed` | Worker session reads coordinator's budget snapshot; advisory, no edge required |
| `session.c:session_rels_release` | `reservation->state` | `atomic_load_explicit` | `acquire` | Check whether an exclusively owned relation-array token is still reserved before rolling it back after its array is freed or a replacement is discarded |
| `session.c:wl_session_snapshot_free` | `credit->state` | `atomic_load_explicit` | `acquire` | Under exclusive snapshot admission, inspect the original private workspace token after physical free and refund only its own RESERVED credit; the token never escapes to callbacks |
| `session_hash.c:session_reservation_reserved` | `reservation->state` | `atomic_load_explicit` | `acquire` | Check whether an exclusively owned registry-image or session array token is still reserved before discard or publication cleanup |

### 5.8 `wirelog/columnar/memory_governor.c` — reservation state (37 rows)

The governor uses one atomic counter for the shared reservation limit and
token state transitions. The CAS admission loop is overflow-safe and a token
reaches released exactly once; owner identity is stored as an atomic pointer
representation so transfer cannot race a release with a data race.
Downsize, release, and transfer claim the token before accessing mutable payload;
contending operations return false when the token is busy. Accounting completes
before publishing the updated committed or released state. The controlled
`wl_columnar_memory_reservation_finish_step` path separates reservation-state
claim from one governor-credit CAS; `EAGAIN` retains its release cursor and
accounting amount for a newly funded retry. Move, reinitialization, and direct
non-atomic payload reads require external synchronization.

| Anchor (file:function[#N]) | Field | Op | Order | Justification |
|---|---|---|---|---|
| `memory_governor.c:wl_columnar_memory_governor_init` | `usable_bytes` | `atomic_store_explicit` | `relaxed` | Set-once before the governor is published |
| `memory_governor.c:wl_columnar_memory_governor_init#2` | `reserved_bytes` | `atomic_store_explicit` | `relaxed` | Set-once before reservations are possible |
| `memory_governor.c:wl_columnar_memory_governor_init#3` | `denied_admissions` | `atomic_store_explicit` | `relaxed` | Set-once before reservations are possible |
| `memory_governor.c:wl_columnar_memory_note_denial` | `governor->denied_admissions` | `atomic_fetch_add_explicit` | `relaxed` | Count a refusal; a statistic that orders nothing else |
| `memory_governor.c:wl_columnar_memory_denials` | `governor->denied_admissions` | `atomic_load_explicit` | `relaxed` | A coordinator reads it after joining its workers, so it sees their refusals; another session's may be missed or included |
| `memory_governor.c:wl_columnar_memory_reservation_init_funded` | `reservation->state` | `atomic_store_explicit` | `relaxed` | Publish the empty state before a caller can reserve or reuse the token |
| `memory_governor.c:wl_columnar_memory_governor_ref_create` | `references` | `atomic_store_explicit` | `relaxed` | Publish the coordinator's initial ownership reference |
| `memory_governor.c:wl_columnar_memory_governor_ref_retain` | `references` | `atomic_fetch_add_explicit` | `relaxed` | Retain the shared governor for a worker |
| `memory_governor.c:wl_columnar_memory_governor_ref_release` | `references` | `atomic_fetch_sub_explicit` | `release` | Release one coordinator or worker ownership reference |
| `memory_governor.c:wl_columnar_memory_governor_ref_release#2` | `references` | `atomic_load_explicit` | `acquire` | Synchronize final reference destruction |
| `memory_governor.c:wl_columnar_memory_governor_ref_is_sole` | `references` | `atomic_load_explicit` | `acquire` | Observe that only the intern table still holds the governor before rebinding it |
| `memory_governor.c:wl_columnar_memory_governor_strong` | `state` | `atomic_compare_exchange_weak_explicit` | `acq_rel`/`acquire` | Single bounded owner-state/total CAS claims transition authority; success acq_rel and failure acquire preserve competing published state. |
| `memory_governor.c:wl_columnar_memory_governor_strong#2` | `state` | `atomic_compare_exchange_strong_explicit` | `acq_rel`/`acquire` | Single bounded owner-state/total CAS claims transition authority; success acq_rel and failure acquire preserve competing published state. |
| `memory_governor.c:wl_columnar_memory_governor_snapshot` | `token->owner_bits` | `atomic_load_explicit` | `relaxed` | Exclusively caller-owned original token snapshots owner bits, including before a claim; no new cross-thread publication is acquired. |
| `memory_governor.c:wl_columnar_memory_governor_restore` | `token->owner_bits` | `atomic_store_explicit` | `relaxed` | Mandatory exclusive restoration publishes owner before release state, retaining genuine outstanding credit on refusal. |
| `memory_governor.c:wl_columnar_memory_governor_restore#2` | `token->state` | `atomic_store_explicit` | `release` | Mandatory exclusive restoration publishes owner before release state, retaining genuine outstanding credit on refusal. |
| `memory_governor.c:wl_columnar_memory_governor_admit` | `governor->reserved_bytes` | `atomic_load_explicit` | `relaxed` | Read current aggregate admission and usable limit; actual strong CAS, not these relaxed observations, arbitrates reservation. |
| `memory_governor.c:wl_columnar_memory_governor_admit#2` | `governor->usable_bytes` | `atomic_load_explicit` | `relaxed` | Read current aggregate admission and usable limit; actual strong CAS, not these relaxed observations, arbitrates reservation. |
| `memory_governor.c:wl_columnar_memory_governor_reserve_checked_controlled` | `token->state` | `atomic_store_explicit` | `release` | Publish actual prepared reservation/terminal refusal state with release; exclusive owner_bits clear precedes publication. |
| `memory_governor.c:wl_columnar_memory_governor_reserve_checked_controlled#2` | `token->state` | `atomic_store_explicit` | `release` | Publish actual prepared reservation/terminal refusal state with release; exclusive owner_bits clear precedes publication. |
| `memory_governor.c:wl_columnar_memory_governor_reserve_checked_controlled#3` | `token->owner_bits` | `atomic_store_explicit` | `relaxed` | Publish actual prepared reservation/terminal refusal state with release; exclusive owner_bits clear precedes publication. |
| `memory_governor.c:wl_columnar_memory_governor_reserve_checked_controlled#4` | `token->state` | `atomic_store_explicit` | `release` | Publish actual prepared reservation/terminal refusal state with release; exclusive owner_bits clear precedes publication. |
| `memory_governor.c:wl_columnar_memory_governor_reserve_checked_controlled#5` | `token->state` | `atomic_store_explicit` | `release` | Publish actual prepared reservation/terminal refusal state with release; exclusive owner_bits clear precedes publication. |
| `memory_governor.c:wl_columnar_memory_governor_reserve_growth_controlled` | `token->state` | `atomic_load_explicit` | `acquire` | Acquire actual reservation state before admitted growth transition and owner validation. |
| `memory_governor.c:wl_columnar_memory_governor_begin_growth_controlled` | `token->state` | `atomic_store_explicit` | `release` | Release actual growth state only after transition metadata/credit is installed; refusal restores a real terminal state. |
| `memory_governor.c:wl_columnar_memory_governor_begin_growth_controlled#2` | `token->state` | `atomic_store_explicit` | `release` | Release actual growth state only after transition metadata/credit is installed; refusal restores a real terminal state. |
| `memory_governor.c:wl_columnar_memory_governor_begin_growth_controlled#3` | `token->state` | `atomic_store_explicit` | `release` | Release actual growth state only after transition metadata/credit is installed; refusal restores a real terminal state. |
| `memory_governor.c:wl_columnar_memory_governor_commit_private` | `token->state` | `atomic_store_explicit` | `release` | Exclusive private token commit publishes actual owner and final state; failure restores real reservation authority. |
| `memory_governor.c:wl_columnar_memory_governor_commit_private#2` | `token->owner_bits` | `atomic_store_explicit` | `release` | Exclusive private token commit publishes actual owner and final state; failure restores real reservation authority. |
| `memory_governor.c:wl_columnar_memory_governor_commit_private#3` | `token->state` | `atomic_store_explicit` | `release` | Exclusive private token commit publishes actual owner and final state; failure restores real reservation authority. |
| `memory_governor.c:wl_columnar_memory_governor_commit_private#4` | `token->state` | `atomic_store_explicit` | `release` | Exclusive private token commit publishes actual owner and final state; failure restores real reservation authority. |
| `memory_governor.c:reserve_internal` | `reservation->owner_bits` | `atomic_store_explicit` | `relaxed` | Initialize the caller identity before admission |
| `memory_governor.c:reserve_internal#2` | `reserved_bytes` | `atomic_load_explicit` | `relaxed` | Read current shared admission total for the CAS loop |
| `memory_governor.c:reserve_internal#3` | `usable_bytes` | `atomic_load_explicit` | `relaxed` | Read the immutable ordinary-admission limit |
| `memory_governor.c:reserve_internal#4` | `reserved_bytes` | `atomic_compare_exchange_weak_explicit` | `acquire`/`relaxed` | Linearize the overflow verdict without wrapping the shared counter |
| `memory_governor.c:reserve_internal#5` | `reservation->state` | `atomic_store_explicit` | `release` | Abandon a token after an overflow verdict |
| `memory_governor.c:reserve_internal#6` | `reservation->state` | `atomic_store_explicit` | `release` | Abandon a token that exceeded the usable limit |
| `memory_governor.c:reserve_internal#7` | `reserved_bytes` | `atomic_compare_exchange_weak_explicit` | `relaxed`/`relaxed` | Atomically admit without exceeding the shared limit |
| `memory_governor.c:reserve_internal#8` | `reservation->state` | `atomic_store_explicit` | `release` | Publish the fully initialized reserved token |
| `memory_governor.c:transition_reservation` | `reservation->state` | `atomic_compare_exchange_weak_explicit` | `acq_rel`/`acquire` | Acquire prior payload publication while enforcing a legal state transition and retrying spurious failure |
| `memory_governor.c:claim_reservation_state` | `reservation->state` | `atomic_compare_exchange_weak_explicit` | `acq_rel`/`acquire` | Acquire exclusive access to token payload before downsize, release, or transfer |
| `memory_governor.c:wl_columnar_memory_commit` | `reservation->owner_bits` | `atomic_store_explicit` | `release` | Publish committed ownership before the commit state |
| `memory_governor.c:wl_columnar_memory_commit#2` | `reservation->state` | `atomic_store_explicit` | `release` | Publish the committed state after owner initialization |
| `memory_governor.c:wl_columnar_memory_transfer` | `reservation->state` | `atomic_load_explicit` | `acquire` | Read the active state before claiming transfer |
| `memory_governor.c:wl_columnar_memory_transfer#2` | `reservation->owner_bits` | `atomic_store_explicit` | `release` | Publish the new logical owner |
| `memory_governor.c:wl_columnar_memory_transfer#3` | `reservation->state` | `atomic_store_explicit` | `release` | Restore the active state after owner transfer |
| `memory_governor.c:credit_reservation` | `reserved_bytes` | `atomic_load_explicit` | `relaxed` | Read current total while holding the token claim |
| `memory_governor.c:credit_reservation#2` | `reserved_bytes` | `atomic_compare_exchange_weak_explicit` | `release`/`relaxed` | Return the claimed token's capacity or shrink delta without underflow |
| `memory_governor.c:wl_columnar_memory_downsize_retired_payload` | `token->owner_bits` | `atomic_load_explicit` | acquire | Verify the exclusive relation owner after claiming its committed token |
| `memory_governor.c:wl_columnar_memory_downsize_retired_payload#2` | `token->state` | `atomic_store_explicit` | release | Publish the remaining payload bytes after returning the displaced image credit |
| `memory_governor.c:wl_columnar_memory_reservation_downsize` | `reservation->state` | `atomic_store_explicit` | `release` | Publish updated bytes after crediting the delta, or restore committed state on failure |
| `memory_governor.c:finish_reservation` | `reservation->state` | `atomic_load_explicit` | `acquire` | Observe an eligible stable state before claiming release; reject a busy token |
| `memory_governor.c:finish_reservation#2` | `reservation->state` | `atomic_store_explicit` | `release` | Publish released state only after accounting, or restore the prior state on failure |
| `memory_governor.c:wl_columnar_memory_reservation_finish_step_funded` | `reservation->state` | `atomic_load_explicit` | `acquire` | Resume or admit a staged release using the token's current state |
| `memory_governor.c:wl_columnar_memory_reservation_finish_step_funded#2` | `reservation->state` | `atomic_compare_exchange_strong_explicit` | acq_rel/acquire | Claim RELEASE_PREPARING before reading mutable token payload; contention returns without touching the receipt |
| `memory_governor.c:wl_columnar_memory_reservation_finish_step_funded#3` | `reservation->state` | `atomic_store_explicit` | release | Restore the prior state if replacement byte arithmetic is invalid after the exclusive claim |
| `memory_governor.c:wl_columnar_memory_reservation_finish_step_funded#4` | `reservation->state` | `atomic_store_explicit` | release | Restore the prior state if the claimed token has no valid governor credit |
| `memory_governor.c:wl_columnar_memory_reservation_finish_step_funded#5` | `reservation->state` | `atomic_store_explicit` | release | Publish the complete immutable release receipt for same-thread retries |
| `memory_governor.c:wl_columnar_memory_reservation_finish_step_funded#6` | `governor->reserved_bytes` | `atomic_load_explicit` | relaxed | Read the aggregate before one checked credit CAS |
| `memory_governor.c:wl_columnar_memory_reservation_finish_step_funded#7` | `governor->reserved_bytes` | `atomic_compare_exchange_strong_explicit` | release/relaxed | Return this token's credit once; contention preserves RELEASING and the credit amount for retry |
| `memory_governor.c:wl_columnar_memory_reservation_finish_step_funded#8` | `reservation->owner_bits` | `atomic_store_explicit` | relaxed | Clear ownership after governor credit succeeds |
| `memory_governor.c:wl_columnar_memory_reservation_finish_step_funded#9` | `reservation->state` | `atomic_store_explicit` | release | Publish RELEASED only after the single accounting CAS completes |
| `memory_governor.c:wl_columnar_memory_reserve_growth` | `reservation->state` | `atomic_load_explicit` | `acquire` | Validate the source token before creating a distinct growth reservation |
| `memory_governor.c:wl_columnar_memory_reserved` | `reserved_bytes` | `atomic_load_explicit` | `acquire` | Read a coherent observable reservation total |
| `memory_governor.c:wl_columnar_memory_reservation_move_mode` | `destination->state` | `atomic_load_explicit` | `acquire` | Validate the destination token before moving ownership |
| `memory_governor.c:wl_columnar_memory_reservation_move_mode#2` | `source->state` | `atomic_load_explicit` | `acquire` | Validate the source token before transferring ownership |
| `memory_governor.c:wl_columnar_memory_reservation_move_mode#3` | `destination->owner_bits` | `atomic_store_explicit` | `relaxed` | Copy the logical owner into the destination token before publishing its state |
| `memory_governor.c:wl_columnar_memory_reservation_move_mode#4` | `source->owner_bits` | `atomic_load_explicit` | `relaxed` | Read the source owner while transferring the token |
| `memory_governor.c:wl_columnar_memory_reservation_move_mode#5` | `destination->state` | `atomic_store_explicit` | `release` | Publish the moved reservation after its owner and governor fields are initialized |
| `memory_governor.c:wl_columnar_memory_reservation_move_mode#6` | `source->owner_bits` | `atomic_store_explicit` | `relaxed` | Clear the source owner after ownership has moved |
| `memory_governor.c:wl_columnar_memory_reservation_move_mode#7` | `source->state` | `atomic_store_explicit` | `release` | Publish the empty source state after clearing its ownership |

### 5.9 `wirelog/columnar/arrangement.c` — reservation relocation and registry admission (9 rows)

Arrangement registry entries embed non-copyable memory reservations. These
loads validate the reservation state before moving or publishing a token;
the relocation paths preserve identity and transfer ownership explicitly.

| Anchor (`file:function[#N]`) | Field | Op | Order | Justification |
|---|---|---|---|---|
| `arrangement.c:arr_publish_reservation` | `arr->reservation.state` | `atomic_load_explicit` | `acquire` | Observe the prior reservation state before moving or releasing it |
| `arrangement.c:arr_entry_relocate` | `src->arr.reservation.state` | `atomic_load_explicit` | `acquire` | Validate the source token before relocating the registry entry |
| `arrangement.c:arr_entry_relocate#2` | `dst->arr.reservation.state` | `atomic_load_explicit` | `acquire` | Revalidate the moved token before transferring its owner |
| `arrangement.c:filt_arr_entry_relocate` | `src->arr.reservation.state` | `atomic_load_explicit` | `acquire` | Validate the filtered source token before relocation |
| `arrangement.c:filt_arr_entry_relocate#2` | `dst->arr.reservation.state` | `atomic_load_explicit` | `acquire` | Revalidate the moved filtered token before owner transfer |
| `arrangement.c:diff_registry_metadata_begin` | `cs->diff_arr_registry_reservation.state` | `atomic_load_explicit` | `acquire` | Confirm the committed registry token before reserving entry metadata growth |
| `arrangement.c:diff_registry_grow` | `cs->diff_arr_registry_reservation.state` | `atomic_load_explicit` | `acquire` | Validate the committed registry token before beginning an overlapping array growth |
| `arrangement.c:diff_registry_grow#2` | `pending.state` | `atomic_load_explicit` | `acquire` | Roll back an independently reserved replacement array after allocation failure |
| `arrangement.c:col_session_free_diff_arrangements` | `cs->diff_arr_registry_reservation.state` | `atomic_load_explicit` | `acquire` | Choose rollback or release from the token's current ownership state during teardown |

### 5.10 `wirelog/arena/compound_arena.c` — mutation gate and lifetime references (10 rows)

| Anchor (`file:function[#N]`) | Field | Op | Order | Justification |
|---|---|---|---|---|
| `compound_arena.c:compound_gate_load` | `arena->access_gate`, `arena->gc_hold_count`, `arena->lifetime_state` | `atomic_load_explicit` | `acquire` | Observe the access gate or lifetime count; collectors pair acquire loads with hold release |
| `compound_arena.c:compound_gate_store` | `arena->access_gate`, `arena->gc_hold_count`, `arena->lifetime_state` | `atomic_store_explicit` | `release` | Initialize the gate and hold count before publication; on portable builds this helper is also the release-side gate store |
| `compound_arena.c:compound_borrow` | `arena->access_gate` | `atomic_compare_exchange_weak_explicit` | `acquire`/`relaxed` | Admit one reader only while no writer owns the gate |
| `compound_arena.c:wl_compound_arena_borrow_release` | `arena->access_gate` | `atomic_compare_exchange_weak_explicit` | `release`/`relaxed` | Remove exactly one reader lease without reopening a writer-owned gate |
| `compound_arena.c:wl_compound_arena_mutation_begin` | `arena->access_gate` | `atomic_compare_exchange_weak_explicit` | `acquire`/`relaxed` | Claim exclusive mutation ownership after all reader leases have drained |
| `compound_arena.c:wl_arena_compound_arena_gc_hold_acquire` | `arena->gc_hold_count` | `atomic_compare_exchange_weak_explicit` | `acquire`/`relaxed` | Publish a bounded lifetime contribution while a temporary reader prevents collection or destruction |
| `compound_arena.c:wl_arena_compound_arena_gc_hold_release` | `arena->gc_hold_count` | `atomic_compare_exchange_weak_explicit` | `release`/`relaxed` | Remove GC exclusion before dropping the separate lifetime reference |
| `compound_arena.c:compound_reference_acquire` | `arena->lifetime_state` | `atomic_compare_exchange_weak_explicit` | `acquire`/`relaxed` | Retain an operation or hold; ordinary admission rejects retirement, detached borrows require an existing hold |
| `compound_arena.c:compound_reference_release` | `arena->lifetime_state` | `atomic_compare_exchange_weak_explicit` | `acq_rel`/`acquire` | Drop one reference after gate/token cleanup; the last retired reference alone destroys storage |
| `compound_arena.c:wl_arena_compound_arena_retire` | `arena->lifetime_state` | `atomic_compare_exchange_weak_explicit` | `acq_rel`/`acquire` | Atomically close admission and consume the unique owner; elect destruction when no lease remains |

GC holds preserve handle IDs without changing multiplicities or retaining raw
payload pointers. Acquisition requires an independently live arena and publishes
its count before releasing a temporary reader gate. Collection and destruction
hold the writer gate and refuse while an acquire-load sees a positive count.
Ordinary allocation and multiplicity updates remain permitted. A payload pointer
still needs an ordinary borrow to prevent relocation.

Each stable, noncopyable token contributes one count until release. Release clears
the token before its atomic decrement; its own contribution keeps the arena alive
through retries. After a successful decrement it never accesses the arena, so a
collector may immediately observe zero and retire storage. Release needs no gate
and succeeds during ordinary mutation; it does not run deferred GC. Concurrent
use of the same token and first acquisition against an otherwise unowned arena
being freed are unsupported. Checked GC reports EBUSY without changing output on
hold, freeze, or gate refusal; legacy GC retains its unchanged-epoch skip result.

On MSVC the helper load/store use interlocked intrinsics because the shared
`wl_atomic_u64` compatibility type cannot use C11 atomic operations directly.

### 5.11 Intern module — shared symbol table (5 rows)

The intern table is shared, unsynchronized, by every parallel worker
(Issue #958). Writers (`wl_intern_put`, `wl_intern_get`) serialize on
`intern->lock`; `wl_intern_reverse` and `wl_intern_count` are lock-free
because reverse lookup runs once or twice per row in the string
operations and a lock there costs more than the parallelism is worth.
The three sites are the macro bodies; the call sites they serve are
named in the justification. The cost of the locked write path per put,
with and without a memory governor and at 1, 4 and 8 writers, is
measured by `bench/bench_intern.c`; baselines are in `docs/INTERN_PERF.md`
(Issue #1472).

| Anchor (`file:function[#N]`) | Field | Op | Order | Justification |
|---|---|---|---|---|
| `intern_private.h:WL_INTERN_LOAD_ACQUIRE` | `intern->count` | `atomic_load_explicit` | `acquire` | `WL_INTERN_LOAD_ACQUIRE`, used by `wl_intern_reverse`/`wl_intern_count`. Pairs with the release store below: an id below the observed count names a fully written entry, and the segment holding it is allocated and never moves |
| `intern_private.h:WL_INTERN_LOAD_RELAXED` | `intern->count` | `atomic_load_explicit` | `relaxed` | `WL_INTERN_LOAD_RELAXED`, used by `wl_intern_put`, `intern_resize_prepare`, `intern_retained_bytes_locked` and `wl_intern_free`. Every caller holds `intern->lock` (`wl_intern_free` takes it to release the governor reservation, Issue #1431), so no edge is needed |
| `intern_private.h:WL_INTERN_STORE_RELEASE` | `intern->count` | `atomic_store_explicit` | `release` | `WL_INTERN_STORE_RELEASE`, used by raw and controlled insertion after the string and its segment pointer are written. Publishing the count first would let a lock-free reader dereference an unwritten slot |
| `intern_control.c:wl_intern_control_put_attempt` | `old->state` | `atomic_load_explicit` | `acquire` | Controlled insertion validates the old committed reservation under the writer mutex before admission and the irreversible publication cutoff. The acquire load validates COMMITTED state. Exclusive token ownership under the writer mutex protects all payload coherence checks, including those evaluated before this state load. |
| `intern_control.c:wl_intern_control_put_attempt#2` | `old->owner_bits` | `atomic_load_explicit` | `relaxed` | Owner identity check of the same exclusive committed token. The writer mutex and stable-governor borrowing contract serialize owner changes; this identity load publishes no new payload. |

### 5.12 Existing inventory total

21 + 4 + 9 + 20 + 2 + 2 + 3 + 37 + 5 + 7 + 3 = **113 atomic call sites**
before the source-access contract below.

### 5.13 `wirelog/columnar/source_access.h` — relation source gate (27 rows)

This header-only gate protects relation descriptors and canonical source storage.
It is linked into the production relation lifecycle and its gate state is zero-initialized.
Reader and writer tokens are caller-owned and address-bound; ordinary operation readers
are thread-confined, while session-owned source leases are transferable across serialized teardown.
Relation readers pin the descriptor before resolving and pinning the canonical owner.
Release drops the owner first, then the optional descriptor pin.
The controlled `wl_columnar_source_access_reader_release_step` consumes at
most one gate reference decrement per call. With a secondary descriptor pin,
the token records whether the source or descriptor decrement remains; a
contended single CAS returns `EAGAIN` without losing that token. The legacy
synchronous release API loops this primitive for callers outside the
controlled cleanup path.
Controlled scalar schema cloning uses two separate original reader tokens,
each with no secondary gate. It drains the owner token and then the descriptor
token before publishing its owned result. Unexpected mandatory release failure
aborts while the original token remains reachable; it never returns with lost
stack authority. Name/type reads finish while both pins are held. Source pools
and arenas remain caller-owned and cannot be reset or reclaimed during the call.
The prepared cohort exchange first changes the source gate from the exact
transferable-reader count to WRITER, then changes each descriptor gate from
its exact cohort count to WRITER. Its release-order rollback and restore keep
the source gate closed until every descriptor has its reader count again.
Writer relocation checks the held WRITER state before rekeying an address-bound
token; it neither changes the gate nor publishes relation data.
The relation descriptor itself is still a raw caller-owned pointer: before
`col_rel_destroy_checked()` or pool reset/reuse, callers must stop new
operations from starting and drain/join existing operations that may enter
through that pointer. The embedded gate protects admitted leases; it cannot
make an acquisition racing heap deallocation safe. Worker teardown meets this
precondition at its execution barrier. A lease on the same alias descriptor
blocks its retirement, while readers through a peer descriptor may continue
reading the canonical owner's immutable storage as the alias borrow is
retired. Pool reset is not a synchronization or reclamation barrier; callers
must only reset/reuse slots after relation teardown succeeded and all users of
those slots and arena allocations are quiescent.
| Anchor (file:function[#N]) | Field | Op | Order | Justification |
|---|---|---|---|---|
| `source_access.h:wl_columnar_source_access_gate_busy` | `gate->state` | `atomic_load_explicit` | acquire | Check whether a reader or writer currently owns the source gate |
| `source_access.h:wl_columnar_source_access_writer_claim` | `gate->state` | `atomic_compare_exchange_weak_explicit` | acquire/relaxed | Claim the terminal writer sentinel without racing active readers |
| `source_access.h:wl_columnar_source_access_gate_init` | `gate->state` | `atomic_store_explicit` | relaxed | Establish inactive zero state before publication |
| `source_access.h:wl_columnar_source_access_gate_reader_acquire` | `gate->state` | `atomic_load_explicit` | acquire | Observe writer release before admitting an ordinary or transferable reader |
| `source_access.h:wl_columnar_source_access_gate_reader_acquire#2` | `gate->state` | `atomic_compare_exchange_weak_explicit` | acquire/relaxed | Linearize reader admission without overflowing the writer sentinel |
| `source_access.h:wl_columnar_source_access_gate_reader_try` | `gate->state` | `atomic_load_explicit` | acquire | Observe one gate state before a bounded reader-acquisition attempt |
| `source_access.h:wl_columnar_source_access_gate_reader_try#2` | `gate->state` | `atomic_compare_exchange_strong_explicit` | acquire/relaxed | Attempt one reader increment. A lost CAS keeps the caller cursor ready to retry |
| `source_access.h:wl_columnar_source_access_gate_reader_release` | `gate->state` | `atomic_load_explicit` | acquire | Validate a live reader count before release |
| `source_access.h:wl_columnar_source_access_gate_reader_release#2` | `gate->state` | `atomic_compare_exchange_weak_explicit` | release/relaxed | Publish reader completion and decrement the gate atomically |
| `source_access.h:wl_columnar_source_access_cohort_exchange` | `source->state` | `atomic_compare_exchange_weak_explicit` | acquire/relaxed | Claim source WRITER only when the complete transferable cohort is present, blocking releases before descriptor exchange |
| `source_access.h:wl_columnar_source_access_cohort_exchange#2` | `entries[i].gate->state` | `atomic_compare_exchange_weak_explicit` | acquire/relaxed | Exclude descriptor readers only when each descriptor has exactly its cohort multiplicity |
| `source_access.h:wl_columnar_source_access_cohort_exchange#3` | `entries[i].gate->state` | `atomic_store_explicit` | release | Restore previously exchanged descriptor counts after a later descriptor denies exchange |
| `source_access.h:wl_columnar_source_access_cohort_exchange#4` | `source->state` | `atomic_store_explicit` | release | Reopen the source cohort only after all exchanged descriptors have been restored |
| `source_access.h:wl_columnar_source_access_cohort_validate` | `cohort->source->state` | `atomic_load_explicit` | acquire | Verify source WRITER in a read-only snapshot before restoration |
| `source_access.h:wl_columnar_source_access_cohort_validate#2` | `cohort->entries[i].gate->state` | `atomic_load_explicit` | acquire | Verify every descriptor WRITER in the same read-only snapshot |
| `source_access.h:wl_columnar_source_access_cohort_restore` | `cohort->entries[i].gate->state` | `atomic_compare_exchange_weak_explicit` | release/relaxed | Republish each descriptor's exact reader multiplicity before reopening the source gate |
| `source_access.h:wl_columnar_source_access_cohort_restore#2` | `cohort->source->state` | `atomic_compare_exchange_weak_explicit` | release/relaxed | Republish the source reader count after all descriptors are restored |
| `source_access.h:wl_columnar_source_access_reader_release_step_observed` | `gate->state` | `atomic_load_explicit` | acquire | Observe exactly the source or descriptor gate selected by the retained release cursor |
| `source_access.h:wl_columnar_source_access_reader_release_step_observed#2` | `gate->state` | `atomic_compare_exchange_strong_explicit` | release/relaxed | Decrement one gate reference; contention returns to the caller with the reader token and next gate intact |
| `source_access.h:wl_columnar_source_access_writer_acquire` | `gate->state` | `atomic_compare_exchange_weak_explicit` | acquire/relaxed | Linearize exclusive writer admission and retry spurious failure |
| `source_access.h:wl_columnar_source_access_writer_validate` | `gate->state` | `atomic_load_explicit` | acquire | Validate that the address-bound, same-thread token still owns the exact writer sentinel before authorizing mutation without consuming the token |
| `source_access.h:wl_columnar_source_access_writer_release_observed` | `gate->state` | `atomic_load_explicit` | acquire | Validate the writer state before terminal publication |
| `source_access.h:wl_columnar_source_access_writer_release_observed#2` | `gate->state` | `atomic_compare_exchange_strong_explicit` | release/relaxed | Publish exclusive writer completion with a single checked transition |
| `source_access.h:wl_columnar_source_access_writer_move` | `src->owner->state` | `atomic_load_explicit` | acquire | Confirm that the source token still holds WRITER before moving its address-bound ownership to another token |
| `source_access.h:wl_columnar_source_access_growth_gate_attempt_advance` | `attempt->source->state` | `atomic_load_explicit` | acquire | Observe source reader availability before one bounded receipt transition |
| `source_access.h:wl_columnar_source_access_growth_gate_attempt_advance#2` | `attempt->source->state` | `atomic_compare_exchange_strong_explicit` | acquire/relaxed | Acquire one source reader without retrying a failed compare |
| `source_access.h:wl_columnar_source_access_growth_gate_attempt_advance#3` | `attempt->destination->state` | `atomic_compare_exchange_strong_explicit` | acquire/relaxed | Acquire the destination writer once after source authority is retained |
| `source_access.h:wl_columnar_source_access_growth_gate_attempt_advance#4` | `attempt->destination->state` | `atomic_compare_exchange_strong_explicit` | release/relaxed | Release the destination writer once during reverse cleanup |
| `source_access.h:wl_columnar_source_access_growth_gate_attempt_advance#5` | `attempt->source->state` | `atomic_load_explicit` | acquire | Verify a live source reader count before the final release transition |
| `source_access.h:wl_columnar_source_access_growth_gate_attempt_advance#6` | `attempt->source->state` | `atomic_compare_exchange_strong_explicit` | release/relaxed | Release one source reader once and record completion in the receipt |

### 5.14 `wirelog/columnar/relation.c` and `session.c` — alias ownership and pool promotion (30 rows)

The canonical owner's flattened alias count uses `wl_atomic_u64` because a
quiesced worker can retire its alias while unrelated readers still hold the
canonical owner gate. Loads used for mutation admission are rechecked only
after the owner writer is acquired; the atomic counter alone does not make a
pre-writer policy decision authoritative. New borrows publish before the
source-reader lease is released, and retirement uses an acquire-release CAS so
concurrent alias removals cannot underflow the count.

| Anchor (`file:function[#N]`) | Field | Op | Order | Justification |
|---|---|---|---|---|
| `relation.c:wl_columnar_relation_reader_acquire_controlled#3` | `gate->state` | `atomic_compare_exchange_strong_explicit` | acquire/relaxed | One strong gate attempt per admitted round; the MSVC weak-named shim is strong. Successful authority is initialized before the cancellation tail; reader failures require a new charged round |
| `relation.c:wl_columnar_relation_reader_acquire_controlled#2` | `gate->state` | `atomic_compare_exchange_weak_explicit` | acquire/relaxed | One strong gate attempt per admitted round; the MSVC weak-named shim is strong. Successful authority is initialized before the cancellation tail; reader failures require a new charged round |
| `relation.c:wl_columnar_relation_reader_acquire_controlled` | `gate->state` | `atomic_load_explicit` | acquire | Snapshot reader state only after admitting the first gate round; pairs with prior owner release |
| `relation.c:wl_columnar_relation_writer_acquire_controlled#2` | `gate->state` | `atomic_compare_exchange_strong_explicit` | acquire/relaxed | One strong gate attempt per admitted round; the MSVC weak-named shim is strong. Successful authority is initialized before the cancellation tail; reader failures require a new charged round |
| `relation.c:wl_columnar_relation_writer_acquire_controlled` | `gate->state` | `atomic_compare_exchange_weak_explicit` | acquire/relaxed | One strong gate attempt per admitted round; the MSVC weak-named shim is strong. Successful authority is initialized before the cancellation tail; reader failures require a new charged round |
| `relation.c:col_rel_storage_owner_init` | `storage_alias_borrows` | `atomic_store_explicit` | relaxed | Initialize the empty count before the relation is published |
| `relation.c:col_rel_storage_alias_borrow_count` | `storage_alias_borrows` | `atomic_load_explicit` | acquire | Read policy/accounting state after owner-gate admission or at a stable test boundary |
| `relation.c:col_rel_storage_alias_borrow_acquire` | `storage_alias_borrows` | `atomic_load_explicit` | relaxed | Read the candidate count before the checked increment CAS loop |
| `relation.c:col_rel_storage_alias_borrow_acquire#2` | `storage_alias_borrows` | `atomic_compare_exchange_weak_explicit` | release/relaxed | Publish one new alias borrow without wrapping; retry with the observed value after a lost race |
| `relation.c:col_rel_storage_alias_borrow_release` | `storage_alias_borrows` | `atomic_load_explicit` | acquire | Read the candidate count before refusing underflow or attempting retirement |
| `relation.c:col_rel_storage_alias_borrow_release#2` | `storage_alias_borrows` | `atomic_compare_exchange_weak_explicit` | acq_rel/acquire | Retire one borrow atomically while pairing peer-visible descriptor publication with removal |
| `relation.c:col_rel_mutation_set_unwind` | `init->relation->storage_alias_borrows` | `atomic_store_explicit` | relaxed | Restore the exact provisional legacy borrow snapshot under the descriptor writer; its later release publishes rollback |
| `relation.c:col_rel_mutation_set_acquire_impl` | `relation->storage_alias_borrows` | `atomic_store_explicit` | relaxed | Initialize provisional legacy ownership under descriptor exclusion; finish publishes commit or restores the snapshot before descriptor release |
| `relation.c:col_rel_storage_alias_release_locked` | `owner->storage_alias_borrows` | `atomic_fetch_sub_explicit` | acq_rel | Retire exactly one validated alias borrow as the final old-owner access; release publishes descriptor rebinding and acquire pairs with published borrow accounting |
| `relation.c:col_rel_storage_alias_release` | `alias->storage_alias_borrows` | `atomic_store_explicit` | relaxed | Clear child-borrow metadata while the alias descriptor is exclusively held |
| `relation.c:wl_columnar_relation_raw_lock` | `gate->state` | `atomic_compare_exchange_strong_explicit` | acquire / relaxed | Claim the descriptor or root writer once and retain it across retirement turns |
| `relation.c:wl_columnar_relation_raw_claim` | `r->source_access.state` | `atomic_store_explicit` | release | Return the root writer when live aliases prevent retirement |
| `relation.c:wl_columnar_relation_raw_claim#2` | `owner->storage_alias_borrows` | `atomic_fetch_sub_explicit` | acq_rel | Drop the retiring alias's single borrow while its reader pins the root |
| `relation.c:wl_columnar_relation_raw_claim#3` | `r->descriptor_access.state` | `atomic_store_explicit` | release | Return the descriptor writer on failed admission |
| `relation.c:wl_columnar_relation_raw_ledger` | `l->writer_gate` | `atomic_compare_exchange_strong_explicit` | acquire / relaxed | Serialize relation and timestamp debits or leave both pending on contention |
| `relation.c:wl_columnar_relation_raw_ledger#2` | `l->writer_gate` | `atomic_exchange_explicit` | release | Publish both ledger updates before the next writer enters |
| `relation.c:wl_columnar_relation_raw_header` | `r->storage_alias_borrows` | `atomic_store_explicit` | relaxed | Leave an inert pool tombstone under the retained descriptor writer |
| `relation.c:wl_columnar_relation_raw_header#2` | `r->source_access.state` | `atomic_store_explicit` | release | Keep the pool slot closed until reset or reuse. The descriptor writer remains held from claim |
| `relation.c:col_rel_install_shared_view_unprotected` | `dst->storage_alias_borrows` | `atomic_store_explicit` | relaxed | A newly installed alias descriptor has no child aliases of its own |
| `relation.c:wl_columnar_memory_reservation_inert` | `reservation->owner_bits` | `atomic_load_explicit` | relaxed | Confirm a prepared radix workspace reservation has no owner before reusing its caller-owned token storage; the helper is called while the exact mutation lease stabilizes the relation and workspace |
| `relation.c:wl_columnar_memory_reservation_inert#2` | `reservation->state` | `atomic_load_explicit` | relaxed | Confirm the token is inert before workspace preparation; this is an initialization check, not a concurrent ownership decision, under the caller's mutation lease |
| `relation.c:wl_columnar_relation_rebind_permit_valid` | `lease->owner->state` | `atomic_load_explicit` | acquire | Validate that the upgraded canonical source gate holds WRITER before publication |
| `relation.c:wl_columnar_relation_rebind_permit_valid#2` | `lease->secondary_owner->state` | `atomic_load_explicit` | acquire | Validate that the upgraded destination descriptor gate holds WRITER before publication |
| `relation.c:wl_columnar_relation_install_shared_view_with_lease` | `dst->descriptor_access.state` | `atomic_compare_exchange_weak_explicit` | acquire/relaxed | Upgrade the sole transferable descriptor reader to exclusive descriptor admission and retry spurious failure |
| `relation.c:wl_columnar_relation_install_shared_view_with_lease#2` | `destination_owner->source_access.state` | `atomic_compare_exchange_weak_explicit` | acquire/relaxed | Upgrade the session's sole transferable source reader to exclusive publication admission and retry spurious failure |
| `relation.c:wl_columnar_relation_install_shared_view_with_lease#3` | `destination_owner->source_access.state` | `atomic_store_explicit` | release | Publish source completion and restore the transferable reader count to one before restoring the descriptor, including failure rollback |
| `relation.c:wl_columnar_relation_install_shared_view_with_lease#4` | `dst->descriptor_access.state` | `atomic_store_explicit` | release | Publish descriptor completion and restore the transferable reader count to one after source cleanup, including failure rollback |
| `session.c:session_pool_rel_transfer_payload` | `dst->storage_alias_borrows` | `atomic_store_explicit` | relaxed | Initialize the new heap descriptor without copying its source atomic |
| `session.c:session_pool_rel_move_metadata` | `src->metadata_reservation.state` | `atomic_load_explicit` | acquire | Confirm the pool slot's metadata token is committed before rebinding it to the heap descriptor |
| `session.c:session_pool_rel_move_metadata#2` | `src->metadata_reservation.owner_bits` | `atomic_load_explicit` | acquire | Confirm the pool slot still owns the metadata token before transfer |
| `session.c:session_pool_rel_move_name` | `src->pool_name_reservation.state` | `atomic_load_explicit` | acquire | Confirm the pool-name token is committed before rebinding it to the heap descriptor or restoring it to the pool slot |
| `session.c:session_pool_rel_move_name#2` | `src->pool_name_reservation.owner_bits` | `atomic_load_explicit` | acquire | Confirm the source descriptor owns the name token during the guarded transfer |
| `session.c:session_pool_rel_promote` | `src->retained_reservation.state` | `atomic_load_explicit` | acquire | Admit relocation only when the pool slot's address-bound reservation is empty |
| `session.c:session_pool_rel_promote#2` | `src->retained_reservation.owner_bits` | `atomic_load_explicit` | acquire | Promote a committed reservation only when the pool slot still owns it |
| `session.c:session_pool_rel_promote#3` | `src->storage_alias_borrows` | `atomic_store_explicit` | relaxed | Leave the closed pool tombstone with no child aliases |

112 + 21 + 37 = **170 atomic call sites** in the summarized groups; the full
symbol-anchored inventory below covers all groups.

The `#N` suffix counts all atomic sites in a symbol, regardless of operation;
the first site remains unsuffixed. `scripts/ci/check-threading-doc.sh` uses
`scripts/ci/threading_doc_anchors.py` to discover the same source sites,
ignoring comments, strings, and function-pointer declarations. Each audit
row resolves to a unique `file:function[#N]` or macro anchor, checks the
documented operation, and is compared against the complete source inventory.
A mismatch or stale anchor fails `meson test --suite abi:threading_doc`.

The checker strips a trailing carriage return from every inventory and
row line before splitting fields (Issue #1464). On Windows the helper's
`--dump` output goes through a text-mode stdout and ends every line in
CRLF; without the strip a CR on the anchor field would make every row
report `does not resolve uniquely` at once. The row extraction already
discards a CR from a CRLF copy of this document, and the strip is applied
to both inputs so neither depends on the other's shape.
`scripts/ci/test-threading-doc.sh` covers the CRLF inventory case through
a stub helper.

### 5.15 `wirelog/columnar/relation.c` — canonical staged replacement (6 rows)

Staged replacement builds a candidate descriptor beside the destination and
publishes it in one step, under a source writer the caller already holds.
Three pieces of state have to cross that swap intact. The destination's
retained memory reservation is validated before anything is staged, so a
replacement never plans to release accounting that is no longer committed.
Both gates' own states are captured from the outgoing descriptor and restored
onto the committed one, because `*dst = *staged` overwrites them along with
every other field: without the capture the writer lease held across
prepare/commit would be discarded by the publication it is protecting, and
the peer descriptor reader it accounts for would be released against a zeroed
gate -- which reports EINVAL after a commit that in fact succeeded.

| Anchor (file:function[#N]) | Field | Op | Order | Justification |
|---|---|---|---|---|
| `relation.c:col_rel_replacement_old_reservation_valid` | `dst->retained_reservation.state` | `atomic_load_explicit` | acquire | Confirm the destination's retained reservation is still committed before staging over it; acquire pairs with the release that published the reservation, so the bytes it accounts are visible before the replacement plans their release |
| `relation.c:col_rel_commit_replacement_retain_writer_locked` | `old.source_access.state` | `atomic_load_explicit` | acquire | Capture the outgoing descriptor's admission state before `*dst = *staged` overwrites it, so the writer lease the caller holds across prepare and commit survives the swap |
| `relation.c:col_rel_commit_replacement_retain_writer_locked#2` | `old.descriptor_access.state` | `atomic_load_explicit` | acquire | Capture the outgoing descriptor's peer-reader gate for the same reason as the source gate above; without it `*dst = *staged` discards the descriptor reader later writer release must account for |
| `relation.c:col_rel_commit_replacement_retain_writer_locked#3` | `dst->storage_alias_borrows` | `atomic_store_explicit` | relaxed | The committed descriptor starts with no child aliases; relaxed because the borrow count is republished under the gate stores below, which order it |
| `relation.c:col_rel_commit_replacement_retain_writer_locked#4` | `dst->source_access.state` | `atomic_store_explicit` | release | Republish the captured admission state onto the committed descriptor; the release orders every field written above it before another thread can observe the gate |
| `relation.c:col_rel_commit_replacement_retain_writer_locked#5` | `dst->descriptor_access.state` | `atomic_store_explicit` | release | Republish the captured peer-reader gate so a descriptor reader taken before the swap is still counted when the writer lease is eventually released |

### 5.15a `wirelog/columnar/relation.c` — mutable governed image (7 rows)

The source writer stays held while a private image is prepared and mutated.
Commit captures both gate states before replacing the descriptor, then
restores them after moving the image's current reservations to the source.

| Anchor (file:function[#N]) | Field | Op | Order | Justification |
|---|---|---|---|---|
| `relation.c:col_rel_image_token_valid` | `token->state` | `atomic_load_explicit` | acquire | Validate a committed reservation before the image stages or transfers ownership |
| `relation.c:col_rel_image_token_valid#2` | `token->owner_bits` | `atomic_load_explicit` | acquire | Confirm the reservation belongs to the exact source or image descriptor |
| `relation.c:col_rel_mutable_image_commit` | `old.source_access.state` | `atomic_load_explicit` | acquire | Preserve the source writer admission state across whole-descriptor publication |
| `relation.c:col_rel_mutable_image_commit#2` | `old.descriptor_access.state` | `atomic_load_explicit` | acquire | Preserve the descriptor gate state across the same publication |
| `relation.c:col_rel_mutable_image_commit#3` | `source->source_access.state` | `atomic_store_explicit` | release | Republish the held source writer state after all image fields and tokens are installed |
| `relation.c:col_rel_mutable_image_commit#4` | `source->descriptor_access.state` | `atomic_store_explicit` | release | Republish the captured descriptor gate before the writer is released |
| `relation.c:col_rel_mutable_image_commit#5` | `old.storage_alias_borrows` | `atomic_store_explicit` | relaxed | Clear the stack retirement copy's alias count before physical cleanup; the copy is private |

### 5.16 `wirelog/columnar/memory_governor.c` and `relation.c` — atomic
replacement admission and compaction (27 rows)

Replacement admission temporarily accounts for the new footprint while the
old reservation remains committed. The overlap CAS is the admission
linearization point; token state stores publish rollback and commit results.
Compaction validates the retained reservation before replacing storage, so
the replacement transaction never releases an uncommitted token. Committed
growth uses the same overlap state with a private transition kind: the old
bytes and added bytes remain charged until commit or rollback, and a growth
commit keeps their sum without crediting either image.

| Anchor (file:function[#N]) | Field | Op | Order | Justification |
|---|---|---|---|---|
| `memory_governor.c:reserve_replacement_overlap` | `reserved_bytes` | `atomic_load_explicit` | relaxed | Read the current overlap total before the admission CAS loop |
| `memory_governor.c:reserve_replacement_overlap#2` | `usable_bytes` | `atomic_load_explicit` | relaxed | Read the immutable replacement admission limit |
| `memory_governor.c:reserve_replacement_overlap#3` | `reserved_bytes` | `atomic_compare_exchange_weak_explicit` | acquire/relaxed | Linearize overflow detection without wrapping the shared total |
| `memory_governor.c:reserve_replacement_overlap#4` | `reserved_bytes` | `atomic_compare_exchange_weak_explicit` | relaxed/relaxed | Admit the replacement overlap without exceeding the usable limit |
| `memory_governor.c:begin_overlap` | `reservation->state` | `atomic_store_explicit` | release | Restore committed state after invalid overlap input |
| `memory_governor.c:begin_overlap#2` | `reservation->state` | `atomic_store_explicit` | release | Restore committed state after growth arithmetic overflow |
| `memory_governor.c:begin_overlap#3` | `reservation->state` | `atomic_store_explicit` | release | Restore committed state after overlap admission denial |
| `memory_governor.c:begin_overlap#4` | `reservation->state` | `atomic_store_explicit` | release | Publish the overlap kind and bytes before the replacing state |
| `memory_governor.c:wl_columnar_memory_commit_replacement` | `reservation->state` | `atomic_store_explicit` | release | Restore replacing state when a growth token reaches replacement commit |
| `memory_governor.c:wl_columnar_memory_commit_replacement#2` | `reservation->state` | `atomic_store_explicit` | release | Restore replacing state when replacement accounting cannot complete |
| `memory_governor.c:wl_columnar_memory_commit_replacement#3` | `reservation->state` | `atomic_store_explicit` | release | Publish committed replacement bytes after returning old credit |
| `memory_governor.c:wl_columnar_memory_commit_growth` | `reservation->state` | `atomic_store_explicit` | release | Restore replacing state on wrong kind or invalid growth sum |
| `memory_governor.c:wl_columnar_memory_commit_growth#2` | `reservation->state` | `atomic_store_explicit` | release | Publish the committed sum after keeping both charged images |
| `memory_governor.c:rollback_overlap` | `reservation->state` | `atomic_store_explicit` | release | Restore replacing state when the rollback kind does not match |
| `memory_governor.c:rollback_overlap#2` | `reservation->state` | `atomic_store_explicit` | release | Restore replacing state when overlap credit cannot be returned |
| `memory_governor.c:rollback_overlap#3` | `reservation->state` | `atomic_store_explicit` | release | Publish committed old bytes after returning overlap credit |
| `relation.c:col_rel_compact_impl` | `retained_reservation.state` | `atomic_load_explicit` | acquire | Validate the retained reservation before preparing a replacement footprint |
| `relation.c:col_rel_compact_impl#2` | `retained_reservation.state` | `atomic_load_explicit` | acquire | Recheck a previously admitted replacement token before retrying its publication after an earlier physical-growth failure |
| `relation.c:col_rel_compact_many` | `retained_reservation.state` | `atomic_load_explicit` | acquire | Validate each retained reservation before compacting a relation |
| `relation.c:col_rel_compact_many#2` | `retained_reservation.state` | `atomic_load_explicit` | acquire | Revalidate the reservation before the second compaction path |
| `relation.c:col_rel_reservation_rollback` | `retained_reservation.state` | `atomic_load_explicit` | acquire | Read the reservation state before deciding whether rollback still owns an admitted token |
| `relation.c:col_rel_retire_payload_credit` | `retained_reservation.state` | `atomic_load_explicit` | acquire | Check whether a growth transaction still owns both images before reducing the payload token after physical retirement |
| `relation.c:col_rel_payload_txn_rollback` | `retained_reservation.state` | `atomic_load_explicit` | acquire | Test-only rollback witness checks the growth state after private storage is freed and before its credit returns |
| `relation.c:wl_columnar_relation_retirement_reservation_valid` | `retained_reservation.owner_bits` | `atomic_load_explicit` | acquire | Confirm the retained reservation is still owned by this relation before retirement |
| `relation.c:wl_columnar_relation_retirement_reservation_valid#2` | `retained_reservation.state` | `atomic_load_explicit` | acquire | Read the token state before validating committed or replacing reservation ownership |
| `relation.c:wl_columnar_relation_retirement_writer_valid` | `source_access.state` | `atomic_load_explicit` | acquire | Confirm the retirement writer still owns the source-access gate |
| `relation.c:wl_columnar_relation_retirement_commit` | `storage_alias_borrows` | `atomic_store_explicit` | relaxed | Clear the alias count when a pooled relation descriptor is reset for reuse |

### 5.17 `wirelog/columnar/eval_delta.c` — observer and retraction reservations (5 rows)

Observer cleanup releases only admitted tokens. The session owns these stable
reservation objects exclusively; their state follows the governor protocol.
Observer retirement frees each credited physical buffer before releasing its
credit. A refusal retains the original token and a session-owned progress marker
so the next serialized cleanup can resume. Metadata credit moves into a
session-owned token before the observer allocation is freed, allowing its
release to be retried without retaining freed storage.

| Anchor (file:function[#N]) | Field | Op | Order | Justification |
|---|---|---|---|---|
| `eval_delta.c:wl_columnar_eval_delta_observer_release_credit` | `token->state` | `atomic_load_explicit` | acquire | Observe reservation state before checked retirement; preserve the original token when release refuses |
| `eval_delta.c:wl_columnar_eval_delta_release_token` | `token->state` | `atomic_load_explicit` | acquire | Observe temporary scratch reservation state before its local release path |
| `eval_delta.c:wl_columnar_eval_delta_observer_discard` | `sess->delta_observer_retirement_metadata.state` | `atomic_load_explicit` | acquire | Check the session-owned metadata token before retrying observer retirement |
| `eval_delta.c:wl_columnar_eval_delta_resource_credit` | `token->state` | `atomic_load_explicit` | acquire | Select and retain the actual reservation rollback/finish mode; recognize EMPTY/RELEASED without copying the token |
| `eval_delta.c:wl_columnar_eval_delta_resource_progress_value` | `p->credit->state` | `atomic_load_explicit` | acquire | Observe progress of the selected still-live credit receipt on a refused return; conveys no Native authority |
| `eval_delta.c:wl_retraction_stage_prepare` | `r->retained_reservation.state` | `atomic_load_explicit` | acquire | Validate the committed payload token under the relation writer before staging a second physical image |
| `eval_delta.c:wl_retraction_stage_prepare#2` | `r->retained_reservation.owner_bits` | `atomic_load_explicit` | acquire | Confirm the token is still bound to the canonical relation before growing its charge |

### 5.18 `wirelog/columnar/eval_dedup.c` — governed hash token and test fault (5 rows)

The relation's writer owns the dedup table and its token. Validation reads
the committed token after publication and before a growth transaction.

| Anchor (file:function[#N]) | Field | Op | Order | Justification |
|---|---|---|---|---|
| `eval_dedup.c:wl_columnar_eval_dedup_set_metadata_bytes` | `r->dedup_reservation.state` | `atomic_load_explicit` | acquire | Confirm an empty table has no active reservation before attach or reuse |
| `eval_dedup.c:wl_dedup_token_valid` | `r->dedup_reservation.state` | `atomic_load_explicit` | acquire | Confirm a populated table is covered by a committed token before mutation or lookup |
| `eval_dedup.c:wl_dedup_token_valid#2` | `r->dedup_reservation.owner_bits` | `atomic_load_explicit` | acquire | Confirm the committed token belongs to this relation before growth or transfer |
| `eval_dedup.c:wl_columnar_eval_dedup_test_fail_next_growth_alloc` | test-only fault flag | `atomic_store_explicit` | release | Arm one allocation refusal before a test invokes dedup growth; excluded from the production library |
| `eval_dedup.c:wl_columnar_eval_dedup_set_grow` | test-only fault flag | `atomic_exchange_explicit` | acquire-release | Consume the one-shot fault safely when test workers grow dedup tables; excluded from the production library |

### 5.19 `wirelog/columnar/lftj.c` — governed admission test hook (2 rows)

The test-only admission hook temporarily lowers the governor limit to force
the inner LFTJ reservation down its denial path. The load and store are
excluded from the production library.

| Anchor (file:function[#N]) | Field | Op | Order | Justification |
|---|---|---|---|---|
| `lftj.c:wl_columnar_lftj_join_typed_governed` | `memory_governor->usable_bytes` | `atomic_load_explicit` | relaxed | Save the configured admission limit before the test hook applies a temporary denial limit |
| `lftj.c:wl_columnar_lftj_join_typed_governed#2` | `memory_governor->usable_bytes` | `atomic_store_explicit` | relaxed | Apply the test-only denial limit while this thread forces the inner reservation failure; excluded from the production library |

The complete source audit now contains **222 atomic call sites**.

### 5.20 `wirelog/columnar/ops.c` — LFTJ output growth admission test hook (3 rows)

The test-only growth hook saves the configured governor limit, sets
`usable_bytes` to the already-reserved total to force a growth denial, then
restores the limit after the append attempt. These operations are excluded
from the production library.

| Anchor (file:function[#N]) | Field | Op | Order | Justification |
|---|---|---|---|---|
| `ops.c:lftj_test_before_output_growth` | `memory_governor->usable_bytes` | `atomic_load_explicit` | relaxed | Save the configured limit before the test hook forces output-growth admission to fail; test-only and excluded from the production library |
| `ops.c:lftj_test_before_output_growth#2` | `memory_governor->usable_bytes` | `atomic_store_explicit` | relaxed | Temporarily set the limit to the current reserved total so the output-growth reservation is denied; test-only and excluded from the production library |
| `ops.c:lftj_test_after_output_append` | `memory_governor->usable_bytes` | `atomic_store_explicit` | relaxed | Restore the saved governor limit after the append attempt; test-only and excluded from the production library |

The complete source audit now contains **225 atomic call sites**.

### 5.21 `wirelog/columnar/ops.c` — LFTJ output construction admission test hook (3 rows)

The test-only constructor hook records and temporarily lowers the governor
limit to exercise denied initial output allocation, then restores the limit.
These operations are excluded from the production library.

| Anchor (file:function[#N]) | Field | Op | Order | Justification |
|---|---|---|---|---|
| `ops.c:lftj_test_before_output_construction` | `memory_governor->usable_bytes` | `atomic_load_explicit` | relaxed | Save the configured limit before the test hook forces initial output-construction admission to fail; test-only and excluded from the production library |
| `ops.c:lftj_test_before_output_construction#2` | `memory_governor->usable_bytes` | `atomic_store_explicit` | relaxed | Temporarily lower the limit so initial output construction is denied; test-only and excluded from the production library |
| `ops.c:lftj_test_after_output_construction` | `memory_governor->usable_bytes` | `atomic_store_explicit` | relaxed | Restore the saved limit after the constructor attempt; test-only and excluded from the production library |

The complete source audit now contains **228 atomic call sites**.

### 5.22 `wirelog/columnar/eval_tdd_insert.c` — insertion round counter (4 rows)

Issue #2122: the tasks of one insertion round take the round's runs from a
shared counter and stop early once any task has failed.  Apart from shared
state that synchronises itself -- such as the reader gates of the inputs,
the intern table, the memory governor, the relation identity counter and
the mutation-set counter -- a run writes only its own clone and its own
output bags.  The coordinator reads those after `wl_workqueue_wait_all()`
or `wl_workqueue_drain()`, which order the tasks' writes before the
coordinator's reads.

| Anchor (file:function[#N]) | Field | Op | Order | Justification |
|---|---|---|---|---|
| `eval_tdd_insert.c:insert_task_fn` | `round->stop` | `atomic_load_explicit` | acquire | Stop taking runs once another task of the round has failed; a run already taken still finishes |
| `eval_tdd_insert.c:insert_task_fn#2` | `round->next` | `atomic_fetch_add_explicit` | relaxed | Take the next run index; each index goes to exactly one task, and the runs themselves are published by the workqueue barrier |
| `eval_tdd_insert.c:insert_task_fn#3` | `round->stop` | `atomic_store_explicit` | release | Tell the other tasks to stop after this task's run failed; the failure code itself is read after the barrier |
| `eval_tdd_insert.c:wl_columnar_eval_tdd_insert_stratum` | `round.stop` | `atomic_store_explicit` | release | Stop the tasks already submitted when a later submit fails, before the coordinator drains the queue |

The complete source audit now contains **232 atomic call sites**.

### 5.23 `wirelog/columnar/relation.c` — lease-validation test counter (2 rows)

Issue #2072: test builds that define `WL_TEST_MUTATION_SET_HOOK` count the
calls of `col_rel_mutation_lease_validate`, so a test can bound the full
lease validations a batch append takes.  Other builds compile neither row.

| Anchor (`file:function[#N]`) | Field | Op | Order | Justification |
|---|---|---|---|---|
| `relation.c:wl_columnar_relation_test_lease_validations_peek` | `wl_lease_validations` | `atomic_load_explicit` | `relaxed` | Test-only seam reads the count of full lease validations so a single-threaded window can count the validations in it; only the delta matters, and no other state is read through it |
| `relation.c:col_rel_mutation_lease_validate_counted` | `wl_lease_validations` | `atomic_fetch_add_explicit` | `relaxed` | Test builds only (`WL_TEST_MUTATION_SET_HOOK`): count one full lease validation; the counter is read only as a delta and publishes no other state |

The complete source audit now contains **234 atomic call sites**.

### 5.24 Managed binary relation retirement (#1821 prerequisite, 11 rows)

The managed binary builder creates private two-column INT64 storage one
funded allocation or initialization action at a time. Retirement first takes
the relation's descriptor and storage writer gates as one all-or-release round.
That address-bound round stays on the creating thread through every cleanup
yield, including token-credit retries. Before freeing the descriptor, the
round is armed while both writer sentinels are still present. After the free,
the receipt is consumed locally: it clears only its own fields and never
dereferences either gate address. This closes the relation permanently before
its storage can be reclaimed; callers must transfer exclusive lifetime before
starting retirement and must not use any other raw pointer afterward.

| Anchor (file:function[#N]) | Field | Op | Order | Justification |
|---|---|---|---|---|
| `relation.c:wl_columnar_relation_managed_empty_token` | `token->state` | `atomic_load_explicit` | acquire | Validate an EMPTY embedded token while both relation writer gates exclude concurrent reservation mutation |
| `relation.c:wl_columnar_relation_managed_empty_token#2` | `token->owner_bits` | `atomic_load_explicit` | acquire | Require no owner to survive an EMPTY token before moving it into the stable receipt |
| `relation.c:wl_columnar_relation_managed_token_valid` | `token->state` | `atomic_load_explicit` | acquire | Snapshot the token state under exclusive relation authority before selecting committed release or reserved rollback |
| `relation.c:wl_columnar_relation_managed_token_valid#2` | `token->owner_bits` | `atomic_load_explicit` | acquire | Preserve the original relation owner identity in the detached retirement receipt |
| `relation.c:wl_columnar_relation_managed_gate_round_validate_funded` | `request->gate->state` | `atomic_load_explicit` | acquire | Revalidate both held writer sentinels before each pre-free cleanup action; never used after descriptor free |
| `relation.c:wl_columnar_relation_managed_retirement_validate` | `storage_alias_borrows` | `atomic_load_explicit` | acquire | Reject aliases while descriptor and storage writers prevent a borrow from racing validation |
| `relation.c:wl_columnar_relation_managed_retirement_detach` | `source->state` | `atomic_load_explicit` | acquire | Distinguish an explicit EMPTY slot from a live token before moving exactly one reservation |
| `relation.c:wl_columnar_relation_managed_retirement_detach#2` | `retirement->tokens[index].owner_bits` | `atomic_load_explicit` | acquire | Capture the original token owner before the relation descriptor is eventually freed |
| `relation.c:wl_columnar_relation_managed_retirement_credit` | `retirement->tokens[index].state` | `atomic_load_explicit` | acquire | Choose reserved rollback or committed release without rereading relation storage |
| `relation.c:wl_columnar_relation_managed_retirement_credit#2` | `retirement->tokens[index].owner_bits` | `atomic_load_explicit` | acquire | Confirm detached owner identity immediately before the receipt begins its one-shot claim |
| `source_access.h:wl_columnar_source_access_gate_round_arm_terminal_consume_observed` | `request->gate->state` | `atomic_load_explicit` | acquire | Verify every writer sentinel before arming local-only receipt consumption after the protected relation is freed |

The complete source audit now contains **245 atomic call sites**.

### 5.25 Managed binary candidate merge (#1821)

The managed candidate attempt acquires descriptor and storage reader gates for
both input relations in one all-or-release round. Its receipt, input pointers,
output builders, and retirement receipts are address- and creator-thread-bound;
the caller keeps both input descriptors alive and excludes raw-pointer use until
cleanup reaches DONE. Source and candidate remain immutable for the full round.

`take_result` transfers the replacement and delta together once. Before that
cutoff the attempt owns every output allocation; after it the caller owns both
outputs, while the attempt retains the scratch builder and both input gates
through charged maintenance cleanup. A terminal evaluation stop keeps those
resources reachable and requires abort cleanup with a fresh maintenance
control. ACK is valid only after every retirement receipt is DONE and the input
reader round is released. Calls, including cleanup and ACK, stay on the thread
that began the attempt.

---

## 6. Lock-free SPSC delta queue

The delta-message ring buffer at `wirelog/util/lockfree_queue.{c,h}`
is a per-(producer,consumer)-pair Single-Producer Single-Consumer
ring with the classic two-cursor design (`tail` for producer,
`head` for consumer). Each cursor lives on its own 64-byte cache
line (`lockfree_queue.c:69-81`).

### Ordering contract

- The producer's `WL_ATOMIC_STORE_RELEASE(&q->tail, new_tail)` at
  enqueue publishes both the slot contents and the new tail.
- The consumer's `WL_ATOMIC_LOAD_ACQUIRE(&q->tail)` at dequeue
  acquires every byte the producer published before its release.
- The producer's reads of `q->head` use `acquire` to know how many
  slots are free; the consumer's reads of `q->head` (its own
  cursor) use `relaxed`.

Symmetric for the consumer's `head` cursor.

### W-way fan-in

For `W` producers feeding one consumer, the MPSC wrapper in the same
file instantiates `W` SPSC queues, one per producer, and the consumer
round-robins dequeues across all `W` tails. This is mechanically MPSC
but the implementation is `W` independent SPSCs — never an MPMC. The
recursive TDD path no longer uses this queue; since #1373 its worker
deltas travel through the batch channel described in the last section.

### W=512 stress

The 64-byte padding matters at scale: with 512 workers, every
coordinator dequeue scans 512 tails. Without padding the tails
share cache lines with their corresponding heads, and the
cache-line ping-pong cost dominates throughput. The padding cost
is `3 * 64 = 192` bytes per ring; benefit is 2-10x throughput.

---

## 7. K-fusion parallel dispatch threshold

K-fusion is the columnar evaluator's strategy for evaluating a body
of K rule atoms in parallel branches. Two thresholds gate it; they
are **not** the same threshold and conflating them is a known
documentation hazard.

### 7.1 Plan-emission threshold (K ≥ 2)

The optimizer's plan generator at `wirelog/exec_plan_gen.c` emits a
`WL_PLAN_OP_K_FUSION` operator when an IDB body has K ≥ 2 atoms
that can be fused. Below K = 2 there is nothing to fuse; the planner
emits a non-fused chain.

### 7.2 Parallel-runtime threshold (K ≥ 4)

`wirelog/columnar/kfusion.c` defines:

```
#define WL_KFUSION_MIN_PARALLEL_K 4
```

At the dispatch site, the runtime picks between
parallel and serial K-fusion:

```c
uint32_t active_workers = live_count < sess->num_workers
    ? live_count : sess->num_workers;
wl_work_queue_t *wq = NULL;
if (active_workers > 1
    && (live_count >= WL_KFUSION_MIN_PARALLEL_K || adaptive_parallel)) {
    /* ... ensure workqueue, dispatch parallel branches ... */
    wq = sess->wq;
}
if (!wq || (live_count < WL_KFUSION_MIN_PARALLEL_K
        && !adaptive_parallel)) {
    return col_op_k_fusion_serial(op, stack, sess);
}
```

So:

- **K = 2 or K = 3**: plan emits `WL_PLAN_OP_K_FUSION`, runtime starts on
  the **serial** branch and may enable parallel dispatch after adaptive
  evidence (`col_op_k_fusion_serial`).
- **K ≥ 4 and `num_workers > 1`**: runtime allocates per-worker
  sessions and dispatches branches in parallel.

### 7.3 Calibration rationale

The serial-vs-parallel cutover at K = 4 was set empirically. Below
that threshold the workqueue dispatch overhead and the per-worker
session allocation (`COL_SESSION(sess)->kfusion_alloc_ns` profiled
at `kfusion.c:633`) exceed the saved tuple work for the CRDT and
DDISASM workloads measured in the v0.40 perf gate
(`tests/test_crdt_perf_gate.c`, `bench/bench_flowlog.c`). The
    `kfusion.c` comment block records the measurement summary:
**DDISASM K = 3 is 14% slower with 8-worker parallel than serial.**

Cross-reference: #731 (CRDT median-time perf gate landing) for the
empirical evidence anchoring K = 4.

### 7.4 Workload-adaptive low-K dispatch

K=2 and K=3 use a session-local conservative policy in
`wirelog/columnar/kfusion_adaptive.c`. Each K-fusion operator starts in
the serial path. The policy records the complete invocation duration,
including branch evaluation, workqueue wait, merge, cleanup, and result
stack effects. After three valid serial observations it permits parallel
probe invocations; three valid parallel observations must beat the serial
EWMA by at least 5% before the policy enters the parallel state.

The policy has three states: `UNKNOWN`, `SERIAL`, and `PARALLEL`. A
cooldown provides hysteresis after transitions, and invalid timing,
dispatch errors, insufficient observations, or ambiguous results return
to the serial fallback. A change in operator, worker count, or relation
size class creates a fresh record, so stale measurements are not reused.

The adaptive records belong only to the coordinator session. K-fusion
worker session copies set the policy pointer to `NULL`; workers never
update or free coordinator state. Session snapshot profiling preserves
the learned records, while session destruction releases them.

The fixed `K >= 4` threshold and its parallel path are unchanged. The
adaptive policy does not change planner metadata, public ABI, merge logic,
or worker cleanup semantics. Deterministic policy tests use synthetic
observations rather than wall-clock sleeps; workload-level calibration
remains a pinned-runner measurement task.

---

## 8. Compound-arena epoch boundary contract

The compound arena (`wirelog/arena/compound_arena.{h,c}`) is a
generational allocator backing variable-width tuple values across
iterations. Its epoch boundary fires at the end of each evaluation
sub-pass and reclaims the previous epoch's storage.

### 8.1 Coordinator-only invariant

Worker sessions **borrow** the coordinator's compound arena and its
fixed-and-growth admission reservations. Workers are forbidden to advance the
arena's epoch counter or to free its memory; only the coordinator may do so.
The coordinator destroys the arena before releasing its shared
memory-governor reference, so the reservation callback always observes a
live governor. The arena's callback context must not be copied or released
by a worker. The live invariant
that enforces this is the `sess->coordinator == NULL` predicate:

Compound payload and entry-array growth must occur in the coordinator's
single-mutator window, before workers borrow the arena or after all workers
have been destroyed. A worker-held lookup pointer must not span a coordinator
growth replacement. Enforcement and deterministic fault-injection coverage
for this window are tracked separately in #1423.

- `wirelog/columnar/kfusion.c:561-570` (K-fusion path):
  ```c
  if (sess->coordinator == NULL
      && sess->compound_arena && sess->rotation_ops
      && sess->rotation_ops->gc_epoch_boundary) {
      sess->rotation_ops->gc_epoch_boundary(sess);
  }
  ```
  The `sess->compound_arena` conjunct is the defensive NULL-pointer
  guard noted in the surrounding `kfusion.c:555-565` comment block;
  the `coordinator == NULL` conjunct is the load-bearing
  coordinator-only invariant.
- `wirelog/columnar/eval_serial.c:788-791` (eval-stratum sub-pass tail): the
  same gate.

The rotation strategy itself does **not** re-check the predicate
(`wirelog/columnar/rotation_standard.c:28-32`,
`rotation_pinned.c:50-56` both unconditionally call
`wl_compound_arena_gc_epoch_boundary`); the caller is responsible
for gating.

### 8.2 Provenance of the gate

The gate was added in `61e081b` (`fix(#579): skip compound arena GC
dispatch in worker context`). Before that fix, ThreadSanitizer
caught a race on `arena->current_epoch` once worker sessions started
borrowing the coordinator's arena under issue #579's compound-arena
sharing refactor.

The regression test pinning the invariant is
`tests/test_worker_arena_borrow.c::test_worker_skips_gc_epoch_boundary_dispatch`.

### 8.3 Freeze guard is NOT yet wired

The compound arena ships a freeze API
(`wl_compound_arena_freeze` / `wl_compound_arena_unfreeze` at
`wirelog/arena/compound_arena.h:254-299`) intended as a long-term
backstop: a frozen arena rejects allocator mutations entirely. As of
v0.40.99 this guard is **not wired around K-fusion or TDD dispatch**.
The `coordinator == NULL` gate, not freeze, is the live invariant.

Refactors that touch the gate must not assume freeze covers them.

### 8.4 TDD parallelism reuses the gate

The TDD (Tuple-at-a-time Differential Dataflow) worker model
launches via `tdd_init_workers_hybrid` / `tdd_exchange_deltas` /
`tdd_bdx_exchange_deltas` (referenced from
`wirelog/exec_plan_gen.c:2086,2090,2225`). TDD workers carry the
same `sess->coordinator != NULL` marker and are therefore
automatically excluded from GC-epoch dispatch by the same gate
above. No separate gate exists for TDD.

---

## 9. Signal-safety

wirelog is **not async-signal-safe**.

- `WL_LOG` (the structured logger declared in `wirelog/util/log.h`)
  is explicitly NOT async-signal-safe; see `docs/ERROR_MODEL.md`
  and the internal comment block in `wirelog/util/log.h`.
- After `fork()`, if the child changes the log sink, the child
  must call `wl_log_init()` again.
- The `mem_ledger`, the SPSC delta queue, the columnar evaluator,
  and the I/O adapter framework all use mutexes and/or allocate
  memory. Mutexes are not async-signal-safe; `malloc` is not
  async-signal-safe. Do not call `wirelog_*` from a signal handler.

There is currently no installed `wirelog_session_*` cancellation API.
The internal #1819 evaluation-control foundation offers an independently retained
control whose cancellation request uses an atomic operation without acquiring a
session/control mutex. Supported serial nonrecursive controlled STEP uses a
bounded resumable preflight; unsupported STEP routes and controlled SNAPSHOT
can still return `ENOTSUP`. Setting the internal flag does not interrupt an
ordinary uncontrolled evaluation. Future host signal integration must forward
a request to a normal host thread; no control operation is async-signal-safe.

Cross-reference: Risk C6, issue #709 (consolidated in
`docs/ERROR_MODEL.md`).

---

## 10. Fork-safety

wirelog is **not fork-safe**. Specifically, calling `fork()` from a
process that has already initialized any `wirelog_*` state and then
continuing in the child without `exec*()` is **undefined behavior**.

This section documents the contract for embedders that run under
fork-then-exec hosts (CGI, `subprocess.Popen`, classic `system(3)`)
versus fork-without-exec hosts (uWSGI prefork worker model, Apache
`mod_wsgi` prefork, gunicorn `sync` workers, classic `fork()`
daemon-supervisor patterns).

### 10.1 The fork hazard for the I/O adapter registry

The I/O adapter registry at `wirelog/io/io_adapter.c` is a
**process-global, mutex-protected** singleton. The mutex is published
exactly once via `call_once(&s_mutex_once, init_mutex)` (POSIX) or
the equivalent `InterlockedCompareExchange` ladder (Windows), gated
by the plain `s_mutex_init_ok` flag that `init_mutex` writes inside
`call_once`; completing `call_once` synchronizes with every later
`call_once` on the same flag (C11 7.26.2.1p2), so it is not an atomic
object.

After a `fork()`:

- The child inherits the *value* of `s_mutex_once`, `s_mutex_init_ok`,
  and the mutex bytes themselves.
- If a *different* thread in the parent held `s_mutex` at the moment
  of `fork()`, the child inherits a mutex that is **locked by a
  non-existent thread**. The very next call to
  `wirelog_io_register_adapter()`, `wirelog_io_unregister_adapter()`,
  or `wirelog_io_find_adapter()` in the child will deadlock (POSIX) or
  return an undefined error (Windows).
- Even if no thread held `s_mutex` at fork time, the registry's table
  entries (`scheme` strings copied into the fixed-size buffer, the
  adapter pointer slots) reference memory owned by the parent's
  address-space snapshot. Pointers remain valid in the child until
  the child mutates them, but any host-supplied
  `wirelog_io_adapter_t *` is only guaranteed to remain valid for the
  parent's lifetime.

The CHANGELOG line "thread-safe (process-global mutex)" describes
thread-safety **within a single process image**. It is not a
fork-after-thread contract.

### 10.2 Supported child-process patterns

A child process MUST follow one of these patterns:

1. **fork-then-exec** (recommended). The child calls `execve()` (or
   `execvp`, `posix_spawn`, etc.) before invoking any `wirelog_*`
   entrypoint. After `exec`, the child has a fresh address space and
   all wirelog state is reinitialized from scratch. This is the
   normal `subprocess`-style pattern and is fully supported.
2. **fork-without-exec, no wirelog use in child**. The child uses
   `fork()` to spawn a worker process but never calls any
   `wirelog_*` API. Only the parent retains the wirelog state. This
   is also fully supported.
3. **fork-without-exec, wirelog re-initialized in child**. The child
   treats wirelog as uninitialized after the `fork()` return point
   and re-builds its own state from scratch:
   - The child MUST NOT call any registry function before
     re-initializing.
   - The child MAY register fresh adapters via
     `wirelog_io_register_adapter()` *only if* a process-wide
     `pthread_atfork()` child handler has reset
     `s_mutex_once`, `s_mutex_init_ok`, and re-initialized
     `s_mutex` from the child side. wirelog does **not** install
     such a handler internally: the host must install it, or the
     host must accept that the registry is unusable in the child.
   - Any session, program, easy, or backend objects created in the
     parent (`wirelog_session_*`, `wirelog_easy_*`,
     `wirelog_program_*`, etc.) MUST NOT be reused in the child.
     They are not transferable across the fork boundary; the only
     safe operation is to discard them and rebuild.

The recommended posture for new embedders is pattern (1) or (2).
Pattern (3) is feasible but requires host-side `pthread_atfork`
plumbing and is not validated by the wirelog test suite.

### 10.3 Implications for uWSGI / mod_wsgi / gunicorn

These hosts are the canonical fork-without-exec deployment shape and
deserve an explicit note:

- **uWSGI** with `processes > 1`: each worker is a `fork()` child of
  the master. If the wirelog import (Python binding load, `dlopen` of
  `libwirelog.so.1`, or a Path-A C extension) happens before
  `lazy-apps` (i.e. in the master), every worker inherits the
  parent's registry mutex. The supported configuration is
  `lazy-apps = true` (uWSGI option) so each worker imports
  wirelog in its own post-fork address space.
- **mod_wsgi** prefork MPM: same hazard, same mitigation. Use a
  daemon-mode MPM (`worker` or `event`) or ensure the wirelog import
  happens lazily in the request thread, not at module load.
- **gunicorn sync workers**: same hazard. The supported
  configurations are `--preload=False` (default) or workers that
  invoke `exec`-style spawning (`--worker-class=gevent` with
  `--preload=False`).

The shared principle: **wirelog must be initialized in the same
process that will use it.** Crossing a `fork()` boundary without
`exec*()` is unsupported.

### 10.4 `WL_LOG` and the structured logger

The `wirelog/util/log.h` structured logger has its own fork-safety
note: after `fork()`, if the child changes the log sink, the child
must call `wl_log_init()` again. This is documented in §9 (signal-
safety) and `docs/ERROR_MODEL.md`. It is reproduced here for
completeness: the logger fits the same fork-without-exec hazard
pattern as the I/O adapter registry.

### 10.5 What about `pthread_atfork`?

Installing `pthread_atfork()` handlers from inside `libwirelog.so.1`
was considered and rejected for v1.0:

- It would only fix POSIX hosts. Windows has no `fork()`; uWSGI on
  Windows uses different worker semantics.
- It would interact unpredictably with host-installed `atfork`
  handlers in larger Python/Java stacks.
- The clean child-side reset of the registry mutex requires
  invalidating any in-flight `wirelog_io_*` call that was holding
  the mutex at fork time -- there is no async-safe way to abort a
  mutex holder mid-operation. The host's `atfork` prepare handler
  would still need to acquire the mutex before fork, which is the
  shape every host is already expected to provide.

The 1.0 contract is therefore the explicit set of supported patterns
in §10.2 above, with the explicit non-goal that `libwirelog.so.1`
itself does not register `pthread_atfork()` handlers.

Cross-reference: Risk C13, issue #716 (this section).

---

## 11. Appendix: ThreadSanitizer configuration

To run wirelog under TSan the host must build with
`-Dthreads=posix`:

```
meson setup build-tsan \
    --buildtype=debug \
    -Db_sanitize=thread \
    -Dthreads=posix \
    -Doptimization=1 \
    -Dwirelog_log_max_level=error
meson test -C build-tsan --timeout-multiplier 4 --suite tsan
```

CI's gating legs run the **whole** suite, not `--suite tsan`, with the
timeout multipliers described below. The PR legs leave out one suite,
`tsan-pr-exempt`, whose tests create no thread (see below); main and
Tier 1 run everything.

The three full-runtime CI setups explicitly select `-Doptimization=1` while
retaining debug symbols, assertions and complete thread-sanitizer compile/link
instrumentation. This follows the [Clang TSan usage guidance](https://clang.llvm.org/docs/ThreadSanitizer.html)
for practical instrumentation throughput; the watchdog and complete test
histories remain unchanged. Optimization can change the instrumented access
schedule, so O0 and O1 results are recorded separately. The native C11 advisory
compile/smoke setup retains its existing O0 configuration and is not runtime
race coverage.

The `-Dthreads=posix` requirement is non-negotiable for race gating.
Issue #826 showed that the Linux glibc C11 `<threads.h>` backend is
not a reliable TSan runtime signal even though glibc implements the C11
surface over NPTL.  Executing instrumented workers created through
`thrd_create` can crash the sanitizer runtime itself with
`ThreadSanitizer:DEADLYSIGNAL` / SEGV `0x18` before wirelog
synchronization is meaningfully diagnosed.  Suppressions do not apply
to that fatal sanitizer crash.

The posix backend is therefore the only canonical TSan race surface.
The `tsan-native` CI leg under `.github/workflows/ci-pr.yml`
configures and compiles with `-Dthreads=native` plus
`-Db_sanitize=thread`, then runs only a policy/documentation smoke. It
does not execute the full runtime test suite under native C11 TSan.
Runtime coverage for the native C11 backend comes from the ordinary
non-TSan matrix.  Since #1573 the leg builds exactly the `wirelog`
shared-library target -- the target that compiles and links
`wirelog/thread_c11.c` under `-Dthreads=native` -- instead of the full
default target set, so the documented compile/link coverage is preserved
while the remaining targets' backend coverage stays with the ordinary
non-TSan matrix.

### TSan coverage matrix

| Backend | Platform | TSan status | Notes |
|---------|----------|-------------|-------|
| `posix` | all | **gating** | libtsan intercepts pthread_* directly; canonical race surface |
| `native` | Linux glibc | compile-only advisory | CI configures and compiles with TSan, but does not run native C11 worker tests because issue #826 shows sanitizer-runtime SEGVs before race diagnostics |
| `native` | musl | not covered | musl C11 shim does not route through NPTL pthread symbols |
| `native` | Apple libc | not covered | Apple libc lacks `<threads.h>`; C11 backend not buildable (see meson.build:42) |
| `native` | Windows MSVC | not covered | no libtsan; Win32 threads only |

The compile-only native leg exists to keep `wirelog/thread_c11.c`
buildable under sanitizer flags. It is not evidence that libtsan has
observed C11-thread happens-before edges. On all platforms the posix
backend remains the only reliable TSan option.

### PR TSan exemption for thread-free tests (#2473, #2478, #2482)

A data race needs two threads. The PR TSan legs therefore run
`meson test --no-suite tsan-pr-exempt`. The suite holds 1,619 registrations
across the verified thread-free evaluation families:

- 497 single-worker sweeps of `test_evaluation_recursive_string` (#2473,
  #2482): the 292 exhaustive cut matrices (`metadata_cuts`, `bottom_cuts`,
  `bottom_alloc`, `public_cuts`, `mainowner`, `publication_retire`,
  `publication_finish`), 60 `endstage` shards `1..15`, the six `heads == 2`
  focused sweeps (`focused_2_*`, `endstage_focused_2_*`, `public_focused_2_*_0`),
  and 139 remaining single-worker sweeps (`public_focused` shards `1..15`,
  `retirement`, `owner`, `stops`, `ended`, `unbound`, `cleared`, `receipt`,
  `partition`, `owner_audit`, `observer_*`, `readers_end`, `claims_end`,
  `prepublication_audit`, `cutoff_*`, `publication_audit`, `delivery_*`);
- 64 cold-input sweeps of `test_evaluation_cold_sources` (#2478, #2479, #2301);
- 49 scalar carrier sweeps across `test_evaluation_recursive_scalar_carriers`
  (37) and `test_evaluation_recursive_scalar_flat` (12) (#2482), with unified
  `fusion_group*`, `fusion_mixed_batch*`, and `fusion_group_batch*` splits
  registered identically in every build;
- 255 single-worker sweeps of `test_evaluation_seed_hosts` (#2482) and 8
  `evaluation_seed_physical` sweeps (`histories`, `component_*`, `resource`,
  `paid_tails`, `malformed`, `init`);
- 295 single-worker sweeps of `test_evaluation_join_cache` (#2482), including
  142 `eval-control` registrations that retain suite `eval-control`, plus 30
  `evaluation_join_runtime_cache` sweeps and 7 `evaluation_join_acceptance`
  sweeps;
- 62 single-worker sweeps of `test_evaluation_join_inline` (#2482, #2367);
- 107 single-worker sweeps of `test_evaluation_materialized_body` (#2482);
- 73 `recursive_extrema_*` and 6 `generated_reduce_domains` sweeps (#2473);
- 161 single-worker sweeps across `test_evaluation_serial` (61),
  `test_evaluation_join_hosts` (28), `test_evaluation_empty_edb_sources` (24),
  `test_evaluation_lftj_hosts` (12), `test_evaluation_expression_extensions` /
  `hosts` / `reduce` (11), `test_session_frontier_parent` (8),
  `test_evaluation_differential` (7), `test_evaluation_recursive_filter_seed`
  (4), `evaluation_serial_join_batch_env_session` (1), `session_snapshot_frontier`
  (1), and `evaluation_empty_expression_sources` (1).

None of them creates a thread. Fast representatives from every family remain
outside `tsan-pr-exempt` and keep running under PR TSan:

- `test_evaluation_recursive_string`: `host_pairs` and `refusals` (which use
  two workers), the 11 other fast feature/failure tests, the `heads == 1`
  `focused_1_*`, `endstage_focused_1_*`, and `public_focused_1_*_0` sweeps,
  `retirement` modes 0 and 1 at `(1, 1)`, `owner` shard 0 at `(1, 1)`, and
  the `(1, 1)` case of each four-element sweep;
- `test_evaluation_cold_sources`: `snapshot` and `edb_head`;
- scalar carriers: `evaluation_recursive_scalar_union`,
  `evaluation_recursive_scalar_carriers`, and `evaluation_recursive_scalar_flat`;
- `test_evaluation_seed_hosts` and `test_evaluation_seed_physical`:
  `evaluation_seed_hosts_positives`, `evaluation_seed_hosts_inactive_destructor`,
  and `evaluation_seed_physical_matrix`;
- `test_evaluation_join_cache`, `runtime_cache`, and `acceptance`:
  `evaluation_join_cache_scalar_observed`, `evaluation_join_parent_index_begin`,
  `evaluation_join_runtime_cache_seed_0`, and `evaluation_join_acceptance_chains`;
- `test_evaluation_join_inline`: `evaluation_join_inline_observed` and
  `evaluation_join_inline_streamed_observed_kind0_strict0`;
- `test_evaluation_materialized_body`: `evaluation_materialized_body_plain`
  and `evaluation_materialized_body_inline_left_observed_batch`;
- `recursive_extrema_*` and `generated_reduce_domains`:
  `recursive_extrema_group_cancel` (shard 0, which also covers
  `check_writer_thread`), `recursive_extrema_types` (`int64`), and
  `generated_reduce_domains` (`int64`);
- remaining evaluation families: `evaluation_frontier_original_stops`,
  `evaluation_recursive_join_finance_one_alloc`,
  `evaluation_differential_selectors-auto`, `evaluation_join_hosts_funding`,
  `evaluation_join_hosts_recovery`, `evaluation_lftj_hosts_domains`,
  `evaluation_empty_edb_sources`, `session_frontier_parent_plain`,
  `evaluation_expression_extensions` (`core`), and
  `evaluation_recursive_int64_unary_arms`.

The proof matches each skipped registration to a probed plain one, so every
build registers the exempt sweeps with the same arguments. A sweep that a
sanitizer leg needs split runs in those parts in every build; the parts
together run the exact cases of the whole.

On every PR that runs the TSan lanes, two jobs prove the exemption using
proof format `wirelog-tsan-exemption-proof/2`. The
`Build / ubuntu-26.04 / gcc` job starts after lint, alongside the TSan lanes
(#2475):

- It runs the suite once, under `scripts/ci/check-tsan-exemptions.py wrap`.
  The wrapper traces `clone`, `clone3`, `fork` and `vfork` in the test and
  every child process, and records SHA-256 hashes of the test process's
  environment values (`env_sha256`) inside local `$RUNNER_TEMP` (never
  uploaded as a workflow artifact).
- It runs the threaded control `tdd_channel` through the same wrapper.
- Its `Prove TSan exemptions` step fails if an exempt test, or a child of
  it, called `clone` or `clone3` with `CLONE_THREAD`; if an exempt test was
  not probed exactly once, had a declared environment mismatch, or did not
  exit 0; if two probed registrations share the same `(cmd, env)` signature;
  if the control did not exit 0 or created no thread; or if any exempt test
  or the control carries a suite listed in `--allow-missing-suite`. Shared
  command lines are matched by their distinguishing non-`LD_LIBRARY_PATH`
  environment hashes so absent keys stay distinct from empty strings and
  ambient environment leakage fails closed. Otherwise it uploads the
  `wirelog-tsan-exemption-proof/2` proof (recording the excluded
  registrations, the `--allow-missing-suite examples` allowlist, and the
  remaining plain-build test catalog) as the `tsan-exempt-proof` artifact.

The `TSan / ubuntu-26.04 / exemption proof` job runs once that job and both
TSan collectors have finished. It fails unless all three succeeded, unless
the proof uses `wirelog-tsan-exemption-proof/2`, unless each compiler's lane
in the same commit and run recorded exactly the proof's registrations as
excluded (`check-test-shards.py plan --no-suite`), and unless each TSan
lane's `registered.txt` has unique canonical test names matching
`manifest.json` and is a superset of the proof's plain-build catalog (so
TSan-only configuration branches cannot silently drop tests).

Executable, arguments, environment and working directory are compared after
the build and source roots are normalised. A test that starts creating a
thread fails `build-primary`, and the remedy is to remove it from the suite in
`tests/meson.build`.

The proof is bounded to `build-primary`: `-Dthreads=native`, its runner's
CPU count and its environment. On a PR the exempt tests lose the reports TSan
can make without a second thread. These include:

- lock-order inversions (`detect_deadlocks`);
- mutex misuse, such as unlocking an unheld mutex or destroying a held one;
- signal-unsafe calls in handlers;
- a signal handler that clobbers `errno`.

The main and Tier 1 TSan legs still run them. Main's leg runs after each
push to main, needs the ASan/UBSan jobs and has `continue-on-error`, so a
finding of that kind in an exempt test surfaces only after merge and does
not fail that workflow.

In a local clang TSan run with 16 concurrent tests, the 292 registrations
took 20,598 seconds summed and 1,332 seconds of wall time. In the plain
build they took 2,713 seconds summed under the probe and 2,729 seconds
without it, so the probe adds no measurable cost.

The cold sweeps other than the two representatives took 41,039 of GCC's and
46,442 of Clang's summed TSan test seconds in run 47813559784, 51.3% and
50.9% of each lane; that run registered them as 50 GCC and 53 Clang tests,
the same cases as the 53 registered then. In the plain build, run back to
back on one machine, the 55 cold-source registrations took 2,545 seconds
summed against 2,648 for main's 44 unsplit ones, so the split costs nothing
measurable. In another, busier period they took 3,000 seconds under the
probe and 3,020 without it.

### Main TSan sharding (#2479)

The advisory Main TSan phase starts after the ASan/UBSan jobs. GCC uses
fifteen shards and Clang uses thirteen, each over the complete Meson inventory.
Each compiler builds once, publishes the ordered unsliced inventory, and
shares the same build tree with its shards. A workspace or runner environment mismatch
triggers a logged rebuild. The rebuilt tree must use the same compiler
family and effective configuration and expose the same ordered inventory.

The collector uses the latest job attempt for each shard and build from the
Actions jobs ledger. Earlier successful shards may contribute when they
were not rerun and their build configuration and inventory match. A newer
failed or cancelled job supersedes an older success even without an upload.
A partial rerun can reuse artifacts from the same run for 30 days. If a
needed artifact expires, start a new run. Inspect the actual test and
coverage outcomes in the compiler summary when a monitored job fails.

Each shard runs at most four Meson test processes to limit contention on
shared runners. The hard job limit is 300 minutes. Setup must complete within 40 minutes
of the early shard timestamp, and the test step has a 240-minute limit to
leave time for verification and upload. Compare the longest actual job
against the operational target of 240 minutes. If it exceeds the target,
use the collector's queue, execution and test times to identify the slow
phase. Rebalance the compiler's shards if tests dominate. Track aggregate
runner-minutes, artifact transfer and rebuilds as well as the longest shard
to avoid hiding increased runner usage.

In the four-worker canary, GCC shard 2 finished in about 128 minutes.
Its combined third-input cold-source sweep reached the 40-minute
per-test watchdog. The registrations now run each sealed/loaded route and
left/right input order separately. Each part keeps its complete recovery
histories and the same budget. Plain, sanitizer, and TSan builds register
the same four parts so the PR exemption proof still matches.
[GCC shard 2 log](https://github.com/semantic-reasoning/wirelog/actions/runs/48026009646/job/147342200602)

The successful unsliced baseline used 305 GCC and 295 Clang job minutes
on December 6, 2026. Replaying the recorded test times over the ordered
full inventories projects a slowest GCC shard of about 71 minutes and a
slowest Clang shard of about 111 minutes, before setup and artifact transfer.
Those estimates are for initial sizing. Two hosted Main-equivalent runs
are needed to measure the new topology.
[Unsliced baseline](https://github.com/semantic-reasoning/wirelog/actions/runs/47598466837)

On December 10, 2026, Clang shard 2 of 3 reached the 240-minute test
deadline with 43 tests unrecorded. A replay of that run's recorded
durations and the preceding run's timings for those 43 tests estimated
240 minutes for the longest of three slices and 165 minutes for the
longest of four with four test workers and Meson's serial-test barriers.
The replay excludes queue and setup time. The layout still needs hosted measurement.
[Clang shard deadline](https://github.com/semantic-reasoning/wirelog/actions/runs/48474166925/job/149048185269)

Four subsequent hosted Main runs (`49189679370`, `49195736594`, `49455187083`,
and `49497268782`) recorded zero assertion or TSan diagnostics in every shard
that finished, yet failed both compiler collectors because shards still hit
the 240-minute test deadline or individual 4x test watchdogs. Clang's
four-shard layout timed out at 240 minutes in `49455187083` (shards 1 and 3)
and `49497268782` (shards 1 and 2, 97 tests unexecuted) and ran up to 236
minutes in `49195736594` and `49189679370`; GCC's six-shard layout reached
240 minutes in `49189679370` (shard 6) and 212 minutes in `49497268782` (shard
5), with 1–14 per-test watchdogs per shard. Main TSan is therefore rebalanced
to eight GCC shards and six Clang shards and aligned with PR's
`--timeout-multiplier 8` allowance on the same hosted `ubuntu-26.04` runners.
[Main run 49497268782](https://github.com/semantic-reasoning/wirelog/actions/runs/49497268782)

In CI Main run `52504563570` (`12eeeac5`, #2566), after per-test sanitizer
budgets were raised, all 14 TSan shards recorded zero test failures, zero
Meson timeouts, and zero ThreadSanitizer warnings, yet GCC shard 5 of 8
(`350/368` tests) and Clang shards 3 of 6 (`406/492`) and 4 of 6 (`481/492`)
still hit the 240-minute test-step limit (with Clang shard 1 of 6 finishing at
237.6 minutes). A replay of Meson's scheduling (`--num-processes 4`,
non-parallel tests running alone, unexecuted tail tests filled from neighbours)
reproduces all 11 completed shards within 0.3 minutes and gives whole-suite
times of `W = 1,318.1` minutes for GCC and `1,134.7` minutes for Clang.
Substituting Main's 240-minute test-step budget into the sizing formula from
`docs/CI_TELEMETRY.md` (`1.3 x W / N <= 0.5 x 240`) sets Main TSan to 15 GCC
shards (`114.2` min formula, `135.5` min slowest replayed shard, `56.5%` of
240 min; `138.3` min worst phase shift; `189.7` min at 1.4x runner slowdown)
and 13 Clang shards (`113.5` min formula, `123.9` min slowest replayed shard,
`51.6%` of 240 min; `130.5` min worst phase shift; `130.6` min with filled tail
durations doubled; `173.4` min from unrounded replay at 1.4x runner slowdown).
Raising total Main TSan shard jobs from 14 to 28 increases peak runner demand
and concurrent downloads of the shared build trees; track aggregate
runner-minutes, queueing, artifact transfers, and collector runtime on the
hosted Main run after landing.
[Main run 52504563570](https://github.com/semantic-reasoning/wirelog/actions/runs/52504563570)

### TSan test timeout policy (#1728)

Meson applies the following factors to the declared timeout of each test
when it runs the suite under POSIX ThreadSanitizer.

| Workflow and compiler | Meson option |
| --- | --- |
| PR GCC | `--timeout-multiplier 8` |
| PR Clang | `--timeout-multiplier 8` |
| Main | `--timeout-multiplier 8` |
| Tier 1 Linux | `--timeout-multiplier 16` |
| Tier 1 macOS | `--timeout-multiplier 16` |

The PR GCC factor accounts for measured variation between Linux runners.
In run 47396933919, one GCC shard hit 12 individual watchdogs and the
300-minute step limit after 1,166 of 1,302 tests. On 202 passing tests
that also ran on the previous revision and took at least five seconds
there, its median elapsed time was 1.76 times the previous value. The
other GCC shard completed all 1,302 tests and its median ratio across 203
comparable tests was 1.01. After #2482 exempted the remaining verified
thread-free evaluation sweeps, GCC was reduced from six shards to three;
three GCC shards each keep a 330-minute test step and a 360-minute job
budget. Three Clang shards each have 300 minutes for testing and 330 minutes
for the job. Each compiler's required check verifies all results from its
own shards. [Recorded failures and timings](https://github.com/semantic-reasoning/wirelog/actions/runs/47396933919/job/145265528056)

PR run 48504150383 hit nine Clang TSan test watchdogs across two shards.
Among passing tests that took at least five seconds on the previous PR
revision and passed on both revisions, the median elapsed times were 2.05
times the previous value for 51 tests in shard 1 and 1.97 times for 150 in
shard 2. The Clang PR factor now matches GCC's allowance and retains the
existing shard and job deadlines.
[Clang shard 1](https://github.com/semantic-reasoning/wirelog/actions/runs/48504150383/job/149011957048)
[Clang shard 2](https://github.com/semantic-reasoning/wirelog/actions/runs/48504150383/job/149011957011)

Each PR TSan shard runs up to four Meson test processes. The first GCC shard in
run 47486189487 scheduled 44 tests concurrently on a shared runner. Both
scalar fusion timeouts spent their full 960 seconds at that concurrency.
Nine of 880 tests reached their individual watchdogs. The build's Ninja
limit applies only during compilation. [GNU TSan shard results](https://github.com/semantic-reasoning/wirelog/actions/runs/47486189487/job/145584665201)
The Clang shard on i406-d2 likewise reached eight watchdogs with 16 tests
running concurrently. Its 1,324 registrations finished with 1,304 passes,
12 skips and zero assertion failures. On the same host, all eight passed at
four workers with their original deadlines. Using their measured times and
the remaining observed timings, a two-slice projection put one slice at
289.5 minutes of its 300-minute budget. Three slices keep the same tests
and allow for variation between runners. [Initial Clang shard](https://github.com/semantic-reasoning/wirelog/actions/runs/47532365875/job/145712837271) · [Four-worker replay](https://github.com/semantic-reasoning/wirelog/actions/runs/47543488412/job/145746794566)

Replaying those nine cases with four processes on the same machine still
exhausted six individual deadlines. The cold-input and scalar fusion
registrations divide those sweeps at complete recovery histories uniformly
across all builds, and #2482 moved the verified single-worker sweeps into
`tsan-pr-exempt` so three GCC slices cover the remaining threaded suite
within budget.
Clang runs the sealed COUNT child histories
separately from the complete publication and retry sweeps.
[GNU replay](https://github.com/semantic-reasoning/wirelog/actions/runs/47506889118/job/145633105969) · [Clang COUNT timeout](https://github.com/semantic-reasoning/wirelog/actions/runs/47486189487/job/145584665166)

The ABI test `tsan_timeout_policy` checks the table against the PR, main
and Tier 1 workflows, including the compiler, full-suite command, the PR
legs' single `--no-suite tsan-pr-exempt`, slice and runtime options in each
PR job, and the slice and multiplier of each Tier 1 job.
`tier1_sanitizers_contract` pins the Tier 1 lanes, shard counts and budgets.

The `tsan-native` compile-smoke leg in `ci-pr.yml` is **excluded by design**
and the same gate fails if a multiplier is ever added to it.

**Why a multiplier rather than per-test budgets.** Under TSan the problem is
distributional, not confined to one test. Measured on `ubuntu-latest`:

| test | gcc, passing run | gcc, failing run | declared budget |
| --- | --- | --- | --- |
| `session` | 111.08 s | timed out at 180.02 s | 180 s |
| `tdd_recursive` | 26.10 s | timed out at 30.01 s | 30 s |
| `cspa_correctness` | 111.83 s | 200.12 s | 300 s |

Raising one test's budget only moves the failure to the next test: a
per-test bump for `session` landed immediately before this policy and the
next run still timed out at the new 180 s ceiling.

The two `evaluation_join_hosts_domains-wide-*` cases previously exhausted a
240-second GCC TSan watchdog. Their complete 257-column histories now have a
declared 210-second TSan timeout. The declared budget for
`evaluation_join_host_lifecycle_strict` became 120 seconds after measured GCC
runs of 224–227 seconds under instrumentation, and 240 seconds after it took
884.5 of 960 seconds on the CI Main gcc TSan leg (#2566).

**Basis for the default factor of 4.** The dominant factor is run-to-run variance on identical hardware
and compiler, not compiler choice. `cspa_correctness` took 111.83 s and
200.12 s in two gcc runs on the same runner image, a spread of 1.79x, while
the gcc-versus-clang spread across uncensored tests in the same run is only
1.0x-1.9x. A multiplier of 2 cannot be shown to be enough, because
`tdd_recursive`'s worst time is not known: the failing run killed it at
30.01 s. Against the one completed measurement, 26.10 s, a 60 s ceiling is
2.30x -- above the 1.79x spread, but resting on the observation that did not
fail. 3 is therefore the floor: it puts that ceiling at 3.45x and stays
clear of the spread even if the censored run was half as fast again. 4 sits
above the floor. It was Tier 1's factor until the release lanes were
measured (below).

**Basis for the Tier 1 factor of 16.** Tier 1 gates a release and is
blocking, and a timed-out shard costs a re-run of hours, so its factor
sits above PR's and main's 8:

- In main run 50041251216 on hosted x64, the largest ratio of a passing
  test's duration to its declared timeout was 7.76x:
  `evaluation_cold_evaluating_both_sources` took 2,326.65 s of its 300 s
  in a Clang shard. The same test timed out at 8x in a GCC shard of that
  run, so its GCC ratio was above 8. Linux was first set at 12, which
  put the Clang measurement at 65% of the scaled timeout.
- Some tests are slower on macOS. In v0.73.0's macOS TSan job (job
  151349811975), passing tests that took over 30 s on main's hosted GCC run
  took a median 1.04x and a 95th percentile 1.73x (nearest rank) as long.
  Among those that took over 600 s on main, the four with the highest ratios
  took 1.67x to 1.94x. 7.76x times 1.94 is 15.1, under macOS's 16.
- In the release rehearsal (run 50260290377, `docs/CI_TELEMETRY.md`,
  "Tier 1 release sanitizers") the highest ratio of a passing test's
  duration to its declared timeout was 11.99x, on Linux at 12:
  `evaluation_cold_evaluating_both_sources` took 3,596.36 s of its 300 s
  on the self-hosted runner `semantic-reasoning-i401-6`, 3.6 s short of a
  TIMEOUT. The other lanes' highest were 7.18x (x64 gcc on hosted
  runners), 7.05x (x64 clang), 5.85x (arm64 gcc) and 8.78x (macOS, at
  16). Linux therefore runs at 16 as well, which puts 11.99x at 75% of
  the scaled timeout.

The longest declared timeout among tests that execute under TSan is 1,800
seconds for the stress soak tests. The 36,000-second `doop_w2_gate` skips
under TSan. At the PR and main factor of 8 a hung soak can consume up to
240 minutes. At Tier 1's factor its scaled timeout, 480 minutes, is longer
than the shard's 295-minute test step, so a hung soak there ends as that
step's timeout rather than as a test TIMEOUT. A shard that reaches its
test-step deadline first fails its check. Race diagnostics still stop the
test immediately through `halt_on_error=1`.

**What this does not do.** It does not mask sanitizer findings:
`TSAN_OPTIONS=halt_on_error=1` aborts on a race immediately, independently
of any timeout. It does not disable timeouts; a genuine hang is still killed
and still fails the job, only later. The failing run that motivated this
policy reported two timeouts and zero `WARNING: ThreadSanitizer` findings,
so no latent race is being hidden behind the multiplier.

`scripts/ci/check-shell-gate-walltime.py` is unaffected. It runs only against
the unscaled `builddir` and `build-default` directories, and its denominator
is the declared timeout read from `meson-info/intro-tests.json`, which is
written at configure time and is not changed by `meson test -t`.

Cross-references: Risk C5, issue #708 (-Dthreads=native + TSan
advisory leg); issue #826 (native TSan SEGV triage);
`.github/workflows/ci-pr.yml` `tsan-native` job.

---

## 11. Compound-arena read leases and mutation windows (#1423)

`wl_compound_arena_t` has one coordinator mutation gate. A worker must hold a
`wl_compound_arena_borrow_t` while using a lookup result; copying or releasing
the lease twice is rejected. The coordinator cannot allocate, retain, freeze,
unfreeze, advance the epoch, or destroy the arena while any read lease is
active. Coordinator mutation must be completed before worker leases are
opened, and workers must release their leases before coordinator teardown. Detached
handle consumers may retain separate GC holds across session teardown.

This gate protects pointer lifetime across both append-only metadata changes
and replacement-buffer growth. `frozen` remains a semantic read-only guard,
not a synchronization primitive. The unmanaged compound-arena constructor
and standalone fuzz target do not link the memory governor.

### Deferred compound arena destruction (#1372)

The high bit of `lifetime_state` marks retirement; its remaining bits count
one owner plus each hold, read borrow, and admitted mutation. Admission rejects
count overflow. Owner retirement atomically sets the bit and removes the owner;
ordinary new operations then fail. Operations admitted before that transition
may complete. No caller may race initial raw-pointer admission against loss of
its external lifetime authority. Owner teardown itself is serialized.

A stable GC hold authorizes `wl_arena_compound_arena_gc_hold_borrow` even after
retirement. Acquiring this borrow must not race release of the same hold; once
acquired, the borrow owns a separate reference and may outlive the hold. Holds
preserve handle identity, while borrows additionally prevent relocation.

Release clears the stable token and its access/GC gate contribution before an
acq_rel lifetime decrement. Retirement and decrements share one CAS state, so
exactly the transition to retired-with-zero-references destroys the arena.
The last releaser observes all preceding releases and never touches the arena
after dropping its reference. The existing MSVC CAS shim supplies interlocked
ordering; portable builds use the orders in the inventory above. There is no
wait for external readers and no allocation during retirement. Managed session
arenas retain their governor independently, until physical cleanup and refunds
finish. This does not keep a program or nested intern references alive.

## 12. References

- `wirelog/thread.h:1-130` — backend precedence and type definitions.
- `wirelog/meson.build:40-72` — `cc.links()` C11-threads detection.
- `meson_options.txt:14-19` — `threads` build option (`native` |
  `posix`).
- `wirelog/columnar/kfusion.c:10` — `WL_KFUSION_MIN_PARALLEL_K` plus
  the rationale comment block citing the DDISASM K = 3 measurement.
- `wirelog/columnar/kfusion.c:609-623` — K-fusion parallel-dispatch
  gate.
- `wirelog/columnar/kfusion.c:561-570` — compound-arena gate (K-fusion
  side).
- `wirelog/columnar/eval_serial.c:788-791` — compound-arena gate (eval-
  stratum side).
- `wirelog/columnar/mem_ledger.{h,c}` — accounting atomics + MSVC
  shim.
- `wirelog/util/lockfree_queue.{h,c}` — SPSC ring buffer + MSVC
  shim.
- `wirelog/arena/compound_arena.h:135-299` — compound-arena type,
  epoch boundary, freeze API.
- `wirelog/columnar/rotation_standard.c:28-32`,
  `rotation_pinned.c:50-56` — rotation strategy epoch-boundary
  callbacks.
- `wirelog/util/log.h` — internal WL_LOG safety summary.
- `docs/ERROR_MODEL.md` — canonical WL_LOG signal/fork safety policy.
- Issue #681 — v0.41 ABI Infrastructure epic.
- Issue #734 — this document.
- Issue #708 — TSan + `-Dthreads=posix` cross-link.
- Issue #716 — io_adapter fork-safety (§10).
- Issue #709 — error-model and WL_LOG safety documentation.
- Issue #731 — CRDT median-time perf gate (empirical anchor for
  K = 4 parallel threshold).
- Commit `61e081b` — `fix(#579)`: skip compound-arena GC dispatch
  in worker context (the live gate invariant).
- Test pin: `tests/test_worker_arena_borrow.c`.

## 13. Primary arrangement lease contract (#1384)

The primary arrangement cache is not independently thread-safe. Within an
operator's session, a keyed join acquires a `col_arrangement_pin_t` before
using the arrangement and releases it after the probe completes. Eviction and
relation invalidation inspect the lease count: eviction skips pinned entries,
and invalidation is deferred until the final release. This keeps the
arrangement buffers and their embedded cache-entry identity stable for the
borrower's lifetime. The flat registry refuses `realloc()` while any lease is
active; callers that cannot obtain a new cache slot receive an unavailable
status. Fallback or error propagation depends on the operator path; a protected
primary-probe failure is not universally an ephemeral-fallback request.

The lease is internal and must not be copied or released twice. The source
reader is acquired with the arrangement pin in the operation-local bundle and
is released before the public operation boundary returns. Compound/side
relations coalesce by ultimate storage owner; dependency failure rolls back
every earlier pin and reader. Mutation takes the same source gate and returns
`EBUSY` while a reader is active, so callers retry after release. Worker
aliases and checked teardown follow the same rule: no queued task or borrowed
source may outlive the operation/session boundary.

This is not a general concurrent-reader API. Cache pin counters are confined
to the owning session's serialized work; source-reader gates provide the
separate exclusion against source mutation. Filtered, materialization,
differential and sorted caches now have distinct ownership mechanisms; see
[MEMORY.md's integrated ownership matrix](MEMORY.md#integrated-ownership-and-reader-boundaries).
The production filtered JOIN lookup uses the immediate-release cache wrapper,
so its source-reader bundle must not be mistaken for a retained cache-entry
pin. Materialization hits are copied under a pin before reaching the stack.

Checked internal cleanup can refuse with `EBUSY`, but synchronous public
`wirelog_session_destroy` does not expose a retryable teardown result. It
delegates to internal `wl_session_destroy`, which closes operation admission
and waits for admitted operations before backend teardown; the public facade
then releases its wrapper. Reader lifetimes must end within those boundaries.
Internal controlled attempts that yield between calls hold a persistent
exclusive admission lease. A pending controlled STEP continuation also blocks
checked and unchecked destruction until it completes. While parked, ordinary
mutation, STEP, snapshot, and callback replacement are refused, and only the
lease owner may enter the session for the next action. The lease remains held
through discard and retirement and releases only at ACK. Its caller must
externally serialize
every session call entry against destruction; the admission mutex does not
pin a raw session handle before the call begins. Such callers use the checked
internal `wl_session_try_destroy` API: it returns `EBUSY` without consuming
the session slot while a lease or controlled STEP continuation remains.
For a backend with `session_destroy_prepare`, a quiescent checked close claims
PREPARING under the admission mutex. Its returning backend preparation and
actual BANK retirement precede slot removal. A Source refusal returns `EAGAIN`
with the same slot and a PARKED close request: forward calls remain closed,
and a later checked close resumes the actual remaining work. PARKED retains
no automatic preparer pointer or foreign thread cookie. A protected creator
can resume checked destruction without giving a foreign caller Native access.

After preparation, Original ownership transfers atomically under its own
mutex from admission to the actual lexical commit owner. A concurrent BEGIN
either wins before this seal, leaving the prepared Session/slot intact, or
fails the old-owner check afterward. The transferred attachment pins Original
through backend storage release; the new owner detaches exactly once before
admission is freed. Successful prepared commit clears the slot and performs
no further BANK operation. The prepared marker follows real cleanup; it does
not authorize skipping a live frame, reader, observer or resource obligation.
Legacy close claims its wait ownership in the same critical section as its
parked-state check, so an old unclaimed waiter cannot steal a failed checked
request. Calling it with a live or PARKED request remains fatal.

A NULL preparation callback retains its established void compatibility path,
including the old CLOSE Scope/BANK and admission-owned Original BEGIN/FINISH
through the backend callback. Only captured owners are used after that
callback frees Session: previous TLS is restored, BANK is retired and strict
late Original transfer/detach completes before admission free. A late refusal
is fatal; it cannot return a dangling Session as a PARKED request. This path
has no new graceful financial-refusal guarantee. Neither API makes arbitrary
writes through borrowed relation or plan pointers safe; those retain their
existing immutability contract.
Refused evaluator-stack ownership and K-Fusion cleanup remain open in #1647,
#1648 and #1765. K-Fusion is the one evaluator that still drains an unframed
stack; the framed callers retain their entries in cleanup frames. On the serial
K-Fusion path a refused drain hands the remaining entries to the parent
session's retained registry, which retries them once readers release. On the
parallel path they go to a shallow per-branch session copy that is freed
without merging the list back, so they are orphaned along with the relations
they own; that is #1765. A refused delta removal now propagates out of
`col_eval_stratum`'s terminal cleanup, so that site can no longer report
success while a reader-held delta stays registered. What remains under #1661
is the per-sub-pass removal, which stays a discard deliberately because the
terminal one already closes the contract and propagating earlier would
suppress head mutation no rollback can undo; one TDD delta-exchange removal
that no test reaches (`tdd_exchange_deltas`' stale-$d$ sweep, whose reachable
arm is the scatter/gather one), whose audit rests on reading alone; and the
worker-registry gap:
`col_worker_session_create` writes partitions straight into the registry
without the pool and arena promotion `session_add_rel` performs, so
bounded-allocator reclamation is not yet proven for them.
These contracts must not be read as support for arbitrary pool/arena borrowers
surviving an operation or allocator reset.

## 14. Sorted-arrangement lease contract

LFTJ must acquire `col_sorted_arrangement_probe_t` before reading a cached
sorted buffer. The probe binds the buffer and its registry entry to the exact
source snapshot, holds a source reader for the duration of the join, and is
released on every normal and error path. A live probe prevents source writes,
sorted-buffer rebuild/free, and registry relocation. Stale entries are marked
for deferred rebuild and become available again only after the final probe is
released; teardown requires zero active sorted probes.


## Internal evaluation-control synchronization (#1819)

`wirelog/evaluation_control.c` uses the existing portable `wl_atomic_u64`
representation privately. Its mutex protects ownership, attempt lifecycle,
shared admission and completed reports. Host lifecycle calls are externally
serialized with session operations; worker charge calls serialize internally.
Finish and owner teardown require all workers drained. Cancellation request
alone takes neither the control mutex nor session admission lock. The requester
must hold an independent live reference; last-release cannot race an unretained
pointer. Reset is quiescent relative to evaluation; a request racing reset is
ordered by the atomic exchange, and hosts must coordinate reset if that request
must not be cleared.

The twenty-two sites below extend the existing exact inventory. RMW reads use
the existing MSVC Interlocked shim instead of assuming volatile loads publish
state. A neutral read discards its value, so it publishes and decides nothing;
outside observation-meter builds it is a relaxed load, which the MSVC shim maps
to a volatile read, and meter builds keep the sampling RMW. The observation-only
extrema helpers listed in `docs/implementation/2300/RECURSIVE_AGGREGATES.md`
perform their neutral reads only in meter builds. Cancellation carries no
payload, so relaxed ordering suffices. References use release decrement plus
acquire RMW at last release before destruction. The reference count is capped at
`UINT32_MAX` so the shim's signed arithmetic cannot overflow. Ownership/charge
state publication is through the mutex, not the flag.

The active attempt ID is separately release-published after successful begin
and cleared at finish. Its acquire observation uses a C11 load or a neutral
MSVC Interlocked RMW; the latter logically const read preserves all unsigned
64-bit IDs. Zero alone means inactive. This observation neither pins the
attempt nor changes the host serialization and worker-drain requirements.
The process-wide control identity generator uses relaxed atomics because it
only allocates never-reused identities. The test-only seed is used in its
isolated test process.

| Anchor (`file:function[#N]`) | Field | Op | Order | Justification |
|---|---|---|---|---|
| `evaluation_control.c:wl_evaluation_control_create` | references | `atomic_init` | initialization | Initialize before publication |
| `evaluation_control.c:wl_evaluation_control_create#2` | cancelled | `atomic_init` | initialization | Initialize before publication |
| `evaluation_control.c:wl_evaluation_control_create#3` | active_attempt_id | `atomic_init` | initialization | Initialize inactive identity before publication |
| `evaluation_control.c:wl_evaluation_control_retain` | references | `atomic_fetch_add_explicit` | relaxed | Atomic read through RMW shim; caller already holds a live reference |
| `evaluation_control.c:wl_evaluation_control_retain#2` | references | `atomic_compare_exchange_weak_explicit` | relaxed/relaxed | Increment without wrapping or reviving freed storage |
| `evaluation_control.c:wl_evaluation_control_release` | references | `atomic_fetch_sub_explicit` | release | Publish prior accesses before releasing the reference |
| `evaluation_control.c:wl_evaluation_control_release_nonfinal` | references | `atomic_fetch_sub_explicit` | release | Drop one owned ref while an independent live attachment/reference pins allocation; MSVC uses the exact aligned64 Interlocked decrement with stronger full ordering |
| `evaluation_control.c:wl_evaluation_control_release#2` | references | `atomic_fetch_add_explicit` | acquire | Last release acquires preceding release sequence before destruction |
| `evaluation_control.c:wl_evaluation_control_source_bank_destroy` | references | `atomic_fetch_sub_explicit` | release | After BANK quiescence and closing, drop the lane attachment and allocation references together |
| `evaluation_control.c:wl_evaluation_control_source_bank_destroy#2` | references | `atomic_fetch_add_explicit` | acquire | Only the last pair acquires the release sequence before destroying the private controller |
| `evaluation_control.c:wl_evaluation_control_reset` | cancelled | `atomic_exchange_explicit` | relaxed | Quiescent reset serialized with requests by atomic modification order |
| `evaluation_control.c:wl_evaluation_control_request_cancel` | cancelled | `atomic_exchange_explicit` | relaxed | Sticky request, no payload or session lock dependency |
| `evaluation_control.c:WL_EVALUATION_CONTROL_SAMPLE_CANCEL` | `control->cancelled` | `atomic_fetch_add_explicit` | relaxed | Observe sticky cancellation in the locked charge, exact Original zero and fixed BANK observation paths |
| `evaluation_control.c:WL_EVALUATION_CONTROL_NEUTRAL_READ` | `control->cancelled` | `atomic_load_explicit` | relaxed | Discarded neutral read outside observation-meter builds; decides no stop and orders nothing (#2477) |
| `evaluation_control.c:wl_evaluation_control_next_identity` | next_evaluation_control_identity | `atomic_load_explicit` | relaxed | Read the next process-unique control identity before checked allocation |
| `evaluation_control.c:wl_evaluation_control_next_identity#2` | next_evaluation_control_identity | `atomic_compare_exchange_weak_explicit` | relaxed/relaxed | Allocate one identity without reuse or wrap; retry with the observed next value |
| `evaluation_control.c:wl_evaluation_control_test_seed_next_identity` | next_evaluation_control_identity | `atomic_store_explicit` | relaxed | Isolated test-only exhaustion setup after concurrent identity tests complete |
| `evaluation_control.c:wl_evaluation_control_test_references` | references | `atomic_fetch_add_explicit` | relaxed | Test-only neutral RMW read of the count, as in retain; the caller holds a live reference |
| `evaluation_control.c:wl_evaluation_control_test_seed_references` | references | `atomic_exchange_explicit` | relaxed | Test-only count seed and restore; the caller holds a live reference and no other thread retains or releases the control in between |
| `evaluation_control.c:WL_EVALUATION_CONTROL_PUBLISH_ACTIVE` | `control->active_attempt_id` | `atomic_exchange_explicit` | release | Publish the active generation after initialization under the controller mutex for begin and financier rebegin |
| `evaluation_control.c:wl_evaluation_control_active_attempt_id` | active_attempt_id | `atomic_load_explicit` | acquire | C11 observation of active identity without mutex or attempt pin |
| `evaluation_control.c:wl_evaluation_control_finish` | active_attempt_id | `atomic_exchange_explicit` | release | Clear identity after completion and before unlocking |
| `evaluation_control.c:wl_evaluation_control_source_bank_rearm_phase_status` | references | `atomic_fetch_add_explicit` | acquire | Neutral MSVC read under BANK and controller mutexes; require the original private attached ref2 before sealed-class rearm |
| `evaluation_control.c:wl_evaluation_control_source_bank_rearm_phase_status#2` | references | `atomic_load_explicit` | acquire | C11 counterpart of the same private ref2 check; no control or saved ID escapes the class |
| `evaluation_control.c:wl_evaluation_control_finish_observe_parent` | `grant->active_attempt_id` | `atomic_exchange_explicit` | release | Clear the private grant identity after publishing its completed report under its mutex |
| `evaluation_control.c:wl_evaluation_control_finish_attempt` | active_attempt_id | `atomic_exchange_explicit` | release | Clear only the matching active generation after publishing all seven completed fields under the controller mutex; stale expectations never exchange it |

MSVC uses exact-width Interlocked operations for the cancellation sample,
active generation publication and identity read. The cancellation sample and
identity read use `_InterlockedExchangeAdd64` with zero. Active publication
and the private financier's cancellation reset use `_InterlockedExchange64`.
The control verifies the alignment and width of both fields. A private grant
can observe its Original while holding the grant mutex. The Original charge
path acquires only its own mutex.

See the [evaluation-control contract](SEMANTICS.md#evaluation-control-foundation-1819-engine-integration-pending)
for prospective checkpoint coverage and the publication cutoff. The future
256-unit quantum excludes host callbacks, synchronous runtime calls and mandatory
cleanup/drain; it is not a return-time guarantee or existing engine enforcement.


## Prepared governor growth authority (#1821 foundation)

Prepared records belong to their original address and acquiring thread. The
caller exclusively owns the original token and retains governor/control until
the record is consumed. Preparation checks the saved active ID after each
callback before a zero poll; lifecycle observation does not permit concurrent
host finish. All snapshots precede the claim CAS. Cancel restores only token
state without refund and is legal after the attempt ends. Finish checks the
saved active identity before its finite stores. It does not acquire the ledger
writer gate or call control admission. Existing strong state claim sites are
reused; four new conditional read/publication sites extend the inventory.

| Anchor (`file:function[#N]`) | Field | Op | Order | Justification |
|---|---|---|---|---|
| `memory_governor.c:wl_columnar_memory_governor_growth_commit_read` | token state/owner or shared governor reserved/usable counters | `atomic_fetch_add_explicit` | acquire | Neutral MSVC Interlocked observation of original token authority or current shared admission values; separate reads do not form a coherent multi-counter snapshot |
| `memory_governor.c:wl_columnar_memory_governor_growth_commit_read#2` | token state/owner or shared governor reserved/usable counters | `atomic_load_explicit` | acquire | C11 observation validates saved token authority or reads current shared admission values; the later CAS linearizes aggregate admission, not these separate reads |
| `memory_governor.c:wl_columnar_memory_governor_growth_commit_cancel` | token state | `atomic_exchange_explicit` | release | Restore only REPLACING after validating original owning cleanup |
| `memory_governor.c:wl_columnar_memory_governor_growth_commit_finish` | token state | `atomic_exchange_explicit` | release | Publish finite COMMITTED state after saved bytes/kind updates |

### Controlled ledger publication

The private `mem_ledger_publication` translation unit shares finite protected
arithmetic with raw accounting; the raw ledger remains independently linkable.
Prepare binds the original zero-initialized record, acquiring thread and saved
active attempt, copies at most two ordered requests, and prepays initial
validation, apply and release. Count zero still requires apply and release.
The record and its live ledger/control references remain exclusive through
consumption. Atomic attempt observation does not pin host lifecycle.

Every strong gate CAS has a separate admitted retry round. Its failure pays
loopback and the next saved-attempt guard before another positive charge.
A stopped acquisition is cancel-only, and a repeated call cannot reuse its
prepaid initial validation. Every callback checks the saved identity before
polling; none runs after successful CAS. Apply validates both requests before
its first write and reads current protected counters, never a saved snapshot.
Release/cancel use original address and thread authority; cleanup is legal
following attempt end. APPLIED records require release and never roll counters
or peaks back. A consumed or copied record cannot release a subsequent writer.
MSVC uses Interlocked observation/release; C11 retains acquire-load/release-store.

| Site anchor | Object | Operation | Ordering | Purpose |
|---|---|---|---|---|
| `mem_ledger_publication.c:wl_columnar_mem_ledger_publication_gate_read` | ledger writer gate | `atomic_fetch_add_explicit` | acquire | Neutral MSVC Interlocked observation under original authority |
| `mem_ledger_publication.c:wl_columnar_mem_ledger_publication_gate_read#2` | ledger writer gate | `atomic_load_explicit` | acquire | C11 observation under original authority |
| `mem_ledger_publication.c:wl_columnar_mem_ledger_publication_strong` | ledger writer gate | `atomic_compare_exchange_weak_explicit` | acquire/relaxed | MSVC shim is a nonspurious single Interlocked CAS |
| `mem_ledger_publication.c:wl_columnar_mem_ledger_publication_strong#2` | ledger writer gate | `atomic_compare_exchange_strong_explicit` | acquire/relaxed | One admitted nonspurious C11 acquisition attempt |
| `mem_ledger_publication.c:wl_columnar_mem_ledger_publication_gate_release` | ledger writer gate | `atomic_exchange_explicit` | release | MSVC publishes finite current-counter updates before consuming the actual prepared or described record |
| `mem_ledger_publication.c:wl_columnar_mem_ledger_publication_gate_release#2` | ledger writer gate | `atomic_store_explicit` | release | C11 publishes finite current-counter updates before consuming the actual prepared or described record |

### Caller-attempt-bound governor admission

The additive private admission APIs correlate the caller ID before the first
charge and individually after each hook. Atomic observation is not a lifecycle
pin: the host serializes control lifecycle and retains all storage through
cleanup. The original token and output are exclusively caller-owned; the live
governor permits independent peer reservations and concurrent aggregate updates,
with its configuration stable. Snapshots precede claims; own-credit markers
precede after-CAS callbacks.
Original-only restoration uses release exchanges on C11 and MSVC, never a saved
aggregate total. Cleanup has no callback, successor poll or positive admission;
its mandatory own-credit CAS may retry. Legacy paths and tariffs are unchanged.
The bounded read-only bootstrap is retrospective accounting, with at most13
uncharged slots on invalid/stale entry. See MEMORY.md for admitted region costs
and the conservative168-slot forward no-poll ceiling.

| Site anchor | Object | Operation | Ordering | Purpose |
|---|---|---|---|---|
| `memory_governor.c:wl_columnar_memory_governor_attempt_restore` | original owner | `atomic_exchange_explicit` | release | Restore original ownership during mandatory cleanup on both compilers |
| `memory_governor.c:wl_columnar_memory_governor_attempt_restore#2` | original token state | `atomic_exchange_explicit` | release | Publish complete restored payload after refunding only owned credit |
| `memory_governor.c:wl_columnar_memory_governor_reserve_checked_attempt_controlled` | owner bits | `atomic_exchange_explicit` | release | Clear owner under original claim before reversible reservation publication |
| `memory_governor.c:wl_columnar_memory_governor_reserve_checked_attempt_controlled#2` | token state | `atomic_exchange_explicit` | release | Publish completed typed refusal without incoming credit |
| `memory_governor.c:wl_columnar_memory_governor_reserve_checked_attempt_controlled#3` | token state | `atomic_exchange_explicit` | release | Publish reversible RESERVED state before final guarded checkpoint |
| `memory_governor.c:wl_columnar_memory_governor_begin_growth_attempt_controlled` | token state | `atomic_exchange_explicit` | release | Publish reversible REPLACING after recording added credit and growth kind |
| `memory_governor.c:wl_columnar_memory_governor_commit_attempt_controlled` | owner bits | `atomic_exchange_explicit` | release | Install raw-compatible owner in finite terminal after final checkpoint |
| `memory_governor.c:wl_columnar_memory_governor_commit_attempt_controlled#2` | token state | `atomic_exchange_explicit` | release | Publish COMMITTED without later callback or negative poll |
| `memory_governor.c:wl_columnar_memory_growth_refund_attempt_begin` | token owner | `atomic_load_explicit` | acquire | Validate matching owner before creating the overlap-refund receipt |
| `memory_governor.c:wl_columnar_memory_growth_refund_attempt_begin#2` | token state | `atomic_load_explicit` | acquire | Require a replacing token before receipt creation |
| `memory_governor.c:wl_columnar_memory_growth_refund_attempt_advance` | token owner | `atomic_load_explicit` | acquire | Revalidate original owner while the receipt remains live |
| `memory_governor.c:wl_columnar_memory_growth_refund_attempt_advance#2` | token state | `atomic_load_explicit` | acquire | Validate replacing state before advancing the persistent cursor |
| `memory_governor.c:wl_columnar_memory_growth_refund_attempt_advance#3` | token state | `atomic_compare_exchange_strong_explicit` | acq_rel/acquire | Claim the token so ordinary mutation cannot race overlap refund |
| `memory_governor.c:wl_columnar_memory_growth_refund_attempt_advance#4` | token state | `atomic_load_explicit` | acquire | Confirm ownership of the growth-refund state |
| `memory_governor.c:wl_columnar_memory_growth_refund_attempt_advance#5` | governor reserved bytes | `atomic_load_explicit` | relaxed | Read the current aggregate before subtracting only the owned overlap |
| `memory_governor.c:wl_columnar_memory_growth_refund_attempt_advance#6` | governor reserved bytes | `atomic_compare_exchange_strong_explicit` | acq_rel/acquire | Refund overlap with one retryable aggregate CAS |
| `memory_governor.c:wl_columnar_memory_growth_refund_attempt_advance#7` | token state | `atomic_store_explicit` | release | Restore COMMITTED after overlap credit and token metadata are finalized |
| `memory_governor.c:wl_columnar_memory_downsize_attempt_begin` | token owner | `atomic_load_explicit` | acquire | Match the committed token owner before creating a downsize receipt |
| `memory_governor.c:wl_columnar_memory_downsize_attempt_begin#2` | token state | `atomic_load_explicit` | acquire | Require COMMITTED without reading mutable token payload |
| `memory_governor.c:wl_columnar_memory_downsize_attempt_advance` | token owner | `atomic_load_explicit` | acquire | Revalidate owner authority before claiming the committed token |
| `memory_governor.c:wl_columnar_memory_downsize_attempt_advance#2` | token state | `atomic_compare_exchange_strong_explicit` | acq_rel/acquire | Claim DOWNSIZING before reading or changing mutable token payload |
| `memory_governor.c:wl_columnar_memory_downsize_attempt_advance#3` | token state | `atomic_store_explicit` | release | Restore COMMITTED after rejecting an invalid target without changing credit |
| `memory_governor.c:wl_columnar_memory_downsize_attempt_advance#4` | token state | `atomic_load_explicit` | acquire | Verify DOWNSIZING ownership before credit reduction |
| `memory_governor.c:wl_columnar_memory_downsize_attempt_advance#5` | governor reserved bytes | `atomic_load_explicit` | relaxed | Read current aggregate before subtracting the retired footprint |
| `memory_governor.c:wl_columnar_memory_downsize_attempt_advance#6` | governor reserved bytes | `atomic_compare_exchange_strong_explicit` | acq_rel/acquire | Reduce committed credit with one retryable aggregate CAS |
| `memory_governor.c:wl_columnar_memory_downsize_attempt_advance#7` | token state | `atomic_store_explicit` | release | Publish the downsized token after aggregate credit succeeds |
| `memory_governor.c:credit_reservation_try` | reserved bytes | `atomic_load_explicit` | relaxed | Read aggregate before reserving bounded credit |
| `memory_governor.c:wl_columnar_memory_release_try_mode` | reservation state | `atomic_load_explicit` | acquire | Observe the current reservation state |
| `memory_governor.c:wl_columnar_memory_release_try_mode#2` | reservation state | `atomic_store_explicit` | release | Restore the previous state after invalid replacement metadata |
| `memory_governor.c:wl_columnar_memory_release_try_mode#3` | reservation state | `atomic_store_explicit` | release | Restore the previous state after byte-count overflow |
| `memory_governor.c:wl_columnar_memory_release_try_mode#4` | reservation state | `atomic_store_explicit` | release | Restore the previous state after invalid single-token metadata |
| `memory_governor.c:wl_columnar_memory_release_try_mode#5` | reservation state | `atomic_store_explicit` | release | Restore the previous state on control refusal before credit |
| `memory_governor.c:wl_columnar_memory_release_try_mode#6` | reservation state | `atomic_store_explicit` | release | Restore the previous state after an unsuccessful credit |
| `memory_governor.c:wl_columnar_memory_release_try_mode#7` | reservation state | `atomic_store_explicit` | release | Publish RELEASED after successful credit |
| `memory_governor.c:wl_columnar_memory_retirement_step` | `token->state` | `atomic_compare_exchange_strong_explicit` | acquire/release | Claim the exact original RESERVED or COMMITTED state once before reading mutable payload |
| `memory_governor.c:wl_columnar_memory_retirement_step#2` | `governor->reserved_bytes` | `atomic_load_explicit` | acquire | Snapshot the aggregate before one separately funded credit CAS |
| `memory_governor.c:wl_columnar_memory_retirement_step#3` | `token->state` | `atomic_store_explicit` | release | Restore original state after validation rejects a claimed token without refund |
| `memory_governor.c:wl_columnar_memory_retirement_step#4` | `token->owner_bits` | `atomic_load_explicit` | acquire | Validate the expected owner after the state claim protects token payload |
| `memory_governor.c:wl_columnar_memory_retirement_step#5` | `governor->reserved_bytes` | `atomic_compare_exchange_strong_explicit` | release/relaxed | Subtract captured credit once; failed contention leaves receipt phase and claim unchanged |
| `memory_governor.c:wl_columnar_memory_retirement_step#6` | `token->state` | `atomic_store_explicit` | release | Publish RELEASED after credit and token metadata are finalized |

### Resumable reservation retirement

The retirement receipt is bound to its original address and creating thread.
Every step admits 64 conservative logical work units, below the 256-unit
evaluation quantum. Begin reads only immutable token identity; a funded step
claims the expected state before reading mutable payload. Claim and aggregate-
credit CAS operations are each one-shot strong operations. A failed aggregate
CAS retains CREDIT authority for a later step; successful credit is followed
by finite metadata stores and RELEASED publication before the receipt becomes
DONE. If a stop leaves the receipt holding a claim, its caller preserves that
receipt and resumes with a fresh live maintenance attempt; it cannot abandon or
reinitialize the receipt/token while the claim remains held.


### Caller-attempt-bound single mutation admission

The opt-in single admission keeps the caller's original attempt ID across all
nonce, writer and work callbacks. The caller owns the inert original frame,
keeps relation/control storage live and serializes the control lifecycle.
Descriptor authority precedes private/self-owner shape reads. A successful
writer CAS records both original token and acquired count before a callback;
cleanup can therefore retire an interrupted acquisition without losing it.
The global nonce may advance on a later-stopped call and is never rolled back.
Mandatory original-frame release remains noncancellable and may retain its
remaining authority on error for caller drain. These changes do not activate
an evaluation operator or alter existing raw admission.

| Source anchor | Object | Atomic operation | Ordering | Synchronization purpose |
| --- | --- | --- | --- | --- |
| `relation.c:wl_columnar_relation_nonce_attempt_controlled` | global mutation nonce | `atomic_fetch_add_explicit` | MSVC neutral Interlocked read | Observe the shared nonce without a plain wide read |
| `relation.c:wl_columnar_relation_nonce_attempt_controlled#2` | global mutation nonce | `atomic_load_explicit` | acquire | Observe the starting nonce for independently charged strong CAS rounds |
| `relation.c:wl_columnar_relation_nonce_attempt_controlled#3` | global mutation nonce | `atomic_compare_exchange_weak_explicit` | relaxed (MSVC strong shim) | Claim one unique nonce after checking the saved attempt ID |
| `relation.c:wl_columnar_relation_nonce_attempt_controlled#4` | global mutation nonce | `atomic_compare_exchange_strong_explicit` | relaxed | Claim one unique nonce; failed attempts update the expected value for the next charged round |
| `relation.c:wl_columnar_relation_writer_attempt_controlled` | descriptor or self-owner source gate | `atomic_compare_exchange_weak_explicit` | acquire success / relaxed failure (MSVC strong shim) | One nonwaiting writer claim; original token/count published before work callback |
| `relation.c:wl_columnar_relation_writer_attempt_controlled#2` | descriptor or self-owner source gate | `atomic_compare_exchange_strong_explicit` | acquire success / relaxed failure | One nonwaiting writer claim; busy preserves independent reader/writer authority |

### Controlled private single-row publication

The row operation keeps original descriptor and self-owner writers throughout
capture, staging, publication and retirement. Governor peers may retain or
change unrelated credit; the operation refunds only its original S/P credit.
The ledger gate is acquired only after fallible preparation. Successful CAS
begins one finite terminal with ceiling223, including all caller operations;
no hook, poll, allocator, generic epoch helper or raw reconciliation runs before
release. The timestamp tracking mirror is stored after apply and before release.
Physical retirement and original credit downsizing follow gate release.

| Source anchor | Object | Atomic operation | Ordering | Synchronization purpose |
| --- | --- | --- | --- | --- |
| `relation.c:wl_columnar_relation_row_scratch_init` | original scratch owner bits | `atomic_init` | original inert initialization | Initialize original standalone or held-batch capture token before acquisition without bulk zeroing |
| `relation.c:wl_columnar_relation_row_scratch_init#2` | original scratch state | `atomic_init` | original inert initialization | Establish EMPTY before original scratch reservation |
| `relation.c:wl_columnar_relation_row_body` | original retained owner bits | `atomic_load_explicit` | acquire | Validate relation-owned retained authority while original writers and token exclusivity hold |
| `relation.c:wl_columnar_relation_row_body#2` | original retained state | `atomic_load_explicit` | acquire | Require COMMITTED before beginning original growth; shared governor totals remain independent |

Controlled held batches reuse the original scratch initializer and retained
owner/state checks in `wl_columnar_relation_row_body`; no additional lexical
atomic site is introduced. Wide pre-renewal capture calls the existing
governor reference retain under the old descriptor/source writers, then keeps
that reference through physical free and original S refund. The shared
reference counter protects governor lifetime and does not confer token
ownership. Batch publication retains the original inline single address;
reader/writer thread checks and mandatory DRAINING cleanup remain required.


### Caller-attempt-bound scalar new-like construction

The new opt-in constructor holds original descriptor and canonical source
readers until its last borrowed metadata read. A source alias must retain its
real borrow and both descriptors must remain alive; arena and pool reset are
excluded for the call. Gate admission does not pin allocation lifetime.

Every initial reader/identity observation and actual strong CAS retry is
admitted under the caller's original attempt ID. Successful reader ownership
is initialized before the post-CAS seam. Stops drain only that original reader;
identity claims remain consumed. MSVC's weak-named Interlocked shim has no
spurious failures. A neutral active-ID observation is correlation, while the
caller's serialized control lifecycle and original token thread/address checks
supply the ownership contract.

| Anchor | Object | Operation | Ordering | Purpose |
|--------|--------|-----------|----------|---------|
| `relation.c:wl_columnar_relation_reader_acquire_mode` | `gate->state` | `atomic_load_explicit` | acquire | Paid schema-clone/copy and retained scalar-source observation; the legacy wrapper drains on error while retained BEGIN leaves actual acquired reader debt with its parent |
| `relation.c:wl_columnar_relation_reader_acquire_mode#2` | `gate->state` | `atomic_compare_exchange_weak_explicit` | acquire/relaxed | MSVC strong reader claim; the genuine token is initialized before returning checks and retain_on_error preserves it for finite parent cleanup |
| `relation.c:wl_columnar_relation_reader_acquire_mode#3` | `gate->state` | `atomic_compare_exchange_strong_explicit` | acquire/relaxed | Non-MSVC reader retry charged separately and guarded against a successor attempt; successful claims retain their actual token when requested |
| `relation.c:wl_columnar_relation_constructor_attempt_identity` | `wl_next_relation_identity` | `atomic_load_explicit` | relaxed | Original-attempt paid observation; uniqueness alone publishes no payload |
| `relation.c:wl_columnar_relation_constructor_attempt_identity#2` | `wl_next_relation_identity` | `atomic_compare_exchange_weak_explicit` | relaxed/relaxed | MSVC strong identity reservation; no counter rewind after cancellation or stale return |
| `relation.c:wl_columnar_relation_constructor_attempt_identity#3` | `wl_next_relation_identity` | `atomic_compare_exchange_strong_explicit` | relaxed/relaxed | Non-MSVC separately admitted strong identity retry, with original-ID guard after the before-CAS seam |

These six sites extended the then-current inventory from 312 to 318. Existing
original reservation initialization and move helpers are reused; their source
sites are already in the audit. Constructor cleanup frees physical images
before original credit refunds and releases its early retained governor
reference last. It does not recharge a successor during mandatory cleanup.

The internal protected scalar-source record is native-thread confined while
live. Its descriptor and canonical-owner readers retain their original
addresses, and forward methods retain the original control/attempt ID. The
caller serializes lifecycle changes and keeps descriptor, owner, metadata and
pool/arena allocations live; reader gates are mutation exclusion, not allocation
references. A copied record or wrong live thread cannot consume original
reader authority. End drains actual tokens without accessing control, latches
the first result including zero, and permits a DRAINED readonly repeat after
old control/source lifetime ends. Joined-thread fixtures exercise rejection
before the original thread drains. No new atomic site is introduced: this
record composes the existing source-access and control primitives. Both
creation and work fixtures participate in the existing TSan suite.

### Cooperative FILTER atomic sites

These four sites extended the preceding inventory from 318 to 322. The shared
JOIN row-counter load/CAS pair adds one net site, bringing the current total
to 323 before the probe-set and CONSOLIDATE sites below. FILTER uses
an original thread-confined scratch token; its operator-specific row growth
validates retained ownership under the destination's existing writer authority.

| Anchor | Object | Operation | Ordering | Purpose |
|--------|--------|-----------|----------|---------|
| `filter.c:wl_columnar_filter_op_attempt_start_owned` | `ctx->credit.owner_bits` | `atomic_init` | original inert initialization | Initialize the exclusively owned original scratch token owner before reservation; no concurrent publication |
| `filter.c:wl_columnar_filter_op_attempt_start_owned#2` | `ctx->credit.state` | `atomic_init` | original inert initialization | Establish EMPTY before acquisition, then bind identity to this original token address |
| `relation.c:wl_columnar_relation_row_body_operator` | `r->retained_reservation.owner_bits` | `atomic_load_explicit` | acquire | With original destination writers and exclusive token authority, verify relation ownership before operator-specific growth |
| `relation.c:wl_columnar_relation_row_body_operator#2` | `r->retained_reservation.state` | `atomic_load_explicit` | acquire | Require COMMITTED before growth; separate owner/state reads do not imply a coherent shared-governor snapshot |

### Probe-set test counter atomic sites

These seven sites extend the preceding inventory from 323 to 330. They exist
only in builds with `WL_SESSION_TEST_HOOKS`, where tests observe the
SEMIJOIN/ANTIJOIN probe sets and emits. TDD worker threads can build probe
sets and emit concurrently, so each update is a relaxed atomic; the counters
synchronize nothing, and tests read them after the operator call returns.

| Anchor | Object | Operation | Ordering | Purpose |
|--------|--------|-----------|----------|---------|
| `join.c:wl_columnar_join_probe_set_build` | `wl_columnar_join_test_probe_set_build_calls` | `atomic_fetch_add_explicit` | relaxed | Count probe-set builds for tests; counter only |
| `join.c:wl_columnar_join_probe_set_build#2` | `wl_columnar_join_test_probe_set_reserved_at_entry` | `atomic_store_explicit` | relaxed | Record the governor's reserved bytes at build entry for single-builder tests; last writer wins under concurrency |
| `join.c:wl_columnar_join_probe_set_build#3` | `wl_columnar_join_test_probe_set_admitted_bytes` | `atomic_store_explicit` | relaxed | Reset the admitted-bytes observation at build entry; last writer wins under concurrency |
| `join.c:wl_columnar_join_probe_set_build#4` | `wl_columnar_join_test_probe_set_build_denials` | `atomic_fetch_add_explicit` | relaxed | Count probe-set admission denials for tests; counter only |
| `join.c:wl_columnar_join_probe_set_build#5` | `wl_columnar_join_test_probe_set_admitted_bytes` | `atomic_store_explicit` | relaxed | Record the admitted hash bytes for single-builder tests; last writer wins under concurrency |
| `join.c:wl_columnar_antijoin_emit` | `wl_columnar_join_test_probe_emits` | `atomic_fetch_add_explicit` | relaxed | Count ANTIJOIN emits for tests; counter only |
| `join.c:wl_columnar_semijoin_emit` | `wl_columnar_join_test_probe_emits` | `atomic_fetch_add_explicit` | relaxed | Count SEMIJOIN emits for tests; counter only |

### Bounded JOIN producers on worker sessions (#2201)

Under `WIRELOG_JOIN_BATCH_BYTES`, the bounded JOIN producers (ordinary,
differential and the fused pipeline) also run on worker sessions, so up to
one producer per worker runs at once. A producer is confined to the worker
thread that created it and is drained before its JOIN operator returns. Its
descriptor, scratch batch, index and run and fallback counts belong to that
worker. On a worker that resolves operands by name the index is an
arrangement pin taken on the worker's own arrangement registry, whose
entries the worker clones from the coordinator as schema only, without
storage. In a TDD bound run, which resolves operands by input slot, the
producer takes no pin: it builds and owns a private index over the relation
the slot holds, which can be a relation of the coordinator that other
workers read at the same time, and reads that relation under the run's slot
reader and a reader of its own. The insert route runs such runs on several
worker clones at once, so their producers can build indexes over the same
coordinator relation concurrently; each index is private to its producer,
and each producer's own reader keeps writers off the shared relation while
it reads. Besides the process-wide `WL_LOG` sink, whose thresholds are fixed
at `wl_log_init()` and whose emit uses stdio (see `wirelog/util/log.h`;
section 10.4 covers fork), the cross-thread state a producer reaches
includes the session's memory governor, the source-access gates of the
relations it reads (on a worker these can be views of the coordinator's
storage, which the ordinary JOIN reads under its arrangement probe's reader,
the pipeline under a reader it acquires for the drain, and a producer over a
private index under its own reader), and, on non-recursive workers, the
atomic output counter they share. The counts reach the coordinator only
through the teardown fold, on the coordinator's thread, which for
insert-route clones happens when the stratum's clones are destroyed. This
adds no atomic operation and no row to the atomics audit.

### Controlled ordinary JOIN confinement

The prepared producer-only col_join_batch_control_* API is confined to the
native thread that binds it. Bind retains the active control and saved attempt
ID, and one step/peek/ack call must finish before another begins. The prepared
runner owns that producer exclusively: raw publish and direct control calls
are rejected while runner mode is active. Start requires a current prebuilt
right arrangement, acquires and retains source-reader leases for both input
storage owners, pins that exact arrangement, then synchronously admits the
caller-sized private output. That bounded-by-capacity setup is outside the
advance work allowance; no input scan or arrangement build occurs in start.
Advance with zero allowance is a true no-op. An undersized positive allowance
returns nonterminal progress and `required_work` without changing its cursor;
every indivisible charged action fits within the allowance. Rows and complete
timestamp records are copied only to private output. A fully copied batch is
validated and ACKed once in a no-fail section. Before DONE transfers output,
the runner polls the saved attempt and revalidates both source snapshots and
the arrangement; this is the transfer linearization point. Discard destroys
partial private output and releases both readers, arrangement lease and all
reservations exactly once. This still does not change ordinary JOIN dispatch
or make the existing general-purpose caller and sink cooperative.

The controlled JOIN start and shared step/acknowledgement protocol serialize
access to the original embedded operator context. The live context, left/right
source-reader records and each scratch reservation retain their original
addresses on the owning native thread. Callers keep plan, session registry,
names, operand allocations and governors stable through acknowledgement;
reader gates prevent mutation and do not replace allocation ownership.
Cancellation may be requested through the existing evaluation-control API.
A saved operation ID prevents later charges to a replacement attempt. Cleanup
uses separately funded host actions and the original resource tokens. The JOIN
delta flag and output are published together inside the existing callback-free
unary cutoff; no new atomic site or memory-order protocol is introduced.

Ordinary JOIN right-predicate selection reuses the original filter context's
program, generic value vector, governor reference and reservation. The vector
keeps physical source indices followed by one gathered row; JOIN output remains
in its existing separate scratch slot. Cleanup retires these owners through
the already prepaid PROGRAM, PHYSICAL, CREDIT and REFERENCE actions before the
source lease and decision stage. Keep expression bytes, relation storage and
governor configuration stable through acknowledgement.


The initial scalar cooperative CONSOLIDATE composes the original scalar source,
private writer and common unary FILTER lifecycle on one serialized native
thread. Its row/index scratch has one original reservation and allocation base;
index swaps transfer only local borrows. Its explicit private token initialization
adds two atomic source sites, taking the inventory from 330 to 332. Original
control/attempt checks guard every child return; retaining control storage does
not authorize a successor debit. Input/session/plan/governor lifetimes extend
through ACK. Generic frame disposal remains an external host operation.


| Anchor | Object | Operation | Ordering | Purpose |
|--------|--------|-----------|----------|---------|
| `filter.c:wl_columnar_filter_consolidate_attempt_start_owned` | `ctx->credit.owner_bits` | `atomic_init` | original inert initialization | Initialize the private original scratch token owner before reservation; no concurrent publication |
| `filter.c:wl_columnar_filter_consolidate_attempt_start_owned#2` | `ctx->credit.state` | `atomic_init` | original inert initialization | Establish EMPTY before acquisition and bind the original token identity before callbacks |


### Numeric MAP schema borrowing

Numeric MAP reads projection types under its original scalar-source lease.
Compiled programs cache the actual returned producer, and the attempt schema
query admits fixed work and checks the immutable original attempt ID before
reading borrowed metadata and before publishing its result. Neither query
executes a callback or owns another resource. Keep program/source storage
immutable and alive and query outputs disjoint for the entire call.

The controlled operator temporarily writes int64 type codes into its existing
output-value scratch. Its synchronous constructor validates and converts these
codes into independent native relation metadata; no recipe or scratch pointer
survives constructor return. Original scratch/table/output markers and prepaid
retirement remain responsible for every partial prefix. The type schema is
installed before the first append and is not repaired from a populated row.
Raw MAP's native temporary is likewise released before expression callbacks;
the existing raw source-access and callback contracts still apply.


### Scalar existence-join ownership

The private SEMIJOIN/ANTIJOIN entry authenticates the same original unary
frame, session, native thread, operation control and saved attempt ID as JOIN.
Owned NULL-control bypass is refused. Held left/right scalar readers and the
three original JOIN scratch records stay discoverable until the shared B2,
source, physical, credit, reference, decision and unary cleanup completes.
No probe set or recipe authority is copied or transferred to a successor.

SEMI's type/row scratch is private; ANTI's synchronous held-source constructor
copies names/types/graph into independently owned output metadata. No source
or scratch pointer escapes. A credit release refusal after physical disposal
retains the original token/reference; later retries require fresh host funding
and never access a successor evaluation allowance. Output remains private until
the existing original JOIN decision commits its non-delta replacement.

The private initial numeric REDUCE child reuses the original FILTER context,
protected scalar source, numeric expression owner, three fixed scratch owners,
B2 writer/drain and unary replacement. The op, grouping indices, expression,
session, governor bindings and original owner storage remain immutable and
alive through acknowledged DONE. The scalar reader is released before the
unary decision. Scratch physical storage is freed before credit and its saved
governor reference; refusal retains that exact original record for a separately
funded retry. An external reader can retain disposal of an owned input after
publication without publishing the result again. Each child start, cleanup
step, retry and ACK requires its own distinct live HOST384 grant. This funding
allowance does not enlarge the engine's 256-slot polling quantum.

### Binary replacement exclusion and retirement

The original frame contains a separate binary owner with native-thread identity,
control reference, immutable saved attempt ID, two complete snapshots, two
retired entries and one candidate. While live, it uses the old unary ACTIVE
phase solely as an exclusion gate; old unary thread validity, control and entry
bindings stay inert. Existing unary begin/input/output/commit/finish/reset and
operator/source entry validators cannot mutate this frame. Generic frame
cleanup remains blocked through binary ACK. This introduces no extra predicate
in the saturated old unary/source getters.

Harmless context/raw-pointer accessors and inert FILTER ACK may still succeed.
Trusted callers serialize frame use and must not mutate escaped raw pointers
while a transaction owns it. Such pointers do not transfer authority. Binary
methods authenticate their own original address, native thread, frame/session,
LIFO position and numeric record owner. Each finish or ACK validates a distinct
live host funding control and saved ID, then admits 384 before any mutation.
It never debits a successor operation to retire an old attempt. Host admission
is financing, distinct from the 256 maximum source-work interval.

Binary begin admits twenty payments of192 before activation, partitioned into
128 current and64 future each: five named first capacities of256 for candidate,
left input, right input, pin release and reset/ACK. A partial payment prefix
creates no owner. Repeated retained attempts use fresh independent host funding;
first capacities are not replenished or reused. Abort sanitation examines at
most four stack pointers per action. Both original entries and input metadata
remain owned until their individual disposal succeeds; only then does ACK clear
the exclusive gate. The opaque frame grows by its actual binary context size;
allocation credit and controlled 16-byte zeroing use the actual sizeof, including
on other ABIs. Generic arbitrary-width physical disposal retains its existing
cooperative exclusion and is a separate primitive boundary, not a new latency
promise.

The private CONCAT continuation has separate original frame-embedded storage,
two protected scalar sources, B2/drain and a governed row workspace. The binary
transaction pins its original control through ACK. Hosts serialize original
frame/record/native ownership and keep op/session/registry/descriptors/backing
and governor configuration immutable and live through ACK. Every start, step,
retry and ACK needs a fresh independent HOST allowance of at least768. The
CONCAT wrapper admits384; binary retirement/ACK separately admits384 when used.
Status consumption and subsequent ACK occur on later host actions. Original
operation turnover never pays cleanup from a successor attempt. Scratch physical
disposal precedes original credit and governor reference release. The existing
binary gate remains active through both source ends, B2 drain, candidate/input
retirement and ACK. No FILTER context is cast or reused by CONCAT.


### Private complete UNION host lifecycle

`wl_columnar_eval_plan_numeric_composed_attempt_begin` binds the same original
native-thread/LIFO numeric authority as the existing segments. Its distinct
composed phases prevent legacy consume/ACK from accepting a later source push.
The immutable registry/plan/input lifetime extends through the new ACK. Later
VARIABLE publication occurs in
`wl_columnar_eval_stack_composed_source_install`: a final saved-ID check precedes
the callback-free push at the existing stack top; lower entries and segment
owners stay untouched. Source-candidate abort and arbitrary-depth owner release
are separate funded actions, preserving the original frame on reader refusal.

CONCAT child and ACK direct returns preserve the existing child caller depth.
The actual host adapter finishes/detaches/releases its independent funding and
returns before the external scheduler stores a protocol result and runs the FIFO
witness. Consume uses a new host grant. Parent PENDING may record an attempted
child whose deeper funding was refused, without interpreting stale child status.
Original operation turnover never authorizes a successor debit for old cleanup.
These paths add no atomic publication site or public concurrent mutation contract;
raw escaped frame pointers remain subject to the serialized internal caller rule.

The fresh funding attempt is exclusively host-owned for the whole action;
finish/reset/begin/transfer of its generation or lifetime during that action is
outside this contract. Normal cancellation may latch. This permits a separate
composed funding helper with precharge ID validation and direct charge return,
while every original-operation saved-ID check remains. Host funding cleanup in
the actual adapter completes before its real return, not inside an omitted poll.

### Private fresh-head result bridge

The fresh-head parent and its composed child are distinct original records in
the same cleanup frame. Native thread, session, LIFO frame, plan, original
control and saved generation stay fixed from parent activation through close.
New cold numeric claims admit only that embedded child during its genuine begin;
foreign claims remain refused before child binding and after child ACK. The
existing hot operator getters retain their current authority predicates.

Child calls return to the actual host before result consumption on a later
freshly funded action. The host keeps two independent grant controls and stable
owner keys alive across those returns. A pending child borrows its completed
grant until consume checks the actual completed report and saved generation;
finish uses execution_status/cleanup_status zero, so host disposition is distinct
from the child's protocol. Never reset, rebegin, detach or release that grant
before consume clears the borrow. A failed funded inner consume preserves the
previous genuine child protocol for retry. Original attempt turnover never
charges the successor for old cleanup. Parent-owned candidate, reader, writer,
workspace, credit and control flags are recorded before a fallible poll.

After recoverable disposal, genuine child ACK and bounded spare-slot proof,
final parent ACK plus known-empty frame close run without a callback, poll,
new admission or host return between marker release and physical frame close.
The final action captures the result before freeing the embedded record and
never reads it afterward. Final frame-credit invariant violations retain the
existing fail-stop contract, rather than a recoverable freed-frame claim.


The private fresh-head close proof observes its original frame credit under the
serialized parent lifetime before sealing an empty frame; that was one source
site added to the prior 332-site inventory. Cleanup receipt session generations
are allocated from one relaxed atomic counter; uniqueness is the only
cross-session property, and the counter publishes no payload. This adds three
more source sites. The test hook resets that counter only in isolated tests.

| Anchor | Object | Operation | Ordering | Purpose |
|--------|--------|-----------|----------|---------|
| `eval_stack.c:wl_columnar_eval_stack_cleanup_receipt_session_generation_new` | `wl_next_cleanup_receipt_session_generation` | `atomic_load_explicit` | relaxed | Read the generation candidate; uniqueness does not publish payload |
| `eval_stack.c:wl_columnar_eval_stack_cleanup_receipt_session_generation_new#2` | `wl_next_cleanup_receipt_session_generation` | `atomic_compare_exchange_weak_explicit` | relaxed/relaxed | Reserve one unique cleanup receipt session generation; retries retain the candidate returned by the failed CAS |
| `eval_stack.c:wl_columnar_eval_stack_test_receipt_next_session_generation` | `wl_next_cleanup_receipt_session_generation` | `atomic_store_explicit` | relaxed | Reset the generation source for isolated test cases only |
| `eval_stack.c:wl_columnar_eval_stack_framed_close_proof` | `frame->reservation.state` | `atomic_load_explicit` | acquire | Verify the original committed frame credit before the marker-live close seal; original token and native/LIFO authority remain exclusively serialized |
| `session_hash.c:wl_columnar_session_hash_registry_token` | `token->state` | `atomic_load_explicit` | acquire | Admit only original-address RESERVED or canonical EMPTY tokens before private publication owners; noGov all-zero remains untouched |
| `session_hash.c:wl_columnar_session_hash_registry_token#2` | `token->owner_bits` | `atomic_load_explicit` | acquire | Reject leased/transition credit before a reversible journal move |
| `session_hash.c:wl_columnar_session_hash_registry_inert` | `token->state` | `atomic_load_explicit` | acquire | Prove one private or retired token inert before the image drain seal |
| `session_hash.c:wl_columnar_session_hash_registry_inert#2` | `token->owner_bits` | `atomic_load_explicit` | acquire | Verify no lease remains while the original parent marker still protects retirement |

Ended-original native error cleanup remains bound to the original native thread,
canonical transaction and immutable child binding. A pending query carries no
mutation permission. Each dispatcher turn independently proves ownership and
uses a fresh private2304 metadata control. Factory failure or short allowance
cannot register or move a native owner. Completed metadata observation receives
scalar values only, after the private control has been released.

The original attempt may be inactive or have a live successor while its old
native owner remains pending. Cleanup neither polls nor finishes that successor.
Public reentry during capacity injection refuses at admission before backend
dispatch; it does not authorize general callback reentry. Idle checked destroy
is available only after normal operation end clears the actual pending owner.
Finite scalar ledger retirement cancels local READY/HELD records before return
and never releases another publication's gate. Ordinary coordinator cleanup
funding retains independent qualification requirements.

The bounded mixed-gate receipt takes at most four non-spurious CAS attempts,
then releases any acquired prefix in reverse order before returning. Reader
rollback uses one atomic decrement so concurrent peer readers keep their own
counts; only an exclusively held writer sentinel is cleared with a store. Its
receipt is bound to its original address and creating thread, and must be
zero-initialized with `{0}` before its first acquire. A failed acquire or
successful release clears it for reuse.

| Anchor | Object | Operation | Ordering | Purpose |
|--------|--------|-----------|----------|---------|
| `source_access.h:wl_columnar_source_access_gate_round_unwind` | `request->gate->state` | `atomic_load_explicit` | acquire | Validate the owned gate state before bounded rollback |
| `source_access.h:wl_columnar_source_access_gate_round_unwind#2` | `request->gate->state` | `atomic_fetch_sub_explicit` | release | Remove exactly this receipt's reader hold while preserving peer readers |
| `source_access.h:wl_columnar_source_access_gate_round_unwind#3` | `request->gate->state` | `atomic_store_explicit` | release | Release a writer sentinel held exclusively by this receipt |
| `source_access.h:wl_columnar_source_access_gate_round_acquire` | `request->gate->state` | `atomic_load_explicit` | acquire | Check reader count and writer sentinel before its one admission CAS |
| `source_access.h:wl_columnar_source_access_gate_round_acquire#2` | `request->gate->state` | `atomic_compare_exchange_strong_explicit` | acquire/relaxed | Add one reader hold without retrying a failed round |
| `source_access.h:wl_columnar_source_access_gate_round_acquire#3` | `request->gate->state` | `atomic_compare_exchange_strong_explicit` | acquire/relaxed | Claim one writer gate without retrying a failed round |

The private fresh-head publisher creates registry/hash arrays offside, one slot
or name byte per action. Its original-address four-move journal reverses before
private arrays are discarded. Old arrays and their moved RESERVED credits remain
live until the genuine embedded child ACK clears its registry borrow. A separate
image proof seals every private/retired owner before the parent close proof.
Each image action uses the parent-admitted HOST; it has no nested grant or new
Aconsume case. Cleanup never debits the original operation or its successor.
Old tokens must be canonical self-EMPTY or positive RESERVED; RELEASED history
and governed all-zero destinations are explicitly unsupported before B ownership.
Genuine noGov all-zero originals are skipped without initialization or writes.

The aware framed entry performs one action on the original native host and then
returns. It stores no request, reply or lexical owner-key pointer in the frame.
The caller retains the session, generated plan, inputs, original operation and
all borrowed grant controls across those returns. STATUS does not consume the
pending grant. Original-generation checks for new bootstrap follow existing
parent authentication; old cleanup may finish after turnover without touching
its successor. Whole backend/stratum attached-control calls reject before their
original begin/finish, mutations or worker dispatch, including with a live parent.
The external FIFO fixture dispatches a separate witness job after the actual
action job returns; this proves that fixture's queue order, not wall-time latency
or a general scheduler fairness guarantee.

### Stepped observer source readers

Constructor storage and its acquisition record are original, noncopyable
addresses. A descriptor-only claim lives in the acquisition record, while its
embedded reader remains inert. The reader becomes transferable only after the
owner CAS succeeds. Each call performs at most one non-spurious CAS (including
the strong Interlocked implementation behind MSVC's weak-named shim). A stop
after acquisition retains authority. Release clears the owner token first,
then releases the descriptor on a separate call. Serialized cross-thread
release is supported; concurrent advance/discard is not. Source storage,
registry and plan lifetime remain the host's responsibility until READY or
completed discard. Worker copy checks both constructor pointers before copying
and initializes the destination pointer to NULL before any cleanup path.

The signed-delta prepare continuation uses a distinct session-owned record and
separate preflight and capture reader leases. It must be serialized with STEP,
observer begin/prepare, worker cloning, and teardown. Every continuation call
uses its own live attempt ID; after a work-limit stop the host starts a fresh
attempt while preserving the record. Cancellation requires serialized discard.
Discard releases a partial acquisition before staging credit; if credit release
is refused, the reservation remains reachable for a later cleanup attempt.
Terminal errors are sticky until discard; only EAGAIN and WORK_LIMIT allow
advance to resume, while cancellation also requires discard.
The READY handoff records staging-credit commit completion before its final
poll, so a fresh attempt can finish publication eligibility without repeating
the commit.

### Controlled LFTJ cleanup boundary

The controlled LFTJ continuation charges each acquisition and cleanup action to
its original funding control and attempt ID. Reader admission attempts at most
one gate CAS per action. It acquires the relation descriptor before its storage
owner; if storage admission is contended, the descriptor pin and input cursor
remain in the attempt and the host can retry. Cancellation releases a partial
descriptor pin through the same one-gate-at-a-time reader token. Relation
mutation code that needs both gates follows descriptor-before-storage order;
storage-only writers never wait for a descriptor while holding the owner gate.

Every cleanup retry validates a fresh funding grant before it performs one
reader-gate or governor-credit CAS. Reservation finishing first claims
`RELEASE_PREPARING`, snapshots the receipt, and release-publishes
`RELEASING` without changing governor accounting. Subsequent finish calls are
serialized on the claiming thread; each performs at most one governor credit
CAS, and a failed CAS leaves the same receipt available for retry. Intermediate
release states remain in their original reader or reservation tokens if the
host stops between actions. The synchronous compatibility APIs may still loop
over these stepped primitives when called outside the continuation.

This continuation does not yet bound every cleanup operation. Relation
destruction (`col_rel_destroy_checked`), writer finalization, allocator/Arrow
release, and evaluator-stack publication or disposal can still perform
synchronous cooperative cleanup. They remain explicit boundaries for future
work; this slice does not claim a hard cleanup quantum or complete issue #1821.

| Site | Atomic field | Operation | Order | Purpose |
| --- | --- | --- | --- | --- |
| `relation.c:wl_columnar_relation_reader_step` | `gate->state` | `atomic_load_explicit` | acquire | Observe one admission or release transition without a retry loop |
| `relation.c:wl_columnar_relation_reader_step#2` | `gate->state` | `atomic_compare_exchange_weak_explicit` | acquire or release/relaxed | MSVC single strong Interlocked transition; failed ownership remains retryable |
| `relation.c:wl_columnar_relation_reader_step#3` | `gate->state` | `atomic_compare_exchange_strong_explicit` | acquire or release/relaxed | One original descriptor/owner acquisition or release per call |
| `source_access.h:wl_columnar_source_access_gate_set_attempt_advance` | `gate->state` | `atomic_load_explicit` | acquire | Observe the current gate state before one admitted acquire action |
| `source_access.h:wl_columnar_source_access_gate_set_attempt_advance#2` | `gate->state` | `atomic_compare_exchange_strong_explicit` | acquire/relaxed | Acquire one gate in the ordered set with a single non-spurious transition |
| `source_access.h:wl_columnar_source_access_gate_set_attempt_advance#3` | `gate->state` | `atomic_load_explicit` | acquire | Read one reader gate before its bounded release transition |
| `source_access.h:wl_columnar_source_access_gate_set_attempt_advance#4` | `gate->state` | `atomic_compare_exchange_strong_explicit` | release/relaxed | Release one gate in reverse order with a single non-spurious transition |

### Owned payload transfer token observations (#1372)

The payload ownership-shape predicate observes committed reservation state and
owner identity while the caller serializes the source's mutation and ownership
lifecycle. These acquire loads do not claim a token or pin a relation. Capture
uses its existing source-reader lease, and terminal retirement still requires
checked descriptor/storage writer admission; active readers or alias borrows
can refuse retirement without losing the source.

| Site | Atomic field | Operation | Order | Purpose |
| --- | --- | --- | --- | --- |
| `batch_payload.c:wl_columnar_batch_payload_token_owned` | `token->state` | `atomic_load_explicit` | acquire | Observe stable committed ownership under the caller's serialized source lifecycle; reject in-flight token transitions |
| `batch_payload.c:wl_columnar_batch_payload_token_owned#2` | `token->owner_bits` | `atomic_load_explicit` | acquire | Validate that the committed credit belongs to the source relation; does not replace checked retirement gates |

### Controlled differential registry reservation trim

The RESERVED-only trim returns admitted metadata slack that was never allocated.
The owner thread claims DOWNSIZING before reading mutable accounting, retains
that claim across a single-CAS retry, and publishes RESERVED after crediting once.
Abort drains an outstanding claim before releasing the image token. This does
not change the COMMITTED-token physical-retirement contract.

| Site | Object | Operation | Order | Purpose |
|---|---|---|---|---|
| `memory_governor.c:wl_columnar_memory_reserved_trim_begin` | token owner | `atomic_load_explicit` | acquire | Match the ownerless reserved token before creating a downsize receipt |
| `memory_governor.c:wl_columnar_memory_reserved_trim_begin#2` | token state | `atomic_load_explicit` | acquire | Require RESERVED without reading mutable token payload |
| `memory_governor.c:wl_columnar_memory_reserved_trim_advance` | token owner | `atomic_load_explicit` | acquire | Revalidate owner authority before claiming the reserved token |
| `memory_governor.c:wl_columnar_memory_reserved_trim_advance#2` | token state | `atomic_compare_exchange_strong_explicit` | acq_rel/acquire | Claim DOWNSIZING before reading or changing mutable token payload |
| `memory_governor.c:wl_columnar_memory_reserved_trim_advance#3` | token state | `atomic_store_explicit` | release | Restore RESERVED after rejecting an invalid target without changing credit |
| `memory_governor.c:wl_columnar_memory_reserved_trim_advance#4` | token state | `atomic_load_explicit` | acquire | Verify DOWNSIZING ownership before credit reduction |
| `memory_governor.c:wl_columnar_memory_reserved_trim_advance#5` | governor reserved bytes | `atomic_load_explicit` | relaxed | Read current aggregate before subtracting the unallocated reservation slack |
| `memory_governor.c:wl_columnar_memory_reserved_trim_advance#6` | governor reserved bytes | `atomic_compare_exchange_strong_explicit` | acq_rel/acquire | Reduce reserved credit with one retryable aggregate CAS |
| `memory_governor.c:wl_columnar_memory_reserved_trim_advance#7` | token state | `atomic_store_explicit` | release | Publish the trimmed token after aggregate credit succeeds |
| `arrangement.c:wl_columnar_arrangement_diff_attempt_prepare` | registry token state | `atomic_load_explicit` | acquire | Validate the old registry accounting before the host publication cutoff |

### Controlled host lease and finite transfer observations

These observations validate existing native-thread and generation-bound leases;
acquire loads do not create a new lifetime pin. The finite ledger unlock
publishes completed counter changes using the platform-selected release operation.

| Source anchor | Object | Atomic operation | Ordering | Synchronization purpose |
| --- | --- | --- | --- | --- |
| `cache.c:wl_columnar_cache_digest_source_valid` | `reader.secondary_owner->state (relation descriptor gate)` | `atomic_load_explicit` | acquire | Validate genuine cache digest descriptor/storage reader holds against live nonzero non-WRITER gate state after snapshot/canonical-owner proof; observation checks an existing lease, never creates a lifetime pin |
| `cache.c:wl_columnar_cache_digest_source_valid#2` | `reader.owner->state (resolved canonical storage gate)` | `atomic_load_explicit` | acquire | Validate genuine cache digest descriptor/storage reader holds against live nonzero non-WRITER gate state after snapshot/canonical-owner proof; observation checks an existing lease, never creates a lifetime pin |
| `eval_stack.c:wl_columnar_eval_stack_prepared_reader_valid` | `reader.secondary_owner->state (relation descriptor gate)` | `atomic_load_explicit` | acquire | Validate actual prepared unary descriptor/storage reader authority after native/snapshot/canonical identity and generation proof; observation checks an existing lease, never creates a lifetime pin |
| `eval_stack.c:wl_columnar_eval_stack_prepared_reader_valid#2` | `reader.owner->state (resolved canonical storage gate)` | `atomic_load_explicit` | acquire | Validate actual prepared unary descriptor/storage reader authority after native/snapshot/canonical identity and generation proof; observation checks an existing lease, never creates a lifetime pin |
| `lftj.c:wl_columnar_lftj_input_held` | `reader.secondary_owner->state (relation descriptor gate)` | `atomic_load_explicit` | acquire | Validate actual LFTJ descriptor/storage reader holds after native/snapshot/canonical-owner proof; observation checks an existing lease, never creates a lifetime pin |
| `lftj.c:wl_columnar_lftj_input_held#2` | `reader.owner->state (resolved canonical storage gate)` | `atomic_load_explicit` | acquire | Validate actual LFTJ descriptor/storage reader holds after native/snapshot/canonical-owner proof; observation checks an existing lease, never creates a lifetime pin |
| `relation.c:wl_columnar_relation_cache_copy_source_valid` | `reader.secondary_owner->state (relation descriptor gate)` | `atomic_load_explicit` | acquire | Validate actual cache scalar-copy descriptor/storage reader holds after native/snapshot/canonical-owner proof; observation checks an existing lease, never creates a lifetime pin |
| `relation.c:wl_columnar_relation_cache_copy_source_valid#2` | `reader.owner->state (resolved canonical storage gate)` | `atomic_load_explicit` | acquire | Validate actual cache scalar-copy descriptor/storage reader holds after native/snapshot/canonical-owner proof; observation checks an existing lease, never creates a lifetime pin |
| `mem_ledger_publication.c:wl_columnar_mem_ledger_publication_transfer_unlock` | `ledger.writer_gate` | `atomic_exchange_explicit` | release (MSVC branch) | Publish completion and drop the actual held finite-transfer ledger writer; neutral exchange is platform-selected release implementation |
| `mem_ledger_publication.c:wl_columnar_mem_ledger_publication_transfer_unlock#2` | `ledger.writer_gate` | `atomic_store_explicit` | release (non-MSVC branch) | Publish completed finite-transfer counter updates before another ledger writer may acquire |
| `relation.c:wl_columnar_relation_empty_source_shape` | `descriptor.storage_alias_borrows` | `atomic_load_explicit` | acquire | Require no storage aliases when classifying the genuine zero-payload self-owned empty source under its real descriptor lease |
| `relation.c:wl_columnar_relation_empty_source_shape#2` | `descriptor.descriptor_reservation.state` | `atomic_load_explicit` | acquire | Require actual COMMITTED descriptor reservation before accepting governed empty-source metadata |
| `relation.c:wl_columnar_relation_empty_source_shape#3` | `descriptor.descriptor_reservation.owner_bits` | `atomic_load_explicit` | acquire | Require descriptor token ownership to name the actual descriptor alongside identity/governor/byte proof |

## Host source inspection admission (#2321)

The source-inspection entry points (`wirelog_session_source_*`,
`wirelog_session_lookup_symbol` and their `wirelog_easy_*` counterparts) add
no lock, atomic or cross-call guarantee. Sessions stay single-owner and
externally serialized; a host that queries and then removes must hold its own
ownership across both calls.

Each call on a built session takes one reservation through
`wl_session_inspection_begin()` (`wirelog/session.c`); an easy session that
is not built, or whose build failed, has none to take. Unlike the ordinary
operation gate, it refuses a nested reservation: while `active_operations` is
nonzero -- which it is for the whole of every insert, remove, step, snapshot
and callback-replacement call, and so for every delta, snapshot, typed-bridge
or extension callback those calls run -- the inspection answers
`WIRELOG_SOURCE_QUERY_BUSY` and the outer operation continues unaffected. A
call made from the thread that is inside a delta callback is refused the same
way before the lock is taken. Controlled sessions are refused as
`WIRELOG_SOURCE_QUERY_UNSUPPORTED` before the admission lock, so no control,
fuel or attempt state moves. An easy session that has not built its inner
session yet has no admission state and no callback that could re-enter it;
its queries read program metadata only.

The scan reads the selected relation's columns without taking its source
gate; it refuses as BUSY when that gate is held, and relies on external
serialization for the rest. `WL_LOG` and destroy rules are unchanged, except
for the source visit below.

A source visit (#2487) runs the host's row callback while it reads the columns,
and the reservation alone would not keep a mutation out: the ordinary operation
gate and the mutation gate admit while other operations are active. After
validation and before its first callback the backend sets `source_visit_active`
in the session's admission state, under the admission mutex, and clears it after
the last (`wl_session_source_visit_enter()`/`_leave()`). While it is set,
`wl_session_operation_begin()` and the mutation gate return `EBUSY`, so step,
snapshot, insert, remove, the typed variants and compound allocation are
refused; delta callback registration and checked destruction are refused by the
reservation itself; beginning cold input and sealing are refused through
`wl_columnar_session_cold_busy()`, and appending to or finishing a cold load has
no load to act on, since a visit does not start while one is pending; and
`wl_session_destroy()` aborts the process instead of waiting forever for a
reservation its own caller holds. The flag belongs to the session, not the
thread, so a callback that visits a second session cannot lift the guard on the
first. An easy session that is not built has no row to visit, so its visit runs
no callback. The window during which the owner contract must hold now includes
callback time. Destroying a session from its delta or snapshot callback is still
unsupported and still waits; only the visit guard turns it into an abort.

## TDD batch channel (#1373)

`wirelog/columnar/tdd_channel.{c,h}` carries the batches that W producer
lanes publish during one TDD round to the single consumer, which is the
coordinator. One mutex, `ch->mu`, guards every mutable field; the
governor, the consumer owner, the lane count and the lane array pointer
never change after `wl_tdd_channel_create` and are read without it.
Producers wait on `cond_space` and the consumer waits on `cond_state`. The
channel has no atomics, so it adds no rows to the audit in section 5.

### Lock order

`ch->mu` is a leaf. No library function of the channel calls the memory
governor, frees memory, or calls back into the caller while it holds
`ch->mu`:

- `wl_tdd_channel_batch_new` admits and commits the descriptor token before
  it takes the mutex.
- `wl_tdd_channel_pump` relabels the token with
  `wl_columnar_memory_transfer` after it releases the mutex.
- Descriptors reclaimed by `wl_tdd_channel_close_lane` are freed after it
  releases the mutex.
- `wl_tdd_channel_discard_all` relabels each token and hands each batch to
  its sink after it releases the mutex.

The test-only `wl_tdd_channel_test_wait`, built under
`WL_TDD_CHANNEL_TEST_HOOKS`, is the exception: it runs its predicate under
`ch->mu` on a stats snapshot, so the predicate must not call into the
channel.

The consumer's adapters in `eval_tdd_channel.c` (spill, read-back,
coalesce and discard) call the governor, the spill store and relation
source gates without holding `ch->mu`, and reach the channel only through
calls that take and drop it, such as `wl_tdd_channel_retire` and
`wl_tdd_channel_stats`. They run on the coordinator's thread. The
evaluation-stop poll that `wl_columnar_eval_tdd_channel_collect` makes
before each pump, until it has cancelled the channel, is made without
`ch->mu` held and takes only the evaluation control's mutex, a leaf held
for the charge alone.

### Who waits on whom

- **A producer blocked in `wl_tdd_channel_reserve`** waits for the
  consumer to take a batch, for another producer to cancel a reservation,
  for an earlier ticket to be admitted, or for `wl_tdd_channel_cancel`.
  The wait on an earlier ticket cannot form a cycle: tickets are served in
  the order they were taken. The reserve does not poll an evaluation stop
  itself; the consumer polls for one before each pump until it has
  cancelled the channel, and cancels the channel on a stop, which returns
  the waiting producer ECANCELED.
- **The consumer blocked in `wl_tdd_channel_pump`** waits for a publish, a
  cancelled reservation, a lane close, or a cancel.
- **Lane close.** Each task wrapper ends its lane with
  `wl_tdd_channel_close_lane`. That call returns an outstanding reservation
  and reclaims every descriptor the producer left unpublished. A producer
  that returns early therefore cannot keep the consumer waiting. If it
  returned 0 with a batch unpublished, the lane records EPROTO, and so does
  the channel unless it already holds an error.

### Admission

Reservations are admitted in ticket order. A reservation is admitted when
the queued plus reserved bytes stay within the capacity, or when no bytes
are queued or reserved at all. A zero-byte reservation is refused, so the
second case means the channel holds no batch and no reservation, and it
lets one batch larger than the capacity through.

Each lane holds at most one reservation (the channel enforces this) and,
because each lane has a single producer thread, at most one ticket at a
time. So a producer that blocks is admitted within the number of batches
queued at that moment plus W - 1 takes. `admission_bound_violations` in
the channel stats counts breaches, and `tests/test_tdd_channel.c` asserts
it stays 0.

No lane has a fixed share of the capacity.

### Completion

`wl_tdd_channel_pump` returns COMPLETE only when all of these hold:

- every lane is closed;
- no batch is queued;
- no bytes are reserved;
- each lane's received count equals its published count.

A momentarily empty FIFO with an open lane keeps the consumer waiting.
After a cancel, pump returns CANCELLED once every lane is closed. The
batches still queued are taken by `wl_tdd_channel_discard_all`, which
allocates nothing.

### Progress

The argument below assumes that each producer's work outside the channel
terminates; the channel cannot bound a producer that never returns to it.
A round has three kinds of wait: a producer waits in
`wl_tdd_channel_reserve` for space, the consumer waits in
`wl_tdd_channel_pump` for a producer, and the coordinator waits on the
workqueue for the round's tasks.

- **P1, pump returns.** With a batch queued, pump returns DATA, or
  CANCELLED once a cancelled round has no open lane and no reservation,
  leaving the batch to `wl_tdd_channel_discard_all`. With none queued but
  bytes reserved, the lane holding the reservation publishes or cancels it
  without waiting on the channel, since a lane holds at most one
  reservation, and `wl_tdd_channel_close_lane` reclaims what a returning
  producer left. With nothing queued or reserved, the head waiter is
  admitted by the empty-channel rule. A task that has not started waits
  only for a workqueue thread, which a running producer holds and frees,
  so every task runs even with fewer threads than lanes, every lane
  closes, and pump reaches COMPLETE or, after a cancel, CANCELLED.
- **P2, the consumer does not wait on producers between pumps.** After a
  take it frees the batch's CHANNEL bytes, checks whether the batch is
  valid and, unless discard mode has begun, whether a lane has failed. It
  then pushes the batch onto the discard list in discard mode, or links it
  onto its list and runs the held cap's pass. Before the next pump, until
  it has cancelled the channel, it polls the evaluation stop, which takes
  only the evaluation control's mutex. The pass spills only published
  batches, on which no producer holds a lease. Its spill writes to the
  coordinator's spill store, which no worker writes to (see below), and
  goes through the governor, whose tokens are atomic, and through memory
  ledgers, whose writer gate is held only for a finite accounting section
  that takes no other lock.
- **P3, admission is bounded.** A producer that blocks is admitted within
  the batches queued at that moment plus W - 1 takes (see Admission).
- **P4, every wait or drain after the dispatch returns.** The join follows
  COMPLETE, when every lane is closed. Every other wait or drain follows a
  cancel (I1 below), after which a blocked reserve returns ECANCELED and a
  task that starts closes its lane without running.
- **P5, staging does not block producers.** The per-relation staging runs
  after the join, when no producer is left.

### Use on the recursive TDD path

`col_eval_stratum_tdd_recursive` creates one channel per stratum, with
one lane per worker, and begins a round per sub-pass. Each worker task
runs inside `tdd_worker_channel_fn`. If the channel is already cancelled
when the task starts, the wrapper closes the task's lane with ECANCELED
without running the subpass; otherwise it runs the subpass and then closes
the lane with the subpass's rc.

The coordinator submits the W tasks behind the closed dispatch gate, opens
the gate with `wl_workqueue_dispatch`, pumps the channel on its own thread
while the workers produce, and joins them at `wl_workqueue_wait_all`.
Before the join the consumer moves each taken batch onto its (worker,
relation) list, or in discard mode onto the coordinator's discard list,
and disposes of no batch. A producer stops touching a delta once it is
published, and the one payload access the consumer makes before the join
is the held cap's spill: after each batch it lists, while the charges of
the RESIDENT batches it holds exceed the held cap and the session has a
spill store, it spills the largest of them with
`wl_columnar_batch_payload_take` on its own thread, before it pumps
again. A batch whose spill fails is marked and not tried again in the
round. The spill does not race the producers that are still running:

- A published delta is a heap relation of its own: the ordinary path
  copies the new rows of the worker's relation into it, and the outbound
  path publishes a frame's private delta once no relation borrows its
  storage. The worker keeps no pointer to it after the publish and holds
  no lease on it: the outbound path releases the source writer it stamps
  the timestamps under before it reserves and publishes.
- take accepts only a relation that owns its storage, is not an alias,
  and holds no memory token that is not its own, and it leaves the
  relation unchanged when it fails.
- What take releases goes back through the governor, whose tokens are
  atomic, and through the relation's memory ledger, whose updates take
  the ledger's writer gate.
- Worker sessions borrow the coordinator's spill store without owning it.
  The join spill and the cold-input paths, which also write to or read
  from a store, need a session that owns its store, has no coordinator
  and has at most one worker, which rules out both the workers and the
  coordinator of a round.

After the join, each exchange stages one relation at a time at the top
of its per-relation loop, on the coordinator's thread: it spills the other
relations' resident batches down to make room, then coalesces that
relation's lists into the delta matrix, reading spilled batches back.
Every producer has been joined by then, so the spill-down races nothing.
A round that fails, before its exchange or during it, disposes of the
batches still on the lists.

The held cap is `WIRELOG_TDD_HELD_BYTES` when that is a positive decimal
integer that fits in 64 bits; otherwise a quarter of an enforcing
governor's budget; otherwise there is none. A batch that cannot be spilled
stays resident and governed.

The channel's capacity is `WIRELOG_TDD_CHANNEL_BYTES` when that is a
positive decimal integer that fits in 64 bits; otherwise an eighth of an
enforcing governor's budget, clamped to [4 MiB, 1 GiB]; otherwise 256 MiB.
A producer whose batch does not fit waits in `wl_tdd_channel_reserve`
until the pump takes batches, and a batch larger than the capacity is
admitted only when no batch is queued or reserved.

A worker error does not cancel the round. The consumer enters discard
mode on any of three triggers: it takes a batch after a lane has closed
with an error; it takes a batch whose relation or worker index is out of
range, which it discards too and which makes it report EPROTO unless it
already holds an error; or a pump reports an error. From then on it keeps
pumping, so producers still make progress, and every batch it takes goes
to the coordinator's discard list, which is disposed after the join. Only
the pump error also cancels the channel while producers run; after a
worker error or an invalid batch the other workers run to their natural
end.

**I1.** From the submit on, every `wl_workqueue_wait_all` or
`wl_workqueue_drain` that waits for a round's tasks is preceded by a pump
that reported the round COMPLETE, by a `wl_tdd_channel_cancel` of its
channel, or by the close of every lane, because a producer may be waiting
for space that only the pump frees. The sites are:

- A failed submit, before any dispatch, closes the lanes whose tasks were
  never queued and cancels the channel; only then does it drain the queued
  tasks, which close their lanes without running.
- After the dispatch the consumer pumps until the round is COMPLETE or,
  once the channel is cancelled, until every lane has closed. A pump error
  cancels the channel and the consumer keeps pumping. The consumer returns
  earlier only on invalid arguments or on a second pump error after its
  own cancel, and the driver cancels the channel on any consumer error
  before the join.
- A failed dispatch or join cancels the channel before the drain. Only a
  NULL queue fails either, and a NULL queue has already failed the submit.
- `wl_columnar_eval_tdd_owner_lifetime_quiesce` cancels its channel before
  it drains if a lane is still open. Session destroy and
  `wl_columnar_session_cleanup_ready_quiescent` call
  `wl_columnar_eval_tdd_channel_cancel_for_teardown`, which does the same
  for the session's channels, before they drain the workqueue.

**Evaluation stop.** Before each pump, until it has cancelled the channel,
the consumer polls the session's evaluation control with
`wl_evaluation_control_charge(control, 0)` while an attempt is active. A
stop it reports, `WL_EVALUATION_CONTROL_CANCELLED` or
`WL_EVALUATION_CONTROL_WORK_LIMIT`, is handled as a pump error: the
channel is cancelled with it, it becomes the channel's error unless the
channel already holds one, and the consumer keeps pumping until every lane
has closed; the round's rc is then chosen as below. Any other result of
the poll, such as the control's sticky accounting EOVERFLOW, does not end
the round. Today no recursive TDD round runs under an evaluation control,
because `col_eval_stratum_tdd` returns ENOTSUP when one is attached; the
poll keeps a stop from leaving a producer blocked in
`wl_tdd_channel_reserve` should that change. The control reports a latched
accounting error ahead of any stop, so once one is latched the poll finds
no stop.

**Error of a round.** After the join, the round's rc is the first worker
rc, in worker order, that is neither 0 nor ECANCELED; otherwise the
channel's error; otherwise the consumer's; otherwise ECANCELED if a worker
saw the cancel. A worker that only saw the cancel records neither its
expression status nor a budget denial on the coordinator. With
`WIRELOG_TDD_STRATUM_PROFILE` set, the stratum's profile line records the
first error the channel recorded as `channel_rc` even when a worker's
error outranks it, and the rounds a cancel took effect in as
`channel_cancelled`.

In owner mode a batch whose retirement is refused stays on the owner
lifetime record's retained list, and the record keeps the channel until
those batches are retired, because a taken batch retires through the
channel that issued it.

## Constructor reservation installation

The operator constructor moves only its exclusively held reservation tokens
into initialized final-address relation tokens. Identity and state checks precede
the callback-free transfer; the source becomes EMPTY before control returns.
Concurrent access to either token remains outside this serialized owner contract.
The payload and memory orders match the shared reservation move operation.

| Source anchor | Object | Atomic operation | Ordering | Synchronization purpose |
| --- | --- | --- | --- | --- |
| `relation.c:wl_columnar_relation_constructor_reservation_move` | `destination->state` | `atomic_load_explicit` | acquire | Require EMPTY or RELEASED final-address destination before moving the exclusive reservation |
| `relation.c:wl_columnar_relation_constructor_reservation_move#2` | `source->state` | `atomic_load_explicit` | acquire | Require RESERVED or COMMITTED source authority before reading its payload |
| `relation.c:wl_columnar_relation_constructor_reservation_move#3` | `destination->owner_bits` | `atomic_store_explicit` | relaxed | Copy exclusive source owner payload before publishing destination state |
| `relation.c:wl_columnar_relation_constructor_reservation_move#4` | `source->owner_bits` | `atomic_load_explicit` | relaxed | Observe owner payload under exclusive token ownership |
| `relation.c:wl_columnar_relation_constructor_reservation_move#5` | `destination->state` | `atomic_store_explicit` | release | Publish the complete moved reservation at its final address |
| `relation.c:wl_columnar_relation_constructor_reservation_move#6` | `source->owner_bits` | `atomic_store_explicit` | relaxed | Clear transferred source owner payload before publishing EMPTY |
| `relation.c:wl_columnar_relation_constructor_reservation_move#7` | `source->state` | `atomic_store_explicit` | release | Publish EMPTY after source payload and ownership have been cleared |

## Scalar-view arena reservation

The coordinator retains a governor reference throughout scalar-view allocation
and serialized arena destruction. Its reservation remains at its final session
address; worker copies exclude it. The allocation callback requires EMPTY,
while the release callback verifies the committed storage owner before freeing
physical storage and returning its exact credit.

| Source anchor | Object | Atomic operation | Ordering | Synchronization purpose |
| --- | --- | --- | --- | --- |
| `session.c:wl_columnar_session_test_committed_metadata_bytes` | `token->state` | `atomic_load_explicit` | acquire | Test-only read authenticates the actual retained RESERVED metadata token under quiescent session ownership; it grants no cleanup or admission authority |
| `session.c:wl_columnar_session_test_pending_source_bytes` | `metadata->state` | `atomic_load_explicit` | acquire | Test-only quiescent inspection authenticates the real retained RESERVED metadata credit; no authority escapes |
| `session.c:wl_columnar_session_test_pending_source_bytes#2` | `image->state` | `atomic_load_explicit` | acquire | Test-only quiescent inspection authenticates the real retained RESERVED image credit; no authority escapes |
| `relation.c:wl_columnar_relation_empty_input_acquire` | `src->storage_alias_borrows` | `atomic_load_explicit` | acquire | Require no storage alias borrows while genuine descriptor and owner readers protect the bare source recipe |
| `session.c:wl_columnar_session_scalar_view_allocate` | `token->state` | `atomic_load_explicit` | acquire | Require the coordinator's final-address arena token to be EMPTY before real governor admission |
| `session.c:wl_columnar_session_scalar_view_release` | `token->state` | `atomic_load_explicit` | acquire | Verify COMMITTED arena authority before physical storage is freed and its credit released |
| `session.c:wl_columnar_session_scalar_view_release#2` | `token->owner_bits` | `atomic_load_explicit` | acquire | Verify that the actual committed reservation names this arena allocation before destruction |

### Generic keyed pending-frame terminal ownership

Generic receipt STATUS, ABORT, RETRY and ACK authenticate the complete issued
key on every no-active-frame call. The32-entry owner sidecar is a redundant
session resource view, never a locator permission. Genuine finish consumes the
mutable frame handle, destroys continuation owners before pending publication,
and maintains reciprocal previous/next links. Raw retry keeps its cross-frame
continuation prepass; the funded target skips that redundant prepass under the
consumed-owner induction, including genuinely deferred publishing destruction.
STATUS never advances a transferred owner; retained-reader failure preserves
its frame, key, list, result and credit until that reader actually releases.

The checked terminal move validates distinct live token addresses, both native
self identities and actual destination/source states. It preserves all seven
atomic operations and memory orders; two redundant plain identity self-stores
are omitted only after those checks in the exclusive callback-free transfer.
The frame remains live until its genuine credit is moved to the initialized
local. Physical frame free precedes local refund and the final governor ref
release. No pointer into the freed frame is read afterward.

| Source anchor | Atomic object | Operation | Order | Ownership purpose |
| --- | --- | --- | --- | --- |
| `eval_stack.c:wl_columnar_eval_stack_cleanup_receipt_reservation_move` | `destination->state` | `atomic_load_explicit` | acquire | Check actual initialized EMPTY/RELEASED destination before transfer |
| `eval_stack.c:wl_columnar_eval_stack_cleanup_receipt_reservation_move#2` | `source->state` | `atomic_load_explicit` | acquire | Check actual RESERVED/COMMITTED source authority while frame remains live |
| `eval_stack.c:wl_columnar_eval_stack_cleanup_receipt_reservation_move#3` | `destination->owner_bits` | `atomic_store_explicit` | relaxed | Copy actual owner to the exclusively owned final-address local token |
| `eval_stack.c:wl_columnar_eval_stack_cleanup_receipt_reservation_move#4` | `source->owner_bits` | `atomic_load_explicit` | relaxed | Read existing committed owner without manufacturing a new pin |
| `eval_stack.c:wl_columnar_eval_stack_cleanup_receipt_reservation_move#5` | `destination->state` | `atomic_store_explicit` | release | Publish transferred reservation state after payload and owner |
| `eval_stack.c:wl_columnar_eval_stack_cleanup_receipt_reservation_move#6` | `source->owner_bits` | `atomic_store_explicit` | relaxed | Clear old frame token owner after transfer |
| `eval_stack.c:wl_columnar_eval_stack_cleanup_receipt_reservation_move#7` | `source->state` | `atomic_store_explicit` | release | Return source to EMPTY before physical frame retirement |

Only the accepted target's terminal result/unary/stack entry disposal and exact
post-free repeated governor claim/credit interiors retain their cooperative
qualifications. Key/native/top/list/geometry/funding checks, token initialization
and move, fixed release fronts, copies, counters and returns remain explicit
source work. External callback bodies retain their existing boundary; engine
dispatch fronts remain counted. Neither qualification promises finite CAS
iterations, arbitrary callback time or hard terminal cleanup latency.


### Batch source-profile native ownership

The private batch source constructor and governed capture preserve final-address
writer and reservation authority. The constructor address alias reads the same
original embedded owner record after each hook; it copies no native token or
validated permission. Both writers are checked before either failure release;
counts and the24-field inert clear follow actual release success.

The23 lexical sites below include mutually exclusive native implementations and
optional test counters. They add no session/worker field or installed API.

| Source anchor | Object | Atomic operation | Ordering | Synchronization purpose |
|---|---|---|---|---|
| `memory_governor.c:wl_columnar_memory_governor_reserve_source_attempt_controlled` | `token.owner_bits` | `atomic_exchange_explicit` | release | Clear the exclusive original reservation owner before source-profile preparation |
| `memory_governor.c:wl_columnar_memory_governor_reserve_source_attempt_controlled#2` | `token.state` | `atomic_exchange_explicit` | release | Publish RELEASED after a genuine no-credit denial or overflow |
| `memory_governor.c:wl_columnar_memory_governor_reserve_source_attempt_controlled#3` | `token.state` | `atomic_exchange_explicit` | release | Publish RESERVED after real credit admission |
| `memory_governor.c:wl_columnar_memory_governor_commit_source_attempt_controlled` | `token.owner_bits` | `atomic_exchange_explicit` | release | Bind the caller-supplied owner tag after the final original cutoff; capture uses its reservation receipt before allocating scratch |
| `memory_governor.c:wl_columnar_memory_governor_commit_source_attempt_controlled#2` | `token.state` | `atomic_exchange_explicit` | release | Publish COMMITTED after the supplied owner tag |
| `relation.c:wl_columnar_relation_batch_validate` | `wl_lease_validations` | `atomic_fetch_add_explicit` | relaxed | Count a real fixed-prefix batch lease validation in the configured test target |
| `relation.c:wl_columnar_relation_batch_nonce_source` | `wl_next_mutation_set_nonce` | `atomic_fetch_add_explicit` | acquire (MSVC branch) | Read the fresh original nonce through the existing neutral exchange-compatible path |
| `relation.c:wl_columnar_relation_batch_nonce_source#2` | `wl_next_mutation_set_nonce` | `atomic_load_explicit` | acquire (non-MSVC branch) | Read the original nonce before a paid source retry round |
| `relation.c:wl_columnar_relation_batch_nonce_source#3` | `wl_next_mutation_set_nonce` | `atomic_compare_exchange_weak_explicit` | relaxed/relaxed (MSVC branch) | Claim one fresh original nonce per paid weak-CAS round |
| `relation.c:wl_columnar_relation_batch_nonce_source#4` | `wl_next_mutation_set_nonce` | `atomic_compare_exchange_strong_explicit` | relaxed/relaxed (non-MSVC branch) | Claim one fresh original nonce per paid strong-CAS round |
| `relation.c:wl_columnar_relation_batch_single_acquire_source` | `relation.descriptor_access.state` | `atomic_compare_exchange_weak_explicit` | acquire/relaxed (MSVC branch) | Acquire the actual original descriptor writer |
| `relation.c:wl_columnar_relation_batch_single_acquire_source#2` | `relation.descriptor_access.state` | `atomic_compare_exchange_strong_explicit` | acquire/relaxed (non-MSVC branch) | Acquire the actual original descriptor writer |
| `relation.c:wl_columnar_relation_batch_single_acquire_source#3` | `relation.source_access.state` | `atomic_compare_exchange_weak_explicit` | acquire/relaxed (MSVC branch) | Acquire the same original storage-owner writer |
| `relation.c:wl_columnar_relation_batch_single_acquire_source#4` | `relation.source_access.state` | `atomic_compare_exchange_strong_explicit` | acquire/relaxed (non-MSVC branch) | Acquire the same original storage-owner writer |
| `relation.c:wl_columnar_relation_batch_single_acquire_source#5` | `wl_lease_validations` | `atomic_fetch_add_explicit` | relaxed | Count the real fresh-constructor lease validation in the configured test target |
| `relation.c:wl_columnar_relation_batch_single_acquire_source#6` | `descriptor writer gate.state` | `atomic_load_explicit` | acquire | Validate the original descriptor before either failure-path writer release |
| `relation.c:wl_columnar_relation_batch_single_acquire_source#7` | `owner writer gate.state` | `atomic_load_explicit` | acquire | Validate the original owner before either failure-path writer release |
| `relation.c:wl_columnar_relation_batch_single_acquire_source#8` | `owner writer gate.state` | `atomic_load_explicit` | acquire | Revalidate owner gate state after its actual release callback |
| `relation.c:wl_columnar_relation_batch_single_acquire_source#9` | `owner writer gate.state` | `atomic_compare_exchange_strong_explicit` | release/relaxed | Release the original owner writer before decrementing its acquired count |
| `relation.c:wl_columnar_relation_batch_single_acquire_source#10` | `descriptor writer gate.state` | `atomic_load_explicit` | acquire | Revalidate descriptor gate state after its actual release callback |
| `relation.c:wl_columnar_relation_batch_single_acquire_source#11` | `descriptor writer gate.state` | `atomic_compare_exchange_strong_explicit` | release/relaxed | Release the original descriptor writer before clearing the original prefix |

### Private scalar-copy construction and independent retirement

The scalar-copy constructor retains its initialized physical prefix and three
real reservations at the final copier address on a forward stop. Fresh192
cleanup turns retire one constructor item or the saved governor reference.
Each admitted token requires a separate121 check before its actual native
refund, so313 progresses one token and312 leaves its native state intact
after consuming192. Physical disposal precedes credit and reference release.
These turns preserve the first result, including successful0, after original
END or a new successor attempt. The source reader remains owned until END.

Selected PREPARE uses real192 wrapper and192 finite native-source admissions
per turn. Shape validation, four individual token checks and column/pointer
checks retain the original native guards and writers. STEP admits256 before
its existing native1 or64 actions, including the saved cleanup-ID zero check
before credit. Generic scalar/managed primitive prices are unchanged.

INSTALL keeps all native state/identity checks after the original final zero
check. The21 sites below move the same descriptor, metadata and retained
reservations, seven operations each. The last four sites establish EMPTY
retirement tokens after a complete same-activation managed-record clear.
This INSTALL repair added no atomic-site exception; the complete current
inventory is listed above.

Original credited restoration uses a known64 counter helper in the owning
governor TU. Its initial observation, expected refresh, release/relaxed CAS
orders and MSVC full barrier match the generic helper. All ordinary fronts and
the first native iteration are counted; only the exact existing original
mandatory-restoration repeated-iteration scope remains. No successor is polled
or charged. This does not qualify other generic refund/capture callers.

Selected SOURCE phase/tail/verdict checkpoints use the saved immutable attempt
ID in every positive and zero `charge_attempt`. Ordinary `charge` and its
mutex/locked body are not aliases or qualified interiors. The inlined ADMITTED
checkpoint retains the original callback, active-ID guard and zero-check order;
original END followed by a live successor cannot debit that successor. All
ordinary getter and native fronts count. This changes no atomic site or memory
order. At the time of that repair, the inventory remained518.

| Source anchor | Object | Atomic operation | Ordering | Synchronization purpose |
|---|---|---|---|---|
| `memory_governor.c:wl_columnar_memory_governor_return_private_bytes` | governor reserved bytes | `atomic_fetch_sub_explicit` | release | Return exclusively owned bytes once while preserving concurrent peer reservations |
| `memory_governor.c:wl_columnar_memory_release_allocation` | reservation owner | `atomic_load_explicit` | acquire | Verify that the transferred escrow belonged to the freed allocation |
| `memory_governor.c:wl_columnar_memory_release_allocation#2` | reservation state | `atomic_load_explicit` | acquire | Match the committed fixed-size reservation before claiming its refund |
| `memory_governor.c:wl_columnar_memory_release_allocation#3` | reservation state | `atomic_store_explicit` | release | Publish RELEASED after the successful claim and aggregate refund |
| `memory_governor.c:wl_columnar_memory_governor_refund_private` | reservation state | `atomic_load_explicit` | relaxed | Check the exclusive token before refund |
| `memory_governor.c:wl_columnar_memory_governor_refund_private#2` | reservation owner | `atomic_load_explicit` | relaxed | Verify the reserved or committed owner |
| `memory_governor.c:wl_columnar_memory_governor_refund_private#3` | reservation state | `atomic_store_explicit` | release | Publish RELEASED after returning the owned bytes |
| `relation.c:wl_columnar_relation_scalar_retirement_writers` | source gate state | `atomic_compare_exchange_strong_explicit` | acquire / relaxed | Acquire one retirement writer only when the gate is idle |
| `relation.c:wl_columnar_relation_scalar_retirement_writers#2` | first gate state | `atomic_store_explicit` | release | Release the first writer after a failed second acquisition |
| `evaluation_control.c:wl_evaluation_control_extrema_replacement_release` | donor references | `atomic_fetch_sub_explicit` | release | Drop the detached donor's creation reference and take final destruction only on the last reference |
| `evaluation_control.c:wl_evaluation_control_extrema_replacement_release#2` | donor references | `atomic_fetch_add_explicit` | acquire | Synchronize the final release before destroying the mutex and allocation |
| `evaluation_control.c:wl_evaluation_control_extrema_replacement_ready` | reserve references | `atomic_fetch_add_explicit` | relaxed | Observe the creation and attachment references before accepting the newborn generation |
| `relation.c:wl_columnar_relation_cache_constructor_build` | `descriptor destination.state` | `atomic_load_explicit` | acquire | Require EMPTY or RELEASED final-address destination before moving the exclusive reservation in the private scalar-copy constructor |
| `relation.c:wl_columnar_relation_cache_constructor_build#2` | `constructor token0.state` | `atomic_load_explicit` | acquire | Require RESERVED or COMMITTED source authority before reading its payload in the private scalar-copy constructor |
| `relation.c:wl_columnar_relation_cache_constructor_build#3` | `descriptor destination.owner_bits` | `atomic_store_explicit` | relaxed | Copy exclusive source owner payload before publishing destination state in the private scalar-copy constructor |
| `relation.c:wl_columnar_relation_cache_constructor_build#4` | `constructor token0.owner_bits` | `atomic_load_explicit` | relaxed | Observe owner payload under exclusive token ownership in the private scalar-copy constructor |
| `relation.c:wl_columnar_relation_cache_constructor_build#5` | `descriptor destination.state` | `atomic_store_explicit` | release | Publish the complete moved reservation at its final address in the private scalar-copy constructor |
| `relation.c:wl_columnar_relation_cache_constructor_build#6` | `constructor token0.owner_bits` | `atomic_store_explicit` | relaxed | Clear transferred source owner payload before publishing EMPTY in the private scalar-copy constructor |
| `relation.c:wl_columnar_relation_cache_constructor_build#7` | `constructor token0.state` | `atomic_store_explicit` | release | Publish EMPTY after source payload and ownership have been cleared in the private scalar-copy constructor |
| `relation.c:wl_columnar_relation_cache_constructor_build#8` | `metadata destination.state` | `atomic_load_explicit` | acquire | Require EMPTY or RELEASED final-address destination before moving the exclusive reservation in the private scalar-copy constructor |
| `relation.c:wl_columnar_relation_cache_constructor_build#9` | `constructor token1.state` | `atomic_load_explicit` | acquire | Require RESERVED or COMMITTED source authority before reading its payload in the private scalar-copy constructor |
| `relation.c:wl_columnar_relation_cache_constructor_build#10` | `metadata destination.owner_bits` | `atomic_store_explicit` | relaxed | Copy exclusive source owner payload before publishing destination state in the private scalar-copy constructor |
| `relation.c:wl_columnar_relation_cache_constructor_build#11` | `constructor token1.owner_bits` | `atomic_load_explicit` | relaxed | Observe owner payload under exclusive token ownership in the private scalar-copy constructor |
| `relation.c:wl_columnar_relation_cache_constructor_build#12` | `metadata destination.state` | `atomic_store_explicit` | release | Publish the complete moved reservation at its final address in the private scalar-copy constructor |
| `relation.c:wl_columnar_relation_cache_constructor_build#13` | `constructor token1.owner_bits` | `atomic_store_explicit` | relaxed | Clear transferred source owner payload before publishing EMPTY in the private scalar-copy constructor |
| `relation.c:wl_columnar_relation_cache_constructor_build#14` | `constructor token1.state` | `atomic_store_explicit` | release | Publish EMPTY after source payload and ownership have been cleared in the private scalar-copy constructor |
| `relation.c:wl_columnar_relation_cache_constructor_build#15` | `retained destination.state` | `atomic_load_explicit` | acquire | Require EMPTY or RELEASED final-address destination before moving the exclusive reservation in the private scalar-copy constructor |
| `relation.c:wl_columnar_relation_cache_constructor_build#16` | `constructor token2.state` | `atomic_load_explicit` | acquire | Require RESERVED or COMMITTED source authority before reading its payload in the private scalar-copy constructor |
| `relation.c:wl_columnar_relation_cache_constructor_build#17` | `retained destination.owner_bits` | `atomic_store_explicit` | relaxed | Copy exclusive source owner payload before publishing destination state in the private scalar-copy constructor |
| `relation.c:wl_columnar_relation_cache_constructor_build#18` | `constructor token2.owner_bits` | `atomic_load_explicit` | relaxed | Observe owner payload under exclusive token ownership in the private scalar-copy constructor |
| `relation.c:wl_columnar_relation_cache_constructor_build#19` | `retained destination.state` | `atomic_store_explicit` | release | Publish the complete moved reservation at its final address in the private scalar-copy constructor |
| `relation.c:wl_columnar_relation_cache_constructor_build#20` | `constructor token2.owner_bits` | `atomic_store_explicit` | relaxed | Clear transferred source owner payload before publishing EMPTY in the private scalar-copy constructor |
| `relation.c:wl_columnar_relation_cache_constructor_build#21` | `constructor token2.state` | `atomic_store_explicit` | release | Publish EMPTY after source payload and ownership have been cleared in the private scalar-copy constructor |


Cache-copy retirement restores one token per turn through the existing
`wl_columnar_memory_reservation_init_funded` atomic site after its complete staged
raw clear. It publishes the retirement header only after all four tokens are
initialized.


### Private financial SOURCE bank

The admission owns the BANK at its final external handle slot. Each private
lane owns its controller attachment and is serialized by the BANK mutex;
rearm additionally holds that controller's mutex. Only this constructor seals
the class marker. Rearm requires inactive state, ref2, the matching private
owner and a verified prior report with no callback or ID borrower. It resets
only the unobservable private financial sequence. Ordinary Normal,
Original and Native BODY IDs remain monotone. A context is noncopy, thread-bound external storage; it is
never an engine permission or a saved callback. The TLS byte is only thread
identity. SOURCE actions return before phase closure and receive no BANK,
context or controller ID. The original owning slot outlives the BANK and
rejects copied/borrowed/self-alias destruction. Workers retain their existing
NULL admission/nonowning fields.

### Generation-bound BEGIN and FINISH results

The two additional release exchanges above belong to separate internal
generation-bound siblings. BEGIN copies its actual newly published ID before
unlocking. FINISH validates owner and expected ID under one mutex, copies all
seven report fields before unlocking and clears only its matching active ID.
An already-ended generation returns the original report; a different generation
neither polls cancellation nor exchanges an ID or exposes a report. Callers
retain controller/owner storage and drain workers. These transitions grant no
session/native mutation authority and do not expand exact-nine qualification.
The genuine thread tests use condition-variable handshakes to order all three
outcomes; elapsed time is only the existing test watchdog.


### Explicit lexical financial phase lifecycle

Fresh initialization occurs before pointer publication. Published updates
retain their actual controller/BANK locks and saved-generation checks. No
reference observation grants resource access. The exact inventory has584
sites, including the following financial lifecycle observations. Obsolete
scalar-capture anchors are removed because that earlier handoff no longer
performs those atomic operations.

| `compound_arena.c:wl_arena_compound_arena_gc_hold_release_step_owned` | `expected_arena->gc_hold_count` | `atomic_compare_exchange_strong_explicit` | release / relaxed | Attempt one hold-count decrement, then one owed lifetime-reference decrement; a partial receipt retains ownership and the real current-session owner prevents final destruction |
| `compound_arena.c:wl_arena_compound_arena_gc_hold_release_step_owned#2` | `expected_arena->lifetime_state` | `atomic_compare_exchange_strong_explicit` | acq_rel / acquire | Attempt one hold-count decrement, then one owed lifetime-reference decrement; a partial receipt retains ownership and the real current-session owner prevents final destruction |
| `compound_arena.c:wl_arena_compound_arena_gc_epoch_step_owned` | `arena->access_gate` | `atomic_compare_exchange_strong_explicit` | acquire / relaxed | Attempt the actual exclusive GC writer gate once; journal successful ownership across retained scan turns |
| `relation.c:wl_columnar_relation_batch_capture_mode` | `capture.credit.owner_bits` | `atomic_init` | initialization | Initialize the final-address scratch reservation owner before any admission |
| `relation.c:wl_columnar_relation_batch_capture_mode#2` | `capture.credit.state` | `atomic_init` | initialization | Initialize the final-address scratch reservation to EMPTY before any admission |
| `relation.c:wl_columnar_relation_row_debt_retire_one` | `credit->state` | `atomic_load_explicit` | acquire | Observe the original capture credit state and owner before one finite rollback or release; keep retained progress distinct from physical free |
| `relation.c:wl_columnar_relation_row_debt_retire_one#2` | `credit->owner_bits` | `atomic_load_explicit` | acquire | Observe the original capture credit state and owner before one finite rollback or release; keep retained progress distinct from physical free |
| `evaluation_control.c:wl_evaluation_control_retain_try` | `control->references` | `atomic_fetch_add_explicit` | relaxed | Observe the live reference count and attempt one additional reference; contention acquires none and does not change the attempt |
| `evaluation_control.c:wl_evaluation_control_retain_try#2` | `control->references` | `atomic_compare_exchange_strong_explicit` | relaxed / relaxed | Observe the live reference count and attempt one additional reference; contention acquires none and does not change the attempt |
| `evaluation_control.c:wl_evaluation_control_attached_birth_try` | `wl_next_evaluation_control_identity` | `atomic_load_explicit` | relaxed | Claim a fresh immutable identity once, then initialize actual creation and attachment references, cancellation and inactive attempt before BEGIN and publication |
| `evaluation_control.c:wl_evaluation_control_attached_birth_try#2` | `wl_next_evaluation_control_identity` | `atomic_compare_exchange_strong_explicit` | relaxed / relaxed | Claim a fresh immutable identity once, then initialize actual creation and attachment references, cancellation and inactive attempt before BEGIN and publication |
| `evaluation_control.c:wl_evaluation_control_attached_birth_try#3` | `control->references` | `atomic_init` | initialization | Claim a fresh immutable identity once, then initialize actual creation and attachment references, cancellation and inactive attempt before BEGIN and publication |
| `evaluation_control.c:wl_evaluation_control_attached_birth_try#4` | `control->cancelled` | `atomic_init` | initialization | Claim a fresh immutable identity once, then initialize actual creation and attachment references, cancellation and inactive attempt before BEGIN and publication |
| `evaluation_control.c:wl_evaluation_control_attached_birth_try#5` | `control->active_attempt_id` | `atomic_init` | initialization | Claim a fresh immutable identity once, then initialize actual creation and attachment references, cancellation and inactive attempt before BEGIN and publication |
| `evaluation_control.c:wl_evaluation_control_lexical_finance_fresh_birth_try` | `wl_next_evaluation_control_identity` | `atomic_load_explicit` | relaxed | Claim one unique identity and initialize the actual first positive financial Source generation on a fresh unpublished allocation; no existing owner, report or cancellation is reset and pointer publication remains the caller synchronization contract |
| `evaluation_control.c:wl_evaluation_control_lexical_finance_fresh_birth_try#2` | `wl_next_evaluation_control_identity` | `atomic_compare_exchange_strong_explicit` | relaxed / relaxed | Claim one unique identity and initialize the actual first positive financial Source generation on a fresh unpublished allocation; no existing owner, report or cancellation is reset and pointer publication remains the caller synchronization contract |
| `evaluation_control.c:wl_evaluation_control_lexical_finance_fresh_birth_try#3` | `control->references` | `atomic_init` | initialization | Claim one unique identity and initialize the actual first positive financial Source generation on a fresh unpublished allocation; no existing owner, report or cancellation is reset and pointer publication remains the caller synchronization contract |
| `evaluation_control.c:wl_evaluation_control_lexical_finance_fresh_birth_try#4` | `control->cancelled` | `atomic_init` | initialization | Claim one unique identity and initialize the actual first positive financial Source generation on a fresh unpublished allocation; no existing owner, report or cancellation is reset and pointer publication remains the caller synchronization contract |
| `evaluation_control.c:wl_evaluation_control_lexical_finance_fresh_birth_try#5` | `control->active_attempt_id` | `atomic_init` | initialization | Claim one unique identity and initialize the actual first positive financial Source generation on a fresh unpublished allocation; no existing owner, report or cancellation is reset and pointer publication remains the caller synchronization contract |
| `evaluation_control.c:wl_evaluation_control_lexical_finance_finish_parent` | `control->references` | `atomic_fetch_add_explicit` | relaxed | Under the controller mutex require the actual creation and attachment references before the saved-generation financial checkpoint; refusal preserves the owner and report |
| `evaluation_control.c:wl_evaluation_control_lexical_finance_finish_parent#2` | `control->active_attempt_id` | `atomic_exchange_explicit` | release | Publish the actual completed financial generation after its final checkpoint and report; retain both references and attachment for a genuine rebegin or later disposal |
| `evaluation_control.c:wl_evaluation_control_lexical_finance_seal` | `control->references` | `atomic_load_explicit` | relaxed | Read the reference count under the controller mutex before dropping the issuer's attachment and creation references. Any additional reference survives. |
| `evaluation_control.c:wl_evaluation_control_lexical_finance_seal#2` | `control->active_attempt_id` | `atomic_exchange_explicit` | release | Publish the completed report and the inactive generation before detaching the private financier. |
| `evaluation_control.c:wl_evaluation_control_lexical_finance_seal#3` | `control->cancelled` | `atomic_load_explicit` | relaxed | Sample the sticky request before choosing whether the exclusive issuer can reuse the same allocation. The completed report records the stop already observed by its paid attempt. |
| `evaluation_control.c:wl_evaluation_control_lexical_finance_retire_status` | `control->references` | `atomic_fetch_add_explicit` | relaxed | Under the controller mutex require the actual exclusive unexposed creation and attachment pair before final financial completion and both physical releases |
| `evaluation_control.c:wl_evaluation_control_lexical_finance_retire_status#2` | `control->active_attempt_id` | `atomic_exchange_explicit` | release | Publish the saved generation's real completed report and inactive identity before clearing its owner and dropping the private pair; copied report survives physical free |
| `evaluation_control.c:wl_evaluation_control_lexical_finance_prove_locked` | `control->references` | `atomic_fetch_add_explicit` | relaxed | Under the actual controller mutex verify exclusive two-reference ownership and saved active or completed generation; neutral reads grant no Native authority |
| `evaluation_control.c:wl_evaluation_control_lexical_finance_prove_locked#2` | `control->active_attempt_id` | `atomic_fetch_add_explicit` | relaxed | Under the actual controller mutex verify exclusive two-reference ownership and saved active or completed generation; neutral reads grant no Native authority |
| `evaluation_control.c:wl_evaluation_control_lexical_finance_close_checked` | `control->active_attempt_id` | `atomic_exchange_explicit` | release | Publish inactive identity only for the authenticated active financial generation after its genuine final checkpoint and completed report |
| `evaluation_control.c:wl_evaluation_control_source_bank_finish_observed_constructor_phase` | `control->references` | `atomic_fetch_add_explicit` | relaxed | Under the actual BANK and controller locks verify exclusive two-reference financial ownership before the final checkpoint; no Native access follows from this count |
| `evaluation_control.c:wl_evaluation_control_source_bank_finish_observed_constructor_phase#2` | `control->active_attempt_id` | `atomic_exchange_explicit` | release | Publish actual constructor financial completion under the same controller lock as checkpoint and report readback; verify the exchanged saved generation before lane reuse |
| `evaluation_control.c:wl_evaluation_control_source_final_test_closed` | `control->references` | `atomic_fetch_add_explicit` | relaxed | Test-only neutral read under BANK and controller locks requires the genuine quiescent private owner pair before and after an explicit real cancellation reset; no controller loan or Native permission |
| `evaluation_control.c:wl_evaluation_control_source_final_test_closed#2` | `control->cancelled` | `atomic_fetch_add_explicit` | relaxed | Test-only neutral read verifies the injected cancellation before reset and its removal afterward while completed report, owner, generation and accounting remain unchanged |
| `evaluation_control.c:wl_evaluation_control_test_source_early_report` | `control->references` | `atomic_fetch_add_explicit` | relaxed | Test-only neutral observation under BANK and control locks requires the canonical inactive two-reference financial owner before copying its genuine completed report; no state mutation, cancellation poll or handle loan |
| `evaluation_control.c:wl_evaluation_control_source_bank_begin_checkpoint` | `control->active_attempt_id` | `atomic_exchange_explicit` | release | Publish the actual sealed private BANK generation before its same-lock zero observation; retain begun-and-stopped ownership until genuine FINISH/report, without a controller loan or Native permission |
| `evaluation_control.c:wl_evaluation_control_lexical_finance_checkpoint_parent` | `control->references` | `atomic_fetch_add_explicit` | relaxed | Under the actual mutex require the exclusive creation and attachment pair before the same-lock financial checkpoint; no report, release or Native permission |
| `relation.c:wl_columnar_session_seed_credit_end` | `token->state` | `atomic_load_explicit` | acquire | Observe the actual private seed token state after physical storage retirement; distinguish empty/released, reserved rollback and committed release before starting its real retirement receipt |
| `relation.c:wl_columnar_session_seed_credit_end#2` | `token->owner_bits` | `atomic_load_explicit` | acquire | Capture the actual committed owner address for the real retirement receipt without dereferencing the already retired physical owner; reserved tokens use no owner |
| `relation.c:wl_columnar_session_seed_reserve_cleanup_step` | `r->retained_reservation.state` | `atomic_load_explicit` | acquire | Observe a real REPLACING retained token before beginning the private resize refund; an already live refund follows its own receipt to DONE even after token state changes |
| `relation.c:wl_columnar_session_seed_test_base_geometry` | `r->retained_reservation.state` | `atomic_load_explicit` | acquire | Read-only test observation requires the actual bound unpublished private base token to be COMMITTED before reporting allocation geometry; no source, native or publication authority is granted |
| `relation.c:wl_columnar_session_seed_test_base_geometry#2` | `r->retained_reservation.owner_bits` | `atomic_load_explicit` | acquire | Read-only test observation verifies the actual retained token owner is the bound private base descriptor before reporting its bytes; the caller still must obey actor serialization and lifetime |
| `relation.c:wl_columnar_session_seed_test_admission` | `token->state` | `atomic_load_explicit` | acquire | Read-only test observation verifies the actual denied seed admission leaves its selected real token empty/released, or preserves the committed old growth token; this observation grants no source, native or cleanup permission |
| `relation.c:wl_columnar_session_seed_test_admission#2` | `token->owner_bits` | `atomic_load_explicit` | acquire | Read-only test observation captures the actual selected token owner after DENIED status so tests can distinguish released staging from the still-owned old growth image before real cleanup |
| `relation.c:wl_columnar_session_seed_compact_final_step` | `r->retained_reservation.owner_bits` | `atomic_load_explicit` | acquire | Verify the actual private selected payload token owner, including owner zero for a genuine zero-payload EMPTY token, before compaction can mutate storage |
| `relation.c:wl_columnar_session_seed_compact_final_step#2` | `r->retained_reservation.state` | `atomic_load_explicit` | acquire | Verify real EMPTY/no-claim zero payload or COMMITTED/compatible GROWTH state in addition to actual private ownership, geometry and quiescent source gates; state alone grants no Native access |
| `relation.c:wl_columnar_session_seed_compact_final_step#3` | `r->retained_reservation.state` | `atomic_load_explicit` | acquire | Observe an existing replacement before a shape skip so an actual live GROWTH claim reaches bounded refund rather than being hidden by ready success |
| `relation.c:wl_columnar_session_seed_compact_final_step#4` | `r->retained_reservation.state` | `atomic_load_explicit` | acquire | Reuse only the actual matching GROWTH overlap on raw EAGAIN retry; validate its real kind and incoming bytes instead of refunding and reserving another claim |
| `relation.c:wl_columnar_session_seed_compact_cleanup` | `r->retained_reservation.state` | `atomic_load_explicit` | acquire | Select real unpublished growth refund only after its staged physical prefix is freed; an already live refund follows its actual receipt until DONE even after token state changes |
| `relation.c:wl_columnar_session_seed_test_compact_view` | `q->target->retained_reservation.state` | `atomic_load_explicit` | acquire | Privileged read-only test observation of the actual still-owned selected token; skip taken or already-retiring descriptors and grant no Source or cleanup authority |
| `relation.c:wl_columnar_session_seed_test_compact_view#2` | `q->target->retained_reservation.owner_bits` | `atomic_load_explicit` | acquire | Observe actual committed owner bits for real gate/alias negative tests; this telemetry neither transfers result ownership nor establishes Native permission |

| `relation.c:wl_columnar_relation_radix_workspace_attempt_end_step` | `w->admission.state` | `atomic_load_explicit` | acquire | After actual scratch frees, discover the initialized canonical workspace token's real RESERVED state even if Original stopped after reserve but before verdict publication; select actual rollback receipt without reading old source or granting Native access |
| `relation.c:wl_columnar_relation_radix_workspace_attempt_test_view` | `a->workspace.admission.state` | `atomic_load_explicit` | acquire | Read-only observation of the actually initialized canonical workspace token; an uninitialized slot reports a sentinel and grants no ownership or source permission |

### Observed parent terminal reservation transfer

The authenticated final-address terminal receipt outlives the transaction header.
REGISTER checks its historical token is inert before initialization; after all
array storage is retired, METADATA_MOVE transfers the actual header reservation
without releasing credit. TX_FREE clears header borrowers before physical free.
CREDIT subsequently returns only the moved reservation's own credit. Both reads
occur under the proved terminal creator and session admission; neither read is
permission to free storage or observe a different operation's token.

| Source anchor | Object | Atomic operation | Ordering | Synchronization purpose |
| --- | --- | --- | --- | --- |
| `session.c:wl_columnar_session_terminal_action` | `o->terminal_credit.state` | `atomic_load_explicit` | acquire | Require the retained final-address destination token to be EMPTY or RELEASED before initialization |
| `session.c:wl_columnar_session_terminal_action#2` | `tx->metadata_credit.state` | `atomic_load_explicit` | acquire | Distinguish actual RESERVED and COMMITTED header credit before moving its address-bound obligation; refund follows physical header free |


### Admission-private financial pairs

Only the K3 reserve constructor seals a controller to its permanent
admission slot. Each pair has two creation and two attachment references.
Core publishes one member at a time. The dormant member never enters a
callback or a worker. For recovery, the synchronous host returns its
lexical record and all financial borrows before rotation. For the emergency
slot the checked ACK take or zero-only completion has retired the saved ID.
The admission excludes concurrent operations. A live generation, retained
reference or mismatch prevents a rotation. The admission's exclusive operation
covers both sealed members from synchronous FINISH through the swap.
Only the retired member's attempt counter and sticky request change.
No worker, public accessor or separate owner can read that private counter.
The prior completion stays intact. Quiescence and reference checks alone
would not support doing this with a caller-visible control.
The active slot address outlives both members, including
partial construction rollback. Only the private attempt sequence restarts.
The completed report survives until another real FINISH on that member.

| Source anchor | Object | Atomic operation | Ordering | Synchronization purpose |
| --- | --- | --- | --- | --- |
| `evaluation_control.c:wl_evaluation_control_k3_exclusive` | `control->active_attempt_id` | `atomic_load_explicit` | acquire | Check the inactive publication before either sealed member changes role. |
| `evaluation_control.c:wl_evaluation_control_k3_exclusive#2` | `control->references` | `atomic_load_explicit` | acquire | Verify creation and attachment are the only references before private rearm. MSVC uses a neutral Interlocked comparison. |
| `evaluation_control.c:wl_evaluation_control_k3_reserve_rotate` | `old->cancelled` | `atomic_exchange_explicit` | relaxed | Clear the retired generation's sticky request only under the private seal, admission exclusion and ref2 proof. |

### Exact completed private-financier generation reuse

A retained Normal financial allocation may renew only after its actual owner,
allocation identity and completed generation agree under the same mutex. Both
real references remain owned, and its caller proves all Native borrowers have
returned. The transition preserves the last completed report and monotone
attempt counter; it does not inherit the sealed BANK class's rearm exception.

| Source anchor | Object | Atomic operation | Ordering | Synchronization purpose |
| --- | --- | --- | --- | --- |
| `evaluation_control.c:wl_evaluation_control_private_financier_rebegin_mode` | `control->active_attempt_id` | `atomic_load_explicit` | acquire | Require no actual active publication before renewing the exact owned completed financial generation |
| `evaluation_control.c:wl_evaluation_control_private_financier_rebegin_mode#2` | `control->references` | `atomic_load_explicit` | acquire | Require the actual private creation and attachment pair before any configure or cancellation reset |
| `evaluation_control.c:wl_evaluation_control_private_financier_rebegin_mode#3` | `control->cancelled` | `atomic_exchange_explicit` | relaxed | Clear sticky cancellation only after the exact owned inactive generation and private lifetime have been proved |
| `evaluation_control.c:wl_evaluation_control_private_financier_parked_limit` | `control->active_attempt_id` | `atomic_load_explicit` | acquire | Read-only proof that the exact owned completed financial generation has no active publication before callback-free adoption |
| `evaluation_control.c:wl_evaluation_control_private_financier_parked_limit#2` | `control->references` | `atomic_load_explicit` | acquire | Require the actual creation and attachment pair without retaining, renewing or changing financial state |

### Financial completion publication

| Anchor (`file:function[#N]`) | Field | Op | Order | Justification |
|---|---|---|---|---|
| `evaluation_control.c:wl_evaluation_control_financier_publish_inactive` | `control->active_attempt_id` | `atomic_store_explicit` | release | Publish inactive only after the actual matching completion report is durable under its owning financial exclusion (controller mutex for Normal, validated BANK-only exclusion for issued Source); MSVC uses the exact-width InterlockedExchange64 with equivalent or stronger ordering and the existing uint64 width/alignment assertions |

| `evaluation_control.c:wl_evaluation_control_construction_error_finish_commit` | `control->active_attempt_id` | `atomic_store_explicit` | release | Publish the actual positive constructor completion after the matching Normal owner/generation report under its mutex; the inline MSVC exact-width exchange provides equivalent or stronger ordering |

### Sealed metadata startup and first-check refusal

The admitted BANK lane holds its mutex while one controller critical section
proves the actual Source class, owner, creation/attachment reference pair,
quiescence and prior verified report. Only that sealed class may reset its
private counter during BANK startup. K3 pair rotation uses the separate admission seal. Real BEGIN publishes the complete active generation before
the actual locked zero check. Cancellation stays sticky. A refused initial
check completes the actual seven-field report and publishes inactive before
unlocking; no automatic context or positive coupon was published. Normal and
Original controllers do not acquire this private rearm exception. The shared
inactive publisher above has the same locked single-writer/report-before-release
contract for this Source lane. These are ordinary counted financial operations;
this synchronization audit does not certify their Source/cap bounds.

| Source anchor | Object | Atomic operation | Ordering | Synchronization purpose |
| --- | --- | --- | --- | --- |
| `evaluation_control.c:wl_evaluation_control_source_metadata_start` | `control->references` | `atomic_fetch_add_explicit` | acquire | MSVC neutral read proves the actual Source creation and attachment pair before any private counter reset under BANK and controller locks |
| `evaluation_control.c:wl_evaluation_control_source_metadata_start#2` | `control->references` | `atomic_load_explicit` | acquire | C11 read proves the actual Source creation and attachment pair before any private counter reset under BANK and controller locks |
| `evaluation_control.c:wl_evaluation_control_source_metadata_start#3` | `control->active_attempt_id` | `atomic_exchange_explicit` | release | Publish the actual begun Source generation after its state is initialized, before the same-lock initial zero; no controller or id is loaned to Native work |

### Issued Source entry under BANK exclusion

The new private issued entry accepts only the actual live admission-owned
BANK and fresh disjoint automatic context. It keeps BANK locked for class,
owner, ref2, inactive, capacity and verified-lineage checks, real BEGIN and
first zero. All non-atomic access to these private controllers is funneled
through BANK; ordinary unlocked callbacks retain context/running/callback
markers and cannot loan a controller. Their after-action cancellation may
run unlocked but touches only the atomic cancelled field. Generic controller
and checked BANK methods retain their own locks and report readbacks. No
Normal/Original controller acquires this specialization.

On initial cancellation the seven actual completion fields follow directly
from exclusive fresh initialization and the actual cancel observation. The
private entry stores that complete report before release-publishing inactive;
no callback or non-atomic writer intervenes. Existing report APIs still read
all seven stored fields, and generic verification is unchanged. The Source
context is published only on a true initial success and is never loaned to
Native/user code. Session integration and Source/cap proofs are separate.

| Source anchor | Object | Atomic operation | Ordering | Synchronization purpose |
| --- | --- | --- | --- | --- |
| `evaluation_control.c:wl_evaluation_control_source_metadata_enter_observed` | `control->references` | `atomic_load_explicit` | acquire | Read the actual private Source creation/attachment pair under BANK exclusion before any counter reset; MSVC uses exact-width InterlockedCompareExchange64 with acquire-or-stronger ordering |
| `evaluation_control.c:wl_evaluation_control_source_metadata_enter_observed#2` | `control->active_attempt_id` | `atomic_store_explicit` | release | Publish the actual initialized issued Source generation; MSVC exact-width InterlockedExchange64 supplies equivalent or stronger ordering |
| `evaluation_control.c:wl_evaluation_control_source_metadata_enter_observed#3` | `control->cancelled` | `atomic_fetch_add_explicit` | relaxed | Observe actual sticky cancellation for the fresh zero-work check; MSVC uses exact-width InterlockedExchangeAdd64 without a non-atomic read |
| `evaluation_control.c:wl_evaluation_control_source_metadata_enter_observed#4` | `control->active_attempt_id` | `atomic_store_explicit` | release | Publish actual inactive after the exclusive issued initial-cancel report writes under BANK; MSVC uses the same exact-width InterlockedExchange64 field and equivalent-or-stronger ordering |

The fixed CLOSE entry uses the same BANK-exclusive Source ownership contract
on the actual CLOSE lane. It neither relabels an OP context nor changes generic
Normal/Original controller synchronization. Its continuation authenticates that
exact lane/context association until actual FINISH/report settlement.

| Source anchor | Object | Atomic operation | Ordering | Synchronization purpose |
| --- | --- | --- | --- | --- |
| `evaluation_control.c:wl_evaluation_control_source_metadata_enter_close_owned` | `control->references` | `atomic_load_explicit` | acquire | Prove the actual private CLOSE creation/attachment pair under BANK exclusion; MSVC uses exact-width InterlockedCompareExchange64 |
| `evaluation_control.c:wl_evaluation_control_source_metadata_enter_close_owned#2` | `control->active_attempt_id` | `atomic_store_explicit` | release | Publish the actual fixed CLOSE Source generation after exclusive initialization; MSVC uses exact-width InterlockedExchange64 |
| `evaluation_control.c:wl_evaluation_control_source_metadata_enter_close_owned#3` | `control->cancelled` | `atomic_fetch_add_explicit` | relaxed | Observe actual sticky CLOSE cancellation at its first zero; MSVC uses exact-width InterlockedExchangeAdd64 |
| `evaluation_control.c:wl_evaluation_control_source_metadata_enter_close_owned#4` | `control->active_attempt_id` | `atomic_store_explicit` | release | Publish actual inactive after the complete seven-field CLOSE cancellation report; MSVC uses exact-width InterlockedExchange64 |


### Scoped fixed ordinary observation generation

The private ordinary STEP observation family retains its real OP generation
through same-frame polls. OPEN performs real first0/fixed10/post10zero before
publishing context. Poll and END admit no additional work; a financial stop
settles the exact seven-field report and invalidates that owner once. The
private lane class rejects generic metadata continuations that try to adopt
this context. No mutex spans backend work, and no controller/id is loaned to
Native work. Caller/issuer/return and monetary qualification remains separate.

The additive retained family has a separate closed STANDBY invariant. Only
checked `source_standby_prepare_owned` enters STANDBY with an actual active
uncharged generation, no context, no callback, no verified report and zero
accounting error. Its zero observer preserves those facts or leaves STANDBY for
STOPPED. Ordinary attach leaves it for FRAME and charges its actual ten;
`source_metadata_attach_retained_owned` instead performs a saved-generation zero
and leaves it for METADATA without that charge. Full retained metadata entry
requires QUIESCENT, and its continuations independently prove the live tuple
before positive work and leave METADATA for FINISH_PENDING. Handoff leaves
STANDBY/STOPPED for a real FINISH report, then ACK reaches QUIESCENT. None of
these transitions writes the closed uncharged extent while remaining STANDBY.

All legacy issuer/rearm funnels, BANK destruction and named configuration,
owner, report and counter fault mutators require QUIESCENT before changing those
facts. The live retained rejection fixture changes only the required runtime
class/owner/ref/saved-id/current-id/control guards under external serialization
and restores them before returning; it never corrupts projected extent or
context invariants. No API exports a BANK control/owner/id funding tuple.
Atomic cancellation is permitted and every attach observes it under the same
BANK lock before publishing its exact automatic context. Birth-slot identity,
class, owner, ref2, variant and actual saved/current generation remain runtime
checks in the zero-only conversion; the closed invariant is not Native authority.

| Source anchor | Object | Atomic operation | Ordering | Rationale |
|---|---|---|---|---|
| `evaluation_control.c:wl_evaluation_control_source_metadata_park_locked` | `control->active_attempt_id` | `atomic_store_explicit` | release | Publish the next fixed BANK generation before its zero observation and stable context publication |
| `evaluation_control.c:wl_evaluation_control_source_observation_open_from` | `control->references` | `atomic_load_explicit` | acquire | Prove the actual private creation/attachment pair before first0; MSVC uses exact-width InterlockedCompareExchange64 |
| `evaluation_control.c:wl_evaluation_control_source_observation_open_from#2` | `control->active_attempt_id` | `atomic_store_explicit` | release | Publish the actual OP observation generation before its real first check; MSVC uses exact-width InterlockedExchange64 |
| `evaluation_control.c:wl_evaluation_control_source_rearm_join_parent` | `control->cancelled` | `atomic_exchange_explicit` | relaxed | Clear the settled JOIN parent cancellation under its control mutex after validating its private owner, quiescent generation and frozen cancellation report |
| `evaluation_control.c:wl_evaluation_control_source_retained_lock` | `control->references` | `atomic_load_explicit` | acquire | Authenticate the birth-slot-owned BANK and its actual private creation/attachment pair before a retained financial transition; no controller or generation is loaned |
| `evaluation_control.c:wl_evaluation_control_source_standby_prepare_owned` | `control->active_attempt_id` | `atomic_store_explicit` | release | Publish the genuine uncharged standby generation under BANK exclusion before its first cancellation observation; report ACK precedes reuse |
| `evaluation_control.c:wl_evaluation_control_source_metadata_enter_retained_owned` | `control->active_attempt_id` | `atomic_store_explicit` | release | Publish the actual retained metadata generation after initialization and before its initial zero; a refused zero retains its real active owner without an automatic context |
| `evaluation_control.c:wl_evaluation_control_source_retained_metadata_valid` | `control->references` | `atomic_load_explicit` | acquire | Reauthenticate the actual private creation and attachment pair before a retained metadata continuation or owned-error settlement; legacy contexts cannot consume this family |
| `evaluation_control.c:wl_evaluation_control_source_standby_observe_owned` | `control->references` | `atomic_load_explicit` | acquire | Recheck the actual private creation/attachment pair on every zero-only observation; the closed STANDBY invariant cannot substitute for this reference check |
| `evaluation_control.c:wl_evaluation_control_source_standby_observe_owned#2` | `control->active_attempt_id` | `atomic_load_explicit` | acquire | Read the actual aligned64-bit published generation before its zero; MSVC uses exact-width InterlockedCompareExchange64 with acquire-or-stronger ordering, and the saved-id comparison rejects inactive0 |
| `evaluation_control.c:wl_evaluation_control_source_metadata_attach_retained_owned` | `control->references` | `atomic_load_explicit` | acquire | Recheck the private creation and attachment pair before converting the genuine uncharged standby generation into its metadata family; the closed extent invariant does not replace this guard |
| `evaluation_control.c:wl_evaluation_control_source_metadata_attach_retained_owned#2` | `control->active_attempt_id` | `atomic_load_explicit` | acquire | Acquire the actual aligned64-bit saved generation before the same-lock metadata zero and context publication; MSVC uses exact-width InterlockedCompareExchange64 |
| `evaluation_control.c:wl_evaluation_control_source_financial_progress_owned` | `control->references` | `atomic_load_explicit` | acquire | Reauthenticate the private creation and attachment pair on each persistent financial packet before report build, publication, readback or ACK |
| `evaluation_control.c:wl_evaluation_control_source_financial_progress_owned#2` | `control->active_attempt_id` | `atomic_load_explicit` | acquire | Prove the actual saved generation is active1 during frozen BUILD or inactive0 during published readback and ACK; MSVC uses the exact-width Interlocked compare-exchange |
| `evaluation_control.c:wl_evaluation_control_test_source_retained_rejection` | `control->active_attempt_id` | `atomic_exchange_explicit` | release | Externally serialized named test fixture changes only a required runtime guard to prove current-generation refusal; it exports no control and never changes invariant-owned extent/context/report fields |
| `evaluation_control.c:wl_evaluation_control_test_source_retained_rejection#2` | `control->active_attempt_id` | `atomic_exchange_explicit` | release | Restore the actual pre-fixture generation after the real observer refusal, before exposing the BANK to another operation |
| `evaluation_control.c:wl_observation_meter_ready` | `wl_observation_meter_claimed` | `atomic_compare_exchange_strong` | seq_cst | Measurement-only interval meter (#2370), compiled only with `-Dwirelog_observation_meter=true`: the first recording thread claims the counter and report table; every other thread skips recording |


### Inactive finite managed-merge acknowledgement

The additive owned ACK validates genuinely started retirement tokens while the
complete merge remains intact and private. Never-started retirement payloads
are not atomic-loaded. Actual EMPTY or RELEASED state and acknowledged receipt
headers are prerequisites; RELEASED history may retain nonzero owner bits and
stale governor pointers, which are never followed. The parent must exclude all
concurrent/stale target access and every raw entry/reset/free until the external
progress and final report/Source/prepaid Native acknowledgement are discharged.
An address token alone does not prove that private ownership.

After validation, ordinary clear packets stop before every inline atomic span.
Each typed scalar initialization is a separate packet, under that same genuine
exclusive quiescence, for both previously initialized terminal and unused
atomic storage. It creates no reservation identity, governor reference or live
credit. Later addresses derive solely from exact member lineage and external
cursors, never partially cleared target fields. Atomic semantic zero is the
portable postcondition; ordinary bytes are checked separately. These four
sites do not certify complete Native caller/ABI/Source packet bounds or activate
the component in Session. Reached constructor and actual Windows qualification
remain separate obligations.

| Stable anchor | Field | Operation | Order | Ownership and purpose |
|---|---|---|---|---|
| `merge.c:wl_columnar_managed_ack_token` | `t->state` | `atomic_load_explicit` | acquire | Inspect only genuinely initialized private retirement tokens before destructive clearing; unstarted payloads are skipped |
| `merge.c:wl_columnar_managed_ack_token#2` | `t->owner_bits` | `atomic_load_explicit` | acquire | Validate actual EMPTY slots while intact; RELEASED historical owner bits are neither followed nor required zero |
| `merge.c:wl_columnar_managed_candidate_merge_ack_step_owned` | `target->retirements[ri].tokens[ti].state` | `atomic_init` | exclusive initialization | Reset exactly one scalar under genuine private quiescence, never publish reservation authority; external progress retains ownership through actual final report/ACK |
| `merge.c:wl_columnar_managed_candidate_merge_ack_step_owned#2` | `target->retirements[ri].tokens[ti].owner_bits` | `atomic_init` | exclusive initialization | Reset exactly one scalar without reading never-started payload; ordinary byte clearing excludes the whole atomic span |

### Retained prepared observer CLOSE validation

The genuine exclusive CLOSE owner validates one prepared observer packet per
paid MAIN turn before publishing its separate retirement lease. These loads
observe existing transferable readers and reservation tokens under that
lifetime and exclusion; they neither acquire a reader nor refund credit.

| Source anchor | Object | Atomic operation | Ordering | Synchronization purpose |
| --- | --- | --- | --- | --- |
| `eval_delta.c:wl_columnar_eval_delta_close_reader` | relation descriptor gate | `atomic_load_explicit` | acquire | Confirm the retained transferable observer reader protects the descriptor |
| `eval_delta.c:wl_columnar_eval_delta_close_reader#2` | relation source gate | `atomic_load_explicit` | acquire | Confirm the reader's retained storage pin when present |
| `eval_delta.c:wl_columnar_eval_delta_close_credit` | reservation state | `atomic_load_explicit` | acquire | Validate the prepared token state before inspecting its live payload |
| `eval_delta.c:wl_columnar_eval_delta_close_credit#2` | reservation owner | `atomic_load_explicit` | acquire | Confirm the prepared observer owns committed credit without following released history |
| `eval_delta.c:wl_columnar_eval_delta_observer_close_pending` | moved observer metadata reservation | `atomic_load_explicit` | acquire | Keep the CLOSE receipt live until the last moved credit is returned |


### Streamed INLINE JOIN reader validation

The compound reader checker authenticates the original nontransferable reader's
address, thread, stage and exact descriptor binding before loading its descriptor
gate. It then resolves the storage owner and verifies the reader's exact source
gate binding before loading that gate. Both acquire loads confirm live non-writer
gate states while the reader retains both gates. They neither acquire or transfer
a reader nor make
a nonzero count independent authority to access metadata. Source lifetime and
reader provenance remain required throughout the checked operation.

| Source anchor | Object | Atomic operation | Ordering | Synchronization purpose |
| --- | --- | --- | --- | --- |
| `relation.c:wl_columnar_relation_compound_reader_check_controlled` | `reader->secondary_owner->state` | `atomic_load_explicit` | acquire | Confirm the authenticated original reader still protects the exact descriptor gate before protected metadata validation; no reader acquisition or transfer |
| `relation.c:wl_columnar_relation_compound_reader_check_controlled#2` | `reader->owner->state` | `atomic_load_explicit` | acquire | Confirm the same reader still protects the resolved storage-owner source gate before geometry/map validation; gate state alone grants no source authority |
