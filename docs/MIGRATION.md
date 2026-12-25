# Migration Guide

**Last Updated:** 2026-12-25

This document describes breaking changes, opt-in features, and migration
steps for each significant Wirelog release. Entries are ordered newest first.

---

## 0.73 -> 0.74

### I/O adapter ABI 3

Rebuild all external I/O adapters against the new headers. The registry
rejects ABI 2 adapters even when they only handle numeric columns. The
struct layout is unchanged, but the symbol ID contract has changed (#2516).

With `WIRELOG_IO_ABI_VERSION >= 3`, store the result of
`wirelog_io_ctx_intern_string()` directly. Check for a negative result
before writing the row. Zero is the first valid symbol ID and `-1` signals
a NULL argument or an intern failure. ABI 2 returned the ID plus one on
success. If you maintain both builds, keep any subtraction of one only in
the ABI 2 build and only after checking for failure.

### Identify errors at run time

Hosts that load multiple library versions can resolve `wirelog_error_name`
as an optional symbol. If present, pass the returned status to obtain the
stable enumerator name, even for codes added after the host was built.
If the lookup returns NULL, the loaded library does not define that value.
If the symbol is absent, code support is undetermined. For example, 0.73.0
defines code 9 but lacks this lookup. Keep the numeric code in either case
and treat every nonzero status as a failure. See the
[error and retry table](ERROR_MODEL.md#error-codes-and-retries).

### Handle budget refusals from the basic API

`wirelog_evaluate()` now returns `WIRELOG_ERR_MEMORY_BUDGET` when the
managed-memory budget refuses memory for its result. It returned
`WIRELOG_ERR_MEMORY`, which now means only that an allocation or an
overflowing request failed (#2525).

`wirelog_load_facts_from_csv()` also returns `WIRELOG_ERR_MEMORY_BUDGET` for a
budget refusal. It returned `WIRELOG_ERR_IO` when the budget refused a new
symbol and `WIRELOG_ERR_EXEC` when it refused the rows. An allocation that
fails while the rows are inserted is now `WIRELOG_ERR_MEMORY`, not
`WIRELOG_ERR_EXEC`.

If you handle these codes from either call, handle
`WIRELOG_ERR_MEMORY_BUDGET` as well. A retry needs a larger budget or less
managed memory in use, not more free system memory. A budget can apply
without `WIRELOG_MEMORY_BUDGET`: the library also takes one from a cgroup,
`RLIMIT_AS`, or a Windows job limit. See
[Selecting a budget](MEMORY.md#selecting-a-budget).

### Handle budget refusals that had another code

These refusals by the managed-memory budget now return
`WIRELOG_ERR_MEMORY_BUDGET` (found in #2525):

- Compound construction in the easy and advanced APIs returned
  `WIRELOG_ERR_MEMORY`.
- Session creation could return `WIRELOG_ERR_MEMORY`. For a rule head with an
  inline fact it could return `WIRELOG_ERR_EXEC`, and in the basic API, for one
  with an `.input` file, `WIRELOG_ERR_IO`.
- An insert into or a remove from a rule head, and a remove with a delta
  callback installed, could return `WIRELOG_ERR_EXEC`.
- `wirelog_easy_insert_sym()` and `wirelog_easy_remove_sym()` returned
  `WIRELOG_ERR_EXEC` for a refused symbol. They now also return
  `WIRELOG_ERR_MEMORY` when an allocation for a symbol fails.
- `wirelog_session_insert_typed()` with several rows and a delta callback
  installed could return `WIRELOG_ERR_EXEC` and keep some of the rows. A
  refused batch now leaves the relation unchanged.
- `wirelog_executor_create()` returned `WIRELOG_ERR_IO` when a custom I/O
  adapter failed after the budget refused the last symbol it interned.

If you handle the old code from one of these calls, handle
`WIRELOG_ERR_MEMORY_BUDGET` as well.

## 0.72 -> 0.73

### Handle the fixed-point iteration limit

Update error handling for `wirelog_evaluate()` and the easy and advanced
session step and snapshot calls. A recursive evaluation that reaches the
fixed-point limit returns `WIRELOG_ERR_ITERATION_LIMIT` (value `9`).
A snapshot at the limit delivers no rows. The input stays pending, so
retrying the same input reaches the same fixed limit. The CLI reports this
condition as an error.

`WIRELOG_ITERATION_LIMIT_VERSION` indicates support in the headers. When the
loaded library exports `wirelog_error_name`, a non-NULL result from
`wirelog_error_name(WIRELOG_ERR_ITERATION_LIMIT)` confirms runtime support.

### Visit host source rows

Use `wirelog_session_source_visit()` or `wirelog_easy_source_visit()` with
a row bound and a visitor callback. These calls inspect host source rows
without triggering evaluation. Handle completion, early stop and exhaustion
of the bound separately. Rebuild against matching headers and check
`WIRELOG_SOURCE_QUERY_VERSION >= 2` before adopting either call. The easy
visitor keeps lazy sessions unbuilt. See
[`wirelog-advanced.h`](../wirelog/wirelog-advanced.h) and
[`wirelog-easy.h`](../wirelog/wirelog-easy.h) for callback and lifetime rules.

### Check delta callback registration and delivery

Check the return value from the easy and advanced delta callback registration
calls, including the typed variant. Refused registration returns
`WIRELOG_ERR_EXEC` and preserves the previous registration. Handle typed
delivery failures on the step that reports them. A subsequent step can succeed
when its own delivery succeeds. A CLI watch run now reports an error if the
step for its final input line fails, including when that line has no newline.

## 0.70 -> 0.72

0.72.0 is an intermediate release of the merged correctness, memory-management,
cold-input and inspection work since 0.70.0. Existing session constructors
remain available; new APIs require rebuilding against the new headers and
linking the matching library. Continue initializing easy options with
`WIRELOG_EASY_OPEN_OPTS_INIT`. This release does not change the library's
configured SONAME major (`1`). That version policy alone is not an ABI
compatibility test.

### Distinguish budget denial from allocation failure

Public operations now distinguish `WIRELOG_ERR_MEMORY_BUDGET` (value `8`) for
configured managed-memory admission denial from `WIRELOG_ERR_MEMORY` for
allocator failure. Update error-code switches and retry policies that treated
all memory failures as `WIRELOG_ERR_MEMORY`, including session creation and
easy/advanced mutations. Budget refusal can require a larger configured budget;
it is not evidence that the system allocator failed. The installed headers
specify each operation's error and rollback contract.

Advanced multi-row insert/remove calls apply atomically on failure; typed
mutations roll back earlier typed rows on budget denial. Do not continue using
an assumed successfully applied prefix after a failed call. Invalid or
unsupported operations retain their documented errors.

### Opt in explicitly to cold-input storage

`wirelog_session_create_with_options()` accepts the new
`wirelog_session_options_v1_t`: zero-initialize it, set `struct_size` to
`sizeof(wirelog_session_options_v1_t)` and `abi_version` to `1`, then fill the
supported options. NULL options preserve legacy defaults. Zero spill limits
and a NULL directory disable spilling; an enabled store requires an existing
directory and valid positive limits. JOIN caps bound individual batches/index
windows, not total session memory, and final output and intern strings remain
resident. Spill files are ephemeral session-owned data, not a reopenable store.

The advanced API adds `wirelog_session_seal_input()` (with the compatibility
spelling `wirelog_session_seal_join_input()`) and chunked
`wirelog_session_begin_cold_input()` / `wirelog_session_append_cold_input()` /
`wirelog_session_finish_cold_input()`. Use only their admitted serial plans,
physical types, lifecycle and provenance contracts. Successful begin freezes
ordinary fact/compound mutation sessionwide; unfinished loading refuses
evaluation, and successful finish forbids further append. A failed append or
finish preserves the loading prefix for retry. The program must outlive the
session, and STRING IDs must come from that program's intern table.

`WIRELOG_JOIN_BATCH_BYTES` is read at session creation. When its documented
parse enables the existing batching path, that session selects no spill JOIN
and sealing is refused, even with positive explicit JOIN caps. Changing the
environment afterward does not reconfigure an existing session. See
[`wirelog-advanced.h`](../wirelog/wirelog-advanced.h) for exact eligibility,
configuration, error and lifetime rules; successful bounded loading does not
promise that every evaluation fits its budget.

### Inspect host sources without evaluating

`WIRELOG_SOURCE_QUERY_VERSION` is `1`. The new advanced
`wirelog_session_source_count()`, `wirelog_session_source_key_exists()`,
`wirelog_session_source_validate()` and `wirelog_session_lookup_symbol()` have
corresponding `wirelog_easy_*` wrappers. Count and key queries use explicit
`max_rows` bounds. They inspect host-inserted source occurrences, including
pending mutations, rather than derived model rows; they do not run evaluation.

Handle `wirelog_source_query_status_t` independently of `wirelog_error_t`.
Outputs are meaningful only on `WIRELOG_SOURCE_QUERY_OK`: reset zero/false/`-1`
outputs after a failure must not be interpreted as absence. The inspected
subset excludes inline-fact relations, unsupported schemas, cold/sealed input,
controlled sessions and callback re-entry. A source count is a multiplicity,
not a distinct-tuple count. Symbol lookup does not intern a missing string.

Before a lazy easy session is built, supported source queries answer from
program metadata without creating it; after failed initialization they report
`WIRELOG_SOURCE_QUERY_INITIALIZATION_FAILED` until a later build succeeds.
See the installed advanced/easy headers for per-call admission and ownership
requirements.

### Retain the qualified execution boundaries

0.72.0 does not claim that an arbitrary evaluation step can be interrupted or
bounded by a host. Budget/cancellation completion remains tracked by
[#1817](https://github.com/semantic-reasoning/wirelog/issues/1817), and scalar
expression integration by [#2299](https://github.com/semantic-reasoning/wirelog/issues/2299).
The internal unary STRING recursive projection route has a narrow declared
single-worker STEP scope; wider/mixed/FLOAT SCCs, additional topology,
expression/K bodies, evaluating Snapshot/C1/batch modes, seeded heads,
pool/prepared-sort transport and remaining Source/carry proofs are outside its
qualified scope. Internal interfaces are not installed API commitments.

The [expression acceptance ledger](implementation/2299/EXPRESSION_ACCEPTANCE.md)
and [serial coverage ledger](implementation/1821/SERIAL_COVERAGE.md) record
actual qualified intersections and remaining work. Existing historical benchmark
results are not measurements of 0.72.0; a current refresh remains
[#1361](https://github.com/semantic-reasoning/wirelog/issues/1361).

---

## 0.62 -> 0.70

No public API or ABI migration is required. Governed string evaluation now
reports memory-budget denials as `WIRELOG_ERR_MEMORY` across the easy,
advanced, and legacy facades; callers that previously handled those denials as
scalar extension errors should handle the memory error status instead.

---

## 0.60 -> 0.61

Version `0.61.0` corrects arithmetic operator precedence. Multiplication,
division, and remainder now bind more tightly than addition and subtraction,
with left associativity within each precedence level. Expressions such as
`8 + 3 * 2` therefore evaluate to `14`, not `22`. Programs that relied on
the previous incorrect grouping must be reviewed.

---

## 0.54 -> 0.60

Version `0.60.0` adds a public parser-metadata query for hosts that need to
make admission decisions before loading external sources:

- `wirelog_program_relation_has_input()` reports whether a parsed relation has
  an `.input` directive without opening a file or invoking an I/O adapter.
  Matching is exact and case-sensitive; duplicate and undeclared-relation
  directives are included.  Unknown relations and NULL arguments return
  `false`.

## 0.53 -> 0.54

Version `0.54.0` is a correctness-focused release. C source compatibility is
preserved, and the public API and ABI are unchanged. Datalog input
compatibility has one documented restriction: inline-compound facts must use
their physical arity, so the shorter declared-arity form is rejected.

- **SEMIJOIN and ANTIJOIN plan layouts are now correct** (#955): these
  filtering operators no longer include the right-hand relation in their
  reported output layout, so SIP-inserted semijoins no longer shift join
  keys and projections or silently drop derived results.
- **Inline compound storage width is consistent** (#985): facts, inputs,
  I/O adapters, and fact enumeration now use physical row width where
  storage is concerned. Applications using inline compound columns should
  provide and consume their expanded physical rows. Datalog facts for these
  relations likewise need the expanded physical arity; the shorter
  declared-arity spelling is rejected rather than leaving an inline slot
  unwritten.
- **Magic Sets keeps output, negation, and aggregate inputs complete** (#1046,
  #1047, #1048): guarded producers are no longer exposed as partial relations
  to unguarded output consumers, negated reads, or aggregate inputs. This
  prevents lost output rows, answers invented through negation, and aggregate
  values computed from only a subset.
- **Single-rule IDBs use set semantics** (#957): single-rule IDB snapshots are
  consolidated before downstream joins, preventing duplicate derivations from
  multiplying downstream rows or join results.

---

## 0.52 -> 0.53

Version `0.53.0` is a correctness-focused release after `0.52.0`. It does
not change the public API, ABI, or source compatibility.

- **Query-mode snapshots now discard stale derived state** (#929): input
  changes and retractions no longer leave materialized IDB state that can
  produce duplicate or phantom tuples. Corrected evaluation may also produce
  stratified-negation-derived rows that a stale phantom tuple previously
  suppressed.
- **Static program string literals are pre-interned** (#932): applications no
  longer need to manually pre-intern literals used by program filter,
  projection, or aggregate expressions to keep paired Easy read and delta
  sessions aligned. This correction is limited to those static plan literals;
  raw symbol IDs are not a general stable contract across sessions or runs
  when hosts intern arbitrary strings in different orders.
- **Pending relation names are session-owned** (#931): FFI integrations no
  longer need to cache the relation-name buffer between an insert or remove
  call and the following `step()` or snapshot. Keeping that buffer alive
  remains safe, but is no longer required.

## 0.51 -> 0.52

Version `0.52.0` is a correctness-focused release after `0.51.0`. Two
parser/IR fixes can change behavior for programs that relied on previously
accepted-but-unsafe input. No public API or ABI changes are required.

- **Unsafe negated-atom variables now rejected** (#920): a rule where a named
  variable appears only inside a negated body atom (e.g.
  `c(X) :- a(X), !b(X, Y).`) is now rejected at IR lowering with
  `WIRELOG_ERR_INVALID_IR`.  Such variables had an unbounded range and
  produced range-dependent results when silently accepted.  Bind the variable
  in a positive body atom, or project the negated relation to a key relation
  first (the error message names the workaround).  Wildcards (`!b(X, _)`) and
  constant columns are unaffected.
- **String literal escape decoding** (#925): `\"` and `\\` inside a string
  literal are now treated as escapes.  Strings that previously relied on a
  literal backslash being preserved verbatim will decode differently; double
  the backslash (`\\`) to keep a literal backslash, and use `\"` to embed a
  quote without terminating the string.

## 0.50 -> 0.51

Version `0.51.0` is a stability-focused release after `0.50.0`.
No source-level migration actions are required for applications already
using the 0.50 public API surface.

- **Columnar recursive-to-non-recursive evaluation correctness** (#914):
  programs with a recursive stratum followed by a non-recursive stratum may
  now derive rows that were previously dropped because stale recursive
  iteration state suppressed static EDB reads.  No API changes are required;
  downstream tests that encoded the incorrect missing-row behavior should be
  updated to expect the corrected output.
- **Windows CI compiler selection** (#917): project CI now forces MSVC on Windows
  so release validation uses the intended compiler consistently.  This does
  not change source compatibility for consumers.

## 0.44 -> 0.50

Version `0.50.0` is a release-prep/docs-focused cut relative to `0.44.0`.
No new source-level migration actions are required beyond the behavior and
API migration guidance already captured in this document's `0.44`-and-earlier
entries.

- **Migration posture:** treat `0.44 -> 0.50` as ABI/public-surface
  continuity for downstream consumers; update only if your integration depends
  on release-process policy/docs details.

## 0.43 -> 0.44

Version `0.44.0` is an additive, ABI-compatible release. No source-level
migration steps are required for applications already on the 0.43 public
API surface; the public ABI symbol set and struct layouts are unchanged.

- **New CRC-32 checksum expressions are available** (#884).
  `crc32_ethernet(x)` and `crc32_castagnoli(x)` are new columnar
  expression built-ins (see `docs/SYNTAX.md`). They are purely additive
  for existing programs, but note that `crc32_ethernet` and
  `crc32_castagnoli` are now reserved keywords in the query syntax and
  can no longer be used as bare identifiers.

## 0.41 -> 0.43

Version `0.43.0` follows `0.41.0` directly; `0.42` was skipped
by maintainer decision for #859. No source-level migration steps are
required for applications already on the 0.41 public API surface.

- **Overflow handling is fail-closed for numerical operations.**  Columnar
  numeric operators now return hard errors on overflow/underflow and
  reject rows that cannot be represented safely (`ERANGE`), including
  checked `sum()` and `to_number()` parsing paths.
- **Recursive aggregation output is now canonicalized deterministically.**
  Recursive columnar MIN/MAX behavior now consistently follows the fixed
  MIN/MAX residue semantics and the associated conformance checks from
  #692/#859/#852.
- **Platform artifacts remain Tier-2/deferred for 0.43.**  Android AAR/
  Prefab and iOS XCFramework publication continues to be deferred in
  `docs/PLATFORM_SUPPORT.md`; there is no published binary-artifact policy
  change in this point release.

## 0.40 -> 0.41

0.41.0 is an ABI-infrastructure release.  It adds release gates,
manifests, and cross-platform advisory checks around the public
surface, but it does not introduce new source-level migration steps
for applications already updated to the 0.40 public API.

### ABI and release-process checks (#681)

The release pins the v1.0 ABI baseline more tightly:

- Linux x86_64 has both the existing 53-symbol allowlist gate and a
  libabigail `.abi.json` manifest gate.
- Linux arm64 participates in the default PR build and the
  arch-agnostic `abi_symbols` gate; per #824, per-architecture
  libabigail baselines are out of scope for this release.
- macOS and Windows export-surface checks are warning-only advisory
  checks, not hard ABI guarantees.
- Installed public prototypes use `WIRELOG_API`; `WIRELOG_PUBLIC`
  remains a compatibility alias for downstream code that referenced
  it directly during the 0.40 cycle.

No downstream code changes are required solely because of these
checks.  Consumers that still use pre-0.40 names should follow the
0.30 -> 1.0 migration entries below.

---

## 0.30 -> 1.0

This section accumulates the API renames and behaviour pins landing
during the v0.40 API audit and subsequent v1.0 freeze.  See epic #755
for the full scope.  Entries are filed atomically as the renames land;
#745 then consolidates the narrative for the GA migration guide.

### Completeness audit notes

This subsection cross-checks user-facing categories visible in the
local `git log v0.30.0..main` history.  It is a migration guide index,
not a claim of external validation.

| Category | Migration status |
| --- | --- |
| Advanced session API (#717) | Detailed recipe below.  Use `wirelog/wirelog-advanced.h`, `wirelog_session_create()`, and `wirelog_backend_kind_t`; do not include internal `wirelog/session.h`. |
| Easy facade rename (#756) | Detailed recipe below.  Rename `wl_easy_*` / `WL_EASY_*` to `wirelog_easy_*` / `WIRELOG_EASY_*` and include `wirelog/wirelog-easy.h`. |
| I/O adapter rename and ABI v2 (#762) | Detailed recipe below.  Rename `wl_io_*` / `WL_IO_*`, rebuild plugins, and export `wirelog_io_plugin_entry`. |
| Callback typedefs (#758), intern typedef (#760), string enum constants (#757) | Detailed rename tables below.  Textual source migration is required only for consumers using the renamed public typedefs or enum constants. |
| Export macros (#759/#782) | Detailed recipe below and in the public-attributes entry.  New public declarations use `WIRELOG_API`; `WIRELOG_PUBLIC` is compatibility-level after the `WL_PUBLIC` rename. |
| Inline facts, Z-set arithmetic, and backend selection (#718/#717) | Detailed recipes below.  Review timing differences between advanced eager creation, easy lazy build, and easy eager mode. |
| Build option `enable_fuzz` | No source migration needed for library consumers.  It enables fuzz harness build/smoke targets for maintainers and CI. |
| Build options `android` and `ios` | No source migration needed for ordinary consumers.  They are opt-in platform build paths; Android/iOS packaged artifacts remain deferred platform posture unless a release explicitly says otherwise. |
| Build option `mbedTLS` | No source migration needed when staying on the default `mbedTLS=disabled` artifact.  Enabling crypto built-ins changes dependency/export posture; see `docs/SECURITY_MODEL.md`. |
| Build option `threads` | No source migration needed for public API consumers.  It selects the native or POSIX threading backend for builds and test configurations. |
| Build option `crc32_variant` | No source migration needed for public API consumers.  It selects CRC32 implementation strategy at build time. |
| Build option `io_plugin_dlopen` | No source migration needed unless packaging dynamic I/O plugins; plugin source migrations are covered by the I/O adapter ABI v2 recipe. |
| Build option `wirelog_log_max_level` | No source migration needed.  It controls compiled logging threshold and release/perf build posture. |
| Dependency/release reproducibility (#715) | No source migration needed unless vendoring or packaging dependencies.  Wraps are pinned for reproducible `xxHash` and `nanoarrow` dependency inputs. |
| Platform buildability and artifact posture | No source migration needed for ordinary consumers.  Android and iOS are opt-in build paths; binary artifact publication remains a release/platform policy question. |
| Numerical fail-closed overflow and recursive aggregation canonicalization | See the `0.41 -> 0.43` section.  No 0.30 public API rename is needed, but callers may observe fail-closed errors or canonicalized recursive aggregate results. |
| Security/export posture | No source migration needed when using the default build.  `mbedTLS=disabled` remains the default; see `docs/SECURITY_MODEL.md` before enabling crypto built-ins. |
| Fuzz, SBOM, security policy, and release gates | No source migration needed for library consumers.  These are release-process and maintainer-tooling changes unless your downstream packaging pipeline adopts them. |
| v0.30.0 executor facade (#1157) | **Unsupported in 1.0; no compatibility shim is provided.** Rebuild executor consumers against the current public API and migrate to the supported session/easy facade as appropriate. Release validation checks only the current candidate's supported public consumers; it does not build or compare against v0.30.0. |

### Advanced session API is public via wirelog-advanced.h (#717)

The canonical public advanced-session API is
`#include <wirelog/wirelog-advanced.h>`.  Do not include or call
internal `wl_session_*` helpers or `wirelog/session.h` from host
applications; those names are private implementation details and are
not part of the installed public API contract.

Backend selection is public through `wirelog_backend_kind_t`:

- `WIRELOG_BACKEND_DEFAULT` lets the engine choose the default backend.
- `WIRELOG_BACKEND_COLUMNAR` selects the C columnar backend explicitly.

Prefer `WIRELOG_BACKEND_DEFAULT` unless a host has a specific reason
to pin the backend.  If you store or switch on `wirelog_backend_kind_t`,
include a conservative default branch so future additive backend values
do not break your code.

Before, internal-only code often looked like this:

```c
#include "wirelog/session.h"

wl_session_t *s = wl_session_create(program);
wl_session_insert(s, "edge", values, 1, 2);
wl_session_step(s);
wl_session_destroy(s);
```

Migrate to the installed public surface:

```c
#include <wirelog/wirelog-advanced.h>

wirelog_session_t *session = NULL;
wirelog_error_t err = wirelog_session_create(program,
    WIRELOG_BACKEND_DEFAULT, 0, &session);
if (err != WIRELOG_OK) {
    /* handle error */
}

err = wirelog_session_insert(session, "edge", values, 1, 2);
if (err == WIRELOG_OK) {
    err = wirelog_session_snapshot(session, on_tuple, user_data);
}

wirelog_session_destroy(session);
```

Use `WIRELOG_BACKEND_COLUMNAR` instead of `WIRELOG_BACKEND_DEFAULT`
only when the host deliberately requires the current columnar backend:

```c
wirelog_session_create(program, WIRELOG_BACKEND_COLUMNAR, 1, &session);
```

For a given inserted batch, choose either step/delta mode or snapshot
mode.  Do not call `wirelog_session_step()` and then
`wirelog_session_snapshot()` on the same batch; both calls evaluate the
batch and combining them can duplicate derived rows.

### Inline facts are materialized before first use (#718)

Inline `.dl` fact timing depends on the facade:

- Advanced API: facts are seeded before `wirelog_session_create()`
  returns.
- Easy API default: `wirelog_easy_open()` is lazy; facts are seeded at
  the first lazy build, before the first
  `wirelog_easy_insert()`, `wirelog_easy_remove()`,
  `wirelog_easy_step()`, `wirelog_easy_set_delta_cb()`, or
  `wirelog_easy_snapshot()` operation completes.
- Easy API eager mode: facts are seeded before
  `wirelog_easy_open_opts(... eager_build=true ...)` returns.

Hosts do not need to replay static facts into a newly opened session.

Delta callbacks registered after open do not receive synthetic initial
deltas for inline facts that were already materialized.  Register the
callback for runtime changes, and use `wirelog_session_snapshot()` or
`wirelog_easy_snapshot()` if the host needs the initial derived state:

```c
wirelog_session_create(program, WIRELOG_BACKEND_DEFAULT, 0, &session);
wirelog_session_set_delta_cb(session, on_delta, user_data);

/* No synthetic callbacks for inline facts happen here. */
wirelog_session_snapshot(session, on_tuple, user_data);
```

If a host mirrors inline facts itself and inserts the same row again,
the duplicate host insert increases the Z-set multiplicity.  For
set-like host behavior, either let wirelog seed inline facts on its own
or inspect `wirelog_program_get_facts()` before inserting a mirrored
row.

### Z-set host insert/remove arithmetic

Host inserts and removes are differential Z-set operations:

- `wirelog_session_insert()` / `wirelog_easy_insert()` increments row
  multiplicity by `+1`.
- `wirelog_session_remove()` / `wirelog_easy_remove()` decrements row
  multiplicity by `-1`.

Removing a row that was seeded from inline `.dl` facts may leave the
row present if multiplicity remains positive.  For example:

```text
inline fact edge(1, 2)     => multiplicity +1
host insert edge(1, 2)     => multiplicity +2
host remove edge(1, 2)     => multiplicity +1, still observable
second host remove         => multiplicity  0, no longer observable
```

See `docs/SEMANTICS.md` for the full Z-set and inline-fact contract.

### Public attributes and deprecation annotations

New declarations in installed public headers should use `WIRELOG_API`
as the visibility/export annotation:

```c
WIRELOG_API wirelog_error_t
wirelog_example_public_function(void);
```

`WIRELOG_PUBLIC` remains available as a compatibility-level macro after
the `WL_PUBLIC` rename, but consumers should prefer `WIRELOG_API` in
new public declarations and examples.

APIs scheduled for removal may be annotated with
`WIRELOG_DEPRECATED_SINCE(major, minor)`.  When migrating off a
deprecated compatibility shim, update to the replacement API directly.
If a project must temporarily keep compatibility calls, suppress known
deprecation warnings locally around that shim rather than disabling
deprecation warnings globally.

### I/O adapter framework rename + ABI v2 bump (#762)

The `wirelog/io/io_adapter.h` public-installed header carried
internal-style `wl_io_*` / `WL_IO_*` prefixes across its entire
20-symbol surface, contradicting `AGENTS.md:17-20`.  All
identifiers are renamed and the I/O-adapter ABI version is
bumped from `1u` to `2u` so plugins compiled against v0.30.0
fail loud at registration time.

Symbol renames (full surface):

| Old | New |
|---|---|
| `wl_io_ctx_t` | `wirelog_io_ctx_t` |
| `wl_io_adapter_t` | `wirelog_io_adapter_t` |
| `wl_io_register_adapter` | `wirelog_io_register_adapter` |
| `wl_io_unregister_adapter` | `wirelog_io_unregister_adapter` |
| `wl_io_find_adapter` | `wirelog_io_find_adapter` |
| `wl_io_last_error` | `wirelog_io_last_error` |
| `wl_io_ctx_relation_name` | `wirelog_io_ctx_relation_name` |
| `wl_io_ctx_num_cols` | `wirelog_io_ctx_num_cols` |
| `wl_io_ctx_col_type` | `wirelog_io_ctx_col_type` |
| `wl_io_ctx_param` | `wirelog_io_ctx_param` |
| `wl_io_ctx_intern_string` | `wirelog_io_ctx_intern_string` |
| `wl_io_ctx_platform` | `wirelog_io_ctx_platform` |
| `wl_io_ctx_set_platform` | `wirelog_io_ctx_set_platform` |
| `wl_io_plugin_entry_fn` | `wirelog_io_plugin_entry_fn` |
| `wl_io_plugin_entry` (dlsym key) | `wirelog_io_plugin_entry` |
| `WL_IO_ABI_VERSION` (1u) | `WIRELOG_IO_ABI_VERSION` (2u) |
| `WL_IO_MAX_ADAPTERS` | `WIRELOG_IO_MAX_ADAPTERS` |
| `WL_IO_PLUGIN_ENTRY_SYMBOL` | `WIRELOG_IO_PLUGIN_ENTRY_SYMBOL` |
| `WL_IO_PLUGIN_EXPORT` | `WIRELOG_IO_PLUGIN_EXPORT` |
| `WL_IO_USED` | `WIRELOG_IO_USED` |

ABI bump 1u -> 2u: the registration-time check
(`adapter->abi_version != WIRELOG_IO_ABI_VERSION`) rejects
v0.30.0 plugins (abi_version == 1u) with a clear diagnostic
retrievable via `wirelog_io_last_error()`.  Combined with the
dlsym-symbol rename, v0.30.0 Path-B plugins fail loudly on
load: `dlsym(handle, "wirelog_io_plugin_entry")` returns NULL
because the plugin still exports `wl_io_plugin_entry`.

Migration for downstream consumers:

1. Rebuild Path-A consumers (link-time adapter registration)
   against `WIRELOG_IO_ABI_VERSION = 2u` headers.
2. Rebuild Path-B plugins (dynamic `dlopen` load) and rename
   the exported entry symbol from `wl_io_plugin_entry` to
   `wirelog_io_plugin_entry`.
3. Textual-rename all source-level `wl_io_*` / `WL_IO_*`
   references to `wirelog_io_*` / `WIRELOG_IO_*`.

### wl_easy facade rename + file move (#756)

The `wl_easy` convenience facade carried internal `wl_*`
prefixes on a public installed header (`wirelog/wl_easy.h`).
Per `AGENTS.md:17-20`, public symbols and headers must use
the `wirelog_*` / `WIRELOG_*` prefix and (by convention) the
`wirelog-` filename prefix.

File moves:

| Old path | New path |
|---|---|
| `wirelog/wl_easy.h` | `wirelog/wirelog-easy.h` |
| `wirelog/wl_easy.c` | `wirelog/wirelog-easy.c` |
| `tests/test_wl_easy.c` | `tests/test_wirelog_easy.c` |
| `tests/test_wl_easy_inline_facts.c` | `tests/test_wirelog_easy_inline_facts.c` |

Symbol renames (full surface):

| Old | New |
|---|---|
| `wl_easy_session_t` | `wirelog_easy_session_t` |
| `wl_easy_open_opts_t` | `wirelog_easy_open_opts_t` |
| `WL_EASY_OPEN_OPTS_INIT` | `WIRELOG_EASY_OPEN_OPTS_INIT` |
| `WL_EASY_MAX_COLS` | `WIRELOG_EASY_MAX_COLS` |
| `wl_easy_open` / `wl_easy_close` | `wirelog_easy_open` / `wirelog_easy_close` |
| `wl_easy_insert` / `wl_easy_remove` | `wirelog_easy_insert` / `wirelog_easy_remove` |
| `wl_easy_insert_sym` / `wl_easy_remove_sym` | `wirelog_easy_insert_sym` / `wirelog_easy_remove_sym` |
| `wl_easy_step` / `wl_easy_snapshot` | `wirelog_easy_step` / `wirelog_easy_snapshot` |
| `wl_easy_set_delta_cb` | `wirelog_easy_set_delta_cb` |
| `wl_easy_intern` | `wirelog_easy_intern` |
| `wl_easy_print_delta` / `wl_easy_banner` | `wirelog_easy_print_delta` / `wirelog_easy_banner` |
| `wl_easy_snapshot_filter_t` | `wirelog_easy_snapshot_filter_t` |

`AGENTS.md:23` public-headers list updates the path.
`meson.build` install_headers SSoT and source list reflect
both the file move and the new symbol names.  Source-
incompatible across the entire facade; migrate via:

1. Update `#include` paths from `wirelog/wl_easy.h` to
   `wirelog/wirelog-easy.h`.
2. Textual-rename all `wl_easy_*` symbol references to
   `wirelog_easy_*`.
3. Textual-rename all `WL_EASY_*` macro references to
   `WIRELOG_EASY_*`.

### Export-attribute macro rename: WL_PUBLIC -> WIRELOG_PUBLIC (#759)

`wirelog/wirelog-export.h` previously defined `WL_PUBLIC` as
the symbol-visibility / dllexport attribute macro that gates
every exported function on the public surface
(`WL_PUBLIC int wirelog_session_create(...)`, etc.).  The
`WL_*` prefix on a public macro contradicts `AGENTS.md:17-20`.

The macro is renamed in a clean break:

| Old | New |
|---|---|
| `WL_PUBLIC` (in `wirelog/wirelog-export.h`) | `WIRELOG_PUBLIC` |

`WIRELOG_API` continues as the existing alias (now defined as
`#define WIRELOG_API WIRELOG_PUBLIC`), and remains the
recommended attribute name for new public-API declarations.
Source-incompatible for downstream code that referenced
`WL_PUBLIC` directly; migrate via a textual rename to
`WIRELOG_PUBLIC` (or, preferred, switch to `WIRELOG_API`).

### String-fn enum constants rename (#757)

The 12 `WL_STR_FN_*` enum constants in `wirelog/wirelog-types.h`
declare the supported string-operation kinds (#444).  Per
`AGENTS.md:17-20`, public macros / enums use the `WIRELOG_*`
prefix.  All 12 constants are renamed:

| Old | New |
|---|---|
| `WL_STR_FN_STRLEN` | `WIRELOG_STR_FN_STRLEN` |
| `WL_STR_FN_CAT` | `WIRELOG_STR_FN_CAT` |
| `WL_STR_FN_CONTAINS` | `WIRELOG_STR_FN_CONTAINS` |
| `WL_STR_FN_STR_ORD` | `WIRELOG_STR_FN_STR_ORD` |
| `WL_STR_FN_STR_PREFIX` | `WIRELOG_STR_FN_STR_PREFIX` |
| `WL_STR_FN_STR_REPLACE` | `WIRELOG_STR_FN_STR_REPLACE` |
| `WL_STR_FN_STR_SUFFIX` | `WIRELOG_STR_FN_STR_SUFFIX` |
| `WL_STR_FN_SUBSTR` | `WIRELOG_STR_FN_SUBSTR` |
| `WL_STR_FN_TO_LOWER` | `WIRELOG_STR_FN_TO_LOWER` |
| `WL_STR_FN_TO_NUMBER` | `WIRELOG_STR_FN_TO_NUMBER` |
| `WL_STR_FN_TO_STRING` | `WIRELOG_STR_FN_TO_STRING` |
| `WL_STR_FN_TO_UPPER` | `WIRELOG_STR_FN_TO_UPPER` |
| `WL_STR_FN_TRIM` | `WIRELOG_STR_FN_TRIM` |

Source-incompatible for downstream consumers passing the
constants to `wirelog_*` string-op APIs; migrate via a textual
rename.  Underlying enum values and behaviour are unchanged.

### Public-API typedef rename: wl_intern_t -> wirelog_intern_t (#760)

The `wirelog/wirelog.h` umbrella header previously exposed
`typedef struct wl_intern wl_intern_t;` -- an internal-style
`wl_*` typedef name on a public installed header.  The struct
tag (`struct wl_intern`) is internal and stays internal; only
the typedef name on the public surface changes:

| Old (internal-style on public surface) | New (public conforming) |
|---|---|
| `wl_intern_t` (in `wirelog/wirelog.h`) | `wirelog_intern_t` |

`wirelog_program_get_intern()` now returns
`const wirelog_intern_t *` instead of `const wl_intern_t *`.
The internal header `wirelog/intern.h` continues to declare
`typedef struct wl_intern wl_intern_t;` for in-tree callers
(both names alias the same struct), so internal code is
unchanged.

Two docstrings in `wirelog/wirelog.h` previously referenced the
internal helper `wl_dd_load_edb()` by name; they are rephrased
to refer to "the project's internal EDB-load helper" without
naming the internal symbol on the public surface.

### Callback typedef rename (#758)

Public-API callback typedefs lose their internal `wl_*` prefix to
match `AGENTS.md:17-20`:

| Old (internal-style) | New (public conforming) |
|---|---|
| `wl_on_delta_fn` | `wirelog_on_delta_fn` |
| `wl_on_tuple_fn` | `wirelog_on_tuple_fn` |

Both typedefs live in `wirelog/wirelog-types.h` and are consumed by
`wirelog/wirelog-advanced.h` (`wirelog_session_set_delta_cb`,
`wirelog_session_snapshot`) and `wirelog/wirelog-easy.h`
(`wirelog_easy_set_delta_cb`, `wirelog_easy_snapshot`).  Function-pointer
parameter declarations rename to the new typedef names; the function
signatures are otherwise unchanged.  Source-incompatible; existing
callers update via a textual rename.

---

## Compound Terms and RDF Named Graphs (Issue #530 / #535)

Wirelog gains two additive features in this release. Both are strictly
opt-in: existing programs compile and run without any changes.

### What changed

- **Compound terms** (`docs/COMPOUND_TERMS.md`): A new column type syntax
  `functor/arity` (and `functor/arity inline` / `functor/arity side`) lets
  a column hold a structured compound value instead of a scalar. The engine
  stores compounds in one of two tiers: inline (expanded into physical
  columns) or side-relation (stored in an auto-created
  `__compound_<functor>_<arity>` relation, with the main column holding a
  64-bit handle).

- **RDF named graphs** (`docs/RDF_QUADS.md`): Declaring a column named
  `__graph_id: int64` in any relation turns it into a quad relation. The
  graph ID is a plain `int64`; it is not an implicit filter. A companion
  `__graph_metadata` relation (user-declared) enables graph-level attribute
  joins.

### Backward compatibility

No existing program is affected. Specifically:

- Relations without `__graph_id` behave exactly as before. The
  `has_graph_column` field on `col_rel_t` is `false` for all legacy
  relations.
- Relations without compound column types have `compound_kind ==
  WIRELOG_COMPOUND_KIND_NONE` on all columns. All existing `.decl`,
  rule, fact, and C API call sites are unchanged.
- The reserved name prefixes `__compound_` and `__graph_` are new in this
  release. Programs that happen to use those prefixes for their own
  relations must rename them (see Reserved Names below).

### Reserved names (new in this release)

The following naming prefixes are now reserved for engine-generated relations.
User programs must not declare relations with these prefixes:

| Prefix             | Purpose                                    |
|--------------------|--------------------------------------------|
| `__compound_`      | Auto-created side-relation for compound terms |
| `__graph_metadata` | Convention relation for named-graph attributes |

If an existing program declares a relation whose name starts with
`__compound_` or equals `__graph_metadata`, rename it before upgrading.

### Opt-in: compound terms

To add a compound column to an existing relation:

1. Add the compound column to the `.decl` with `functor/arity` as the type.
2. Update any rules that reference that column to use compound pattern
   matching syntax (`f(x, y)` in rule bodies).
3. Update any C API call sites that insert rows into the relation to supply
   the compound arguments. For advanced sessions, use
   `wirelog_session_make_compound()` to construct side-tier compounds before
   insertion. For easy sessions, use `wirelog_easy_make_compound()`. For the
   inline tier, pass the argument values directly as additional `int64`
   columns in the row array.

No changes are needed to relations or rules that do not use compound columns.

#### Migration checklist: compound terms

- [ ] Identify columns that hold structured data currently split across
      multiple scalar columns or encoded as an integer tag.
- [ ] Add `functor/arity` (or `functor/arity inline`) type to those columns
      in `.decl`.
- [ ] Update rule bodies: replace scalar variable bindings with compound
      pattern syntax where applicable.
- [ ] Update C insertion call sites to supply the compound arguments in the
      correct column positions.
- [ ] Verify that no existing relation name starts with `__compound_`.
- [ ] If using the inline tier, confirm arity ≤ 4 and nesting depth = 1.
      Relations that exceed these limits must use the side-relation tier.
- [ ] Run the full test suite: `meson test -C build`.

### Opt-in: RDF named graphs

To add named-graph support to an existing relation:

1. Add `__graph_id: int64` as a column to the `.decl`.
2. Update fact insertion call sites to supply the graph ID value in the
   corresponding column position.
3. Update any rules that should filter by graph to include an explicit join
   against `__graph_metadata` or a constant comparison on the graph ID
   variable.

Rules that do not reference `__graph_id` at all will continue to see rows
from all graphs — no filtering is implicit.

#### Migration checklist: RDF named graphs

- [ ] Identify relations that represent graph-partitioned data.
- [ ] Add `__graph_id: int64` to those relations' `.decl` statements.
- [ ] Update fact insertion call sites to supply the graph ID.
- [ ] If you need per-graph metadata, declare `__graph_metadata` and insert
      graph attribute rows before calling `wirelog_session_step()` (advanced
      sessions) or `wirelog_easy_step()` (easy sessions).
- [ ] Review existing rules: rules that previously saw all rows continue to
      see all rows (graph ID is not an implicit filter). Add explicit graph
      ID constraints only where isolation is required.
- [ ] Verify that no existing relation is named `__graph_metadata` (unless
      it already has the expected schema).
- [ ] Run the full test suite: `meson test -C build`.

### Performance notes

See `docs/PERFORMANCE.md` for measured latency and memory impact of compound
terms at the inline and side-relation tiers. The inline tier adds zero
allocation overhead (physical column expansion only). The side-relation tier
adds one arena allocation per compound instance plus a hash lookup for the
side-relation on first access.

---

## Earlier releases

No prior migration entries. This is the first migration guide entry for
wirelog.

---

## See Also

- `docs/COMPOUND_TERMS.md` — compound term syntax and storage tiers
- `docs/RDF_QUADS.md` — RDF named-graph column convention
- `docs/PERFORMANCE.md` — performance methodology and measurements
- `docs/SYNTAX.md` — base Datalog syntax reference
- `docs/ARCHITECTURE.md` — engine architecture overview
