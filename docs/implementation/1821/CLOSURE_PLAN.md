# Closing #1821: serial evaluation enforcement

This plan tracks closure of #1821; it does not declare the issue complete.
The initial filtered-observer audit used `9773f94d`. The dispatch-family and
configuration inventory is now audited at `0d91d02a` (2026-10-26) in
[SERIAL_COVERAGE.md](SERIAL_COVERAGE.md). Historical #2144 checkpoint claims are
not evidence that a path is reachable on this base. G2's implementation audit
below uses `a76b8ff5`; the inventory's other groups retain their recorded gaps.

Issues: [serial enforcement #1821](https://github.com/semantic-reasoning/wirelog/issues/1821)
and [parent #1817](https://github.com/semantic-reasoning/wirelog/issues/1817).

## Ownership and counting

The parent assigns attempt recovery to #1820, serial operator enforcement to
#1821, parallel/global worker enforcement to #1822, installed public APIs to
#1823, and product qualification to #1824. This plan does not move those other
issues into #1821. Serial retry/publication tests must still demonstrate the
#1820 contract; an unavailable recovery prerequisite remains a recorded blocker.
Closing #1821 does not close #1817 or enable the public feature by itself.

There are **five work packages below, not five promised PRs**. PR #2271 started
the coverage contract and advanced scalar observed composition. This follow-up
completes the dispatch-family inventory and groups its open obligations into
seven implementation/qualification groups. These are not a promised PR count:
differential recovery and representation work still need design sizing. Each
later PR must close named matrix rows, not merely add another isolated plan spelling.
Changes in package scope and any split into additional PRs must be recorded
here with their reason before the additional implementation begins.

## Acceptance map

Status terms: **implemented evidence** means specific implementation and tests
exist, not whole-issue acceptance; **qualification gap** means implementation
exists but the complete route/configuration claim is unproven; **unsupported**
means the current controlled admission deliberately refuses it. Source review
and fresh test results are recorded separately.

| #1821 acceptance item | Evidence on the inspected base | Remaining work / exit condition |
|---|---|---|
| Large product and keyed JOIN, including rejected/no-output candidates | Implemented evidence: `join.c`; `evaluation_join`, `evaluation_work`; `test_entry_generated_right_filter_collisions_and_stop` and `test_entry_generated_right_filter_product_work_boundary` in `evaluation_serial` | Qualify required dispatch/configuration edges and preserve distinctions between work, memory, overflow, and output-limit errors. |
| FILTER/scan, recursive, differential, batch/pipeline, LFTJ paths actually interrupted | Mixed: generated FILTER/LFTJ tests and controlled batch-producer fixtures exist; recursive STEP admits exact one/two-JOIN binary path manifests. `col_controlled_step_static_preflight` and controlled `eval_plan.c` refuse active differential/retraction state | Connect the required serial host routes and prove each real path using deterministic checkpoints; raw correctness tests such as `diff_join` alone are insufficient. |
| Cancellation within the declared quantum | Implemented checkpoint helpers and phase-specific stop fixtures; the [work table](../../SEMANTICS.md#required-downstream-work-metric-and-checkpoint-placement) specifies maximum quantum 256 | Complete per-route checkpoint and finite-region inventory, including engine-owned preflight, allocation, cleanup, and fallback work. Record host/library exclusions explicitly. |
| Exact and one-short limits, reproducible work | Implemented recursive source-fixed ABI-aware frame/descriptor formulas and primitive boundary tests | Identify missing independent boundaries per required route. Measured budgets in observer retry tests are empirical allowances, not independent cost oracles. |
| Reset/retry, canonical output, signed deltas and retained resources | Restricted recursive append and general ordinary observed insert/remove tests exist; multihead reference, retry and governor-baseline tests accompany source-access and cleanup receipts | Complete required serial composition/differential recovery and resource-baseline checks. Primitive success does not establish whole-session recovery. |
| Complete path/checkpoint table | Dispatch-family/configuration inventory is complete in SERIAL_COVERAGE.md; whole-route polling and fallback qualification remain incomplete | Resolve every required row below with named actual-path tests, polling bound, retry ownership, and a justified disposition. Temporary ENOTSUP is not completion for a required supported configuration. |
| Normal + ASan/UBSan + disabled-control references | Registered `evaluation_*`, `join_batch_resume`, `join_pipeline`, `diff_join`, and LFTJ suites exist | Run final-commit serial qualification and compare disabled-control results. Old passing runs cannot qualify unsupported routes or changed code. |

Source anchors: [session dispatch](../../../wirelog/columnar/session.c),
[plan dispatch](../../../wirelog/columnar/eval_plan.c),
[framed serial entry](../../../wirelog/columnar/eval_serial.c),
[registered suites](../../../tests/meson.build),
[serial fixtures](../../../tests/test_evaluation_serial.c).

## Coverage contract completed for the audited dispatch families

[SERIAL_COVERAGE.md](SERIAL_COVERAGE.md) enumerates 13 entry/scheduling edges,
all 12 plan operator kinds, 10 fallback/representation edges and seven
configuration axes. Each has required/sibling/callback ownership, current
reachability, local checkpoint or explicit unknown bound, evidence or a
missing-evidence obligation, and an implementation group. This completes the
inventory deliverable; it does not resolve the recorded enforcement gaps or
prove every internal branch combination.

| Original family | Concrete matrix rows |
|---|---|
| S01 source/materialization | O01, F07, C05 |
| S02 scalar expressions/aggregates | O02/O03/O06, C01/C02 |
| S03 JOIN | O04, F01/F05 |
| S04 SEMIJOIN/ANTIJOIN | O05/O09, C07 |
| S05 consolidation/union | O07/O08, F07/F08 |
| S06 LFTJ | O11, F06 |
| S07 recursion | E05/E06, O10/O12, F08 |
| S08 differential/retraction | E07, F04 |
| S09 batch/pipeline | E08/E09, F01–F03, C04 |
| S10 observed signed publication | E03/E04, F10 |
| S11 preflight/resource lifecycle | E01/E02/E03/E11/E13, F09 |
| S12 snapshot | E10, F10 |
| S13 configurations | E12, C01–C07 |

**G1: bounded session admission and completed-snapshot engine work** is
merged in PR #2272 as two atomic commits. Observed admission and
successor-name setup use charged cursors. Completed snapshots stage their
callback-ready tuples under work and memory admission, then deliver a finite
prepaid batch after the cutoff. Callback cooperation does not exclude engine
preparation. **G2: signed observed composition** is implemented in this bundle
for ordinary nonrecursive compositions of already controlled scalar operators.
**G3a: ordinary recursive SCC transactions** follows G2 in this bundle;
**G3b: differential trace/arrangement and retraction execution** remains next. G3–G7 retain the host
batch/LFTJ, new scalar/expression/representation, resource/configuration and
final qualification obligations. These are five remaining work groups, not a
promise of five remaining PRs; #1821 remains open.

## Work packages and exit criteria

1. **Coverage contract (inventory complete at `0d91d02a`).** Every audited
   dispatch family/configuration axis has a matrix disposition and an open-work
   group where needed. Nine new admission cases distinguish refusal from real
   execution. Implementation and unknown-bound obligations remain open in
   G3–G7; further scope splits must be recorded before implementation.
2. **Scalar observed composition.** Batch related required scalar/typed,
   multi-column and multihead host gaps, reusing metered operators and signed
   baseline/current preparation. Exit: every required S01–S05/S10 combination
   has actual-path stops, no premature/replayed publication, canonical retry
   and resource evidence. The optional unary FILTER and its retained-baseline
   stop/retry repair were delivered by PR #2271. This G2 bundle connects ordinary
   multiinput/multihead composition and retires consumed staging. New expression
   families and representation variants remain G5; cross-policy qualification
   remains G6. Host admission does not broaden a child operator's supported domain.
3. **Serial recursion/differential.** Complete required S07/S08 SCC/frontier,
   trace and retraction paths while retaining one allowance and the #1820
   baseline contract. Exit: real differential/retraction and recursive paths
   interrupt/retry correctly. This is the largest scope uncertainty; record a
   split if recovery and enforcement cannot form one reviewable PR.
4. **Batch/pipeline/configuration closure.** Connect required S06/S09/S13
   producers, sinks and fallbacks without resetting/refunding the allowance on
   resume/replay. Exit: every required configuration has actual-path bounded
   work, correct error distinctions and resource ownership. Do not import the
   separate #1822 worker-global implementation.
5. **Final serial qualification.** Resolve remaining S11/S12 serial obligations,
   reconcile historical scope prose, and run native/sanitizer/reference checks
   on the exact final commit. Exit: all seven acceptance rows and all required
   matrix edges have evidence, with no temporary unsupported required path.
   Then close #1821; parent/product qualification remains separately owned.

## Historical evidence: PR #2271 (2026-10-25)

- [x] Source-audit baseline, seven acceptance rows and ownership boundaries.
- [x] Initial S01–S13 inventory and five packages with explicit exit criteria.
- [x] Exact four-operation filtered observer admission and bounded successor copy.
- [x] Parsed-path, canonical/reference and signed successor tests.
- [x] All-rejected scan cancellation/work exhaustion, retained-baseline retry,
  foreign-baseline refusal, and stopped-attempt teardown tests.
- [x] Native and ASan/UBSan validation of this increment; formatting and LLVM 22
  clang-tidy ratchet checks.

`test_controlled_observed_filter_successors` compares each single mutation
with a disabled-control session. The historical increment checked signed
events and the then-existing staging-cap refusal; G2 extends it to repeated cycles. `test_controlled_observed_filter_stops` checkpoints phase 13 in the
rejected scan, verifies baseline identity during reset/retry, and covers
checked teardown after cancellation or work-limit cancellation acknowledgment.
The preflight rejection fixture also rejects an unrelated existing observer.

Publication requires independent raw-diff review and final design/risk approval
for the exact candidate. Record those approvals and the committed tree in the
PR/workflow report; the checklist above is implementation evidence, not a
claim that this increment closes #1821.

Local validation (2026-10-25): native `evaluation_serial`,
`evaluation_observer_build`, `session_admission`, `session`, `evaluation_retry`,
and `evaluation_snapshot_cutoff`; ASan/UBSan runs of the first four;
`state_map_anchors`, `state_map_anchors_selftest`, `threading_doc`, and
`threading_doc_selftest`; LLVM 22 clang-tidy ratchet and uncrustify checks.
These qualify this increment only. The complete suite, MSVC, and remaining
serial matrix configurations are not claimed by this local run.

## Coverage-contract follow-up (2026-10-26)

- Completed the current dispatch-family/configuration-axis ledger with explicit
  unsupported required routes and unknown engine-work bounds.
- Added `test_controlled_session_admission_matrix`: nine static/charged host
  refusals, no frame execution or side effects, then successful execution and
  snapshot after restoring the supported configuration.
- Preserved existing positive recursive, observed, batch and snapshot fixtures;
  private LFTJ tests are explicitly not reported as session reachability.
- Selected G1 as the next implementation milestone and recorded seven remaining
  groups with exit tests rather than inventing a fixed remaining PR count.

Local validation: native `evaluation_serial`, `evaluation_observer_build`,
`session_admission`, `session`, `evaluation_retry` and
`evaluation_snapshot_cutoff` passed; ASan/UBSan passed the first three.
Documentation gates `state_map_anchors`, `state_map_anchors_selftest`,
`threading_doc` and `threading_doc_selftest`, cited fixture/link checks,
uncrustify and whitespace checks passed. Other matrix tests were inspected,
not freshly run. This changes documentation and admission tests only; no
production dispatch or policy changed. Full-suite, MSVC and optional builds
remain unclaimed.

## G2 implementation bundle (2026-10-26)

Four atomic units remain in one PR: bounded observer preparation, owned reusable
mutation staging, coordinated multihead publication, and integrated qualification.
Production code is audited at `a76b8ff5`. The bundle closes the ordinary observed
host-composition obligations in E03/E04/F10; it does not close #1821 or certify
all child expression/representation and configuration combinations.

The observer copies, normalizes, subtracts pending rows and compares native
scalar rows through charged cursors. Its scalar schema domain is INT32, INT64,
UINT32, UINT64, FLOAT, STRING and BOOL. Native-byte identity is unchanged,
including FLOAT signed-zero and NaN payloads. Child operator validation remains
authoritative. New expressions, compound/timestamped/spill representations,
recursion, differential execution and batch/LFTJ hosting remain G3–G6.

The ordinary session transaction uses dynamically sized authenticated bindings,
without changing the fixed recursive overlay. It captures every candidate head
privately, ACKs each child cleanup receipt, prepares baseline and signed events,
and builds one registry image. Missing private heads cannot read stale public
heads. Original readers and reversible retirement claims protect publication;
unrelated registry entries are retained. Input/head counts, widths and names have
no new small shape cap. The existing columnar `MAX_STRATA` bound of 32 applies.

The final poll precedes the prepaid registry installation and callback batch.
No event escapes a precommit stop. Work exhaustion retains the transaction across
attempt IDs; cancellation/nonbudget failures drain private ownership before
closing the attempt. Retrying cancellation recomputes private candidates against
the unchanged public model. Late callback cancellation remains sticky for the
next controlled operation. Postcommit cleanup uses retained maintenance ownership
and cannot replay events. Consumed `$r$` input and observer staging, old heads,
registry/hash storage and their credits are retired; repeated cycles do not
accumulate registry holes. Callback replacement/clearing uses the existing
observer publisher.

Metadata initialization uses 64-byte slices; plan-copy actions admit 256 units.
Variable-size lookup and validation use charged byte/slot/column cursors, with
at most 64 transaction actions per host turn. The finite prepaid publication
suffix is after the cutoff and has no new cancellation claim. Remaining nested
resource/configuration audits stay explicitly in G6.

Integrated evidence in `evaluation_serial`:

- `test_controlled_observed_multi`: 24 alternating mutations across two inputs,
  dependent/independent heads and private JOIN, more than four bindings,
  cancellation between heads and after earlier retirement claims, late callback
  cancellation, signed/reference parity, stable cycle resources and zero governor
  balance after session/program destruction.
- `test_controlled_observed_wide_public`: two inputs and dependent/independent heads with 320-byte names,
  widths 0/2/257, FLOAT and empty initial inputs, repeated signed mutations and
  disabled-control row/event comparisons through session entry points.
- `test_controlled_observed_transaction_budget`: calibrated exact/one-short
  publication budgets, retained early-metadata and later-child work-limit resume,
  reference events/no replay, and cancellation acknowledgment plus checked
  destruction after partial initialization. Calibration is empirical evidence,
  not an independent total-cost formula.
- `test_controlled_observed_missing_private_head`: an unresolved private head
  cannot use its older public descriptor; public rows survive the rejected attempt
  and retry succeeds. The multihead checkpoint also rejects forged/stale bindings.
- Existing filtered-successor tests now perform repeated reusable staging cycles;
  scalar-retirement tests cover wide/nullary, contention and ledger ownership.
  `evaluation_observer_build` compares mixed scalar and native FLOAT-bit rows,
  wide pending subtraction and schema-budget boundaries against the raw observer.

Validation is recorded with the final qualification result below. Independent
review and final design/risk gates apply to each exact atomic candidate. G3a follows this merged G2 bundle (PR #2275); no additional
prerequisite-only PR was split out.

Local qualification (2026-10-26): the complete native build and 487-test suite
completed with 472 passed, 15 skipped and zero failures. The first full run
exposed missing state-map documentation anchors; those were corrected in the
publication commit, including its negative-test fixtures, before the passing
rerun. The final qualification tests then passed `evaluation_serial`,
`state_map_anchors` and `state_map_anchors_selftest` (3/3), plus
`evaluation_serial` and `evaluation_observer_build` under ASAN/UBSAN (2/2).
LLVM 22's full clang-tidy ratchet passed for the production candidate. Formatting
and whitespace checks passed. MSVC validation requires the remote Windows job;
these Linux results do not claim a local MSVC build.

## G3 bundle split (2026-10-27, before implementation)

G3a implements ordinary monotone recursive fixed-point transactions with frozen
round inputs, positive-arity declared INT64 heads, multiple heads/strata and
private recomputation after input mutation. Three atomic units cover executable
admission/scheduling, successor/publication integration, and qualification.
G3b retains actual differential JOIN/CONSOLIDATE, trace/arrangement transactions
and incremental retraction propagation: arrangement registry growth currently
refuses active controlled attempts, and ordinary recomputation cannot qualify
those distinct operators. Optimized K_FUSION/LFTJ routes, recursive aggregates,
negation, other recursive representations and mixed fact/rule IDBs remain open.
This split follows recovery/ownership boundaries; it does not close G3 or #1821.

## Recursive host integration update (#2302)

The dated G3a scope below describes the original bridge. The current
[recursive coverage ledger](SERIAL_COVERAGE.md#e06-integer-join-feedback-2302)
records additional generated optimizer, typed, nullary and mixed seed
routes and the recursive aggregate and anti-join controls. The historical
deferrals below predate these tests. Independent differential ownership
and multi-worker execution remain outside this serial integration.

## G3a implementation and qualification (2026-10-27)

Production implementation is audited at `a9ec399d` after two atomic commits;
the third commit qualifies the assembled bundle and records its remaining scope.
It advances E06 and ordinary recursive set comparison in F08. It does not close
G3, #1821, actual differential execution, or every required recursive route.

Declared, positive-arity scalar INT64 recursive heads use metadata recorded
with the preserved lowered bodies. Unknown declarations, nullary/typed/compound
recursive schemas, arithmetic recursive MAP, aggregates, negation and mixed
fact/rule IDBs are not admitted by this bridge. VARIABLE, ordinary JOIN,
projection MAP, supported row-local FILTER, CONCAT and CONSOLIDATE execute
through the existing controlled children. Rewritten K_FUSION/LFTJ and nonzero
worker EXCHANGE are refused. A zero-worker terminal EXCHANGE has no payload in
this selected ordinary body route; its preserved body ends with CONSOLIDATE.

Every recursive stratum starts with governed empty private heads. All its heads
read the same frozen round, including every seed-producing rule, and complete
and ACK their children before rebinding the next round. For this positive
program, synchronous iteration from bottom is ascending. Canonical consolidated
sets are compared one INT64 cell at a time; no binary-only merge is generalized.
The host enforces `MAX_ITERATIONS` (4096 full rounds), returning EOVERFLOW before
publication if it does not converge. No new total-runtime claim is made.
Completed private predecessor strata feed later strata. The existing exact
unobserved `edge`/`path` fast path and its tariffs remain unchanged, including
its existing append-only successor restriction; this increment does not add
removal successors to that legacy route.

The general route supports observed and unobserved execution, multiple EDBs,
and reusable insert/remove recomputation. It starts recursive heads from empty
after mutation, so cycles do not retain unsupported old derivations. All public
heads survive a precommit stop. A single coordinated registry image publishes
after the final poll; optional signed differences use the existing observer.
Old heads, consumed staging, private rounds and managed credits drain without
replay. Callback replacement/clearing inside publication and late cancellation
retain their existing contracts. External callback mutation after a completed
controlled STEP is not newly enabled. Fresh/dirty snapshots remain outside this
bundle; completed snapshot behavior is exercised.

Qualification fixtures in `evaluation_serial`:

- `test_controlled_recursive_transaction`: mutual recursion, several seed rules,
  more than four bindings, cycles/duplicates, empty inputs, actual comparison and
  retirement stops, and raw/reference parity with zero final governor credits.
- `test_controlled_recursive_transaction_successors`: four callback modes, each
  with 12 alternating mutations, alternate supporting derivations, loss of a
  cycle's final seed, unchanged registry size and stable cycle resources;
  completed snapshots, in-callback clear/replacement and late cancellation.
- `test_controlled_recursive_transaction_stops`: admission, empty-head setup,
  a later round's last active child, comparison, partial physical retirement,
  descriptor-free/credit-retained retirement, later claims and final cutoff.
  Each point checks work-limit resume, cancellation retry and cancellation
  acknowledgment before checked destruction; old public descriptors/snapshots,
  no early/replayed events and final zero credits are asserted.
- `test_controlled_recursive_transaction_shapes`: unary and ternary heads,
  two recursive strata with an acyclic consumer, and exact/one-short budgets.
  Whole-session budgets are empirically calibrated, not independent cost oracles;
  unchanged primitive suites retain the source-derived boundary checks.
- `evaluation_recursive_nonlinear_recovery` runs the compiler-owned two-copy
  K_FUSION and terminal zero-worker EXCHANGE plan. It checks all 20 pairs,
  stops before publication, and compares signed retry events to raw execution.
  A separate borrowed body view retains the unoptimized control.
- `test_controlled_recursive_transaction_refusals`: mixed declarations,
  zero width without a declaration and altered mixed fact/rule tapes remain gated. Expanding arithmetic
  stops on work exhaustion or the iteration cap. For the homogeneous INT32
  identity case see [E06 STEP coverage](SERIAL_COVERAGE.md#e06-unary-int32-identity-step-2302).
  `test_controlled_recursive_step_general_join_chain` executes the formerly
  refused renamed three-JOIN body through the general unobserved route.

Next is G3b's actual trace/arrangement/retraction ownership and enforcement.
K_FUSION/LFTJ integration, other recursive schema/expression families, legacy
removal admission and remaining configuration/resource qualification stay open.
G3b and G4–G7 are five remaining work groups, not a fixed remaining PR count.

## G3b subdivision recorded before implementation (2026-10-27)

The next bundle delivers controlled incremental CONSOLIDATE through ordinary
session STEP, using validated prefix discovery. It supersedes the proposed
combined differential JOIN/CONSOLIDATE bundle: persistent multi-arrangement
publication needs a separate host ownership protocol, while consolidation can
reuse its existing leased source, private output and resumable cleanup.

This bundle discovers a strictly increasing prefix from actual leased values,
sorts only the suffix and merges the two runs. It does not propagate or trust
sorted-prefix metadata across MAP. The disabled optimization retains full sort.
Existing nonfinite FLOAT rejection precedes discovery, so the comparator domain
is finite numeric scalars; equal signed zeros retain stable source order.

Atomic units: (1) executing bounded algorithm and operator qualification;
(2) ordinary STEP reachability, stop/retry qualification and coverage ledger.
Persistent differential JOIN/registry transactions, active differential dispatch
(F04), persistent prefix reuse, and recursive frontier/retraction scheduling
remain open. These are work obligations, not a promised remaining PR count.

The first consolidation bundle's session qualification is
`test_controlled_incremental_consolidate_step`: generated identity/permuted MAP
plans, discovery/suffix-sort/merge/output checkpoints, cancellation and retained
work-limit resume, repeated insert/remove successors, raw signed-event parity,
no premature publication and governor restoration. Operator tests additionally
cover stale metadata and independent per-pair discovery costs. This advances
O08; it leaves E07/F04/F04a and the remaining G3b obligations above open.


## G3b persistent arrangement-backed JOIN bundle (2026-10-27)

After merged PR #2278, this bundle adds a stable private differential registry
image, native one-based persistent JOIN probes, and coordinated session
publication. Ownership, bridge and host integration form one executable atomic
unit; integrated qualification and ledger updates form the second. They ship
in one PR, never as a standalone ownership prerequisite.

The initial domain is full-right public EDB, contiguous INT64, keyed ordinary
serial JOIN with supported projection. Unchanged sources reuse native indexes;
changed generations rebuild privately. Private-head, recursive, selected-delta,
filtered/materialized/batched/spill alternatives retain their controlled
fallback/disposition. No signed differential/frontier/retraction claim follows.


Qualification includes generated shared/distinct-key heads, reuse without row
indexing, rebuild after insert/remove, unrelated-index preservation and raw
registry/pin compatibility. The 18-point cancellation/work-limit matrix proves
old heads and indexes survive every precommit stop. Refusal/invalid-chain,
ENOSPC, claimed-trim, committed-credit and postcutoff cleanup fixtures complete
the bundle. Admission-denial qualification also fixes diagnostic RELEASED token
payload being mistaken for owned cleanup credit; final teardown restores aggregate reservation credit.

The next G3b bundle must integrate the actual differential dispatcher and its
signed trace/frontier transitions, using this ownership boundary. Persistent
prefix metadata and recursive incremental retraction propagation still need
their own implementation and qualification. G4 pipeline/batch/LFTJ, G5
representation/fallback coverage, G6 policy/resource composition and G7 final
acceptance remain unchanged. No fixed remaining PR count or #1821 closure is
claimed by this ordinary JOIN index bundle.

## G3b increment: acyclic append differential execution

This executable G3b increment adds a controlled observed append successor for positive
nonrecursive heads reading EDBs directly. One proven changed occurrence reads
the appended suffix; metered union/consolidation retains the old head. All
heads and arrangement changes publish at the existing common cutoff. Mixed
mutations, repeated changed reads and transitive dependencies retain full
recomputation. Recursive frontier scheduling, weighted traces and incremental
retractions remain separate obligations; the recursive scheduler remains the next distinct G3b obligation.

## G3b increment: controlled linear SCC row frontiers

The general host now executes actual previous-round row-frontier reads for
positive declared INT64 SCCs with at most one same-SCC source occurrence across
each entire preserved head body. Exact occurrence authorization, existing
controlled union/consolidation, bounded sorted-set difference and retained
private owner retirement form one executable atomic unit in one PR bundle.
Multiple mutual heads, seeds, filters, projections and preceding/downstream
strata remain composable. Repeated same-SCC reads retain full rounds where
admitted; default optimized-path refusals are unchanged.

All input successors restart from bottom, then execute genuine frontier rounds.
This closes the selected attempt-local linear SCC scheduler domain; it does not
close cross-attempt incremental append/retraction, nonlinear/default optimized
variants, weighted traces or persistent raw epoch/rule-frontier publication.
Those remain G3b work alongside persistent prefix metadata. G4 through G7 remain
as recorded; #1821 is not closed by this increment.

Generated route tests witness smaller-than-accumulation and empty frontiers,
left/right recursive JOIN inputs, single/mutual recursion, 17-column rows,
observed/unobserved parity and insert/remove restarts. A borrowed unrewritten
compiler-body view qualifies repeated-occurrence fallback without claiming the
refused K_FUSION route. Thirteen cancellation/work-limit checkpoints cover
admission, plan/constructor preparation, difference/gather/append, later-round
selection, retirement, downstream evaluation and cutoff, with retry/event and
governor restoration checks.

## G3b increment: default generated linear UNION frontiers

This bundle widens the preceding whole-head occurrence limit to a conservative
per-branch degree proof. The compiler preserves ordinary operators for monotone,
nonaggregate linear UNION alternatives; the controlled host authenticates every
recursive occurrence against a governed per-operator source-head map. Distinct
mutual heads, recursive inputs on either JOIN side, empty frontiers and seed
branches remain composable at the existing all-child barrier and public cutoff.

Natural generated plans qualify initial/append/remove parity and signed events.
A separate generated EXCHANGE plan witnesses actual two-worker execution; mutual
heads without EXCHANGE retain and qualify their existing fallback. Compiler tests
retain nonlinear K expansion and reject a recursive UNION followed by another
recursive JOIN. Stops additionally cover map allocation, partial initialization,
audit and later-branch selection, with retry/public-state/credit restoration.

This supersedes the preceding whole-head single-occurrence restriction, but does
not close G3b or #1821. Nonlinear/default K execution, weighted traces, persistent
raw epoch/rule frontiers and cross-attempt incremental retractions remain open,
alongside persistent prefix metadata and the recorded G4–G7 obligations. Repeated
seed work is allowed; no universal raw performance improvement is claimed.

## Positive linear frontier PR bundle

The recursive UNION increment is grouped with acyclic append UNION execution
and integrated source-map authority/recovery qualification in one PR, preserving
a separate atomic commit for each unit. The append host now uses a charged
per-branch degree proof and mode-specific occurrence markers for direct-EDB
linear alternatives. Nonlinear repeated reads, transitive dependencies, mixed
mutations and removals keep whole-host full recomputation. Existing common
publication, suffix ownership and explicit differential opt-out remain intact.
The subsequent qualification unit supplies the combined lifecycle evidence;
this bundle does not close the remaining G3b obligations above.

The integrated qualification commit covers shared-map authority, twelve append
UNION stop points, explicit differential opt-out, callback lifecycle and no-op
mutations. Separate metadata-denial and map-allocation failures preserve typed
errors, public snapshots and pending inputs; retry and destruction restore
reference parity and governor credit. Recursive fixtures retain real empty
frontier and observed/unobserved evidence. Initially unobserved acyclic append
and all previously recorded persistent/weighted/nonlinear obligations remain
outside this bundle. PR submission occurs after combined validation of all
three atomic units, including the source formatting stabilized before review.


### Callback-free STEP successors (#2294)

The lifecycle integration retains the initial callback-free host and promotes
only successful completed-session EDB mutations to the general transaction.
It shares coordinated publication, signed comparison and bounded recovery with
the observed host. `tests/test_evaluation_lifecycle.c` adds independent generated
reference parity, repeated callback-free/observed cycles and deterministic
setup/later-child stops; source and test changes form one atomic unit. Fresh
and dirty evaluating SNAPSHOT remains the next integration unit (#2295).


### Evaluating SNAPSHOT (#2295)

Fresh and dirty snapshots compose private evaluation and charged snapshot
preparation before the transaction cutoff under one retained control attempt.
The synchronous call owns final reporting and all ephemeral callback contexts.
Failed precommit snapshots rebuild on retry; existing STEP continuations remain
protected. `evaluation_lifecycle` adds nonempty generated reference content,
phase/attempt witnesses, allocation and control stops, cutoff delivery and an
explicitly empirical combined allowance boundary. Installed control attachment
and broader expression/representation qualification remain separate work.


### Mixed lifecycle qualification bundle (#2294 / #2295)

The third atomic unit qualifies the private payload/delivery names under the
`wl_columnar_session_` internal namespace and adds cross-EDB staged mutation and alternating
STEP/SNAPSHOT reference parity, actual live-state admission, supported FLOAT
schema/value and nullary snapshots, empty/rejected-input positive controls,
metadata/value budget denial and allocation-failure recovery. The generated
host suite keeps control-stop checks deterministic and treats elapsed time as
a watchdog. Whole-host allowance calibration remains empirical. Public control
attachment, broader scalar/operator domains and cross-platform umbrella closure
remain owned by #1823, #2299–#2301 and #2304/#2305 respectively.

### Differential selectors and recursive removal (#2296 / #1953)

This bundle contains three atomic units: admit qualified scalar selectors
through the controlled materialized batch host; promote completed callback-free
binary recursive removals to private preserved-body reconstruction and correct
fixed-binding index ownership; then qualify source/claim/cutoff interruption,
retry, signed delivery and later operations. `evaluation_differential` includes
375 independent selector combinations, natural generated mutation references
and deterministic recovery hooks. The default differential setting stays on.

Foreign active raw frames and the existing one-source incremental retraction
staging refusal remain protected. A bounded reconstruction is the selected
implementation for these ordinary removals; new incremental trace machinery is
not a prerequisite for their scalar semantics. This bundle now also includes
physical scalar timestamp/signed-weight transport, actual session/removal
intersections and retirement, with explicit per-operator dispositions in
[PHYSICAL_METADATA_AUDIT.md](PHYSICAL_METADATA_AUDIT.md). The full iteration-cap
inventory and required convergence/precedence/retry fixes are recorded in
[ITERATION_CAP_AUDIT.md](ITERATION_CAP_AUDIT.md). Persistent weighted traces and
compound/spill representations retain #2301/#2300, default general recursion
retains #2302, and other shared lifecycle obligations retain #1953. Neither
#2296 nor #1953 is closed by this bundle alone.

### Inline compound sources (#2301, first bundle)

The scalar source reader gains an opt-in admission of compound_kind INLINE
with a metered arity-map check; VARIABLE and MAP use it, so generated bodies
over an inline compound EDB evaluate through the controlled session instead of
returning ENOTSUP. The bundle qualifies single-rule, UNION and wide bodies,
STEP and evaluating SNAPSHOT, stops, later inserts and removal, scale and a
denied MAP scratch reservation; the ledger section "Inline compound sources
through VARIABLE and MAP (#2301)" lists the evidence. It narrows O01, O03,
O07, O08, F07, F07a, F07b and C05 without closing them. FILTER, JOIN, REDUCE
and LFTJ with an INLINE input, direct compound, segmented, timestamped and
spill inputs to CONCAT and CONSOLIDATE, cold sources in controlled sessions
and lazy-owner descriptors remain with #2301 (consuming-operator algorithms
with #2300).

A further unit in the same bundle lets MAP, FILTER and REDUCE hold a
never-inserted EDB that session creation left without a schema with the
authentic empty-source reader, so the unobserved controlled STEP no longer
returns ENOTSUP for those bodies over such an EDB; the ledger section
"Never-inserted EDB sources through MAP, FILTER and REDUCE (#2301)" lists the
routes and the evidence. A further unit lets the general observed transaction
read an EDB declared with int32 or int64 columns only, and no compound column,
as the uncontrolled session does, untyped with int64 lanes, both with rows and
never inserted; see "Int32-declared EDBs in the general observed transaction
(#2301)". A last unit sends an observed single-rule INT64 body of VARIABLE, a
MAP with an expression other than `col0`, such as `x + 1`, and CONSOLIDATE to
the general observed transaction instead of the legacy route, which refused
it; see "Integer MAP expressions in observed steps (#2301)".

A second bundle tests EDBs without a `.decl`, whose arity and types come from
their facts or, for one named only by a directive such as `.input`, from their
first insert, in the general observed transaction, which has read them at
their source since f1f29724; see "EDBs without a declaration in the general
observed transaction (#2301)". It also reports a denied reservation of the
private empty input of a never-inserted EDB as a budget denial.

A third bundle lets the controlled FILTER admit an INLINE source as VARIABLE
and MAP do, so bodies with a FILTER between VARIABLE and MAP over an inline
compound EDB, and a COUNT or a JOIN after such a FILTER, evaluate instead of
returning ENOTSUP; see "Inline compound sources through VARIABLE and MAP
(#2301)". Ordinary JOIN now uses the same bounded INLINE reader in the
#2371 follow-up, with direct public projection and36 left/right/both-side,
predicate and held-reader retry histories. SEMIJOIN/ANTIJOIN, REDUCE and LFTJ
reading INLINE directly and remaining ordinary policy/selector/materialized
intersections stay with #2300; no containing row is closed. It compares facts EDBs, among them flat facts in an
inline compound column and nullary facts, with the uncontrolled session, and
fixes an uncontrolled STEP that returned EINVAL for a rule head whose inline
facts were not loaded. Controlled evaluation of a rule head that also holds
input is refused and stays open with #2301. The ledger also records why no
route traced reaches a forced-empty VARIABLE over an INLINE source, that a
refusal every SNAPSHOT retry repeats keeps the SNAPSHOT_RETRYABLE contract, and
`docs/SEMANTICS.md` now states that a controlled evaluating SNAPSHOT served by
the general private-head transaction delivers delta events (#2295), where an
uncontrolled one fires none.

A fourth bundle records a search for the producers of lazy-owner, aliased,
pool- or arena-owned, segmented and timestamped/weighted sources, which found
none on a path that a controlled single-worker session takes, and adds
`evaluation_source_shapes`, which checks the relations of such sessions, and
the outputs and left inputs of the operator publications that its test hook
observes, over a corpus with stops and retries; see "Source shapes in
controlled single-worker sessions (#2301)". A lazy owner meets the reader's
ENOTSUP and an alias, a pool- or arena-owned relation or a shared column the
admissions' ENOTSUP, or EBUSY at the seed quiesce and retraction checks; the
search found a refusal of a timestamped source only on the controlled recursive
route and in the general observed transaction. Refused plans, SIDE compound
EDBs, more than one worker, cold sources and memory-budget denials are outside
its evidence, segments rest on the search alone, and right inputs and relations
that live within one call are covered only in part; broader controlled
evaluation of heads with input, cold sources and the consumers reading an
INLINE input directly (#2300) stay open.

A fifth bundle lets `wl_session_make_compound` take the mutation gate that an
insert takes, so a controlled session admits it after a completed evaluation on
the ordinary and general observed hosts, where it returned EBUSY, and adds
`evaluation_side_compounds`, which compares side compound programs in a
controlled single-worker session with an uncontrolled one; see "SIDE compound
EDBs in controlled single-worker sessions (#2301)". An EDB declared with a side
compound column has compound_kind NONE in sessions, and the scalar source
reader's ENOTSUP for compound_kind SIDE was not met in the test. The recursive
edge host, the observed single-rule host and failed-retry custody still refuse
make_compound with EBUSY; more than one worker, cold sources and memory-budget
denials are outside its evidence.

A sixth bundle lets a controlled single-worker STEP read a cold (spill-backed)
input through a composed cold scan attempt, on one route: a direct MAP/FILTER
prefix with at least one MAP before the rule's final CONSOLIDATE. Seal and begin
refuse every other use of a cold input under control, and the programs that a
controlled STEP routes to the general observed transaction; a controlled
SNAPSHOT and an observed STEP over a cold input return ENOTSUP. The bundle adds
`evaluation_cold_sources`; see "Cold sources in controlled single-worker
sessions (#2301)". A cold input read by a JOIN or an aggregate, a SNAPSHOT or
an observed STEP over one, and, under control, a head that is also an EDB,
every two-EDB single-rule projection and a registry larger than three
relations stay open, with more than one worker.

A seventh bundle admits, under control, a cold input read by an aggregate: a
direct MAP/FILTER prefix, which may be empty, then a REDUCE that the
uncontrolled cold aggregate admits, before the rule's final CONSOLIDATE. The
cold scan attempt materializes the prefix's rows and the controlled REDUCE
attempt consumes them, so the route holds the scan's output beside the
REDUCE's state; see "Cold aggregates in controlled single-worker sessions
(#2301)". A cold input read by a JOIN, alone or before an aggregate, a
SNAPSHOT or an observed STEP over one, the program refusals of the sixth
bundle and more than one worker stay open.

An eighth bundle admits, under control, a cold input read by a JOIN: a direct
MAP/FILTER prefix, which may be empty, then a one-key JOIN whose right input is
not a cold binding and the operators after it that the uncontrolled cold JOIN
admits, before the rule's final CONSOLIDATE. The cold scan attempt materializes
the prefix's rows and the controlled JOIN attempt consumes them, so the route
holds the scan's output beside the JOIN's state. The bundle also fixes a
resident controlled STEP that a cancellation between public calls, with a JOIN
or CONSOLIDATE in flight, left refusing checked destruction; see "Cold JOINs in
controlled single-worker sessions (#2301)". A cold input read as a right input,
by a self-JOIN, by a JOIN with more than one key or before an aggregate, a
SNAPSHOT or an observed STEP over one, the program refusals of the sixth bundle
and more than one worker stay open.

A ninth bundle admits, under control, a cold input read by a JOIN and then by
an aggregate: the eighth bundle's JOIN shape with a COUNT, MIN or MAX that the
uncontrolled cold JOIN aggregate admits as the rule's next to last op. The cold
scan, the controlled JOIN and the controlled REDUCE attempts run in turn, and
in the tested cases, which set no JOIN batch size, each child's output is
materialized before the next one reads it; see "Cold JOIN aggregates in
controlled single-worker sessions (#2301)". A cold input read as a right input,
by a self-JOIN or by a JOIN with more than one key, alone or before an
aggregate, a SNAPSHOT or an observed STEP over one, the program refusals of the
sixth bundle and more than one worker stay open.

A tenth bundle admits, under control, a cold input read as the right input of a
one-key JOIN at a rule's second op, after a VARIABLE over a resident or
declared input and with no REDUCE in the rule. The composed attempt runs the
cold scan attempt over the right input into a slot of the frame, the controlled
JOIN reads the copy, and the attempt drops it at its RELEASE, after the final
CONSOLIDATE; see "Cold JOIN right inputs in controlled single-worker sessions
(#2301)". A cold right input after a prefix, read by a later JOIN or before an
aggregate, a self-JOIN, two cold inputs of one rule, a JOIN with more than one
key, a SNAPSHOT or an observed STEP over a cold input, the program refusals of
the sixth bundle and more than one worker stay open.

An eleventh bundle admits, under control, the tenth bundle's cold right input
before an aggregate: a COUNT, MIN or MAX that the uncontrolled cold JOIN
aggregate admits as the rule's next to last op. The composed attempt holds the
copy of the right input through the controlled JOIN, the MAP and FILTER after
it and the controlled REDUCE attempt, and drops it at its RELEASE; see "Cold
JOIN right aggregates in controlled single-worker sessions (#2301)". A cold
right input after a prefix or read by a later JOIN, a self-JOIN, two cold
inputs of one rule, a JOIN with more than one key, a SNAPSHOT or an observed
STEP over a cold input, the program refusals of the sixth bundle and more than
one worker stay open.

A twelfth bundle admits, under control, a JOIN with more than one key where it
reads the cold input, as its left input after the cold scan prefix or as its
right input at the rule's second op, alone or before the aggregates the earlier
bundles admit, under the uncontrolled route's audits; every later JOIN keeps
one key. No operator changes: the controlled JOIN already resolves, hashes and
matches every key; see "Cold multi-key JOINs in controlled single-worker
sessions (#2301)". A cold right input after a prefix or read by a later JOIN, a
self-JOIN, two cold inputs of one rule, a later JOIN with more than one key, a
SNAPSHOT or an observed STEP over a cold input, the program refusals of the
sixth bundle and more than one worker stay open.

A thirteenth bundle admits, under control, a JOIN with more than one key after
the JOIN that reads the cold input, with the cold input on the left after the
VARIABLE or the cold scan prefix or on the right at the rule's second op, under
the uncontrolled route's audits, which still refuse an aggregate after such a
later JOIN and a JOIN with no key. No operator changes: the later JOIN runs as
the same controlled JOIN attempt; see "Cold later multi-key JOINs in controlled
single-worker sessions (#2301)". A cold right input after a prefix or read by a
later JOIN, a self-JOIN, two cold inputs of one rule, an aggregate after a
later JOIN, a SNAPSHOT or an observed STEP over a cold input, the program
refusals of the sixth bundle and more than one worker stay open.

A fourteenth bundle admits, under control, a cold right input of the rule's
first JOIN after a MAP/FILTER prefix over the resident left input, alone or
before the aggregates the earlier bundles admit, under the uncontrolled route's
audits. No new operator runs the rule: the prefix runs as the controlled FILTER
and MAP attempts, and the cold scan copies the right input whole, its own
prefix the VARIABLE alone; see "Cold JOIN right inputs after a prefix in
controlled single-worker sessions (#2301)". A cold right input read by a later
JOIN, a self-JOIN, two cold inputs of one rule, an aggregate after a later
JOIN, a SNAPSHOT or an observed STEP over a cold input, the program refusals of
the sixth bundle and more than one worker stay open.

A fifteenth bundle admits, under control, a cold right input of a JOIN after
the rule's first, with no aggregate, under the uncontrolled route's audits and
the uncontrolled cold JOIN suffix audit, which compares the later JOIN's key
types that the one-key prefix audit does not. The registry bound refuses a
third input before that JOIN, and every admitted test case joins the resident
input with itself first. No new operator runs the rule: the cold scan copies
the right input whole when the rule reaches that JOIN, and the slot records the
JOIN it was scanned for; see "Cold right inputs of a later JOIN in controlled
single-worker sessions (#2301)". A third input before such a JOIN, a self-JOIN
of the cold input, two cold inputs of one rule, an aggregate after a later
JOIN, a SNAPSHOT or an observed STEP over a cold input, the program refusals of
the sixth bundle and more than one worker stay open.

A sixteenth bundle admits, under control, a right filter on a JOIN whose right
input is not the cold input, before or after a later JOIN that reads a cold
right input, in a rule with no prefix and one key at every JOIN, which the
uncontrolled route admits at seal and runs as an ordinary JOIN. The two audits
of the fifteenth bundle run with such a filter admitted, and refuse it
everywhere else as before. No operator changes: the filtered JOIN runs as the
controlled JOIN attempt with its right filter; see "Right filters beside a cold
right input of a later JOIN in controlled single-worker sessions (#2301)". A
third input before such a JOIN, a self-JOIN of the cold input, two cold inputs
of one rule, an aggregate after a later JOIN, a SNAPSHOT or an observed STEP
over a cold input, the program refusals of the sixth bundle and more than one
worker stay open.

A seventeenth bundle admits, under control, a rule in which two JOINs or more
read a cold input as their right input, which the uncontrolled route admits at
seal and reads at each of them. The composed attempt scans the input once and
every such JOIN reads the copy; with no prefix, no right filter and one key,
the suffix audit now also runs, and a rule that reads the cold input again is
refused under control while its first input was declared but never inserted.
See "A cold right input read by more than one JOIN in controlled single-worker
sessions (#2301)". A cold input read as the rule's first input and again as a
right input, a third input before a later JOIN, two cold inputs of one rule, an
aggregate after a later JOIN, a SNAPSHOT or an observed STEP over a cold input,
the program refusals of the sixth bundle and more than one worker stay open.

An eighteenth bundle admits, under control, a rule whose first input is a cold
input that one or more of its JOINs read again as their right input, in the
shapes listed in the section below, which the uncontrolled route admits at
seal: with or without a MAP/FILTER prefix, with one key or two, with later
JOINs of the same input or of a resident one, and with a COUNT, MIN or MAX
after its single JOIN. The new self rule runs the audits of the cold JOIN rule
over a cold first input and, with no prefix and a later JOIN of the input, the
suffix audit, which also refuses a constant or an arithmetic head column there.
The composed attempt scans the input's prefix into the result slot and, at the
first JOIN that reads it, the whole input into the cold right slot. See "A cold
input read as the rule's first input and again as a right input in controlled
single-worker sessions (#2301)". A single scan for both sides with no prefix, a
third input in such a rule, two cold inputs of one rule, an aggregate after a
later JOIN, a SNAPSHOT or an observed STEP over a cold input, the program
refusals of the sixth bundle and more than one worker stay open.

A nineteenth bundle admits, under control, a rule whose first input is a cold
input and whose first JOIN, and optionally later JOINs, read a different cold
input as their right input, in either seal order, in the shapes listed in the
section below, which the uncontrolled route admits at seal: with or without a
MAP/FILTER prefix, with one key or two, and with a COUNT, MIN or MAX after its
single JOIN. The new pair rule runs the audits of the cold self rule over the
two inputs and checks the layout of both. The composed attempt scans the first
input's prefix into the result slot and, at the first JOIN, the other input
whole into the cold right slot. See "Two cold inputs of one rule in controlled
single-worker sessions (#2301)". A frame that holds the copies of two cold
inputs, for a rule that reads its first input again beside the other, a single
scan for both sides with no prefix, a third input in such a rule, an aggregate
after a later JOIN, a SNAPSHOT or an observed STEP over a cold input, the
program refusals of the sixth bundle and more than one worker stay open.

A twentieth bundle admits, under control, a SNAPSHOT in a session with a cold
input once a controlled STEP over it has completed. In that state the
controlled SNAPSHOT reads the published heads without evaluating, skips the
empty registry slot of each cold input and builds no transaction; the seal
refuses the inserts and removals that would make the step dirty again. A
SNAPSHOT that would evaluate, before a STEP or after a stopped or refused one,
stays refused under control only, with ENOTSUP, and the STEP that follows
completes. See "A controlled SNAPSHOT of a completed STEP over a cold input
(#2301)". A STEP or a SNAPSHOT begun with a delta callback over a cold input is
refused by the uncontrolled session as well, so the observed STEP that the
earlier bundles list as open is not a gap of control. An evaluating SNAPSHOT
over a cold input, which needs a cold entry in the general observed
transaction, a frame that holds the copies of two cold inputs, a single scan
for both sides with no prefix, a third input in a rule over two cold inputs, an
aggregate after a later JOIN, the program refusals of the sixth bundle and more
than one worker stay open.

A twenty-first bundle admits, under control, an evaluating SNAPSHOT in a
session with a cold input when no JOIN of the plan reads a cold input as its
right input: a cold projection or aggregate, a cold-left JOIN and the aggregate
after it. The general observed transaction's composed child scans the cold
input as a controlled STEP does; the transaction leaves the cold binding's
entry empty, with no reader, claim or retirement, its SCHEMA phase skips that
entry and its CUTOFF phase publishes the others. A plan in which a JOIN reads a
cold input as its right input stayed refused under control only, with ENOTSUP
before any attempt, because in probes a cancelled evaluating SNAPSHOT of such a
plan did not return, for a cause the twenty-second bundle establishes. See "An
evaluating controlled SNAPSHOT over a cold first input (#2301)". That SNAPSHOT,
open until the twenty-second bundle, a frame that holds the copies of two cold
inputs, a single scan for both sides with no prefix, a third input in a rule
over two cold inputs, an aggregate after a later JOIN, the program refusals of
the sixth bundle and more than one worker stayed open.

A twenty-second bundle admits, under control, an evaluating SNAPSHOT of a plan
in which a JOIN reads a cold input as its right input: a cold right input, one
read by two JOINs, a self-JOIN and two cold inputs in either seal order. The
cancelled SNAPSHOT of the twenty-first bundle did not return because the
cleanup that a SNAPSHOT's composed child takes went from RELEASE to DONE with
the copy of the cold right input held, and its ACK then cleared the frame's
owner, leaving a frame that held the copy and never retired. That RELEASE now
drops the copy as the cleanup of a controlled STEP does, and the ACK and the
owner release refuse while a copy is held. `col_session_snapshot` drops the
refusal and its helper. Each new case runs as its own test, stopped at every
checkpoint of the observed transaction over sealed inputs, and a SNAPSHOT that
passes a bound on those checkpoints fails the test. See "A cold right input in
an evaluating controlled SNAPSHOT (#2301)". A frame that holds the copies of
two cold inputs, open until the twenty-third bundle, a single scan for both
sides with no prefix, a third input in a rule over two cold inputs, an
aggregate after a later JOIN, the program refusals of the sixth bundle and more
than one worker stayed open.

A twenty-third bundle admits, under control, a rule over two cold inputs whose
JOINs read the rule's first input again beside the other, in either seal order,
which the uncontrolled session admitted and the controlled one refused at the
second seal. The cold pair rule now admits a JOIN of either input from the
rule's first JOIN on, and the cold self rule defers to it when another cold
input is read. The composed attempt keeps its one cold right slot: at a JOIN
whose input is not the held copy's it drops the copy and scans that input, so a
rule that reads the two inputs in turns scans a copy at each change. Each case
is compared with the uncontrolled session, and the new runs stop it at every
checkpoint of the scans and the JOINs, at a drop that fails once and in the
scan of a later copy, and sweep its evaluating SNAPSHOT. See "A rule over two
cold inputs that reads its first input again (#2301)". A single scan for both
sides with no prefix, a third input in a rule over two cold inputs, open until
the twenty-fourth bundle, an aggregate after a later JOIN, the program refusals
of the sixth bundle, open until the twenty-fourth bundle but for a head that is
also an EDB, and more than one worker stayed open.

A twenty-fourth bundle admits, under control, the programs that the sixth bundle
refused because a controlled STEP could route them to the general observed
transaction: a third, resident input in a rule over one cold input or two, and a
second cold right input of a rule over a resident first input, which a registry
bound of three relations refused; a second rule beside a cold one, which the
bound refused too; and the two-EDB single-rule seed shape. After a seal the
session refuses inserts and removals, so the successor STEP that the bound
guarded does not follow a cold input, and the general route that the seed shape
takes runs the composed child that an evaluating SNAPSHOT already runs over cold
inputs. The drive's refusal of that route for a STEP is narrowed to the route
that a delta callback selects. A head that is also an EDB stays refused at the
seal, as a controlled STEP refuses that program with every input resident too.
Each program is compared with the uncontrolled session and stopped at the
checkpoints of its scans, its JOINs and, for the seed shape, the observed
transaction, and denied, cancelled inside a spill read and faulted there; see "A
third input, a larger registry and the seed shape under control (#2301)". A
single scan for both sides with no prefix, closed by the twenty-fifth bundle as
an optimisation, an aggregate after a later JOIN, a head that is also an EDB,
admitted by the twenty-sixth bundle where the seed route takes the program, and
more than one worker stayed open.

A twenty-fifth bundle admits, under control, a cold input with an INLINE
compound column read by a JOIN: as the rule's first input, as a cold right
input, in a self-JOIN and as either of two cold inputs of one rule, where the
seal and the controlled cold scan's decode refused it and the uncontrolled
session admits it. The item had been listed open in the sections from the cold
JOINs to the cold right inputs of a later JOIN and then left out of the later
Open lists without being admitted. The scan's output and the cold right copy
hold the source's physical lanes with no compound layout, which the JOIN's keys
and the ops after it address; in the cases tried the parser admits no variable
over a whole compound column. Each case is compared with the uncontrolled
session and stopped at the checkpoints of its scans, its JOINs and its REDUCE,
faulted in its spill reads, denied and swept in an evaluating SNAPSHOT; see "A
cold input with an INLINE compound column read by a JOIN in controlled
single-worker sessions (#2301)". The same section closes a single scan for both
sides with no prefix as an optimisation that the issue's contract lets a bounded
alternative replace: two scans, each under the stop contract. An aggregate after
a later JOIN, which both sessions refuse, a head that is also an EDB, which a
resident controlled STEP refused too and which the twenty-sixth bundle admits
where the seed route takes the program, and more than one worker stayed open.

A twenty-sixth bundle admits, under control, a rule's head that is also an EDB
in a two-EDB program with one nonrecursive relation, from one rule or from
several with that head, of VARIABLE, FILTER, MAP, JOIN, REDUCE, CONCAT and
CONSOLIDATE ops: the general observed transaction now takes its seed route for
such a program, which in the cases tried keeps the head's base facts apart from
its derived rows as the uncontrolled session does, where the default preflight
refused a head registered before the STEP. The cold seal admits the other EDB
for the single-rule bodies that the cold rules admit. A head that is also an EDB
that the session does not route to the seed route is refused with ENOTSUP at the
STEP and SNAPSHOT entries, before any attempt or retry state, which replaces an
EINVAL that left every later STEP busy after a SNAPSHOT and an EINVAL on every
STEP of a recursive one. Each admitted program is compared with the uncontrolled
session through a lifecycle of inserts and removals, stopped at the checkpoints
of the transaction, its scan and its REDUCE, denied, cancelled inside a spill
read and faulted there; see "A head that is also an EDB in controlled
single-worker sessions (#2301)". Such a head in a program with more than two
EDBs, more than one relation or a recursive stratum, or in a join-batch session
outside the narrow seed shape, an aggregate after a later JOIN, which both
sessions refuse, and more than one worker stay open.

A twenty-seventh bundle generalizes the controlled seed route in
`wirelog/columnar/session.c` (`wl_columnar_session_seed_edb_head_metadata`,
`WL_SESSION_SEED_MATCH_*`, `WL_SESSION_SEED_INPUT_NAME`, and
`WL_SESSION_SEED_PUBLIC_HEADER`) from `edb_count == 2` to `edb_count >= 2` for
programs with one nonrecursive relation whose head is also an EDB. The new
`three_join`, `three_join_count`, and `three_same_head` cases in `edb_head`
and `edb_head_stops_three_join[_cold]` verify uncontrolled parity, lifecycle
mutations, cold sealed/loaded inputs, stops, governor denials, and spill reads
under control; join-batch sessions outside the narrow seed shape still refuse
`three_join` with `ENOTSUP`; see "A head that is also an EDB with three or more
EDBs in controlled single-worker sessions (#2301)". More than one relation, a
recursive stratum, join-batch/C1 admission outside the narrow seed shape, an
aggregate after a later JOIN, and more than one worker remain open.
