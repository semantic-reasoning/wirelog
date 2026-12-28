# JOIN domain qualification for #2371

The [JOIN acceptance matrix](CLOSURE_MATRIX.md#join-acceptance-in-pr-2461)
maps all six #2371 requirements to their consumers and evidence. The sections
below preserve the results and open questions at each named revision. Later
sections cover the configured, streamed, prepared and recursive routes. The
matrix and the provider results on the submitted revision govern closure.

The earlier unconfigured INLINE increment started from main
`3bdf3c458bc85b91345f10d900c3fc0d94de7eea`, including merged #2377 and the
latest #2301 source changes. That increment changed ordinary JOIN source admission through
an existing bounded adapter; no price, quantum, public ABI or layout changes.
The evaluation quantum remains256.

The previous public-history/materialized-memory bundle used baseline
`8266d893`. Its original test commits `d9f7775a`/`03a863a3` were merged as
`bc32ba90`/`84ae1dcf`, followed by ledger `3bdf3c45`. That earlier bundle did
not change production C. The new ordinary INLINE admission is `8c5a28dc`, with
consuming/retirement tests `f7e234dc`. Use the reviewed PR HEAD/configuration
for subsequent certificates; earlier green runs and experimental Native/Source
snapshots are not current route certificates.

## Signed callbacks for input rule heads with long names

On main `68a8772e`, removing a host-supplied fact from a 251-byte rule-head
name produced the correct final head but lost its negative callback in
controlled observed STEP. At 252 bytes the initial seed and subsequent host
inserts also lost positive callbacks. The ordinary observed STEP delivered
the expected changes. The controlled baseline builder skipped the retired
relation at the first boundary and the seed relation at the second.

The builder now compares the complete virtual key against each registry name,
one byte per paid action including the terminating NUL. It adds retired rows
and subtracts pending seeds from the baseline under the existing reader and
reservation protocol. The `evaluation_retraction_domains_seed_baseline`
registration checks both public modes at 4, 250, 251, 252, 253, 300 and 511
bytes with a second input name differing only at the final byte. It checks
each signed delivery, exact current rows and silence on a repeated STEP.

The `evaluation_retraction_domains_seed_recovery` registration exercises a
300-byte seeded head. It cancels with the observer reading the retired rows,
then in a separate session exhausts a calibrated finite work allowance at
the seed reader. Each refusal preserves the head, both private sources and
the memory baseline with a competing reservation held. Retry delivers the
pending removal and insertion once. A separate public session applies those
deliveries to a keyed self-JOIN. It stops at a JOIN probe checkpoint and retries
the already-applied input, then checks its signed changes and snapshot against
an independent pair oracle. A later input verifies continued delivery.

This qualifies signed baseline reconstruction in the admitted seeded actor
and its callback consumer. Recursive signed-frontier composition and the
shared lifecycle and whole-path accounting obligations remain open for #2371.

## Bounded JOIN pipeline output and setup ownership

On main `153f387f`, ten of fourteen consumed pipeline variants returned an
output governed by the wrong owner. A separate one-key run returned all four
expected rows, but the first reservation covered the 952-byte producer
descriptor. Both key arrays had already been allocated without a reservation.

The raw pipeline now constructs the joined shape under the session governor,
then the LEFT or selected RHS governor in precedence order. Each consumed
SEMIJOIN/ANTIJOIN derives its output governor from its own operands. FILTER and
terminal MAP preserve that provenance even when the first governed operand is a
later probe RHS. An unavailable probe ends the consumed prefix. The initial key
pair, stage vector and each stage's key pair reserve their actual allocation
sizes before allocation and release their reservations after their last use.

`join_pipeline` checks the terminal owner, literal rows, multi-probe
precedence, truncation, late denial with a live peer and same-input retry.
On the one-key fixture the first reservation is now 8 bytes. An independent
GCC link with `--wrap=malloc` returned NULL for the first key allocation.
The JOIN returned ENOMEM, retained its original LEFT and restored the 2208-byte
input baseline. Its retry produced the four expected rows.

`evaluation_join_hosts_recovery` uses the compiled one-row-batch JOIN/FILTER
route. It observes an empty filtered batch followed by a nonempty one, cancels
after an ACK or exhausts work at producer completion, checks the unpublished
head and retries with the peer reservation still held. The retry acknowledges
64 input batches and publishes the 28 qualifying pairs. With ThreadSanitizer
or Linux ASan/UBSan on x86-64 or ARM64, `evaluation_join_hosts_recovery` runs all
cancellation histories and `evaluation_join_hosts_recovery_work` runs the
work-limit histories. The executable's `recovery` argument exercises both in
order. These checks cover the reached pipeline boundaries. Signed frontier
composition, shared lifecycle and whole-path Native/Source/carry accounting
remain open for #2371.

A three-build strict-mode replay held a real peer while running a usable
SEMIJOIN followed by REDUCE. With 4096 bytes left, the prior output-owner fix
returned ENOTSUP. An intermediate stage-accounting change returned ENOSPC.
Checking the known materializing successor before allocating execution storage
restores ENOTSUP. A missing first probe can still decline the pipeline.

For an evaluating SNAPSHOT that reads the same cold RHS in two JOINs,
`evaluation_cold_evaluating_twice_sources` runs the sealed scan and JOIN
checkpoint stops under ThreadSanitizer or Linux x86-64 GCC ASan/UBSan. Its companion
`evaluation_cold_evaluating_twice_session_sources` runs the full ordered
publication sweep, allocation faults and memory denials for both sealed and
loaded inputs. The `evaluating_twice` argument runs all of these histories.
Each group compares the retried public result with its uncontrolled session.

## Ordinary/cache local completion in PR #2413

The complete17-item [ordinary/cache inventory](ORDINARY_JOIN_CACHE_ACCEPTANCE.md)
is COMPLETE-local. It is the current authority for ordinary nonmaterialized
key/product/projection/predicate, source/representation/metadata, policy/cap,
allocation/error and reached-owner contracts, including actual differential,
private, primary and filtered cache consumers. Each item has named current
executable evidence, independent literals and its real guards/destination.

The runtime bundle repairs live/deferred differential pin availability, typed
canonical RHS reuse, first clone/growth error propagation and full RHS predicate
compilation with atomic failure. Natural31/32/33/65 predicate histories,84 exact
tag/context mappings, real selectors/append provenance, genuine shared/stamped
sources, independent physical pair/projection oracles, finite missing allocation
prefixes and three cache-family consuming cycles finish the identified ordinary
local gaps. No ordinary inventory item is deferred to a new PR.

Materialized/cache equivalence, pipeline RUNNING/consume/ACK/FINISH, recursive
scheduling, full caller/Native/Source/carry and hosted platform certification
remain distinct containing work; #2371/#2300 remain OPEN. Local Linux checks do
not certify hosted MSVC/TSan. The table under “Reused evidence and remaining
acceptance” below records that current boundary. Earlier increment descriptions
and numeric test counts are historical checkpoints: their “remaining ordinary”
phrases are superseded by the completed17-row inventory, not new residual tasks.

## Materialized result-cache admission under pressure

The cache compares logical result cells with its 100 MiB payload limit before
taking ownership. An oversized result stays with its caller. Pinned results
retain their byte and slot charges, including while awaiting eviction. On a
capacity miss the cache checks whether eligible LRU victims can actually make
room before removing the first one. Releasing a pin permits a subsequent
exact-limit insertion.

Ordinary CROSS and raw differential keyed JOIN can publish an already-accounted
result directly when every cache slot is pinned. The memory admission fixture
checks all output tuples, observes zero stack-copy admissions and checks the
released output credit. These cases cover direct materialized JOIN consumers.
Compiler selection, recursive/pipeline intersections and whole-path accounting
remain open under #2371.

## Materialized warm-result policy increment

Two real result-cache defects are repaired in `wirelog/columnar/join.c`.
With identical two-row input and cap2, a warm ordinary materialized JOIN
previously succeeded while its cold equivalent returned EOVERFLOW. A warm
internal raw-DIFF materialized result similarly bypassed strict batching,
returning success where its cold equivalent returned ENOTSUP.

The governed independent stack copy now follows the existing inclusive output
cap, high-water and shared-counter contract. It accounts only the logical
prefix through the first refusal, with no second charge for the cached owner.
Disabled limits retain peak-only behavior, selected shared policy takes priority,
saturation stays in the existing primitive, and empty output performs no
spurious zero-row check. Copy admission still happens first under the authentic
cache pin; current ENOSPC/ENOMEM precedes row charges. A refused completed twin
is destroyed before stack publication. Warm/cold allocation traces are not
claimed identical.

Configured batching bypasses result-cache lookup, preserving the original
key/type, strict/exclusion, row-fit, fallback-reason and actual producer decisions.
It does not clear the cache or change successful miss insertion/owned fallback.
A refusal retains its original valid cache owner; successful insertion may
replace an owner, and later unconfigured reuse authenticates the current entry.
Controlled literal-materialized admission and compiler selection are unchanged.

The existing `memory_admission_join` executable adds33 internal cases to147,
for180 cases total; these are not33 new Meson registrations:

| Named evidence | Finite consuming contract |
|---|---|
| `test_materialized_cache_output_policy` (22) | Genuine ordinary/raw-DIFF seeds and independent complete tuples/schema; below/equal/above/disabled caps, nonzero shared prefix, empty-at-cap and saturation; exact cache/twin credit, policy-restored hit and real cold clear |
| `test_materialized_cache_copy_failure` (6) | Real peer-held ENOSPC through completed return versus actual payload NULL ENOMEM; borrowed/owned LEFT disposition, mixed cap1 admission priority, pin0, exact rollback/retry, source snapshot invalidation and final governor0 |
| `test_materialized_cache_batch_policy` (5) | Warm ordinary CROSS, raw-DIFF materialized, genuine bounded ordinary keyed, empty CROSS and too-small row budget; strict refusal, exact permissive reason, actual producer counters, shared output once and later unconfigured hit |
| `run_excluded_diff_case` (retained) | Existing combined exclusion/strict oracles now retain the materialized cache across refusal instead of clearing away the hit |
| `evaluation_materialized_body_*` (existing78) | Actual natural compiler K-fusion lineage and controlled preserved-body/public histories; this destination remains ordinary/materialized=false, distinct from the direct literal-cache consumers |

Frozen fixtures linked to their preceding actual production revisions reproduce
18 output-policy and5 configured-policy failures. Current Clang, GCC and
ASan/UBSan each pass92 affected registrations; native216 replay passes all28
previous recursive/multiworker CI failures and188 cold/cache consumers. Complete
native non-ABI validation of the output-policy commit passes1557 with11
conditional skips; it predates the configured lookup guard and is supporting
pre-integration evidence. The combined runtime's complete ASan/UBSan non-ABI
campaign passes1552 with16 conditional skips across1568 registrations. Current
ABI checks pass26 with1 conditional skip; the unchanged-input114-check contract
campaign supplies109 passes with5 skips after the unchanged size fixture is rerun using
canonical TMPDIR. Production no-hook and all five CI contracts pass.

The additional1693-registration attempt is not a pass: two unchanged benchmark
Git-fixture contracts hit120-second watchdogs, followed by six deliberate
interruptions. Calibration passes its isolated85.67s replay. The plan fixture
still exceeds120s; its exact unchanged-main inputs complete all13 functional
assertions with exit0 in479s. Those immutable Git/snapshot/benchmark overlay
inputs do not consume the repaired C paths. No watchdog or assertion is relaxed;
the remaining benchmark-fixture limitation and interruptions are retained rather
than counted as passing. Hosted published-SHA CI is separate from these local
results.

These finite result-policy contracts do not complete materialized selector,
empty/nullary/wide/metadata/representation/cache-equivalence products, recursive
scheduling, RUNNING/consume/ACK/FINISH or containing Source/Native/carry and
platform certificates. F05, #2371 and #2300 remain OPEN. Existing ordinary/cache
local completion is unchanged.

## Historical implementation increments

## Configured no-tail INLINE policy increment

This historical #2380 increment starts from merged #2378, main `803381f1`. That merge contains
ordinary INLINE admission `6a895a0e`, physical-lane/recovery tests `d0d794ff`
and its ledger `803381f1`. The configured dispatch repair is `14f07675`;
expanded qualification is `cd4e4d99`. All36 earlier public INLINE histories
have an RHS predicate and bypass the otherwise eligible configured host.

Before this repair, six unfiltered keyed cases (left/right/both INLINE,
strict off/on, bytes256) returned controlled ENOTSUP while raw succeeded
with literal `(7,8)`. Nonstreaming host HOLD now authenticates INLINE through
the existing bounded reader. It retains RHS selection, key/type work and
strict successor/cache/row-fit policy before draining through ABORT and
handing off to ordinary controlled JOIN. It does not enter the compound-
excluding batch producer. At that checkpoint, streaming candidates retained zero admission flags;
the next increment below supersedes that refusal.

`evaluation_join_inline_policy` runs89 finite scenarios:

- 40 original matrix cases: left/right/both INLINE plus scalar control,
  strict off/on, fitting/undersized bytes, empty left, materializing successor
  and selective streaming tail. Scalar controls witness PRODUCE; successful
  INLINE controls witness actual ordinary gather with HELD descriptors.
- 18 numeric cap cases test limits1/2/3 against literal two-row output in
  permissive and strict modes. Equality refuses with EOVERFLOW.
- 12 authentic canonical arrangement-pin cases test usable versus stale/
  rebuild-deferred pins and bytes256/1. Stale-pin EBUSY precedes row-fit refusal.
- 18 internal descriptor cases test malformed-map EINVAL, SIDE ENOTSUP and
  unknown-kind EINVAL before row-fit/successor policy. Only the controlled
  descriptor is corrupted; raw is an uncorrupted semantic reference.
- One generated two-head successor consumes same-name transaction-private
  RHS while an actual stale public RHS pin stays held. No canonical-cache
  walk occurs. Pin pressure applies only to controlled execution; raw has no
  equivalent transaction-private publication and supplies literal results.

Refusals preserve pending input and no output, with positive work and cleanup0.
For no-tail nonempty refusals, restoring metadata/policy and releasing pins
permits reset/retry on the same session/input. Policy knobs and descriptor
corruption are explicitly internal fixtures, not public setter coverage.

The three `evaluation_join_inline_configured-*` modes add27 public histories
(observed STEP, plain STEP, evaluating SNAPSHOT; three INLINE shapes; healthy/
CANCEL/WORK), bringing the total with previous modes to63. They use unfiltered
keyed compiler-selected plans and strict off, including STRING/FLOAT physical
lanes and STRING output. Initial empty, RHS/left append, RHS removal and
unchanged repeats match independent literal images and signed differences.
Stops occur after real matching gather with INLINE readers HELD; old public
head/content, source snapshots/maps, pending input and absence of early
callbacks/tuples survive. A real reset retries successfully; final governor
reservations are zero.

Clang23 host suite108/108, GCC16 focused7/7 and ASan/UBSan focused7/7 passed
on the integrated code/test tree before this ledger-only unit. Strict numeric
policy, numeric cap boundaries and typed strict-off histories are separate
certificates, not a complete typed-cap/strict-recovery cross-product. No new
INLINE ENOSPC pressure certificate was supplied. At that checkpoint, full
selector/cache reuse, streamed INLINE producer/ACK and selective-tail caps,
materialized INLINE, signed timestamps/weights and containing Source/carry
remained OPEN. The streamed increment below adds finite evidence. #2371
and #2300 remain OPEN. Final broader results belong to the published PR HEAD;
MSVC and LLVM22-specific tidy evidence remain outstanding locally.

## Streamed INLINE producer and consuming increment

This historical #2384 increment starts from merged #2380, main `675d8441`. Before the repair,
six fitting strict-off/on left/right/both INLINE cases returned controlled
ENOTSUP while raw produced literal `(7,8),(9,10)`. There are three matching
JOIN candidates, including rejected `(7,6)`, but only two post-FILTER survivors;
cap3 distinguishes genuine streaming from ordinary intermediate materialization.

The configured host now admits INLINE for a legal streamed keyed JOIN. Direct
prepare independently authenticates the actual dual reader and validates the
compound map in resumable chunks of at most eight logical entries. Existing
phase values1..14 stay unchanged; LEFT_MAP15/RIGHT_MAP16 carry cursor/physical
width across prepare actions. NONE keeps its existing debit/phase sequence.
Physical typed keys feed the existing producer, whose scratch batches are scalar.
INLINE SEMI/ANTI probe RHS remains unsupported. No-tail INLINE still takes the
previous strict-preflight/ordinary-consumer handoff.

At ENTER, the parked INLINE Original must be the ready prepare's exact left
source, bound to the actual owner/host/control/attempt and both held gates.
The by-value serialized move and restore protocol remains intact. Restore does
not rerun forward Original admission after CANCEL/WORK. Source readers outlive
restore and are then released by the existing finite prepare retirement.

`join_batch_controlled_setup` adds18 direct prepare cases and separate authority
checks. Left/right/both INLINE with nine logical map entries complete as typed
scalar batches with four literal duplicate pairs and four unique ACK generations.
A max_work1 map action returns at cursor8/physical-width9; the next action can
observe genuine CANCEL/WORK before the intentionally malformed ninth entry.
Footer refusal leaves scratch unpublished. Copied, partial, wrong-source,
wrong-thread, wrong-id/inactive-control readers cannot confer authority. Real
writers remain excluded while readers are held and succeed after genuine drain;
reset/fresh preparation on the same sources returns to the saved live-source
reservation baseline after prepare drain. Final source teardown reaches zero.
Malformed NONE/INLINE maps, unknown kind and SIDE retain explicit protocol errors.
Here max_work counts prepare actions: one map action can debit1+256+88 logical
work. It is not a monetary upper for the whole nested call.

`evaluation_join_inline_policy` now runs141 finite scenarios (the previous89,
nine ENTER/restore cases and43 additional streamed-policy cases):

- The earlier selective shape2 now succeeds for fitting INLINE and witnesses
  PRODUCE, scalar consumers, unique before/after ACK and held prepared sources.
  Additional cap1/2/3 cases cover all three INLINE shapes, strict off/on, bytes64:
  equality with the two surviving rows refuses; cap3 succeeds despite three
  matching candidates. Six all-rejected cases succeed at cap1 across real batches.
- Six undersized-byte cases distinguish strict refusal from permissive ordinary
  fallback. Twelve fitting/undersized valid/stale canonical-pin cases check actual
  cache policy. Controlled strict stale pins return EBUSY before row-fit. The
  legacy raw streamed arrangement pointer API instead reports ENOMEM for the
  same stale pin, including undersized bytes. This observed errno difference is
  explicit; these cases do not certify raw/controlled error parity or fix that
  legacy pointer-API diagnostic.
- A second generated two-head case consumes a transaction-private streamed RHS
  despite a held stale same-name public pin. Pin pressure applies to controlled
  execution only; unpressured raw supplies the independent semantic comparison.
  No canonical cache walk occurs. The original no-tail case remains intact.
- Exact parked/restored pointer/ownership/delta state, malformed helper authority,
  terminal zero-row schema exchange and CANCEL/WORK after exchange are checked.
  The source's Original control remains stopped while separately funded restore
  succeeds. Reports retain the first cause with positive work and cleanup0.

The18 `evaluation_join_inline_streamed_*` test registrations add156 public
histories: observed STEP/plain STEP/evaluating SNAPSHOT, strict off/on, left/right/
both INLINE and the finite fault partitions below. Together with the unchanged
36 filtered ordinary and27 configured no-tail histories, the file runs219.
The streamed plans include a real accepting/rejecting row-local numeric FILTER,
a MAP `x+1` composition, STRING/FLOAT prefix lanes, FLOAT keys and STRING output.
The typed predicate is numeric `x<flag`; STRING function expressions retain their
existing materializing policy. Literal images and signed differences are derived
independently of both raw and production expression evaluation.

All streamed histories cover initial empty, mixed accepted/rejected matches,
RHS/left append, removal and unchanged repeat. Duplicate input remains in the
ordinary controls; streamed cap histories use distinct input facts so the cap
boundary measures pre-DISTINCT post-consumer extent rather than final set size.
Each streamed shape exercises healthy execution, CANCEL/WORK at genuine consumer
rejection and before/after generation2 ACK, and successor cap overflow/retry.
Only the FLOAT-key GENERAL producer adds CANCEL/WORK after the first private
cell write: the INT-key producer has no equivalent cell checkpoint. These are
156 selected histories, not a full fault/site/type cross-product.

Successor failures retain exact public head/content, pending input, source maps/
snapshots and zero early callbacks/tuples. Reset retries the same pending input
without duplicate eventual events. Successor cap3 refuses at three survivors;
cap4 retry succeeds despite more intermediate candidates. That live policy knob
is an internal controlled-only pressure fixture; raw stays unpressured. Both
sessions ultimately agree with literal output and every final governor is0.

Clang23 host tests126/126, GCC16 changed tests25/25 and ASan/UBSan changed tests
25/25 passed on the integrated code/test tree. U1 also passed six affected
producer/source components. These results do not replace MSVC CI or LLVM22 tidy.
Local poll/interval derivations are recorded in
[OPERATOR_SOURCE_ACCOUNTING.md](OPERATOR_SOURCE_ACCOUNTING.md#streamed-inline-join-local-intervals).
They distinguish tariffs from SOURCE distance and do not certify containing
caller/return or inherited correlated carry. At that checkpoint, full cache/
selector intersections, materialized INLINE, INLINE probe RHS, timestamp/weight
propagation, new INLINE ENOSPC pressure, full platform and Native/Source/carry
obligations remained OPEN. The next increment supplies finite memory-pressure
and matching-cap evidence. No row or issue is closed by either increment.

## INLINE pressure and matching-cap increment

This increment starts from merged #2384, main `37928b5f`. It changes the
existing generated history fixture and its registrations, with no production
algorithm, admission, ownership, quantum or tariff change. The five actual
failure sites and matching-cap partition below add144 finite histories to the
previous219, for363 in `test_evaluation_join_inline.c`. The policy executable
retains its141 scenarios. There are61 registered INLINE test selections.

The18 `evaluation_join_inline_pressure_*` selections run90 histories: three
INLINE source sides, observed STEP/plain STEP/evaluating SNAPSHOT, strict0/1,
and five successor failure sites. Initial empty and the old two-row public
image are verified before adding the pending input that produces three surviving
rows. Both-INLINE retains FLOAT keys, STRING/FLOAT prefix lanes and STRING
output; the right-INLINE numeric control retains its generated x+1 MAP.

| Site | Actual reached failure witness |
|---|---|
| Prepare SCRATCH ENOSPC | Phase11 after committed arrays credit, owned keys/hash-head/types/key-row and completed RHS indexing; a later real governed scratch admission refuses |
| Sink ENOSPC | One-shot SINK_SCHEMA pressure before actual row-buffer/output admission, after scalar consumer work |
| Positive-output ACK then ENOSPC | A current-successor ACK has positive output extent and genuine generation/work; a later real admission refuses with private output already acknowledged |
| Owned-prefix prepare ENOMEM | Phase8/cursor2 after committed arrays credit and allocated keys/hash-head; the next prepare allocation consumes the existing failure hook |
| Sink ENOMEM | One-shot constructor failure survives the first SINK_SCHEMA row-buffer turn and is consumed by the actual output constructor |

The budget competitor is a genuine same-address RESERVED token on the enforcing
controlled governor. It reserves actual available capacity minus one byte;
there is no budget mutation or fabricated ENOSPC. First-error observation
requires a real increase in the isolated governor's denial counter, then checks
rollback success, RELEASED state and the exact reserved-byte decrement for that
peer. Capacity returns only after the host selects the actual denial and before
mandatory cleanup. This qualifies cleanup with restored capacity, not permanently
exhausted-memory cleanup. Allocation failures instead require ENOMEM, consumed
one-shot hooks and unchanged denial count. Session denial metadata distinguishes
the two causes. Memory pressure is an internal controlled-only fixture; raw is
an unpressured semantic reference.

Every failure retains the exact controlled old head and literal image, pending
input and original source snapshots/maps, with no premature callbacks/SNAPSHOT
tuples. Reports preserve the initiating result with positive work and cleanup0.
Actual writer acquisition/release on both public input sources succeeds after
cleanup. Genuine reset retries the same pending input without reinsertion, then
independent literal images/signed differences, deletion and unchanged repeats
verify future behavior. Per-attempt ACK generations remain consecutive.
The exact peer-refund delta is a local resource assertion; no unexplained
pre-call/live-session reservation equality is claimed. Final zero is checked
after all sessions/source-owned state are destroyed.

The18 `evaluation_join_inline_cap_*` selections run54 histories under equal
internal cap pressure on controlled and raw: the same three source sides,
three output routes, strict0/1 and successor caps2/3/4 against three survivors.
Limits2 and3 return EOVERFLOW in both sessions; cap4 succeeds despite four/five
intermediate JOIN candidates. The latter witnesses actual producer/consumer/ACK
and discriminates post-consumer extent from ordinary intermediate materialization.
The FLOAT-key/STRING-output case supplies the typed boundary alongside numeric
and MAP controls. These are finite partitions, not every type-by-side product.

After controlled refusal the exact old head, input/source retention and report
assertions remain active. Both caps are raised to4. The genuine controlled
control is reset and retries its same pending input before the subsequent
removal/unchanged history; raw is called again and matches eventual literal
content. Raw status under the same cap and eventual content are qualified;
controlled transactional head rollback is a separate assertion and is not
inferred for raw. Direct live field changes qualify an internal policy boundary,
not a public setter API.

Clang23 JOIN hosts162/162, affected prepare/materialized-memory/threading
components6/6, GCC16 INLINE61/61 and ASan/UBSan INLINE61/61 passed on the
integrated code/test tree. The threading audit still covers621 exact source
sites with its unchanged negative selftests. These functional/resource results
add no new four-platform, whole-caller or Native/Source/carry certificate.
Remaining tight-memory/type/selector/cache intersections, INLINE probe RHS,
materialized/recursive representation, signed timestamps/weights, overflow and
containing lifecycle/accounting/platform obligations remain OPEN. No issue or
matrix row is closed by this increment.

## Finite scenario inventory

`evaluation_join_domains_plain` and `evaluation_join_domains_batch` each run
20 independent histories: four predicate shapes, keyed/product JOIN, and
healthy/CANCEL/WORK variants for each filtered shape (the unfiltered shape has
only its healthy variant). These are public parser/compiler-selected plans and
real `wl_session_step` calls, with no rewritten plan or synthetic owner.

| Shape | Actual generated condition | Positive destination evidence | Reference and limit |
|---|---|---|---|
| kind0 | Numeric constant argument `b(k,y,1)` or product `b(j,y,1)` | RHS evaluation phase44; private hash insertion phase28 for keyed nonempty selected rows | Literal accepted RHS values2/4, later6; rejected flag0; numeric RHS failure expressions are covered separately |
| kind1 | STRING constant argument `b(k,y,"keep")` or product equivalent | Actual scalar STRING RHS equality with session intern table, phase44 and keyed private hash | Literal accepted strings `keep`/`also`, later `next`; rejected flag `reject` |
| kind2 | Numeric constant RHS flag plus post-JOIN `strlen(y)>2` | Positive composed scalar FILTER on the real generated projected output | Only length4 values reach the post-FILTER; the short `x` row already fails its RHS flag. This is not independent post-FILTER rejection coverage |
| kind3 | Unfiltered RHS over the accepted data only | Plain keyed phase47 proves persistent row insertion; configured keyed batch requires real pipeline PRODUCE | Equivalent result control with different input data; no new persistent-reuse or identical-input cache-equivalence claim |

Every history checks a relation-qualified independent fixture reference,
projected output width and nonempty physical INT64/STRING column types, exact
signed callback differences, no duplicate events and an unchanged repeated
public call. The sequence is initial empty output, filtered all-rejected RHS
(where applicable), mixed accepted/rejected RHS, RHS append, RHS deletion and
left append. Duplicate RHS input is deleted with its actual multiplicity;
publication is checked as a set at each stage. Both controlled and uncontrolled
successful results must independently match the fixture reference; the raw
result is not used to compute the expected answer.

The initial registry assertion deliberately permits missing OR empty. After the
first evaluation the actual RHS registry relation must be present-empty. This
does not certify a separately selected naturally absent registry route.
Phase7 records only the engine's `used_delta` boolean. It is not a source
identity, FORCE_DELTA/forced-empty or full selector-matrix certificate. The
phase47 diagnostic is also used by empty-filter recipe validation; filtered
cases' printed counts must not be interpreted as persistent indexing. Only the
unfiltered keyed/plain assertion excludes that alternate producer.

CANCEL/WORK histories stop at RHS row1 after two genuine evaluations, following
an earlier nonempty public output. They assert the exact stop result, old
public-head identity and content, retained pending input, no early signed
events, nonzero performed work and zero cleanup error. A genuine control reset
retries the same session and pending input. The WORK injection asserts a real
`charge_attempt(..., UINT64_MAX)` refusal; it is not an independently derived
primitive exact/one-short boundary. Final governor reservations must be zero
after both sessions, control, plan and program-owned intern bindings are freed.

## Actual materialized selection and memory pressure

The original twelve scalar `evaluation_materialized_body` modes retain the natural compiler K-fusion lineage,
whole-SCC selection and authorized preserved-body identity. Its owned child
JOINs have no primitive materialized flags. This accepted equivalent route is
not a controlled materialization-cache hit.

The existing plain/batch, strict/output-policy and CANCEL/WORK/ended-generation
modes remain registered. Two new modes add actual enforcing-governor admission:

| Mode | Reached boundary | Required result and recovery |
|---|---|---|
| `batch-memory-first` | Selected body's JOIN preparation has committed arrays, before initial publication | Genuine peer reservation consumes available governed capacity; producer must select ENOSPC and increment its denial counter; no published image/events |
| `batch-memory-successor` | Same authentic preparation after the first9-row public image and new pending input | Same denial while previous `path`9 and `plain`5 contents remain visible, with no new events and pending input intact |

Peer bytes are derived from the actual governor's usable and reserved totals.
The token stays owned until the first producer error hook observes the actual
ENOSPC/denial. That hook releases peer capacity before mandatory cleanup, and
the token must reach RELEASED. The completed report preserves ENOSPC, positive
work and zero cleanup error. Reset/retry uses the same session/input and then
checks the existing independent literal `path`9→12→6 and `plain`5→6→5 histories,
exact signed events, unchanged repeated calls and final zero governor bytes.

The raw session shares the successful reference fixture but does not receive
the same injected pressure. These modes prove controlled admission/recovery;
they do not claim equal-pressure raw denial or an allocator ENOMEM result.
Existing `batch-error-ended` separately qualifies the injected allocation error
and first-error-versus-ended-Original behavior.

## Preserved K3 bodies consuming INLINE EDBs

This increment starts from merged #2387, main `6b95b661`. It adds66 finite
INLINE-EDB histories to the twelve original scalar materialized-body modes,
for78 `evaluation_materialized_body_*` selections. The separate ordinary INLINE
history file remains363 histories with its141-scenario policy executable in61
selections. No runtime algorithm, policy, ownership protocol, tariff or quantum
changes in this increment.

The natural programs declare `edge(p:pair(symbol,float) inline,x:int64,y:int64)`
and scalar INT64 `path`/`plain`. Three recursive path occurrences and one static
INLINE edge occur in left, middle or right body position. Compiler-generated
K3 lineage and the exact plan-owned opaque identity are required; expanded K
sequences contain real materialized JOIN hints. The actual controlled private
preserved body instead has three ordinary, opaque-free, materialized=false
JOINs. This qualifies materialized-equivalent preserved-body consumption of
INLINE EDBs, not a controlled literal-materialized/cache-hit primitive or an
INLINE recursive head.

Independent literal chain references give `path`7->9->5 and `plain`5->6->5:
five initial edges plus `(1,5),(2,6)`, then appended6->7 and `(3,7)`, then
removing3->4 leaves five base edges with no four-edge-derived path. These sets
are independent of raw and the evaluator. Observed STEP checks exact signed
relation-qualified differences; plain STEP installs no observer; evaluating
SNAPSHOT omits delta observers and checks full path/plain tuple images after
actual mutations. Unchanged repeats are separate checks. Heads remain scalar
width2 INT64; STRING/FLOAT values belong to the EDB prefix, with physical x/y
lanes2/3. No FLOAT recursive key or signed timestamp/weight product is implied.

The18 healthy histories cover three placements, three public routes and
plain/configured batch execution. Actual selected-body bindings and whole-SCC
witnesses exclude scalar companion work from the INLINE counters. Ordinary
consumption observes actual HELD sources, descriptor/storage readers, map and
typed prefix, displaced keys and matching gathers. Configured late-INLINE
consumption observes the real selected op's INLINE RHS, dual readers, owned
arrays and complete nonempty RHS index, then that op's producer/ACK/completion.
Stages0/1 require positive gathered rows or positive-output ACK. Deletion may
have no derived output: actual INLINE RHS hash work or nonempty-left/RHS
preparation and positive producer completion qualify that reached no-output
work. Legal empty SCC visits cannot alone satisfy the separate positive stage
witnesses.

The48 additional policy/recovery histories are finite partitions:

| Partition | Cases | Actual boundary |
|---|---:|---|
| Strict or cap1, all placements/routes | 18 | Both sessions independently return ENOTSUP or EOVERFLOW; clear strict/raise cap128 and retry the same facts. A scalar companion may refuse before INLINE consumption, so this is mixed-body policy evidence rather than an INLINE-specific refusal or cap equality with the final recursive head |
| Successor CANCEL/WORK, all placements/routes | 18 | After publishing path7/plain5, append6->7. Stop actual HELD INLINE matching gather for left/middle or completed owned/indexed INLINE preparation for configured right; no INT-key private-cell stop is invented |
| Right INLINE prepare ENOSPC/ENOMEM, initial/successor and all routes | 12 | Match the actual selected-body op and nonempty INLINE RHS/left. Deny governed SCRATCH after owned arrays/index, or consume a one-shot allocation failure after keys/hash-head prefix and committed arrays credit |

Controlled failures preserve exact old path/plain heads and literal images (or
the genuine initial-empty state), pending input and original edge snapshot/map,
with zero early signed/tuple delivery. Reports retain the selected cause with
positive work and cleanup0. Raw policy refusal status and eventual literal/signed
history are checked, without imposing controlled pre-cutoff rollback guarantees
on raw. Policy fields are internal; raising them is not public setter coverage.
Faults are disarmed before genuine control reset and same-pending-input retry;
subsequent removal and unchanged calls still match the independent references.

The six observed/plain STEP WORK cases deliberately retain the genuine parent
Origin/transaction and admitted metadata while child/receipt/native cleanup is
drained. Read-only retained-owner observations require the actual binding,
positive metadata bytes, EVALUATE/PENDING and closed generation, without a
platform-size constant or assumed active private financier. The real source
writer and valid public insert/remove, Snapshot and try_destroy remain EBUSY;
the latter retains its caller pointer and emits no tuples. Every public report
field and source/head snapshot stays unchanged across these protected probes.
Plain STEP has no observer and supplies the unambiguous pending-parent Snapshot
exclusion case. After real reset/retry, a freshly looked-up live input accepts
a writer. Snapshot WORK, CANCEL and the tested positive-error dispositions
instead permit immediate writer acquisition. Cleanup0 is therefore not a claim
that every parent lease/metadata owner disappeared at every stopped return.

Both sessions share the enforcing governor, but only controlled preparation
receives injected memory pressure; raw runs before that injection. A real
same-address RESERVED competitor consumes actual available capacity minus one.
A genuine selected ENOSPC/denial-count increase precedes checked rollback,
RELEASED state and exact peer-byte decrement, restoring capacity before mandatory
cleanup. ENOMEM instead requires the intended consumed allocator knob and no
denial-counter increase. This qualifies restored-capacity cleanup, not permanent
exhaustion; final governor zero follows destruction of both sessions and all
governed source-owned state. No unexplained live-source total-zero or complete
intermediate financial-baseline equality is asserted.

Clang23 JOIN hosts228/228, affected prepare/source-shape/threading checks5/5,
GCC16 materialized-body78/78 and ASan/UBSan materialized-body78/78 passed on the
integrated code/test tree. Exact621-site threading audit and its negative
selftests remain unchanged. These results supply no new MSVC/TSan runtime,
complete platform or Native/Source/carry certificate. Controlled literal-
materialized cache hit/pin/reuse, full/delta/empty selector products, cold/wide/
nullary and other compound products, recursive metadata and containing lifecycle/
accounting obligations remain OPEN. No matrix row or issue is closed.

## Ordinary JOIN consuming INLINE sources

The previous direct `a(i,pair(x,y)),b(x,z)` controlled route returned ENOTSUP
although uncontrolled execution returned `(1,7)` and `(2,8)`. Ordinary JOIN
now calls the existing owned INLINE-admission reader for both input sides.
The shared helper admits INLINE only for opcode JOIN; SEMIJOIN/ANTIJOIN retain
zero admission flags. The reader validates the arity map in charged chunks
of at most eight entries under its original descriptor/owner readers. Existing
retained BEGIN/END, physical metadata and gather/retirement paths are reused.
No raw fallback, new representation or widened support gate is introduced.

`evaluation_compound_sources` replaces that exact ordinary refusal oracle with
literal success on observed STEP, unobserved STEP and evaluating SNAPSHOT. It
checks actual fused JOIN keys `col1`/`col0`, projection0/4, direct INLINE source
publication, source identity/map retention and final governor zero.

`evaluation_join_inline_observed`, `_plain` (unobserved STEP) and `_snapshot`
each run four generated programs with healthy/CANCEL/WORK variants:36 histories.
Batch/output environment overrides are cleared for these ordinary routes.

| Program | Actual INLINE input and physical mapping | Predicate/result evidence |
|---|---|---|
| kind0 | Left compound occupies lanes0/1, key is col2, value col3; scalar RHS key col0 | Numeric RHS constant flag plus a genuine joined `y=0` rejected by `x<y` |
| kind1 | Right compound occupies lanes0/1, key col2, value col3, flag col4; scalar left key col0 | RHS flag after compound lanes, accepted/rejected rows and post-JOIN comparison |
| kind2 | Both sources INLINE; left STRING/FLOAT prefix before key col2; right STRING value inside its compound | Typed reader snapshots; accepted flag and matching short string reaches JOIN gather, then fails `strlen(y)>2` |
| kind3 | Same typed sources, actual zero-key product | Independent product reference and non-vacuous STRING post-FILTER rejection |

The STRING/FLOAT prefix's physical lane types are observed. This is not FLOAT
result-arithmetic or timestamp qualification. Expected values come from explicit
logical fixture facts and key selection, independent of raw output and the
production expression evaluator. Source kinds/readers and current physical
columns are read from the authentic owned JOIN context. Phase17 decodes its
actual row; phase18 witnesses matching row gather. The predicate-false row has
an accepted RHS flag and is witnessed at gather before its absence is checked
in the final literal result. This resolves rejection on these new INLINE
compositions; the old kind2 positive-only scalar history above remains limited.

Each history goes from empty RHS to populated output, then appends input,
removes an actual single RHS fact and repeats unchanged calls. Left duplicate
input is intentional; this is not duplicate-RHS deletion coverage. Observed
STEP checks exact signed set differences; SNAPSHOT checks complete tuple images.
CANCEL/WORK is injected at row gather with both source records currently HELD
and the selected side's current descriptor INLINE. Accumulated history bits
cannot satisfy that stop condition. The prior nonempty head/image, pending
input and source snapshots/arity maps must remain unchanged, with no early
events/tuples, exact report cause and zero cleanup error. Genuine control reset
retries the same session/input; successful destruction leaves governor zero.

Eight separately labelled constructed internal `evaluation_join` cases exercise
both sides: valid ordinary INLINE admission, malformed-map EINVAL, and unchanged
SEMI/ANTI ENOTSUP. They are admission-boundary evidence, not generated selectors.
The existing SIDE refusals remain. This increment does not qualify configured
strict/batch or output/memory-policy INLINE products, materialized INLINE,
complete selectors, timestamp propagation, cache pins/reuse or full Source/carry.

## Persistent JOIN indexes and selected-source histories

This increment starts from merged #2389 on main `51216670`. The focused
`evaluation_join_cache_*` fixture adds six healthy histories and36 selected
CANCEL/WORK histories. Every history uses the same logical input script in
three sessions: the actual default controlled profile, deliberately
`diff_enabled=false` controlled comparison, and a diff-disabled raw reference.
The default is asserted as returned by Session creation and left unchanged.
The disabled comparison also disables append optimization, so this is a
whole-evaluation/private-index semantic comparison, not an isolated cache-only
work or resource comparison. Each session has its own enforcing governor and
each controlled session its own control.

Natural programs use five scalar INT64 output heads. `first` and `mirror`
share canonical scalar RHS key0; `reverse` uses key1; `exact` uses key0+1;
`filtered` has a genuine RHS flag1 expression and private selected-row index.
The left input is either scalar or has a real STRING/FLOAT INLINE prefix,
with physical join keys displaced to lanes2/3. The RHS remains canonical
scalar INT64. Persistent INLINE/non-INT64 RHS and literal-materialized result
cache execution are not activated by this increment.

An independent logical fact-set enumerator specifies each head without using
raw output, production hashing or expression evaluation. Initial left facts
are(1,1),(2,2). Flag1 RHS endpoint facts are(1,1),(2,2),(1,2),(4,4);
a rejected duplicate-valued(1,2,0) and a
unique rejected(2,7,0) distinguish predicate work from observable rejection.
The latter is present in unfiltered output and absent from `filtered`.
Duplicate left insertion requires real input/index work but no new set output
or signed events; it is not FORCE_EMPTY selector evidence.

An empty public bootstrap establishes the session before BOTH sides are
populated. This reaches the general public transaction for the first nonempty
call without forcing an internal route; it does not claim that the first-ever
dense plain STEP selects this cache path. The mutation script then appends
left(4,4), appends/removes RHS(4,2,1), repeats left(4,4), changes both sides with
left(9,9)/RHS(9,9,1), and removes that RHS row. All five images and exact
relation-qualified signed differences on observed STEP are independent of
another execution. Plain STEP has no observer; evaluating Snapshot collects
full tuple images after mutations. Unchanged calls are separate checks.

Actual authorized dynamic bindings, capture-only framed child/current JOIN
and HELD source reader/gate identities bind observations. Typed INLINE prefix
map/types/values and the physical displaced keys are checked. Full RHS is the
actual canonical public EDB binding with its current snapshot. Default scalar
observed STEP selects the exact one-row appended RHS descriptor/content on the
RHS-only append, and the exact VARIABLE frontier on qualified left-only
appends. Plain STEP, Snapshot and typed INLINE-left histories select FULL RHS
in these cases. The read-only selected-source observation neither creates a
source nor forces selection. Phase7's used_delta flag alone is not the oracle.

The default full path builds three key-signature indexes and shares a sibling
request; warm left-only calls reuse the actual index objects and initialized
bucket/link contents. Successful flat registry relocation is permitted.
RHS mutation may already invalidate published index generations/extents before
evaluation, so comparisons capture the post-mutation/pre-call image. The
scalar observed RHS-delta call leaves that image untouched and uses an ephemeral
private index; it does not key the full-source registry with a delta descriptor.
Removal and both-input changes rebuild against current canonical snapshots and
indexed extents. Real build phase47 is restricted to the actual nonempty
unfiltered current build op, excluding its overloaded empty-filter recipe
meaning. Phase48 proves persistent candidate/probe work, not necessarily a
matching gathered result. The filtered private sibling separately reaches the
unique false RHS fact and its required literal output.

The36 recovery histories cover scalar/INLINE left, three routes, CANCEL/WORK
and three distinct actual sites: warm validation/reuse, insertion of two real
RHS rows into a new private index, and a warm persistent candidate probe. Every
fault preserves the exact published registry container/count/signatures/index
payload and old five-head pointers/images, pending input and both input
snapshots/maps/types/cells, with zero early events/tuples. Capture occurs after
public mutation; an invalidated prior index is not called usable for new facts.
Genuine control reset retries the same facts without reinsertion. Fresh retry
work witnesses and future updates/removals/unchanged calls remain mandatory.

At these sites private differential transactions/readers are disposed for
WORK as well as CANCEL, unlike the prior preserved-recursive WORK case. Both
actual input writers reacquire immediately. STEP retains a logical PENDING
retry state and a fixed descriptive RESERVED completion slot; it is not an
active WAIT_SOURCE owner or retained transaction/metadata credit. The public
Original report remains separate from that slot's inert report. Snapshot
instead has SNAPSHOT_RETRYABLE and an INERT completion slot. Reached STEP
insert/remove/Snapshot protection and frozen report/input/index observations
are finite assertions; no universal destruction refusal is implied. Final
governor zero follows complete teardown, not a claim of an intermediate
financial baseline or containing Source/carry certificate.

Validation and reproduction for the final code/test tree are recorded below.
Other selector/empty/pin/materialization/type/representation and signed metadata
products, current platform validation and containing Native/Source/carry remain
OPEN. No issue or matrix row is closed.

## Persistent cache policy, admission and pin increment

This bundle starts from merged #2391, main `719db75f`. It adds32 selected
histories to the earlier42 cache selections, for74 registered
`evaluation_join_cache_*` histories. The executable commits are `a13cc9c2`
(caps), `1a09dd1f` (resources) and `a63e469e` (pins). Production algorithms,
supported domains, quantum, tariffs, public ABI and memory prices are unchanged.
Every new history retains the independent five-head fact-set reference and
future append/removal/rebuild/unchanged-call checks of the preceding increment.

| New modes | Selected histories | Actual predicate |
|---|---:|---|
| `cap4`, `cap5`, `cap6` | 12 | Scalar observed/plain/Snapshot and INLINE-left observed, three initial caps each |
| `image-denied`, `build-denied`, `key-nomem` | 15 | Scalar observed/plain/Snapshot and INLINE-left observed/Snapshot, three distinct resource sites each |
| `pin-held` | 5 | The same five resource representation/route pairs, genuine canonical RHS/key0 pin |

The cold cap partition sets the same internal numeric policy in default
controlled, diff-disabled controlled and raw sessions after empty bootstrap.
Independent logical facts yield five first/mirror JOIN pairs before DISTINCT,
including the two flag-distinct RHS facts projecting to `(1,2)`, and four set
rows. Actual authorized first/mirror phase20 output extent proves caps4/5
refuse with EOVERFLOW; cap6 succeeds at extent5. Both controlled refusals retain
empty old heads, exact published registry and inputs, pending facts and no early
delivery. Raw supplies equal-cap status only, without a transactional rollback
claim. Caps are cleared and genuine controls reset for same-pending-input retry;
cap6 is also cleared after the first stage before future calls. This is an
internal cold numeric cap certificate, not a public setter or warm/complete
policy cross-product.

Resource faults target only the default controlled profile. Warm stage1 image
admission is denied before the image/slot reserve; stage5 replacement-build
admission is denied after actual image/slot initialization and all three prior
entries copied, before build credit. Both bind the current authorized first/
mirror JOIN, canonical RHS and actual transaction progress. A same-address
RESERVED peer consumes current available governor capacity minus one byte;
real denial-counter increase, ENOSPC and session denial metadata are required.
The peer stays RESERVED through completed public failure, preserved initiating
report and cleanup0, then checked rollback returns exactly its bytes and reaches
RELEASED. Other cleanup refunds may increase available capacity before that
rollback; no fixed global intermediate balance is asserted. This qualifies
cleanup with the competitor still held, unlike earlier restored-capacity cases.

`key-nomem` instead binds the actual admitted key scratch0 before index selection,
with scratch1 still uninitialized, exact key-byte extent and a witnessed failed
physical allocation. ENOMEM preserves the existing published warm registry and
does not increase governor denials. The countdown hook stays at0 until explicitly
reset to-1 before retry; teardown also requires it cleared. This is pre-index
JOIN-buffer failure, not persistent-image/index malloc coverage. At that
checkpoint those malloc sites remained unqualified by an allocation hook; the
allocation increment below adds finite evidence at eight controlled boundaries.
Both resource and pin histories
retain exact old heads/content, pending facts, input snapshots/maps/types/cells,
published index payload and zero early delivery, then reset and retry without
reinsertion. The other controlled profile and raw are unpressured whole-history
semantic comparisons, not equal-pressure resource/error certificates.

`pin-held` acquires a genuine differential pin on the published canonical RHS/
key0 index after stage0. Exact entry/index/generation/snapshots, the authentic
source reader and one-pin count are asserted. Stage1 mutates LEFT only; RHS
writer acquisition returns EBUSY. At that checkpoint the controlled image-entry check rejected
that held pin with ENOTSUP. The runtime increment below supersedes that refusal. Public
failure preserves the pin, registry location/payload, heads and inputs. Registry
snapshots compare pins, pending and deferred flags; the sole one-pin exception
requires the actual live pin's exact session/entry, and all older modes retain
zero-flag invariants. Release restores the exact pre-pin registry image and
permits writers before same-input retry, warm reuse and later RHS rebuilds.
This is internal authentic-pin setup consumed by public evaluation, not a new
public primary-cache producer, deferred invalidation or eviction certificate.

The integrated executable tree passed Clang23 JOIN hosts302/302 and five related
serial/arrangement/cleanup checks. All74 cache selections passed GCC16 and
ASan/UBSan. Formatting and diff checks passed. These are local code/test-tree
results; the following ledger commit changes documentation only. MSVC/hosted CI
on the published HEAD remains separate evidence. Final governor zero follows
complete teardown, not an intermediate financial certificate. Persistent typed/
compound RHS, materialization-result cache, remaining expression/selector/
metadata/policy products, deferred/eviction behavior, reached lifecycle and
containing Native/Source/carry obligations remain OPEN. No row or issue closes.

## Present-empty, rejected and refill cycles

This bundle starts from merged #2396 on main `79a5b502`. Three executable
commits (`31ba92dc`, `cfe1d82a`, `26746e8e`) add30 selected histories to74
previous cache selections, for104 `evaluation_join_cache_*` registrations.
No production algorithm, supported domain, quantum, tariff or public ABI changes.

Six healthy cycles cover scalar and STRING/FLOAT INLINE LEFT over observed STEP,
plain STEP and evaluating Snapshot. A separate duplicate-free public input script
keeps the Boolean logical fact reference independent of evaluator output and
avoids the earlier script's duplicated LEFT insertion. The natural five heads,
default controlled profile, deliberately diff-disabled controlled comparison and
raw reference are reused. At every stage all five literal images/types, exact
relation-qualified signed observed differences or Snapshot tuples, once-only
events and unchanged repeats are checked independently.

The script populates LEFT(1,1),(2,2) and RHS(1,1,1),(2,2,1),(2,7,0), then removes
the accepted RHS facts: `first` retains(2,7) while `filtered` is genuinely
all-rejected. Removing the last RHS fact leaves an existing typed canonical
zero-row descriptor, then RHS(1,1,1) refills it. Removing both LEFT facts leaves
a scalar or mapped typed INLINE zero-row input. RHS(2,2,1) is appended while LEFT
stays empty; LEFT is then refilled, followed by unmatched LEFT(4,4), matching
RHS(4,4,1), its removal and separate unchanged repeats.

Current authorized JOIN/occurrence observations bind HELD self/control/attempt,
descriptor/owner readers, identity/generations/extents, physical types, INLINE
maps and displaced keys. The reached typed zero-row descriptors use real scalar
HELD readers; bare flags are excluded before those assertions. Actual
`delta_source` output under the recursion guard distinguishes canonical FULL
(including present-empty RHS) from exact nonempty append descriptors and LEFT
frontiers. Default scalar observed RHS appends use the exact one-row override,
including when LEFT is empty; LEFT refill/unmatched append binds its actual
VARIABLE frontier. This does not certify a nonNULL empty override, missing
relation or FORCE_EMPTY. Empty output alone supplies none of those predicates.

Every head must reach the final schema field. Empty inputs bypass later
probe/gather/private/persistent row work and preserve the post-mutation registry;
all-rejected nonempty RHS instead requires real false-row predicate work for
`filtered`, without that head's accepted/private rows. Refill rebuilds all three
key signatures against canonical current RHS extents/snapshots; later warm work
requires four actual reuses and unchanged index identity/payload. Input mutation
may legitimately invalidate the previously published cache before evaluation.

The24 interruption selections use scalar observed/plain/Snapshot and INLINE-left
observed:16 no-output cases and eight refill cases, each with CANCEL/WORK.

| Reached stop | Actual work witness | Fixed stopped-return disposition |
|---|---|---|
| Present-empty RHS | Unfiltered first/mirror final schema field, nonempty LEFT and canonical RHS0, before output construction | CANCEL drains; WORK on selected STEP routes retains the authentic phase8 Original/transaction, admitted metadata and both input leases; Snapshot WORK drains |
| Nonempty all-rejected RHS | Actual filtered false row selection completed, final schema field, no accepted/private rows for this head; earlier siblings performed real index work | Both causes drain the private transaction/readers |
| LEFT refill after RHS growth | Actual key0 phase14 build occurrence followed by consecutive phase47 rows0/1, after both hash-link writes | Both causes drain the private index image/readers |

The refill identity is the authenticated session/control/attempt/generation,
plan/op/occurrence, canonical source snapshot, key and private-image-slot tuple.
Phase14 follows new arrangement installation; no claim inspects transaction
source fields assigned after that hook. Filtered empty-recipe phase47 cannot
satisfy this unfiltered nonempty build tuple. Pending observations are invalidated
on watch/plan transition/reuse and sequence completion; retry must perform a new
two-row build under a different active attempt. This is not opaque uncommitted
allocation-address/payload qualification or every-signature interruption.

All failures preserve exact public old heads/content, pending facts, input
snapshots/maps/types/cells, post-mutation registry and no early delivery. Reports
retain the initiating cause, positive performed work and cleanup0. Retained STEP
WORK requires the authentic Original, real admitted metadata, closed generation,
drained child state, PENDING and both writers EBUSY; disposed cases require
completed-state invariants and writers that acquire. Reports and all returned
owner observations stay frozen across protected probes. The financier active bit
is observed/frozen, not an all-platform financial certificate. Genuine reset
retries the same pending facts without reinsertion, verifies new successful
site/build work and writer release, then completes future changes/repeats.
WORK injection is an actual oversized charge refusal, not an independent
primitive exact/one-short boundary. Final governor zero follows full teardown.

The integrated executable tree passed Clang JOIN hosts332/332 and seven related
serial/source/cleanup checks, with GCC and ASan/UBSan cache selections104/104 each.
Formatting/diff checks passed. These local executable results precede the ledger
commit and do not replace hosted/MSVC validation. The selected failure matrix
is not the entire healthy representation/route product. Bare/missing/empty-
override/forced selector, wider/nullary/typed RHS and expression/policy products,
materialization-result cache, signed timestamps/weights, deferred/eviction and
containing lifecycle/Native/Source/carry obligations remain OPEN. Main's cold
LEFT JOIN support is reused context under #2301, not a new cold certificate here.
No matrix row or issue closes.

## Controlled persistent-index allocation failures

This bundle starts from main `13218aca`, after the empty/refill increment and
merged cold JOIN-aggregate source support. It adds40 selected allocation-failure
histories to104, for144 `evaluation_join_cache_*` selections. The three
executable units cover image/slots, copied metadata and replacement build
prefixes; the ledger is a separate fourth commit. No production cleanup defect
was exposed by these injections.

A narrow `WL_SESSION_TEST_HOOKS` callback receives only the actual active
control/attempt, explicit allocation-site tag and requested bytes. Returning true
requests NULL from the allocation wrapper at the selected controlled diff-attempt
malloc boundary; there are eight distinct sites.
The existing ENOMEM returns and reservation/pay/checkpoint/commit/ledger/drain
sequence remain unchanged. Without test hooks the expressions expand directly
to the original malloc byte counts; the production library contains no new
callback/helper symbol. This is deterministic allocator-boundary fault injection,
not an OS allocator-exhaustion campaign, raw allocator interception, new public
fault API or opaque transaction/ownership inspection.

All40 histories use the natural five-head programs and existing independent
logical fact reference, selected over scalar observed STEP/plain STEP/evaluating
Snapshot and typed INLINE-left observed STEP. Faults affect only default
controlled execution. Diff-disabled controlled and raw profiles remain
unpressured semantic references; they do not certify equal-pressure errno or
resource parity. All104 earlier registrations and source/site/oracle assertions
remain. Each new registration retains unit/tsan/JOIN-host labels and a120-second
watchdog; the suite label is not evidence of a TSan runtime execution.

| Selected allocation boundary | Histories | Actual partial prefix at refusal |
|---|---:|---|
| Image / slots | 8 | Warm stage1 with three published signatures; image credit admitted before image NULL, or full image zero-initialization and slot admission before slots NULL |
| First / second copied name / key array | 16 | Warm existing-entry copy; exact phase2 slot and site, complete image/slot initialization, prior name-byte/key-cell copies. Second-entry faults add one complete preceding metadata pair; keys faults add the current copied name |
| Replacement header / keys / hash heads / next links | 16 | Stage5 both-input mutation requires a stale key0 replacement. Header NULL follows build admission; keys NULL follows initialized header, retained governor and moved/committed credit. Heads/next NULL add successful preceding array allocations |

Allocation extents come from actual native structures and independently derived
fixture counts: the image includes all five heads' operations plus two reserved
suffix slots each; names and key extents bind actual copied entries; build
bucket count is the power-of-two bound for twice the current canonical RHS row
count. Build sites require no phase14 index installation, no row insertion or
bucket initialization and exactly the expected allocation/copy prefix. Keys
and heads are allocated, not yet populated, before next-link allocation. A
pre-malloc callback alone proves no allocation success; reaching the next
unchanged checked operation/copy establishes the preceding successful prefix.

Each failure authenticates the current JOIN/op/source under authorized dynamic
bindings and canonical nonempty FULL RHS. Exactly one selected NULL must yield
initiating ENOMEM with positive work, cleanup0, unchanged governor denials and
false budget-denied metadata. Fixed disposed/completed state, no live private
transaction/cleanup/retained owner and actual available input writers are
required. Exact old public heads/content, input descriptors/snapshots/maps/types/
cells, post-mutation registry container/signatures/generations/initialized index
payload, pending facts and zero early callbacks/tuples survive the failure and
protected probes; reports remain frozen. Mutation may already invalidate the
old index before the baseline is taken.

The callback clears before genuine reset. Retry uses a different active attempt,
permits all allocations, completes real copy/build work and checks the same
pending facts without reinsertion against every independent head/delivery image.
Build-failure modes alone append a post-recovery unmatched LEFT(8,8) stage after
RHS removal: scalar observed binds its exact VARIABLE frontier; all four real
warm reuses, no indexed writes and unchanged index identity/payload are required.
Later changes and unchanged repeats preserve signed once-only or Snapshot
results. Full teardown leaves the callback clear and governor reservations zero;
no unexplained intermediate total-resource equality is claimed.

The final executable tree passed Clang JOIN hosts372/372 and20 affected serial/
source/arrangement/cache/pin/drain components, plus five ABI/header/threading
contracts. GCC and ASan/UBSan each passed144/144 cache selections; formatting and
registration checks passed. These results precede the ledger-only commit and
supply no local MSVC/TSan-runtime or hosted published-HEAD certificate.

These are finite one-worker serialized, controlled-only, current-width existing-
entry/key0 fault partitions. New-signature metadata, wider counts/keys/types,
concurrent fault injection, competing first-error histories, all selector/policy/
representation products, deferred invalidation/eviction, materialization-result
cache, signed timestamp/weight and containing Native/Source/carry/platform
obligations remain OPEN. No opaque private allocation-address/payload, full
financial certificate or complete malloc-failure product is inferred. F05a,
#2371 and #2300 remain OPEN.

## Ordinary JOIN with a live differential pin

Ordinary controlled JOIN previously returned ENOTSUP when a valid published
index pin prevented relocation of its registry. It now treats that cache as
unavailable before starting an image and evaluates through the existing charged,
governed private hash index. This is a runtime success-path change, not a new
raw fallback or a test-only qualification increment. Configured batch/strict,
started-image and conflicting-transaction protocols retain their own paths.

The read-only preflight keeps pending or unpinned-deferred ENOTSUP and malformed/duplicate/
name/generation/overflow errors as errors. Every registry/name/pairwise action
has its existing128 charge and a stop footer; it allocates no image and changes
no pin or transaction state. With N entries, M plan operations, J included JOIN
names and B name bytes including NUL, additional actions are N+1 normally, or
3N+M+J+B+N(N-1)/2+3 while pinned. This is extra bounded work at unchanged unit
prices, not an unchanged whole-call total or containing Source/carry certificate.

The five existing pin-held histories now require committed independent literal/
signed/Snapshot output with real private indexing and zero persistent image
activity, retaining exact pinned registry payload/location/source/generation
and writer exclusion. Deliberate release restores the registry and writer access;
future unpinned calls use normal persistent work. Two scalar observed private-
insertion CANCEL/WORK cases retain the external pin through internal disposal,
genuine reset and same-input retry. Internal malformed-state probes ensure an
earlier pin cannot mask later protocol errors. The public query changes from
ENOTSUP to success; no public API, quantum or price constant changes. Wider
policy/deferred/eviction and platform/Native/Source/carry obligations stay OPEN.

## Genuine deferred differential invalidation

A live pinned index can legitimately receive an invalidation request. Previously
that deferred flag still caused ordinary controlled JOIN to return ENOTSUP.
The same read-only availability preflight now admits a deferred entry only while
that entry is pinned, leaving its index and deferred reset untouched and using
the existing governed private JOIN. Pending transactions and unpinned deferred
flags remain errors; all original setup/metadata/overflow priority checks and
charged actions/footers remain intact. The action count and unit prices do not
change in this increment.

Five `evaluation_join_runtime_cache_deferred*` selections use the actual
invalidation API under two genuine pins: INT64/STRING/FLOAT keys through observed
STEP/plain STEP/Snapshot, plus actual private-insertion CANCEL and WORK. The
post-invalidation registry, payload, generation and exact external reader counts
survive success and unchanged repeat. First pin release preserves deferral;
last release resets exactly once, zeroes the index and restores writer access.
A LEFT-only change then requires a persistent rebuild against the unchanged RHS;
future mutation, deletion and stable-source reuse retain independent literal
content and delivery semantics. The deliberately private profile is separately
checked against the same logical oracle.

CANCEL disposes its internal owner. This particular acyclic STEP WORK instead
retains the authenticated EVALUATE parent, metadata credit/financier and one
additional EDB lease. The test requires that fixed PENDING disposition, frozen
report and owner across protected mutation/Snapshot refusals, then genuine reset/fresh retry
returns readers to the two external pins before deliberate release. This is not
a reader leak or a universal disposed-WORK claim. Existing fourteen malformed,
pending, unpinned-deferred and mixed-priority negative probes remain unchanged.

The ordinary/cache local completion inventory is tracked in
[ORDINARY_JOIN_CACHE_ACCEPTANCE.md](ORDINARY_JOIN_CACHE_ACCEPTANCE.md). Other
ordinary items remain pending until their integration units finish; no global
#2371/#2300 or containing lifecycle/accounting/platform closure is claimed here.

## Typed canonical RHS index reuse

Controlled ordinary JOIN now permits canonical scalar RHS INT64, FLOAT and
STRING columns in its existing charged eligibility scan. A STRING/FLOAT payload
lane no longer forces private indexing either. Other enum values and the
existing noncanonical, compound, shared, timestamp, filtered, recursive,
delta, batch and spill exclusions retain their prior destinations. The
per-column charging and existing surrounding stop checks remain unchanged;
no hash namespace or installed API changes.

The natural two-head fixture in `test_evaluation_join_runtime_cache.c` uses
real intern-backed strings and finite FLOAT keys, including public +0/-0
canonicalization, negative and positive keys. Before the change the supported
query produced correct results but indexed six private RHS rows per stable
source call. It now builds one persistent index, reuses it for the second head,
and reuses it for both heads after a LEFT-only append with zero RHS insertion.
RHS append/removal rebuild against the current canonical snapshot; subsequent
LEFT changes reuse the initialized index. The independent numeric-ID oracle
checks signed callbacks, plain STEP, Snapshot, mutations and unchanged repeats
in both default and deliberately diff-disabled whole-evaluation profiles.

Nine healthy selections cover three key/payload domains and three public
routes. Three internal interoperability selections seed an index through the
actual raw differential JOIN (not the ordinary-arrangement hash namespace),
then require the controlled public call to reuse that exact index without
rebuilding. One FLOAT CANCEL at actual persistent insertion, one real NEXT
allocation ENOMEM and one FLOAT live-pin history verify finite recovery and
composition with bounded private fallback. Stops preserve pre-call public
heads, inputs, registry object/payload/metadata and denial/report semantics,
then reset and retry the same pending facts with a fresh attempt. Public NaN
and infinity rejection is checked without changing an existing warm cache.

These15 new selections accompany the two runtime changes, not a standalone
qualification increment. The146 existing cache selections remain registered.
Broader typed/predicate/representation/policy and interruption products,
containing Native/Source/carry, deferred eviction and current MSVC/TSan runtime
qualification remain open. This does not close F05a, #2371 or #2300.

## Differential producer failure causes and ordinary reuse

The actual raw differential producer supplies the same typed index format used
by controlled ordinary JOIN. Its clone/growth failures previously fell through
to ephemeral indexing: a real clone denial could return success with a denial
flag, and a growth denial could reach a second fallback denial before returning.
Physical clone/growth NULL could also be hidden by a successful alternative.

Create/copy admission status now distinguishes invalid arguments/shape, checked
sizing and governor denial. Raw transaction copy denial returns ENOSPC;
physical NULL after admission remains ENOMEM. Capacity growth returns precise
ENOSPC/EOVERFLOW/EINVAL/ENOMEM, and both raw JOIN and the existing differential
batch caller record the current denial before abort destroys the working copy.
The producer propagates the initiating cause instead of trying another index.
Only EBUSY positively attributable to a pin in a quiescent registry remains an
availability alternative; an actual foreign transaction stays EBUSY. No stale
session/arrangement flag classifies a new physical failure.

Eleven `evaluation_join_runtime_cache_raw-*` histories pair genuine raw producer
operations with a later public ordinary cache reuse. Actual peer reservations
exercise clone and growth denial, including paired API and caller outcomes under
the same held pressure. Site-specific physical clone header/key/head/next and
growth head/next NULLs follow real admission, including a cold new-entry rollback
and an owned LEFT. Actual foreign transaction and actual pin leases distinguish
conflict from availability. Cache object/generation/hash payload, input snapshots,
source writers, no escaping error output, metadata/local reservations and peer
refund remain exact. One physical failure starts with a stale session denial flag
and must still return ENOMEM without a new denial. Retry restacks the unchanged
facts, produces independent literal rows, then a genuine controlled public call
must reuse the initialized index for both heads without rebuilding. The private
comparison profile independently matches those same literals and repeats.

These are internal shared-producer tests: normal raw public ordinary dispatch is
not claimed to select raw differential JOIN. Its actual dispatch is recursive;
existing differential/batch/recursive tests are affected-caller regressions, not
whole recursive qualification. The finite helper invalid/overflow tests retain
source storage, and existing managed growth/batch-denial tests verify the precise
errno and caller denial transfer. Other ordinary inventory items remain pending.

## Evidence and remaining acceptance at PR #2413

| Obligation | Current evidence and local state | Still outstanding for complete #2371 acceptance |
|---|---|---|
| Ordinary key/product/projection/collision and predicates | COMPLETE-local J01–J05; actual compiler/ordinary primitive/public sessions,84-tag/context map and numeric/scalar/STRING/hash/crypto/extension semantic leaves in the linked inventory | Containing caller/Native/Source and hosted platform certificate; no pending ordinary local semantic item |
| Full/delta/empty/append and signed future changes | COMPLETE-local J06/J08; exact source descriptor/snapshot/leases, explicit supported/legacy selectors, natural positive override provenance and independent signed/literal histories | Recursive/frontier producers and pipeline consume/ACK remain separate; no fabricated ordinary zero-row append override |
| Persistent differential/private and primary/filtered cache | COMPLETE-local C01–C05/P03; same-count mutation, real build/reuse, two-pin defer/hide/release, genuine primary LRU and real differential free/refund/rebuild, with actual consuming JOIN results | Materialized-result cache equivalence and containing financial/platform obligations; raw primary/filtered versus controlled differential/private labels retained |
| Ordinary representations and strict/permissive/cap policy | COMPLETE-local J07/J08/P01/P02; scalar/INLINE/shared/stamped/cold/wide/nullary actual consumers, selected-source errors, caps/duplicates and genuine negative guards | Other operators, pipeline/recursive representation intersections and containing bounds; existing SIDE/unknown/invalid protocols remain errors |
| Materialized policy/memory and future calls | Existing78 materialized-body selections plus the [warm-result policy increment](#materialized-warm-result-policy-increment):33 real direct-cache cap/shared/failure/configured-policy cases, current180-case memory fixture and preserved strict/fallback/producer ownership | Remaining materialized empty/nullary/wide/metadata/selector/representation and complete cache-equivalence products, containing bounds |
| Batch/pipeline and recursive/frontier | Existing JOIN hosts and natural recursive materialized histories remain partial for those domains | Actual operator-by-representation RUNNING/FINISH, consume/ACK and recursive signed scheduling intersections |
| Reached ordinary owner stops/retry | COMPLETE-local L01; exact disposed/retained states, reports, prepublication rollback, reset/same-facts retry and future signed changes | Remaining funding/caller/ACK cost, carry and platform qualification under #2370; local governor0 does not certify full Native/Source/carry |
| RUNNING/FINISH and containing accounting | Existing components and local interval notes | #2369 adapters, #2370 whole entry/return, Original/SOURCE identity and correlated carry certificates |

#2299 semantic machinery and #2301 source adapters are reused through explicitly
named consumers; their whole-issue certificates are not inferred. All ordinary
local gaps identified for this PR are resolved by the inventory evidence. This
bundle adds no supported-domain refusal, language/API/layout change, cap/quantum/
tariff increase or unlimited raw fallback. Hosted unavailable platform evidence
remains open, independently of completed local semantics.

## Reproduction and validation boundary

Use a uv virtual environment as required by AGENTS.md. For an environment with
Meson/Ninja already available to that environment:

```sh
uv venv .venv
. .venv/bin/activate
CC=clang python -m mesonbuild.mesonmain setup build -DmbedTLS=disabled -Db_lto=false
python -m mesonbuild.mesonmain compile -C build
python -m mesonbuild.mesonmain test -C build --no-rebuild --print-errorlogs \
  --suite evaluation_join_hosts
CC=clang python -m mesonbuild.mesonmain setup build-asan -DmbedTLS=disabled \
  -Dexamples=false -Db_lto=false -Db_sanitize=address,undefined
python -m mesonbuild.mesonmain compile -C build-asan \
  test_evaluation_join_inline test_evaluation_join_inline_policy \
  test_evaluation_join test_evaluation_compound_sources \
  test_evaluation_join_domains test_evaluation_materialized_body \
  test_relation_scalar_source_end test_evaluation_facts_sources \
  test_evaluation_empty_edb_sources
python -m mesonbuild.mesonmain test -C build-asan --no-rebuild --print-errorlogs \
  'evaluation_join_inline_*' evaluation_join evaluation_compound_sources \
  'evaluation_join_domains_*' 'evaluation_materialized_body_*' \
  relation_scalar_source_end evaluation_facts_sources evaluation_empty_edb_sources
```

The preceding #2377 snapshot had Clang23 JOIN-host101/101, ASan/UBSan16/16 and
GCC16 focused15/15. The INLINE increment (native LTO disabled) has Clang23 JOIN-host104/104 plus5
facts/compound/empty/scalar-END/serial tests, ASan/UBSan22/22 and GCC16 focused19/19,
plus formatting/diff checks.
These are the completed focused results before the documentation-only ledger
commit. The final PR body records the exact published HEAD and final broader
run; do not infer a final-SHA full-suite result from an earlier in-flight run.
MSVC and its conditional C11 actor profile have not been run in this Linux
workspace. Passing Linux tests do not close those acceptance items or #2371.

For the configured, streamed, memory-pressure and matching-cap increments,
after the same uv activation and Meson availability, the sanitizer setup above
can be followed by:

```sh
python -m mesonbuild.mesonmain compile -C build-asan \
  test_evaluation_join_inline test_evaluation_join_inline_policy
python -m mesonbuild.mesonmain test -C build-asan --no-rebuild --print-errorlogs \
  'evaluation_join_inline_*'
CC=gcc python -m mesonbuild.mesonmain setup build-gcc -DmbedTLS=disabled \
  -Dexamples=false -Db_lto=false
python -m mesonbuild.mesonmain compile -C build-gcc \
  test_evaluation_join_inline test_evaluation_join_inline_policy
python -m mesonbuild.mesonmain test -C build-gcc --no-rebuild --print-errorlogs \
  'evaluation_join_inline_*'
```

The wildcard now selects61 tests: the policy executable, six ordinary/configured
registrations, and18 each for streamed, pressure and matching-cap histories.
It selected seven at the historical #2380 checkpoint and25 after #2384.
Both executables must be compiled before using `--no-rebuild`.

For the preserved K3 INLINE-EDB increment, after the same setup and activation:

```sh
python -m mesonbuild.mesonmain compile -C build-asan test_evaluation_materialized_body
python -m mesonbuild.mesonmain test -C build-asan --no-rebuild --print-errorlogs \
  'evaluation_materialized_body_*'
python -m mesonbuild.mesonmain compile -C build-gcc test_evaluation_materialized_body
python -m mesonbuild.mesonmain test -C build-gcc --no-rebuild --print-errorlogs \
  'evaluation_materialized_body_*'
```

This wildcard selects78 tests:12 original scalar modes and66 INLINE-EDB
histories (18 healthy,18 policy,18 successor stops and12 memory failures).
The integrated Clang23 JOIN-host result is228/228, related components5/5,
GCC16 focused78/78 and ASan/UBSan78/78. These code/test results precede the
documentation-only ledger commit; no additional platform certificate is implied.

For the persistent-index/source histories, use the same uv activation and
native/GCC/ASan setups above, then compile the focused executable before each
`--no-rebuild` selection:

```sh
python -m mesonbuild.mesonmain compile -C build test_evaluation_join_cache
python -m mesonbuild.mesonmain test -C build --no-rebuild --print-errorlogs \
  'evaluation_join_cache_*'
python -m mesonbuild.mesonmain compile -C build-gcc test_evaluation_join_cache
python -m mesonbuild.mesonmain test -C build-gcc --no-rebuild --print-errorlogs \
  'evaluation_join_cache_*'
python -m mesonbuild.mesonmain compile -C build-asan test_evaluation_join_cache
python -m mesonbuild.mesonmain test -C build-asan --no-rebuild --print-errorlogs \
  'evaluation_join_cache_*'
```

The wildcard selected42 cases at the previous checkpoint: six healthy and36
recovery histories. On that integrated code/test tree, Clang23 JOIN hosts270/270, six related checks
(including serial persistent/refusal/recovery and the threading audit/selftest),
GCC16 cache cases42/42 and ASan/UBSan42/42 passed. Formatting/whitespace/diff
checks passed. Ordinary INLINE61 and materialized-body78 selections remain
unchanged. These runtime results precede the documentation-only ledger commit;
no additional MSVC/TSan runtime, platform or Source/carry certificate follows.

The previous wildcard checkpoint selected74 cases: those42 plus12 cold-cap,15
resource and five pin histories. That executable tree passed Clang JOIN hosts302/302,
related serial/arrangement/cleanup checks5/5, and GCC/ASan-UBSan cache cases74/74
each. The ordinary INLINE61 and materialized-body78 selections remain unchanged.

The preceding wildcard checkpoint selected104 cases: the previous74 plus six
healthy empty/refill cycles,16 no-output stops and eight actual key0 refill stops. Reuse the same
compile-before-no-rebuild commands above. Clang JOIN hosts332/332 and related
checks7/7, GCC104/104 and ASan/UBSan104/104 passed on the executable tree before
the ledger-only commit; no hosted/final-platform or containing Source proof follows.

The previous wildcard checkpoint selected144 cases: those104 plus eight image/slot,16 copied-
metadata and16 replacement-build allocation-failure histories. Reuse the same
compile-before-no-rebuild commands above. Clang JOIN hosts372/372, affected
serial/source/arrangement/cache/pin/drain checks20/20 and ABI/header/threading
contracts5/5, GCC144/144 and ASan/UBSan144/144 passed on the final executable
tree before the ledger-only commit. The normal production library built without
the new callback/helper symbols. Hosted published-HEAD/MSVC and containing
Native/Source/carry qualification remain outstanding.

The current cache wildcard selects146 cases: the five pin-held cases now require
success through bounded private indexing and two new pin-held insertion stops
verify CANCEL/WORK recovery. Other139 original modes retain their assertions.

The ordinary RHS compiler now preserves the full FILTER chain and fails
atomically on expression/context allocation failure. Natural31/32/33/65
predicate public sessions, shared raw ANTI/explicit SEMI, deep extension guards
and calibrated real-NULL same-program retries are recorded in
`ORDINARY_JOIN_CACHE_ACCEPTANCE.md`. This is a production correctness repair;
the completed ordinary inventory now links their consuming proof, while no
containing global row is closed by this local subset.

The ordinary predicate/source integration now has a finite84-tag/context map in
`ORDINARY_JOIN_CACHE_ACCEPTANCE.md`, real natural post-JOIN versus explicit RHS-IR
compiler/session campaigns (crypto enabled/disabled), exact created-result error/
stop ownership and selected descriptor/snapshot proofs. Registered zero delta,
forced empty, legacy initial selector compatibility, configured refusals and
natural nonempty immutable append overrides are distinguished. No zero-row public
append producer or universal selector refusal is invented. This discharges only
these local contexts; the completed inventory now links representation/cache/
policy evidence, while containing global rows remain open.

The ordinary representation/policy integration adds real shared-descriptor versus
storage-owner JOIN and timestamp/weight preservation, independent130-pair/wide
projection oracles, five integer-enum private-key consumers, unconfigured cap
priorities, actual raw permissive DELTA_RIGHT/FILTERED_RIGHT reasons and only five
missing new-metadata/later-owned-index failure representatives. Exact routes and
same-input recovery are recorded in `ORDINARY_JOIN_CACHE_ACCEPTANCE.md`. No new
engine domain/refusal or whole-path accounting claim follows; primary/filtered/
differential consuming lifecycle completion is linked in the inventory below.

Ordinary cache-family consuming lifecycle evidence now includes public same-count
differential rebuild/reuse and real active/pinned clear/refund/rebuild; raw primary
two-pin stale EBUSY/deferred eviction/lazy consuming rebuild and genuine measured
LRU victim/reaccess; and raw filtered two-pin hide/same-count owned fallback/
last-release refill/warm relation+arrangement reuse/future mutation. Existing
component cases stay intact. `ORDINARY_JOIN_CACHE_ACCEPTANCE.md` names exact
consumers and independent literals; all17 local items are reconciled there,
while no materialized/recursive/accounting/platform containing row closes here.


## Shared K-fusion worker registry initialization regression

The first hosted full-suite run exposed a deterministic shared-producer
regression that the earlier ordinary-focused local selection missed. K-fusion
cleared its shallow-copied differential registry pointers/count/cap but retained
the ancestor's reservation identity and byte counters. Current fatal error
propagation correctly returned EINVAL when the empty worker tried to grow that
registry; swallowing the error would conceal the ownership defect again.

The worker now initializes its own empty reservation at its final address and
zeros its local transaction and byte counters before allocation or cleanup. It
never releases, rolls back or moves the ancestor's token. The real K4 inline
submit observer in `k_fusion_e2e` checks EMPTY initialization, actual subsequent
worker-owned registry allocation and exact parent token/registry/hash payload
preservation; independent thirty-pair output and shared-governor teardown remain
required. Existing threaded K-fusion/TDD/recursive consumers and all28 originally
failed CI registrations are part of the expanded shared regression validation.
The precise canonical producer ENOSPC/ENOMEM/overflow/protocol contracts are
unchanged. No budget increase or errno fallback repairs this defect, and these
regressions do not certify the whole recursive/accounting containing domain.

## K-fusion empty-schema and governed merge increment

This bundle extends the compiler-selected materialized K-fusion producer from
merged #2418. It repairs two runtime boundaries, with their regressions in the
real `k_fusion_e2e` consumer rather than the mock merge test. It does not enable
controlled literal-materialized execution or close #2371/#2300.

Before the first repair, actual compiler-created K3/W1 and K4/W4 operators had
no target binding. Invoking those compiled operators in an admitted inactive
iteration with genuinely absent forced deltas returned an owned width0 result
for a real two-column FLOAT target. These are internal compiled-operator schema
witnesses, not a claim of a public wrong tuple. The compiler now owns a duplicate
of the target name before publishing the optional rewrite. Failed allocation
unwinds the unpublished replacement and retains the valid old plan; a real
170-allocation sweep observes55 safe optional fallbacks and successful
same-program rebuild/free.

All three inactive-output sites share a checked constructor. Existing targets
copy physical/declared width, names, types and accepted schema metadata through
the established new-like contract, explicitly without timestamps. Missing or
unnamed direct targets retain their width0 contract with both managed and
unmanaged allocation. Six direct controls distinguish these alternatives and a
true timestamped nullary target. Actual compiled FLOAT, STRING/FLOAT, INT64 and
33-column inactive schemas compare exact target metadata. The target binding
also feeds the existing adaptive size-class lookup; it does not change that
algorithm or imply every multiworker call dispatches workers.

Before the second repair, a real live K3 merge still succeeded outside the parent
governor when a genuine peer reservation left only one byte at its constructor
boundary. The peer stayed RESERVED through the completed producer cleanup.
Serial results-array denial also returned ENOMEM without a current denial flag,
and an admitted direct mixed-type consumer flattened EINVAL to ENOMEM.

The merge now returns checked status plus an output pointer. Final and pairwise
owned results use the actual parent governor before allocation. Typed ordering,
left-fold deduplication, branch schema and historical no-timestamp behavior are
preserved; live output aliases are those of the generated branch, while inactive
output copies its target schema. A boolean detects any rows without summing
uint32 input counts just to test emptiness. Current constructor/append causes
survive cleanup; serial scratch DENIED returns ENOSPC with the current flag,
physical NULL remains ENOMEM, and invalid schema remains EINVAL. Failure retires
both the final output and any owned pairwise prefix, without retiring borrowed
inputs or charging merged tuples again as new JOIN rows.

The finite consuming evidence is:

- Actual natural K3 and K4 plans, real W4 clone count4, complete literal FLOAT
  results and exactly refunded positive descriptor/metadata/payload credit.
- Admitted direct selection of one/two original compiled branches, separately
  labelled from natural K3/K4 selection, plus a real33-column live merge reaching
  dynamic row scratch and a complete independent integer row oracle.
- Genuine serial scratch pressure; after-child constructor admission pressure
  and metadata-allocation failure injection; and after-owned-prefix resize refusal/failure.
  The prefix case adds65 genuine self-loop facts to the chain, producing66 rows
  and reaching resize beyond the unchanged64-row initial output capacity.
- Thirteen consuming configurations distinguish ENOSPC from ENOMEM at the
  selected boundary, prove no failed output, keep peer credit RESERVED through
  cleanup, retry the same session/compiled op/input and end with zero credit.
  A GNU linker-wrapper companion reaches the real serial results calloc NULL
  and verifies unchanged denial count, exact scratch refund and literal retry.
- A real internal mixed-type branch consumer verifies EINVAL and unchanged
  borrowed inputs; it is not a claim that a naturally generated invalid program
  is supported. Existing primed parent registry/worker token isolation remains
  asserted by the actual threaded/inline ownership fixtures.
- A natural raw public empty/insert/repeat/remove/refill history matches complete
  independent images. Existing78 natural controlled preserved-body selections
  and33 direct ordinary/raw-DIFF cache-policy cases remain distinct and intact.

The original successful parallel before probe's global denial count included a
failed optional worker delta-pool allocation, not a selected merge failure. A
forward-only reserve wrapper localized the actual call. New cause assertions
sample at the after-child merge boundary, excluding earlier optional attempts;
no stale global denial counter selects the result status.

Validation on the integrated runtime is recorded below. All test names are
matched to current registration manifests, with distinct log bases; optional
skips are reported separately. The standalone production library excludes test
hooks. Hosted MSVC/ARM/macOS/TSan results are outstanding until those jobs run.

- Clang, GCC and ASan/UBSan focused selections:84/84 each.
- Complete native non-ABI campaign:1558 pass,10 conditional skips,0 fail
  (1568 exact unique registrations).
- Complete ASan/UBSan non-ABI campaign:1552 pass,16 conditional skips,0 fail
  (the same1568 registrations); address and undefined instrumentation active,
  LTO disabled, and the existing b_lundef=false link configuration retained.
- All28 prior recursive/multiworker regressions and all78 natural materialized
  registrations are actually OK in both complete campaigns.
- Relevant ABI/public-header/export/no-hook and five CI contracts:11 pass,
 1 optional testhook-provenance skip. That skip is not a provenance pass.
- D1 additionally passed216 explicit native regression consumers and10 actual
  acceptance/constructor selections before D2; they are historical unit evidence,
  not substitutes for the integrated campaigns.

The complete campaigns precede the final rebase onto main98bf8761, whose only
change is three dependencies inside the disabled fuzz build. Rebase verification
matches all runtime/test source hashes,426 native and426 sanitizer target hashes,
18 focused GCC target hashes and all build options. All three84-test focused
selections pass again. Enabled test commands/names/timeouts/environments remain
equivalent; Meson only reordered independent shared-library directories (with
proven disjoint library basenames) and an unordered build dependency list. The
complete results are retained as evidence for those identical binaries, not
mislabelled as newly executed full campaigns after the rebase.

This qualifies only finite scalar/empty/wide schema and retained merge-result
admission/error/cleanup boundaries. Dynamic row scratch and every dispatch array
are not newly covered by a complete financial certificate. Remaining materialized
predicate/selector/representation/cache-equivalence and signed recursive/pipeline
products, lifecycle intersections, full Source/Native/carry accounting and hosted
platform qualification remain OPEN. O04/F05/F05a and #2371/#2300 do not close here.

## Exact long-name insertion-delta selectors

The compiler creates the complete `$d$` plus relation identifier. The former
256-byte raw consumer buffers and explicit byte255 paid terminators instead
selected a truncated key once the source identifier exceeded252 bytes. This
was a correctness defect: a genuine delta could disappear from branch liveness
and source selection, or a shorter prefix relation could be consumed.

Before the repair, a natural raw K3/W1 chain with a300-byte IDB name returned
six of12 independently expected pairs; K4/W4 returned12 of30. Both reported
success. Short and252-byte K3 names returned12/12, while253 bytes reproduced
the missing-six result. Controlled natural K3 Snapshot already returned12/12;
it remains a healthy control, not evidence of a controlled natural failure.
After the repair, all natural K3 boundaries return12/12 initially and long K4
returns30/30, followed by complete independent append/remove/repeat images.
The K4 history observes48 genuine worker clones; K3 takes its actual serial route.
Separate admitted direct/framed numeric VARIABLE, composed VARIABLE and JOIN
consumers missed a genuine303-byte delta name and incorrectly consumed a
255-byte prefix decoy. Those registries are explicitly constructed consumers,
not natural public append overrides.

Raw VARIABLE, shared ordinary/raw-DIFF JOIN selection and eval-plan liveness
now use exact virtual prefix+name lookup. It hashes the same unsigned bytes as
canonical registry lookup and retains existing lazy hash and linear fallback
semantics. No concatenated scratch key is allocated; optional lazy hash building
still uses its existing governed allocation contract. Paid numeric, composed
and JOIN lookups consume the full immutable name through their existing charged
byte actions. No tariff, quantum, cursor layout, eligibility mode, public API,
cache key or source ownership protocol changes.

The finite registrations are:

- `evaluation_materialized_selectors_hash`: true long key versus prefix decoy,
  suffix sibling, short candidate, holes, unsigned UTF-8, insertion/retraction
  distinction, lazy/built hash, actual built-miss linear fallback and genuine
  governor-denied optional build with exact linear success and final zero credit.
  The post-build hole-fill case is a direct registry control.
- `evaluation_materialized_selectors_natural`: actual compiled K3/K4 and
  materialized hints, short/252/253/300 boundaries, independent complete chain
  images through initial/append/repeat/plain full-rebuild remove/repeat, natural
  controlled K3 Snapshot and actual positive K4 worker-clone observations.
- `evaluation_materialized_selectors_cache`: raw VARIABLE and actual ordinary
  and raw-DIFF materialized JOIN source switches, independently specified
  four-column output, delta flags, actual same-source cache hits and cross-source
  misses, AUTO/left-delta/full/absent/empty and read-only retraction controls,
  branch liveness, pin/governor cleanup. This is direct materialized execution,
  not a new controlled materialized-cache route.
- `evaluation_join`: admitted paid JOIN lengths252/253/300, full/empty/prefix-only
  alternatives, exact descriptor/snapshot/delta flags and both reader leases.
  Its real charged lookup checkpoint reaches byte257 before CANCEL or calibrated
  finite WORK refusal; ACK/cleanup/report, reset and raised-limit same-input retry,
  genuine future delta append and repeat retain complete literal outputs.
- `evaluation_numeric_plan`: the existing251/252/253/511 source test now registers
  full delta keys and distinct prefix decoys, retains actual raw parity and adds
  independent complete row checks. Both real numeric-source and composed hosts
  consume compiler-produced FILTER/MAP fragments with explicitly selected admitted
  FORCE_DELTA. Exact descriptor/generations/leases, positive selection, empty and
  prefix-only negatives, actual delta cursor257 CANCEL/WORK, real report/reset,
  same-fact retry and future mutation/repeat are checked independently.

The late stop checks observe real paid work; they do not move a cursor or assign
an accounting counter to force eligibility. JOIN uses its existing observational
checkpoint and local charged loop, while numeric/composed consumers retain their
persisted source cursor. A control stop is reported in stop_reason/result with
zero execution_status and cleanup_status under the existing report contract.
The direct stopped frames retain no installed output; original registry snapshots
and the JOIN borrowed-left stack remain unchanged before reset. This is not a
claim about unobserved public callbacks or all WORK parent-retention products.

Existing78 natural controlled preserved-body selections,33 direct cache-policy
cases and merged scalar/empty/wide governed-merge evidence remain separate.
They are not counted as newly added long-name products.

Validation on the integrated runtime:

- Clang, GCC and ASan/UBSan focused selections:93/93 each.
- Explicit native broader regression replay:229/229, including all28 prior
  recursive/multiworker CI regressions.
- Complete native non-ABI campaign:1573 pass,10 conditional skips,0 fail;
  complete ASan/UBSan campaign:1567 pass,16 conditional skips,0 fail. Both
  select the same1583 exact unique registrations. Native skips are conditional
  tidy/SBOM/performance checks and the optional full-fixture
  `crdt_correctness_full` correctness gate; sanitizer additionally skips six
  rotate-latency configurations. Skips are not passes or waived failures.
- All28 prior regressions and all78 materialized-body registrations are actually
  OK in both complete campaigns.
- Relevant ABI/public-header/export/no-hook and five CI contract checks:
  11 pass,1 optional testhook-provenance skip. Actual standalone no-hook passes.
- Address and undefined instrumentation is verified in actual changed-source
  compile commands; LTO is disabled. Hosted MSVC/macOS/ARM/TSan remains pending.

The final ledger is documentation only. Runtime evidence is reused after exact
comparison of1151 non-document tracked source hashes,427 native/427 sanitizer/
22 focused GCC target hashes, build options and effective test registrations,
commands and environments. These are identical executable results, not claimed
new full executions after a documentation edit.

At this insertion-selector checkpoint, long observed removal returned EOVERFLOW;
read-only `$r$` consumers above do not remove that separate producer limit.
The natural remove history uses a short EDB and supported plain full rebuild.
Remaining materialized predicate/type/representation/cache-equivalence products,
signed recursive/frontier/pipeline and lifecycle intersections, complete
Source/Native/carry accounting and hosted-platform qualification remain OPEN.
This finite selector repair does not close F05/F05a, #2371 or #2300.

## Observed EDB removal and typed retractions

Observed removal used a 256-byte buffer for the pending relation name. With a
253-byte EDB name the public remove call returned EOVERFLOW before staging any
rows. It now admits and owns the complete name. Tests exercise 252, 253, 300
and 511 bytes, including distinct names with the same 252-byte prefix.

The staged relation owns a copy of the source schema and its flat INLINE arity
map. Previously, a compiled keyed self-JOIN consuming a staged FLOAT delta on
either side returned EINVAL. With the same facts it now returns (7,9) on the
left and (9,7) on the right. Public observed STEP uses full evaluation and diff.
Its callback tests check the signed changes through repeated removals and later
inserts. The physical retirement actor validates each map entry while holding
both writers and frees the map once before refunding its metadata credit.

The six evaluation_retraction_domains tests cover public events, stage identity,
typed JOIN consumption, allocation and reader failures, cancellation and work
limits, and INLINE metadata. They verify pending state, refund and same-input
retry. The physical retirement component exercises governed and unmanaged maps
with ordinary and finite preparation, including cancellation around disposal.

Before rebasing, the complete native campaign passed 1,579 tests with 10 skips.
ASan/UBSan passed 1,573 with 16 skips. Each campaign included all 78 materialized
body cases and 28 prior recursive and multiworker regressions. The three focused
compiler configurations passed 153 tests each. The native extended selection
passed 287. ABI and CI contract checks passed 11 with one optional skip.

The seed and retired relations of input rule heads now preserve the full name.
Source inspection follows the same seed name without building an index. Recursive and
pipeline intersections, complete memory and work accounting, and hosted platform
qualification remain open under #2371 and #2300.

The compiler's four-operand recursive chain now has an exact branch oracle in
both K-fusion and flat builds. Each branch selects one delta operand and marks
its first two recursive JOINs for materialization. A single-worker session
publishes each expected pair once before and after appending an edge. The test
covers plan selection and snapshot contents. Cache reuse, bounded interruption
and retraction on this route require separate runtime evidence.

### Recursive recovery and cold/warm output policy

The compiler-selected K=4 single-worker chain now exercises observed STEP and
plain SNAPSHOT. During an append and a removal, a checkpoint after positive
JOIN probe progress injects WORK_LIMIT and CANCEL respectively. Each attempt
reports the stop, preserves the previously published relation and delivers zero
callbacks. Retrying the pending input produces the independently specified
chain closure. The observed route checks the sign and uniqueness of each change
and repeats each operation without further input.

Two-worker ordinary product and differential keyed materialized JOINs previously
returned 16 rows on a cold miss with three rows of shared allowance left.
Both now use the existing per-row output accounting when a shared counter is
installed. Cold and warm refusals consume exactly three rows and preserve the
cache and pin contracts. With the shared policy removed, retries return all
16 distinct pairs and report peak 16.

Direct ordinary and differential consumers also verify cold/warm zero-column
multiplicity, 33-column payloads, empty-to-populated transitions and same-count
mutation. A filtered result held by an external pin stays readable across two
all-rejected JOINs. After release, the rebuilt empty image can be cached and a
later accepted value replaces it. These direct cache observations and the
compiled recursive recovery observations have distinct test entry points.

Still open are operator-specific pipeline RUNNING/consume/ACK/FINISH and
signed frontier intersections, remaining representation/predicate combinations,
and reached lifecycle and whole-path accounting integration under #2370.

### Rule-local cache selection and nonlinear incremental steps

The compiler gives each recursive rule its own JOIN prefix budget (#2238).
Both the fused and flat plan tests inspect every copy of two rules joining
the same relation on different columns. Neither two-operand rule gets a
hint. When one rule has three operands, its first JOIN retains the hint.
The four-operand chain retains two hints, and the separate same-JOIN
execution still records a real cache hit at one worker.

The W1 benchmark uses `program_b` in `test_recursive_model_parity.c`,
without optimizer passes. B inserts both facts before one snapshot. B2
inserts the same facts on opposite sides of a snapshot. Counts below are
session totals immediately before teardown. A successful cache insertion
advances `mat_cache.next_identity`, including entries cleared before teardown.

| Input schedule | Successful inserts, before → after | Hits, before → after | Misses, before → after |
| --- | ---: | ---: | ---: |
| B | 46 → 0 | 2 → 0 | 46 → 0 |
| B2 | 56 → 0 | 4 → 0 | 56 → 0 |

Both versions return precisely the four ordered pairs on {21, 23}, with
an empty first snapshot for B2. The comparison links the original compiler
from `d036c832` and the revised compiler separately into the same Clang
build. The shipped CSPA W1 baseline also records zero successful inserts
in both versions and the same 20,381-row overlap hash (`85e4d567004287de`).

The #2135 public reproduction already ran to completion on the parent
runtime. The permanent regression inserts 7 and 8, snapshots, inserts 9,
snapshots again, steps, inserts 10 and steps. Its two snapshots contain
the exact three and six reachable pairs. It reads the final head directly
after the last step and requires all ten pairs on 7–11 exactly once. The
same oracle passes with the snapshots omitted. Both sequences run at one,
two and four requested workers, with a parallel-width assertion for the
multiworker final step and a one-row minimum per worker.

## Streaming capacity, typed reuse and K3 publication

The following cases run on the integrated implementation at `738bc733`.
Each case uses its own expected values and checks the owner that actually
receives the result.

| Consumer | Reproduction and asserted outcome |
| --- | --- |
| Streaming sink GROW, X.P | A compiled 257-column JOIN produces 78 distinct rows. The public fixture compares every lane and exercises doubled capacity, exact capacity, one byte short, table allocation failure, partial lane allocation and precommit failure. The sink retires one physical resource per funded action and holds overlap credit until retirement. |
| Governed replacement grid, X.V | A five-column timestamped 4-to-9 replacement tests one-short and exact retirement grants of 191 and 192. Rolling the original control to a new generation at validation, governor claim or the commit cutoff leaves capacity 4, source stamps unchanged and successor consumption zero. |
| Materialized ordinary and differential result caches, F05/F05a | A composite FLOAT/STRING key produces five physical rows. Cold and warm results preserve lane types and bag multiplicity. Both signed zeros match, interned text distinguishes keys, and input timestamps retain their signed multiplicities. Mutating a stack copy preserves the cached image. Mutating the source at the same row count forces a new miss and then a warm hit. |
| Observed K3 publication, X.R | A configured insertion produces three signed callbacks over two heads. Cancelling in the first callback delivers all three once. The next dirty removal observes cancellation with no callbacks, retains the previous heads, then delivers its exact signed changes after reset. |
| Configured K3 child birth and FINISH, S.FIN | Allocation and mutex failures at the first private financier reach public STEP and SNAPSHOT as ENOMEM before dispatch. On successful birth the final 176-unit payment precedes an owner-, generation-, limit- and consumption-checked FINISH. A surviving reference reads the frozen report and observes late cancellation on its next attempt. |

The public GROW cases are registered as `evaluation_join_hosts_growth-*`.
The timestamped boundary is in `evaluation_work`. Cache assertions run in
`memory_admission_join`. Public publication, birth and FINISH run in
`evaluation_materialized_body` through the generated preserved K3 body.

Unconfigured numeric K3 still needs its caller accounting certificate.
In separate diagnostic runs on the same code, ordinary non-C1 STEP selected
no outer STEP Source observation at the child host. Its OPERATION BANK
footer succeeded. Evaluating SNAPSHOT reached its bound outer financier
there. The certificate must identify which owner funds each reached
ADVANCE, STATUS and receipt acknowledgement, how much work remains owed
through public return and the successor, and the maximum observation
distance on each supported actor profile.

## Signed JOIN publication through batches and recursive rounds

The streamed INLINE cases in `test_evaluation_join_inline.c` observe one
generated JOIN under each public caller. The fixture runs with INLINE on the
left, right or both sides. The two-sided case has a FLOAT key and STRING and
FLOAT physical lanes. Both policy modes run the same histories.

| Actual stage | Assertion on the successful public call |
| --- | --- |
| Both left rows present, RHS empty | With INLINE on the RHS, the producer reaches DONE and exchanges the zero-generation terminal schema. The child consumes that schema, restores its frame and commits a zero-extent output. With INLINE only on the left, the empty JOIN advances one plan operation and produces no batches. |
| Initial RHS, insertion and removal | Each nonzero generation passes exchange, consumer execution and restore before its sink ACK. The next generation can start only after that ACK. The cumulative output extent is monotone, including a batch that adds no output. |
| Operator completion | The final producer work ordinal is positive. The committed JOIN advances its parent cursor over the consumed plan operations after releasing the host, governor and credit. On the observed route, the public callback history is still empty at this boundary. |
| Public completion | The completed Original report matches the attempt observed inside the JOIN. It records positive work and successful execution and cleanup. The fixture compares the public image and signed insert/remove events with its independent row reference and checks a quiet repeated call. |

The `session_frontier_parent_plain` fixture compiles the recursive rule
`path(x,z) :- path(x,y), edge(y,z)`. For each round it inspects the previous
relation, the candidate and the new frontier immediately after the actual set
difference. Their independent reference is the set of reachable pairs with
distance at most the previous bound, at most the new bound, and exactly the
new distance, respectively. Each required pair occurs once. These scalar
frontiers carry two INT64 columns and no timestamp lane.

| Public input change | Nonempty frontier sizes in order | Terminal frontier | Published path rows |
| --- | --- | --- | --- |
| Insert 1→2, 2→3 and 3→4 | 3, 2, 1 | Empty in round 3 | 6 |
| Insert 4→5 | 4, 3, 2, 1 | Empty in round 4 | 10 |
| Remove 2→3 | 3, 1 | Empty in round 2 | 4 |

Deletion rebuilds positive recursive frontiers on the remaining edges.
Observed STEP publishes the signed difference from the prior image and checks
both the recursive and nonrecursive heads. The failure variations interrupt
the real frontier source END, preserve the prior heads and retry pending input.
The nonlinear K3/K4 materialized selector cases exercise a separate execution
path. Their independent signed-history and selector assertions are recorded
above.

The accounting and platform status for #2371 is tracked in the
[closure matrix](CLOSURE_MATRIX.md).

### Funding on the generated serial recursive JOIN

The per-operation plan audit records when a lowered recursive rule or an
expanded DELTA_COPIES body actually contains a JOIN. The session census
provisions its failure reserves, including materialized JOINs. At dispatch
the captured child must still own the current plan, head and Original. The
compiler-preserved K-fusion route retains its distinct classifier and
private generation.

On the generated linear path fixture every one of the 30,740 frame calls
with a JOIN previously reached the gateway without a private financer.
After the change the same 30,740 calls have a funded Source. The three
unfunded calls on this fixture have no JOIN operation. STEP and evaluating
SNAPSHOT each refuse a real private allocation on append. Both retain the
prior six-row path and three-row auxiliary head, deliver no partial rows
and complete the same pending input on retry. Each successful phase checks
the active private control and its paid balance. Public outputs have 6, 10
and 4 paths across initial evaluation, append and removal. The STEP checks
each signed callback, and SNAPSHOT checks all rows of both heads.

On the four-operand flat compiler build, 58,892 positive-path calls with
three JOINs previously bypassed a private Source. The expanded snapshot
fixture also interrupts append and removal, and its 74,222 calls with three
JOINs all have an actual private Source. The matching STEP fixture verifies
signed delivery and a quiet repeat. Both assert the flat compiler descriptor,
positive private charges and zero K-fusion classifier entries.

### Single-head numeric recursive frames

The public numeric driver keeps a dedicated signed attempt and receipt for
its fixed seven- or eight-operation plan. It owns either one or two ordinary
JOINs. The financed host authenticates the recursive object, its plan and
relation, the saved operation, and the active body or pending receipt.
Recovery checks its own private bindings and physical receipt against the
actual frame. This preserves the established Original tariffs for the full
computation and its successor.

On the single-JOIN work oracle, all 71,568 real JOIN frame calls use the
private host after this change. The two-JOIN oracle covers 20,643 such
calls, and the successor oracle covers 69,392. Their exact public work
limits are unchanged. Ten public cases deny a real Source allocation or
exhaust the process-wide identity namespace while a Source or Native
STATUS or ACK is pending. They compare every old path and the pending
edge, prove writer access, and check zero governor credit after
destruction. After temporary ENOMEM the same input succeeds on reset.
The two-JOIN rule expects precisely odd-distance paths.

The recursive driver also uses its own captured bindings and result pointer
when its public parent stops. The mandatory Source records the five fields of
the actual frame receipt while its 224-unit metadata check is open. The
Native cleanup uses the saved recursive operation and its real frame. A
stopped parent cannot start another iteration. The registered MAIN owner
settles the closed frame's real edge reader and managed relation, then the
prepared parent finishes its existing financier. A successor receives no
work or cancellation.

The eighteen `evaluation_recursive_join_parent` trials cover a stopped
single- and double-JOIN STEP at prebirth, STATUS and actual receipt ACK.
They also turn over the Original immediately before the parent refuses, after
the first reserved physical grant has actually finished, and with a bound
numeric child and nonempty input stack at a JOIN opcode. They validate the
untouched prior report, zero successor spend, the complete previously
published path relation, its pending input, free writer and clean destruction.
