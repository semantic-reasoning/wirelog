# Serial enforcement coverage contract

Audit baseline: `0d91d02a` (2026-10-26). This is the dispatch-family inventory
for package 1 of the [closure plan](CLOSURE_PLAN.md). It records implementation
obligations, not a declaration that #1821 is implemented. A refusal proves
admission behavior only; a private operator test does not prove session reachability.

The current matrix records the completed ordinary JOIN host contract in #2297
and the serial LFTJ contract in #2298. Their current acceptance records are
[JOIN host acceptance](../2297/JOIN_HOST_ACCEPTANCE.md) and
[serial LFTJ acceptance](../2298/LFTJ_ACCEPTANCE.md). Later prerequisite sections
retain their historical scope. Worker coordination (#1822) and the remaining
serial umbrella (#2293) retain their own acceptance obligations.

## Serial acceptance baseline for #2305

Freeze the inventory at `dd5a9bdb6420afdfc4494d64851060a4e1b78124` for
comparison with the final integrated tree. It contains E01–E13, O01–O12,
F01–F10, F02a–d, F04a, F05a, F06a, F07a–b and C01–C07. These 51 entries
include mixed predicates. Keep the serial payload in E12 and the preparation
and dispatch work in F10 even where worker scheduling or host code is external.
Reconcile additions and changes per predicate on the final SHA.

PR #2290 merged as `81f244c65ccf47e316e987efe2e20ce470244b95`, an ancestor
of this baseline. For E06 see [linear UNION qualification](#g3b-default-generated-linear-union-qualification)
and `test_controlled_recursive_union_heads` for actual branch selection, exact
heads and signed events. Nonlinear plans still require separate #2302 evidence.

### E10 and F10 stable snapshot checks

In `wirelog/columnar/session.c`, the completed single-worker fixture reaches
`col_session_snapshot_controlled` and `wl_session_snapshot_prepare`. The first
256 units pay for bootstrap, then one each for the first stratum and entry.
With 257 units the entry charge fails. With 258 the first entry checkpoint
cancels. Each row prepays eight dispatch units before controlled gather.
Preparation ends source leases even on failure. Only a successful final poll
admits the prepaid delivery batch. The session frees value and metadata storage
and finishes the attempt. Callback bodies remain cooperative.

In `tests/test_evaluation_serial.c`, `test_controlled_snapshot_preparation`
checks zero callbacks and unchanged registry identity across ten stops,
including cancellation during name comparison, allocation, row gathering
and cutoff. Each reset and unlimited retry checks the raw sequence against
two named heads with 128 distinct four-column rows each, verifies reservation
balance and writer access, and compares successful work reports. Repeated
work is a reproducibility check for this fixture. The duplicate projection
separately requires three deliveries per row of one head, including with
the staging governor detached.

The INT32 recursive fixtures in `evaluation_retry` and
`evaluation_snapshot_cutoff` establish raw STEP and evaluating/stable SNAPSHOT
controls for exactly `reach(1,2)`, `reach(2,3)` and `reach(1,3)`, once each,
with STEP weight +1. Their controlled ENOTSUP assertions prove only refusal
and state preservation. They cannot qualify supported recursive execution.

This is interim evidence. Recheck #1953 and all integrated route, resource
and platform evidence (#2294–#2304) before final #2305 and #2293 acceptance.

## Reading the matrix

**R** means required serial work; **P** means parallel ownership in #1822;
**H** means the cooperative host callback boundary. R rows that are currently
refused remain required gaps. **Session**, **frame**, and **primitive** distinguish
entry levels. Test names below are in `test_evaluation_serial.c` unless a suite
is named. Existing fixtures were inspected; fresh execution is listed at the end.

Polling notation concerns logical engine work, never elapsed time:

- **A**: a charge/tail poll surrounds each billed action in the named helper.
  This establishes the local action boundary, not a bound for all nested work.
- **Q256**: the named copy/allocation/merge slice caps admitted units at 256.
- **Q64**: session preflight/scheduler caps a turn at 64 charged transitions.
- **U**: no complete finite polling proof for the whole named region. This is
  an open enforcement/qualification obligation, not an exclusion.
- **Refused**: no operator execution is admitted; any preflight work still needs
  its own bound. Static refusal and charged refusal have different report contracts.

The global maximum remains `WL_EVALUATION_CONTROL_QUANTUM` (256). A and Q labels
must be combined with nested-call, allocation and retirement audits before a
whole-route claim is made. Independent exact-work formulas and empirically
chosen retry allowances are different evidence; the latter cannot certify cost.

Stop owners: **S** = `controlled_step` and its attempt; **F** = framed relation,
child context and cleanup receipts; **B** = bound producer/runner; **L** = LFTJ
attempt and source readers; **O** = observer baseline/preparation/publication.
Ownership on cancellation/work exhaustion remains governed by #1820. EAGAIN
within a live attempt does not reset its allowance.

## Entry and scheduling edges

Source: [session.c](../../../wirelog/columnar/session.c),
[session admission](../../../wirelog/session.c),
[eval_serial.c](../../../wirelog/columnar/eval_serial.c).

| ID / family | Predicate and destination | Disposition, checkpoint / bound, stop owner | Evidence and remaining obligation |
|---|---|---|---|
| E01 / S11 | Control absent: ordinary `col_session_step`; control attached: `col_controlled_step` | R; raw execution is the disabled-control reference, not an enforcement route | `test_controlled_session_step_resume`; preserve raw semantics in every later group |
| E02 / S11 | Default acyclic, no observer: static checks → `col_controlled_step_default_preflight` → framed relation host | R, implemented restricted route; Q64 for operator/registry/name traversal and scheduler; S/F | `test_controlled_step_preflight_byte_cursor`, `test_controlled_step_preflight_work_limit_boundary`, `test_controlled_step_scheduler_empty_strata`; nested frame/cleanup regions remain U (G1/G6) |
| E03 / S10,S11 | Delta callback: legacy unary route or ordinary acyclic transaction → private captured heads → baseline/events → coordinated publication | R, ordinary scalar host implemented; charged byte/slot/schema/metadata cursors, A/Q64; 32 inherited strata maximum, child domains remain authoritative; S/F/O | `test_controlled_observed_multi`, `test_controlled_observed_wide_public`, `test_controlled_observed_transaction_budget`; typed/wide/nullary/dependent-head and empty-input execution, stops and reference parity. New expressions/representations and configurations remain G5/G6 |
| E04 / S10 | Completed observed or initially callback-free acyclic STEP plus declared-input insert/remove → private full candidates → signed comparison and atomic registry image | R, reusable ordinary route; no three-slot/four-binding cap; charged preparation, reversible old-head/staging claims, prepaid cutoff, retained cleanup; S/F/O | `test_controlled_observed_multi`, `test_controlled_observed_filter_successors`; repeated signed cycles, later-claim cancellation, no replay, reference output and stable/zero governor balances. #1820 recovery contract retained |
| E05 / S07 | Exact binary INT64 path manifest with one/two JOINs and terminal zero-worker EXCHANGE → `col_controlled_step_recursive_drive` | R, implemented restricted recursion; charged progress/private merge; S/F; general SCC bound U | `test_controlled_recursive_two_join_step`, `test_controlled_recursive_two_join_successor_stop`, `test_controlled_recursive_successor_work_boundaries`; G3 |
| E06 / S07 | Ordinary positive recursive multihead/SCC bodies | R, declared positive-arity INT64 route implemented with private synchronous rounds; charged comparison and retirement; S/F/O | `test_controlled_recursive_step_general_join_chain`, `test_controlled_recursive_transaction`, `test_controlled_recursive_transaction_successors`; observed/unobserved and insert/remove recomputation. `test_controlled_recursive_transaction_stops` and `test_controlled_recursive_transaction_shapes` qualify phase stops, multiple strata and empirical budget boundaries; differential and optimized routes remain G3b/G4 |
| E07 / S08 | Foreign active raw iteration/retraction/differential state at admission versus legal completed-host removal | Foreign states retain their refusal. Qualified scalar mutations and binary recursive removal use private bounded reconstruction; see the #2296 qualification below | `test_controlled_session_admission_matrix` remains refusal evidence. `evaluation_differential` independently qualifies natural scheduler selection, scalar selectors, legal mutation, stop/retry and signed events; physical scalar intersections are qualified in PHYSICAL_METADATA_AUDIT.md |
| E08 / S09 | Nonzero JOIN batch bytes, eligible acyclic scalar JOIN and FILTER/MAP/FULL-probe tails | Session; A/Q256, same saved attempt across producer, consumer, sink, suspension and retry; S/F/B/O | `evaluation_join_hosts`, `evaluation_join_probes`, `evaluation_join_host_lifecycle`; ordinary JOIN host qualified, worker transport remains #1822 |
| E09 / S09 | Strict/local-cap/observed policies and intrinsic pipeline declines | Session; strict eligible keyed producers execute; genuine policy refusals and bounded ordinary alternatives preserve selector semantics | `evaluation_join_host_strict`, `evaluation_join_host_policies`, lifecycle private-cap/successors/snapshots; shared worker counters remain #1822 |
| E10 / S12 | Fresh/dirty controlled SNAPSHOT versus completed STEP | R; qualifying fresh/dirty → private transaction and staging on one attempt; unrelated pending STEP EBUSY; completed → `col_session_snapshot_controlled` → charged private staging → finite prepaid dispatch; S | `evaluation_lifecycle` covers generated fresh/dirty acyclic and numeric recursive evaluation, shared attempt identity, stop/retry and live-state refusal; `test_controlled_session_snapshot_publication` covers cutoff/reference. `test_controlled_snapshot_preparation` covers charged preparation, no-output stops and retry; finite prepaid dispatch preserves the cutoff |
| E11 / S11 | Frame bootstrap, funding transfer, retained continuation, ABORT/ACK and destruction | R, implemented receipt protocol; per-transition charging, nested allocation/cleanup U; F | `test_cleanup_receipt_transfer_retry`, `test_entry_abort_and_unsupported_abort`, `test_controlled_session_step_destroy_refusal`; G6 must audit all ownership regions |
| E12 / S13 | Coordinator, >1 worker, TDD input/subpass/outbound state, shared output counter | P for worker scheduling/global allowance; serial payload still R | Static/composed refusal; #1822 owns worker integration. Serial payload obligations stay in operator rows, not excluded wholesale |
| E13 / S11 | JOIN output limit, active rollback, foreign observer, cleanup pending | R policies/admission; preserve error distinction and owner; no unrestricted fallback | `test_controlled_observed_preflight_rejections`, `test_controlled_batch_child_domain_rejection`; cross-policy matrix and post-stop resource baselines still G6 |

## Operator dispatch ledger

All twelve `wl_plan_op_type_t` values in
[exec_plan.h](../../../wirelog/exec_plan.h) are accounted for here.
[eval_plan.c](../../../wirelog/columnar/eval_plan.c) has distinct raw,
numeric-owned and composed-owned dispatches. Session admission is the first
filter; accepting an enum does not certify its metadata, representations or
expressions. The numeric/composed child validation remains authoritative.

| ID / family / operator | Controlled destination and variants | Entry level, bound, owner | Evidence / gap |
|---|---|---|---|
| O01 / S01 / VARIABLE | `wl_columnar_eval_plan_numeric_source_step`; full versus delta selection, missing/empty source, registry/name lookup, scalar materialization | Session/frame restricted; A lookup and Q256 relation lanes, nested representation setup U; F | `evaluation_numeric_plan`: `test_source_delta_modes`, `test_source_long_names`, `test_source_scan_stops`; representation/config qualification G5/G6; an INLINE compound EDB is admitted (#2301), `evaluation_compound_sources` |
| O02 / S02 / FILTER | `wl_columnar_filter_op_attempt_start_owned`; predicate decode, accepted/rejected rows, empty input | Session/frame; A decode bytes/instructions/row tails; allocation/cleanup U; F | `test_entry_generated_filter_work_boundary`, `test_controlled_observed_filter_stops`; general expression domains G5; a never-inserted EDB input (#2301), `evaluation_empty_edb_sources`; an INLINE compound input is admitted and yields a NONE output (#2301), `evaluation_compound_sources` |
| O03 / S02 / MAP | `wl_columnar_filter_map_attempt_start_owned`; projection and numeric expression output, INT64/FLOAT, integer CRC/hash | Session/frame; A decode/evaluation/copy, nested allocation U; F | `test_entry_generated_map_work_limit`, `test_entry_generated_integer_crc`, `test_entry_generated_integer_hash`; unsupported expression families G5; an INLINE compound input is admitted and yields a NONE output (#2301), `evaluation_compound_sources`; a never-inserted EDB input (#2301), `evaluation_empty_edb_sources` |
| O04 / S03 / JOIN | `wl_columnar_join_op_attempt_start_owned`; product/keyed, collisions, right predicate, projection; non-materialized ordinary route | Session/frame; A hash/probe/candidate/right-filter tails, nested source/scratch U; F | `test_controlled_session_join_step`, `test_entry_generated_right_filter_collisions_and_stop`, `test_entry_generated_right_filter_product_work_boundary`; a cancellation between public calls of a STEP whose JOIN or CONSOLIDATE is in flight, a cold left input after the cold scan attempt, and a cold right input whose copy the cold scan attempt makes, `evaluation_cold_sources`, see "Cold JOINs in controlled single-worker sessions (#2301)" and "Cold JOIN right inputs in controlled single-worker sessions (#2301)"; materialized/differential/batch alternatives F01–F05 |
| O05 / S04 / ANTIJOIN | `wl_columnar_join_probe_op_attempt_start_owned`; membership/nonmembership child | Session enum admitted, private scalar child restrictions; A child charges, whole host/config bound U; F | `test_entry_generated_operators`; complete predicate/type/fallback session matrix missing, G5 |
| O06 / S02 / REDUCE | `wl_columnar_ops_reduce_attempt_start_owned`; grouped/ungrouped COUNT and numeric aggregates | Session/frame restricted; charged input/group/sort/projection; whole region U; F | `test_entry_generated_reduce_work_limit`, `test_entry_generated_grouped_count_work_limit`, `test_entry_generated_grouped_numeric_reduce_work_limit`; remaining aggregate/type/error matrix G5; a never-inserted EDB input (#2301), `evaluation_empty_edb_sources`; a cold input after the cold scan attempt and a controlled JOIN, `evaluation_cold_sources`, see "Cold JOIN aggregates in controlled single-worker sessions (#2301)"; a controlled JOIN of a cold right input whose copy the cold scan attempt makes, `evaluation_cold_right_sources`, see "Cold JOIN right aggregates in controlled single-worker sessions (#2301)" |
| O07 / S05 / CONCAT | Composed dispatcher → `wl_columnar_merge_concat_attempt_start_owned`; stack union inputs | Session/frame; charged source/copy/handoff; Q256 managed copies, complete ownership combinations U; F | `test_generated_union`, `test_entry_generated_operators`; owned/borrowed/segmented/typed combinations G5; UNION bodies whose branch reads an INLINE EDB (#2301), `evaluation_compound_sources`; CONCAT inputs there are MAP outputs with no compound layout; `evaluation_source_shapes` and a search found no direct compound, segmented or timestamped/weighted CONCAT input in controlled single-worker sessions, and spill sources stay excluded; see "Source shapes in controlled single-worker sessions (#2301)" |
| O08 / S05 / CONSOLIDATE | `wl_columnar_filter_consolidate_attempt_start_owned`; sort/dedup, ordinary versus differential selection | Session/frame ordinary; charged comparison/copy, cleanup U; F | `evaluation_consolidate`, `evaluation_numeric_plan`: `test_owned_consolidate_successor`; differential branch F04, remaining representations G5/G6; the same compound-sourced UNION and single-rule bodies (#2301), with NONE inputs; no direct compound, segmented or timestamped/weighted input found in controlled single-worker sessions (#2301), see "Source shapes in controlled single-worker sessions (#2301)" |
| O09 / S04 / SEMIJOIN | Same owned probe child as ANTIJOIN, membership output | Session enum admitted, restricted scalar child; A child charges, whole host/config bound U; F | `test_entry_generated_operators`; SIP/predicate/fallback session qualification G5 |
| O10 / S07,S13 / K_FUSION | Authenticated serial recursive body and delta copies | R serial payload, P scheduling | `evaluation_recursive_nonlinear_recovery` and `evaluation_recursive_scalar_fusion`, worker coordination #1822 |
| O11 / S06 / LFTJ | Real default serial session → framed composed LFTJ child; source resolution/readers, allocation, copy, merge-sort, seek/join, output and retirement | Session/frame, one-worker domain including recursive static EDB chains; A scalar work and sliced preparation; complete changed source uppers ≤256 plus named narrow native/library boundaries; S/F/L/O | `evaluation_lftj_hosts` domains/recovery/failures/admission/native/metadata-native/microsteps/policy/qualification, numeric-plan exact oracles; [#2298 acceptance](../2298/LFTJ_ACCEPTANCE.md) |
| O12 / S07 / EXCHANGE | Terminal zero-worker exchange in generated recursive plans | R serial transition, P redistribution | Recursive manifest and default nonlinear recovery, worker behavior #1822 |

## Fallback and representation edges

Raw destinations must not be reached from controlled dispatch merely because an
optimized path declines. Their existence is a required integration gap unless
explicitly assigned elsewhere. No unlimited raw execution is an acceptable
controlled fallback.

| ID / family | Branch and destination | Disposition / bound / owner | Evidence and exit obligation |
|---|---|---|---|
| F01 / S03,S09 | Controlled prepared JOIN with FILTER/MAP/FULL-probe consumer and relation sink | Session/frame; producer/consumer/sink retain S/F/B, actual capacity/ACK/cleanup boundaries | Host domains/recovery/funding, probes, lifecycle; raw references and literal content |
| F02 / S09 | Intrinsic pipeline decline and relation-sink fallback | Session/frame; actual controlled ordinary JOIN destination retains saved attempt and selector processing; strict refusal remains policy-driven | Host domain/recovery, strict refusal and append lifecycle fixtures |
| F03 / S09 | Prepared producer/runner, capacity exchange, cancellation and source provenance | Session/frame/primitive; billed producer actions, same allowance through pause/replay and terminal native receipt | `join_batch_resume`, host failures/funding, lifecycle native-owner and private-cap tests |
| F04 / S08 | `diff_operators_active` selects `wl_columnar_join_diff_op` and `col_op_consolidate_diff`; trace/arrangement updates and `diff_join_batch.c` | R, refused at controlled host/numeric/composed entry; U; no integrated stop owner | `diff_join` is raw reference only. `arrangement.c:diff_registry_grow` also refuses an active evaluation attempt; G3 must integrate trace/registry/retraction ownership with #1820 |
| F05 / S03 | Materialized JOIN versus named ordinary right source | R, owned ordinary child explicitly excludes `op->materialized`; unsupported private variants must not fall through raw execution; U for required materialized path | Composed abort-support validation distinguishes materialized JOIN; `test_entry_abort_and_unsupported_abort`; execution/refusal coverage by representation still G5 |
| F06 / S06 | Raw sorted/cache inputs replaced by controlled per-attempt owned copy/sort/seek under real session owner | Qualified bounded alternative; raw cache reuse is optional, full materialized source/typed output and signed successor effects preserved; S/F/L | `test_successors`, `qualification_cache`, `test_lftj_nonoutput_seek`, `test_lftj_aggregate_successors`, raw `lftj_integration`; [acceptance](../2298/LFTJ_ACCEPTANCE.md) |
| F07 / S01,S05 | Scalar source/owned output versus retained, segmented, compound, timestamped/weighted or spill-backed relation representations | R; each child/source admission must have a disposition; no blanket representation support claimed; F / U | `evaluation_copy`, `evaluation_relation_creation`, `evaluation_output_materialization`, retained-input fixtures; qualify source rejection/materialization and signed metadata, G5. PR #2270 owns its spill-weight feature, not this audit. #2301 first bundle: INLINE sources through VARIABLE and MAP; see the section on inline compound sources. #2301: no lazy-owner, aliased, pool- or arena-owned, segmented or timestamped/weighted source found in controlled single-worker sessions, `evaluation_source_shapes`; see "Source shapes in controlled single-worker sessions (#2301)" |
| F08 / S05,S07 | Legacy recursive merge/dedup versus managed incremental candidate/union | R; `wl_columnar_merge_incremental_delta_attempt_advance` caps a call at Q256; generic legacy recursive path remains U; S/F | Restricted recursive session tests and `evaluation_work`/`evaluation_consolidate` primitives; general frontier/retraction integration G3 |
| F09 / S11 | Governor admission, allocator/Arrow release, CAS/control references, receipt retirement and registry replacement | R engine setup/cleanup; external allocator body is noninterruptible, engine copies/scans are not thereby excluded; U unless separately precharged/bounded | Allocation/copy/receipt tests establish local tariffs, not all nested bounds; G6 must name each finite region, charge before allocation, retain resources on every failure |
| F10 / S10,S12 | Observer/snapshot preparation → final poll → prepaid callback batch | H for callback duration; R for charged engine preparation/assembly/traversal/lookup, retained mandatory cleanup; O, A/Q64 before cutoff | `test_controlled_snapshot_preparation` and the G2 multihead/wide/budget fixtures cover preparation stops, late cancellation and finite publication. Nested policy/configuration obligations remain G6 |

### Concrete fallback predicates within F01–F07

The following subdivisions keep the fallback ledger tied to source decisions,
not only algorithm names. Unqualified destinations remain R with a U whole-region bound until G3/G4/G5
qualification; worker execution itself is P. The existing raw suites are
references, not interruption evidence.

| Subedge | Source decision / destination | Current controlled disposition and owner |
|---|---|---|
| F02a | Pipeline success, ORDINARY, DELTA_RIGHT and other ineligible tails | Consumed success advances the actual tail; ordinary alternatives stay controlled; strict refuses ineligible destinations after required qualification. Host/probe/strict/lifecycle tests qualify ordinary JOIN scope |
| F02b | Batch OFF, CROSS, DELTA_RIGHT, FILTERED_RIGHT, WORKER | Serial OFF/product/right-filter/delta declines use bounded ordinary destination with required key/filter processing; strict refusals remain. WORKER belongs to #1822 |
| F02c | Missing arrangement or row cannot fit batch | Controlled private index handles missing arrangement; non-strict oversized rows use bounded ordinary JOIN, strict preserves row-fit refusal. Strict fixtures include empty/schema/protected-cache intersections |
| F02d | Transaction INPUT versus materialized algorithm/LFTJ/INSERT_ROUTE | Real private transaction INPUT is generation-bound through ACK, including prior heads and append sources. This is distinct from op->materialized/CSE (#2296/#2300), LFTJ (#2298), and insertion-route policy |
| F04a | Differential arrangement/trace persistent transaction versus ephemeral hash fallback | Raw fallback must leave no transaction state; controlled entry refuses active differential mode and active-attempt registry growth. Integrated stop owner absent; G3, #1820 |
| F05a | Ordinary keyed persistent arrangement/probe bundle versus ephemeral hash; cached right filter versus operation-owned filtered relation | General serial STEP owns a private native index registry for full-right public EDB INT64 JOIN, with bounded creation/reuse/probes and a common head/index cutoff. Existing pins/pending/deferred entries refuse replacement. Filtered/private-head/batch representations retain their previous controlled disposition; this does not qualify raw cache alternatives, G5/G6 |
| F06a | LFTJ cache/probe versus owned source rebuild and raw output callback versus private owned-row append | Controlled session uses per-attempt bounded rebuild, no unlimited raw fallback; actual writer/ROW/ACK/drain ownership and precommit/postcutoff delivery qualified | Host failure/native/microsteps/policy and `test_lftj_postcut_delivery`; current-generation raw probe/pin checks; [source map](../2298/LFTJ_SOURCE_ACCOUNTING.md) |
| F07a | Scalar-source compound kind NONE versus INLINE/SIDE, declared schema/type validity, timestamps and row weights | Admission predicates differ by child; no cross-operator representation support inferred. Managed copies/readers can be bounded while a surrounding child refuses the representation; G5. #2301: VARIABLE, MAP and FILTER admit compound_kind INLINE after a metered arity-map check; ordinary JOIN also admits INLINE through the existing bounded reader (#2371); SEMIJOIN/ANTIJOIN remain scalar-only; compound_kind SIDE stays ENOTSUP at the scalar source reader, and an EDB declared with a side compound column has compound_kind NONE in sessions, with controlled make_compound after a completed evaluation admitted on the ordinary and general observed hosts, `evaluation_side_compounds` (#2301), see "SIDE compound EDBs in controlled single-worker sessions (#2301)"; no timestamped/weighted source found in controlled single-worker sessions, `evaluation_source_shapes` (#2301), see "Source shapes in controlled single-worker sessions (#2301)" |
| F07b | Retained/borrowed/owned, contiguous/segmented/spill-backed storage and empty/nullary/wide rows | Source reader/descriptor and copy helpers must preserve representation and governor state; capacity/overflow errors remain errors. Enumerated qualification combinations, not an invitation to raw fallback; G5/G6. #2301: borrowed public INLINE descriptors, empty, wide and arity-1 INLINE layouts; a controlled single-worker STEP reads a cold (spill-backed) source through a direct MAP/FILTER projection, through the aggregates the uncontrolled cold aggregate admits, through a JOIN whose right input is not a cold binding, through the COUNT, MIN or MAX after that JOIN that the uncontrolled cold JOIN aggregate admits, as the right input of a JOIN at a rule's second op after a resident left input or of the rule's first JOIN after a MAP/FILTER prefix over that input, alone or before the COUNT, MIN or MAX the uncontrolled cold JOIN aggregate admits, every JOIN of the rule having one key or more, and seal and begin refuse the other cold consumers under control, `evaluation_cold_sources`, see "Cold sources in controlled single-worker sessions (#2301)", "Cold aggregates in controlled single-worker sessions (#2301)", "Cold JOINs in controlled single-worker sessions (#2301)", "Cold JOIN aggregates in controlled single-worker sessions (#2301)", "Cold JOIN right inputs in controlled single-worker sessions (#2301)", "Cold JOIN right aggregates in controlled single-worker sessions (#2301)", "Cold multi-key JOINs in controlled single-worker sessions (#2301)", "Cold later multi-key JOINs in controlled single-worker sessions (#2301)" and "Cold JOIN right inputs after a prefix in controlled single-worker sessions (#2301)"; a never-inserted EDB through MAP, FILTER and REDUCE on the unobserved STEP; no lazy-owner, aliased or segmented source found in controlled single-worker sessions, `evaluation_source_shapes`, see "Source shapes in controlled single-worker sessions (#2301)" |

## Configuration predicates

These axes apply to the rows above; they are not a claim that every Cartesian
combination is supported. An unsupported combination stays a required gap
until the product contract justifies exclusion.

| ID / family | Axis and audited dispatch consequence | Required disposition and qualification |
|---|---|---|
| C01 / S02,S13 | Numeric expression decoder accepts column numeric variables, INT/FLOAT/BOOL literals, integer/float arithmetic/comparison, CRC/hash and numeric aggregate tags; default returns ENOTSUP | R. `expr.c:wl_columnar_expr_attempt_decode` polls bytes/digits and evaluation instructions. String/symbol/extension/library expressions require explicit metered admission or refusal, G5; no unlimited expression fallback |
| C02 / S13 | `crc32_variant` ethernet/castagnoli; `mbedTLS` disabled/enabled/auto | R. Both integer CRC fixtures exist; library crypto is not certified by numeric tests. Enabled-library paths need finite admission/error semantics or refusal before invocation, G5/G6 |
| C03 / S13 | Native C11/POSIX/Windows threading, forced `threads=posix`; serial worker count versus coordinator/multiworker | R serial ABI/thread-affinity checks; P global worker allowance. Run the same serial contracts on supported backends; existing ABI-aware work formulas must not assume LP64, G6. [#2543](#c03-and-c06-native-gcc-and-clang-serial-qualification-2543) runs the serial tests with the C11 backend on Linux x86_64 GCC and Clang; [#2544](#c03-and-c06-c11-and-forced-posix-serial-ownership-2544) checks thread ownership and cancellation on the C11 and forced POSIX backends |
| C04 / S09,S13 | Batch bytes/strict, delta selectors/right-delta and output policy | Ordinary serial JOIN host qualifies actual chosen destination, strict refusal, local cap after committed sink ACK, private rollback and retry. Shared counters remain #1822; other operator policy intersections retain G6 |
| C05 / S01,S13 | `embedded`, `ipc`, IO/plugin loader, Arrow/import/export and extension callbacks | IO/transport outside serial evaluation; R for resulting representations and expressions when consumed by an operator, H only for callback bodies. Qualification G5/G6; enabled options cannot bypass source/child admission. #2301: INLINE EDBs, with layouts from session creation and rows from host insertion, are consumed by VARIABLE and MAP; adapters unchanged |
| C06 / S13 | Android/iOS cross builds, MSVC/Clang/GCC, debug/release/sanitizers; logging ceiling, fuzz/docs switches | R serial behavior/ABI qualification; build-only tooling is not a new evaluator route. Local tests below do not certify all targets; G6 and final #1824 qualification. [#2543](#c03-and-c06-native-gcc-and-clang-serial-qualification-2543) records native Linux x86_64 GCC and Clang debug, release and ASan/UBSan rows; [#2544](#c03-and-c06-c11-and-forced-posix-serial-ownership-2544) adds GCC TSan and forced POSIX rows |
| C07 / S07,S13 | Optimizer selects LFTJ, SIP, K_FUSION, EXCHANGE or materialized JOIN | R serial work follows O05/O09–O12/F05/F06; P redistribution. Refusal today is not permission to omit a default/supported optimizer result from final coverage, G3–G5 |

## Serial options and runtime registration (#2546)

For #2304, C03 and C06 used Linux x86-64 LP64, glibc 2.44, GCC 16.2.1,
GNU ld 2.47, Meson 1.13.1 and Ninja 1.13.2. The production revision is
`eee40cc1b76f7daef6ac111939296d45dc77e857`. The test tree before this
ledger entry is `db0d75b040cc3664c094806d4e61d1c1fd9a8fc9`.
All builds used C11, `-O0 -g`, no LTO or sanitizer, the default trace
ceiling and the native threading default. The C11 link probe succeeded.
The compile database selects `thread_c11.c` and `WL_HAVE_C11_THREADS`.
#2544 covers forced POSIX and thread ownership.

| Build | mbedTLS option and selected provider | Embedded / IPC | CLI loader | CRC default | Focused / broader passes |
|---|---|---|---|---|---|
| base | disabled, none | off / off | off | Ethernet | 13 / 22 |
| full | enabled, tfpsacrypto 1.2.0 | on / on | on | Castagnoli | 14 / 22 |
| emb | auto, tfpsacrypto 1.2.0 | on / off | off | Ethernet | 2 / — |
| ipc | disabled, none | off / on | off | Ethernet | 1 / — |

### Which options change evaluation

- **C02, provider.** [Meson](../../../meson.build) probes the PSA interface.
  Both successful discoveries defined `WL_MBEDTLS_ENABLED=1` and linked
  `libtfpsacrypto.so.2` into the expression test. The base build omitted
  both. In [session_maps](../../../tests/test_evaluation_expression_crypto.c),
  integer and string digest MAPs reach the provider on populated inputs.
  Stops leave output unpublished. Reset and retry verify three rows, signed
  updates and no duplicate event on a further step. Without the provider,
  the populated MAP returns `ERANGE`, leaves no cleanup debt and recovers
  after removing the inputs and resetting. The same binary exercises
  HMAC, UUID, FILTER and helper faults according to the compiled branch.
  PSA calls are cooperative boundaries. With provider discovery disabled
  below, auto warned, omitted the macro and passed the disabled expression
  checks. Explicit enabled failed setup at the required PSA link check.
  The optional native `mbedTLS_prefix` provides another discovery method
  for the same interface. These builds used no prefix.
- **C02, CRC.** The variant sets the default macro in
  [crc32.h](../../../wirelog/crc32.h). The two expression tags call
  Ethernet and Castagnoli explicitly. `evaluation_numeric_operators`
  compares both integer paths against the corresponding implementations
  in both builds. `crc32_eval` also checks the language built-ins.
- **C05, configuration.** In production C sources only
  [api_facade.c](../../../wirelog/api_facade.c) tests `WIRELOG_EMBEDDED`
  and `WIRELOG_IPC`. `wirelog_public_api` checks each linked getter against
  independent expectations from Meson, including both mixed settings.
  IPC enabled found zlib 1.4. The bundled nanoarrow subproject still
  defaults to IPC disabled. Neither flag selects another serial operator.
- **C05, I/O.** The desktop CLI compiles
  [plugin_loader.c](../../../wirelog/cli/plugin_loader.c) only when enabled
  on a supported host. Windows excludes dlopen and mobile builds omit the
  CLI. [cli_adapter](../../../tests/test_cli_adapter.py) exercises the real
  executable. An unregistered scheme fails before output. The disabled CLI
  rejects the load option. The enabled CLI rejects the bad ABI fixture,
  then a fresh invocation with the valid plugin records one read and emits
  only `out(17)`. The marker distinguishes a read of an empty source from
  skipping it. Registration and transport precede serial execution.
  `io_dispatch` covers the in-process adapter path independently.
- **C05, storage.** `evaluation_source_shapes` compares controlled and
  ordinary sessions. [self_denials_and_parity](../../../tests/test_evaluation_cold_sources.c)
  exercises sealed and loaded input. Its denial sweep requires `ENOSPC`,
  the budget flag, an empty head and balanced credit before reset and retry.
  `evaluation_cold_evaluating_sources` interrupts evaluating SNAPSHOT and
  checks complete delivery or preserved registry and credit before retry.
  In a separate `evaluation_cold_twice_sources` pass per build,
  `twice_absent_case` compares missing inputs against the uncontrolled
  session. An empty left input can preserve output types after a scan.
  An absent required right input returns `ENOTSUP` before scanning and
  retains the original credit.
- **C05, extensions.** [session_positive and session_stops](../../../tests/test_evaluation_expression_extensions.c)
  check both call tags, MAP and FILTER. All six ABI/route combinations
  inject cancellation, work exhaustion, invalidation and overflow at
  engine checkpoints. They check the previous generation and event count,
  then reset, retry, retract and reinsert. A missing scalar binding returns
  `WL_COLUMNAR_EXPR_MISSING_EXTENSION`. Callback failures and invalid
  results have distinct internal statuses. The facade reports execution
  errors separately from allocation failure. Snapshot retention, lookup
  leases and callback lifetime have separate tests. Interruptibility inside
  the external callback is outside this evidence.

The observation meter instruments observations for #2370. Logging changes
diagnostic emission. Examples, fuzz and documentation switches do not
select a production evaluator. Android and iOS have separate build rows
below. #2304 retains the integrated single-revision rerun.

### Reproduce the option matrix

Run from the repository root with the toolchain above. Meson records the
selection in each build's `meson-logs/meson-log.txt`, `wirelog-config.h`
and `compile_commands.json`. The table counts the `focus` and `broad`
groups. Two additional source passes and one discovery fallback pass
bring the total to 77. The rejected setup is counted separately.

```bash
setup_options() {
  local dir="$1"
  shift
  CC=gcc meson setup "$dir" --buildtype=debug -Db_lto=false -Dexamples=false "$@"
}
setup_options build-base
setup_options build-full -DmbedTLS=enabled -Dembedded=true -Dipc=enabled \
  -Dio_plugin_dlopen=enabled -Dcrc32_variant=castagnoli
setup_options build-emb -Dembedded=true -DmbedTLS=auto
setup_options build-ipc -Dipc=enabled
meson test -C build-emb --logbase focus wirelog_public_api evaluation_expression_crypto
meson test -C build-ipc --logbase focus wirelog_public_api
for b in build-base build-full; do
  extra=()
  if [[ $b == build-full ]]; then extra=(plugin_loader); fi
  meson test -C "$b" -j10 --logbase focus --print-errorlogs \
    wirelog_public_api cli_adapter evaluation_expression_crypto \
    evaluation_extension_lookup session_extension_snapshot evaluation_source_shapes \
    evaluation_cold_self_denials_sources evaluation_cold_evaluating_sources \
    evaluation_expression_extensions_{session_positive,host_errors,public_errors} \
    evaluation_expression_extensions_session_stops_{0,1}_0 "${extra[@]}"
  meson test -C "$b" -j10 --logbase broad --print-errorlogs \
    io_adapter io_dispatch extension_registry extension_filter extension_replay \
    cli_version cli_parse_diagnostics error_model cryptographic_hashes symbol_digests \
    crc32_eval crc32_parser evaluation_numeric_operators evaluation_expression_strings \
    evaluation_cold_schema_registry evaluation_cold_edb_head_sources \
    evaluation_expression_extensions evaluation_join_forward_refusals \
    evaluation_expression_extensions_session_stops_{0,1}_{1,2}
  meson test -C "$b" --no-rebuild --logbase absence evaluation_cold_twice_sources
done

# Hide provider metadata in these two fresh directories only.
mkdir -p build-empty-pc
no_provider() (
  export PKG_CONFIG_LIBDIR="$PWD/build-empty-pc" PKG_CONFIG_PATH= CMAKE=/bin/false
  setup_options "build-miss-$1" "-DmbedTLS=$1"
)
if no_provider enabled; then exit 1; fi
grep -F 'mbedTLS enabled requires a linkable PSA Crypto provider' \
  build-miss-enabled/meson-logs/meson-log.txt
no_provider auto
meson test -C build-miss-auto -j16 --logbase miss evaluation_expression_crypto
```

## Mobile cross-build evidence (#2547)

C03 and C06 cover three CI targets here. Both main runs built wirelog 0.74.0
with Meson 1.12.0. The Android checkout was
`2baaa42ac0fbfb815682b3fb607aee1624d2978c` and the iOS checkout was
`725322956dfb29528693090a2cfbdb9f9ba1e38e`. The iOS workflow moved to
`xcode-27` between runs. The following comparison returns an empty diff
for the implementation, cross files and common build inputs.

```sh
git diff --exit-code 2baaa42ac 725322956 -- wirelog cross meson.build \
  meson_options.txt subprojects .github/actions/setup-meson
```

| Successful job | Target and compiler | C03 thread implementation | C06 build and host checks |
|---|---|---|---|
| [Android arm64](https://github.com/semantic-reasoning/wirelog/actions/runs/51712872024/job/159860931335) | `aarch64-unknown-linux-android21`, NDK r27c Clang 18.0.3, LLD 18.0.3 | C11 probe linked, `thread_c11.c` | Linked `libwirelog.so` and `libasset_adapter.so`. Both passed minimum PT_LOAD alignment of `0x4000`. |
| [Android x86_64](https://github.com/semantic-reasoning/wirelog/actions/runs/51712872024/job/159860930946) | `x86_64-unknown-linux-android21`, same NDK and toolchain | C11 probe linked, `thread_c11.c` | Linked `libwirelog.so`. `file` and `readelf -h` reported ELF64 x86-64. The 16 KiB gate applies only to arm64. |
| [iOS device arm64](https://github.com/semantic-reasoning/wirelog/actions/runs/51736346290/job/159936772374) | `arm64-apple-ios13.0`, iPhoneOS 27.3 SDK, Xcode 27.3 (27C47), Apple Clang 21.0.0 (clang-2100.5.3.3), ld64 27200 | C11 probe failed to link, `thread_posix.c` | Linked `libwirelog.1.dylib`. Archive symbol check and Swift module typecheck passed. |

All three builds also produced `libwirelog_static.a`. With `threads=native`,
[thread selection](../../../wirelog/meson.build) uses a link probe for
`thrd_create` and `thrd_join` and defines `WL_HAVE_C11_THREADS` on success.
The iOS result exercises automatic fallback. Forced POSIX and runtime
ownership checks are recorded for Linux in
[#2544](#c03-and-c06-c11-and-forced-posix-serial-ownership-2544).

For each row the build log shows the selected thread object and the
following ten units compiled separately for the dynamic library and the
archive. In Ninja output, look for `wirelog_columnar_eval_serial.c.o`
under both target directories, for example.

- `evaluation_control.c`, `session.c`, `wirelog_advanced.c` and `io/io_adapter.c`
- `columnar/session.c`, `columnar/eval_serial.c`, `columnar/eval_stack.c`,
  `columnar/eval_plan.c`, `columnar/memory_governor.c` and `columnar/relation.c`

### Reproduce the mobile checks

The [root build](../../../meson.build) defaults to release, size optimization
(`s`), LTO and no sanitizers. Both library targets define `WIRELOG_BUILDING`.
The dynamic library defaults to hidden visibility on Android and default
visibility on iOS. Embedded mode, IPC and the dynamic plugin loader were off.
Android set the log ceiling to error. iOS retained trace.

The [Android workflow at the tested SHA](https://github.com/semantic-reasoning/wirelog/blob/2baaa42ac0fbfb815682b3fb607aee1624d2978c/.github/workflows/android.yml)
supplies NDK r27c at `NDK_PATH` on Linux x86-64. Run in a fresh checkout.
The arm64 library and adapter use `-Wl,-z,max-page-size=16384`.

```sh
for abi in arm64 x86_64; do
  sed -i "s|/opt/android-ndk-r27c|${NDK_PATH}|" "cross/android-$abi.ini"
  meson setup "build-android-$abi" --cross-file "cross/android-$abi.ini" \
    -Dandroid=true -Dtests=false -DmbedTLS=disabled -Dwirelog_log_max_level=error
  meson compile -C "build-android-$abi"
done
bash scripts/ci/check-android-alignment.sh build-android-arm64/libwirelog.so
file build-android-x86_64/libwirelog.so
readelf -h build-android-x86_64/libwirelog.so
```

The workflow's asset adapter step also compiles and links the
[JNI consumer](../../../examples/android/asset_adapter/asset_adapter.c)
with `aarch64-linux-android21-clang -fPIC -shared`, the alignment flag,
wirelog, Android and log libraries. It runs the same alignment script on
the result. The [negative control](https://github.com/semantic-reasoning/wirelog/actions/runs/51712872024/job/159860931374)
passed when that script rejected the host Linux library's `0x1000`
alignment. Only the host tools ran.

The [iOS workflow at the tested SHA](https://github.com/semantic-reasoning/wirelog/blob/725322956dfb29528693090a2cfbdb9f9ba1e38e/.github/workflows/ios.yml)
uses the runner's default Xcode. Check the reported version and SDK before
comparing a later run.

```sh
xcodebuild -version
xcrun --sdk iphoneos --show-sdk-path
meson setup builddir-ios --cross-file cross/ios-arm64.ini \
  -Dios=true -Dtests=false -DmbedTLS=disabled
meson compile -C builddir-ios
scripts/ci/check-ios-symbols.sh builddir-ios
cp tests/ios/swift_smoke.swift.fixture "$RUNNER_TEMP/swift_smoke.swift"
xcrun --sdk iphoneos swiftc -target arm64-apple-ios13.0 -typecheck \
  -I "$PWD" -I "$PWD/builddir-ios" -Xcc -Wno-incomplete-umbrella \
  "$RUNNER_TEMP/swift_smoke.swift"
```

### ABI and runtime limits

The [advanced API](../../../wirelog/wirelog-advanced.h) implementations
of `wirelog_session_step`, `wirelog_session_snapshot` and
`wirelog_session_snapshot_typed` compiled on each target. The consumer
checks cover a narrower surface. Android's adapter uses the I/O context,
registration and error APIs. On iOS, `nm` found `wirelog_io_register_adapter`,
`wirelog_io_find_adapter` and `wirelog_io_unregister_adapter` in the archive.
The [Swift fixture](../../../tests/ios/swift_smoke.swift.fixture) imports
the [module](../../../wirelog/module.modulemap) and typechecks those calls,
the adapter ABI version, struct initializer and C callback signature.
Swift stops before linking. Neither job inspects all session exports or
executes a target program.

These jobs leave thread affinity, cancellation, work accounting, recovery
and result delivery untested on devices. Simulator slices and XCFramework
assembly belong to the separate [packaging helper](../../../scripts/package-ios-xcframework.sh).
#2304 retains the combined configuration matrix and rerun on a single
integrated candidate. #2305 retains final merged-SHA acceptance.

## Windows x64 serial qualification (#2545)

For #2304, Windows x64 LLP64 at `2baaa42ac0fbfb815682b3fb607aee1624d2978c`
passed 12 of 12 native tests. MSVC 19.52.37032, link 14.52.37032.0,
Meson 1.11.1 and Ninja 1.12.0 used the default C dialect, static Wirelog,
`/MD /O1 /GL /Gw /D__STDC_NO_ATOMICS__` and `/LTCG`. Run in an x64
VS 2026 Developer PowerShell from the repository root.

```powershell
$env:CC = 'cl'
meson setup build-2545 -Ddefault_library=static
meson test -C build-2545 evaluation_work evaluation_source_finance evaluation_attempt_owner evaluation_attempt_identity evaluation_control evaluation_serial evaluation_retry evaluation_lifecycle
meson test -C build-2545 --logbase extra2545 evaluation_prepared_lifecycle evaluation_recursive_two_join_work controlled_recovery_serial_report controlled_recovery
```

The local logs under `build-2545/meson-logs` are `testlog.txt` (8 passed)
and `extra2545.txt` (4 passed). The C11 thread link probe failed. Meson
selected Windows MSVC and compiled [thread_msvc.c](../../../wirelog/thread_msvc.c).
The suite label `tsan` does not imply sanitizer instrumentation here.

| Row | Executed evidence |
|---|---|
| C03 / S13 | [Prepared lifecycle](../../../tests/test_evaluation_numeric_plan.c) ran both BEGIN paths. A foreign thread's step, cancel and acknowledgement return EBUSY without spending peer support or changing target bytes. The owner completes the actions. [eval_stack.c](../../../wirelog/columnar/eval_stack.c) compares Windows thread IDs with GetCurrentThreadId. [Control](../../../tests/test_evaluation_control.c) separately retains a control for a cancelling peer, joins it and observes CANCELLED on charge and finish before detach and release. |
| C06 / S13 | [Work](../../../tests/test_evaluation_work.c) checks append at 2×300, 300×2 and timestamped 1×103 (width × rows). One short charges only completed chunks and preserves row count and generation. Exact retry charges 604, 902 and 621 respectively and verifies payload. [Control](../../../tests/test_evaluation_control.c) charges UINT64_MAX then rejects one more with EOVERFLOW and reports UINT64_MAX. The prepared lifecycle reference hook rejects a 64-bit UINT32_MAX + 1 without changing the count. At UINT32_MAX actual retain returns EOVERFLOW without wrapping. |

[Recursive two-JOIN STEP](../../../tests/test_evaluation_serial.c)
(`test_controlled_recursive_two_join_step`) prices three stack allocations
at 224 per started 16 bytes and 18 relation descriptors at 224 per started
8 bytes alongside plan and operator work. Exact admission reports the
predicted total and six path rows. A fresh session one unit short reports
WORK_LIMIT and consumes exactly that smaller limit with no path published.
Reset and unlimited retry on that session recover six rows and the original
total. [Controlled recovery](../../../tests/test_controlled_recovery.c)
also verifies that a stopped successor blocks mutation until retry.

An executed local C probe included `wirelog/columnar/internal.h` with the
serial test's include paths and defines from `compile_commands.json`,
provided an empty memory test hook and linked the same test archive and
dependencies. It measured `sizeof(long)` and `sizeof(uint32_t)` at 4 bytes,
pointers, `size_t`, `uint64_t` and `int64_t` at 8, `col_delta_timestamp_t` at
24 and `col_rel_t` at 904. The linked
`wl_columnar_eval_stack_test_allocation_size()` returned 13232 bytes.
The lifecycle executable printed a 4-byte owner ID, 368-byte owner and
240-byte work object (6 and 4 clears of up to 64 bytes), matching the
[native #2367 run](../2300/windows-handoff-2364/WINDOWS_HANDOFF.md#msvc-closing-run-for-2367).
Its separate C11 configuration was outside this run. #2370 owns containing
Source and Native cost certification. #2304 retains the combined matrix and
same-candidate rerun, and #2305 retains merged-SHA acceptance.

## C03 and C06: native GCC and Clang serial qualification (#2543)

This section supplies #2304 with the native GCC and Clang rows for C03 and
C06 on one Linux x86_64 host. The tested implementation is main commit
`2baaa42ac`. Its tree and blob IDs are `wirelog/` `9723a214`, `tests/`
`840ae16b` and `meson.build` `6e5e2ab0`; main commit `725322956` has the
same IDs. The host runs glibc 2.44 (LP64), GCC 16.2.1, Clang 23.1.7 and
Meson 1.13.1; CI pins Meson 1.12.0.

Each build ran every Meson test whose command is `test_evaluation_control`,
`test_evaluation_work`, `test_evaluation_serial` or
`test_evaluation_retry`. That is 96 tests: one each for control, work and
retry, and 93 for the serial executable. The 93 include `evaluation_serial`
(`--registered`) and the stop matrices it skips and Meson registers
separately, such as `evaluation_frontier_original_stops`,
`evaluation_frontier_main_stops` and
`evaluation_recursive_transaction_stops`. The test list came from
`meson introspect --tests`, and each run had this form:

```
meson test -C $B --no-rebuild --print-errorlogs --num-processes 4 \
  <the 96 names>
```

The arguments were not logged beyond the test list. Every test in every
row finished within its Meson timeout without a multiplier, so no result
depends on a timeout multiplier. The sanitizer rows set
`ASAN_OPTIONS=abort_on_error=1:halt_on_error=1` and
`UBSAN_OPTIONS=abort_on_error=1:halt_on_error=1:print_stacktrace=1`. The
flags below come from `meson introspect --buildoptions` and
`compile_commands.json` for `columnar/eval_serial.c`. Every row has
`b_ndebug=false`, Meson reports `Threading backend: C11 <threads.h>`, and
`mbedTLS` is disabled.

| Row | Setup beyond `-Dtests=true` | Product flags in tests | Result | `evaluation_serial` |
|---|---|---|---|---|
| GCC debug | `--buildtype=debug -Db_lto=false -DmbedTLS=disabled` | `-O0 -g` | 96 OK | 173 s |
| Clang debug | same | `-O0 -g` | 96 OK | 170 s |
| GCC release | `-DmbedTLS=disabled` (project defaults) | `-Os` | 96 OK | 132 s |
| Clang release | same | `-Oz` | 96 OK | 129 s |
| GCC ASan/UBSan | CI anchor `configure_asan_ubsan` | `-O2 -g -fsanitize=address,undefined` | 96 OK | 321 s |
| Clang ASan/UBSan | same | `-O2 -g -fsanitize=address,undefined` | 96 OK | 279 s |

The CI anchor is `-Db_sanitize=address,undefined -Db_lundef=false
-Db_lto=false -Dexamples=false --buildtype=debugoptimized`, defined in the
`sanitizer-matrix` job and reused by the Linux x86_64 sanitizer shards.
Durations were measured once on one shared host and are not bounds. The
sanitizer logs contain no `runtime error`, `AddressSanitizer` or
`LeakSanitizer` report.

Meson maps `optimization=s` to `-Os` for GCC and to `-Oz` for Clang. In the
release rows the production `libwirelog.so` objects also get `-flto=auto`
(GCC) or `-flto` (Clang). The work, serial and retry executables do not
run those objects. They link `testlib_prod` or
`testlib_prod_memory_hooks`, which set `b_lto=false` and compile the test
hooks in (`tests/meson.build`). The release rows therefore test non-LTO
`-Os` or `-Oz` code from the same product sources.
`test_evaluation_control` compiles `evaluation_control.c` itself and gets
LTO in the release rows.

Why the rows differ:

- No PR or main CI job runs these tests at `-O0`. Their GCC and Clang
  builds run them at `-Os`/`-Oz`, at `-O2` with ASan/UBSan and at `-O1`
  under TSan; the `tsan-native` job builds at `-O0` but compiles only
  `wirelog` and runs `threading_doc`. The tag-only `Tag / default` job
  in `release-tag.yml` runs the full suite at `-O0` with the runner's
  default compiler. For tag `v0.74.0` on `2baaa42ac` it used GCC 15.2.0
  and passed. No CI job runs these tests with Clang at `-O0`. The debug
  rows are therefore the only Clang `-O0` run and the only GCC `-O0` run
  outside a release tag.
- The release rows use the project default optimization levels.
- The sanitizer rows check memory and undefined behavior on the same
  routes.

At this commit, no file under `wirelog/` tests `__OPTIMIZE__` or a
`__SANITIZE_*` macro. Its only `NDEBUG` test is `util/log.h`, where it
picks the log ceiling, and Meson passes that ceiling explicitly. Where
product code tests compiler macros, GCC and Clang take the same branch,
except a GCC-only branch in `expr_hash.c` that applies to aarch64 only. So
the rows run the same source branches with different code generation. The
four test files check results with `CHECK` macros or an `expect` helper,
which do not depend on `NDEBUG`.

The rows pass these route assertions in `tests/test_evaluation_serial.c`
and the other three files:

- **Controlled route, mid-work stop and retry.**
  `test_controlled_session_join_step` cancels a 64 x 513 product JOIN at
  phase 17 after exactly 128 checkpoint hits. It checks the CANCELLED
  report with nonzero consumed work and no `output` relation. With the
  allowance set to one less than that consumed work, the run stops with
  WORK_LIMIT after 127 hits and still has no `output`. After reset with
  limit 0 (no limit), the retry produces all 64 x 513 rows in order and
  reports result 0. A keyed fixture whose keys all match, but whose
  `y < 0` filter rejects every joined row, follows the same steps and
  checks an empty `output`.
- **Exact consumed work.** `test_controlled_recursive_two_join_step`
  checks `report.consumed == expected_work` on success. With one less
  allowance it stops at `expected_work - 1`, and the retry consumes
  `expected_work` again. `expected_work` combines constants, `sizeof`
  terms and plan-shape terms, none of which depend on the optimizer. The
  same exact count therefore held at `-O0`, `-Os`/`-Oz` and instrumented
  `-O2` for each compiler.
- **Controls absent.** `test_controlled_recursive_transaction` compares
  controlled stops and retry against a session made by `wl_session_create`
  with no control, checking delta events and heads.
  `test_evaluation_retry.c` runs a raw reference STEP. For the declared
  INT32 join it then cancels a controlled step before delivery, resets,
  retries and checks row parity with the raw session over three insert
  and remove turns. Its second half clears the join declaration and
  expects ENOTSUP, which proves refusal only. In `test_evaluation_work.c`,
  a reader acquired with a NULL control succeeds.

Both release builds also ran `meson test --suite abi`. GCC reported 136 OK
and 2 skipped. Clang reported 137 OK and 2 skipped; the extra test is
`ci_k3_issuers`, which is registered for Clang on Linux only. The relevant
members passed:

- `abi_symbols`, `abi_symbols_locale`, `abi_manifest`,
  `public_api_exports` and `public_symbol_text`;
- `log_abi_no_testhook_in_libwirelog` and `testhook_gate_selftest`;
- `source_access_contract`, and `threading_doc` for C03.

`log_abi_testhook_provenance` skipped because a release `libwirelog.so`
has no line-number information for `wl_log_emit`. `release_template`
skipped with "no published GitHub Release for v0.74.0 yet"; it can only
enforce at a `vX.Y.Z` tag whose GitHub Release exists.

These rows qualify GCC and Clang on Linux x86_64 with the C11 threading
backend at serial width. MSVC and LLP64 are recorded in
[Windows x64 serial qualification](#windows-x64-serial-qualification-2545),
and the Android and iOS builds in
[Mobile cross-build evidence](#mobile-cross-build-evidence-2547). They
leave open:

- forced `threads=posix` and TSan
  ([#2544](#c03-and-c06-c11-and-forced-posix-serial-ownership-2544));
- enabled `mbedTLS` and other optional libraries (#2546);
- aarch64 and macOS native runs, an ILP32 target (no cross file or CI job
  builds one), the `-Dwirelog_log_max_level=error` release ceiling, the
  shipped LTO and hook-free library, Clang `-O0` and per-PR `-O0`
  coverage in CI, the combined matrix and the same-candidate rerun
  (#2304).

## C03 and C06: C11 and forced POSIX serial ownership (#2544)

This section supplies #2304 with C03 and C06 rows for the C11 and forced
POSIX thread backends on one Linux x86_64 host. The product sources are
those of main commit `eee40cc1b`: tree `wirelog/` `47964696` and
`meson.build` `6e5e2ab0`. Only the test files change; the tested
`tests/test_evaluation_retry.c` blob is `960679b4` and `tests/meson.build`
is `9ca336bd`. The host runs glibc 2.44 (LP64), GCC 16.2.1 and Meson
1.13.1.

| Build | Setup beyond `-Dtests=true -Dexamples=false` | Selected source | Product flags in tests |
|---|---|---|---|
| C11 | `--buildtype=debug -Db_lto=false` | `thread_c11.c`, `-DWL_HAVE_C11_THREADS` | `-O0 -g` |
| POSIX | same plus `-Dthreads=posix` | `thread_posix.c` | `-O0 -g` |
| TSan | CI PR TSan setup with `CC=gcc` | `thread_posix.c` | `-O1 -g -fsanitize=thread` |
| ASan/UBSan | CI anchor `configure_asan_ubsan` | `thread_c11.c`, `-DWL_HAVE_C11_THREADS` | `-O2 -g -fsanitize=address,undefined` |

Meson printed `Threading backend: C11 <threads.h>` for the C11 build and
`Threading backend: POSIX pthreads (forced via -Dthreads=posix)` for the
POSIX build. The selected source and macro come from
`compile_commands.json` for `columnar/eval_serial.c`. The TSan setup is
`-Db_sanitize=thread -Db_lundef=false -Dthreads=posix -Doptimization=1
--buildtype=debug`, as in `ci-pr.yml`.

### The real attempt

`threaded_cancellation` in
[test_evaluation_retry.c](../../../tests/test_evaluation_retry.c) runs one peer
thread against the declared INT32 join of a controlled session. The owner posts
a command to the peer and waits on a mutex and condition variable until the peer
has finished it, so every peer call is ordered against the owner's own step.
Only the owner checks results. The case adds 16 assertions to the file's
existing 105. Three check that the peer retains its own control reference, that
its thread starts and that it joins; the other 13 cover:

- **Wrong-thread refusal.** The owner steps until it returns `EAGAIN`
  while the test-only retirement view reports native resources registered
  for the active attempt. The peer's STEP, INSERT, checked destroy, control
  reset and configure then each return `EBUSY`. The checked destroy leaves
  its alias unchanged, and the attempt ID, its consumed work, the completed
  report and the retirement view are all unchanged.
- **Cancellation before publication.** At observed transaction phase 24
  inside the owner's attempt, the peer repeats those refusals and then
  calls `request_cancel`. The hook checks that the active attempt is the
  one that parked. The step returns CANCELLED with the `reach` head
  unchanged. The report names the same attempt with CANCELLED stop and
  result and zero execution and cleanup status.
- **Quiescent reset.** The peer's reset returns 0, and the owner's retry
  matches an uncontrolled reference session row for row.
- **Late request.** From inside the delta callback of a later attempt,
  after its publication cutoff, the peer repeats the refusals and cancels.
  That attempt still returns 0 and delivers both removals (signed sum -2),
  and its report has no stop, result 0 and zero statuses. The next attempt
  returns CANCELLED with the head unchanged. After a peer reset the owner's
  retry matches the reference again.
- **Ownership after drain.** The peer runs a STEP of its own to completion,
  then the owner steps again; both match the reference.
- **Retained control lifetime.** The first session is destroyed and a new
  session attaches the same control and matches the reference. After that
  session is destroyed and the creator releases its reference, the peer reads
  the same report, attaches and detaches a key, reads a reference count of 1,
  then cancels and releases that reference (not asserted).

### Which comparator ran

With gdb on the unsanitized binaries of an earlier revision of the test, the
first thread comparison in the peer's parked STEP was the actor check of a
parked financial offer in `wl_session_operation_begin_step`
([session.c](../../../wirelog/session.c)), `thrd_equal` in the C11 build and
`pthread_equal` in the POSIX build. The gdb runs stopped there. In the source
the call returns right after that check, before backend entry, and the test
asserts that it returned `EBUSY`. The test creates its one peer thread through
`wl_thread_create`, which the build implements in `thread_c11.c` or
`thread_posix.c`. The earlier revision differed in comments, in lacking the
parked-attempt ID comparison, and in checking that the peer's final release
cleared the test's own pointer where the committed test reads the reference
count. The ID comparison calls no library function, and the reference count read
runs after every call counted in this section.

While the peer ran its own STEP after drain, the same binaries made 58,555
thread comparisons on the peer thread, the same count in both builds. The
most frequent were `wl_columnar_eval_serial_framed_thread` (25,323),
`wl_columnar_session_main_actor` (7,929) and
`wl_columnar_eval_plan_numeric_thread` (6,462). These are call counts, not
a check of each call's result.

The first `EAGAIN` of an attempt is not such a park. Before the step registers
native resources, `wl_columnar_session_retirement_native_equal`
([columnar/session.c](../../../wirelog/columnar/session.c)) accepts any thread,
so a host-serialized STEP from another thread continues the attempt. A gdb run
on an earlier revision of the test showed one such peer STEP charging 64 units
at transaction initialization. The test does not assert this behavior.

### Results

The committed test passed `meson test evaluation_retry` on all four builds with
121 assertions, 16 of them new; the TSan run took 45.8 s. Run directly 100 times
in a row, with `MALLOC_PERTURB_` set to 2 through 101 in turn, it passed every
run with 121 assertions on the C11 build (2.31 to 2.44 s) and on the POSIX build
(2.22 to 2.33 s).

With the earlier revision of the test, each build also ran 113 named tests with
`--num-processes 4`, or 2 under a sanitizer: the 96 tests whose command is
`test_evaluation_control`, `test_evaluation_work`, `test_evaluation_serial` or
`test_evaluation_retry`, then `evaluation_attempt_owner`,
`evaluation_attempt_identity`, `evaluation_join_scalar_recovery`,
`evaluation_numeric_plan`, `evaluation_prepared_lifecycle`,
`evaluation_observed_owner_recovery`, `controlled_recovery`,
`controlled_recovery_serial_report`, `session_admission`,
`evaluation_source_finance` and `threading_doc`, and six tests whose code
reaches other owner-thread checks: `eval_cleanup`,
`evaluation_output_materialization`, `evaluation_observer_resources`,
`evaluation_physical_retirement`, `evaluation_recursive_string_source_1_0` and
`evaluation_materialized_selectors_hash`. `evaluation_observed_owner_recovery`
is in both of the first two groups, so Meson ran 112 distinct tests.

| Build | Options | Result |
|---|---|---|
| C11 | none | 112 OK |
| POSIX | none | 112 OK |
| ASan/UBSan | `--timeout-multiplier 4` | 112 OK; no `runtime error`, `AddressSanitizer` or `LeakSanitizer` report |
| TSan | `--timeout-multiplier 8`, `TSAN_OPTIONS=halt_on_error=1:second_deadlock_stack=1` | 111 OK, no ThreadSanitizer report; `evaluation_join_scalar_recovery` timed out at 960 s |

`evaluation_join_scalar_recovery` also timed out at 960 s when run alone on this
TSan build, and in a 106-test run on the unchanged main binaries (the same tests
without the last six). Its executable does not contain the changed test file. In
PR CI run 51758147230 on `33debfafe`, a commit on the #2541 branch, it passed
under TSan in 591 s (GCC) and 378 s (Clang). The local timeout therefore says
nothing about this change and leaves that test's TSan result to CI.

Of the 112, 71 carry suite `tsan-pr-exempt`, which the PR TSan shards skip
and the advisory main TSan job runs. `evaluation_retry` is not exempt, so
the PR TSan shards run all 16 new assertions, within a 60 s timeout that
those shards multiply by 8.

The C11 rows are functional evidence only. TSan intercepts pthreads, and
[THREADING.md](../../THREADING.md) records native C11 TSan as a
compile-only advisory (issue #826).

### Left to the parent and siblings

These rows do not cover Clang, Windows or macOS with either backend, or
the iOS automatic POSIX fallback at run time. #2304 owns the combined
matrix and the same-candidate rerun. Operator-specific whole-path
certificates stay with #2370 and parallel work sharing with #1822.

## Concrete remaining implementation groups

Each row above has a disposition and a group below. Package 1's inventory is
complete at the dispatch-family/configuration-axis level of this baseline;
unknown bounds and missing tests are explicitly open. It is not a proof of
all internal branch combinations. A changed dispatcher/configuration adds or
amends a row before implementation, rather than silently enlarging the scope.

| Group | Owned rows / work | Exit tests and dependencies |
|---|---|---|
| G1 — bounded session admission and snapshot engine work | E02/E03/E10/F10; S11/S12 | Long names, many strata/EDBs/registry slots and large snapshot sources stop at deterministic checkpoints before callbacks; exact/one-short admission boundaries, unchanged output on stop, retry. Preserve #1820 publication cutoff. Merged in PR #2272 for the restricted admitted session domain; fresh/dirty evaluation stays with #1820/G3 |
| G2 — reusable signed observer composition | E03/E04/F10; S10 plus already controlled ordinary scalar composition | Implemented and qualified in this bundle: repeated signed cycles, typed/wide/nullary/dependent heads, stops/retry, no replay and resource baselines. New child domains/configurations retain G5/G6 ownership; #1820 cutoff and recovery preserved |
| G3 — general serial recursive/differential execution | E05–E07/O10/O12/F04/F08 | Actual SCC/frontier, trace, retraction and serial fallback interruption; signed reference parity and reset/retry. Integrate #1820 safe state ownership, leave parallel scheduler to #1822 |
| G4 — host LFTJ and batch/pipeline/fallback integration | E08/E09/O11/F01–F03/F06/C04 | Ordinary serial JOIN owned predicates qualified by #2297; serial LFTJ O11/F06/F06a qualified by [#2298 acceptance](../2298/LFTJ_ACCEPTANCE.md), including strict/fallback, JOIN cap, aggregate successor and publication intersections. Broader operator-specific representation/configuration obligations remain in their G5/G6 rows |
| G5 — scalar/expression/representation closure | O01–O09/F05/F07/C01/C02/C05/C07 | Each required type/expression/materialized/retained/segmented/weighted representation has actual-path limits, cancellation, canonical reference and ownership tests; unsupported external bodies get explicit finite admission/cooperative disposition |
| G6 — resource/policy/configuration qualification | E11/E13/F09 and C02–C06 | Audit nested setup/cleanup bounds, allocation slack, governor/overflow/output-policy precedence; named native/sanitizer/MSVC/POSIX/configuration evidence and no leaked ownership after stop |
| G7 — final serial acceptance | All R rows | Close all U and missing required execution evidence; complete quantum/boundary/reference table on final SHA, then close #1821. #1822–#1824 remain separately owned |

These are seven implementation/qualification groups, not seven guaranteed PRs.
The differential recovery and representation groups still require design
sizing; a fixed remaining PR count is not supported. Each PR must name the
rows it closes and update this ledger. G1 was merged in PR #2272. G2 is delivered
as one four-commit bundle. G3 is next; G3–G7 are five work groups, not five
promised PRs. The G2 production audit uses `a76b8ff5`; other rows retain their
original audit and explicit gaps.

## Historical coverage-contract evidence

`test_controlled_session_admission_matrix` covers nine host restrictions:
iteration, two retraction flags, differential mode, strict batching, an
unsupported batch shape, LFTJ, EXCHANGE and K_FUSION. It verifies no frame
execution, no published head, unchanged input/registry, no cleanup residue,
and static-versus-charged refusal reports. Removing the injected restriction
then executes the same session and delivers its canonical completed snapshot.
Fresh snapshot refusal produces no callback or control report.

This test does not claim that the refused algorithms executed. Existing
recursive/observer/batch/snapshot positive fixtures provide the corresponding
admitted-route evidence. Execution results for this increment are recorded in
the closure plan; other suite references above are inspected evidence only.

### G1 admission implementation (merged PR #2272)

Observed admission now charges declared-EDB visits, registry slots and name
bytes inside the existing STEP attempt, with at most 64 cursor actions per
host return. The historical restricted route rejected unsupported stratum/rule counts
without walking the arrays; G2 adds charged ordinary composition traversal. Initial-result lookup and successor-name collision scans also
charge before reading names. Successor metadata copies use at most 128-byte
chunks; the fixed generated name lives in the STEP record. Retired hash
credits become canonical empty tokens without relying on a lazy lookup.

Completed observed mutation authorization checks at most three registry
pointers and compares names only through the previously validated immutable
name lengths. This API argument validation is O(validated name length),
outside the STEP attempt; it is not a constant-time or 256-action polling
claim. Successor STEP revalidates the actual relations under its attempt.
G2 below replaces the restricted composition and staging limits; the legacy
route retains its existing admission tariffs.

### G1 completed-snapshot implementation

E10 now prepares stable metadata and row-major tuples under one control
attempt. Plan/registry/name traversal, metadata initialization, allocation,
source gathering and finite dispatch admission are charged. No callbacks
escape a preparation stop; every initialized source drains before cutoff.
The full prepared batch is delivered after cutoff, preserving late sticky
cancellation and raw ordering. That finite tail has no new polling claim.
G1 is complete for the currently admitted serial host routes. Recursive/differential
observed composition, new child expressions/representations, fresh/dirty snapshot
evaluation and nested resource/configuration qualification remain in G3–G7 and
their existing #1820 dependencies.

### G2 ordinary observed composition

The [closure plan](CLOSURE_PLAN.md#g2-implementation-bundle-2026-10-26) records
scope, ownership, named tests and local validation. General observed STEP now
uses authenticated dynamic bindings and capture-only ordinary frames. Every
child terminal receipt is acknowledged before a binding changes. Baseline/current
preparation and one coordinated registry image precede the final poll; old-head
and consumed-staging claims remain reversible until publication. Mandatory
cleanup retains its owners after the cutoff.

E03/E04/F10 have integrated session evidence for multiinput and dependent heads,
private JOIN, typed/wide/nullary rows, empty inputs, long names, repeated signed
cycles, work exhaustion, cancellation and resource baselines. The calibrated
whole-transaction exact/one-short test is empirical; it does not replace the
independent cost-oracle obligations of G7. Callback execution and finite prepaid
publication tails retain their existing cutoff semantics. No generic child
expression, optional representation, recursive/differential or batching claim
is inferred from host admission.

### G3a/G3b implementation boundary

G3a implements the ordinary recursive fixed-point transaction bundle, with
declaration-derived positive-arity INT64 schema, synchronous full-body rounds
and transactional publication. G3b retains real differential trace/arrangement
and incremental retraction execution (E07/F04). Full recomputation is not
evidence for those paths. The #2302 sections below extend this original
baseline with optimized plans, typed heads and mixed fact/rule feedback.


G3a source audit: `a9ec399d`. The exact binary unobserved fast path (E05)
retains its old tariff and append-only successor domain. E06 uses declared
positive-arity INT64 heads, frozen full-body rounds and one-cell canonical
comparisons; at most 64 host actions run per turn. Child and receipt helpers
retain their own established poll bounds. Allocation/cleanup exclusions and
G6 nested audits are not closed by this host integration.

`evaluation_recursive_nonlinear_recovery` checks the default two-copy
K_FUSION followed by a zero-worker EXCHANGE and retains a separate body view.
At the later-round checkpoint it injects cancellation and work exhaustion
on the default plan. Neither publishes a relation or callback. After reset,
20 relation-qualified signed events match the independent raw session.
Removing and restoring the edge from 1 to 2 also stops before publication.
Each retry delivers exactly four signed pairs with source 1.
The uninterrupted run independently verifies the Cartesian set of pairs.
The host allowance reaches the checkpoint and is empirical.
`evaluation_recursive_scalar_fusion` exercises the scalar delta copies.
The following generated tests exercise the operator and expression
intersections in #2302. They use the ordinary planner unless marked as
additional controls.

| Composition | Execution and recovery evidence |
| --- | --- |
| Recursive MIN/MAX | `recursive_extrema_types`, `recursive_extrema_retry`, `recursive_extrema_signed_retry` and `recursive_extrema_cap_retry` exercise declared types, interrupted evaluation, signed changes and iteration limits. |
| Stratified negation | `evaluation_join_probes_recursive-anti` interrupts a held right source inside ANTIJOIN, checks the forced-full mode, fused copies, signed history and multiple strata. The flat planner is an extra control. |
| Language boundary | `stratify` rejects self-negation. `recursive_agg_contract` and its no-fusion control reject illegal shared aggregate SCCs and accept stratified consumers. |
| Storage and expressions | The generated typed and mixed cases below exercise controlled scalar decoding, reader-held physical schemas, current facts, governor denial and private retirement. |

### E06 integer JOIN feedback (#2302)

An explicitly declared multi-column INT32 head with a positive JOIN uses
canonical INT64 storage. The compiler records this separately from the
original INT64 declaration and the unary projection path. The transaction
retains the existing charged JOIN audit and frozen rounds.
`evaluation_retry` cancels a later round on original input, deletion and
reinsertion. It verifies the three reachable pairs, the surviving pair
and signed changes with and without observation. The refusal tests remove
the declaration evidence after testing the generated plan.

The complete G3a evidence and next G3b work
are recorded in [the closure plan](CLOSURE_PLAN.md#g3a-implementation-and-qualification-2026-10-27).

### E05 / O11 recursive static LFTJ (#2302)

A recursive INT64 head with static EDB chains can run the shorter generated
tape in the controlled LFTJ child. After the final rewrite the compiler
records each borrowed payload by slot in a plan-owned table. Admission checks
capacity and validates one slot per action, including non-LFTJ positions.
Each chain contributes degree zero to the frontier stack. The audit also
checks a terminal EXCHANGE for zero workers before omitting it from execution.
The managed child retains its own input, memory and cleanup accounting
under O11. No raw operator runs in the controlled attempt.

`evaluation_lftj_hosts_recursive` stops during product emission in the first,
later and second static chain, rejects swapped payloads, verifies
zero delivery and no public head, resets and compares results with raw
execution and an independent equijoin. It checks schema, a subsequent
signed deletion and governor cleanup. The allowance reaches the hook
and is not an independent work bound.

### E06 heterogeneous projections (#2302)

A declared scalar input and one or two recursive heads with the same
physical schema may carry multiple string, integer and binary64 lanes.
The host matches each schema by name, verifies one source or output
column per action and uses the registered typed constructor for the empty
bottom. Each direct projection on both tapes must name its actual index
and preserve the destination type. Decimal column names have at most ten
digits. Direct index checks compare at most 10 digits. Computed maps
and filters use the controlled byte comparison and scalar decoder.
`evaluation_recursive_wide` covers swapped columns, mutual feedback, an
altered final lane, cancellation, work exhaustion and signed deletion
against raw execution.

### E06 numeric FILTER and MAP (#2302)

The typed host compares both compiler tapes and uses the controlled scalar
decoder to check references, stack arity and destination type before running
numeric arms. Effectful scalar calls stay outside this admission. Each
decoded instruction retains the scalar byte-region checks. Round comparison
uses typed equality and the sorted frontier uses binary64 ordering on FLOAT
lanes, one cell per action.

`evaluation_recursive_numeric_rules` exercises generated INT32 and FLOAT
seed and feedback arithmetic, empty filters, descending negative outputs,
cancellation, signed deletion, and raw retry parity. A divergent program
checks configured work exhaustion and the legacy iteration cap separately.

### E06 unary FLOAT identity STEP (#2302)

The same one-worker typed projection path admits a declared binary64 input
and homogeneous unary FLOAT heads. Both MAP tapes must use the exact
seven-byte FLOAT variable encoding for column zero. The ordinary variable
opcode remains invalid for FLOAT identities. The numeric rule audit above
handles computed expressions separately.

`evaluation_recursive_float_identity` checks cancellation during the first
round, work exhaustion after removal, the unchanged public head, raw schema
and bitwise value parity, signed delivery on retry and governor cleanup.
It separately replaces the variable opcode on each tape to check rejection
before child execution. The same charged actions and empirical allowance
as the INT32 identity case apply.

### E06 unary INT32 identity STEP (#2302)

A single declared INT32 input and one or two homogeneous unary heads can
use the retained projection transaction on a monotone recursive stratum.
The original and preserved tapes must agree on the variable names and
identity projections. The existing one-worker, no-batch, no-Source/C1 and
STEP restrictions remain. Numeric rules, mixed schemas, nullary heads
and mixed fact/rule IDBs have separate admission predicates.

The compiler reads the original unary INT32 declaration from the IR even
after normalizing the IDB schema.
The plain input uses untyped integer storage. The raw head schema, private
bottom, named delta and round comparisons all use physical INT64 lanes.
Admission checks at most two descriptors. The transaction checks one name
byte or operator at a time and the identity expression has exactly seven
bytes. No new row scan is introduced. Existing child charges, round barriers,
prepublication disposal and post-cutoff retirement remain with the retained
STEP transaction.

`evaluation_recursive_int32_identity` drives generated single and mutual
recursion with and without observers. It cancels in an active recursive
child and injects a work denial in an append attempt. The large host
allowance only reaches the checkpoint. It checks nonpublication, retry
after reset, duplicate and negative values, signed insert/remove events,
empty results and final governor release against a raw session.
`evaluation_recursive_numeric_rules` checks INT32 FILTER and computed MAP
through the numeric scalar audit.

### E06 and F08 declared nullary recursion (#2302)

`evaluation_recursive_nullary_0` and `evaluation_recursive_nullary_1`
exercise default generated zero-column STEP with differential execution
disabled and enabled. The compiler records an explicit declaration so an
unknown width cannot enter the nullary path. The host checks one original
and preserved operator pair per PLAN action, including the zero-output MAP.
Source names and filter bytes are compared one byte per action.
This covers unchanged VARIABLE, FILTER, MAP, CONCAT and CONSOLIDATE tapes.

Full comparison uses cardinality after consolidation. Two present nullary
tuples match without reading a column. Frontier difference advances both
cursors in one action or emits an unmatched tuple through the charged
append helper with a non-null placeholder. The original transaction retains
source leases, round barriers, disposal and publication ownership.

The tests cover empty, duplicate and filtered inputs, single and mutual
recursion, observed and unobserved calls, cancellation on insert and injected
work exhaustion on removal. They check the previous public results, retry
against raw contents and signed deliveries, and release governor reservations.
The allowance reaches an active child and does not establish a cost formula.

### #2302 mixed recursive seed

A single fact-bearing unary INT64 head can recurse from its own facts
or combine them with a unary input in either rule order. PLAN compares
both compiler tapes slot by slot, including charged variable names, filters
and scalar maps. The private bottom copies current facts from the input
shadow. The first difference probes one fact per paid action because
insertions may be unordered or repeated. With F facts and C candidates this
can cost F × C comparisons in total. Later rounds read the preceding frontier, suppress static arms
and accumulate the full prior set. This keeps old derived rows out of
the initial facts after deletion. Only the converged candidate reaches
the seed actor for compaction, delivery and retirement. The observer
authenticates the shared head slot and stamped candidate at the normal
baseline and event boundaries. Existing 256-unit seed actions and child
charges apply.

`evaluation_seed_hosts_recursive-feedback` exercises arithmetic feedback,
an overlapping input, cancellation during rounds and before attachment,
work exhaustion after deletion and signed retry with and without observation.
It compares schema, timestamps and rows with serial execution. Private
compaction may retain different spare capacity from a serial merge.
`evaluation_seed_hosts_recursive-identity` also checks exact capacity for
identity rules. The checkpoint allowance is empirical.

### G3b first bundle: controlled prefix-discovery consolidation

Audited on `567a5570` plus this bundle. O08 now has an ordinary controlled
incremental algorithm selected by the session's existing `diff_enabled` option:
`wl_columnar_filter_consolidate_attempt_start_owned` discovers a strictly
increasing prefix under its scalar source lease, sorts only the suffix and
stably merges the runs before deduplication. Discovery uses actual values, not
`sorted_nrows` provenance. Disabling the option preserves the previous full sort.

`evaluation_consolidate` tests `incremental_prefixes` and
`incremental_prefix_boundary` qualify wide/nullary/finite FLOAT inputs, equal
boundaries, descending suffixes, invalid cache metadata, signed zeros, nonfinite
rejection, cancellation at discovery/sort/merge/output, retry and exact/one-short
allowances. The discovery oracle uses source fees (512 per one-column pair)
after an empirical setup anchor; whole-call budgets are empirical.

`test_controlled_incremental_consolidate_step` in `evaluation_serial` executes
unmodified generated identity and column-permuting MAP plans through ordinary
STEP, verifies actual suffix checkpoints, stops at all four algorithm phases,
and exercises both cancellation/retry and retained work-limit reset/resume.
Insert/remove successors preserve old public heads and callbacks until success;
canonical rows and signed events match a disabled-control/full-sort session.
Repeated cycles restore the governor baseline; checked destruction followed by
control and plan release drain the final retained credits.

This is O08 algorithm evidence, not F04 dispatch closure. Active differential
JOIN/CONSOLIDATE dispatch still refuses controlled execution. The subsequent ordinary JOIN bundle below supplies persistent index ownership
and host-atomic publication for its stated domain. Persistent sorted-prefix
reuse, recursive delta/frontier transitions, and actual retraction scheduling
remain open under G3b. No trace persistence is inferred from `diff.c` comments.


### G3b second bundle: persistent ordinary JOIN index ownership

`test_controlled_persistent_join` executes a generated three-head STEP plan.
Two heads share one right-key index and another uses a different key vector.
Native indexing/probe witnesses prove the route ran. A left-only successor
reuses both indexes without indexing any row; right insertion/removal rebuilds
privately, with signed observer parity against disabled-control/full-recompute
execution. A raw-created unrelated index survives the next controlled image,
and raw registry growth/pin consumers work after controlled publication.

`test_controlled_persistent_stops` injects cancellation and work exhaustion at
18 checkpoints spanning registry discovery/allocation/copy, index allocation,
key and chain initialization, request lookup/reuse, indexing/probing and host
prepare. Public heads, registry identity and entry generation remain unchanged;
reset/retry reaches reference parity and final destruction restores governor
credit. Work-limit recovery after image preparation is abort-and-retry, not
retained cursor continuation.

`test_controlled_persistent_refusals` qualifies held pins, pending transactions,
deferred invalidation, malformed native chains, admission denial for registry,
ownership slots and index storage, interrupted claimed RESERVED trims and
committed image credit before cutoff, and cancellation during postcommit
retirement. Checked destruction refuses a live partial index until cancellation
cleanup drains it. Refusals preserve public state;
invalid cached chains rebuild privately; committed completion delivers events
once. Admission denial remains ENOSPC; peer pressure is released before further
host cleanup. Denied reservations retain diagnostic payload but own no credit;
the wrapper restores their fresh token before generic cleanup. The focused governor fixture independently checks trim contention,
competing operations, wrong-thread/copied receipts and exactly-once credit.

Registry actions are admitted in 128-unit increments. Native row hashing and
candidate probes use the existing controlled JOIN key/cell charges even when
no row is emitted. Array/metadata initialization and retirement are separately
charged; allocator/free bodies retain the existing cooperative boundary. E07,
F04 and F04a remain open for actual differential dispatcher/trace/frontier
integration. This evidence advances only ordinary JOIN's F05a ownership domain.

## G3b acyclic append-delta host increment

The general **observed** controlled STEP host now selects the actual appended
suffix at an authenticated VARIABLE or JOIN-right occurrence. Direct-EDB
positive INT64 heads with at most one changed occurrence across their entire
body qualify after a charged whole-host audit. Other shapes and mutations use
existing controlled full recomputation. This is an acyclic insertion route;
raw `diff_operators_active` dispatch, recursive frontier scheduling, weighted
traces and incremental retraction remain unqualified G3b work.

`test_controlled_persistent_join` witnesses three exact delta selections of one
row for both left-input and right-input successors. Unchanged full-right native
indexes reuse their identity; delta-right joins use ephemeral indexes.
`test_controlled_append_successors` compares generated multihead results and
signed events with a control-disabled reference for repeated appends, duplicate
and nonmatching rows, filters, pure projections, unchanged union branches,
removal, mixed-input mutation, repeated-read and transitive-dependency fallback.
Eight host checkpoints exercise cancellation and work limits during eligibility,
delta preparation, plan preparation, exact selection, later-head execution,
claims, cutoff and committed retirement. Retry preserves parity and event
uniqueness; checked destruction restores governor credit. Existing primitive
copy/JOIN/CONCAT/consolidation boundaries remain their independent qualification;
these session checkpoints are integration evidence, not exact-cost formulas.

## G3b controlled recursive row-frontier increment

`test_controlled_recursive_frontiers` exercises generated single/mutual SCC
plans with recursive VARIABLE/left and JOIN-right occurrences, cycles, duplicate
seeds, filters, projections, acyclic consumers, observed/unobserved hosts and
17-column rows. Exact source hooks verify authenticated frontier dispatch,
later source row counts smaller than accumulated sets, and real zero-row inputs
while another head still changes. Initial/append/remove results and signed
events match a control-disabled reference. Repeated-occurrence fallback uses an
explicit borrowed view of compiler-preserved unrewritten bodies; it does not
qualify the default K_FUSION rewrite.

`test_controlled_recursive_frontier_stops` coordinates cancellation/work limits
at thirteen host/primitive points, including an admitted frontier constructor,
inside controlled row append, later-round source selection, physical/credit
retirement, a downstream consumer and the common cutoff. Public heads/snapshots
and pending inputs survive every precommit stop; reset/retry restores reference
parity, and checked destruction restores aggregate governor credit. Existing
recursive tests retain empirical exact/one-short session-budget coverage.
These integrated checkpoints are not new primitive exact-cost formulas.

Each comparison/gather action has a four-unit admission and handles at most one
INT64 cell plus bounded cursor bookkeeping. Constructors and row append reuse
qualified bounded metadata/row helpers; allocator/free bodies and callbacks
retain their existing cooperative exclusions. All children ACK before set
difference, all differences finish before rebinding, and all frontier ownership
transitions finish before the next round. Any precommit limit after frontier
preparation uses whole-host abort/retry, including later strata.

This advances E06's general positive INT64 linear SCC domain with attempt-local
row-frontier execution. E07/F04/F04a raw differential dispatch, weighted traces,
persistent epoch/rule-frontier publication, cross-attempt incremental retraction
and optimized/nonlinear variants remain open. No global diff flag is relaxed.

## G3b default generated linear UNION qualification

`test_controlled_recursive_union_heads` uses unmodified generated plans with
separate recursive branches referencing distinct heads and JOIN keys. Observed
and unobserved initial, append and remove attempts match raw serial and two-worker
fallback results, including exact head sets and signed event delivery. Source
checkpoints witness each branch, referenced-head selection, smaller and real
empty frontiers. `test_recursive_union_workers` separately requires a generated
EXCHANGE plan and nonzero TDD execution statistics before comparing exact sets.

The frontier stop matrix now covers seventeen checkpoints, adding map allocation,
partial 64-byte initialization, later audit entries and later-branch selection.
Authentication tests reject copied bindings and copied, misaligned and out-of-range
operator addresses; reserved old-head union slots remain unmapped. These are
integration checkpoints, not new primitive exact-cost formulas.

`test_linear_union_degree` rejects malformed/opaque/unsupported stack expressions
and `(recursive UNION seed) JOIN recursive`. `test_default_linear_union_plan`
requires natural linear alternatives without K_FUSION; the existing nonlinear
fixture still requires K expansion. Nonlinear borrowed-body fallback remains an
explicitly separate case. Persistent traces/frontiers and incremental retraction
remain unqualified and open.

## Positive linear frontier bundle: authority and recovery

The recursive UNION and acyclic append UNION execution units share the governed
operator-source map, while retaining mode-specific decoding. Their integrated
qualification is a separate atomic commit in the same PR.

`frontier_map_authority` runs at actual recursive and append selections. It
rejects copied stale records, live generation/attempt mismatches, copied,
misaligned, one-past and foreign-head operator slots. Live fields are restored
before evaluation continues. The added old-head VARIABLE is verified to remain
an unmapped full-source read. No freed transaction storage is dereferenced.

`test_controlled_append_successors` exercises twelve UNION checkpoints with
both cancellation and work limits: map allocation, partial zeroing, later source
audit, eligibility, suffix copy, plan preparation, later JOIN-right branch,
selection, later head, claims, cutoff and retirement. Existing publication,
pending-input, retry/event and governor checks apply. Additional generated cases
verify differential opt-out, callback clear/re-enable after completed operations,
nonmatching/duplicate contributions and zero-row mutation no-ops. These are
integrated host checks, not primitive exact-work formulas. They do not qualify
initially unobserved acyclic append or an empty selected append suffix; real
empty selected frontiers remain covered by the recursive fixtures.

`test_controlled_frontier_map_failures` independently exercises acyclic and
recursive hosts. It distinguishes combined-metadata governor denial (`ENOSPC`)
from test-injected map malloc failure (`ENOMEM`). The no-JOIN fixture excludes
index reclamation from hiding denial. Competing credit is released before
cleanup; failures preserve public snapshots, pending input and zero events.
Reset/retry matches raw head sets and signed events, repeated STEP does not
replay delivery, and checked destruction restores aggregate governor credit.


### Callback-free successor integration (#2294)

Completed callback-free acyclic STEP admits declared public EDB mutations and
promotes the next evaluation to the general private-head transaction. Initial
legacy admission costs remain unchanged. Failed and zero-row mutations do not
promote. General successors preserve public heads and input staging until the
coordinated cutoff, and retained attempts continue to reject input/callback
changes. Callback replacement is admitted at quiescent completed boundaries;
newly enabled notifications compare against the preceding completed heads.
`evaluation_lifecycle` qualifies generated unary and dependent/multiple heads,
duplicate and nonmatching inputs, callback changes, repeated signed cycles,
setup/later-child stops, reset/retry and governed destruction. Existing
`evaluation_serial` primitive and initial-host boundary assertions remain
independent. This adds host coverage, not new operator/representation support.


### Evaluating SNAPSHOT integration (#2295)

Fresh and normally dirty controlled snapshots use the general private-head
transaction. The complete staged registry supplies snapshot rows before
retirement claims; copied tuples and observer events are admitted before one
publication cutoff. Evaluation, preparation and the completed report share one
attempt ID and allowance. After cutoff the complete tuple batch is delivered
before fallible retirement; callback cancellation remains sticky for the next
attempt. Stable snapshots keep their independent charged staging path.

The synchronous wrapper drains internal continuations. Its payload and callback
context never escape the call. Any failed precommit snapshot discards its
private transaction, including a failure at CLAIMS/CUTOFF; retry reconstructs
it without skipping preparation. Internal DIRTY and SNAPSHOT_RETRYABLE states
separate legal evaluation from an unrelated retained STEP. A completed numeric
recursive host with current authorized append provenance and no active frame
is normal DIRTY input too; its snapshot rebuilds through preserved recursive
bodies and the same private transaction. Other backends must
explicitly opt in before controlled snapshots may evaluate.

`evaluation_lifecycle` proves fresh/dirty observed and callback-free reference
parity, shared attempt identity, evaluation/preparation/claim/cutoff stops,
allocation failure, unchanged public registry/heads/input generations, protected
mutations/STEP during snapshot retry, different retry callback contexts and
postcutoff full delta/tuple delivery. Generated numeric recursive
STEP/append/SNAPSHOT, preparation stops/retry and future STEP parity are also
qualified. Its measured whole-host one-short test is
empirical and does not replace independent primitive cost oracles. Previously
unsupported operator and representation domains retain their separate owners.


### Mixed lifecycle qualification (#2294 / #2295)

`evaluation_lifecycle` additionally stages mutations across multiple EDBs before
one successor, alternates STEP and evaluating SNAPSHOT, changes callbacks at
completed boundaries and compares relation-qualified tuples and signed events
with raw sessions. A source compaction refusal caused by live storage ownership
must still match the raw contract; admission does not erase that protection.
Actual in-evaluation hooks reject nested STEP/SNAPSHOT, input mutation,
destruction and control reset/configure. A separate live STEP and an externally
active control attempt remain protected.

Supported FLOAT scalar schemas/physical values, nullary output, empty input and
rejected input are exercised through actual generated snapshot hosts. Empty and
no-output cases have nonempty positive controls. Metadata/value reservation
denial remains ENOSPC with denial metadata, distinct from value allocation
ENOMEM; failed fresh/dirty snapshots preserve heads/events and retry, and
checked destruction returns all governor credits after program ownership ends.
The installed typed facade has no evaluation-control attachment API in this
scope (#1823); these are typed engine/source tests, not a claim of end-to-end
controlled installed typed-facade coverage. Existing raw typed facade regressions
remain part of the broader suite. New scalar/operator domains retain #2299–#2301.

## Differential selector and removal qualification (#2296 / #1953)

The `evaluation_differential` suite adds the following current dispositions to
E07/F04/F04a and the selector intersection of E08/C04. It does not enable the raw
synchronous differential dispatcher inside a controlled attempt.

| Predicate | Controlled destination and evidence | Remaining boundary |
|---|---|---|
| Non-strict scalar five-op batch fallback, iteration zero | VARIABLE AUTO/FULL/DELTA/EMPTY/EMPTY_AFTER_SEED and JOIN-right AUTO/FULL/DELTA use existing charged composed reads and JOIN. 375 internal-plan/source combinations compare exact tuples to an independent selector oracle and the same raw plan. Smaller matching deltas distinguish selection from a full read; right AUTO stays full when left is delta. Stops immediately after right selection retry without publication. | Internal-plan selector contracts are labeled as such; no compiler-generated claim for edited modes. Strict/output/worker/foreign-state guards stay unchanged. |
| Completed callback-free binary INT64 `edge`/`path` host with preserved declared body | Read-only admission proves quiescence and current old closure/input provenance. Only a successful nonzero removal promotes to the existing general transaction; old public heads survive until cutoff. Generated default differential-enabled tests cover STEP/SNAPSHOT, append-before-remove, repeated same-source removals, callback changes at completed boundaries and later mutations. | A failed or zero request does not promote. Real source readers still refuse destructive removal. General recursive domains remain #2302. |
| Fixed versus dynamic private bindings at ordinary controlled JOIN | Fixed bindings decline general-only persistent index reuse and keep the authenticated bounded local index. Dynamic bindings still require the exact live general transaction identity; copied/forged dynamic bindings are rejected. | No new index owner or raw fallback is introduced. |
| Generated scalar JOIN/dependent/stratified-negative mutations | Public insert/remove operations drive observed/callback-free STEP and SNAPSHOT. Nine cycles include mixed mutations, duplicates, missing removals, left/right deletion, restoration and genuinely empty results with nonempty controls. A raw observed STEP naturally selects differential mode; controlled hooks independently witness private evaluation and the absence of append overrides on removal. Exact relation-qualified tuples and signed events match references. | The raw incremental removal producer still stages one input relation at a time. A conflicting second input removal remains EBUSY; same-input accumulation and later operations remain usable. |

`test_recursive_removal_recovery` supplies route-local #1953 evidence with actual
session admission: pre-cancel/entry exhaustion, metadata/lease/child/claim/cutoff
stops, private JOIN index building and no-output probing, and late post-cutoff
stops. EAGAIN retains one attempt ID. Precommit returns preserve the old head
identity/content, changed EDB generation and pending input; released claims
permit a new reader. Reset/raised-limit retry starts a fresh report and emits
exactly the removed tuples once. Post-cutoff delivery completes before retained
retirement; a late work stop can be reported without rolling back delivery.
Frozen reports, subsequent insert/evaluation, checked destruction and zero
governor credit after full ownership teardown are asserted.

The extended bundle qualifies physical scalar timestamp/signed-weight
transport, value-projection dispositions, stable consolidation representatives,
actual session/removal recovery and timestamp ownership retirement; see
[PHYSICAL_METADATA_AUDIT.md](PHYSICAL_METADATA_AUDIT.md). The complete iteration-cap
inventory and convergence/stop/retry fixes are in
[ITERATION_CAP_AUDIT.md](ITERATION_CAP_AUDIT.md). Raw foreign flag admission,
persistent weighted traces, compound/spill representations, other recursive
domains and #2293's platform/final-SHA acceptance are not inferred from these
results. These remaining predicates retain their existing issue owners;
completion of this bundle alone does not close every #2296/#1953 obligation.


## Historical JOIN host implementation stages

The following sections describe the scope at each prerequisite landing. Their
then-open #2297 obligations are superseded for ordinary serial JOIN by the
[current acceptance record](../2297/JOIN_HOST_ACCEPTANCE.md). They do not
supersede the separately tracked LFTJ, worker or materialized algorithms.

### Controlled per-batch session consumers (#2297, initial restricted domain)

`evaluation_join_hosts` witnesses actual prepared producer generations,
per-batch FILTER/MAP, transformed sink rows and serialized extent/ACK in the
original unobserved non-strict five-op STEP fixture. It covers64 candidate pairs,
32 two-row batches,257-lane rows, narrowed projections, arithmetic MAP, actual
physical source stamps, left-delta and owned forced-empty inputs. Independent
literal tuples and a control-disabled reference check results and source
images. Reject-all traversal and terminal no-batch schema are separate cases.
No output generation is forged for an empty producer.

The original owning entry moves to a frame-owned parked slot while the batch
is borrowed. Exact host/generation/op scope admits only the current consumer;
ordinary stack access, owner release, parent publication and cleanup refuse
while the entry is parked. Actual consumer reset/ACK remain legal. Restore
precedes producer ACK, and each independently owned transformed relation is
retired through an actual funded scalar receipt. The final original input is
validated reversibly under its original target before replacement.

Deterministic cancellation/work-limit cases include consumer source-end,
private commit, control release, finish, reset and ACK for FILTER and MAP,
restoration, producer ACK and final private replacement. Empty-schema aborts,
allocator/admission failures and a late arithmetic ERANGE leave public heads
unchanged; reset/retry and checked destruction retain their resource contracts.
The tests assert the original frame/control identity and reject copied owners,
wrong operations/generations and premature parent access.

Direct composed384/383 and real classifier-authorized session1152/1151 funding
cases preserve actual previous receipts. The latter's finished reports show
768 consumed on refusal and1152 on progress, with no consumer action on the
refused grant. They establish the facade chain and its nested root's remaining
768 capacity by decomposition of the unchanged384 source fees, not by sampling
active accounting or inventing standalone root authority. Final original work
is compared empirically with normal-funding runs; primitive literal-cost
oracles remain independent. An unauthorized manual batch request remains an
ENOTSUP test and consumes its genuine bootstrap receipt.

This unit does not qualify other batch plan shapes, SEMI/ANTI hosting, strict
mode, local/shared output caps, observed/SNAPSHOT wrappers or their successors.
Those remain mandatory bundle work; E09/C04 and #2297 are not closed here.


### General batch admission and FULL probe prefixes (#2297)

`evaluation_join_probes` extends the actual session host beyond that original
fixture: a compiler-generated negation body, an explicit SEMI projection into
an ANTI stage, no-FILTER/no-MAP tails, missing-right truncation with and without
an earlier FILTER, NULL keys, unresolved-name column-zero fallback (including overflowing and
non-ASCII numeric suffixes), platform-specific `strtol` index conversion, a large
FULL right source and a distinct `$d$gate` canary, and a multi-head plan.
Literal relation-qualified tuples and the same control-disabled plans are
independent result oracles. These internal edited-plan cases are not claimed
as compiler-generated selection; the negation and multi-head bodies are.

The schema-only factory and owned template retirement run before producer
creation. Hooks assert no probe-index work during schema preparation and
positive index/consumer work after producer preparation. Exact stage FULL
source identity is checked at consumer START; delta substitution and writes
through the retained source reader are rejected. The effective prefix length
leaves excluded stages on the original numeric cursor, so a missing-right
standalone probe preserves the entire entry and later MAP executes once.

The new tests stop at every schema construction call, FULL/key qualification,
partial stage initialization, schema END/retirement, producer/consumer/ACK and
private replacement. Allocation faults and enforcing-budget denial drain
all temporary resources; reset/retry matches the canonical reference. Actual
classifier-authorized facade grants1151/1152 exercise probe START/STEP/ACK
with finished receipts768/1152 and unchanged final original consumption
compared to an ordinary funded host run. Those host totals are empirical;
the existing primitive exact and one-short contracts remain separate.

Strict/cache/local-cap ordering, shared-count operation rollback and observed
STEP/SNAPSHOT/successor policy qualifications remain required before claiming
all E08/E09/F01–F03/F02a–d/C04 predicates closed. The empty probe fixture
retains an initialized scalar schema after removing all rows; an unspecialized
empty EDB descriptor still needs its own bounded source disposition.


### Authentic unspecialized empty-source reader (#2297, primitive)

`relation_empty_source` exercises the real no-insert INT64 EDB constructor
state, separately from initialized empty FLOAT/STRING tables. A distinct
empty-source record acquires both descriptor and canonical-owner gates before
checking the fixed no-payload image. It preserves declared width/graph
metadata without manufacturing physical columns or scalar HELD authority.
First insert, direct schema mutation and checked destruction refuse while
that lease is held, and succeed after its actual gate releases complete.

Original-attempt acquisition and validation remain separate from independently
funded END. Tests cover partial acquisition, pre-validation and late stops,
wrong-thread/copy/stale-ID calls, malformed payload/Arrow/alias states, frozen
original reports, and normal insertion/scalar reading after drain. This is a
source primitive foundation; VARIABLE/JOIN/probe/LFTJ destination integration
for unspecialized empty EDBs remains outstanding until exercised through the
real session hosts.


### Borrowed no-insert VARIABLE and ordinary JOIN (#2297)

Normal FULL/AUTO VARIABLE now acquires the authentic empty-source reader and
installs the exact borrowed descriptor after actual END. Direct numeric and
composed fixtures assert physical width0, `schema_ok=false`, unchanged Arrow
state and future graph metadata; declaration width never becomes a physical
column. Forced-empty constructors retain their existing admission boundary.

Ordinary owned JOIN has a separate authenticated metadata view for these
sources. Left-empty, right-empty and both-empty fixtures compare raw results,
projection/default types, output ownership/delta and FLOAT mismatch errors.
The producer host uses a zero-width routing hint before normal scalar HOLD;
the ordinary destination independently proves the empty constructor image.
`evaluation_join_hosts_domains` also runs genuine compiler/session no-insert
inputs with batch0 and configured64. It exercises first insertion into those
same descriptors after completion and an admitted ordinary dirty successor.
Configured dirty batch admission is still separate policy work; that successor
witness deliberately disables batching and does not qualify that policy.

Numeric and composed source END and owned non-stream JOIN reader END receive
the actual independent funding before the generic HOST384 debit. They pay
dispatch1 plus the reader's real release/final-clear charges; pending receipt
consumption and normal cleanup retain HOST384. Zero-success intermediate
release and CAS retry do not authorize install/commit/ACK. Tests cover a
refused dispatcher, dispatched funding refusal, partial descriptor acquisition,
cancellation/work stop, malformed source shape, protected schema/destruction,
completed-report preservation and first insertion after drain. The new query
refuses a real active stream frame; no stream cleanup authority is introduced.

A stale standalone missing-right probe rejection is corrected to the existing
exact-repush semantics and checks that the original entry is unchanged. This
unit does not qualify forced-empty bare selectors, present-empty standalone
SEMI/ANTI, LFTJ physical-zero keys, strict/cache/output-cap/shared-count policy
or observed STEP/SNAPSHOT and configured batch successors. Those remain
required in this grouped PR before either issue can be closed.

Zero-row right FILTERs still validate size/data and the real new-like graph
recipe before key/type/output work. SIMPLE recognition shares the metered
instruction decoder and exact raw grammar. NON-simple setup uses the raw
compiler opcode domain: STRING comparisons really compile, HASH/CRC and
malformed/unsupported programs take the unevaluated fallback. Its compiled
owner is stored only for real PROGRAM cleanup and is never passed to numeric
evaluation. Existing nonempty numeric compilation keeps its prior domain.
Tests distinguish these paths with actual allocation/checkpoint witnesses,
including maximal VAR digits, invalid/truncated forms, NULL data, graph
recipe errors, FLOAT mismatch, missing/forced-empty bypass, original stops
and actual compiler ENOMEM/ENOSPC with source/program credit recovery.
The bounded path omits optional empty filtered-table/cache materialization;
it governs every allocation it actually attempts and does not claim identical
cache-specific memory thresholds to raw execution.

The same session-host empty-input matrix additionally runs an explicitly
modified right-FILTER plan with batch0/configured64, then first insertion and
ordinary dirty execution. This edited-plan witness is separate from its
unchanged compiler-generated base plan.


### Forced empty VARIABLE materialization (#2297)

The genuine empty-source record now also reaches the existing forced-selector
SLOT/NEW/END protocol. Its new-like sibling revalidates actual HELD authority,
constructs an owned initialized physical-width0 relation and preserves the raw
declared metadata without fabricating a scalar HELD record or physical lane.
A future graph column at width0 produces the raw clone EINVAL; normal FULL/AUTO
borrowing still preserves that original descriptor. Existing initialized
physical graph cloning remains on the unchanged scalar recipe/fee path.

Direct numeric and composed fixtures compare raw VARIABLE metadata, exact
borrow-versus-owned identity and delta flags for FORCE_EMPTY, seeded missing
FORCE_DELTA, and the actually admitted iteration0 FORCE_EMPTY_AFTER_SEED AUTO
behavior. The latter is not claimed as the outbound-only recursive skip.
Tests cover genuine bare versus initialized graph sources, private output
allocation/admission failure, stops after real constructor credit commit and
before install, actual independently funded source drainage, zero publication
on failure and complete governor recovery after ACK. Primitive copy/native
thread checks also reject unauthorized calls to the new constructor sibling.

These are internal selector fixtures, not a claim that the compiler emits every
selector on the current public default route. Present-empty SEMI/ANTI, LFTJ
qualification and the remaining strict/cache/cap/shared/observed/successor
policies still follow in the same grouped PR.

### Present-empty standalone probes and ANTI identity (#2297)

Standalone SEMI/ANTI resolve the actual FULL right relation before source or
projection checks. A missing right preserves the entire original entry,
including delta and segment metadata. A present bare descriptor instead uses
its genuine empty-source reader and funded END. SEMI creates the raw projected
empty schema; ANTI copies when required by empty/unnamed/timestamped input.
For ordinary nonempty named input ANTI preserves the original relation and
ownership, graph and sort metadata, and clears delta/segments as raw does.

That identity disposition has a dedicated authenticated numeric cutoff. It
checks the original entry and captured source generation after all readers and
temporaries drain, then transfers only the segment allocation into the inert
normal retirement slot. Existing finish frees that allocation once and never
retires the live relation. Fixed original work regions are CONTEXT224,
STATE192, three SCRATCH128 regions and CUTOFF256; the existing FIRST_FINISH256
pays normal segment disposal. These are logical work envelopes, not latency
bounds. The call-local guard blocks recursive output/commit/reset and duplicate
cutoffs before old-target access or output mutation, and clears on every exit.

Tests compare actual raw missing-right and present-empty dispositions; cover
owned/borrowed sources, bare/initialized right, valid graph/names/sort metadata,
timestamp and unnamed copy branches, NULL/non-NULL segment pointers with zero
and nonzero counts, stale snapshots and wrong context/op/disposition, original
cancellation and an empirical exact/one-short host admission pair. Real
pre-cutoff and post-cutoff recursive calls leave checkpoint and original work
counts unchanged. Cancellation requested after cutoff does not undo success.

A real configured64 pipeline fixture truncates before a bare FULL SEMI right,
restores the entire owned 28-row prefix, then independently executes that probe
once. Its distinct nonempty delta canary prevents accidental delta lookup from
passing. The physical-width hint selects this fallback only; the standalone
reader supplies authority. LFTJ first-pass error order and the remaining
strict/cache/cap/shared/observed/successor policies remain separate units in
this grouped PR.

### LFTJ source-by-source sizing and error order (#2298)

LFTJ now completes each actual source lookup, incremental combined reader
acquisition and raw key/checked-size preflight before looking up the next
source. The raw fixed per-input sizing terms and row/width byte additions use
an independent semantic accumulator; they are not a fictitious reservation for
raw workspace. Type/shape compatibility waits until every input passes that
first pass. Genuine HELD readers are reused, with native token, descriptor and
canonical-owner gates and captured source generation revalidated; acquisition
is never repeated as a held-state query. Cleanup high-water includes a slot
before its first descriptor acquisition, and HELD clears only on actual final
funded release. Partial descriptor owners remain discoverable on every stop.

Original reader acquisition retains ACTION72. Each subsequent fixed protected
validation plus one arithmetic step, or one type/shape postcheck, uses a named
SOURCE_CHECK192 region; the raw fixed sizing prefix uses8. No new dynamic scan
or width/row loop is hidden under these fixed regions. Signature/name lookup
and existing copy/sort/seek/output work remain independently metered. The
source-order correction does not alter raw LFTJ strict/local/shared policies.

An actual pre-fix internal composed fixture returned raw EINVAL versus
controlled ENOENT for bare input0 followed by missing input1. New comparisons
cover both missing/key orders and earlier type mismatch versus later missing
or invalid key, with a postcheck witness distinguishing equal EINVAL paths.
INT64 empty output comparisons use effective NULL=>INT64 type semantics;
existing tests that require physical type-array presence remain unchanged.
FLOAT/STRING empty and graph cases additionally prove actual private source
preparation, separately from natural typed final-head session controls.
Checked arithmetic edge tests use real helpers, not forged enormous buffers.

Ten deterministic stops cover descriptor-only acquisition, genuine combined
HELD, every raw arithmetic stage, the next input and postcheck. Tests check
exact accumulator progression, cleanup high-water, unchanged source snapshots,
mutation EBUSY while held, short independent dispatcher refusal, fresh funded
drainage and successful insertion after ACK. Existing copy/sort/seek/output,
private-shadow and natural nonempty typed controls continue to run.

A separate schema-context defect was exposed during this qualification: raw
LFTJ constructs default-INT64 intermediate output while the private controlled
output carries captured FLOAT/STRING types. A real admitted internal composed
FLOAT-empty LFTJ followed by FLOAT JOIN returns raw EINVAL versus controlled
success. This is not normalized away as nullable INT64 representation. The
following separate causal schema correction records its resolution. The strict,
cache, cap/shared accounting and observed/successor policies also remain open.

Framed reader-contention and partial-abort fixtures now wait on the actual
RESOLVE/SOURCE_READER phase. They retain real descriptor/storage writer denial,
combined-reader transition and pending cleanup assertions. Duplicate input0
still rejects with its writer held before acquisition; a later duplicate now
explicitly observes the earlier combined reader and checks full drainage on
ENOTSUP, rather than holding an artificial writer forever before that lookup.
The raw reference's actual sorted-arrangement cache is released through its
normal API before referenced sources are destroyed. The first failed expanded
validation (that test wait assumption and a raw-fixture sorted-cache leak) is
preserved separately and does not approve this corrected candidate.

### LFTJ default output schema and continuation parity (#2298)

Controlled LFTJ now uses the existing auto operator constructor for its private
output, matching raw NULL column_types, default INT64 Arrow fields, generated
names, declared/graph metadata and no timestamps. Input key types still govern
actual FLOAT ordering/canonicalization and STRING-code comparisons. A later
plain projection inherits raw default types; a typed expression derives its
result type from its actual opcode. Captured source types no longer leak into
following JOIN/SEMI/ANTI compatibility decisions. No raw engine or compiler
behavior changed. The already charged source-type scratch pass remains in
place as private work and does not determine published output schema.

The constructor retains its actual ENTRY128, PREPARE128, BUILD_CALL128 and
EXTERNAL128 envelopes; builder byte/column/allocation regions still charge
individually. OUTPUT_CREATE's fixed suffix fits the established external caller
room. Total work is not asserted identical to the formerly typed constructor,
and primitive fees remain unchanged. Initial capacity uses actual pre-counted
rows as a bounded allocation alternative, not a promise of identical raw
cache/resource thresholds. Lexical partial outputs are destroyed on error;
only successful construction installs the owned LFTJ output slot.

The original admitted FLOAT-empty LFTJ→FLOAT JOIN red fixture now matches raw
EINVAL; nonempty FLOAT JOIN/SEMI/ANTI also match raw errors and preserve source
images with no public output. Internal complete-plan comparisons include empty
and duplicate nonempty INT64/FLOAT/STRING-code inputs, raw direct output schema
and physical row bits, ordinary/probe successors, plain projected MAP and
nonempty opcode-directed FLOAT addition followed by consolidation. Only
NULL=>INT64 representation is normalized in generic continuation comparison;
FLOAT/STRING are never declared equivalent to raw default metadata. The direct
LFTJ oracle additionally requires actual NULL types and matching Arrow format.

Natural compiler-selected wide/nonleading/duplicate session fixtures now check
final head names, effective types, Arrow formats, declared/graph metadata and
content in actually admitted plain/callback STEP and SNAPSHOT cases. Their
FLOAT head obtains its type through the real generated continuation, rather
than leaked LFTJ source metadata. They do not qualify still-guarded modes.

Existing output allocation and admission failure/retry tests now also stop
after actual constructor credit commit and immediately after successful
untyped output construction. Original cancellation/work exhaustion produces
no event or head, preserves source snapshots, drains real owners and recovers
governor credit; retained prepared host images keep mutation protected until
reset/retry or checked destruction. Type-sensitive consumer errors likewise
retain only private cleanup-owned prefix state. Strict/cache/local/shared and
general observed/SNAPSHOT/configured-successor policy completion remains
required later in the same grouped PR.

STRING-code continuation controls distinguish exact type policy from bit
identity: default-INT64 LFTJ output does not equal a STRING-typed right key,
while an INT64-typed right carrying the same codes is a positive match. Both
ordinary/probe results and independent literal cardinalities cover these
negative/positive pairs; no output is not treated as proof of code loss.

### Pin-free standard cache-original copy and owned-output abort

The internal cache-scalar-copy attempt clones the standard named canonical
heap/no-timestamp schema produced by actual ordinary and differential
materialized JOIN. It acquires genuine incremental descriptor/storage readers;
canonical sources with live alias borrowers remain readable. Source lifetime
is still the caller's responsibility: these readers cannot substitute for an
unpinned cache result's missing owner. No cache lookup, pin, statistic, victim
transfer, insertion or public policy admission is added by this primitive.

The held recipe drives a private metered constructor with retained cleanup
ownership at the final copier address, using the source's actual capacity,
names/types and declared/graph fields. The shared ordinary constructor remains
unchanged. The private output has constructor-issued exclusive ownership until
funded TAKE. Each
physical 64-bit cell is copied directly, including FLOAT bit patterns and
STRING codes; typed append is not used. Base rows and valid sorted/run
metadata match raw governed deep copy, including unused run slots; invalid
run metadata is normalized to zero. Fresh descriptor identity is independent.
Only copied status/shape is queryable. A separate real128 grant transfers the
completed output after source END. ACK rejects an untaken owned output.

Late forward failure retains the initialized constructor prefix and its real
reservations, or the installed output, at the original copier address. Fresh
CONSTRUCTOR_END192 turns dispose one actual child/name/column/table/descriptor
or release the saved governor reference. Each admitted token adds a real121
native refund admission:312 refuses after consuming192 with its token, flags,
credit and phase unchanged; fresh313 progresses exactly one refund. Complete
containing source is at most240 with real intervals at most133. No synchronous
constructor destructor is hidden in the failing forward return. Original END
and a live successor with zero consumption are covered alongside a genuine
17-byte committed peer that survives all cleanup. Genuine first-allocation
failure exercises a RESERVED token; cancellation after the last commit
exercises all three COMMITTED tokens, without seeding native phases or flags.

The selected reserve SOURCE caller160 owns current81 and one-use78 (159 total),
including the ordinary three-cell `ref_get` body. Typed OVERFLOW has a separate
current83/terminal28 history. Private saved-ID phase/tail/verdict checkpoints
do not exempt ordinary `charge` or its mutex/locked bodies. ADMITTED preserves
the hook/guard/zero-check order in its owning reserve body. The original-only
known64 credit helper preserves counter/CAS semantics and counts the first
native iteration; complete credited restoration including its caller fits64.
Arbitrary ROUND164 retries fund themselves. Actual unprocessed source at the
dominant cut is235-3 evaluated fronts+3 caller error cells+18 constructor/copier
ancestor cells=253/256. BUILD192 pays its complete120, including those18 cells.
Commit caller128 owns80 current+11 bootstrap+36 terminal=127. All original
prices, callback work labels and report amounts remain unchanged. Generic
capture/refund callers retain their separate source obligations.

Independently funded END drains source readers. Separate256 ZERO and BEGIN
turns clear the scalar and managed records respectively. BEGIN establishes
native identity and four final-address EMPTY tokens in that same activation.
PREPARE takes192 wrapper plus192 native-source work, with exact383/384 refusal
and progress tests; its existing finite phases validate one token or one
column/pointer pair per turn. COMMIT uses128. STEP uses256 plus its reached
native1 or64 debit, with255/256 outer boundaries and actual320 credit turns.
TAKE and ACK each require128. All these controls are independent of the
completed/stopped original; the shared scalar/managed API prices stay intact.

The private issuer creates flat, no-timestamp, no-ledger output. Retained
payload phase21 code is outside that positive provenance; a future genuine
producer reaching it requires576 and a fresh source/caller/driver proof.
The current512 cleanup driver does not qualify that future route. This unit
qualifies only the selected issued copier and its reached native dependencies;
other SOURCE callers, generic ownership and full materialized session policy
remain separate obligations.

Tests compare raw deep copy and literal metadata/cells for empty/nullary,
wide257 and grown-capacity sources, native types, FLOAT raw bits, run metadata
and live canonical aliases. Actual raw ordinary/differential materialized
originals remain standard even when inputs carry timestamps, graph or SIDE
compound metadata. Direct TS/compound inputs are explicitly outside this leaf,
not evidence of completed natural cache policy. Cancellation/work exhaustion
at forward phases, constructor allocation/admission/credit stops, partial
reader drainage, insufficient cleanup grants, reentry/copy/thread misuse,
output transfer and ACKed reuse exercise complete ownership recovery.

Separate direct scalar-retirement controls keep caller-owned external CACHE
debt through physical DONE, or exercise retained RELATION debt with no cache
ledger. Unrelated CACHE/RELATION/TIMESTAMP canaries prove subsystem separation;
this is physical-owner evidence and does not implement cache debt transfer.
The later registered pin/exclusion/insertion owner and strict/cap/shared and
general observed/configured-successor qualification are still required for
the grouped PR's completion.

### Selected JOIN/LFTJ scalar-retirement initialization

Actual frame-owned unary retirement, JOIN shape/transformed/sink retirement,
prepared batch abort and failed LFTJ output retirement use an additive
parent-bound initializer. The old raw scalar/managed begin, prepare, cancel
and step APIs keep their source and literal primitive tariffs. The previous
host formula187 did not cover scalar984B plus nested managed928B clearing;
these controlled callers no longer invoke that duplicate-clear sequence.

The actual parent selects its exact relation, scalar address and ownership
role before the first hook. BOOT128 records final-address/native identity;
ZERO256 clears scalar storage once; BIND192 establishes managed identity,
relation/address/phase and invokes all four genuine reservation initializers.
BIND latches the parent's begun flag immediately. RESET128 acknowledges only
the small initializer; its refusal retains the genuine begun receipt. No
prepare, commit or physical retirement is appended to these four actions.
The ZERO inventory includes123 eight-byte clear units and at most128 fixed
caller/helper units. BIND includes four token clears/initializers60, loop10,
managed fields10 and fixed caller/helper96. Compile-time layout guards keep
both within their declared regions. These are source inventories, distinct
from the runtime grants used to demonstrate composition.

Cancellation of old input preserves its relation/debt. Before BIND no writer
claim exists; after BIND a separately paid256 validates/releases the actual
two-writer round, invalidates ready and latches cancel-clear before return.
Later separately paid256 actions clear scalar storage, one 64-byte chunk
each from its end, so the target layout sets only how many run. Private
output remains with its parent until genuine scalar commit transfers
disposal responsibility. Physical DONE latches a drained state and returns;
further256 chunk actions clear terminal storage without dereferencing the
freed target or repeating physical retirement.
Parent busy/selection flags prevent reentrant mutation, retarget or cleanup.

Failed composed LFTJ output retirement has an authenticated narrow funding
class: direct wrapper128 plus one actual initializer/retirement action.
ZERO256 and terminal clear256 therefore progress with384. Entering RELEASE
is a separate128 transition, and BOOT/BIND/RESET consume their own real fees.
The class checks actual final-address/native frame/session/numeric owner,
original control/ID, failed disposition and retained output/receipt state.
Successful RELEASE and input-only cleanup retain their old384 wrapper and
up to386 whole-child cleanup costs. A fresh explicit cleanup request still
requires a genuine sticky original stop; a retained authorized failed
continuation survives original finish without polling that ended attempt.
The framed root keeps its separate384; root plus ZERO is768, never384.

Tests compare genuine initialized fields/token identities with raw begin;
exercise poisoned inert bytes and BOOT127/128, ZERO255/256, BIND191/192,
RESET127/128, actual READY cancellation and physical-DONE-before-clear;
reject copy/thread/target/reentry misuse; and preserve source snapshots,
ledger canaries, governor balances and finished-original reports. Actual
prepared batch abort retries every initialization phase with short grants.
The real composed path proves383 consumes wrapper128 while refusing ZERO;
the real framed path proves767 consumes512 while refusing ZERO and768
executes it. Successful RELEASE remains outside the new cleanup class.

This caller set alone does not cover containing session staging, recursive-round,
original CLAIMS or transaction-disposal initialization. The session protocol
below supplies those distinct ownership and rollback transitions.
The raw LFTJ metadata preflight remains a compatibility helper; the actual
controlled host uses the separate metadata cursor documented below rather than
charging its whole scan inside a fixed constructor envelope. Prepared unary
publication, registered cache
ownership/exclusion/insertion, strict/cap/shared policy and observed/configured
successor qualification remain prerequisites for the completed grouped PR.

The selector matrix retains all375 cases and two distinct stop routes. The
AUTO full-right case witnesses actual prepare self/control/session/op and
left-delta/full-right pointers, then checks payload/snapshot images only after
both genuine combined readers and valid snapshots exist. Cancellation fires
at actual host PREPARED. The forced-right-delta case keeps ordinary JOIN phase7
and its actual used-delta progress1 work stop. The obsolete common phase7
witness deterministically failed on the pre-initializer HEAD as well, because
the full-right host never calls it. Corrected instrumentation retains exact
stop codes, no publication/output before retry, source snapshot parity and
exactly one later publication with unchanged literal/raw output comparisons.

### Containing session retirement and native cancellation

Staging removal, recursive-round temporaries, per-original reversible CLAIMS
and failed/successful private candidate disposal use final-address session
progress alongside each existing scalar receipt. Selection stores the actual
parent, exact receipt/target/slot/replacement, role/index and native owner
before any initializer hook. Staging saves name-scan completion and its found
registry slot separately from scalar identity. Original/round/disposal indices
cannot advance until the selected action genuinely completes. Expanded
transaction/original sizes remain in actual admission and incremental zeroing.
No session caller invokes raw scalar begin or raw scalar cancel.

Each BOOT/ZERO/BIND/RESET is one actual shared-initializer action. BIND hands
a genuinely begun receipt to its parent before RESET may fail. Reversible
rollback obtains real maintenance first and uses distinct release256 then
scalar/progress clear256. Scalar clear includes123 eight-byte receipt units,
actual progress bytes and fixed caller/native/slot suffix under a layout
bound; it does not repeat raw cancel. Scalar commit remains the existing
single publication/disposal boundary. Physical DONE latches stable progress
and changes the exact owner slot callback-free, then returns. The next
clear256 never rereads or steps a freed relation. Per-original completed
retirement prevents RETIRE/destruction double stepping. Private EDB disposal
restores its public binding; failed head disposal nulls only its private slot.
A restored/NULL slot cannot make an outstanding terminal clear disappear.

The adjacent binary recursive managed path has a separate genuine SELECT128,
then one raw managed BEGIN256, existing managed leaves, and a later CLEAR256.
BEGIN inventories a single928B clear116, four token initializers60, loop10,
raw fixed12 and caller/native/funding/return at most58; it does not call scalar
begin or duplicate the managed clear. SELECT captures exact owner/native and
working/copy aliases in its own paid action. During destruction and token
retirement the selected continuation runs before any payload/NULL predicate
or independent abort disposal. Descriptor free can precede final credits;
no path rereads its target during that interval. At actual DONE the exact
owner and captured matching working/copy/typed source aliases become NULL
without another callback; later clear leaves unrelated/public objects intact.
Convergence/frontier code recognizes selected retirement before source reads.
Existing original per-leaf convergence work is preserved; new selection,
BEGIN, clear and cleanup funding remain actual maintenance work.

An unpublished legacy successor may own a native input reader before any
staging selection. Private maintenance is therefore reserved before that
reader is acquired. A terminal error with either genuine selected staging
or this reader latches its first result and keeps the original STEP active.
STEP returns EAGAIN while its actual native owner performs one cancellation
or END action. The input reader END pays128 for one real release_step/CAS;
a combined token needs two successful decrements (contention may need more
attempts), storage first then descriptor. Stage1 does not revalidate an
already released storage hold. Owner-NULL is terminal only when every active
token field is inert. The saved native parent stays authoritative after
scalar clear until reader END and a distinct FINALIZE128 complete.

A published legacy successor keeps the same input reader past publication.
After the delta callbacks and before observer REGISTER, which requires it
inert, the STEP releases it through the same END action 1: each action is
paid by MAIN maintenance (`WL_COLUMNAR_SESSION_STAGING_END_WORK`, 128) and
makes one `release_step`, one action per STEP call, storage first then
descriptor. The Original is not charged or polled for it. FINALIZE stays
cancel-only. A failed CAS, a refused charge or a stopped MAIN settlement
leaves the reader at its stage for the next call. Any result other than
EAGAIN, EBUSY, WORK_LIMIT or CANCELLED (a proof or release refusal, or a
MAIN protocol error) is kept and returned on later calls without a further
action; the STEP then stays pending and the session cannot be destroyed. No
fixture reaches that path.

Foreign STEP during these selected/pending states returns EAGAIN without
polling/debiting the original or mutating the continuation. The real active
ID keeps generic pending admission closed, including after a foreign STEP;
checked destroy rejects before closing or clearing its caller slot. Only
after all native owners are inert does FINALIZE report the saved original
result once. Idle destruction can then run on another externally synchronized
thread. No native release, mandatory allocation or retry loop is delegated
to an already-entered void backend destructor. Committed publication uses
its existing protected physical cleanup and cannot be canceled by this
uncommitted path. Existing WORK_LIMIT logical retry admission remains intact.

A refused cleanup action keeps its actual owner and copied protocol diagnostic.
Recovered refusal history remains queryable internally until the next real
operation. Once every obligation completes, final cleanup outcome is success;
a historical validator refusal is not passed as an unresolved cleanup error
that would override the saved original cancellation/work-limit result.
Original allowance/report ownership is never reset or replayed for cleanup.

Actual tests stop scalar initialization/READY/physical-clear stages in legacy
removal, multihead original CLAIMS, general positive recursive rounds and
binary managed retirement. They compare original public/source snapshots,
literal/raw results, callbacks and final resource owners. Real second-thread
STEP plus checked destroy attempts run while selected, during cancellation,
at input release_stage1 and after reader-inert before FINALIZE. They preserve
live IDs, exact gate counts and copied status, then verify legal foreign idle
destruction or a genuine retry that reacquires the saved source and publishes
once. A pre-staging observer allocation failure exercises reader-only cleanup.
The actual owner STEP also receives genuine127/128 test grants at END:127
leaves both gates/stage untouched with zero consumed;128 performs exactly one
decrement. This conditional test funding seam lends no token or disposal
authority; production cleanup uses its actual private unlimited maintenance.
Final zero-governor assertions occur after sessions AND the program-owned
intern table are released, with the external governor held for inspection.

This unit changes retirement initialization, rollback and ownership only.
Prepared unary publication, registered cache exclusion/pins/insertion, strict
arrangement/cap/shared operation policies and complete observed/configured
successor qualification remain required before completing the grouped PR.

Every actual selected scalar/managed continuation also registers with its real
containing STEP. The count is exclusion provenance; it never supplies READY
or source authority. The final genuine clear unregisters exactly once.
Foreign entry is rejected before cold sealing, phase/index changes, original
polling or cleanup. With an active original it returns same-ID EAGAIN. If a
real completed WORK_LIMIT retained a selected round, it returns that same
verified completed report/result while backend admission remains PENDING.
Legitimate reset/configure changes future allowance without changing this
completed proof. Only a successful real next begin retires that proof. Once
all owners drain, idle destruction has no creation-thread restriction.

The actual max-attempt boundary is qualified separately. A retained general
transaction round can finish real attempt UINT64_MAX with WORK_LIMIT; its
next real begin then fails EOVERFLOW before creating another attempt. This
failure retains the captured native origin independently of the selected
count while actual transaction disposal drains readers and metadata. Each
native call advances the existing maintenance cleanup only; foreign calls
repeat the same authenticated past WORK result without advancing it. No
new original attempt, allowance, callback or completed report is manufactured.
Each cleanup wrapper pays128; a separate genuine128 finalization prepayment
occurs before disposal can release its maintenance handle. After count0 AND
transaction disposal finish, that paid fixed suffix returns the saved actual
EOVERFLOW. No finish is invoked for the nonexistent new attempt. The original
MAX-ID report remains intact, and later owner-free begin still fails without
wrapping. Tests seed only the supported inactive attempt generator toMAX-1,
then reach these boundaries by genuine execution. They cover count0 with
metadata still pending, peer rejection, no publication/callback and final
foreign idle destruction and zero governor balance. The nonmax fixture also
proves normal new-attempt resume and literal/raw output parity.

Begin-failure disposal also holds a distinct lexical guard across its entire
maintenance/disposal/finalization call. It remains set while real scalar
children use their separate per-leaf guard, and while metadata reservation
FINISH_PREPARING/FINISH_RELEASING callbacks run. Backend STEP and SNAPSHOT
reject reentry before proof, funding, cold sealing or parent changes. The
actual MAX fixture reaches both exact metadata-token callbacks after count0,
then checks direct backend reentry leaves parent indices, token ownership,
public source, original report, governor observations and actual current
maintenance consumed unchanged. The test-only counter query copies the live
counter under its existing mutex; the completed-report API cannot supply that
observation. No maintenance handle or writable context is returned.

These source regions remain distinct: root read-only exclusion is at most98
fixed logical operations, BF turn wrapper including its lexical guards at
most124 within its own128 payment, and the future final fixed suffix at
most40 within its genuine prepaid128. Existing disposal leaves and allocator,
control/native runtime and registered cleanup boundaries retain their own
contracts; none of these inventories claims the entire disposal/STEP is128
or256. Test-only fixed counter observation has no production tariff or ABI.


### Bounded LFTJ metadata validation and stopped-parent cleanup

The actual numeric host validates LFTJ metadata at each operator's runtime
reach before acquiring that child's resources. Whole-plan preflight checks only
stack shape: LFTJ pushes one result, including when another result already
exists, and CONCAT consumes two. HEADER, one bounded NAMES position action and
VALIDATED each pay128. HEADER applies the raw minimum-header then strict or
nonstrict policy order; the reusable direct preflight remains pure and eager.
Name values, including NULL, resolve in actual input order so an earlier key or
size error precedes a later missing name. The runtime NULL result is ENOENT;
legacy direct preflight retains EINVAL. BIND_HEADER, one BIND_ENTRY and
BIND_FINAL pay192; each prior-name pair pays128.
The dynamic session binding path uses its actual registered generation and a
separate192 validation. These actions preserve the existing outer host proof
and its separate384 charge; that charge does not subsidize metadata work.

The checked constructor authenticates the exact live numeric/frame/native owner,
operation, captured metadata header and binding generation without scanning
names again. PREFIX pays256 for its fixed proof and1128-byte prefix clear;
INSTALL pays192 for binding the initialized child, with identity installed last.
The module sets a dispatch marker only around the callback-free constructor,
after the metadata checkpoint. Reentry from that checkpoint, copied parents,
wrong targets and changed headers cannot acquire the child or spend original
work. Legacy direct constructors retain their compatibility preflight.

A genuine completed CANCEL/WORK original can leave validated metadata before
any child exists. The dedicated stop-only cleanup preserves the actual completed
report and requires distinct live funding. It pays192, rechecks original report
and funding generation after its last hook, excludes output overlapping the
whole parent or actual frame, verifies actual empty frame state, then clears
only the fixed metadata proof. A separately funded384 ACK performs normal
frame release before dropping the parent's final original-control reference.
Neither action revives the original attempt or relaxes normal private-binding
validation. Active successors or replaced completed reports refuse cleanup.

The numeric suite exercises all64 positions, deferred null tails and source-error priority,
all four static bindings/six pairs, exact/one-short action grants,11 genuine
metadata stop phases under CANCEL and WORK, real copied/native/reentrant
refusal, sole-reference ACK, occupied frame and hook-injected payload refusal.
Actual stack.top and result.seg_count output loans reject before debit and
remain usable for valid retry. A funding hook genuinely finishes/resets/begins
a new attempt; the old generation rejects without debiting its successor.
The host domains group additionally executes a k64 owned-plan fixture and a
real observed dynamic binding registry larger than the static four-entry limit.
The k64 fixture deliberately edits owned plan metadata before session binding;
it is not evidence that the compiler naturally emits a64-input operator.

The first empty READY can now stop before metadata capture. Its dedicated
completed-CANCEL/WORK cleanup accepts only canonical READY, current LFTJ,
zero meaningful proof fields, no completed operator and an actually empty frame.
It checks distinct saved funding before that proof; it does not widen nonempty,
historic-child or successor authority. Registered native cleanup separately owns
second-LFTJ admission with prior stack output and a genuine active successor.
Current policy, source packets and real host evidence are recorded in
[the #2298 source map](../2298/LFTJ_SOURCE_ACCOUNTING.md). Full coverage closure
and unrelated cache/materialized/worker units remain tracked separately.


### Copied framed authentication and status foundation

The framed host now matches active requests through a copied inspection view.
It contains only const comparison tokens, IDs, flags, cleanup key and status;
it returns no mutable context, frame, stack or relation loan. The error-only
frame authenticator compares actual active lineage before inspecting the frame
and verifies exact embedded context and native ownership. Ordinary mutation
still acquires its existing mutable context; this foundation introduces no
prepared-publication marker or replacement capability.

Direct framed status retains its384 independent-funding fee. Host STATUS keeps
its outer384 plus inner384, including the old one-short failure metadata: after
the first charge, a refused inner charge still reports STATUS kind and the real
cleanup key, while status stays initialized. Observation consumes no pending
grant/previous tuple or original work and does not require an active original
attempt. Direct invalid-native observation returns EINVAL; host inspection
retains EBUSY. Existing ordinary mutation and child tariffs remain unchanged.

Both status and key outputs must be external to the complete actual frame and
mutually disjoint. Before debit, status captures the original control identity,
attempt/operation IDs and all five cleanup-key fields authenticated against the
actual frame/session. After its test-only checkpoint, it first checks live
session.cleanup_active before any saved frame/context access, then revalidates
native ownership, complete receipt generation, control/operation identity and
funding generation. Thus genuine frame retirement or address reuse cannot turn
a copied status request into a stale read. The control charge itself has no
production callback; the explicit test hook exercises this defensive boundary.

Serial tests reach actual PENDING, READY and DONE, compare all copied fields
and untouched context/pending tuples, exercise direct383/384 and host767/768,
reject actual frame and mutual output overlap before debit, and verify native
refusal. A genuine finished/reset original successor receives no status debit.
The retirement hook actually closes the DONE frame, acknowledges its receipt,
and optionally begins a real new receipted framed owner; direct wrapper,
frame-based and host STATUS all refuse stale observation without touching the
freed context. The new owner is normally aborted/drained and governors balance.
No address reuse, READY state, receipt generation or prepared marker is seeded.

The fixed expanded logical source inventories are separate from the payments:
authenticate29, common validation31 (previous upper34), copied inspection65,
frame-status180 and old context wrapper215. The host outer139 and inner180
are separate existing protocol regions; no whole STATUS-call256 claim is made.
These observations supply a prerequisite for later prepared unary exclusion;
cache/strict/cap/shared and general transaction acceptance remain outstanding.


### Prepared unary replacement: Mode A ownership precursor

The internal prepared receipt now owns a real exclusion marker on the actual
numeric frame. This extends the preceding observation foundation; it does not
yet select prepared publication from JOIN_DECIDE, cache insertion or the session
transaction dispatcher. The first constructor admits borrowed old relations or
owned old relations with an already prepared scalar retirement. Owned inputs
without that real retirement refuse before marker installation or original
debit. The caller first drives the existing scalar initializer and preparation;
paid validation later checks the actual final-address, native, two-writer
retirement, rather than treating eligibility flags as authority.

The caller surrenders existing mutable loans before beginning. While marked,
new stack/result/context loans, generic commit, scalar mutation, numeric parent
progress/ACK, constructors and checked frame cleanup refuse. Copied observation
remains available. This is internal serialized ownership, not a new public
session-destruction admission gate: the caller must retain the actual
session/frame/parent through receipt ACK.

Preparation captures the seven-field old/output entries, compares fixed aliases
and one real stack entry per action, then acquires actual descriptor/storage
readers in separate steps. A partially acquired descriptor is retained and
released through its genuine token. Owned old input uses the existing scalar
writers instead of acquiring conflicting readers. Validation checks entry,
snapshot, canonical storage, generation, token and native ownership again before
sealing. The final latch pays its own128 and an additional real future128.
The callback-free no-fail leaf moves all seven old fields to retired, installs
the candidate, clears its former slot and records committed success; it does no
allocation, polling, charging or cleanup.

Distinct live funding drives cancellation, one reader-release action at a time,
fixed work clearing and ACK after the original ends. Each action checks funding
before its checkpoint and charges the saved generation afterwards. ACK clears
the marker and all frame/parent/control/token authority before dropping its own
original-control reference. ACKED history queries use local receipt bytes only,
including after frame/control destruction. The actual numeric parent retains
another original reference, so the receipt cannot legitimately be its sole
reference while that parent remains alive.

A zero-result cancellation is RESUME only from genuinely prepared/sealed state
without a saved error. It removes the receipt's leases/marker without publishing
or changing either entry. ABORT preserves the first error for the trusted caller,
which must pass it to the existing owned funded scalar finish; generic commit
does not provide a universal post-ACK error guard. A late cancellation after
the no-fail commit preserves committed success. Borrowed retired segmented
entries release only their owned segment array in one paid128 action, then clear
the borrowed entry in a following action; relation ownership and scalar READY
authority do not change during that array-only step.

Copied inspection/status/key/query outputs cannot overlap known active frame,
prepared receipt or numeric parent storage. Host request storage is checked
before reading its reply pointer; reply storage is checked before initialization.
The typed private-binding getter likewise refuses protected output before its
ordinary NULL initialization. Status rechecks current owner ranges after its
checkpoint: a genuine newly created receipt at the former external output
address cannot be overwritten. Unmarked in-frame cleanup-key bootstrap remains
valid. These checks compare known owner ranges, not arbitrary opaque allocation
sizes, and return no mutation capability.

Numeric tests cover real success, ABORT and RESUME for borrowed/owned READY
inputs, original/lower-stack/result aliases, partial descriptor cleanup,
exact/one-short preparation and funded cleanup, copied/native/reentrant
refusal, active funding/original generation turnover and ACKED reuse. Serial
tests reach a genuine generated composed parent, prepare its actual unary
replacement, retain STATUS767/768 behavior, reject parent mutation, then finish
the real parent and compare output. This fixture manually exercises Mode A at
that real boundary; it does not prove automatic Mode B or cache selection.

These fixed source regions remain separate from nominal debits: INIT is at most
252 within256, reader acquisition125 within128, old/output validation174/159
within192, no-fail replacement35 plus a conservative caller suffix16 within its
prepaid128, reader drain117 within128 and receipt ACK125 within192. Existing
ended-metadata cleanup is exactly192 within192, so these helpers do not add
shared validation to it. The observation-only range helper expands its first
frame comparison directly; constructor geometry remains separate. With the
complete four-binding/six-pair validation, numeric STATUS is at most376 and
composed STATUS exactly384 within their unchanged384 fees. The latter has no
spare capacity. Existing native/control/allocator boundaries remain qualified;
these inventories do not establish a whole session turn bound. Legacy
private-binding setup callers still require their own containing-route audit,
rather than inheriting a fictional whole-call384 proof from STATUS.

The binding getter also checks the live record's stored session when the supplied
session differs, before normalizing output. A wrong supplied session combined
with a wrong frame, control, ID or native thread cannot hide that actual
session's protected receipt. This is read-only range exclusion, not mutation
authority: full numeric/private-binding validation still runs once afterward.
NULL/nonself owners intentionally return EINVAL without changing output because
their output association is unproven; genuine self owners with safe external
output retain NULL normalization on ordinary argument errors. Caller-owned
record/session storage must remain live; this is not arbitrary pointer validation.

### Prepared unary replacement: Mode B ordinary JOIN primitive

A separate typed constructor now binds the actual quiescent ordinary JOIN_DECIDE
context. The receipt and its work are cleared in separately funded steps of at
most 64 bytes (INIT under 256, CLEAR_WORK and FINISH_CLEAR_WORK under 128), so a
step's price does not depend on the layout and only the number of funded steps
follows the target ABI. The former 392/256 byte ceilings were Linux layout
ceilings, not price bounds; the target-compiled guard now pins the chunk and the
uint32 cursors, and `test_prepared_init_chunk_exact` pins the exact and
one-short step counts on both BEGIN entry points, with a one-short refusal
before every construction action and an Original cancellation after every action
but PUBLISH. Layouts (data, not bounds): Linux LP64 receipt 392 as recorded
below and work at most 256, the former guard (7 and at most 4 steps; the test
prints the actual values); measured on Windows, native MSVC x64 368/240 (6/4)
and MSVC with C11 threads and its 16-byte `thrd_t` 416/272 (7/5). The
constructor leaves confirmation false. Paid header proof authenticates the
actual JOIN operation and REPLACE disposition, pending parent binding, native
ownership, original control identity and both borrowed output pointers. Separate
state and three scratch proofs establish cleanup completion, and repeat before
sealing. The context's output remains a genuine borrow through publication;
CONTROL clears it and FINISH clears the private borrow.

Publication moves all seven entry fields and uses the genuine JOIN delta result.
It records success, clears the JOIN decision history and advances the actual
context to CONTROL while retaining its original pin for normal release.
A zero-result RESUME leaves the genuine JOIN decision for the existing driver.
ABORT hands the first error into the authenticated context before releasing
exclusion. An unconfirmed receipt requires a distinct funded192 cancellation
action to authenticate that context without polling the original generation.
This preserves an actual first cancellation or work limit even after the
original control finishes, resets and begins a successor. An unsupported
ANTI_KEEP_ALL or MISSING_EXACT context receives no context stores from this
cleanup; only the attempted receipt's resources are drained.

Numeric tests drive real CHILD and PENDING boundaries, retain the actual
outstanding child tuple unchanged through receipt ACK, consume that tuple first
and then resume normal parent progress. Real preceding JOINs produce owned old
inputs; borrowed inputs and both segmented variants retain exact ownership
through publication or abort. Chained delta selection compares actual output
against the raw route, including six versus24 downstream rows. Genuine missing,
forced-empty, zero-row and bare inputs exercise empty replacement. Every new
header/state/scratch phase and typed constructor has an independent literal
exact/one-short budget oracle. First-stop tests verify successor debit remains
zero. Unsupported-context tests compare the untouched context and real fallback
against an unwrapped reference, including whether cancellation was actually
polled.

The fixed expanded source inventory is separate from nominal payments:
typed INIT252/256, header113/192, state83/192, each scratch65/128,
reader acquisition123/128, old validation at most172/192 and output157/192.
Normal cancellation is81/128 and unconfirmed cancellation142/192.
No-fail publication plus conservative caller allowance is64/128; drain117/128,
sanitize143/256, clear92/128 and ACK125/192 retain their existing bounds.
Existing ended metadata192/192, composed STATUS384/384, ZERO and FINISH254/256
and prefix249/256 retain their separately qualified inventories.

These fixtures manually select the primitive at an actual engine boundary.
Normal context-owned FINISH is the legal post-ACK disposal route for this
precursor; its generic owned disposal is not certified as bounded scalar cleanup.
Automatic receipt storage, selection and funding, a bounded context FINISH
adapter, actual cache policy integration and the containing-route audit of
legacy binding callers remain separate required work for the grouped issues.

### Context-owned bounded ordinary JOIN FINISH

A separate typed FINISH lease now reuses the genuine ACKED prepared receipt at
its original address. Actual CONTROL first releases the context's original pin
and reaches quiescent FINISH. The new constructor authenticates that frame and
numeric owner, retains the original allocation, and installs the existing
prepared marker using distinct live cleanup funding. It never polls or charges
the original attempt or its successor. Header proof authenticates ordinary JOIN,
the cleared decision history and actual private output before changing cleanup
state. Different SEMI/ANTI contexts receive no context writes and can drain only
the attempted lease.

The lease preserves original unary control/ID binding until the existing parent
RESET. It clears the context's private output borrow, uses the real staged scalar
initializer, acquires actual descriptor/storage writers, validates columns and
prior-pointer pairs, and earns genuine READY. A finite preparation sibling checks
one managed token per phase16..19, then the pool/accounting header in20. Governed
timestamp or recorded timestamp debt takes a separate pending phase21. That phase
charges a real additional192 before constructing the exact checked payload shape.
It restores phase2/column0/READY only after the original overflow and retained
capacity checks succeed. No caller phase or READY flag supplies this authority.

Scalar retirement commit transfers actual destruction authority, then clears the
selected entry, its shadow, the saved private borrow and historical unary snapshot
before any later descriptor free. Disposal advances one column, schema child,
pointer, managed credit or terminal claim action at a time. The bridge routes
ledger phase12 through an additive one-CAS acquisition sibling. Its local
publication is immediately applied/released or cancelled before return; neither
a held gate nor funding/stack publication borrower survives the call. The actual
governor CREDIT checkpoint now rechecks the saved cleanup ID after its hook and
before credit CAS, retaining the claim if the cleanup generation changed.

Segment disposal is an irreversible legal cleanup prefix. The selected entry and
shadow lose that array, and only a matching historical snapshot loses its segment
fields, before free in one callback-free action. A different live original ABORT
array remains intact. Pre-retirement decline resets actual initializer state,
releases genuine writer claims, clears scalar state and restores the remaining
legal FINISH owner/private relation borrow. It never recreates a freed array.
After relation retirement commit or borrowed-entry terminal clear, decline
refuses; cleanup retains its debt through completion. A declined receipt preserves
its causal cleanup error separately from the original first semantic result.
Supported scalar cleanup reaches physical DONE, clears actual scalar authority
and advances context RESET before marker/ref ACK. ACKED history uses local bytes.

Each real action has its own source ledger. Constructor204/256, header149/192,
segment81/128, selection94/128, scalar commit189/192, non-ledger disposal160/256,
ledger wrapper120/128, scalar clear chunk at most95/256, claim release188/256,
decline restoration70/128, work clear98/128 and existing ACK125/192 fit their
admissions. The scalar clear chunk keeps the former clear's87 fixed caller
units and replaces its123 eight-byte receipt units with the eight of one
64-byte chunk; `eval_stack.c` guards that sum at compile time. Clear and
decline clear each run one such action per chunk. Complete step scaffolding
is at most64, including fee selection, error/disposition handling and
busy/return tails. Payload body including its
actual caller tail is191/192, with no room for uncounted additions. Its unchanged
generic formula expands all three grids, timestamp products, scratch and checked
sums; the local zero backup fields justify the separately documented bound.

Initializer calls make genuine metadata192/128 plus BOOT128, ZERO256, BIND192
or RESET128 admissions. Payload makes metadata128 + entry1 + payload192.
Ledger makes metadata128 + prepare109 + future166 + one round28; the166 is
initial26 + apply117 + release23. Scalar debt/phase suffix belongs to wrapper
metadata, not that same ledger credit. These are bounded multiple-admission calls,
not a claim that each whole call costs at most256. Existing raw scalar and looping
ledger APIs retain their separate qualifications; they are not recertified here.

Numeric fixtures use actual preceding JOIN-owned inputs, CHILD and genuine
FINISH-producing PENDING, success/ABORT/RESUME, original finish/reset/successor,
and65-column owned retirement. Per-call fresh cleanup controls are destroyed on
return. Literal exact/one-short schedules cover initialization, preparation,
payload, ledger, managed credit, decline and ACK, with actual pending tuples
unchanged until consume-first. Timestamp storage for the bridge boundary fixture
is constructed by the checked timestamp API on a real owned intermediate before
the next unary claims it; this does not claim ordinary JOIN naturally emits
timestamped output. Separate scalar-leaf constructors cover mixed signed/unsigned,
float/bool, narrow/wide and governed/timestamp combinations with peer ledger debt.

Real pool construction tests unsupported segmented decline through genuine
writer refusal and legal generic remaining FINISH. Ordinary JOIN naturally has
segmentless heap output: the distinct ABORT arrays test is explicitly a manual
internal fixture using checked compound-schema construction and a hooks-only
ownership transfer before marker installation. It seeds no phase, native owner,
READY, relation ownership or pool flag. Copied observations verify snapshot lifetime;
foreign/copy/output geometry, reentry and actual outer/initializer/PRECAS/CREDIT
funding turnover tests verify authority and first-result preservation.

This is still manually selected primitive integration. Automatic receipt storage,
selection and funding through the actual session driver, cache/policy acceptance,
shared/cap rollback and the reachable containing-route audit remain required.
Unsupported decline's legal generic disposer is not a bounded fallback acceptance
claim, and no broader issue or coverage row closes from this lease alone.

### One lexical composed-step validation

The public composed step still performs its complete native/frame/private-binding
owner proof on every entry. It sets the existing busy guard and immediately calls
a sole static validated body without a callback or yield. That body no longer
repeats the same proof. No token, field, bypass API or cross-return authority is
introduced; route branches, funding order, pending results and busy clear remain
unchanged. The checked private JOIN shadow fixture now uses four real static
bindings, including permitted aliases, while retaining distinguishable output.
Existing dynamic observed-transaction, copy/native, stale-generation and reentry
fixtures exercise the same retained public boundary.

Removing the duplicate body proof saves 54 logical source operations for no
bindings, 89 for dynamic bindings and 338 for four static bindings. The local
wrapper-through-body-entry envelopes are 64, 99 and 348 respectively, excluding
unchanged route classification, child setup and later result tails. These local
deltas do not certify a complete host allowance of 384. Ordinary JOIN stack plus getter with four static bindings
still costs 466 before remaining setup; the probe counterpart is at least
494. Reachable unbound pipeline bootstrap/final setup still needs its own actual
payment boundaries. Those containing-route repairs, automatic prepared publication
and FINISH selection, cache/policy/shared-cap and general transaction acceptance
remain required before the grouped issues can close.


### Separate ordinary READY setup actions

The selected composed READY path now dispatches ordinary JOIN and nonstream
SEMIJOIN/ANTIJOIN directly after the retained full public proof. It bypasses
the unrelated early empty/LFTJ/pipeline classifiers. A refusal-only frame query
remains inside eval_stack.c; no opaque frame member or mutable loan crosses a
module boundary. The module-owned handoff checks the exact native owner and
operation tuple before original forward128 and actual PENDING.

The parent384, DISPATCH128, STACK192, HEADER128, each ENTRY64 and PAIR32 (or
DYNAMIC64), FINISH64 and PRECHILD128 are separate admissions with actual proof
work and saved-generation polls between them. The legacy full getter and old
child APIs retain their full checks. Only private post-proof initializers in
join.c share the existing first-child192 and subsequent body. No context store
or resource acquisition precedes that admission.

NONE binding consumes192 for HEADER/FINISH; dynamic or one static consumes256;
four static consumes640 across ten entry/pair actions and HEADER/FINISH.
Including parent/dispatch/stack/prechild gives1024,1088 or1472 respectively.
The ordinary READY maximum alone requires facade384 + root384 + largest1472
=2240. The pipeline bootstrap allowance below raises actual production ADVANCE
capacity to2496 normal; recursive/general remains3072.
A no-binding READY call actually consumes1792 through the full chain;704 capacity
remains unadmitted. A short grant consumes only its completed action prefix.
READY/context/stack/output and original positive work remain unchanged until
handoff; retry repeats real proof and pays it again.

Tests exercise each actual static-four and NONE refusal boundary and exact
success on constructor-created owners, original consumed-work preservation,
real stream nonselection at PENDING/JOIN_BATCH, protected pointer output and
actual no-override normal session progress with1792 consumed/2496 limit.
The complete emitted source bounds, including expanded helpers, refusal paths,
loop transitions and actual first-child admission prefix, are:

| Paid region | Source upper bound | Funding fee |
|---|---:|---:|
| Parent public proof and caller/result tails | 380 | 384 |
| DISPATCH | 98 | 128 |
| STACK (nonstream probe worst case) | 161 | 192 |
| Binding HEADER (static worst case; NONE116, dynamic123) | 128 | 128 |
| Each ENTRY | 58 | 64 |
| Each PAIR, including terminal outer-loop transition | 31 | 32 |
| DYNAMIC authorization | 53 | 64 |
| Binding FINISH and actual caller | 61 | 64 |
| PRECHILD and typed handoff | 125 | 128 |

The STACK body remains161/192. Dormant native output protection requires
re-expanding the following HEADER geometry: its read-only entry is at most56
between the existing zero-tail checkpoints; the complete HEADER region is
bounded by128/128. The earlier whole-positive STACK-to-HEADER189 certificate
is retired. Checkpoint bounds are not additional summable financing. The private
post-HEADER head omits only immutable funding pointer/nonzero comparisons;
every saved-generation charge and every real entry/pair check remains.
HEADER proves the actual module/native owner before any original-control
probe. Both full typed entries reject original-as-funding role confusion
before a debit. Handoff distinguishes invalid proof from an actual original
forward failure. The old complete getter and child APIs retain their checks.

Actual session tests additionally cover whole-chain NONE1791/1792 and genuinely
authorized observed-dynamic1855/1856, including unchanged original work on the
short grant and consuming its real pending root result before retry. A normal
noncapture facade deliberately refuses supplied private bindings; this refusal
is not a fabricated static-four capture capability. A separate genuine
seven-op recursive capture constructor uses four checked alias bindings and
proves2239/2240 through the real facade/root, including2112 short-prefix fees,
unchanged original work, consume-first and exact three-row captured output.
It leaves the public registry unmodified; the production recursive driver
continues to construct two bindings. No callback is inserted inside the
metadata loop: generation tests use real API-entry turnover and existing
post-child callbacks, separately from the source proof of each poll.

Nonselected special classifiers, direct numeric/compatibility callers,
initialized pipeline containing calls, automatic prepared publication/FINISH,
cache/policy/shared-cap and general transaction acceptance remain OPEN.

### Controlled batch bootstrap and final initialization

The actual composed JOIN_BATCH fallback constructor has no private bindings.
Its unready path now pays parent384 before PENDING, then separately admits
STACK192, optional NONE HEADER128/FINISH64, full and optional delta LOOKUP128
each, SELECT128, RESERVE256, ALLOC128 and COMMIT192. These are real actions
with work and exact original/funding-generation checks between them. The
maximum1728 sizes capacity; it is not a bulk debit. Actual normal ADVANCE
capacity is max(2240, facade384 + root384 +1728)=2496. The session-governor
bootstrap consumes2048 through that chain; the right-governor worst path fits
2496. Unexecuted optional actions remain uncharged.

Bootstrap lookup locals live only during one activation. A late refusal can
repeat the read-only lookup and its actual original128 per registry slot/name
byte; this work is honestly charged to the same cumulative original attempt.
The governor ref, admitted credit, allocated host and committed credit are
recorded before fallible outer checks, so retry acquires each owner once. Both
lookup returns reauthenticate native/module/frame lineage after the existing
phase5/6 callback seams, before SELECT retains or stores a governor. An earlier
lookup semantic error keeps precedence over a later lineage error.

Descriptor reserve/commit use the existing attempt-bound governor APIs, with
their actual original ENTRY/CLAIM/ROUND/publication regions. Outputs are
authoritative only with execution rc0. Failure restores canonical token state;
commit has no negative poll or callback after irreversible COMMITTED. The
new wrapper fees cover their caller work, not these already admitted interiors.

Each ZERO128 funds metadata and admits the actual original slice of at most256
bytes. Even the last slice returns before HEADER. HEADER192 pays the fixed
final original16 once and initializes the three private tokens. A small private
cursor then admits CLASSIFY192 and the same original1 per tail descriptor,
MAP column or bytecode instruction. It preserves the raw numeric whitelist,
empty/default MAP columns, longest prefix and MAP termination. Only immutable
plan progress persists; no relation pointer or reader proof is retained across
classification yields. Full funded NONE binding verification precedes a fresh
PUBLISH192 stack/input/header/token proof. Final exact control polls precede
the no-fail stores, and sizeof(host)+1 is the last ready-marker store.

On prepublication error, separate FREE128, finite CREDIT192 steps and REF128
drain actual owned resources in physical-free-before-credit order. They use
maintenance funding only, preserving the first semantic error even if the
original ended or changed generation. Done/ownership flags precede fallible
funding tails. The record busy flag protects reentry before host allocation or
full zeroing; it is not a destruction lease or transferable proof.

| Paid setup region | Complete source upper bound | Fee |
|---|---:|---:|
| Parent proof/dispatch/result | 213 | 384 |
| STACK own body | 161 | 192 |
| Optional NONE HEADER / FINISH core | 116 / 56 | 128 / 64 |
| Full or delta LOOKUP wrapper, including posthook lineage | 101 | 128 |
| SELECT | 71 | 128 |
| RESERVE wrapper / COMMIT wrapper | 104 / 82 | 256 / 192 |
| ALLOC | 92 | 128 |
| ZERO metadata and slice | 88 | 128 |
| HEADER, including three actual token initializers | 110 | 192 |
| One classifier primitive | 110 | 192 |
| PUBLISH with fresh stack and token checks | 162 | 192 |
| FREE / finite CREDIT / REF | 24 / 112 / 32 | 128 / 192 / 128 |

Compound-result conversions, caller transitions and refusal/tail branches are
expanded. The nine NONE getter conversion/caller slots belong to this paid
parent, separately from the getter FINISH core. The lookup original128 regions
and attempt-governor interiors keep their own admissions; allocator, control
and mandatory library cleanup retain the existing cooperative boundaries.
The following read-only HEADER entry is at most56 between existing zero-tail
checkpoints. The old composite189 window is not reused after the full dormant
output guard; the complete HEADER bound is recaptured above.

Actual native C11 layout is host5392 versus5376: the20-byte private cursor uses
four old padding bytes. Zeroing therefore adds16 original bytes and one final
slice. Record3048, framed4872, frame11440, prepared392 and scalar retirement984
are unchanged. Fees and allocation/zero/marker use actual sizeof, with portable
cursor/quantum guards; these measurements are not Windows size claims. Existing
STATUS384, metadata192, PREFIX249 and ordinary READY source bounds remain intact.

The funding family checks each bootstrap short/exact boundary, canonical partial
resource state, physical-pointer reuse, every zero/final phase refusal, one
HEADER16, and marker-last. A predicate extended before session construction by
2000 genuine numeric instructions preserves all28 literal rows and raw parity;
classification takes more than2000 turns and adds exactly2000 original units.
Legacy child383/384 remains independently exercised after actual metadata;
the complete facade boundary is updated by the initialized containing repair
below. Existing governor seams
finish/reset/begin either original or funding at reserve/commit: successor work
stays zero, canonical state is drained or resumed, and both module entries
reject actual reentry. A constructor-created local no-session/no-left-governor
fixture reaches full/delta right-governor lookup; genuine nested-frame API
pushes at phase5/6 prove no later retain/allocation, semantic cancellation
precedence and complete cleanup. Successful full/delta cases also match raw
and literal output.

This qualifies bootstrap/unready setup only. Ready consumer/forward/cleanup
containing proofs, direct compatibility paths, nonselected special dispatch,
automatic prepared publication/FINISH, cache/policy/shared-cap and general
transaction acceptance remain required for the grouped issues.

### Initialized pipeline entry metadata

Every actual JOIN_BATCH call now pays parent384 after the retained full public
proof and exact funding-role/generation guard, before the readiness split.
This is the existing unready charge hoisted once, not a second charge. The
public composed wrapper and its selected ordinary READY path are unchanged.
The existing RELEASE-with-retained-resources reroute still records its first
semantic result and enters JOIN_BATCH before this admission; it cannot lose
parent funding by missing a wrapper-only phase selector. A refusal preserves
that existing reroute ordering rather than pretending to restore RELEASE.

The initialized destination admits one module256 action, then proves its
actual native/module owner, active frame/session, constructor fallback/NONE
domain, ready-size marker, bounded current JOIN and private host identity.
Only then does a private pure predicate return the legacy child1/384 fee into
an automatic scalar. No proof token, host loan or state persists across return.
No callback/yield occurs before the exact child admission. The old standalone
quote keeps its complete checks/default output behavior; the old checked
step and body guards remain. There is no additional synthetic validation stage.

On child refusal, parent/metadata fees remain paid, but record, stack/context,
host bytes, pending tuple and original consumed work are unchanged. Once the
child fee succeeds, the saved-ID conditional cancellation and actual PENDING
stores precede the original checked step. Its consumer receipt reconciliation,
first-error disposition and busy claim/release retain their order. The adapter
does not read the host after that call can free it. Metadata proofs do not poll
the original early or turn a funding error into a semantic stop.

| Initialized entry boundary | Local total | Full facade/root total |
|---|---:|---:|
| Parent plus actual module metadata | 640 | 1408 |
| Nonconsumer legacy child1 | 641 | 1409 |
| Consumer legacy child384 | 1024 | 1792 |

These are entry thresholds before any additional nested funding. Consumer
383/384 is isolated by giving640 completed metadata plus383/384, through a real
parent call and receipt. Complete facade1791/1792 tests replace its old
1151/1152 entry oracle; a short call consumes1408 and performs no original work.
The actual normal capacity2496 and recursive/general3072 remain unchanged.

The independently expanded fixed module bound is231/256: preadmission
self/busy/role checks14, actual module owner27, complete tuple28, phase
predicate15, child-admission/cancel/PENDING12, old wrapper31/body guard27,
fixed routing20, pending reconciliation13, semantic latch9, dispatch/call
tails27 and return/busy-clear8. Adjacent prefunding windows are conservative
latency bounds, not double-spendable source credit. The parent envelope remains
380/384. Public wrapper and old checked step/body remain unchanged. The later
automatic adapter extends dormant output protection; its changed binding
HEADER and checkpoint bounds are recaptured in the setup tables above. This
initialized-entry bookkeeping introduces no field, reader or allowance change.

Constructor-driven tests apply383/639/1023 short funding before every actual
consumer START/STEP/ACK, followed by exact1024 and consume-first. Byte snapshots
are only compared, never operated as ownership tokens. A protected stream stack
remains inaccessible through the unowned stack getter on refusal. Nonconsumer
640/641 proves actual entry; source work starts only after successful admission.
Real callbacks exercise public/old/new checked reentry; copied owners, actual
original-as-funding, stale funding, a lawful nested frame and a foreign native
thread preserve original work and ownership. Cancellation, sticky exhaustion
and original finish/reset/new generation retain first errors, zero successor
work and complete independent cleanup. Probe full-chain witnesses retain their
literal/raw content. The funding family is also selected for TSan because it
now includes the real foreign-thread test.

This completes fixed containing entry bookkeeping only. The actual nested
forward/consumer/cleanup helpers, their callback/source/governor/retirement
interiors, direct compatibility and nonselected routes still need their own
complete source qualification. Automatic publication/FINISH, cache/strict/local
and shared-cap/general transaction acceptance remain OPEN. Neither256 nor a
passing entry threshold certifies the unchanged helper interiors.

### Cleanup construction during consumer dispatch

Plain, controlled and receipted cleanup constructors reject an active stream dispatch with `EBUSY` after their existing argument validation. The refusal precedes allocation, work debit and receipt output normalization, preserving the active frame and receipt counters. Between dispatches, a parked stream still permits nested cleanup; the caller must finish the nested frame before resuming its parent.

The additional entry predicate changes the controlled source count from 103 to 104 within the existing 112 envelope and 128 work fee; the read-only bootstrap bound is 29. Successful receipted delegation executes both the wrapper and delegated entry predicates. The receipt reservation generation CAS retry remains outside any claimed fixed whole-wrapper bound. Complete consumer/forward/cleanup containing qualification remains open.

### Stream START first-boundary qualification

The callback-free NONE probe proof now omits only a redundant private-binding
getter after the real stack/native/frame proof; explicit session/control/ID
checks and the full non-NULL getter remain. There is no new fee or grant.
See SEMANTICS, "Stream START first-admission and ownerless completion", for the
unique source/payment allocation: FILTER/MAP344, fixed activation64, mandatory
stopped suffix192; probe NONE358 and stopped suffix168; empty host259/384,
empty child80 within a separate prepaid128 if present, and separate ACK363/384.
The proposed empty-host256 ceiling was insufficient for ABORT/DONE branches;
259 fits the unchanged384 fee. No actual fee excess is waived.

Genuine host tests calibrate the first nonempty FILTER and MAP START, exercise
first224 one-short/exact and lifecycle k0..10 exact/next-one-short boundaries,
then verify initialized ownership flags, ten empty child steps and one ACK,
source snapshots, cancellation, saved-generation turnover with zero successor
work, and complete resource cleanup. Probe session tests exercise SEMI/ANTI
first192 one-short/exact and cancellation, followed by real reset/retry and
literal/raw parity; ownerless refusal legitimately restores with zero ACK.
A real bound READY compatibility call exercises the changed legacy wrapper's
non-NULL path (the normal funded adapter bypasses that wrapper), with private
RHS/public-shadow canaries, actual native/copy/session/ID refusals and stale
bindings rejected by a fresh constructor. No phase, ownership or generation is
seeded to reach these states.

This qualifies the first boundary and fixed ownerless completion only.
Successful nonempty START/STEP and owner retirement, forwarding/cleanup/direct
routes, automatic publication/FINISH, configured policy/caps and general
transaction intersections remain OPEN.

### Automatic ordinary JOIN publication and typed FINISH

The framed CHILD adapter selects actual nonstream ordinary JOIN contexts at
JOIN_DECIDE/REPLACE. It invokes the genuine prepared publication protocol;
SEMI/ANTI, LFTJ, active stream consumers and unsupported dispositions continue
their existing paths. The automatic receipt lives at its final address in a
private allocation tail, outside the logical frame and numeric child. Manual
external receipt APIs retain their own checked geometry and ownership rules.

Preparation charges the original cumulative allowance. The final saved-ID poll
immediately precedes nofail publication without a callback. Distinct maintenance
grants own native routing, cleanup and typed FINISH. The completed launch grant
remains held through marker ACK and the subsequent successful checked parent
consume. PREPARED_MORE is maintenance progress; it cannot replace the old MORE
tuple or authorize resetting its grant. Rejected short admissions and failed
consume retain that tuple. FINISH uses the same genuinely ACKED receipt after
the real CONTROL stage releases its context reference.

Actual support admissions are SELECT_ENTRY128, BIND192, SELECT128 and NATIVE128;
maintenance uses ENTRY128, BIND192, PREVIOUS192, ACTION128 and a RETURN128
admitted before the primitive. Consume and native close readiness each admit
128 separately. No installation payment or larger default grant is introduced.
Actual allocation bytes determine the existing original constructor ZERO tariff;
logical-frame size does not stand in for the larger allocation. These payment
values alone are not a complete emitted-source certificate.

`evaluation_join_prepared_auto_domains` exercises real generated two-JOIN plans
through STEP/SNAPSHOT, plain/observed, empty inputs and dirty deletion/repeat.
Literal and raw oracles accompany actual publication/FINISH/ACK witnesses. The
entry fixture exercises a three-slot grant pool across 24 refused maintenance
turns, retained old reports, ACK followed by consume895/896, and actual
FINISH1599/1600 refusal/retry. Live and dormant protected-output geometry is
checked before request-field reads or reply writes. First SEALED poll failures
survive a short cancel grant and original finish/reset/successor, without billing
the successor. A genuine original256 constructor refusal with255 remaining
also preserves its saved first error across finish/reset/successor without an
explicit ABORT or counterfeit ACKED receipt. Existing exact recursive tariffs include source-derived3328 per
selected prepared JOIN, preserving their exact/one-short/reset-retry oracles.

The entry fixture also creates a real nested cleanup frame while the outer
native owner is dormant. Plain and funded binding getters refuse before changing
the parked owner's output; HEADER127/128 retains its exact debit and refusal
classification. Native-started key queries exclude the complete known outer
allocation, while a safe external key copy still succeeds. Whole outer and inner
allocations, pending tuples, original consumption and held launch reports remain
unchanged, without restoring receipt bytes. Normal inner close then permits the
outer consume and typed FINISH. These checks include original-begin refusal,
publication ACK, WAIT_FINISH and refused FINISH launch. The existing physical
publication observer runs only after the callback-free nofail commit returns.

Expanded native bounds include geometry63/64, live/dormant facade entry215/248
and271/304, complete facade347/384 and consume128/128 including actual caller
and reference release. Manual JOIN constructor factoring is256/256; FINISH is
207/256. EXTERNAL registration is139/144 within its existing160 fee. Raw NONE
getter97 replaces the earlier79 bound. Session-only receipt reads exclude the
current active allocation; they do not authenticate a parked frame from a key.
Known-owner binding getter refusals preserve parked native storage, and native
key queries retain the pre-native embedded-key initialization path. Exact bounds require recapture
after any evaluated source change.

Dynamic ended-generation outer cleanup still needs qualification before complete integration. Consumer helper
and retained retry accounting, configured strict/cache/local/shared policies and
general transaction intersections remain separate required bundle work. This
section does not close #2297/#2298 or declare the PR Ready.

### Bound native JOIN error cleanup

The actual framed numeric child retains one private binding pointer/generation
snapshot across its JOINs. The first paid BIND validates either the complete
STATIC header and current original generation or the full actual dynamic
transaction registration. Later BIND calls compare the immutable pair without
polling a new original generation. Actual child ACK clears the snapshot before
the parent consumes its completed grant. The private allocation grows by the
two actual fields; constructor ZERO and governor accounting use its complete
`sizeof`, independently of logical-frame geometry.

The native cleanup entry authenticates the actual active frame and embedded
context once, admits the existing numeric HOST384, and checks current native
error history, numeric owner, immutable binding and cleanup phase. Each action
reauthenticates; no proof token or permission boolean survives a return. Generic
numeric/private-binding validation and normal observed authorization retain
their original generation checks. Cleanup cannot dispatch sources, READY work,
new evaluation or successor control operations.

Actual precommit error JOIN_DECIDE invokes the existing nonzero-error branch,
which skips publication and original polling, then advances to CONTROL. A genuine
current ACKED receipt retains typed FINISH. A consumed failed original begin
with SKIPPED history uses the remaining generic disposer, whether receipt storage
is initially INERT or still ACKED from the previous completed JOIN. Historical
`receipt.committed` is not the current JOIN's cutoff.

Real ACK validates work and reader ownership before clearing fields and assigning
ACKED. Fresh INERT storage and failed pre-activation constructors preserve that
terminal invariant; all legal activations install nonterminal phases without a
callback. The native entry checks current identity/history and excludes marker,
launch and busy states, instead of repeating the complete inert-field scan.
Manual constructor, query, ACK and final frame-close checks retain their existing
proofs. Geometry applies to the associated known allocation; arbitrary foreign
output storage is not a receipt ownership capability.

The shared normal ACK still clears the complete LFTJ record. Native ACK omits
that redundant clear only for a genuinely never-used framed LFTJ state, proven
by constructor/transition history plus absent identity and inert metadata. Both
destinations retain actual source-release proof, meaningful numeric field clears,
phase reset and the original owned-reference drop. A native preference excludes
live or completed LFTJ identity before dispatch; other cases retain the existing
fully validated generic composed path.

The emitted source ledger assigns the canonical admission's pre-debit55 to the
actual enclosing framed HOST384, which also owns pending tuples, snapshot clear
and host return. Numeric HOST384 owns post-debit proof and its action. Complete
admission205 includes post-proof150; these are overlapping envelopes, not two
payments or205+150 work. BIND172 fits its separate192 admission. Framed own work
is347/384, including the additional mixed-LFTJ eligibility predicates.

| Numeric cleanup action | Own source bound | Actual admission |
| --- | ---: | ---: |
| Error JOIN_DECIDE | 237 | 384 |
| CONTROL | 230 | 384 |
| FINISH | 354 | 384 |
| RESET | 303 | 384 |
| Child DONE status | 217 | 384 |
| Filter ACK | 242 | 384 |
| UNARY_ADVANCE | 161 | 384 |
| RELEASE | 141 | 384 |
| Pending result consumption | 186 | 384 |
| Numeric ACK | 283 | 384 |

A uniform conservative envelope is361/384. FINISH includes199 fixed source
outside the existing exact `col_rel_destroy_checked` cooperative terminal
boundary, including native/frame/current-unary proof, entry selection, refusal,
retained state and status. That named destructor interior remains synchronous
mandatory cleanup with its existing lifetime/gate qualifications; no finite CAS
or whole-destructor quantum is asserted. The fixed wrapper work is freshly
counted on every retry. No earlier one-time or unused grant credit pays retries.

`evaluation_serial` uses the actual compiler-generated supported eight-op STATIC
two-JOIN capture plan, retaining the separate exact seven-op fixture. Its literal
baseline has four tuples. Tests exercise initial-INERT constructor failure,
second-JOIN constructor failure with prior ACKED history, and genuine current
ACKED cancellation/work exhaustion. Each ends/resets the original, begins a live
successor, drains the retained old owner and proves successor consumption/result
zero. Actual typed FINISH counts distinguish current ACKED from SKIPPED cleanup.
Binding snapshots persist across the changed JOIN operation and clear at genuine
numeric ACK. Parent ACK consumption at383/767 refuses without replacing the
tuple;768 succeeds after the numeric record has become inert. Never-used LFTJ
bytes remain zero before/after native ACK; numeric-plan tests separately prove
that a genuinely completed LFTJ still receives the full generic ACK clear.

`evaluation_join_prepared_auto_domains` uses actual registered observed a/b/c
two-JOIN transactions for first/second constructor refusal and precommit
cancellation/work exhaustion while the original ID remains current. It proves
no public output/events, unchanged source images, actual error reports and full
normal cleanup followed by literal reset/retry. A compiler-generated LFTJ then
ordinary-JOIN plan exercises its genuine completed LFTJ identity, failed ordinary
constructor, generic cleanup and successful retry; no phase or generation is
seeded to manufacture that route.

`eval_cleanup` derives the physical ZERO extent and reserved bytes from the
allocation-size observation. Its independent literal tariff schedule, every
prefix's exact/one-short assertion and failure rollback checks remain intact.
Using logical-frame size for this physical allocation caused the reproducible
CI assertion failure; increasing the allowance or relaxing the assertion is not
the correction.

These tests do not establish ended dynamic outer transaction/admission cleanup.
The existing outer generation guard and public continuation rules require that
separate mandatory destination and genuine public leak-free tests before grouped
readiness. Consumer accounting, policy/cap/cache/shared and general transaction
acceptance remain open.

### Repeated native integer CRC source accounting (#2297, #2298)

The caller-attempt evaluator now uses two immutable 256-entry byte tables
(2048 bytes of static data) for Ethernet and Castagnoli CRC. It keeps native
int64 byte order, zero-extended uint32 results, the existing positive fees and
all saved-attempt-ID checkpoints. The raw CRC implementations are unchanged.

Each CRC instruction admits FETCH64, STEP224 and its own 16+8+8*17+8 lane,
for456 units. Complete expanded CRC success source is bounded by390, or411
including the next first-refused admission. A disjoint allocation uses
FETCH64, CRC168 and STEP158, with21 further STEP units reserved for that
refusal; STEP therefore needs at most179 of its224. No compiler, ENTRY,
FINAL, prior instruction or containing host credit finances this bound.
Each repeated instruction has fresh payments; unused source slack is not
accumulated. The maximum expanded forward interval is76, below224/256.
These are conservative source bounds under the existing logical metric,
including engine hook fronts, rather than measured CPU costs or new fees.

`test_evaluation_numeric_operators` compiles actual immutable programs under
separate setup attempts and evaluates1,2,17 and65 repeated unary CRCs, both
variants and alternating variants. Independent raw CRC calls on copied native
bytes supply the result oracle, including zero, all-one, signed extrema and
alternating-bit operands. Exact evaluation budgets are1056+456*N for the
three ordinary instructions plus CRC chain; one-short refusal leaves outputs
untouched. Every byte of first/interior/last CRC has genuine positive-budget
boundary, cancellation, sticky work-limit and finish/reset/successor tests.
A successor receives no old-attempt charge; real reset/rebegin can reuse the
same immutable program without leaking cancellation.

Containing FILTER and MAP fixtures witness CRC byte checkpoints during actual
START, before the host adapter returns. Three-row successes match raw values
and metadata. Every byte in the first/interior/last CRC also reaches genuine
cancellation/work exhaustion before publication, with the original stack entry
preserved. Full ACK/report/frame destruction drains source/program credit and
independent host funding; fresh source/frame/control retries then succeed.
This closes the CRC lane only; remaining consumer, automatic lifecycle and
policy/cap obligations retain their separate coverage requirements.

### Pipeline KEY scanner admissions (#2297, #2298)

The controlled pipeline key lookup retains name-first resolution, the first
matching column, NULL-name-table fallback, and the host's existing `strtol`
saturation/narrowing behavior. Five existing positive admission sites now own
the actual source/native validation, column and byte work under the same saved
original attempt. There is no width/name-length cap or budget restart on retry.

| Actual action | Expanded source upper bound | Work admission |
|---|---:|---:|
| Entry, full HELD/native/source validation and local call interface |80|96|
| Column slot, including NULL-name continuation |21|32|
| Name byte, including mismatch/NUL and next refusal |24|32|
| Prefix byte, including final parser initialization |24|32|
| Decimal byte, including overflow/termination and next refusal |42|64|

The complete scalar-source check and validation bounds are29 and39. Every
current/next refusal front and engine argument/address/return edge is included
in its owning region; a refused positive admission adds no credit. Before the
first entry admission, the read-only local refusal and selected call edge are
bounded by23 and do not traverse source metadata. The maximum expanded forward
window is80, below256. The unchanged owned-probe per-key front admits192,
with its own86-slot interface bound; the following type-cell admission is128.
These local interfaces do not certify the remaining containing coordinator,
consumer, type/metadata or forward source interiors.

Actual admitted work is96+32*C+32*B+32*P+64*D: C counts visited column slots,
B compared name bytes including mismatch/NUL, P the reached prefix bytes and
D decimal bytes including termination. Each arbitrary scan/retry pays its own
units cumulatively. Name priority, duplicate names, partial/absent name tables,
whitespace/sign/no-digit/trailing/non-ASCII suffixes and LONG_MAX/LP64 wrapping
retain raw signed-index/fallback parity. No new runtime callback or API is added.

`evaluation_join_probes` now tests a real HELD257-column source. Looking up
`col256` visits257 columns and1105 name bytes, so its exact scanner work is43680;
43679 refuses the last32-unit action after43648 admitted units. The independently
specified source construction adds9024. Tests cover first/interior/last column
and name-byte boundaries, every prefix and decimal boundary of `col+1`, entry95
and96, parser saturation/narrowing, sticky stops and original finish/reset/live
successor histories. A refused entry leaves its output sentinel untouched;
accepted entry normalizes output before later refusal. Source leases are ended
through their real cleanup protocol, including after original generation end.

A parsed public program declares257-column `a` and `p`, joins `a` with `b(x0,t)`
and applies a257-key ANTIJOIN. Its head retains all258 fields. The actual generated
ANTI key includes `col256`; existing PROBE_KEYS callbacks witness all257 keys and
the real terminal stage turn. Two input rows differ at column256, and `p` contains
only the first: controlled and raw results are exactly the second row plus t99.
Cancellation/work exhaustion at the129th stage turn publishes no head; real
reset/retry traverses the full stage and returns the same literal result. Batch
settings are configured before session creation and restored after teardown;
full governor ownership returns to zero.

This closes the KEY leaf and its stated local call interfaces. Remaining writer,
constructor, forward/cleanup, ordinary publication/FINISH, generic receipt and
strict/cache/local/shared/general policy source obligations remain required
before the grouped PR is ready.

### Constructor INIT failure completion

The selected operator constructor retains its INIT192 fee. Attempt-scoped
charge/poll primitives preserve the saved ID before and after the existing
checkpoint hook; fixed three-token initialization and retirement keep their
ascending order without a runtime index loop. The actual first-NAME-refusal
source is bounded by127 current slots,56 common fixed disposal slots and8
immediate caller slots:191 within the unique192 payment. No refused NAME debit,
object allocation, selected token or ancestor pays this interval. Generic
relation guard/tail and governor implementations remain unchanged.

`evaluation_relation_creation` covers actual typed widths0 and1 with NULL and
pinned governors, a live17-byte peer, hooks present/absent, INIT exact/one-short
and the following NAME96 boundary. Its source-derived INIT tail totals are576
and704. Cancellation, accounting overflow and real finish/reset/new-attempt
turnover at those tails preserve nonpublication, one physical retirement and
peer credit; the successor consumes zero. Real reset/retry constructs the same
schema as raw and accepts the same literal row. Existing allocation/commit
failure sweeps remain active. This qualifies INIT/common fixed completion only;
ALLOC112, RESERVE160, their item/token shares, installation, complete constructor
callers and the remaining consumer/policy paths still require their own audits.

### Constructor reservation completion

The shared reservation helper expands its two governed attempt tails locally,
preserving the same saved-ID checks, hook positions, work160/zero values and
error precedence. Its current source bound falls from94 to84. The same
successful160 admission owns76 additional slots for that token's later lexical
refund, including the supported memory/resize instrumentation:84+76=160.
No token credit transfers to the installed relation destructor.

The descriptor SMALL96 header owns31 current slots and one outgoing refused
admission: either initial RESERVE160 (24 slots), or, after its success, first
descriptor ALLOC112 (11 slots). Its correlated bound is31+max(24,11)=55;
the bridge expires on that allocation's successful admission or builder exit.
The later SMALL96 header owns53 current slots,6 fixed loop-control slots and
one outgoing refusal bounded by26:85 total. Neither bridge pays another
token's cleanup or arbitrary subsequent work. The unchanged ALLOC112 action
has76 current plus8 same-item retirement slots; INIT remains191/192.

Real constructor tests interrupt all three reservations immediately before
and after governor admission, using cancellation, accounting overflow and
finish/reset/new-attempt turnover. They verify the actual RESERVED token,
one context retirement, a live17-byte peer, zero successor work and successful
reset/retry. First RESERVE/descriptor allocation one-short boundaries preserve
the allocation-failure canary; exact allocation admission reaches its real
failure. Full nested governor windows, COMMIT/INSTALL, installed cleanup,
multi-token and outer caller windows remain separate required qualifications.

### Nonconsumer sink ACK source admissions

The materializing host retains its original1, phase1, module256 and containing
parent payments. Its nonconsumer ACK now admits three separate source actions:
proof242 before the existing BEFORE_ACK hook, precommit227 after full canonical
sink/native/source/extent/gate validation, and commit115 after the producer's
read-only precommit. The last admission precedes callback-free extent and ACK
publication. No persistent stage, permission, layout or new hook is introduced;
the generic sink ACK and producer primitives remain unchanged.

Actual local source bounds are229/242,221/227 and87/115. Complete changed
windows through the real containing grant finish are37 for initial refusal,
252 for second refusal,243 for third refusal and107 for success; the existing
original-error remap suffix is bounded by48. Module success/refusal/error bounds
are245/253/253 within its separate256. Refused admissions supply no credit;
their fronts belong once to the preceding admitted action, or to module256 for
the first action. The largest newly interruptible admission is242, within256.

The ordinary production grant remains2496. Facade384, root384, composed384,
module256 and phase1 total1409; the three ACK actions bring genuine successful
consumption to1993. The checked quote585 observes phase1 plus584 source work;
it is not another debit. The existing capture capacity3072 does not itself
authorize a previously unsupported capture route.

Public session tests reach the actual compiler-selected nonempty ACK and apply
a one-shot grant at1650/1651,1877/1878 and1992/1993. They check exact admitted
consumption, original1, precommit nonpublication, BEFORE/AFTER counts and genuine
outer/inner PENDING states. A further BEFORE_ACK case cancels the actual live
grant through the control API; only proof242 was admitted. Normal fresh grants
consume both real pending results, retry without duplicate ACK generations and
produce the same literal content as raw execution. The finished grant report
stays intact through actual outer consumption; that checked outer consume
authenticates its report and carries the protocol to the later inner consume.
The numeric protocol field is assigned by inner consume, not by the preceding
ACK return. No report reset, private phase or token state is fabricated.

This qualifies the changed ACK action and its stated containing windows only.
Unchanged ordinary STATUS/consume/factory/coordinator envelopes, constructor,
writer/compiler, generic receipt and strict/cache/local/shared/general policy
obligations remain required before the grouped PR is Ready.


### Framed abort-capability scan

The controlled classifier now charges the original saved attempt before each
operator read. Its complete source bounds are ENTRY33, OP64 and FINAL17;
OP64 includes all grammar branches, indexed materialized inspection and one
following refused OP/FINAL frontier. ENTRY owns only one refused first OP.
The existing raw classifier remains unchanged, and each genuine recapture
repeats the scan without carrying a previous result as permission.

The sole framed call follows the same existing funding384 and precedes the
bootstrap, retention and context activation. The exact incremental framing
seam is35/384: its own15 plus either the first ENTRY refusal/public return19
or post-scan bootstrap first-refusal/public return20. This does not certify
unused framing capacity for OPEN fixed preflight/native work. Existing
bootstrap actions retain their own current/future shares; the final context
activation remains separately charged256. No field, allocation or layout
changes are introduced.

Parsed unions with3,17 and65 unique inputs exercise growing preserved compiler
bodies at stack depth2, literal nonempty results against raw execution, and
two real captures on one original attempt. Exact begin budgets include the
independently derived scan plus392*192+256. Numeric tests cover each visited
OP one-short, FINAL16/17, repeated cumulative scans, all grammar results and
real finished/stale/cancelled generations with zero successor consumption.
Framed tests cover child383/384, initial and partial original refusal and the
explicit funding-before-variable-error order. Refusal checks identity, pin and
phase freshness rather than byte equality of a context whose receipt key may
already be written. Existing recursive exact-work formulas add the compiled
body's scan once per independently specified capture round.

Whole fixed constructor/public return, static recursive recognizer, O0/O2,
retirement-parent, owner predicate, cutoff and general policy source obligations
remain separate required work.

### Constructor installation completion

The selected operator constructor uses one private checked reservation move at
its three existing INSTALL sites. It retains the NULL/distinct/native identity
and EMPTY/RELEASED destination, RESERVED/COMMITTED source checks, every payload
and atomic transfer, and the original memory orders. Its actual constructor
history has EMPTY destinations and COMMITTED sources:41 body slots plus9 call
slots per selected token. The INSTALL tail expands locally with the same
saved-ID query, work220 hook and original-ID zero charge. No callback or poll
splits the moves and installed field/reference/output transfer. Shared governor
move and legacy constructor behavior remain unchanged.

Actual INSTALL source is198 current plus20 for its one outgoing first EXTERNAL
refusal:218/220. A successful EXTERNAL admission ends that bridge; installed
checked destruction uses its existing named terminal qualification and receives
no expired private-context token credit. The correlated post-INSTALL window
through the immediate MAP/JOIN saved-ID zero cut is229/256. Direct typed
MAP/JOIN caller source fits98/192. Full scalar-source native/HELD checks add37
explicit prefix slots, yielding the corrected135/192 bound against that same
already named parent payment; the original98 projection did not include that
prefix. Cache BUILD uses its actual VALIDATE192 payment. Schema's original1
semantic action does not establish a general fixed-source payment.

Constructor tests observe genuine reservation and commit events, all three
installed token self-identities/owners, canonical storage owner and governor
reference, typed schema and literal-row parity. NULL-governor and width0 cases
exercise skipped moves with a real17-byte peer on governed routes. INSTALL220
and first EXTERNAL128 exact/one-short boundaries are witnessed from the actual
operator construction schedule; these measured boundary positions are not an
independent fee or source oracle. Both existing hooks exercise cancellation,
accounting overflow and legal finish/reset/new-attempt turnover, with zero
successor work and real reset/retry. Private failure retires one context;
post-install failure uses checked installed disposal and never retires that
context again. Peer credit and sole-reference checks verify final refund.
Physical-free-before-credit ordering is established by the emitted source
proof; these tests introduce no release hook or between-move failure point.

These bounds qualify the selected INSTALL and immediate caller seams. Full
nested governor/source stages, first-COMMIT predecessor, failed-context outer
and multi-token windows, and remaining consumer/coordinator/compiler/receipt
and policy obligations remain separate required work. Integrated adoption
requires fresh source/header/native carry; this is no whole-constructor or
PR Ready qualification.

### Compiler-owned scalar branch view (MR1)

The view builder lives in `exec_plan_scalar_view.c`, with its declarations and
allocator/lifetime contract beside the representation in `exec_plan.h`.
Production, archive, direct backend and benchmark bundles each include that
leaf once; backend-only session users need no parser/IR generator linkage.
The original compiler generator retains its own IDB schema ownership unchanged.

A controlled session whose resolved worker count is one automatically prepares
an immutable scalar branch view for the qualified default-generated recursive,
nonaggregate K_FUSION group. One governed arena owns the maps, typed group and
branch spans, and copied operator descriptors. Strings, keys, projections and
expression buffers remain borrowed from the original immutable plan/program,
which must outlive the session. The original plan and its K_FUSION/EXCHANGE
operators stay unchanged. Each branch records its independent stack boundary;
the typed group records sorted union after all alternatives, without executing
that merge or granting scalar/native authority.

This is synchronous creation work, with checked counts, alignment and allocation
sizes, rather than a free STEP scan or an evaluation-control payment. The arena
is freed before its exact governor credit, after all session consumers are
quiescent and before the governor reference is released. Worker clones exclude
the view pointer and noncopyable reservation even transiently and initialize
an independent EMPTY token at the worker's final address.

`plan_gen` verifies the actual default parsed triple-selfJOIN, three branches
and24 ordered scalar descriptors, every descriptor field/borrowed payload,
original descriptor and payload-byte preservation, mixed untouched relations,
no-view selection, allocation refusal, misalignment cleanup and count overflow
before branch reads. `evaluation_join_prepared_auto_domains` verifies automatic
constructor selection, a raw literal result of {(1,2),(1,4),(2,3),(3,4)}, unchanged
controlled ENOTSUP, checked destruction/control detach and original-plan reuse.
It also exercises a real one-short arena governor admission with a live17-byte
peer, a later actual spill-open failure, selected-coordinator worker cloning,
TDD slot growth/reinitialization and raw parallel K_FUSION worker clones.
The existing `plan_gen_oom` linker wrapper refuses the actual arena malloc only
after its real RESERVED token exists; cleanup preserves peer credit and a real
retry creates and destroys a view. The focused worker/K_FUSION/TDD suites pass.

MR1 has no evaluator, cache, producer or support-predicate consumer. It does not
claim materialized controlled execution, a controlled cache hit, scalar group
execution equivalence, or strict/local/shared/general policy acceptance. P2/MR3
cache ownership and source qualification must precede MR2 runtime enablement;
MR4 and the remaining consumer, ordinary coordinator and receipt obligations
remain required before the grouped PR is ready.


### Generic receipt target cleanup

The standalone no-active generic receipt sibling owns its complete checked
entry. Actual emitted source is189 for the rejected/failed-funding window
within the accepted192 ceiling and383 for the successful terminal path against
its unchanged384 payment, including both supported release-hook configurations.
The former185/359 projections are not certificates. The seven-site private
checked terminal move retains all actual native/state/atomic checks and omits
only two proven redundant plain identity stores.

Genuine issued keys at slots0,15 and31 cover32 active frames before any transfer,
a held result plus maximal32 stack entries, lower-entry disposal past retained
readers, read-only pending STATUS, exact383/384 and mixed raw/funded target
unlinking. Additional raw/unreceipted middle removal and normal worker cloning
exercise owner-cell isolation. Actual producer publishing defers destruction
while finish consumes the frame; real continuation reader release then permits
normal retry. Cleanup after original finish/reset leaves successor consumption
zero, fully drains frame credit against a live17-byte peer and permits a fresh
ordinary execution with literal/raw parity. Error and stale-funding tests use
real control lifecycles and copied external request keys, never seeded engine
receipt, link, owner, native or phase state.

Physical frame ZERO work derives from
`ceil(wl_columnar_eval_stack_test_allocation_size()/16)` at224 per actual chunk,
not measured budget padding or a fixed POSIX size. The source gate's inspected
allocation11928/token88 layout implies746 chunks locally; other supported ABIs
and future integrated MR1 copy exclusions require fresh checks. The atomic
inventory in this isolated base is458; integration must reconcile the actual
current inventory, including separately committed sites, rather than overwrite
its count with this historical value.

This is the exact accepted cooperative target-owner boundary, not a finite
terminal-CAS/time guarantee or broad helper waiver. Complete ordinary/O0/O2,
retirement-parent, policy and whole Ready obligations remain separate.

### Raw cache pin native identity (P2-H)

An explicitly issued materialization-cache pin owns debt only at its final
address. Successful insert/lookup publishes `self = pin`; copying the structure
creates no release authority. Raw release rejects a copy before touching its
cache, and genuine release clears all four fields. Invalid lookup arguments
still precede output normalization; a valid miss and non-NULL insertion output
normalize the entire new pin layout before publication. The stale-pin test
helper is only a nonnative output sentinel and is never released as authority.
Cache storage must outlive genuine pins, with existing serialized,
non-reentrant raw access requirements.

`wl_columnar_cache_pin_move` checks NULL and full-range disjointness before
reading either object's fields, requires an initialized inert destination and a
native active source, then transfers authority to the destination address and
clears the source. Failures leave both objects unchanged. It performs no cache
lookup, callback, allocation, control admission or pin-count change. The
independent emitted G1/G2 core audit bounds its complete successful callee at31
source cells; the specifically modeled pointer/field/index callers yield37,
39 or41 including their caller fronts. These are finite source bounds for
those expressions, not a new fee or a qualification of arbitrary future
callers. Raw release may run existing destruction and is not newly bounded.

The lifetime regression uses the same existing insert/lookup/copy/clear/release
APIs on the old layout and this layout. The old layout fails the deferred-debt
assertion before any potentially freed result read; the new layout preserves
that debt until genuine release. Tests cover both real issuers, normalization,
NULL/same/partial-overlap rejection, exact adjacency, copied/inert sources,
live-destination EBUSY and unchanged failed bytes. Actual moved pins survive
clear before/after transfer and first/middle/last compaction. A real governed
result and attached ledger/reclaimer preserve unrelated governor and17-byte
ledger peers, then refund only their own result on last release. Existing
64-pin admission, generation, reclaimer and ordinary/differential JOIN tests
exercise the appended handle layout in current consumers.

This is the raw native-handle prerequisite only. Registered receiver/root
cleanup (P2-R), deferred last-pin retirement, bounded insertion (MR3-I), the
public controlled driver (MR2), actual containing payments/cutoffs, strict
warm-cache behavior and the policy/cap matrix remain mandatory separate work.
No controlled materialized route is enabled or qualified by these tests, and
integration requires a fresh source/layout/caller carry before adoption.

The recursive terminal metadata classifier now shares one pure predicate between
its raw plan observation and the real guarded composed path. The raw path no
longer constructs dummy attempt/binding objects. Parsed seven- and eight-op
fixtures check raw classification; real private bindings and bound execution
check literal rows and terminal EXCHANGE cursor/completion while preserving the
same stack relation and ownership. Backed metadata negatives retain native
preflight rejection, and existing capture, cancellation, successor and exact
original-budget oracles remain unchanged.

This factoring adds no tariff or authority. Its source delta is not a payment
certificate: real composed successful guards add three scalar source cells for
the forwarding edge. Full O2 fixed/scanner, ordinary owner/public32, all11,
cutoff, consumer and policy accounting remain open.

### Private batch writer and capture source profile (#2297, #2298)

Controlled batch BEGIN and renewal use a private original-single constructor
with15 actual metadata/native actions. The independent action prices are
`123,33,57,84,99,60,100,33,32,28,46,18,38,39,63`: one uncontended
constructor consumes853, BEGIN adds170 (1023 total), and renewal adds its
original128, authority128 and terminal65 (1174 total). Each real extra nonce
round consumes57. Legacy hook labels, including ENTRY94, remain labels; the
source ENTRY debit is123. Generic/manual single APIs retain their own prices.

The constructor forms one typed address of its actual embedded owner only
after paid FRAME and before every failure edge. It rereads the real native
fields after callbacks. Both remaining writers are validated before either
release; identity, gate, secondary owner, thread and state checks remain, and
the24 meaningful inert stores execute after actual releases. Actual fixed
cleanup for zero/descriptor/both-held prefixes is30/71/113 within separately
owned32/78/124. FRAME47+next-refusal5+prefix32=84; descriptor and owner each
need97 within99/100. The genuine owner-success then BORROW refusal needs
46+5+113=164 within its178 same-original source. No native/error permission,
copied writer, whole-cleanup exception or source from another object is used.

Governed wide capture uses a separate source reservation profile
`100,124,164,78` and commit profile `98,81,63`. One real reserve round consumes
466 and commit242; each additional real reserve round adds164. Preparation36
and scratch allocation37 precede their actual protected work. Old generic
reservation/growth/constructor prices remain independent. Each actual
governed wide capture adds351 to its former schedule; narrow/nullary and
ungoverned paths do not invent a reservation or saved-reference refund.
Physical scratch free precedes credit release and saved-reference release.

The writer source map includes fixed native/hook/helper/caller and first-refusal
work. Its historical capture255 contour used native refund bounds that require
fresh full first-iteration/ref-setup reconciliation. The selected private
scalar-copy correction above does not establish that shared capture contour.
Only the previously qualified repeated native weak-CAS and terminal credit/claim
iterations retain their exact boundaries; the first iteration counts. A
successful constructor handoff forfeits its failure share; it cannot finance
subsequent batch END or a different activation.

`evaluation_work` checks independent exact/minus-one stage schedules, real
zero/descriptor/both writer cleanup and owner-success/BORROW refusal with
physical peer credit and release-hook failures. `memory_governor` checks the
new source APIs' independent boundaries, genuine peer-induced CAS retries,
cumulative reserve/commit on the same original allowance, and original
cancellation/accounting-error/END-reset at every real seam. Existing generic
primitive oracles remain separate. FILTER/MAP host literals retain the
actual source-profile schedules across wide capture and renewal.
The legacy two-JOIN recursive fixture begins4/6/6 writers across its three
rounds; the single-JOIN fixture begins4/5/5/5 across four rounds. Their exact
independent formulas add16/19 times `(853-498)`, preserving the existing ABI
and cutoff terms. Width2 fits the original capacities, so neither case adds
wide-capture or renewal work.
Five-round successor recomputation similarly begins4/5/5/5/5 writers and adds
24 times the same source-derived difference.

The selected activation-local writer constructor is qualified. Shared capture
first-native/ref-setup accounting and returned native-error prefixes still need
their complete source and checked drain. Complete generic drain/ROW/growth/compiler,
ordinary coordinator/owner/public recovery,
materialized-cache driver, strict/local/shared/general cap intersections and
whole-bundle acceptance remain mandatory; no PR Ready claim follows here.


#### Private SOURCE financial lifetime prerequisite

The admission-owned sealed BANK now has genuine fixed pre-session birth,
partial-lane failure rollback, owning-slot destruction and private phase/report
lifetime. Destruction uses actual256/24/160 admissions, source intervals
235/20/20/141 and correlated slack<=251 with corrected processed lower189.
Generic original/BODY IDs remain monotone and no native controller/ID escapes.
The class alone supplies no engine permission or blanket callback qualification.
The focused test covers a real parsed public session, real second-lane identity
exhaustion, original attachment/report preservation, live successor0, noncopy
and thread/reentry/owning-slot guards. Synthetic kernel policies test financial
mechanics and are not production source tariffs.

Complete public query/HOST/return/Snapshot/ordinary owning recovery, all native
consumer source contours, compiler materialized execution and strict/local/shared
cap intersections remain open. This prerequisite does not close2297/2298 or
establish their complete acceptance scope.

#### Generation-bound financial completion prerequisite

Internal atomic BEGIN now returns its actual new ID under the same mutex.
Expected-ID FINISH distinguishes own completion, matching already-ended report
and different generation without touching or exposing the latter. Genuine
three-outcome thread histories, live-successor consumed/report preservation,
late cancellation, complete seven-field generic parity, execution/cleanup/stop
precedence and actual full-width exhaustion have a separate regression target.
The two added release exchanges extend the strict inventory to522.

The new bodies are fully ordinary source (local ceilings65/114), not new
exact-nine interiors or production caller tariffs. They do not migrate public
STEP/Snapshot or consumers. Together with the private BANK lifetime, these are
prerequisites for the still-open ownership/source/materialized/policy/cap
integration;2297/2298 acceptance remains incomplete.

#### JOIN host local cap boundary

The non-strict owning scalar batch host now admits the configured local output
cap. A successful sink commit/producer ACK advances the existing host phase,
updates the local peak and tests committed extent against the local limit
before the existing AFTER_ACK hook. That synchronous phase advance is the
once-only journal; no additional poll, fee, persistent state or shared counter
claim is introduced. A consumed pipeline counts post-consumer rows; a direct
sink counts JOIN rows even when a later separate FILTER rejects them all.

The exact inline policy adds eight source slots on successful commit115 only:
one local session store, comparison/dispatch/peak store3, and two cap predicates,
dispatch/error store4. The compatible commit bound becomes95/115; unchanged
initial proof and precommit refusals never execute these slots. Whole success
and cap-error windows through actual grant finish are115 and123, within256.
The old quote585, admitted total1993 and independent ACK one-short oracles stay
unchanged. This is scoped to the existing ACK convention and owning-local path.

`evaluation_join_host_policies` uses parser-generated session routes and
creation-time environment configuration. It compares raw status/peak, literal
64/28/zero-row content, real producer/ACK generations, streaming exchanges and
private nonpublication. It covers disabled/below/exact/above caps, consumed
reject-all versus separately materialized reject-all, reset/raised-limit retry,
and cancellation on either side of ACK. Existing host funding exact boundaries
remain independent regression oracles. Strict, shared-worker, general
transaction/source and remaining whole-bundle acceptance are still required.

#### JOIN transaction-owned source adapter

The dynamic bound-batch constructor authenticates the real ordinary
nonrecursive transaction child, rather than inventing default-preflight READY
state. The request mode, framed child constructor and composed JOIN dispatch
agree from birth. The funded binding getter supplies the canonical native
binding to the host; FULL JOIN/probe lookups retain it through terminal child
receipt ACK. Private head rebinding still follows that ACK. Original-ended
cleanup keeps its existing registered tuple authority.

The existing dynamic getter uses HEADER123/128, DYNAMIC53/64 and FINISH core56/64.
BIND's additional canonical-pointer store belongs to its actual parent action;
PUBLISH separately removes its old NULL store (161/192). The complete dynamic
parent local envelope is258/384, not a claim that a whole public source interval
fits256. Complete public HOST/source/return ownership remains a separate U1
obligation. Owning session construction always retains or creates a nonNULL
governor, including off/zero policy; no supported operation clears it. Thus
this new dynamic route does not execute the optional no-governor bootstrap
lookup/SELECT contour. Future constructor changes must re-audit that premise.

Dynamic append source selection has a separate APPEND_SELECT action with
actual financial192 and saved-original192 admissions. It covers the complete
current binding, operation geometry, three-field snapshot/equality and hook
fronts: helper144, complete action185/192 and containing window209/256. A
successful action advances to the existing finite classification before any
producer or ordinary destination is selected. Two extra nonconsumer quote
slots make the existing ACK module error bound255/256; consumer384 selection
is unchanged. The corresponding parent observation is382/384. NONE still uses
its existing financial1 path and exact ACK585/1993 and setup1728/2496 oracles.
General3072 capacity accommodates the actual dynamic getter and selected action;
capacity is never a debit or native permission. The append CONCAT successor
uses the existing full numeric owner/thread/control proof in its already
admitted support action; its complete worst refusal/next-admission suffix is
146/192. Other representation and worker exclusions remain unchanged.

`evaluation_join_host_lifecycle_*` covers configured callback-free/observed
STEP, evaluating/completed SNAPSHOT, signed insert/remove successors, a private
intermediate and derived FULL anti-probe canary, callback uniqueness and literal
relation-qualified content. Stops target producer/consumer/ACK work in both
first and second JOIN heads, with cancellation/work exhaustion, private
nonpublication, retained-head input EBUSY and reset/retry. A genuine383 funding
refusal preserves the live transaction and attempt. Snapshot checks distinguish
precutoff refusal, full postcutoff delivery after callback cancellation and
sticky cancellation on the next call. Authentic right/left append histories
exercise the bounded ordinary and prepared destinations without disabling the
batch knob. These local predicates do not close the remaining strict, complete
SOURCE/owning caller and whole-bundle acceptance obligations.

#### JOIN strict producer and decline policy

The strict admission fences now yield to the real host classification. Eligible
keyed FULL producers and consumed relation-sink tails execute through the same
parent attempt and cleanup owner, including transaction-private right inputs.
The bounded successor cursor uses the final tail after runtime probe truncation;
static JOIN exclusions run their ordered successor decision before delegation.
Delta-right validates key/type compatibility before strict refusal. Ordinary
intrinsic strict classification follows actual right selection/filter/key/type
work and precedes output construction. Row-fit refusal follows availability.
Missing/forced-empty/bare and eligible-empty ordinary dispositions remain intact.
Initialized zero-row inputs with valid keys retain final successor qualification.
After that decision only the direct ordinary empty destination skips cache and
row-fit; a consumed tail retains producer/cache/row-fit policy even at zero rows.

A read-only primary-cache census preserves applicable protected errors while
using the private prepared index as the bounded algorithm alternative. It
compares actual selected source identity to a separately resolved public source;
name equality or nonNULL bindings alone never select cache policy. One action
examines one operator, cache entry, name byte or key. Cold/private routes do not
manufacture unavailable-cache or skipped-allocation errors. The genuine owning
controlled graph has no primary first producer; warm/pinned/error fixtures are
internal component evidence and hold registry/pin metadata quiescent until
terminal cleanup. Captured pointer/count/cap is not an in-place mutation detector.

The contiguous consumer predicate and APPEND_SELECT/strict action range retain
existing ACK module255/256 and parent382/384 source envelopes without changing
CLASSIFY financial1, consumer384, ACK585/1993 or default setup1728/2496 tariffs.
All new storage participates in actual sizeof(host) admission and incremental
zeroing. The new ordinary strict action uses saved-ID192 and zero-check calls,
retaining the phase50 hook and its prehook generation guard; old generic JOIN
helpers are unchanged. These local bounds do not close U1 public SOURCE/caller
and original-ended native-debt integration obligations.

`evaluation_join_host_strict` covers creation-time strict cold positives, exact
and sub-row budget, bare/missing sides, product/materializing refusal, selected
delta/type precedence, right-filter row rejection before intrinsic refusal,
cache match/pin/stale/growth/spare-capacity/pressure/tombstone component states,
initialized left/right/both-empty direct versus consumed/materializing tails,
a long-name scan interruption and reset/retry. `evaluation_join_host_policies`
runs its direct/consumed cap and pre/post-ACK cancellation matrix in both modes.
`evaluation_join_host_lifecycle_strict` uses a real compiler-generated private
right JOIN and derived probe, callback-free/observed STEP, evaluating/completed
SNAPSHOT, funding refusal, producer/consumer/ACK stops and literal/signed effects.
A stale pinned old public image does not reject the distinct private right
image; its pin is released only after terminal execution. Existing independent
primitive/funding tests remain regression oracles. Whole-bundle issue closure
still requires the remaining U1 and final acceptance record.

### Inline compound sources through VARIABLE and MAP (#2301)

An EDB declared with an inline compound column, such as `p:pair/2 inline`, and
no side compound column stores each compound as contiguous int64 lanes and has
compound_kind INLINE. The generated body `out(i,x,y) :- a(i,pair(x,y)).` is
VARIABLE, MAP, CONSOLIDATE, and MAP's `project_indices` address those physical
lanes. Before this bundle a controlled STEP or SNAPSHOT of that body returned
ENOTSUP from the shared scalar source reader, which refused every
compound_kind other than NONE; the uncontrolled session computed the rows.

`wl_columnar_relation_scalar_source_admit_attempt_controlled` takes an
opt-in `admit` mask. With `WL_COLUMNAR_RELATION_SOURCE_ADMIT_INLINE` it admits
an INLINE descriptor after checking its arity map in chunks of eight logical
entries, each charged 88 (65 counted slots), with the predicates of
`col_rel_compound_map_valid_for`; a malformed map is EINVAL. The map is read
while both reader gates are held, and `col_rel_apply_compound_schema` returns
EBUSY then. A mask of zero is the previous begin, with the same refusal and
charge schedule, and every other caller still passes zero. compound_kind SIDE
stays ENOTSUP. A layout that mixes INLINE and SIDE columns has compound_kind
INLINE and is admitted with its SIDE lanes read as int64 handles. Session
creation does not build such a layout: `wl_columnar_session_inline_schema`
returns before applying one when any declared column is SIDE.

VARIABLE's source hold and MAP's source begin pass the INLINE bit. VARIABLE
FULL/AUTO still borrows the original descriptor, so the source keeps its
layout. A forced-empty VARIABLE (FORCE_EMPTY, or a seeded FORCE_DELTA without a
delta; the controlled VARIABLE reads FORCE_EMPTY_AFTER_SEED, which the same
multiway rewrite sets, as AUTO) over an INLINE source builds its empty output
from the scalar recipe, which carries no compound layout, so that output has
compound_kind NONE where the uncontrolled `wl_columnar_ops_push_empty` copies
the INLINE layout. Both are empty. In the default build (`ENABLE_K_FUSION` 1),
with one worker and the current preflight, no route traced here reaches it:
FORCE_EMPTY is set only by the multiway rewrite of recursive strata in
`exec_plan_gen.c`, which that build emits inside K_FUSION ops, with an EXCHANGE
after a keyed join; `col_controlled_step_controlled_op` admits neither, the
observed transaction refuses a K_FUSION slot, and it runs the preserved bodies
with every op forced to FORCE_FULL. A seeded FORCE_DELTA needs `delta_seeded`,
which only a TDD worker subpass sets (`eval.c`), and the controlled preflight
refuses a TDD subpass and more than one worker. #2302 and the K-Fusion removal
need to revisit this when they admit those plans. MAP builds its output from
the projection, so `$map` and the published head have compound_kind NONE, as
the uncontrolled MAP's output does. In the generated bodies exercised here each
UNION branch ends in MAP, so CONCAT and CONSOLIDATE receive NONE inputs and are
unchanged. In the lowering read here a non-aggregate rule root is a PROJECT, or
the FLATMAP the fusion pass makes of one, and either lowers to a MAP, after a
FILTER for a FLATMAP; the only rewrite that drops that MAP folds it into a
JOIN; UNION emits CONCAT and CONSOLIDATE after its translated children; and the
multiway rewrite of a recursive stratum appends a CONSOLIDATE after each copy's
own CONSOLIDATE (`expand_multiway_k_fusion`) or, in a build without K-Fusion, a
CONCAT after each copy (`expand_multiway_delta`). CONCAT and CONSOLIDATE
therefore receive the outputs of MAP, of such a JOIN, of REDUCE, of CONCAT or
of CONSOLIDATE; no route giving them a direct compound input was found.

`evaluation_relation_creation` checks the admitted reader on real INLINE
layouts (pair, arity-1 box, a ten-entry wide layout, and mixed INLINE/SIDE)
with zero and two rows: the exact and one-short charge schedule at every
prefix, the unchanged refusal and charge without the bit, literal lane
values, EBUSY for a schema change while held, malformed maps, SIDE and an
unknown kind, and cancellation, work exhaustion and attempt restart inside
the map check followed by a clean retry.

`evaluation_compound_sources` runs generated single-rule, UNION and wide bodies
through controlled and uncontrolled sessions, for STEP and evaluating SNAPSHOT,
observed and unobserved, with an empty INLINE source and with cancellation and
work exhaustion at `$map` or `$concat`. It compares literal tuple sets and the
uncontrolled results, and checks that MAP read an INLINE input, that the source
keeps its layout and image, and that a stopped call publishes nothing and
retries. It also covers later inserts and a removal, 300 rows, stops at each
INLINE map-check charge of a real STEP (the same body over a scalar EDB records
none), a denied MAP scratch reservation pinned at that reservation on the STEP
and the evaluating SNAPSHOT, with `wl_session_budget_denied` reporting it and
the successful retry clearing it, and the ordinary direct INLINE JOIN success added by #2371 on observed STEP,
unobserved STEP and evaluating SNAPSHOT. The previous ENOTSUP for that exact
JOIN is replaced by the literal `(1,7)`/`(2,8)` oracle, actual physical keys and
fused projection, source publication/layout witnesses and zero final governed
reservation. `evaluation_map_recovery` continues to pin the general
`WL_CONTROLLED_STEP_SNAPSHOT_RETRYABLE` contract for genuine failed SNAPSHOTs;
ordinary direct INLINE JOIN no longer supplies a permanently refused example.

Inline slots with declared types, `pair(int64,float) inline` and
`pair(symbol,int64) inline`, give the source FLOAT or STRING lanes at session
creation. The same matrix runs over them with binary64 values, among them
-0.0, and with symbol ids from the program's intern table, and checks that
`$map` gives the typed slot its FLOAT or STRING lane and that the head has the
uncontrolled head's width and lane types. Both sessions consolidate a FLOAT
zero to +0.0.

FILTER's source begin passes the same bit. FILTER addresses physical lanes by
index and builds `$filter` from the scalar recipe, so `$filter` keeps the
source's physical width and lane types with compound_kind NONE, where the
uncontrolled `$filter` keeps the source's INLINE layout; the rows and lane
types are the same, and the MAP after it builds the head from its projection.
`evaluation_compound_sources` runs bodies with a FILTER between VARIABLE and
MAP through the same matrix, with the stops at `$filter`: on an int64 slot, on
a FLOAT slot, which drops -0.0, on a symbol slot, whose comparison lowers to
two FILTER ops here, and on a scalar column after the compound, whose logical
index 1 is physical lane 2. It checks that `$filter` read an INLINE input on
each route and built a relation with the source's width and lane types and no
compound layout, and it stops at each map-check charge, which VARIABLE and
FILTER each pay. A JOIN after such a FILTER, here from the constant comparison
`y = 20`, which lowers to a FILTER on the scan of `a`, also evaluates on each
route and matches the uncontrolled rows. A COUNT over such a FILTER (VARIABLE,
FILTER, REDUCE, CONSOLIDATE) now evaluates on each route, REDUCE reading
`$filter`, and matches the uncontrolled rows; both sessions count a repeated
inserted row twice. The JOIN body without a comparison, which joins `a` and `b`
on the slot `x`, has no FILTER: its ordinary JOIN now reads the validated
INLINE physical lanes directly through the opt-in reader (#2371).

`evaluation_join_inline_observed/plain/snapshot` adds36 generated ordinary JOIN
histories covering left/right/both INLINE, displaced key/flag columns, typed
STRING/FLOAT prefixes, keyed/product and real RHS/post-JOIN rejection. It
observes current HELD readers and INLINE descriptors at matching-row gather,
stops with CANCEL/WORK after prior publication, verifies retained input/maps and
old output, then resets/retries and checks later signed changes or Snapshot
images. Eight explicitly constructed `evaluation_join` cases preserve ordinary
admission, malformed-map EINVAL and probe ENOTSUP on each side. See the finite
inventory in [JOIN_DOMAIN_QUALIFICATION.md](../2300/JOIN_DOMAIN_QUALIFICATION.md).
These cases do not qualify all INLINE policy/selector/materialized/cache or
signed timestamp intersections.

Open after this increment: SEMIJOIN/ANTIJOIN, REDUCE and LFTJ reading an
INLINE input directly, and remaining ordinary JOIN intersections above; direct compound, segmented, timestamped/weighted and
spill inputs to CONCAT and CONSOLIDATE; cold sources in controlled sessions,
which `wl_columnar_session_cold_mode` then excluded when an evaluation control
was attached; and lazy-owner descriptors, which the reader refuses with ENOTSUP
and whose session reachability was not traced. #2301 is not closed by this
bundle. A later unit records the search for the segmented, timestamped/weighted
and lazy-owner items, and for the timestamps and owners also a test; see
"Source shapes in controlled single-worker sessions (#2301)". Another admits a
cold source on one route of a controlled STEP; see "Cold sources in controlled
single-worker sessions (#2301)".

### Never-inserted EDB sources through MAP, FILTER and REDUCE (#2301)

Session creation gives an EDB a schema when one of its columns is FLOAT or
STRING or it has an INLINE compound column and no SIDE column. Any other EDB
that never received a row has no physical schema: width 0, `schema_ok` false.
Controlled sessions reach such a source by three routes:

| Route | Taken by | First consumer sees |
|---|---|---|
| Unobserved STEP | a STEP without a delta callback, for which `wl_columnar_session_general_shape_read` records no general shape | VARIABLE's borrowed bare descriptor (#2297) |
| Observed specialized STEP | observed bodies that the specialized shape check admits (VARIABLE, MAP, CONSOLIDATE) | the public EDB after `col_rel_set_schema(source, 1, NULL)` |
| General observed transaction | other observed bodies, among them a single-rule body with a FILTER, every SNAPSHOT, and an unobserved STEP for which that read records a general shape, as for some recursive strata | a private empty relation, typed when session creation gave the EDB lane types (a FLOAT or STRING column, or an INLINE compound column and no SIDE column) and untyped otherwise |

Before this unit the unobserved STEP returned ENOTSUP for these bodies: the
first consumer's scalar reader refuses `!schema_ok`. MAP, FILTER and REDUCE
now recognise the borrowed bare descriptor (no schema, no columns, no rows,
owned entry; for MAP and FILTER also not a stream frame) and hold it with the
authentic empty-source reader, as ordinary JOIN already does; the
begin-and-step sequence is the shared
`wl_columnar_relation_empty_source_hold_attempt_controlled`, which JOIN now
also calls with the same charges. The consumer reads width 0 and no rows. MAP
output has `project_count` columns whose types come from the map expression
table with no source types, as in the uncontrolled MAP. FILTER builds
`$filter` with the empty-source operator new-like, so a graph declaration
keeps the uncontrolled EINVAL. REDUCE allows a group-by over the width-0
source, as the uncontrolled REDUCE does, and its group columns are INT64.

The empty-source END is authenticated for MAP and FILTER only at their SOURCE
stage with no join decision and no join operation; JOIN, SEMIJOIN, ANTIJOIN
and REDUCE keep the existing join-decision binding. A finished END moves MAP
and FILTER to DECIDE and the join family to JOIN_DECIDE. The unary
registered-cleanup latch still refuses a bare source. Unary cleanup is
registered only for the general observed transaction, which replaces a bare
EDB with a private empty relation before any consumer runs, and the test
checks that no observed or SNAPSHOT cell publishes a bare input. A native
join-class cleanup of a bare MAP, FILTER or REDUCE goes through the join-class
latch, which reports a bare END. Both registrations need private bindings with
dynamic entries, which only the general observed transaction sets, and that
transaction replaces a bare EDB before any consumer runs, so no route traced
here reaches this latch with a bare EDB; bare IDB heads bound on the append
path were not traced. END work is paid on the host's separate funding, as for
JOIN (#2297); the SOURCE lifecycle slot that MAP and FILTER pre-pay goes
unused on this path.

`evaluation_empty_edb_sources` runs single-rule, UNION (either or both
branches never inserted), FILTER, ungrouped and grouped COUNT, two-column,
integer MAP expression, INT32 and FLOAT bodies through controlled and
uncontrolled sessions for STEP and SNAPSHOT, observed and unobserved. On the
unobserved STEP it checks that two empty-source records held the source, that
the consumer published once per bare EDB with that EDB as input, and that the
EDB stays bare; it then repeats the STEP and inserts the first rows. It stops
at each empty-source step while VARIABLE and the consumer hold the EDB, and at
the MAP or FILTER output or the `$concat` publication, with cancellation and
with work exhaustion, and checks the unchanged head and EDB, the report, reset
and retry, and the first insert after the stop. The observed STEP of the
single-rule body is checked to give the EDB a schema, and that of the FILTER
body, which takes the general observed transaction, to leave it without one.

The int32-declared body is covered in all four columns, with no type
exception; see the next section. CONSOLIDATE, CONCAT and the framed
materialization keep their refusal of a bare input; in the generated bodies
exercised here each UNION branch ends in MAP.

### Int32-declared EDBs in the general observed transaction (#2301)

Session creation gives an EDB its declared lane types when one of its columns
is FLOAT or STRING, or it has an INLINE compound column and no SIDE column. An
EDB declared with int32 or int64 columns only, and no compound column, stays
untyped, and its inserted rows are read as int64 lanes; the uncontrolled
session reads it that way and its heads are INT64. The general observed
transaction, which also serves SNAPSHOT and the successor STEPs that the
successor selection sends to it (others take the legacy observed route),
compared the public EDB's lane types with the declared ones and treated an
untyped lane as INT64, so an int32-declared EDB with rows returned ENOTSUP.
For a never-inserted EDB it built the private empty input with the declared
types, so the head was INT32 where the uncontrolled head was INT64.

The schema phase now accepts an untyped lane for a declared INT32, INT64,
UINT32, UINT64 or BOOL column and keeps the exact comparison for a typed lane.
The private empty input of an untyped never-inserted EDB is built untyped,
with `wl_columnar_relation_new_auto_operator_attempt_controlled`; an EDB that
session creation typed keeps the typed constructor. The untyped constructor
skips the typed constructor's per-column type check and the PREPARE unit that
check charges for each column.

`evaluation_empty_edb_sources` runs the never-inserted int32 body in all four
columns with the head width and types compared with the uncontrolled session,
and `untyped_rows` inserts rows before the first STEP or SNAPSHOT, then a
further insert with a repeated row, then nothing new, in all four columns,
comparing head rows, width and type, the evaluating SNAPSHOT image and the
observed STEP events with the uncontrolled session. The parser takes no
uint32, uint64 or bool declaration, so the test also runs both checks with the
plan's int32 lane of the EDB rewritten to UINT32, UINT64 and BOOL.

A denied storage reservation of that private empty input returned ENOSPC while
`wl_session_budget_denied` reported no denial, where a denied MAP scratch
reservation reports one. The schema phase now records the denial.
`evaluation_empty_edb_sources` denies that reservation for each bare EDB on
every SNAPSHOT and on the observed STEPs that take the general observed
transaction, and checks ENOSPC, the reported denial, that nothing is published
and the EDB stays bare, and a retry and the first insert. It also stops that
input's constructor with cancellation and with work exhaustion at sampled work
tails: the first and last three and each quarter for the SNAPSHOT of the
single-rule body and for the second EDB of the observed UNION STEP with both
branches never inserted, which stops after the first private empty was built
and must dispose of it, and the first, middle and last tail for the other
cells.

### Integer MAP expressions in observed steps (#2301)

A single-rule body over one INT64 EDB, made of VARIABLE, a one-column MAP and
CONSOLIDATE, was classified for the legacy observed route whenever its MAP
projected column 0. That route reads a MAP with no expression or with the
single expression `col0` and refuses any other, so an observed STEP or
SNAPSHOT of `out(x + 1) :- a(x).` returned ENOTSUP, with rows and without,
while the uncontrolled session succeeded. A MAP over a single-column FLOAT
EDB, such as `out(x + 1.25) :- a(x).`, and a body with a FILTER already went
to the general observed transaction. The shape check now sends such a MAP to
the general observed transaction; the legacy route keeps the bodies it read
before.

`evaluation_empty_edb_sources` adds that body, never inserted, in all four
columns with the stops of the other bodies, and runs it through the
`untyped_rows` rounds, comparing head rows, width and type, the SNAPSHOT image
and the observed STEP events with the uncontrolled session.

A column-0 projection of a two-column EDB, such as `out(x) :- a(x,y).`, is
classified for the legacy observed route. Its preflight refuses a declared
width other than 1 before the step evaluates anything, and the observed STEP
then runs in the general observed transaction. `evaluation_empty_edb_sources`
runs that body, the same body beside a declared EDB it does not read, and
`out(x + 1)` over a two-column EDB and beside such an EDB, in all four columns
with the stops and the `untyped_rows` rounds. `evaluation_compound_sources`
runs a column-0 projection of an INLINE pair and a body over a one-lane INLINE
box through its matrix.

### EDBs without a declaration in the general observed transaction (#2301)

An EDB without a `.decl` takes its arity and column types from its inline
facts (#2231), and one named only by a directive such as `.input`, with
neither a declaration nor facts, takes the width of its first insert. The plan
gives either no declared width. Before f1f29724 the general observed
transaction compared the declared width with the lane-type count and refused
such an EDB, so an observed STEP or any SNAPSHOT of a body over it returned
ENOTSUP while the uncontrolled session computed the rows, and mutation
admission after a STEP refused an insert into it. Since f1f29724 the schema
phase skips the declaration lanes of an undeclared EDB and reads its source,
and both mutation admissions leave the width of an insert into it to the
uncontrolled session's validator.

The legacy observed preflight still refuses the undeclared width, which sends
an observed STEP to the general observed transaction. A relation named only in
a rule body, with neither a declaration nor facts, has no plan EDB. With the
facts loaded both sessions refuse an insert of another width; while the EDB is
never inserted both take the width of its first insert. The parser refuses a
compound term as a fact argument ("fact arguments must be constants"), so facts
reach a compound column only as flat lanes. A rule head that also has inline
facts, declared or not, is also a plan EDB; see the end of this section.

`evaluation_empty_edb_sources` runs single-rule, two-column, integer
expression and FILTER bodies over a facts EDB, never inserted, in all four
STEP and SNAPSHOT, observed and unobserved columns with the stops of the other
bodies, inserts the first rows after an unobserved STEP, and runs the
`untyped_rows` rounds for all but the FILTER body, whose filter drops every
row those rounds insert. With the facts loaded it runs those bodies and a
symbol-facts control through a further insert with a repeated row, a new row
and nothing new, comparing head rows, width and type, the SNAPSHOT image and
the observed STEP events with the uncontrolled session. After a STEP it checks
that both sessions return the same code for an insert of another width, with
the facts loaded and without, and step to the same head.

It runs single-rule, two-column and integer expression bodies over an EDB
named only by `.input`, never inserted, in all four STEP and SNAPSHOT,
observed and unobserved columns with the stops and the budget denial, inserts
the first rows after an unobserved STEP, and runs the `untyped_rows` rounds.
Once that EDB has rows it checks that both sessions refuse an insert of
another width with EINVAL, on the observed and the unobserved STEP, and that a
first insert of zero columns after a STEP, and a later insert of one column,
get the same code from both sessions and leave the same head.

`evaluation_facts_sources` loads facts into a controlled and an uncontrolled
session, or into neither, and applies the same script of STEPs or evaluating
SNAPSHOTs, observed and unobserved, inserts and removals to both, checking that
each call returns the same code in both sessions, that the head images agree
after each evaluation and, with the facts loaded, match the expected rows after
the first, and that the events of the observed STEP agree. It runs flat facts
in an EDB declared with an inline compound column, which session creation gives
its INLINE layout before the facts load, so MAP reads an INLINE source, and a
nullary facts EDB `flag().` under a nullary head, declared and undeclared,
through a nullary insert, removal and reinsert.

A rule head that also has inline facts, such as the fact `out(7).` beside the
rule `out(x) :- a(x).`, holds them in its seed shadow, and the plan lists it as
an EDB too, whether `out` is declared or not. The uncontrolled session derives
the rule's rows beside the facts. With the facts not loaded, its first STEP or
SNAPSHOT returned EINVAL: the head was a bare EDB without a schema, and the
non-recursive append into it took the rule's width only for a recursive head.
The append now gives such a head the rule's width either way. The physical seed actor now defers construction for a genuinely empty bare
head until the actual rule result supplies the schema, using its existing
staged builder and preserving the public head until publication.

The canonical Session seed host admits the loaded ordinary STEP cases in
`evaluation_facts_sources`: all three declaration variants with or without an observer. The ordinary DIRECT
seed hint routes the fully declared identity MAP to the same existing host;
paid name matching still proves the canonical slot. Evaluating SNAPSHOT still returns EINVAL. Ordinary unloaded empty bare heads
now receive their actual rule schema and match the uncontrolled session.
Refused cases retain the old head and emit nothing. Successful cases require
literal rows `{1,2,7}`, then `{1,2,3,7}` after a body insert, raw schema/event
parity, and no events on an unchanged STEP. Head writes also check insertion,
removal and overlap with a rule-derived row. Precommit cancellation leaves the
seed shadow's pending boundary unchanged; successful publication commits that
boundary beside the head, so an old seed row is not reported again. Broader
heads-with-input and SNAPSHOT support stays open in #2301.


The declared observed canonical seed route additionally has its own32 dynamic
public-frontier shards and `declared-lifecycle` family. They use the actual
fully declared identity program for every census/replay and for memory denial,
financier overflow, constructor/terminal failure, committed END, reader closure,
failed arena return and MAIN moved-credit ENOMEM. The original numeric fixture
entries retain their programs and assertions. The new fixture does not grant
recursive, SOURCE/C1, batch or evaluating SNAPSHOT authority.

### Source shapes in controlled single-worker sessions (#2301)

The controlled scalar source reader
(`wl_columnar_relation_constructor_attempt_source_acquire`) refuses with
ENOTSUP a relation whose `storage_owner` is NULL, a lazy owner, and the
controlled admissions refuse an alias, a pool- or arena-owned relation and a
shared column, with ENOTSUP or, at the seed quiesce and retraction checks, with
EBUSY. Neither refuses a timestamped relation: the reader keeps or drops the
timestamps as its caller asks. A search at e93020a3 for the writers of
`storage_owner`, the callers of `col_rel_install_shared_view`, of
`wl_columnar_session_install_shared_view` and of the pool allocators
(`col_rel_pool_new_like`, `col_rel_pool_new_auto` and
`wl_columnar_relation_pool_new_like_governed_checked`), the writers of a
non-NULL `seg_boundaries` and the callers of `col_rel_enable_timestamps` found
none of these shapes on a path that a controlled single-worker session takes.

The relation constructors and commit paths found (`col_rel_alloc`,
`wl_columnar_relation_alloc_governed`, the pool allocators,
`col_rel_deep_copy`, the controlled constructors, the seed base step, the image
and replacement commits and `session_pool_rel_promote`) set the owner to the
relation itself; the one assignment of another relation found is the shared
view install, whose callers follow. The NULL assignments found are destruction
and retirement tombstones, rollbacks to a NULL that was already there, and the
reset of a recycled pool slot in `session_pool_rel_promote`. A second
lazy-owner refusal, J1, is in
`wl_columnar_relation_new_like_governed_checked_mode_controlled`, which is
reached directly and through
`wl_columnar_relation_new_like_governed_checked_controlled` only from
`evaluation_relation_creation`. The callers of `col_rel_install_shared_view`
found are TDD, worker and K-Fusion code, and those of
`wl_columnar_session_install_shared_view`, which installs a view with a lease,
are TDD code. The pool allocators set the pool and arena flags, and their
callers found are uncontrolled: the operator implementations (`col_op_*`,
`wl_columnar_join_op` and its spill, cold, diff, semijoin and antijoin
siblings, `wl_columnar_filter_op` and its right filters), the plan body and
empty-push helpers, the join pipeline setup, the framed and recursive serial
paths and K-Fusion; `session_add_rel` promotes a pool slot to the heap.

A segmented input is a stack entry with `seg_boundaries`, not a relation, and
the reader does not see it; the controlled stack paths check the boundaries
themselves. The search found a non-NULL value written by the uncontrolled
`col_op_concat` (`merge.c`) and by a `WL_SESSION_TEST_HOOKS` hook in
`eval_stack.c`, and copied from an input entry to an output entry. Timestamps,
which carry the row weights, are enabled by the uncontrolled serial recursion
(`eval_serial.c`), by TDD and worker code, by propagation from an input that
already has them, and by `col_session_remove_incremental` when the relation or
its previous delta already has them. The controlled recursive route and the
general observed transaction refuse a timestamped relation; no other refusal of
one on a controlled evaluation route was found, so the disposition for a
timestamped source on another controlled route is the absence the search and
the test below record, not a refusal.

`evaluation_source_shapes` runs a corpus of generated programs through a
controlled session and an uncontrolled one with the same scripted operations:
UNIONs of two and three EDBs, removals, observed and unobserved STEPs and
evaluating SNAPSHOTs, negation, COUNT and COUNT over a UNION, a JOIN with a
FILTER, a self-join UNION, FLOAT and expression UNIONs, two strata, loaded
facts, transitive closures (snapshot first, removals, a reversed body, a UNION
body, mutual recursion and downstream strata), an INLINE compound UNION, heads
declared with an inline compound column, among them one read back as a compound
by a later stratum, and facts loaded into a rule head. The controlled session
runs under the minimum memory budget and returns EAGAIN many times before an
evaluation completes; the calls of the two sessions are not compared one by
one. After each scripted operation, and after each EAGAIN return of a
controlled evaluation, the test checks that every relation registered in the
controlled session, seed shadows among them, owns its storage and has no
timestamps, no pool or arena ownership, no shared column and no alias borrow,
and it checks the same for the output of every publication that the
`WL_SESSION_TEST_HOOKS` physical-publication hook observes in the controlled
session and for its input, the left input of a binary operator. Both sessions
return 0 for each scripted insert, removal and fact load, complete each
evaluation with 0 and hold the same image of the head each case names after it,
and every relation registered in the controlled session after it, other than an
EDB and a `$` relation, intermediate heads among them, has an uncontrolled
counterpart and compound_kind NONE in both sessions. For five of the programs,
a cancellation and a work-limit stop at the first publication of each listed
operator (`$map`, `$join`, `$concat`, `$reduce`, `$consol`) in the first
evaluation are checked: the stop code and a clean walk after the stop, a clean
walk after the reset, and all of the above after the retry. Later publications
of the same operator are not stopped.

The checker is tested on synthetic descriptors, and the layout check on the
inline-declared EDB of one case, which carries compound_kind INLINE. At every
stamp of the uncontrolled serial recursion the checker sees the timestamps on
the stamped delta. That delta is not registered and its head gets timestamps
after the stamp hook, so the walk finds a registered timestamped relation only
where another head of the recursion already carries them: in the corpus, at
stamps of the mutual recursion, and the test requires such a find there. The
test requires that no controlled evaluation of the run, the stopped and retried
ones included, reaches that stamp. The parser refuses a rule that copies a
whole compound into a head, by a compound term in the head or by a variable
bound to a whole inline column, and the test checks both refusals; a head with
an inline compound column is written from its slots. In the corpus, the left
input of each CONCAT and CONSOLIDATE that the hook observes, and every output
it observes, has compound_kind NONE, so no observed CONCAT or CONSOLIDATE
received a direct compound input on its left; the limits below say how far that
covers a right input. No retired `$out$` relation appeared in the controlled
session at any of the walks above; `evaluation_facts_sources` checks the
controlled evaluation of heads with input, and its broader support stays open.

Limits: plans that the controlled preflight refuses (K_FUSION, EXCHANGE, worker
and TDD plans), SIDE compound EDBs (see "SIDE compound EDBs in controlled
single-worker sessions (#2301)"), more than one worker, cold and spill sources
and memory-budget denials were not run there; segments are covered by the
search only, since a test cannot see stack entries; the right input of a binary
operator is checked only through the codes it yields and, when it is the output
of a publication the hook observes, at that publication; relations that exist
only within a single call are checked only when the hook passes them;
publications at sites the hook does not observe are not checked.

The bare unloaded seed increment on main `d7950d60` retains declaration metadata
from the old head and width/names from the actual reader-owned rule result.
It preserves raw empty scratch/type/capacity geometry and takes types only when
actual rows append. Observer COPY records a real bare-empty, zero-history
baseline; prepare adopts its first width under the candidate reader before
staging allocation. Schemaful nullary and nonempty/pending/retired width
mismatches remain refused, and post-promotion allocation failure is retried.
The additional physical unloaded-component and Session unloaded-stop families
check cancellation, exhaustion, Original END/successor, constructor failures,
real budget denial/raised retry, untouched public snapshots and final resources.
Snapshot, C1/batch and recursive/K/pool/prepared-sort scope is unchanged.

The unloaded follow-on retains literal first row5, later facts rows1/5/7,
unchanged silence, signed head9 insertion/removal and rule/seed row5 overlap.
It runs the actual unloaded program through arena denial/raised retry,
committed delivery/END, constructor/FINISH failures, real financier overflow,
arena restoration, reader binding and MAIN moved-credit ENOMEM. Sixty-four
new public-frontier registrations cover both observer modes and both empty and
preinserted body input, preserving every discovered phase/witness and both
Original-END/successor histories. Existing loaded lifecycle and frontier
registrations remain separate. Local added-work source-front counts and their
ordinary/Source qualification limits are in the
[expression acceptance ledger](../2299/EXPRESSION_ACCEPTANCE.md); no whole
Source/carry certificate or whole-issue completion is claimed.

### SIDE compound EDBs in controlled single-worker sessions (#2301)

A column declared with a side compound type, such as `pair/2 side`, holds the
handle that `wl_session_make_compound` returns. The compound's arguments are a
row of the side relation `__compound_<f>_<n>`, which the first make_compound
for that functor and arity registers, and a body that destructures the column
is lowered by `build_side_compound_scan` to a JOIN with that relation.
`wl_columnar_session_inline_schema` returns before it applies a layout when a
declared column is SIDE, so such an EDB has compound_kind NONE, also beside an
inline column. A search at 6771da6e found `col_rel_apply_compound_schema_impl`
as the only layout-based assignment of compound_kind SIDE, reached from that
function and from the cold scan without MAP in `wl_columnar_ops_cold_scan`,
which `wl_columnar_session_cold_mode` excludes when an evaluation control is
attached; relation copies keep their source's kind. None of the relations the
test below checks has compound_kind SIDE, so the scalar source reader's ENOTSUP
for it was not met there.

Before this unit `wl_session_make_compound` took the plain operation gate,
which returns EBUSY once a controlled evaluation has completed: a controlled
session made no compound after its first STEP or SNAPSHOT, where the
uncontrolled session did. It now takes the mutation gate that an insert takes.
The columnar backend admits it with the busy checks of an EDB insert and
without the EDB name and width check, and records it as an insert of one row
into the side relation, which marks the successor evaluation as an insert does.
The recursive edge host, the observed single-rule host and failed-retry custody
still return EBUSY.

`evaluation_side_compounds` runs side compound programs through a controlled
session (an evaluation control, a minimum-budget enforcing governor, one
worker) and an uncontrolled one with the same operations. It checks that
make_compound returns 0 after a completed STEP, SNAPSHOT and observed STEP,
also before the side relation exists, that the next evaluation's image and
events include the new compound, both through a row inserted with it and
through a row inserted earlier with the handle it was then given, and that the
recursive edge host and the observed single-rule host return EBUSY beside an
insert they admit in the same state. Its corpus copies the handle column,
destructures it, filters on a field, matches a constant or a repeated field,
joins it after a flat atom, UNIONs it with a flat EDB, reads it beside an
inline column, COUNTs over it and closes it transitively, through STEPs,
SNAPSHOTs, an observed STEP, removals and a row whose handle no compound holds.
Both sessions return 0 and hold the image that a model of the rows and
compounds gives, and an observed STEP delivers the model's change. The test
walks the controlled session after each operation and after each EAGAIN return
outside the transitive closure, checks the input and output of each publication
that the physical publication hook observes, and checks that e, the copy head
and the side relation have no compound layout in both sessions, the side
relation with one row per compound made. At the first EAGAIN return of a marked
evaluation, make_compound and an insert return EBUSY. A cancellation and a
work-limit stop at the first publication of listed operators of a first or
second evaluation are followed by the same code for an insert and a
make_compound after the stop and after the reset: 0 after a cancellation of a
first evaluation and EBUSY in the other stopped and reset states of the run.
The retry is checked as above.

The checker is tested on synthetic descriptors, and an EDB with an inline
column and no side column carries compound_kind INLINE in both sessions. The
parser refuses a fact and a rule head that write a side compound term.

Limits: more than one worker, cold and spill sources, memory-budget denials,
plans that the controlled preflight refuses, make_compound inside a delta
callback, failed-retry custody, and side compounds of other functors and
arities were not run; the handle values of the two sessions are not compared.

### Cold sources in controlled single-worker sessions (#2301)

Before this unit a controlled session could not hold a cold (spill-backed)
input. Session creation returned EINVAL for an evaluation control with spill
JOIN caps, and `wl_columnar_session_cold_mode`, which seal and begin require,
excluded an evaluation control. The exclusion was a guard, not only a refusal:
a controlled STEP runs the composed numeric attempt, whose VARIABLE looks the
source up in the resident registry, and a seal clears that registry slot.

A controlled STEP now reads a cold input through a composed cold scan attempt
(`wl_columnar_cold_scan_attempt_t`), on one route: VARIABLE over the cold input,
a direct MAP/FILTER prefix with at least one MAP, then the rule's final
CONSOLIDATE. The attempt borrows the frame's result slot. It resolves the
binding one charged name byte at a time, sizes the prefix decode one operator
per action, prepays that cost in actions of at most one quantum and only then
decodes, so a wide input or a long prefix costs more actions, not a refusal. It
admits its scratch through the controlled source reservation, records each
prefix operator one per action and creates a typed private output with the
source's full row count as capacity, as the uncontrolled scan admits. It then
reads rows through the payload reader or the trace cursor and appends them
through the controlled batch writer. Each action evaluates at most 64 cells of
one row, its predicates and then its projected lanes, prepays them and polls
the control before each one. A spill read polls the control through the reader's
cancel callback; within the attempt, the segment load inside one read is not
metered in units, and its buffer is admitted by the reader's own governed path.
RELEASE drains the writer and releases the reader and the scratch under host
funding; the composed attempt then installs the output as an owned stack entry
or disposes it from the slot. A retry starts the scan again at the first row.
The attempt is embedded in the composed numeric attempt, as the LFTJ attempt
is, so every controlled frame, with or without a cold input, is larger and its
zeroing charges more work.

Seal and begin keep their uncontrolled eligibility and, under control, refuse
with `WL_COLUMNAR_SPILL_UNSUPPORTED` every other use of the input: a JOIN after
the prefix, which the attempt cannot serve because a FILTER-only prefix keeps
the source's column names and the JOIN resolves its keys against them; a JOIN
right input or a self-JOIN; a VARIABLE/JOIN pair; a COUNT or other aggregate.
They also refused the programs that a controlled STEP routes to the general
observed transaction, which then had no cold binding: a head that is also an
EDB, the two-EDB single-rule seed shape, which covers every such projection
whether or not the second EDB is read, and a registry that a successor STEP
would find larger than three relations, counted as the registry's slots, which
a seal does not free, plus the heads not yet registered; "A third input, a
larger registry and the seed shape under control (#2301)" admits all but the
first. The raw cold scan, aggregate and JOIN entry points and the raw
evaluator's cold branches return ENOTSUP under control, and the controlled JOIN
lookup returns ENOTSUP for a cold name. A controlled SNAPSHOT that would
evaluate over a cold input returned ENOTSUP, later sections admitting one after
a completed controlled STEP and an evaluating one when no JOIN reads a cold
input as its right input; a STEP with a delta callback set returns ENOTSUP,
which the uncontrolled session refuses too; the session ignores a callback set
while an attempt is parked, as it does in a resident controlled session. A STEP
that would begin an observed or general attempt over a cold input finishes with
ENOTSUP before any transaction exists; a SNAPSHOT's general attempt passes, as
a later section describes. The loading calls are neither metered nor cancelled
by the control, and the step-time eligibility check is not charged; its cost is
bounded by the plan and the number of cold bindings.

`evaluation_cold_sources` runs a controlled session and an uncontrolled one
with the same program, spill store and JOIN caps, the cold input sealed or
loaded in chunks of three rows. Each case asserts its rule's op order. The
planner puts every FILTER before the MAP, so the parsed corpus has one and two
FILTERs before the MAP, an empty input, an input that the FILTER removes
entirely, 70-column rows with one FILTER and with two, whose decode costs more
than one quantum, STRING lanes from program facts and a second stratum that
reads the head. A FILTER after a permuting MAP comes from a plan the test
edits, and its image is also compared with an uncontrolled session that keeps
the input resident. For each case the attempt's checkpoint fires, the raw cold
scan does not run, and both sessions hold the same head image after a first and
a second STEP. For each checkpoint of a calibrated run on the seal route, the
loading route and the 70-column case, a cancellation and a work-limit stop land
at that checkpoint, return the stop code and a report naming it, publish no
head, leave the governor at its value before the STEP and are followed after a
reset by the uncontrolled image; some of the cancelled sessions are destroyed
without a reset. The scan runs its rows within one public call, and parked at
its first EAGAIN return after the last row a session refuses
`wl_session_try_destroy`; after a cancellation its STEP ends and it is
destroyed with no reservation left. A cancellation that the control first sees
inside a spill read and an injected read fault (EIO) are checked as the stops
are. A blocker reservation that leaves more room each time denies the attempt's
scratch, its output, its reader and the drain of its writer, and on the loading
route also a row read that loads a segment, until the STEP succeeds; each
denial returns ENOSPC with `wl_session_budget_denied`, and the retry after the
blocker is released returns the image. A full STEP over one input consumes the
same work on both routes, and a limit one unit lower stops it; the total is not
pinned because it differs between toolchains. Within the rows no action
evaluates more than 64 cells, and no resolution action charges more than 257
units. Each refusal above returns `WL_COLUMNAR_SPILL_UNSUPPORTED` at seal and
at begin under control and `WL_COLUMNAR_SPILL_OK` uncontrolled, and the STEP
that follows returns what it returns in a session that never tried the seal.
The registry case is also run without the side compound that makes it exceed
three relations, and is then admitted. A callback set at an EAGAIN return of an
attempt is not installed, in the cold and in a resident controlled session, and
neither delivers an event; the attempt then stops at a later cancellation or
completes.

Session creation now accepts an evaluation control with spill JOIN caps; a
JOIN in such a session still never takes the spill route, whose selection
excludes an evaluation control. With the caps set, the general observed
transaction also keeps no persistent index image and uses its bounded local
index, now in controlled sessions too; no resident controlled program was run
with the caps. `session_options` checks the creation and a refusal of unpaired
caps beside a control.

Open after this unit, as refusals of routes the uncontrolled session supports:
a cold input read by a JOIN, by a JOIN after the prefix or by an aggregate; a
SNAPSHOT or an observed STEP over a cold input; and, under control, a head that
is also an EDB, every two-EDB single-rule projection and a registry larger than
three relations, the last two of which "A third input, a larger registry and
the seed shape under control (#2301)" admits. Limits: more than one worker, the
loading calls under the control and a successor STEP that evaluates, which a
frozen input does not start, were not run, and neither the drive-time refusal
nor the JOIN lookup refusal was reached. A stop after a work limit keeps
`wl_session_try_destroy` busy in this session as in a resident controlled one,
so only cancelled sessions are destroyed without a reset. A later unit admits
the aggregates that the uncontrolled cold aggregate admits; see "Cold
aggregates in controlled single-worker sessions (#2301)".

### Cold aggregates in controlled single-worker sessions (#2301)

A controlled STEP now also reads a cold input through an aggregate: VARIABLE
over the cold input, a direct MAP/FILTER prefix, which may be empty, then a
REDUCE that the uncontrolled cold aggregate admits, and the rule's final
CONSOLIDATE. The REDUCE is SUM, MIN or MAX over a direct INT64 column, or
COUNT, grouped by INT64 or STRING columns or by none, and each FILTER compares
an INT64 column with a literal, as
`wl_columnar_eval_plan_cold_aggregate_decode` checks. Seal and begin admit that
shape under control, subject to the program refusals of the previous unit; the
REDUCE need not follow a MAP.

No new operator runs the aggregate. The cold scan attempt of the previous unit
reads the input and leaves the prefix's rows in the frame's result slot;
without a MAP they have the source's columns, for the rows the FILTERs keep.
The composed numeric attempt installs them as an owned stack entry and
continues, as for a resident input, with the controlled REDUCE attempt and the
CONSOLIDATE child. Before a REDUCE the attempt's sizing pass also counts the
REDUCE's group keys and operand, each traced back through the prefix, and
counts the prefix twice, because the one decode checks it for the scan and
again for the aggregate. The raw cold aggregate still returns ENOTSUP under
control.

The route holds more memory than the uncontrolled one. The scan's output is
created with the source's row count as capacity and stays while the REDUCE
runs, beside the REDUCE's own reservations; the uncontrolled cold aggregate
streams the rows into its groups. A budget that admits the uncontrolled STEP
can therefore deny the controlled one with ENOSPC. The route also reads every
row before the REDUCE starts: a SUM that overflows returns ERANGE on both, but
a read fault after the overflowing row stops the controlled STEP with that
error, while the uncontrolled one, which stops at the overflowing row, returns
ERANGE.

`evaluation_cold_sources` adds these cases to the comparison with an
uncontrolled session: a grouped COUNT and MIN, a MAX in the head's first
column, a scalar COUNT over 6, 20 and 200 rows, a scalar SUM over an empty
input, a scalar COUNT over an input that the FILTER removes entirely, a FILTER
before a grouped SUM over 6 and 20 rows and before a grouped COUNT, and a
STRING group key from program facts. The planner emitted no MAP before a REDUCE
in this corpus, so a permuting MAP before a grouped SUM comes from a plan the
test edits, compared also with the resident input. For each case the cold scan
and the REDUCE checkpoints fire and neither raw cold entry point runs.
Cancellation and work-limit stops at every cold scan checkpoint, for the
filtered grouped SUM over 20 rows on the seal route, and at every checkpoint of
the REDUCE that follows, for that SUM over 6 rows on the seal route and the
scalar COUNT over 6 rows on the loading route, behave as the projection's stops
do. The parked destroy, the cancellation inside a spill read, the read fault,
the governor denials, some of them after the REDUCE started, and the equal work
of both routes with a limit one unit lower are checked for the SUM over 20
rows; there a denial after the scan's WRITER_END is not told apart from the
later ones. For every admitted case the first STEP prepays exactly the
resolution work that a closed form over the plan's prefix and REDUCE gives. A
SUM overflow returns ERANGE on both sessions and routes with the governor back
at its value before the STEP; a read fault injected after the uncontrolled
route's reads returns EIO controlled and ERANGE uncontrolled; and the least
free memory at which the 200-row COUNT succeeds is larger controlled than
uncontrolled. Under control, seal and begin refuse a COUNT into a head that is
also an EDB, and in this unit refused a COUNT over a JOIN, which "Cold JOIN
aggregates in controlled single-worker sessions (#2301)" admits.

Open after this unit: a cold input read by a JOIN, which the next section
covers in part; a SNAPSHOT or an observed STEP over a cold input; under
control, a head that is also an EDB, every two-EDB single-rule projection and a
registry larger than three relations, the last two of which "A third input, a
larger registry and the seed shape under control (#2301)" admits; and more than
one worker. Limits: a MAP whose lanes, or a REDUCE whose group keys and
operand, exceed one quantum of resolution lanes was not run, and neither was a
host ABORT of a parked aggregate attempt, which the composed attempt refuses
for every REDUCE as it does for a resident one; in a probe of the grouped COUNT
on the seal route, no EAGAIN return left a framed cleanup active, and that
refusal was not reached.

### Cold JOINs in controlled single-worker sessions (#2301)

A controlled STEP now also reads a cold input through a JOIN: VARIABLE over the
cold input, a direct MAP/FILTER prefix, which may be empty, then a JOIN with one
key whose right input is not a cold binding, the operators after it, and the
rule's final CONSOLIDATE. In this unit every JOIN of the rule has one key, which
the last section relaxes for the JOIN that reads the cold input, and no REDUCE
follows. The rule must pass the uncontrolled cold JOIN's own audit:
`wl_columnar_join_cold_scan_prefix` after a nonempty prefix and
`wl_columnar_join_cold_prefix` when the JOIN follows the VARIABLE.
`wl_columnar_session_cold_join_rule` checks this at seal and begin, subject to
the program refusals of the earlier units, and also refused a source with an
INLINE compound column, whose layout the scan's output does not carry, which "A
cold input with an INLINE compound column read by a JOIN in controlled
single-worker sessions (#2301)" admits, and refuses a source whose column names
are not the positional `col<N>` ones.

No new operator runs the JOIN. The cold scan attempt reads the input and leaves
the prefix's rows in the frame's result slot; without a MAP they keep the
source's columns under generated `col<N>` names. The composed numeric attempt
installs them as an owned stack entry and continues, as for a resident input,
with the controlled JOIN attempt, the operators after it and the CONSOLIDATE
child. The planner names JOIN keys `col<N>`, and the controlled JOIN resolves
such a key to the same column on the scan's output as the uncontrolled route
does on a source with positional names. The raw cold-left JOIN still returns
ENOTSUP under control. The scan's resolution prepays no work for a JOIN that
follows the VARIABLE.

The controlled JOIN may read a delta of its right input in place of the whole
input; the uncontrolled cold JOIN reads the whole input. The two agree on the
rows they join in the tested cases: right rows from program facts and from
inserts made before the seal or load are joined whole on both routes, a STEP
before the seal or load makes either one return `WL_COLUMNAR_SPILL_BUSY`, and
after it an insert into the right input returns ENOTSUP.

The route holds more memory than the uncontrolled one. The scan's output is
created with the source's row count as capacity and stays while the JOIN runs,
beside the JOIN's own reservations; the uncontrolled cold-left JOIN, which a
JOIN right after the VARIABLE uses, reads the cold rows through a payload JOIN
bounded by the session's spill JOIN batch and index caps. A budget that admits
the uncontrolled STEP can therefore deny the controlled one with ENOSPC.

`evaluation_cold_sources` adds these cases to the comparison with an
uncontrolled session, on the seal and the loading route unless the rows come
from program facts: a JOIN right after the VARIABLE over 6, 20 and 200 rows and
with an empty right input, an equality FILTER before the JOIN over 6 and 20
rows and with every row filtered out, and a STRING key from program facts. The
planner emitted no MAP before a JOIN in this corpus, so a permuting MAP before
the JOIN comes from a plan the test edits, compared also with the resident
input. Images now compare column types as well as rows, for every case of the
file. For each JOIN case the cold scan and the JOIN checkpoints fire, the raw
cold scan, aggregate and cold-left JOIN do not run under control, and the
uncontrolled session is shown to read the input through the raw cold-left JOIN
or the raw scan. Cancellation and work-limit stops at every cold scan
checkpoint of the filtered JOIN over 6 rows on the seal route, a work-limit
stop at every JOIN checkpoint of that JOIN, and a cancellation at every JOIN
checkpoint of the JOIN after the VARIABLE over 6 rows on the loading route
behave as the projection's stops do. The parked destroy, the cancellation
inside a spill read, the read fault and the equal work of both routes with a
limit one unit lower are checked for the filtered JOIN over 20 rows, and the
governor denials, some of them after the JOIN started, for the filtered JOIN
over 6 rows on the seal route; there a denial after the scan's WRITER_END is
not told apart from the later ones. The least free memory at which the 200-row
JOIN succeeds is larger controlled than uncontrolled. Under control, seal and
begin refuse a JOIN with two keys, which the last section admits, a JOIN over a
source with an INLINE compound column, and in this unit a COUNT over a JOIN,
which the next section admits.

A defect of the resident controlled STEP was fixed on the way. A JOIN and the
CONSOLIDATE after it run across many public calls, and a cancellation requested
between two of them reached the STEP's schedule before the relation in flight:
the STEP ended as cancelled with the relation's frame still active. In the
probes that found it, `wl_session_try_destroy` then returned EBUSY, and so did
a STEP after a reset. The STEP now resumes a relation in flight through its
host action, which polls the control and aborts its own frame.
`evaluation_cold_sources` requests a cancellation at every EAGAIN return of a
resident JOIN STEP over 20 rows: each STEP ends as cancelled with every
reservation returned, or, once the cancellation comes after its last poll,
completes, and every cancelled session is then destroyed or, after a reset,
STEPs to the uncontrolled image.

Open after this unit: a cold input read as a JOIN's right input, which a later
section covers in part, or by a self-JOIN, a JOIN with more than one key, which
the last section covers in part, an aggregate after a JOIN, which the next
section covers in part, and a source with an INLINE compound column before a
JOIN; a SNAPSHOT or an observed STEP over a cold input; under control, a head
that is also an EDB, every two-EDB single-rule projection and a registry larger
than three relations, which a JOIN rule with its own head already fills, the
last two of which "A third input, a larger registry and the seed shape under
control (#2301)" admits; and more than one worker. A work-limit stop between
public calls was not run: the control does not accept a new limit while an
attempt is active.

### Cold JOIN aggregates in controlled single-worker sessions (#2301)

A controlled STEP now also reads a cold input through a JOIN followed by an
aggregate: the JOIN shape of the previous section with a REDUCE as the rule's
next to last op, before its final CONSOLIDATE. The rule must pass
`wl_columnar_join_aggregate_decode`, the audit of the uncontrolled cold JOIN
aggregate, with its JOIN where the scan's prefix ends. That audit requires one
JOIN, only MAP and FILTER between the JOIN and the REDUCE, and a COUNT, MIN or
MAX, with INT64 or STRING group keys and, for MIN and MAX, an INT64 column as
operand. `wl_columnar_session_cold_join_rule` checks this at seal and begin,
keeps the previous section's refusals of a JOIN with more than one key, of a
source with an INLINE compound column and of a source whose column names are
not positional, and also requires an aggregate operand type that the controlled
REDUCE accepts. The uncontrolled route also admits a JOIN aggregate with two
keys, which this unit refused under control and the last section admits. A SUM
after a JOIN is refused on both routes.

No new operator runs the aggregate, and the composed attempt is unchanged. The
cold scan attempt reads the input, and the composed numeric attempt installs
its output and continues, as for a resident input, with the controlled JOIN
attempt, the MAP and FILTER children after it, the controlled REDUCE attempt
and the CONSOLIDATE child. Under control the raw cold JOIN aggregate is not
called. The uncontrolled route streams the JOIN's pairs into the aggregate's
groups; in the tested cases, which set no JOIN batch size, the controlled route
materializes the output of each child before the next one reads it, so the
REDUCE reads the output of the JOIN or of the last MAP or FILTER after it. In
the tested cases the COUNT counts every pair of the JOIN on both routes,
including the pairs of duplicate inserted rows. The peak memory of the
controlled route and the least free memory at which a STEP succeeds were not
measured for this shape.

`evaluation_cold_sources` adds these cases to the comparison with an
uncontrolled session, on the seal and the loading route unless the rows come
from program facts: a grouped COUNT after a JOIN right after the VARIABLE over
6 and 20 rows and over a four-column input of 10 rows, a grouped COUNT whose
right input holds three rows per key, checked to count every pair, a MIN after
an equality FILTER before the JOIN, a MAX after a FILTER that follows the JOIN,
a STRING JOIN key and group key from program facts, and, with a right input
declared but never inserted, a scalar COUNT, that MIN, that MAX and a COUNT
grouped by a STRING column of the right input, each of which publishes no row.
Each case is also compared with an uncontrolled and a controlled session that
keep the input resident. For each case the cold scan, JOIN and REDUCE
checkpoints fire, the uncontrolled session runs the raw cold JOIN aggregate,
and the controlled one runs none of the raw cold scan, the raw cold aggregate,
the raw cold-left JOIN and the raw cold JOIN aggregate. A cancellation at every
REDUCE checkpoint of the COUNT over 6 rows on the seal route behaves as the
earlier stops do. The parked destroy, the cancellation inside a spill read, the
read fault and the equal work of both routes with a limit one unit lower are
checked for the COUNT over 20 rows, and the governor denials, some of them
inside the REDUCE, for the COUNT over the four-column input on the seal route;
there a denial after the scan's WRITER_END is not told apart from the later
ones. Under control, seal and begin refuse a COUNT over a two-key JOIN, which
the last section admits, and a COUNT over a JOIN of a source with an INLINE
compound column, which the uncontrolled route admits, and both routes refuse a
SUM over a JOIN.

Open after this unit: a cold input read as a JOIN's right input, which the next
section covers in part, or by a self-JOIN, a JOIN with more than one key, alone
or before an aggregate, which the last section covers in part, and a source
with an INLINE compound column before a JOIN; a SNAPSHOT or an observed STEP
over a cold input; the program refusals of the earlier units; and more than one
worker. Limits: a work-limit stop at every REDUCE checkpoint after a JOIN and
stops at the scan and JOIN checkpoints before such a REDUCE were not run for
this shape; no case carries a FLOAT or unsigned column through the JOIN to the
aggregate, and none sets a JOIN batch size (`WIRELOG_JOIN_BATCH_BYTES`); a host
ABORT of a parked aggregate attempt stays refused for every REDUCE, as for a
resident one.

### Cold JOIN right inputs in controlled single-worker sessions (#2301)

A controlled STEP now also reads a cold input as the right input of a JOIN: a
VARIABLE over another input, resident or declared and not cold, then at the
rule's second op a JOIN whose right input is the cold one, the operators after
it, and the rule's final CONSOLIDATE, with every JOIN of the rule on one key,
which the last section relaxes for that JOIN, and, in this unit, no REDUCE in
the rule; the next section admits one. The rule must pass
`wl_columnar_join_cold_prefix`, the audit of the uncontrolled cold JOIN for this
shape, which admits only JOIN and MAP after the VARIABLE.
`wl_columnar_session_cold_right_rule` checks this at seal and begin, subject to
the program refusals of the earlier units, and refuses, as the cold JOIN rule
does, a source whose column names are not positional, and refused one with an
INLINE compound column, which "A cold input with an INLINE compound column read
by a JOIN in controlled single-worker sessions (#2301)" admits. A self-JOIN
stays refused, and so does a rule with two cold inputs: whichever is sealed or
loaded first is admitted, and the other is then refused under control.

No new operator runs the JOIN. When the composed numeric attempt reaches the
JOIN with its left input on the stack, it runs the cold scan attempt in a mode
that reads the right input whole, with no prefix, into a slot of the frame that
holds the copy. The controlled JOIN attempt then reads the copy in place of a
registry lookup, and reads no delta of it. The copy keeps the source's columns
under generated `col<N>` names, against which the JOIN resolves its key as the
uncontrolled route does on a source with positional names. The attempt drops
the copy at its RELEASE, under separate funding and only once no JOIN context
or unary output is live; the registered native cleanup drops it the same way,
but no tested case reaches that cleanup. The attempt is not acknowledged while
it holds the copy, and the frame's disposal also disposes it. The raw JOIN of a
cold right input still returns ENOTSUP under control.

The copy is created with the input's row count as capacity and is held until
that RELEASE, after the final CONSOLIDATE, beside the JOIN's own reservations.
The peak memory of the controlled route and the least free memory at which a
STEP succeeds were not measured for this shape. Every controlled frame gains
the slot, so its reservation and its charged zeroing are larger.

`evaluation_cold_right_sources`, the `evaluation_cold_sources` executable run
with the argument `right`, adds these cases to the comparison with an
uncontrolled session, on the seal and the loading route unless the rows come
from program facts: the JOIN over 6, 20 and 200 cold rows, with the head
keeping every column and with a projection, over a four-column cold input, with
a left input declared but never inserted, and with a STRING key from program
facts. Each case asserts that the planner put the cold input on the JOIN's
right. The cases other than the one from program facts are also compared with
an uncontrolled and a controlled session that keep both inputs resident. For
each case the scan's checkpoints, with its right-input flag, and the JOIN's
fire, the uncontrolled session runs the raw JOIN of a cold right input, and the
controlled one runs none of the raw cold scan, the raw cold aggregate, the raw
cold-left JOIN, the raw cold JOIN aggregate and the raw JOIN of a cold right
input. Cancellation and work-limit stops at every scan checkpoint of the JOIN
over 6 cold rows on both routes, a work-limit stop at every JOIN checkpoint of
that JOIN on the seal route and a cancellation at every JOIN checkpoint on the
loading route behave as the earlier stops do. The parked destroy after the
scan, a STEP parked inside the JOIN, which refuses checked destruction and
after a cancellation ends with every reservation returned, the cancellation
inside a spill read, the read fault, an allocation the JOIN cannot make, which
fails the STEP with ENOMEM and every reservation returned, and the equal work
of both routes with a limit one unit lower are checked for the JOIN over 20
cold rows, and the governor denials, some of them after the JOIN started, for
the four-column input on both routes. In `evaluation_cold_sources`, under
control, seal and begin refuse a two-key JOIN of a cold right input, which the
last section admits, and a cold input read by a second JOIN, which the
uncontrolled route admits; both routes refuse a cold right input after an
equality FILTER on its JOIN key. This unit also refused a COUNT over a JOIN of
a cold right input, which the next section admits.

Open after this unit: a cold right input after a FILTER or MAP prefix, read by
a later JOIN or before an aggregate, which the next section covers in part, a
self-JOIN and two cold inputs of one rule; a JOIN with more than one key, alone
or before an aggregate, which the last section covers in part, and a source
with an INLINE compound column before a JOIN; a SNAPSHOT or an observed STEP
over a cold input; the program refusals of the earlier units; and more than one
worker. Limits: no case sets a JOIN batch size (`WIRELOG_JOIN_BATCH_BYTES`),
and no case carries a FLOAT or unsigned column through the JOIN.

### Cold JOIN right aggregates in controlled single-worker sessions (#2301)

A controlled STEP now also reads a cold input as the right input of a JOIN
followed by an aggregate: the previous section's shape, a VARIABLE over another
input that is resident or declared and not cold and at the rule's second op a
one-key JOIN whose right input is the cold one, with a REDUCE as the rule's
next to last op, before its final CONSOLIDATE. The rule must pass
`wl_columnar_join_aggregate_decode`, the audit of the uncontrolled cold JOIN
aggregate, with its JOIN at the rule's second op. That audit requires one JOIN,
only MAP and FILTER between the JOIN and the REDUCE, and a COUNT, MIN or MAX,
with INT64 or STRING group keys and, for MIN and MAX, an INT64 column as
operand. `wl_columnar_session_cold_right_rule` checks this at seal and begin,
keeps the previous section's refusals, and also requires an aggregate operand
type that the controlled REDUCE accepts. The uncontrolled route also admits a
COUNT over a two-key JOIN of a cold right input, which this unit refused under
control and the next section admits. Both routes refuse a SUM over a JOIN of a
cold right input and a COUNT over such a JOIN that follows an equality FILTER.

No new operator runs the aggregate, and the composed attempt is unchanged. The
attempt copies the right input into the frame's slot when it reaches the JOIN,
as in the previous section, and continues with the controlled JOIN attempt, the
MAP and FILTER children after it, the controlled REDUCE attempt and the
CONSOLIDATE child. The copy stays held through all of them and is dropped at
the attempt's RELEASE. Under control the raw cold JOIN aggregate is not called;
the uncontrolled route calls it and not the raw JOIN of a cold right input. The
peak memory of the controlled route, which holds the copy beside the JOIN's
output and the REDUCE's groups, and the least free memory at which a STEP
succeeds were not measured for this shape.

`evaluation_cold_right_sources` adds these cases to the comparison with an
uncontrolled session, on the seal and the loading route unless the rows come
from program facts: a grouped COUNT over 20 and over 6 cold rows, a scalar
COUNT, a MIN, a MAX after a FILTER that follows the JOIN, a grouped COUNT over
39 cold rows that hold three rows per key, checked to count every pair, a COUNT
and a MAX with a left input declared but never inserted, each of which
publishes no row, and a COUNT grouped by a STRING column of the cold input from
program facts. Each case asserts that the planner put the cold input on the
JOIN's right and is also compared with an uncontrolled and a controlled session
that keep both inputs resident. For each case the scan's checkpoints, with its
right-input flag, and the JOIN's and the REDUCE's fire, the uncontrolled
session runs the raw cold JOIN aggregate, and the controlled one runs none of
the raw cold scan, the raw cold aggregate, the raw cold-left JOIN, the raw cold
JOIN aggregate and the raw JOIN of a cold right input. A cancellation at every
REDUCE checkpoint of the COUNT over 6 cold rows on the seal route and a
work-limit stop at every one on the loading route behave as the earlier stops
do. A STEP over 20 cold rows parked at its first return after the REDUCE
started refuses checked destruction; a cancellation requested there may not
stop the STEP, as after the scan's last row, and the case admits either
outcome, checking every reservation returned when it stops. In
`evaluation_cold_sources`, under control, seal and begin refuse the COUNT over
a two-key JOIN of a cold right input, which the next section admits, and a JOIN
of a cold right input with an INLINE compound column, alone and before a COUNT,
which the uncontrolled route admits, and both routes refuse the SUM and the
COUNT over the JOIN that follows an equality FILTER.

Open after this unit: a cold right input after a FILTER or MAP prefix or read
by a later JOIN, a self-JOIN and two cold inputs of one rule; a JOIN with more
than one key, alone or before an aggregate, which the next section covers in
part, and a source with an INLINE compound column before a JOIN; a SNAPSHOT or
an observed STEP over a cold input; the program refusals of the earlier units;
and more than one worker. Limits: no case stops or parks the STEP inside a
FILTER after the JOIN while the copy is held, stops at the scan and JOIN
checkpoints before such a REDUCE were not run for this shape, the registered
native cleanup that drops the copy is still reached by no tested case, no case
carries a FLOAT or unsigned column through the JOIN to the aggregate, and none
sets a JOIN batch size (`WIRELOG_JOIN_BATCH_BYTES`); a host ABORT of a parked
aggregate attempt stays refused for every REDUCE, as for a resident one.

### Cold multi-key JOINs in controlled single-worker sessions (#2301)

A controlled STEP now also reads a cold input through a JOIN with more than one
key: the JOIN that reads the cold input, as its left input after the cold scan
prefix or as its right input at the rule's second op, may have two keys or
more, of which the tests run two, in the shapes of the four previous sections,
alone or before the COUNT, MIN or MAX they admit. Every later JOIN of the rule
keeps one key, which the next section relaxes. The rule must still pass the
uncontrolled route's audit for its shape: `wl_columnar_join_cold_prefix`, which
for a rule with a JOIN of more than one key checks the ops after the VARIABLE
with `wl_columnar_join_cold_suffix`, `wl_columnar_join_cold_scan_prefix` after
a nonempty prefix, or `wl_columnar_join_aggregate_decode` before an aggregate.
`wl_columnar_session_cold_join_rule` and `wl_columnar_session_cold_right_rule`
check this at seal and begin and keep their other refusals. A JOIN with no key
stays refused; the uncontrolled audits refuse it as well, so the controlled
rules' own check of it is redundant. Through `wl_columnar_join_cold_suffix` a
rule with a JOIN of more than one key may also have a FILTER after a JOIN that
follows the VARIABLE, which these audits admit for a rule with one-key JOINs
only after a prefix or before a REDUCE; under control that shape is now
admitted with the cold input on either side.

No new operator runs the JOIN, and the composed attempt is unchanged. The
controlled JOIN attempt resolves, hashes and matches every key of the op, and
resolves each `col<N>` key against the scan's output or against the copy of a
cold right input as the uncontrolled route resolves it against the source,
whose names are positional. Of each key pair the controlled JOIN checks only
that both columns or neither are FLOAT; that the two have the same type is
checked by the uncontrolled audit at the seal or load and again at each
execution check of a STEP (`wl_columnar_session_cold_execution_check`), and an
insert into a resident input does not change its column types. The uncontrolled
cold JOIN runs a JOIN with more than one key through
`wl_columnar_payload_join_create_sources_keys_projected_bounded`, not through
its one-key payload JOIN. The controlled JOIN may read a delta of a resident
right input in place of the whole input, as with one key; no case here inserts
into the right input. The peak memory of the controlled route and the least
free memory at which a STEP succeeds were not measured for these shapes.

`evaluation_cold_sources` and `evaluation_cold_right_sources` add cases with a
JOIN of two keys to the comparison with an uncontrolled session, on the seal
and the loading route unless the rows come from program facts. In the generated
cases an even row of the resident input matches the cold rows that share its
first column on both keys and an odd row matches them on the first key only,
and the first column of every head row is checked to be that of an even row,
which a JOIN on the first key alone or on the second alone does not give in the
generated cases with rows in both inputs and without an equality FILTER. With
that FILTER every row that passes it has the first column of an even row, so
there only the comparisons tell a JOIN on one key apart. With the cold input on
the left the corpus has the JOIN right after the VARIABLE over 6 and 20 rows,
with an empty right input, followed by a FILTER and followed by a second,
one-key JOIN of the right input, the JOIN after an equality FILTER, a grouped
COUNT over 6 and 20 rows, a MAX after the equality FILTER and, from program
facts, a JOIN and a COUNT whose INT64 and STRING keys sit at other positions in
the two inputs. With the cold input on the right it has the JOIN over 6 and 20
cold rows, followed by a FILTER, with a left input declared but never inserted,
followed by a second, one-key JOIN of the left input, a grouped COUNT, a MAX
and, from program facts, a JOIN with keys at other positions. Each case asserts
its op order, the side of the cold input and the two keys of its JOIN, each
case from program facts that each left key is paired with a right column of
another position, and each case other than the two JOINs from program facts
without an aggregate is also compared with an uncontrolled and a controlled
session that keep the inputs resident. A work-limit stop at every JOIN
checkpoint over 6 cold rows on the left on the seal route, a cancellation at
every JOIN checkpoint over 6 cold rows on the right on the loading route and a
cancellation at every REDUCE checkpoint of the COUNT over 6 rows on the left on
the seal route behave as the earlier stops do. An allocation that the JOIN of a
cold right input cannot make fails the STEP with ENOMEM and every reservation
returned, and the JOINs over 20 rows with the cold input on either side consume
the same work on both routes, a limit one unit lower stopping the STEP. In
`evaluation_cold_sources`, under control, seal and begin refuse a second JOIN
with two keys after the one that reads the cold input, on either side, which
the uncontrolled route admits and the next section admits under control, each
refusal asserting its op order and the key count of that JOIN; both routes
refuse a JOIN with no key.

Open after this unit: a cold right input after a FILTER or MAP prefix or read
by a later JOIN, a self-JOIN and two cold inputs of one rule; a later JOIN with
more than one key, which the next section admits; a source with an INLINE
compound column before a JOIN; a SNAPSHOT or an observed STEP over a cold
input; the program refusals of the earlier units; and more than one worker.
Limits: no case puts a MAP before a JOIN with more than one key, carries a
FLOAT or unsigned key, or sets a JOIN batch size (`WIRELOG_JOIN_BATCH_BYTES`);
the read fault, the cancellation inside a spill read, the parked STEP, the
parked destroy, the governor denials and an insert into the right input were
run with one key only.

### Cold later multi-key JOINs in controlled single-worker sessions (#2301)

A controlled STEP now also reads a cold input through a rule whose JOIN after
the one that reads the cold input has more than one key: with the cold input on
the left, after the VARIABLE or after the cold scan prefix, or on the right at
the rule's second op, a later JOIN may have two keys or more, of which the
tests run two. Every JOIN of such a rule needs one key or more, and the rule
must still pass the uncontrolled route's audit for its shape, as in the
previous section: for a rule with a JOIN of more than one key
`wl_columnar_join_cold_prefix` checks the ops after the VARIABLE with
`wl_columnar_join_cold_suffix`, which takes a later JOIN of one key or more,
with named keys when it has more than one, left keys of INT64 or STRING type
and, when its right input is resident or cold, right keys of the same types,
and `wl_columnar_join_cold_scan_prefix` checks them after a nonempty prefix. A
REDUCE in a rule with a later JOIN stays refused on both routes, because
`wl_columnar_join_aggregate_decode`, the only one of these audits that admits a
REDUCE, admits no JOIN other than the first one after the cold scan prefix. A
later JOIN with no key stays refused on both routes as well; the controlled
rules' own check of it is redundant with the audits.
`wl_columnar_session_cold_join_rule` and `wl_columnar_session_cold_right_rule`
check this at seal and begin and keep their other refusals.

No new operator runs the later JOIN, and the composed attempt is unchanged. It
runs as the same controlled JOIN attempt as the JOIN before it, which resolves,
hashes and matches every key of its op. Its left input is the output of the op
before it, the earlier JOIN or a FILTER or MAP after it, whose columns carry
generated positional names; in every case here that op is the earlier JOIN, and
each `col<N>` key resolves against them as the uncontrolled audit resolves it
with `wl_columnar_join_auto_key`; its right input is resident or declared,
never cold. While a cold binding is held the later JOIN builds a local index
rather than read a persistent arrangement: the cold mode requires
`spill_join_batch_bytes`, and `wl_columnar_session_diff_index` returns without
an arrangement when that field is set. No case here inserts into a resident
input after the seal or load. The peak memory of the controlled route and the
least free memory at which a STEP succeeds were not measured for these shapes.

`evaluation_cold_sources` and `evaluation_cold_right_sources` add cases with a
later JOIN of two keys to the comparison with an uncontrolled session, on the
seal and the loading route unless the rows come from program facts. The
generated cases use the skewed resident rows of the previous section, and each
head row is checked to hold two equal values or, after a one-key JOIN of a cold
right input, an even row index of the resident input; in the generated cases
with 20 rows in both inputs a later JOIN on its first or its second key alone
gives a head row that fails that check. With the cold input on the left the
corpus has a one-key JOIN followed by a two-key JOIN of the right input over 6
and 20 cold rows, with an empty right input and after an equality FILTER, a
two-key JOIN followed by another and, from program facts, two two-key JOINs
whose INT64 and STRING keys sit at other positions in the two inputs. With the
cold input on the right it has a one-key JOIN followed by a two-key JOIN of the
left input over 6 and 20 cold rows and with a left input declared but never
inserted, and a two-key JOIN followed by another. Each of these rules reads the
same resident input in both JOINs, not the cold one. Each case asserts its op
order and that its last JOIN comes after the one that reads the cold input and
has two keys, and each case other than those from program facts is also
compared with an uncontrolled and a controlled session that keep the inputs
resident. A work-limit stop at every checkpoint of either JOIN over 6 cold rows
on the left on the seal route and a cancellation at every one over 6 cold rows
on the right on the loading route behave as the earlier stops do. An allocation
that the JOIN of a cold right input cannot make before a later JOIN with two
keys fails the STEP with ENOMEM and every reservation returned, and the rules
with a one-key JOIN followed by a two-key JOIN over 20 rows, with the cold
input on either side, consume the same work on the seal and the loading route,
a limit one unit lower stopping the STEP. The rules of the previous section's
two refusals of a second JOIN with two keys, one of whose later keys is a
column of the cold input, run now from program facts as admitted cases,
compared with an uncontrolled session. Both routes refuse a later JOIN with no
key, after a one-key JOIN with the cold input on the left and after a two-key
JOIN with it on the right, and a COUNT after a two-key JOIN that follows a
one-key JOIN, with the cold input on either side, each refusal asserting its op
order and the key count of its last JOIN.

Open after this unit: a cold right input after a FILTER or MAP prefix, which
the next section admits, or read by a later JOIN, a self-JOIN of the cold input
and two cold inputs of one rule; an aggregate after a later JOIN; a source with
an INLINE compound column before a JOIN; a SNAPSHOT or an observed STEP over a
cold input; the program refusals of the earlier units; and more than one
worker. Limits: no case puts a MAP before a JOIN with more than one key,
carries a FLOAT or unsigned key, or sets a JOIN batch size
(`WIRELOG_JOIN_BATCH_BYTES`); no case fails an allocation inside the later
JOIN; the read fault, the cancellation inside a spill read, the parked STEP,
the parked destroy, the governor denials and an insert into a resident input
were not run for a rule with a later JOIN of two keys.

### Cold JOIN right inputs after a prefix in controlled single-worker sessions (#2301)

A controlled STEP now also reads a cold input as the right input of the rule's
first JOIN when a MAP/FILTER prefix over the resident left input comes before
that JOIN: a VARIABLE over another input, resident or declared and not cold, its
prefix, the JOIN whose right input is the cold one, the operators after it and
the rule's final CONSOLIDATE, with every JOIN of the rule on one key or more.
Without a REDUCE the rule must pass `wl_columnar_join_cold_scan_prefix`, the
uncontrolled route's audit for a JOIN after a nonempty prefix, which through
`wl_columnar_join_cold_suffix` checks the prefix against the left input's schema
with `wl_columnar_eval_plan_cold_scan_decode` and the ops after it, including
the type of every key of a JOIN whose right input is resident or cold. A REDUCE
may follow only as the rule's next to last op, and the rule must then instead
pass `wl_columnar_join_aggregate_decode`, with this JOIN as the first JOIN after
the prefix and an operand type the controlled REDUCE accepts. The JOIN at the
rule's second op, with no prefix, keeps the rules of the earlier sections.
`wl_columnar_session_cold_right_rule` checks this at seal and begin and keeps
its other refusals: a self-JOIN, a cold left input, a source with an INLINE
compound column, which "A cold input with an INLINE compound column read by a
JOIN in controlled single-worker sessions (#2301)" admits, and a source whose
column names are not positional. The cold input may appear in no other op of the
rule, so a later JOIN that reads it again is refused under control, and so was a
cold right input of any JOIN other than the first one after the prefix, which
the next section admits with no REDUCE and within the registry bound.

No new operator runs the rule. The composed numeric attempt runs the prefix as
the controlled FILTER and MAP attempts over the resident input, as it does for
a resident rule. When it reaches the JOIN with the prefix's output on the
stack, it runs the cold scan attempt in the mode that reads the right input
whole into the frame's cold right slot, and the controlled JOIN reads that copy
as in the earlier sections. That mode used to start only at the rule's second
op. It now starts at the end of the left input's prefix, and the scan's own
prefix stays the VARIABLE alone (`wl_columnar_cold_scan_prefix_end`): its
sizing, its decode and its type lanes do not trace the left input's FILTER and
MAP ops, which a permuting MAP over the left input would otherwise apply to the
copy's columns. The JOIN then resolves its keys against the prefix's output and
against the copy's `col<N>` columns. The READY step of the attempt and both
slot accessors required the cursor to be the end of the left input's MAP/FILTER
prefix (`wl_columnar_ops_cold_scan_end`), so a cold right input of a later JOIN
would also have failed at the STEP, not only at seal and begin; the next
section binds the slot to the JOIN it was scanned for instead. The copy is held
from the scan to the attempt's RELEASE beside the prefix's output and the
JOIN's own reservations. The peak memory of the controlled route and the least
free memory at which a STEP succeeds were not measured for this shape.

`evaluation_cold_right_sources` adds cases with an equality FILTER over the
resident input before the JOIN to the comparison with an uncontrolled session,
on the seal and the loading route: over 6 and 20 cold rows and over 10 cold
rows of four columns, followed by a second, one-key JOIN of the resident input,
followed by a grouped COUNT and with two keys, the resident rows from program
facts. In the cases tried the planner keeps an equality FILTER on a column that
is not a JOIN key before the JOIN and emits no MAP there, so a case from an
edited plan puts a permuting MAP over the resident input before the JOIN and
checks that the copy keeps the cold input's columns in their order. Each case
asserts its op order and that the cold input is the right input of its first
JOIN, and is also compared with an uncontrolled and a controlled session that
keep both inputs resident. With the FILTER, both stops at every checkpoint of
the scan over 6 cold rows on both routes, a work-limit stop at every checkpoint
of the JOIN that reads the copy on the seal route and a cancellation at every
one on the loading route, and a cancellation at every checkpoint of the REDUCE
of the grouped COUNT on the seal route behave as the earlier stops do. A
session parked at its STEP's first return, before the scan began, refuses
`wl_session_try_destroy`, and its STEP either ends cancelled with every
reservation returned or resumes and completes; parked inside the JOIN or the
REDUCE it behaves as in the earlier sections. An allocation that the JOIN
cannot make, with one and with two keys, a cancellation from inside a spill
read and a read fault fail the STEP with every reservation returned. The
governor denials on the seal route return every reservation; some come before
the scan began, and in the case run none comes at the scan's scratch, whose
room the prefix also needs. The rule with the FILTER over 20 cold rows consumes
the same work on the seal and the loading route, a limit one unit lower
stopping the STEP. In `evaluation_cold_sources`, both routes still refuse a
rule with an equality FILTER on the JOIN key, alone and with a grouped COUNT,
as before, and seal and begin are refused under control, and admitted
uncontrolled, for a cold right input read again by a later JOIN after the
FILTER and for one read by the rule's second JOIN after a JOIN of the resident
input with itself; each refusal asserts its op order and the key count of its
last JOIN.

Open after this unit: a cold right input read by a later JOIN, whose one-key
form `wl_columnar_join_cold_prefix` admits without comparing the later JOIN's
key types, which the raw JOIN checks only at the STEP, and which the next
section admits; a self-JOIN of the cold input and two cold inputs of one rule;
an aggregate after a later JOIN; a source with an INLINE compound column before
a JOIN; a SNAPSHOT or an observed STEP over a cold input; the program refusals
of the earlier units; and more than one worker. Limits: after a prefix, no case
has a MAP that the planner emits, a REDUCE other than a grouped COUNT, a
STRING, FLOAT or unsigned key, a left input declared but never inserted, or a
JOIN batch size (`WIRELOG_JOIN_BATCH_BYTES`); the governor denials on the
loading route, the parked destroy after the scan's last row and an insert into
the resident input were not run for such a rule, and no test pins the amount of
work that the scan's type lanes charge after a prefix, which only the parity of
the two routes and a stop one unit lower check.

### Cold right inputs of a later JOIN in controlled single-worker sessions (#2301)

A controlled STEP now also reads a cold input as the right input of a JOIN of
the rule after its first: a VARIABLE over another input, resident or declared
and not cold, that input's MAP/FILTER prefix, if any, the operators up to the
JOIN whose right input is the cold one, the operators after it and the rule's
final CONSOLIDATE, with every JOIN of the rule on one key or more and no
REDUCE. `wl_columnar_session_cold_right_rule` checks this at seal and begin.
With a prefix the rule must pass `wl_columnar_join_cold_scan_prefix`, as in the
previous section, whose audit compares the key types of every JOIN whose right
input is resident or cold. With no prefix it must pass
`wl_columnar_join_cold_prefix` and, for a later JOIN, the new
`wl_columnar_join_cold_later_suffix`, which runs `wl_columnar_join_cold_suffix`
from the rule's second op, as the two-key branch of
`wl_columnar_join_cold_prefix` already did. The one-key branch compares no key
type of a later JOIN, and the uncontrolled route compares them only at its
STEP, where `wl_columnar_join_cold_run` refuses a left key whose type differs
from the cold key's with ENOTSUP. With the new audit removed in a sandbox copy,
the controlled STEP of the test's rule with a STRING left key against the cold
input's INT64 key completed and published rows where the uncontrolled one
returned ENOTSUP. Before this unit no such rule reached that JOIN: the cold
input could be the right input of the first JOIN only. A REDUCE after a later
JOIN stays refused, by `wl_columnar_join_aggregate_decode`, which admits only
the first JOIN after the prefix, and so does a cold input that two JOINs of the
rule read.

The registry bound of the earlier sections, the registry's size plus the heads
not yet registered at most three, counts every EDB that the session registered
at its creation, the cold one included. A rule with a third input before the
later JOIN was therefore refused under control (`right_second_join`), until "A
third input, a larger registry and the seed shape under control (#2301)", and
every admitted case has the resident input joined with itself before the JOIN
that reads the cold one. A second cold input of such a rule would be that
resident input, whose seal was refused under control as a self-JOIN of a cold
input, in either order; a later section admits that self-JOIN when its input is
sealed first, and then refuses the other input.

No new operator runs the rule. The composed numeric attempt runs the ops
before the JOIN that reads the cold input over the resident input, as it does
for a resident rule, and at that JOIN runs the cold scan attempt in the mode
that reads the right input whole into the frame's cold right slot, as in the
previous section; that mode reads the source and ignores the ops before the
JOIN. The READY step now scans the copy at any JOIN at or after the end of the
left input's MAP/FILTER prefix, and the slot records the cursor of the JOIN it
was scanned for (`cold_right_cursor`), which
`wl_columnar_eval_stack_composed_cold_right` requires the JOIN that reads the
copy to be, in place of the cursor test of the previous section. The copy is
held from the scan to the attempt's RELEASE beside the earlier JOIN's output
and the later JOIN's own reservations. Over a resident input declared but
never inserted the earlier JOIN's output has no column and no declared schema
to fall back on, which the uncontrolled JOIN of the cold input refuses at its
STEP with ENOTSUP; `wl_columnar_eval_stack_composed_cold_right_output` returns
ENOTSUP for such an output before the scan. The peak memory of the controlled
route and the least free memory at which a STEP succeeds were not measured for
this shape.

`evaluation_cold_right_sources` adds cases with one or more JOINs of the
resident input with itself before the JOIN that reads the cold input to the
comparison with an uncontrolled session, on the seal and the loading route:
over 6 and 20 cold rows, with the cold key from the earlier JOIN's left or
right input, after an equality FILTER before the earlier JOIN, after two such
JOINs, followed by a further JOIN of the resident input, with two keys over 6
and 20 cold rows, with two keys followed by a FILTER and with a STRING key from
program facts. Each case asserts its op order, that every JOIN before the one
that reads the cold input reads the resident input, that JOIN checkpoints come
before the scan's first and that the JOIN that reads the copy then runs; the
cases with generated rows are also compared with an uncontrolled and a
controlled session that keep both inputs resident. Over 6 cold rows, both stops
at every checkpoint of the scan on both routes, a work-limit stop at every
checkpoint of either JOIN on the seal route and a cancellation at every one on
the loading route, that one also with two keys at the later JOIN, behave as the
earlier stops do. A session parked at its STEP's first return or inside the
earlier JOIN, before the scan began, or inside the JOIN that reads the copy,
refuses `wl_session_try_destroy`, and after a cancellation its STEP ends with
every reservation returned. An allocation that either JOIN cannot make, with
one and with two keys at the later JOIN, a cancellation from inside a spill
read and a read fault fail the STEP with every reservation returned, and so do
the governor denials on both routes, some of which come inside the earlier
JOIN, before the scan. The rule over 20 cold rows consumes the same work on the
seal and the loading route, a limit one unit lower stopping the STEP. A STRING
left key at the later JOIN against the cold input's INT64 key, from an edited
plan since the parser refuses such a rule, is admitted at seal and begin
uncontrolled with its STEP returning ENOTSUP, and refused under control; the
same rule over a resident input declared but never inserted returns ENOTSUP
from the STEP on both sessions. Of the resident input and the cold right input
of such a rule, the former is refused under control in either seal order. In
`evaluation_cold_sources`, both routes refuse a grouped COUNT after a later
JOIN that reads a cold right input; a cold right input read twice with no
prefix, which seal and begin refused under control at this unit, is admitted by
a later section.

Open after this unit: a third input before a later JOIN that reads a cold right
input, which the registry bound refused and "A third input, a larger registry
and the seed shape under control (#2301)" admits; a self-JOIN of the cold input
and two cold inputs of one rule, which for a later JOIN under the registry
bound comes down to that self-JOIN; an aggregate after a later JOIN; a source
with an INLINE compound column before a JOIN; a SNAPSHOT or an observed STEP
over a cold input; the program refusals of the earlier units; and more than one
worker. A comparison in the body of such a rule with no prefix, which in the
cases tried the planner emits as a FILTER after the JOINs, is refused with one
key by the uncontrolled seal as well (`right_compare_after`, from the next
section). Limits: for a cold right input of a later JOIN, no case has a MAP
that the planner emits between the JOINs, an earlier JOIN with a projection
over a resident input never inserted, a key type other than INT64 and STRING
declared on the resident input, or a JOIN batch size
(`WIRELOG_JOIN_BATCH_BYTES`); in the cases tried, a resident input declared
with an INT32 column and filled by inserts carries no column types, so both
routes read its keys as INT64 and admit such a rule. A cancellation at every
JOIN checkpoint on the seal route, a work-limit stop at every one on the
loading route and an insert into the resident input after the seal were not run
for such a rule. The audits refuse under control some such rules that the
uncontrolled route admits and completes; one that a review run found has no
prefix and a constant in a column of the earlier JOIN's right input that is not
its key (`a(x,y,w), a(y,3,u), c(u,z)`), which the planner emits as a right
filter of that JOIN and the one-key branch of `wl_columnar_join_cold_prefix`
refuses; the next section admits it.

### Right filters beside a cold right input of a later JOIN in controlled single-worker sessions (#2301)

A controlled STEP now also runs a rule of the previous section with a right
filter, a constant in the right input of a JOIN whose right input is not the
cold one, on one or more JOINs before or after the one that reads the cold
input, when the rule has no MAP/FILTER prefix and every JOIN has one key. The
uncontrolled seal admits such a rule and its STEP runs the filtered JOIN as an
ordinary JOIN. Both audits of the previous section refuse a right filter on any
JOIN, so `wl_columnar_session_cold_right_rule` refused the rule under control.
When the rule has a right filter it now requires instead the JOIN that reads
the cold input to come after the first and the new
`wl_columnar_join_cold_later_filtered` to pass: the one-key branch of
`wl_columnar_join_cold_prefix` and `wl_columnar_join_cold_suffix` from the
rule's second op, each run with a right filter admitted on a JOIN whose right
input is not the cold one. A right filter changes no width or column type that
the audits compute, and the suffix audit still compares the key types of the
JOIN that reads the cold input. A rule with a JOIN on two keys or more, with a
prefix or with a right filter on the JOIN that reads the cold input stays
refused, as it is uncontrolled in the cases tried, and so does one with a
REDUCE, which `wl_columnar_join_aggregate_decode` refuses with a right filter.
Their uncontrolled callers name no cold input, and the audits are then those of
the previous section; a rule with no right filter takes the previous section's
predicate unchanged.

No operator changes. The filtered JOIN runs as the controlled JOIN attempt,
which applies the right filter to its resident right input as it does in a
resident controlled rule; the cold scan and the slot of the previous section do
not read the filter. When no resident row passes the filter, the earlier JOIN's
output keeps its columns with no row, so neither the uncontrolled JOIN of the
cold input nor `wl_columnar_eval_stack_composed_cold_right_output` refuses it,
and both STEPs complete with no head row.

`evaluation_cold_right_sources` adds to the comparison with an uncontrolled
session, on the seal and the loading route, an INT64 constant at the earlier
JOIN over 6 and 20 cold rows, one that no resident row matches, two filtered
JOINs before the one that reads the cold input, a filtered JOIN after it and a
STRING constant from program facts, whose two head rows the test checks; the
cases with generated rows are also compared with the sessions that keep both
inputs resident. With the earlier JOIN filtered, both stops at every checkpoint
of the scan on both routes, a work-limit stop at every JOIN checkpoint on the
seal route and a cancellation at every one on the loading route, a park inside
the earlier JOIN and inside the one that reads the copy, an allocation that a
JOIN cannot make, a cancellation from inside a spill read, a read fault and the
governor denials on both routes behave as without the filter, the allocation
fault and the seal route denials also with the filtered JOIN after the cold
one; the full STEP over 20 cold rows consumes the same work on both routes, a
limit one unit lower stopping it; a STRING left key at the later JOIN from an
edited plan is refused under control while the uncontrolled STEP returns
ENOTSUP; and over a resident input declared but never inserted both STEPs
return ENOTSUP. Both sessions refuse a right filter after a prefix, on the JOIN
that reads the cold input, with two keys at the earlier JOIN or at the cold
one, and with the cold input at the first JOIN.

Open after this unit: those of the previous section. Limits: no admitted case
has a right filter on a column that is also the JOIN's key, a repeated variable
in a resident JOIN's right input, which the generated rows never satisfy, or a
filtered JOIN whose right input is a resident input other than the rule's
first, which under control needed a third input that the registry bound
refused, and which "A third input, a larger registry and the seed shape under
control (#2301)", admitting the third input, does not construct. In
`wl_columnar_join_cold_later_filtered` and
`wl_columnar_session_cold_right_rule`, the refusals of a JOIN on two keys with
a right filter, of a right filter on the JOIN that reads the cold input and of
the cold input at the first JOIN with a right filter elsewhere are made again
by the uncontrolled seal audit, which the controlled session also runs, so the
refusal tests do not tell them apart; nor do they tell apart the right filter
that the prefix audit admits at the shape audit of the rule's first JOIN, which
its loop over the JOINs checks again.

### A cold right input read by more than one JOIN in controlled single-worker sessions (#2301)

A controlled STEP now also runs a rule of the previous two sections in which
two JOINs or more read the cold input as their right input, each at or after
the end of the resident first input's MAP/FILTER prefix: with no prefix or
after one, after a JOIN of the resident input with itself or with one between
them, with two keys at one of them, and with a right filter on a JOIN of the
resident input. The uncontrolled seal admits such a rule and its STEP reads the
cold input at each of those JOINs. `wl_columnar_session_cold_controlled_plan`
refused any op after the first such JOIN that names the cold input; it now
admits further JOINs that read it as their right input, and still refuses any
other op that names it. `wl_columnar_session_cold_right_rule`, which still
refuses a rule whose first input is the cold one, keeps the first such JOIN as
`at` and runs the audits of the previous sections, which compare the key types
of every JOIN from the rule's first on, except with no prefix, no right filter,
one key at every JOIN and the cold input at the rule's first JOIN, where only
the prefix audit runs and compares those of the rule's first JOIN; when a later
JOIN reads the cold input again, it now also requires the suffix audit there.
Under control, the output of a JOIN over a first input declared but never
inserted holds none of that input's columns, while the uncontrolled JOIN of the
cold input takes them from its declaration, so a later JOIN of the cold input
would resolve its keys against other columns; a rule that reads the cold input
again is therefore refused while its first input has neither a column nor a row
or is not registered. A rule with a REDUCE after such JOINs stays refused, as
`wl_columnar_join_aggregate_decode` admits one JOIN only, and so do a constant
in the cold input of the second JOIN, a comparison between the JOINs and two
reads of the cold input on the same key, which the planner emits in another
shape, all refused uncontrolled as well in the cases tried.

The composed attempt scans the cold input once, at the first such JOIN, into
the frame's cold right slot, which it holds until the RELEASE drop. A later
JOIN of the same input finds the slot held and runs as an ordinary controlled
JOIN, and `wl_columnar_eval_stack_composed_cold_right` now lends it the copy at
a later cursor when its right input is the cold input of the JOIN that the slot
is bound to, where it accepted that JOIN's cursor only.

`evaluation_cold_twice_sources`, a new run of `test_evaluation_cold_sources`
with the argument `twice`, compares with an uncontrolled session, on the seal
and the loading route, two JOINs of the copy with no prefix over 8 and 20 cold
rows, after the resident input's prefix, after a JOIN of the resident input
with itself and with one between them, three JOINs of the copy, two keys at the
first and at the second, a right filter on an earlier JOIN of the resident
input, a second JOIN that no row matches and STRING keys from program facts,
whose two head rows the test checks; the cases with generated rows are also
compared with the sessions that keep both inputs resident. Each case checks
that the copy is scanned once and every JOIN of the rule starts. Both stops at
every checkpoint of the scan on both routes, a work-limit stop at every JOIN
checkpoint on the seal route and a cancellation at every one on the loading
route, those of the second JOIN included, a park after the scan, in the first
JOIN of the copy and in a later one, the second of two and the third of three
or of a rule with a resident JOIN between, an allocation that the first or such
a later JOIN cannot make, also with two keys, a cancellation from inside a
spill read, a read fault and the governor denials on both routes behave as with
one JOIN of the copy; the full STEP consumes the same work on both routes for
two JOINs of the copy and for a resident JOIN between them, a limit one unit
lower stopping it; a STRING left key at the second JOIN from an edited plan is
refused under control while the uncontrolled STEP returns ENOTSUP; and over a
first input declared but never inserted the controlled session refuses the seal
and the load, while the uncontrolled STEP completes with no head row or, with a
JOIN of the resident input before the second JOIN of the copy, returns ENOTSUP.
In `evaluation_cold_sources` both sessions refuse a constant in the second
JOIN's cold input, over two columns of it and over three, a comparison between
the JOINs, a COUNT after them and two reads of the cold input on the same key.

Open after this unit: a cold input read as the rule's first input and again as
a right input, and the others of the previous sections. Limits: no case has a
MAP that the planner emits between two JOINs of the copy, a cold input read by
JOINs of two rules, or a delta of the first input at a later JOIN of the copy,
which the session refuses at insert after the seal. Two cold right inputs of
one rule were refused at seal by the registry bound, which "A third input, a
larger registry and the seed shape under control (#2301)" removes; the composed
attempt then rebinds its cold right slot at the second, as "A rule over two
cold inputs that reads its first input again (#2301)" describes, and the cursor
before the slot's that `wl_columnar_eval_stack_composed_cold_right` refuses is
never reached, as the composed attempt's cursor only advances.

### A cold input read as the rule's first input and again as a right input in controlled single-worker sessions (#2301)

A controlled STEP now also reads a cold input that is both the rule's first
input and the right input of one or more of its JOINs, as in `c(x,y), c(y,z)`:
VARIABLE over the cold input, its MAP/FILTER prefix, if any, and JOINs from the
end of that prefix on, one or more of which read the same input as their right
input, every JOIN of the rule on one key or more. The uncontrolled seal admits
the shapes of this section, and its STEP reads the input through the raw
cold-left JOIN at the rule's first JOIN after no prefix, through the raw scan
after a prefix, through the raw JOIN of a cold right input at a JOIN of the
input after a prefix or after the rule's first JOIN, and through the raw cold
JOIN aggregate when a REDUCE follows the JOIN.

`wl_columnar_session_cold_controlled_plan`, which sent every rule with a JOIN of
the cold right input to `wl_columnar_session_cold_right_rule`, where a cold
first input is refused, now sends a rule whose first input is the cold input to
the new `wl_columnar_session_cold_self_rule`. It runs the audits that the cold
JOIN rule runs over a cold first input: with a REDUCE, which may follow only as
the rule's next to last op, `wl_columnar_join_aggregate_decode` with the rule's
first JOIN as its first and an operand type the controlled REDUCE accepts;
otherwise `wl_columnar_join_cold_scan_prefix` after a prefix and
`wl_columnar_join_cold_prefix` with none. The one-key prefix audit compares the
key types of the rule's first JOIN only, while the uncontrolled route compares
those of a later JOIN of the cold input at its STEP, so with no prefix and a
later JOIN of the input the rule must also pass
`wl_columnar_join_cold_later_suffix`. That audit also refuses a MAP with a lane
that is not a plain column, such as a constant or an arithmetic expression,
which the uncontrolled prefix audit admits: such a head column after a later
JOIN of the copy, with no prefix, is refused under control only, while after the
rule's single JOIN, with no prefix, it is admitted. The same refusal holds,
unchanged by this unit and not named in the sections above, for such a head
column after a later JOIN of a cold right input over a resident first input
(`right_second_const_head`, `right_second_arith_head`). A JOIN of another cold
input in the rule is refused, in either seal order (with the self-JOIN of the
first input; the next section admits two cold inputs of a rule that does not
read its first input again); `wl_columnar_session_cold_layout` still refused a
source with an INLINE compound column, which "A cold input with an INLINE
compound column read by a JOIN in controlled single-worker sessions (#2301)"
admits; and the registry bound, which counted every relation that the session
registered at its creation, refused a third input in such a rule
(`self_third_input`), which "A third input, a larger registry and the seed shape
under control (#2301)" admits. Refused by both sessions in the cases tried: a
SUM after the JOIN, a constant in the copy's input, a comparison that the
planner emits after the JOIN, and an assignment between the atoms, which it
emits as a FILTER and a MAP after the JOIN.

The composed attempt's cold scan of the VARIABLE installs the prefix's rows on
the stack, as for any cold first input. At a JOIN whose right input is cold the
READY step refused a cold first input; it now refuses only one that is not that
JOIN's right input, so at the first JOIN that reads the input the attempt scans
it a second time, whole, into the frame's cold right slot, which is held until
the RELEASE drop and which that JOIN and every later JOIN of the input read. No
new state or operator runs the rule; the second scan adds its own work and
reservations, and when the JOIN that reads the copy is the rule's first, the
first scan's output is held beside the copy while that JOIN runs.

`evaluation_cold_self_sources`, a new run of `test_evaluation_cold_sources`
with the argument `self`, compares with an uncontrolled session, on the seal
and the loading route, the cases listed in the test's header: a JOIN of the
copy right after the VARIABLE over 8 and 20 cold rows, over three columns, with
a projected, a constant or an arithmetic head and with two keys over skewed
rows, which are checked to make the second key reject rows; after an equality
FILTER, followed by a second JOIN of the copy or by a JOIN of a resident input,
and after one; two JOINs of the copy; a resident JOIN before the one of the
copy and after it; a triangle, a STRING key and, from an edited plan, a
permuting MAP over the first input, from program facts; a COUNT, a MIN and a
MAX after the JOIN and a COUNT after the FILTER; cold rows whose keys repeat,
so that a row of the first input joins several rows of the copy; and empty
inputs. The cases are also compared with the sessions that keep the input
resident. Each case checks that the scan of the first input comes first, that
the copy is scanned once, that every JOIN starts, that the first scan prepays
its prefix's resolution work and the copy's scan none, and which raw route the
uncontrolled session took. Both stops at every checkpoint of the two scans on
both routes, with no prefix and after the FILTER, some of them inside the scan
of the copy, a work-limit stop at every JOIN checkpoint on the seal route and a
cancellation at every one on the loading route, a cancellation at every REDUCE
checkpoint of a COUNT, parks in the JOIN of the copy, in the REDUCE after it,
in a later JOIN of the copy, in one after a resident JOIN and in that resident
JOIN, an allocation that a JOIN cannot make, also with two keys and in the
resident JOIN before the scan, a cancellation from inside a spill read and a
read fault, in the scan of the first input and in that of the copy, and the
governor denials, some of them at the output and the reader of the scan of the
copy, behave as for one scan; the full STEP consumes the same work on both
routes; a STRING left key at a later JOIN of the copy from an edited plan is
refused under control while the uncontrolled STEP returns ENOTSUP; and of the
input of the self-JOIN and a cold input of a later JOIN, the one sealed first
is admitted and the other refused under control.

Two tests of the earlier sections change with the admission. In
`evaluation_cold_sources` the refusal of a self-JOIN is removed and the
refusals above are added. In `evaluation_cold_right_sources`, of the resident
input of a JOIN with itself and the cold right input of a later JOIN, the one
sealed first is now admitted under control and the other refused, in either
order, where the former was refused in either order.

Open after this unit: a single scan for both sides with no prefix, a third
input in such a rule, which "A third input, a larger registry and the seed
shape under control (#2301)" admits, two cold inputs of one rule, an aggregate
after a later JOIN, a SNAPSHOT or an observed STEP over a cold input, the
program refusals of the sixth bundle, which "A third input, a larger registry
and the seed shape under control (#2301)" admits but for a head that is also an
EDB, and more than one worker. Limits: no case has a MAP that the planner emits
between two JOINs of the copy, a FLOAT or unsigned key, or a cold input read by
JOINs of two rules; the least free memory at which a STEP succeeds is not
checked; a park between the two scans is not reached, as both run within one
public call in the cases tried; and the tests do not tell four checks apart:
the READY step's refusal of a cold first input that is not the JOIN's right
input, which the next section removes, as the seal refused two cold inputs of
one rule in either order; in the self rule, the aggregate audit's JOIN at the
end of the prefix, which is where that audit takes its first JOIN, and the
bound on the operand type, which no operand type of the planner exceeds; and
the self rule's refusal of a JOIN with no key, which no case reaches.

### Two cold inputs of one rule in controlled single-worker sessions (#2301)

A controlled STEP now also reads a rule over two different cold inputs, as in
`a(x,y), c(y,z)` with both sealed or loaded: VARIABLE over the first cold
input, its MAP/FILTER prefix, if any, then the rule's first JOIN, which reads
the other cold input as its right input, and later JOINs that may read that
input again; every JOIN of the rule on one key or more. The registry bound
counted every relation that the session registered at its creation, unused
declarations included, so a program with such a rule declared the two inputs
and the head and nothing else, until "A third input, a larger registry and the
seed shape under control (#2301)" removed the bound. The uncontrolled seal
admits the shapes of this section in either order, and its STEP reads the
inputs through the raw cold-left JOIN at the rule's first JOIN after no prefix,
through the raw scan of the first input after a prefix, through the raw JOIN of
a cold right input at a JOIN of the second input after a prefix or after the
rule's first JOIN, and through the raw cold JOIN aggregate when a REDUCE
follows the JOIN.

A seal or load judges the rule for the input it names, and a STEP judges it
again for each cold binding. Before this unit the second of the two inputs was
refused in either order: `wl_columnar_session_cold_join_rule`, judging the
first input, refused a cold right input of the rule's first JOIN, and
`wl_columnar_session_cold_right_rule`, judging the second, refuses a cold first
input. Both names now reach the new `wl_columnar_session_cold_pair_rule`:
`wl_columnar_session_cold_controlled_plan` sends to it a rule whose first input
is another cold input, and `wl_columnar_session_cold_join_rule` defers to it
when an op after the prefix names another cold input as its right input. It
requires the rule's first JOIN to read the second input, refuses a later op
that names any other right input, among them a JOIN that reads the first input
again, and runs the audits that the cold self rule runs: with a REDUCE, which
may follow only as the rule's next to last op,
`wl_columnar_join_aggregate_decode` with the rule's first JOIN as its first and
an operand type the controlled REDUCE accepts; otherwise
`wl_columnar_join_cold_scan_prefix` after a prefix and
`wl_columnar_join_cold_prefix` with none, then
`wl_columnar_join_cold_later_suffix` when a later JOIN reads the second input.
It checks the layout of both inputs, so its verdict does not depend on which of
them is being sealed. The cold right rule's refusal, for a rule that reads its
cold input again, of a first input with neither a column nor a row is not run
there: the first input is cold, and its scan's output takes its columns from
the cold schema.

Refused under control only, and pinned by the tests: a rule that reads its
first input again after the JOIN of the other, the second input sealed in
either order (`both_other_then_self`, `both_other_then_self_first`), and one
with a JOIN of the first input with itself before the JOIN of the other
(`cold_both_later`, `cold_self_both`), as the frame has one cold right slot,
which holds the copy of one input, until the section "A rule over two cold
inputs that reads its first input again (#2301)" admitted both; a constant or
an arithmetic head column after a later JOIN of the second input, with no
prefix, the first input sealed first (`both_const_head_twice`,
`both_arith_head_twice`), the MAP-lane refusal of the suffix audit, while with
the second input sealed first the cold right rule refuses that input at its own
seal, as before this unit; with a later JOIN of the second input, that input
sealed or loaded first while the first input has no row and no column, as when
the first input is loaded next (`both_late_left`), which the cold right rule
refuses as above, since at that seal the first input may stay resident, the
first input then being admitted and the second staying resident; an INLINE
compound column in either input (`both_inline_left`, `both_inline_right`),
which `wl_columnar_session_cold_layout` refuses; and a third input, which the
registry bound refused, which no test here pinned for two cold inputs and which
"A third input, a larger registry and the seed shape under control (#2301)"
admits. In probes run for this unit and not pinned by the tests, both sessions
refuse the seal of either input, the other one resident, for a right filter on
the second input, a comparison prefix, a SUM, a COUNT after a later JOIN and a
constant head column after a prefix and a later JOIN.

The composed attempt's cold scan of the VARIABLE installs the first input's
prefix rows on the stack, as for any cold first input. At a JOIN whose right
input is cold the READY step refused a cold first input other than that JOIN's
right input, which no admitted rule reached; that clause is removed, so at the
rule's first JOIN the attempt scans the second input, whole, into the frame's
cold right slot, which is held until the RELEASE drop and which that JOIN and
every later JOIN of the second input read. No new state or operator runs the
rule; while the first JOIN runs, the first scan's output is held beside the
copy.

`evaluation_cold_both_sources`, a new run of `test_evaluation_cold_sources`
with the argument `both`, runs each case listed in the test's header with
either input sealed or loaded first and each by either route, an input with no
rows only loaded and, with a later JOIN of the second input, not with that
input first and the first loaded after it: the JOIN over 6 and 20 cold rows,
with a projected head, over a four-column right input, with a constant and an
arithmetic head column and with two keys over skewed rows of the first input,
which are checked to make the second key reject rows; after an equality FILTER
over 9 and 20 cold rows, and followed by a second JOIN of the copy; two and
three JOINs of the copy; a COUNT, a MIN and a MAX after the JOIN, a COUNT after
the FILTER and a COUNT over cold rows that repeat; STRING keys from program
facts and, from an edited plan, a permuting MAP over the first input; and empty
inputs, one or both. Each case is compared with the uncontrolled session and
with the sessions that keep both inputs resident, and checks that the scan of
the first input comes first, that the copy is scanned once, that every JOIN
starts, that the first scan prepays its prefix's resolution work and the copy's
scan none, and which raw route the uncontrolled session took. With either input
sealed first, both stops at every checkpoint of the two scans with the second
input sealed or loaded, with no prefix and after the FILTER, some of them
inside the scan of the copy, a work-limit stop at every JOIN checkpoint on the
seal route and a cancellation at every one, with two JOINs of the copy, on the
loading route, a cancellation at every REDUCE checkpoint of a COUNT, parks in
the JOIN of the copy, in the REDUCE after it and in a later JOIN of the copy,
an allocation that a JOIN cannot make, also with two keys and in a later JOIN,
a cancellation from inside a spill read and a read fault, in the scan of the
first input and in that of the copy, and the governor denials, some of them at
the output and the reader of the scan of the copy, behave as for one scan; the
full STEP consumes the same work on both routes; and a STRING left key at a
later JOIN of the copy from an edited plan is refused under control, with the
second input sealed second or first, while the uncontrolled STEP returns
ENOTSUP.

One test of the earlier sections changes with the admission. In
`evaluation_cold_right_sources`, of two cold inputs of one JOIN the second seal
was refused under control in either order; both are now admitted, and the test
checks that the copy of the second is scanned once after the scan of the first
and that the STEP gives what the uncontrolled session with both sealed gives.
The refusal rows of `evaluation_cold_sources` may now name an input sealed or
loaded first and admitted.

Open after this unit: a frame that holds the copies of two cold inputs or
rebinds its cold right slot, for a rule that reads its first input again beside
the other, which the section "A rule over two cold inputs that reads its first
input again (#2301)" admits by rebinding the slot; a single scan for both sides
with no prefix; a third input in such a rule, which "A third input, a larger
registry and the seed shape under control (#2301)" admits; an aggregate after a
later JOIN; a SNAPSHOT or an observed STEP over a cold input; the program
refusals of the sixth bundle, which "A third input, a larger registry and the
seed shape under control (#2301)" admits but for a head that is also an EDB;
and more than one worker. Limits: no case has a MAP that the planner emits
between JOINs of the copy or a FLOAT or unsigned key; the least free memory at
which a STEP succeeds is not checked; a park between the two scans is not
reached, as both run within one public call in the cases tried; and the tests
do not tell these checks apart: in the pair rule, the aggregate audit's JOIN at
the end of the prefix, the bound on the operand type, the refusal of a JOIN
with no key and the place of a REDUCE, which no plan of the planner reaches
otherwise; `wl_columnar_session_cold_join_rule`'s deferral to the pair rule,
whose verdict for the first input sealed second the cold JOIN rule's own audits
give in the cases tried, the STEP judging the second input under the pair rule
either way; `wl_columnar_session_cold_right_rule`'s refusal of a cold first
input, which the dispatch no longer sends it; and the name comparison in
`wl_columnar_eval_stack_composed_cold_right`, which no admitted rule reached
with a second cold right input until the section "A rule over two cold inputs
that reads its first input again (#2301)".

### A controlled SNAPSHOT of a completed STEP over a cold input (#2301)

A controlled SNAPSHOT in a session with a cold binding was refused with ENOTSUP
whenever it reached the cold check, as an evaluating controlled SNAPSHOT takes
the general observed transaction, which had no cold binding. This unit made
`col_session_snapshot` refuse it only while `col_session_controlled_step_state`
is not `WL_CONTROLLED_STEP_COMPLETE`, and the next section narrows the refusal
to a plan in which a JOIN reads a cold input as its right input. In the
complete state `col_session_snapshot_controlled` does not evaluate: it begins
an attempt, `wl_session_snapshot_prepare` resolves the plan's heads in the
published registry, where the slot of a cold input stays empty after its seal
and is skipped, and `wl_columnar_session_snapshot_deliver` delivers the rows;
no transaction, registry publication, claim or retirement exists, and the cold
binding is not read. The seal freezes the inputs: the insert, removal and facts
entry points check `input_sealed`, so a completed STEP over a cold input stays
complete in the cases tried. A SNAPSHOT that stops or is denied ends its
attempt with its code and frees its payload; the retry after
`wl_evaluation_control_reset` prepares again.

Under this unit the refusal stayed at `col_session_snapshot`, ahead of the
controlled SNAPSHOT: without it an evaluating SNAPSHOT reached the general
route, whose own refusal ended it with the same ENOTSUP and left the next STEP
busy, the heads never computed; the next section lets a SNAPSHOT's general
route pass. A pending metadata bind with a SNAPSHOT retry read as a retryable
state and was refused, which no case here reaches. Refused under control only
by this unit, and since the next section only for a plan in which a JOIN reads
a cold input as its right input: a SNAPSHOT before a controlled STEP over the
input has completed, that is any evaluating one, as before any STEP, after a
stopped STEP and after a STEP refused for its delta callback, each returning
ENOTSUP, after which the STEP completes and a SNAPSHOT delivers; and, as before
this unit, the program refusals of the sixth bundle, which "A third input, a
larger registry and the seed shape under control (#2301)" admits but for a head
that is also an EDB, and more than one worker. A SNAPSHOT while an attempt is
parked returns EBUSY, from the checks that precede the cold one, as in a
resident controlled session. Refused by both sessions: a STEP or a SNAPSHOT
begun with a delta callback set over a cold input, which
`wl_columnar_session_cold_mode` excludes, so that the observed STEP over a cold
input that the earlier sections list as open is not a gap of control; the
comment at the drive's refusal of an observed route over a cold binding now
says so.

`run_qcase` of `test_evaluation_cold_sources` now ends each of its two rounds,
in every run, with a controlled SNAPSHOT that must deliver every head row and
what the uncontrolled SNAPSHOT delivers, by count and by a hash of each name
and row that does not depend on the order of delivery, with no cold scan, JOIN
or REDUCE checkpoint, no raw cold counter moved and every reservation returned.
The refusal rows of the default run pin the ENOTSUP states above and the STEP
and SNAPSHOT that follow, the parked EBUSY, the delta callback refused by both
sessions before any STEP and the uncontrolled SNAPSHOT that delivers before any
STEP. `evaluation_cold_snapshot_sources`, a new run with the argument
`snapshot`, takes a cold projection, a cold-left JOIN, a COUNT after it, a cold
right input, one read by two JOINs, a self-JOIN and two cold inputs in either
order, each sealed and loaded, and stops the SNAPSHOT after the completed STEP
with a work limit of one unit and of one unit below its work, which then admits
it, a cancellation at the first checkpoint of each of its five phases, an
allocation that fails first or second, a writer held on the head and a governor
reservation that leaves no room. Each returns its code with no row delivered,
the registry, the active attempt and every reservation as before, and the retry
delivers what the uncontrolled SNAPSHOT delivers. In a sandbox copy, with the
unmodified build passing, restoring the unconditional refusal and deleting the
refusal each fail the tests.

Open after this unit: an evaluating controlled SNAPSHOT over a cold input,
which needed a cold entry in the general observed transaction, whose SCHEMA
phase refused an empty registry entry and whose CUTOFF phase read every entry,
which the next section admits unless a JOIN reads a cold input as its right
input; a frame that holds the copies of two cold inputs, for a rule that reads
its first input again beside the other, which a later section admits; a single
scan for both sides with no prefix; a third input in a rule over two cold
inputs, which "A third input, a larger registry and the seed shape under
control (#2301)" admits; an aggregate after a later JOIN; the program refusals
of the sixth bundle, which "A third input, a larger registry and the seed shape
under control (#2301)" admits but for a head that is also an EDB; and more than
one worker. Limits: a SNAPSHOT after a later STEP that a successor mutation
makes dirty is not reached, as the seal refuses the mutations checked; the
entry points that load inputs in other ways are not checked against a sealed
session here.

### An evaluating controlled SNAPSHOT over a cold first input (#2301)

A controlled SNAPSHOT that evaluates, before any STEP or after a STEP refused
for its delta callback, takes the general observed transaction. Its composed
child, `wl_columnar_session_observed_child`, runs each head's plan through
`col_controlled_step_host_action` under the transaction's bindings and, in the
cases tried, reaches the same cold scan and the same JOIN and REDUCE attempts
that a controlled STEP reaches. The transaction's entry for a cold binding
stays empty: the seal leaves the input's registry slot empty, so the lookup of
the originals finds none for it and the input gets no reader, claim or
retirement, and its payload and reservation are not touched. The SCHEMA phase
of `wl_columnar_session_observed_action` now skips that entry where it refused
it, the CUTOFF phase sets `base_nrows` only on the entries it publishes, and
the drive's refusal of an observed or general route over a cold binding applies
to a STEP only. After the publication the empty slot sits at the input's place
in the plan's EDB order rather than at its seal slot; the cold bindings are
found by name. In the cases tried the SNAPSHOT delivers what the uncontrolled
SNAPSHOT delivers, and the STEP after it completes without an attempt, a later
SNAPSHOT taking the route of the previous section.

Under this unit `col_session_snapshot` still refused, with ENOTSUP and before
any attempt, an evaluating controlled SNAPSHOT of a plan in which a JOIN of
some rule read a cold input as its right input, which a helper,
`wl_columnar_session_cold_right_read`, found by walking the plan's JOINs; the
seal refuses every other op that names a cold input after a rule's first op. In
probes, such a SNAPSHOT over a cold right input, one read by two JOINs, a
self-JOIN or two cold inputs, cancelled at a checkpoint of the observed
transaction while the rule held the copy of the cold right input, did not
return: it kept driving a child that made no progress. The cause was not
established under this unit; the next section gives it, fixes it and removes
the refusal and the helper. A SNAPSHOT after a stopped STEP returns ENOTSUP
from the check that refuses it in a resident controlled session as well.
Unchanged: the SNAPSHOT of a completed STEP, which every admitted shape takes;
EBUSY while an attempt is parked; the delta callback, refused by both sessions;
the program refusals of the sixth bundle, which "A third input, a larger
registry and the seed shape under control (#2301)" admits but for a head that
is also an EDB; and more than one worker.

A stop of the evaluating SNAPSHOT before the publication disposes of the
transaction and returns its code with no row delivered, no head row, the
registry and every reservation unchanged and no active attempt; the STEP then
returns EBUSY until a SNAPSHOT, after `wl_evaluation_control_reset`, evaluates
again, as in a resident controlled session. A failed snapshot allocation
returns ENOMEM and a governor denial ENOSPC, both before the publication in the
cases tried. A cancellation after the publication delivers the rows and returns
its code or 0; a probe found the resident controlled session doing the same at
the same points.

`run_qcase` now ends each case with a fresh pair of sessions whose controlled
SNAPSHOT comes before any STEP: in every case without a cold right input it
passes the cold scan, moves no raw cold counter, delivers what the uncontrolled
SNAPSHOT delivers by count and by hash, and the STEP after it completes without
a checkpoint; in every case with one it returned ENOTSUP with no checkpoint, no
head row and every reservation returned, and the STEP then completed, until the
next section admitted it. The refusal rows of the default run take a cold
projection and a cold right input before any STEP and after a STEP refused for
its delta callback, and a stopped STEP. Three new runs,
`evaluation_cold_evaluating_sources`, `evaluation_cold_evaluating_join_sources`
and `evaluation_cold_evaluating_count_sources`, with the arguments
`evaluating`, `evaluating_join` and `evaluating_count`, take a cold projection,
a SUM over a filtered scan and a JOIN after a FILTER, a cold-left JOIN, and a
COUNT after it, in a fresh pair of sessions per stop. Over the sealed input
they cancel the SNAPSHOT and stop it at the work limit at every checkpoint of
the cold scan, the REDUCE and the JOIN, and cancel it at every checkpoint of
the observed transaction, every seventh for the SUM and the filtered JOIN; over
the loaded input they cancel it at every seventh checkpoint of the observed
transaction; over both they fail its first and second snapshot allocation and
deny it with room growing by 256 bytes until it succeeds, with the checks of
the previous paragraph after each. In a sandbox copy, with the unmodified build
passing in four of its runs, the tests fail when the right-input check is made
false or true, when the SCHEMA skip, the CUTOFF guard or the drive's exemption
of a SNAPSHOT is removed; with the SCHEMA skip keyed on an empty entry alone,
without the cold lookup, they pass.

Open after this unit: an evaluating controlled SNAPSHOT of a plan in which a
JOIN reads a cold input as its right input, whose cancelled SNAPSHOT did not
return in probes, which the next section admits; a frame that holds the copies
of two cold inputs, for a rule that reads its first input again beside the
other; a single scan for both sides with no prefix; a third input in a rule
over two cold inputs, which "A third input, a larger registry and the seed
shape under control (#2301)" admits; an aggregate after a later JOIN; the
program refusals of the sixth bundle, which "A third input, a larger registry
and the seed shape under control (#2301)" admits but for a head that is also an
EDB; and more than one worker. Limits: work-limit stops at the checkpoints of
the observed transaction are not run, and the loaded inputs take every seventh
of its checkpoints only; the SCHEMA skip without the cold lookup is probably
equivalent, as a declared resident input keeps its registry slot in the cases
tried, and is not told apart; the registry bound that each STEP checks again
after the publication held in the cases tried, and a program whose published
registry would exceed it is not constructed here; "A third input, a larger
registry and the seed shape under control (#2301)" removes the bound.

### A cold right input in an evaluating controlled SNAPSHOT (#2301)

The SNAPSHOT of the previous section did not return after a stop because its
cleanup never retired the frame that held the copy of a cold right input. The
composed child's frame takes that copy, with its reservation, when a JOIN of
the rule reads a cold input as its right input. A SNAPSHOT's child runs under
the observed transaction's private bindings, so a stop sends its cleanup
through `wl_columnar_eval_plan_numeric_native_cleanup_step` and
`wl_columnar_eval_plan_numeric_native_cleanup_ack` (selected in
`eval_serial.c`), not through `wl_columnar_eval_plan_registered_cleanup_step`,
which a controlled STEP takes. The registered RELEASE drops the held copy with
`wl_columnar_eval_stack_composed_cold_right_drop` before DONE; the native
RELEASE went to DONE with the copy held, and the native ACK then called
`wl_columnar_eval_stack_composed_source_release`, which cleared the frame's
owner without the cold right checks of
`wl_columnar_eval_stack_composed_source_release_validate`. The frame was left
holding the copy with no owner, so it never retired and each drive of the
transaction returned EAGAIN. A debugger on a probe of such a SNAPSHOT, with the
refusal of the previous section removed, showed this sequence: the native
cleanup reached RELEASE and then DONE with the copy held, and the owner was
cleared in the ACK.

The native RELEASE now drops a held copy as the registered one does, charged to
the cleanup's funding, and goes to DONE only when no copy is held; a copy whose
scan was still live is aborted by the composed RELEASE before the native path
is taken. The native ACK and `wl_columnar_eval_stack_composed_source_release`
now also refuse, with EBUSY, while a copy is held. Both refusals are defensive:
no path tried reaches them with a copy held. In the code read, the frame's
owner is cleared at five sites in `eval_stack.c`, of which only
`wl_columnar_eval_stack_composed_source_release` serves the composed child, and
of its three callers only the native ACK lacked the cold right check; the copy
is taken only by `wl_columnar_eval_stack_composed_cold_right_output`; and the
three RELEASE cases, of the composed step, the registered cleanup and the
native cleanup, now drop it before DONE. In the code read, the native path
needs the private bindings of the observed transaction, which a controlled STEP
over a cold input does not take, and only a cold right input is held as such a
copy, so neither a controlled STEP nor a resident session changes.

`col_session_snapshot` no longer refuses an evaluating controlled SNAPSHOT
under control, and `wl_columnar_session_cold_right_read` is removed. In the
cases tried, an evaluating SNAPSHOT over a cold right input, one read by two
JOINs, a self-JOIN and two cold inputs in either seal order delivers what the
uncontrolled SNAPSHOT delivers, and its stops behave as the previous section
describes. Unchanged: the SNAPSHOT of a completed STEP; ENOTSUP after a stopped
STEP and EBUSY while an attempt is parked, as in a resident controlled session;
the delta callback, refused by both sessions; the program refusals of the sixth
bundle, which "A third input, a larger registry and the seed shape under
control (#2301)" admits but for a head that is also an EDB; and more than one
worker.

`run_qcase`'s SNAPSHOT before any STEP now evaluates in every case, those with
a cold right input among them, delivering what the uncontrolled SNAPSHOT
delivers and moving no raw cold counter, and the STEP after it completes
without a checkpoint; the refusal rows of the default run take a cold right
input before any STEP and after a STEP refused for its delta callback, and
deliver. Five new runs, `evaluation_cold_evaluating_right_sources`,
`evaluation_cold_evaluating_twice_sources`,
`evaluation_cold_evaluating_self_sources`,
`evaluation_cold_evaluating_both_sources` and
`evaluation_cold_evaluating_both_last_sources`, take the sweeps of the previous
section over a cold right input, one read by two JOINs, a self-JOIN, and two
cold inputs with the first sealed or loaded before the other and after it: over
the sealed inputs every checkpoint of the cold scan and the JOIN, cancelled and
at the work limit, and every checkpoint of the observed transaction, cancelled;
over the loaded inputs every seventh of those; both snapshot allocations; and
denials with growing room. In every evaluating run a SNAPSHOT that passes more
than twice the checkpoints of the observed transaction of an unstopped one, and
4096 more, aborts the test. In a sandbox copy, with the unmodified build
passing in seven of its runs, the tests fail when the native RELEASE goes to
DONE without dropping the copy, with or without the two refusals, through that
bound, and when the refusal of `col_session_snapshot` is restored; they pass
with either refusal removed, with the native RELEASE's charge of no work
removed, and with the native RELEASE going to DONE in the call that drops the
copy. Under a local build with the CI TSan configuration the five runs took 125
to 319 seconds, the longest the run over a cold input read by two JOINs,
against a limit of 1200 seconds under the CI timeout multiplier.

Open after this unit: a frame that holds the copies of two cold inputs, for a
rule that reads its first input again beside the other, which the next section
admits; a single scan for both sides with no prefix; a third input in a rule
over two cold inputs, which "A third input, a larger registry and the seed
shape under control (#2301)" admits; an aggregate after a later JOIN; the
program refusals of the sixth bundle, which "A third input, a larger registry
and the seed shape under control (#2301)" admits but for a head that is also an
EDB; and more than one worker. Limits: the two refusals of a held copy and the
native RELEASE's charge of no work are not told apart by any test, since no
path tried reaches them with a copy held and the drop charges its own work; a
drop that refuses and is retried is not constructed, so going to DONE in the
same call is not told apart either; the claim that no other site clears the
owner of a frame that holds the copy rests on the code read; work-limit stops
at the checkpoints of the observed transaction are not run, and the loaded
inputs take every seventh of its checkpoints only.

### A rule over two cold inputs that reads its first input again (#2301)

Under control, a rule over two cold inputs whose JOINs read the rule's first
input again beside the other was refused at the seal of the second input, which
the uncontrolled session admits: the cold pair rule required every JOIN from
the rule's first on to read the other input, as the composed attempt's frame
holds one cold right copy. In the plans that the planner emits for the cases
tried, `a(x,y), c(y,z), a(z,u)` reads c and then a as its right inputs,
`c(x,y), c(y,z), d(z,u)` reads c and then d, `a(x,y,w), a(y,v,u), c(v,z)` reads
a and then c, and `a(x,y), c(y,z), a(z,u), c(u,w)` reads c, a and c.

`wl_columnar_session_cold_pair_rule` now admits, from the rule's first JOIN on,
a right input that names either input, in any order, with its audits unchanged,
the suffix audit running, with no prefix, whenever the rule has a JOIN after
its first. `wl_columnar_session_cold_self_rule` defers to the pair rule when a
JOIN of the rule reads another cold input, as
`wl_columnar_session_cold_join_rule` already did; with only the first input
cold it judges the rule as before. The seal of either input, in either order,
and the STEP, which judges both names again, reach the pair rule with the same
two inputs, through the self rule, the JOIN rule or the dispatch of
`wl_columnar_session_cold_controlled_plan`.

The composed attempt keeps one copy at a time. At a JOIN whose right input is a
cold input other than that of the held copy,
`wl_columnar_eval_plan_cold_right_needed` sends READY to the cold right slot
phase, which first drops the held copy with
`wl_columnar_eval_stack_composed_cold_right_drop`, charged to the action's
funding, and on the next action scans the JOIN's input, whole, into the slot,
as at the rule's first JOIN. A failed drop returns to the host with the phase
pending, as a failed drop at RELEASE does, and the phase is taken again. The
same predicate keeps the attempt step from setting such a JOIN up before its
copy is scanned. A rule that reads the two inputs in turns scans a copy at each
change of input, so `a(x,y), c(y,z), a(z,u), c(u,w)` scans the copy of c twice;
no copy is kept across a change. In the code read, the copy is taken only by
`wl_columnar_eval_stack_composed_cold_right_output`, which requires that none
is held and that the slot is inert, and the held flag is cleared only by the
drop and when the attempt is set up, so at most one copy is held and the
RELEASE, ACK, owner-release and validate sites that the previous section lists
need no change; and the JOIN_BATCH fallback, which a rebind's drop would find
not inert, is set only when `join_batch_bytes` is, which
`wl_columnar_session_cold_mode` requires to be zero. A change of input adds the
drop's charge of 384 units and a scan of the new input to the work of a STEP,
on the seal and the load route alike; the uncontrolled route reads a cold right
input at each JOIN through the raw JOIN of a cold right input, so the two
sessions give equal heads but not equal work. Peak memory holds one copy
besides the output of the scan of the first input and of the JOIN.

In `test_evaluation_cold_sources`, the refusal rows `both_other_then_self` and
`both_other_then_self_first` are removed, and `cold_both_later_case` and
`cold_self_both_case` now seal both inputs in either order under control and
check that two copies are scanned and that the STEP gives what the uncontrolled
session with both sealed gives. The run with the argument `both` takes five new
cases, `both_other_then_self` over 20 and 8 cold rows, `both_self_then_other`,
and `both_alternate` over 20 and 8 cold rows, by both routes and in both
orders, with the SNAPSHOT before any STEP; for them `run_qcase` checks that
every JOIN reads one of the two inputs and that the input read changes as often
as the case says, and that as many copies are scanned. Two new runs,
`evaluation_cold_turns_sources` and `evaluation_cold_turns_last_sources`, one
per seal order, take: stops at every checkpoint of the scans of the first input
and of each copy, cancelled and at the work limit, sealed and, for
`both_other_then_self`, loaded; a work-limit stop at every JOIN checkpoint of
`both_other_then_self` and a cancellation at every one of `both_alternate`; a
park in, and an allocation that cannot be made by, the JOIN after the last
change of input; a drop that fails once, at the first change of input, at the
second and at RELEASE, through the test hook
`wl_columnar_eval_stack_test_fail_cold_right_drop`, after which the STEP
completes without a stop; a cancellation and a fault at the first spill read of
the scan of the second copy and, in one order, of the third; the governor
denials; and the same work on both routes. `right_latch` selects the copy whose
scan latches the counts before it, and `join_fault_nth` and
`parked_later_join_case` count the copies scanned by the nth JOIN. Four new
evaluating runs, `evaluation_cold_evaluating_other_self_sources`,
`..._other_self_last_sources`, `..._alternate_sources` and
`..._alternate_last_sources`, take the sweeps of the previous section over
`both_other_then_self` and `both_alternate` over 8 cold rows, with the first
input sealed or loaded before the other and after it; the last takes the sealed
inputs only, as the other input loaded first, with a later JOIN of it, is
refused at its load as `both_late_left` is. In a sandbox copy, with the
unmodified build passing in eight of its runs, the tests fail when the
predicate ignores which input the held copy is of, when the cold right slot
phase scans without dropping the held copy, when the pair rule admits only the
other input, when the self rule's deferral is removed or also takes the rule's
own input, when the attempt step's setup keeps its earlier test, when a failed
drop is recorded as the rule's result instead of being retried, and when a copy
is scanned again only for the rule's first input; they pass when the slot phase
scans in the call that drops the copy. On one workstation, under a
debugoptimized ASan and UBSan build with `MALLOC_PERTURB_` set, the six new runs
took 76 to 136 seconds and the run with the argument `both` 123 seconds; under a
second ASan and UBSan build of the same tree, optimised for size, the slowest of
the three new runs measured took 191 seconds. The sanitizer leg applies no
multiplier, so these seven runs have a limit of 600 seconds where the earlier
runs of the test keep 300. Under a local build with the CI TSan configuration
the six new runs took 215 to 368 seconds and the run with the argument `both`
337 seconds, against a limit of 2400 seconds under the CI timeout multiplier.

Open after this unit: a single scan for both sides with no prefix; a third
input in a rule over two cold inputs, which "A third input, a larger registry
and the seed shape under control (#2301)" admits; an aggregate after a later
JOIN; the program refusals of the sixth bundle, which "A third input, a larger
registry and the seed shape under control (#2301)" admits but for a head that
is also an EDB; and more than one worker. Limits: a rule that reads the two
inputs in turns scans a copy at each change, and no case measures that cost;
`both_self_then_other` takes no evaluating run, only the STEP harness and the
SNAPSHOT before any STEP; scanning in the call that drops the copy is not told
apart; the failed drop is constructed by the test hook, not by a grant that the
drop's charge exhausts, which no case tried reaches; work-limit stops at the
checkpoints of the observed transaction are not run, and the loaded inputs take
every seventh of its checkpoints only.

### A third input, a larger registry and the seed shape under control (#2301)

The sixth bundle refused at the seal and at begin, under control only, the
programs that a controlled STEP routes to the general observed transaction,
which then had no cold binding: a head that is also an EDB, the two-EDB
single-rule seed shape, and a registry that a successor STEP would find larger
than three relations, counted as the registry's slots plus the heads not yet
registered. The last refused a program with three inputs and a head, among them
a cold right input read by the rule's second JOIN after a JOIN of a resident
input (`right_second_join`), a self-JOIN of the cold input with two resident
inputs between its JOINs (`self_third_input`), two cold inputs of a rule with a
resident third input, and two cold right inputs of a rule over a resident first
input. It also refused a second rule over a resident input beside a cold one
and a declared input with a side compound column once its compound was made.
This unit admits all of them but a head that is also an EDB.

`wl_columnar_session_cold_controlled_plan` drops the seed-shape refusal, the
registry bound and the count of heads not yet registered, with the helper that
only that count used, and keeps the refusal of a head that is also an EDB: a
controlled STEP of such a program with every input resident returned ENOTSUP,
while the uncontrolled one completed, in the cases tried, so that refusal was
not one of cold inputs; "A head that is also an EDB in controlled single-worker
sessions (#2301)" admits such a head where the seed route takes the program.
`wl_columnar_session_cold_pair_rule` admits, from the rule's first JOIN on, a
right input that is not cold, which reaches the rule's audits as before, and
refuses only a cold input other than the rule's two.
`wl_columnar_session_cold_right_rule` is unchanged: it judges a cold right input
at its own JOINs and does not read the right inputs of the rule's other JOINs,
so a second cold right input of the rule, which only the registry bound refused,
is admitted once both seals pass, the composed attempt rebinding its cold right
slot at each change of input as the previous section describes. The drive's
refusal of an observed route over a cold binding now applies to the route that
is not the general one, which only a delta callback selects and which the STEP
entry refuses first over a cold input, so that refusal is defensive; the general
route passes for a STEP as it passed for a SNAPSHOT. The registry bound guarded
the general route of a successor STEP over changed inputs; after a seal the
session refuses inserts and removals, through the sealed-input checks of the
insert, compound, incremental insert, removal, incremental removal and facts
entry points, so no such STEP follows a cold input, and the general route that a
STEP still takes over one, for the seed shape or for the retry after a stop on
that route, is the one whose composed child an evaluating SNAPSHOT already runs
over cold inputs (see "An evaluating controlled SNAPSHOT over a cold first input
(#2301)" and "A cold right input in an evaluating controlled SNAPSHOT (#2301)").

In the cases tried, only the seed shape's first STEP takes the general observed
transaction; every other program here takes the composed attempt, its resident
JOINs reading their inputs as in a resident rule. The seed shape does not take
the transaction's seed route: the count phase starts the seed match, which
compares the head's name with the names of the two EDBs, finds no match for
`out(y,x) :- c(x,y), x > 1` over `c` and `d`, and runs the ordinary general
transaction. The seed route was selected only by a head that is also an EDB,
which stayed refused at the seal, so it was not reached over a cold input until
"A head that is also an EDB in controlled single-worker sessions (#2301)". On
the general route, a cancellation before the publication returns every
reservation, and one after it may let the STEP complete with the heads
published; a work-limit stop at a checkpoint of the observed transaction holds
some bytes until the retry, and each amount held in the cases tried is one that
the same program holds at such a stop with every input resident. In a probe for
this unit the amounts were 10504 bytes over one range of checkpoints and 12719
bytes over two later ranges, with the cold inputs and with every input resident
alike. After a SNAPSHOT before any STEP, each later STEP passes one checkpoint
of the observed transaction and none of a cold scan or a JOIN. This includes
both sealed and loaded inputs. A resident JOIN with no cold bindings can
skip that DONE checkpoint. With a second rule over a resident input, some governor
denials leave head rows, as many as a controlled STEP with every input resident
leaves at the same room.

In `test_evaluation_cold_sources`, the refusal rows `right_second_join`,
`self_third_input`, `seed_shape`, `registry` and `registry_side` are removed,
with the side-compound flag that only the last used; `head_is_edb` and
`head_is_edb_count` stay. A table of programs runs each with every input
generated as 20 rows, sealed and loaded, two cold inputs in either seal order:
the cold right input after a resident JOIN, the self-JOIN with two resident
inputs, the second rule beside a cold projection and beside a cold JOIN, the
declared side compound input with and without the compound made, two cold inputs
with a resident third input after both and between them, two cold right inputs
over a resident first input, and the seed shape. Each case checks the route of
its first STEP, an evaluating SNAPSHOT before any STEP and a second STEP against
the uncontrolled session, and is cancelled and stopped at the work limit at
every cold scan checkpoint, every second one with two cold inputs, and at every
third JOIN checkpoint, every one beside a second rule; the seed shape is stopped
at every checkpoint of the observed transaction too, the amounts held after its
work-limit stops there checked against those of a resident fixture stopped the
same way. Each case is denied with room growing by 64 bytes until the STEP
succeeds and, over loaded inputs, cancelled inside a spill read and faulted
there; after each stop a reset and a STEP give the uncontrolled heads and the
reservations of a clean STEP. The runs `third`, `third_self`, `third_registry`,
`third_both_after`, `third_both_mid`, `third_right_two` and `general_step` hold
them. A controlled STEP of each of the two programs with a head that is also an
EDB, its input resident, returned ENOTSUP while the uncontrolled STEP completed;
"A head that is also an EDB in controlled single-worker sessions (#2301)" admits
both. In a sandbox copy, with the unmodified build passing in its eight runs,
the tests fail when the seed-shape refusal is restored, when the registry bound
is restored as it was, when the drive's refusal applies to the general route
again, when the pair rule refuses a resident right input, when the refusal of a
head that is also an EDB is removed, and when the cold right rule refuses a JOIN
of another cold input; they pass when the drive's refusal is deleted, as the
STEP entry refuses the delta callback first. Under a local debugoptimized ASan
and UBSan build with `MALLOC_PERTURB_` set, the new runs took 48 to 139 seconds
under meson test, two at a time, and under a local build with the CI TSan
configuration 136 to 394 seconds, against limits of 600 and 2400 seconds; the
sanitizer leg applies no multiplier.

Open after this unit: a single scan for both sides with no prefix, which "A cold
input with an INLINE compound column read by a JOIN in controlled single-worker
sessions (#2301)" closes as an optimisation; an aggregate after a later JOIN,
which both sessions refuse; a head that is also an EDB, which a resident
controlled STEP refused too and which "A head that is also an EDB in controlled
single-worker sessions (#2301)" admits where the seed route takes the program;
and more than one worker. Limits: the amounts held after a work-limit stop of
the observed transaction are compared with a resident fixture as a set, not
checkpoint by checkpoint; the drive's remaining refusal is not told apart from
its absence; stops inside an evaluating SNAPSHOT of these programs are not run;
the scans with two cold inputs are stopped at every second checkpoint and the
JOINs other than those beside a second rule at every third; and a third cold
input, a filtered JOIN whose right input is a resident input other than the
rule's first, and the seed route of the observed transaction over a cold input
were not constructed, the last of which "A head that is also an EDB in
controlled single-worker sessions (#2301)" constructs.

### A cold input with an INLINE compound column read by a JOIN in controlled single-worker sessions (#2301)

Under control, seal and load refused a cold input whose declaration has an
INLINE compound column when a JOIN of the rule reads it: as the rule's first
input before a JOIN, as a cold right input, in a self-JOIN, and as either of two
cold inputs of one rule. `wl_columnar_session_cold_layout`, which the cold JOIN,
right, self and pair rules call, refused it at the seal, and the controlled cold
scan refused it again at its decode when the scan ended at a JOIN with no MAP.
The uncontrolled session admits these programs. "A source with an INLINE
compound column before a JOIN" was listed open from "Cold JOINs in controlled
single-worker sessions (#2301)" to "Cold right inputs of a later JOIN in
controlled single-worker sessions (#2301)", and by reference in the two sections
after it, and was then left out of the Open lists from "A cold input read as the
rule's first input and again as a right input in controlled single-worker
sessions (#2301)" on, though not admitted; those sections still named the
refusal in their text. This section admits it.

Both checks are removed; `wl_columnar_session_cold_layout` keeps its check of
positional column names. The scan's output and the cold right copy hold the
source's physical lanes, three for an int64 column beside a `pair/2` column,
with no compound layout applied, as for a source with no compound column, and
the JOIN's keys and the ops after it address those lanes. The uncontrolled raw
scan applies the layout and the controlled one does not. In the code read, the
readers of a relation's compound kind, arity map, INLINE offset or compound
count that the controlled route reaches check the compound kind first and take
the plain path for a relation with none, and the others lie on routes that a
cold input excludes under control (join batching, the TDD and payload paths); in
the cases tried, the parser refuses a variable over a whole compound column, as
in `c(i,P), d(j,P)` with the same functor or another, `c(i,P), c(j,P)` and an
INLINE column used as an int64 key, so no JOIN key, later op or head receives a
whole compound, and in a probe both sessions refuse at the seal a pattern of one
functor over a column declared with another. No change is made to `eval_plan.c`
or `eval_stack.c`. The comment of `wl_columnar_session_cold_controlled_plan` now
says that only a head that is also an EDB can select the seed route, where it
said that such a head is the shape that selects it.

The new runs `inline`, `inline_both` and `inline_both_last` of
`test_evaluation_cold_sources`, each split in two by a second run with the
suffix `_tail` so that each run takes about half the time of the whole, compare
with the uncontrolled session, sealed and loaded, a cold input with a `pair/2`
INLINE column read by a JOIN as the rule's first input, alone, before a COUNT or
a MIN and after a FILTER on a lane; as a right input, alone, before a COUNT and
on two keys over both lanes; by a self-JOIN, alone and before a COUNT; and, over
two cold inputs in either order, with the INLINE input on the right, on the left
or both, and with the first input read again beside it, so that the attempt
rebinds its cold right slot from the INLINE copy. Each case pins its op order. A
cancellation and a work-limit stop at every cold scan checkpoint on both routes,
at every JOIN checkpoint and, before a COUNT, at every REDUCE checkpoint return
the stop's code with no head row and every reservation unchanged, and after a
reset the STEP gives the uncontrolled heads. An allocation the JOIN of a cold
right copy cannot make, a cancellation inside a spill read and a read fault in
the scan of the first input and in that of the copy, and the governor denials
behave as for an input with no compound column; the full STEP consumes the same
work on both routes; and an evaluating SNAPSHOT of three cases over one cold
input and of two over two is swept as in the evaluating runs. The eight refusal
rows of the earlier units for these shapes are removed. In a sandbox copy, with
the unmodified build passing in its seven runs, the tests fail when the refusal
in `wl_columnar_session_cold_layout` is restored, when the scan's decode refusal
is restored, for every scan, for the copy only and for the first input only, and
when the scan's output width is taken from the logical columns; they pass when
the check of positional names is deleted, as no case reaches it. Under a local
debugoptimized ASan and UBSan build with `MALLOC_PERTURB_` set, the six new runs
took 79 to 133 seconds under meson test, two at a time, and under a local build
with the CI TSan configuration 251 to 391 seconds, against limits of 600 and
2400 seconds; the sanitizer leg applies no multiplier.

"A single scan for both sides with no prefix", open since "A cold input read as
the rule's first input and again as a right input in controlled single-worker
sessions (#2301)", is closed as an optimisation that the issue's contract lets a
bounded alternative replace: "A qualified bounded alternative may replace an
optimization only while preserving supported values, full/delta/empty selectors,
weights/timestamps where applicable, aggregate/deletion effects,
strict/output/memory policies, errors, publication, retry and future calls." The
controlled STEP scans the input twice, once as the first input and once as the
copy, each scan under the stop contract, and in the cases tried of the self,
both and turns runs it gives the uncontrolled heads, returns every reservation
when stopped and retries to them; the second scan adds its own work and
reservations, and the least free memory at which a STEP succeeds is not checked.

Open after this unit: an aggregate after a later JOIN, which both sessions
refuse; a head that is also an EDB, which a resident controlled STEP refused too
and which "A head that is also an EDB in controlled single-worker sessions
(#2301)" admits where the seed route takes the program; and more than one
worker. Limits: a nested compound and a STRING lane inside an INLINE column are
not constructed from the declarations tried; the check of positional names is
reached by no case, as the declared and generated EDB names are positional; an
INLINE first input with a MAP before its JOIN, which no program tried plans, is
not constructed; an allocation failure inside the JOIN of a cold first input is
not run, as for a source with no compound column; and the least free memory at
which a STEP over an INLINE input succeeds is not checked.

### A head that is also an EDB in controlled single-worker sessions (#2301)

A rule's head that is also an EDB holds base facts, inserted or declared inline,
beside the rows its rule derives. The uncontrolled session keeps the two apart
from STEP to STEP: in the cases tried, removing the c row that derives a row
retracts the derived row but not an equal base fact. Under control, a STEP of
`d(9,9). d(y,x) :- c(x,y), x > 1, x < 90.` or of `d(9,9). d(x,count(y)) :-
c(x,y).` with c resident returned ENOTSUP from the default preflight, whose
expectation phase requires each head to be absent from the registry until its
prefix commits, while the head that is also an EDB is registered before the
STEP; the cold seal refused every program with such a head; and, in the cases
tried, for such a program outside the seed shape, an evaluating SNAPSHOT
returned EINVAL from the general observed transaction and, having left its retry
pending, every later STEP EBUSY, a STEP with a delta callback returned EINVAL
and so did every later STEP, and a plain STEP of a recursive one returned EINVAL
on every call. In the cases tried the seed route of the general observed
transaction keeps a head's base facts apart from its derived rows, but only the
narrow seed shape of VARIABLE, an optional FILTER, MAP and CONSOLIDATE selected
it.

`wl_columnar_session_seed_edb_head_metadata` adds a second routing hint: a
two-EDB program with one nonrecursive relation whose head is one of the EDBs,
from one rule or from several with that head joined by a CONCAT, with ops from
VARIABLE, FILTER, MAP, JOIN, REDUCE, CONCAT and CONSOLIDATE only.
`wl_columnar_session_seed_route_taken` holds the condition under which a
session's general observed transaction takes the seed route: in a session
without join batching or C1 admission, either hint; in one with them, the narrow
shape only, where its creation marked the seed candidate. The preflight's seed
read and the count phase use it, and so does
`wl_columnar_session_edb_head_unrouted`, true when a head is also an EDB and the
session does not take the seed route for the program. That predicate refuses
with ENOTSUP at the entries of `col_session_step` and `col_session_snapshot`,
before any attempt, step record, transaction or retry state exists, and at the
cold seal under control in place of the earlier refusal of every such program.
Sealing the head itself stays refused by both sessions, by
`wl_columnar_session_cold_plan`, and so does sealing c for two same-head rules.
No change is made to `eval_plan.c`, `eval_stack.c` or `ops.c`.

In the cases tried, the admitted programs, two FILTERs, a COUNT, a MIN, a
self-JOIN and a projection over c resident, sealed and loaded, and two same-head
rules with and without FILTERs over c resident, give the uncontrolled d on a
STEP and on a SNAPSHOT before it, and, over resident inputs, after each STEP of
a sequence that inserts a c row, adds a base fact equal to the row it derives,
retracts the c row, inserts it again, removes the base fact and inserts another
c row. The refused programs, three EDBs, two heads, a recursive rule and a
negated atom, and two FILTERs or two same-head rules in a session created with
`WIRELOG_JOIN_BATCH_BYTES` set, return ENOTSUP from a SNAPSHOT, a STEP, a second
SNAPSHOT, a STEP with a delta callback and a STEP again, with every reservation
unchanged and the session destroyable, while the uncontrolled session completes;
the projection in a join-batch session, which its creation marks as the seed
candidate, still equals the uncontrolled one.

The new runs `edb_head`, `edb_head_stops_filters`,
`edb_head_stops_filters_cold`, `edb_head_stops_count`,
`edb_head_stops_count_cold`, `edb_head_stops_count_cold_reduce`,
`edb_head_stops_same_head_filters` and `edb_head_stops_same_head` of
`test_evaluation_cold_sources` hold these cases. The stop runs cancel the STEP
at every third checkpoint of the observed transaction and, over a sealed c,
cancel it and stop it at the work limit at every cold scan checkpoint and, for
the COUNT, every REDUCE checkpoint; each stop returns its code with d's whole
image as it was before the STEP and every reservation unchanged, or, after the
publication, with the uncontrolled d, and after a reset the STEP completes with
the uncontrolled d and a clean STEP's reservations. Governor denials, with room
growing by 256 bytes until the STEP completes, return ENOSPC with d as it was or
the uncontrolled d, and over a loaded c a cancellation inside a spill read and a
read fault return their codes with d and every reservation unchanged. A two-EDB
JOIN whose head is not an EDB passes no checkpoint of the observed transaction,
as before. The refusal rows `head_is_edb` and `head_is_edb_count` are replaced
by rows for the three-EDB and two-head programs, refused at the seal under
control only. In a sandbox copy, with the unmodified build passing in its ten
runs, the eight new ones, the default run and `general_step`, the tests fail
when the second hint is removed, when the seed route's condition ignores join
batching and C1 admission, when the hint takes any head, when the cold seal
refuses every such program again, when it drops the refusal, when the SNAPSHOT
entry's refusal is removed, when the refusal moves into the count phase, when
the STEP entry's refusal is removed and when CONCAT leaves the hint's ops; they
pass when the hint's check of a recursive stratum is deleted, as the recursive
program tried plans an EXCHANGE after its CONSOLIDATE, which the hint refuses
first. Under a local debugoptimized ASan and UBSan build with `MALLOC_PERTURB_`
set, the new runs took 2 to 92 seconds under meson test, two at a time, and
under a local build with the CI TSan configuration 7 to 276 seconds, against
limits of 600 and 2400 seconds; the sanitizer leg applies no multiplier.

Open after this unit: a head that is also an EDB in a program with more than two
EDBs, more than one relation or a recursive stratum, or in a session with join
batching or C1 admission outside the narrow seed shape, which the STEP and
SNAPSHOT entries refuse; an aggregate after a later JOIN, which both sessions
refuse; and more than one worker. Limits: the admission rests on the seed
route's handling of the rule's output in the cases tried, two FILTERs, COUNT,
MIN, a self-JOIN, a projection and two same-head rules; MAX and SUM are not run;
the transaction is stopped at every third checkpoint; the work-limit stop at the
transaction's checkpoints, stops inside an evaluating SNAPSHOT, and the least
free memory at which a STEP succeeds are not checked; same-head rules over a
cold c are refused by both sessions at the seal; and the hint's check of a
recursive stratum is reached by no case.

### Stream START dispatched proof reuse (#2370)

The probe NONE START prefix previously carried a ceiling of 358 with no
itemized expansion. The path below was recounted independently, group by
group, under OPERATOR_SOURCE_ACCOUNTING's convention: getter80, thread20,
guard24, returned-check4, switch6 (opcode5 plus dispatch1), and every other
helper expanded. The branch is the streamed C1 host in CONSUMER_START, a
SEMIJOIN or ANTIJOIN consumer, no private bindings, and a live control. The
test-hook macro compiles to nothing in production.

| Segment | Units | Main groups |
| --- | ---: | --- |
| Returned original1 poll through the dispatch return | 282 | Host forward/consumer prologues and call fronts 37; writable proof 77 plus returned-check; dispatch predicates 154, including the START host authorization 142 (getter80, context chain27, exchange/cursor/op15, call, local, branches and result20); stores and return 6; returned-check 4 |
| Dispatch return through the combined stack/context proof | 279 | START test and switch 7; wrapper call and prologue 19; combined-proof call 16; writable proof 77 plus returned-check; stream-host, dispatch, op and top proof 10; scalar-busy 2; state call 6; idle-stack state 128 (four inert entries at 18, ten scalar fields 20, frame and top-entry checks 36); returns and context store 10 |
| Record checks through the first192 charge | 88 to controller entry; 148 with front64 | Returned-check 4; binding store, owner branch and record session/control/ID 9; binding NULL and control branches 3; guard24 plus returned-check 28; initializer call 11; charge front 33 (guard24, select1, wrapper and controller call fronts 8); the second figure replaces the controller call front4 with front64 |
| Whole prefix | 649 to controller entry; 709 with front64 | No reserve. A per-field recount of the thread predicate, getter and switches would lower it by about 30; doc-style branch/return reserves would raise it by 2 to 25 percent |

Before this change the same path also ran a second START host authorization
(142 plus its call and negation), the stack body's second pending and
numeric-owner checks (about 77) and a separate filter-context getter (about
90), for roughly 960 units. Both counts exceed host384, so the 358 row is
withdrawn and the probe prefix is OPEN. The observation meter measures the
same path (host poll to the first192 charge) at 1675 instructions before the
change and 1311 after it (`-Os`, GCC, x86-64).

The new characterization test runs at the host's CONSUMER checkpoint of a
FILTER and a MAP START. The streamed consumer-stack proof accepts the
dispatched op and refuses a different op, a NULL owner and a copied record
with EBUSY, and a foreign thread with EINVAL. Dropping the op comparison makes
the test fail.

Closing the remaining excess needs either more of the repeated proof removed
(the writable proof now runs twice, once in the dispatch and once in the
consumer) or a separately paid admission inside the prefix. Neither is part
of this change.

### Stream probe START grant boundaries (#2370)

The single-admission recount above describes the pre-split implementation.
The compiled probe funding fixture identifies SEMIJOIN and ANTIJOIN from
the parked stream view. It retries the same START with these Native limits.
The 1408 already consumed belongs to the containing route.

| Native limit | Consumed | Last successful admission |
| ---: | ---: | --- |
| 1791 | 1408 | Parent |
| 1792, 2047 | 1792 | Host384 |
| 2048, 2175 | 2048 | Dispatch256 |
| 2176 | 2176 | Stack tail128 |

The dispatch opens before the 256 debit. The writable proof, saved stream
checks and inert-entry inspection separate the 256 and 128 debits. Native
observations inside that proof preserve the recursive progress calls.
All short cases leave the Original total and consumer hook count unchanged.
Exact admission reaches the hook once. The child uses its own Original192
entry. No test grant increases the normal capacity.

This table describes grant consumption only. Recount the host through the
first payment, each intervening observation, the binding and first192 path,
and refusal through dispatch close and return on each supported provider.
No previous single-admission instruction count certifies those intervals.

### A head that is also an EDB with three or more EDBs in controlled single-worker sessions (#2301)

`wl_columnar_session_seed_edb_head_metadata`, `WL_SESSION_SEED_MATCH_PREPARE`,
`WL_SESSION_SEED_MATCH_BYTE`, `WL_SESSION_SEED_MATCH_RESULT`,
`WL_SESSION_SEED_INPUT_NAME`, and `WL_SESSION_SEED_PUBLIC_HEADER` in
`wirelog/columnar/session.c` now admit `plan->edb_count >= 2` for single
nonrecursive relations whose head is also one of the EDBs (from one rule or
several with that head joined by a CONCAT, with ops from VARIABLE, FILTER, MAP,
JOIN, REDUCE, CONCAT and CONSOLIDATE). Previously the seed-route metadata and
seed phases assumed `edb_count == 2` (`tx->count == 2`), leaving three-EDB
programs in `edb_head_unrouted`.

In `tests/test_evaluation_cold_sources.c`, `edb_head` now verifies parity,
lifecycle mutations, and cold-seal/load execution for `three_join` (`d(x,z) :-
c(x,y), r(y,z).`), `three_join_count` (`d(x,count(z)) :- c(x,y), r(y,z).`),
and `three_same_head` (`d(x,y) :- c(x,y), x > 1. d(x,y) :- r(x,y), y > 5.`),
while `edb_head_stops_three_join` and `edb_head_stops_three_join_cold` verify
observed-transaction cancellations, cold scan cancel/work stops, memory
governor denials (`ENOSPC`), and spill read cancellations/faults. The earlier `three_join`
batch refusal is superseded by the resident batching section below.

Historical gaps at that point included a head that is also an EDB in a program with
more than one relation or a recursive stratum, or in a join-batch/C1 session
outside the narrow seed shape (refused at STEP/SNAPSHOT entries with `ENOTSUP`),
an aggregate after a later JOIN (refused by both sessions), and more than one
worker.

### Resident EDB heads with negation and configured batching (#2301)

This extends the two preceding EDB-head entries. A single nonrecursive
fact-bearing head may use VARIABLE, ANTIJOIN, MAP and CONSOLIDATE. The
seed actor retains direct facts while the existing controlled probe checks
the negative source. Both sessions refuse sealing the self-probed input.
The rule does not authorize a negative read of a spill-backed source.

With a nonzero JOIN batch budget the single nonrecursive seed route uses
the same plan hint as ordinary execution. Paid matching still establishes
the EDB slot and the observed transaction still leases its inputs. The
hint selects no worker or fallback. The controlled JOIN producer owns its
batch and enforces strict mode. Cold sealing with batching remains excluded.
There is no new per-row scan in admission. The existing 256-unit seed
packets, probe and producer charges, private publication and mandatory
retirement apply.

- `evaluation_cold_edb_head_sources` compares STEP, evaluating SNAPSHOT
  and resident mutation histories with and without batching against raw
  sessions. The reverse-edge case interrupts a probe after a mutation and
  verifies signed removal, reinsertion and overlap with a direct fact.
  Strict keyed JOIN stops at PRODUCE on both cancellation and exhaustion,
  retains the previous head and reservation, and retries without fallback.
  A strict product returns ENOTSUP in both sessions.
- `evaluation_cold_edb_head_stops_antijoin_sources` and
  `evaluation_cold_edb_head_stops_batch_sources` sample every third and twelfth
  transaction checkpoint respectively and sweep governor denials. The first uses a
  resident self-probe, the second a resident three-EDB keyed JOIN. The
  transaction allowance is empirical. These cases do not establish
  multihead or recursive publication.

### E11 and F09 — fixed frame credit after physical retirement (#2303)

For published frames with a governor, both constructors in `eval_stack.c`
reserve exactly one
`sizeof(wl_columnar_eval_stack_allocation_t)` and commit it to the frame
before exposing the owner. There is no growth or replacement of this
allocation. `wl_columnar_eval_stack_cleanup_free` and the indexed
`wl_columnar_eval_stack_cleanup_receipt_free_target` move its sole token
to local storage, save the owner's integer identity, remove its session
charge and call `free` once. Only the allocator body is external.

After free, `wl_columnar_memory_release_frame` in `memory_governor.c`
validates the fixed token, claims it with one strong CAS, subtracts its
bytes with one atomic fetch-sub and marks it released. The retained
governor reference drops once. No retry on the shared total, traversal,
extra allocation or refund of evaluation work occurs in this suffix.
This bound assumes an authentic committed frame. The generic fallback
for a mismatched token is outside this proof.

`eval_cleanup/test_frame_refund` alternates immediate and held-reader
retirement twice. A held reader keeps the full credit. After reader release,
383 units refuse the indexed host turn without consumption and 384 admit
it. The frame refund hook reserves 17 unrelated bytes before the claim,
checks one claim and one credit, and leaves exactly those 17 bytes until
peer rollback. A second receipt ACK fails. The host charge covers one
turn, not every nested disposal or continuation. Generic cross-frame
reader release, registry traversal and other G6 regions remain open.

### E13 — controlled STEP gaps and direct serial JOIN policy (#2303)

In `session.c`, `col_session_step_invocation` samples the denial count
immediately around each backend body. Each sample uses at most one
relaxed counter load in `wl_columnar_memory_denials`. A comparison and
sticky bit retain evidence through cleanup and retirement across EAGAIN
(#2351). This adds constant bookkeeping without traversing prior turns.
The existing attempt and debt rules delimit the bit. Uncontrolled STEP
and snapshot keep their call-local comparison. A peer denial between
calls cannot retype a subsequent allocator ENOMEM. Concurrent changes
inside a body and recovered denials in the same attempt remain ambiguous.
The registry scan in denial clearing is outside this bound.

`evaluation_join_resource_policies` uses a real 8 by 8 direct JOIN,
64-byte batches and a cap of one. Its billion-unit allowance is empirical.
For both cancellation and work exhaustion, stopping at key preparation
before reserve leaves no denial. A refusal with one byte available wins
as ENOSPC even when stopped at the verdict. Stopping at ADMITTED with
two key indexes funded restores credit. Before ACK the stop wins with
zero peak. After ACK the cap wins as EOVERFLOW with one four-row batch.
A late cancel request has no subsequent poll, while a failed charge
already latched work exhaustion. This ACK is private to the pipeline.
All failures leave output empty and return to the initial reservation
after peer rollback. The two allocator controls inject ENOMEM after a
yield with and without a peer refusal. Each case checks the report,
session flags, all 64 unique pairs after reset with cap 65 and zero
credit after checked destruction and release of plan and program.
Other JOIN shapes, representation overflow and public cutoff remain open.

### E11 — controlled admission rollback under peer activity (#2303)

In `memory_governor.c`, `wl_columnar_memory_governor_admit` charges one
unit before each round of checked arithmetic and at most one strong CAS.
Only that round can be in flight at its tail poll. A successful addition
before stop belongs exclusively to the caller until handoff. Fresh reserve
precharges one more unit for publication and growth precharges three.
Their mandatory `wl_columnar_memory_governor_restore` suffix returns
only the applied increment with at most one atomic fetch-sub, then
restores four scalar fields and two atomic fields from the snapshot.
It neither retries against the shared total nor refunds consumed work.
This counts engine operations, without a latency guarantee for atomics.
Generic public token release and replacement transitions are separate.

`memory_governor/test_controlled_private_restore` reserves 17 peer bytes
immediately after a successful 16-byte admission. Both cancellation at
the CAS tail and a 14-unit budget (one short of 15) retain 14 units
for fresh reserve and 12 for growth. The token matches its prior state,
including the owner of the original 32 bytes on growth. Peer rollback
and original release independently restore the aggregate to zero.

### E11 and F09 — unpublished controlled frame retirement (#2303)

In `eval_stack.c`, `wl_columnar_eval_stack_cleanup_begin_attempt_controlled`
precharges entry and setup (128 and 160), one allocation (160), and 224
per zeroing slice of at most 16 bytes. The last slice can leave at most
15 bytes of unused capacity in the charge. Token initialization, move and
external binding cost 128, 192 and 160. With a governor, reserve and commit
add 240 and 160 plus their own attempt charges (74, 54, 84 per total CAS
on reserve, and 29 for publication on each path). The checked session sum
precedes acquisition. The external allocator and free bodies are opaque.
`test_frame_literal_admissions` checks each exact prefix and one short.

On failure, the token is either local or moved back once before free.
The move checks two identities and two states, transfers a fixed set of
fields and empties the source. The frame address is saved as an integer
before the sole possible free. No frame is dereferenced afterward.
For a private RESERVED token, `wl_columnar_memory_governor_refund_private`
validates the token and empty owner, subtracts exactly its own bytes once
and publishes RELEASED. For COMMITTED, `wl_columnar_memory_release_frame`
uses the fixed allocation proof above. The final retained reference drops
once. These mandatory operations neither poll a replacement attempt nor
refund work. This proof excludes the uncontrolled constructor.

`eval_cleanup/test_frame_abort_refund` stops before allocation, after
allocation, after token movement, after commit and immediately before
publication. It checks physical retirement at the credit hook, one refund,
a surviving 17-byte peer, no published owner and an exact-cost retry.
`evaluation_join_resource_policies` also stops real controlled STEP at
the moved and committed frame seams for cancellation and exhausted work.
It checks the report, unpublished output, baseline, all pairs on retry
and zero credit at teardown using the empirical allowance above.

### E13 — concurrent peer refusal during a serial STEP (#2303)

This supersedes the two-sample rule above for a controlled single-worker
session without a coordinator. `col_session_step_invocation` installs a
stack-owned governor observer immediately around `col_session_step_body`.
Two thread-local pointer exchanges bracket one synchronous body. Each
`wl_columnar_memory_note_denial` checks at most one governor identity
and sets one bit in addition to the existing aggregate increment. There
is no traversal of outer scopes, allocation or retry. The previous pointer
is restored before processing any result including EAGAIN. The session bit
retains local evidence across cleanup turns. Aggregate diagnostics and
the multiworker fallback are unchanged.

`evaluation_join_resource_policies` joins a real peer thread at key
preparation before forcing the local allocation to fail. The shared
denial count advances once. STEP and the control report both say ENOMEM,
both session denial indicators are clear, and the existing nonpublication,
retry and teardown checks apply. `memory_governor/test_denial_scope`
checks nested owner restoration and exclusion of a different governor.
`controlled_recovery` retains the genuine denial across calls.
Same-thread unscoped calls on the same governor and recovered speculative
denials are separate from concurrent peer attribution.

### E13 and F09 — exact growth after a refused JOIN expansion (#2303)

In `join_pipeline.c`, the GROW turn checks the widened row sum against
UINT32_MAX and clamps doubled capacity before narrowing. At most two
requests are issued. The optional larger request may be replaced only
after a typed denial with no retirement target. The host saves one
matching thread-local bit before the synchronous probe. It restores that
bit and clears the private pending flag at this retry edge only. No
governor count, earlier refusal, work debit or ownership is rolled back.
The exact request can record its own refusal. The borrowed bit never
crosses a host return. This supersedes the recovered-denial caveat above
for this specific fallback.

The host prepays one forward turn and the size of the retirement record.
In `relation.c`, `wl_columnar_relation_reserve_capacity_retained` charges
one per existing lane in each request and checks all footprint sums and
products before allocation. `wl_columnar_relation_prepare_growth_controlled`
charges one per external allocation, then copies at most 256 cells or 51
five-field timestamps per debit, with no speculative next slice. The
retained failure path hands off the allocated prefix without a free loop.
`wl_columnar_relation_capacity_retirement_step` charges 192 maintenance
units per lane, table, timestamp allocation or reservation transition.
It cannot publish output or charge back the failed attempt.

`evaluation_join_hosts_growth-exact-oom` drives the 257-column observed
JOIN. The peer leaves exactly the required footprint. Doubling is refused
once, then allocation four fails after the table and two lanes. The test
checks the partial refund, unchanged capacity side of the growth boundary,
ENOMEM in STEP and the report, no budget flag and no events. Reset produces
all 78 distinct positive output deltas with full-width content and a further
STEP emits none. The exact-success and one-byte-short cases distinguish
one and two real refusals. The fixture checks zero governor credit after
destruction. Its turn ceiling is a watchdog, not an admission formula.

### E13 and F09 — committed observer delivery under pressure (#2303)

In session.c, WL_SESSION_OBSERVED_CUTOFF advances delivery by one event
per funded turn before the final registry charge and zero-cost stop check.
In eval_delta.c, wl_columnar_eval_delta_observer_publish marks delivery
once. The prepaid loop reads one event descriptor or one stream cell and
invokes at most one external callback per iteration. It allocates nothing
and does no row-width traversal. Callback work is external. Two constant
time thread-local exchanges suspend STEP denial attribution across that
loop and restore it on the single exit, including callback cancellation.
No stop or admission check is added after cutoff.

The delivery-pressure lifecycle case runs the two-head JOIN alongside
an uncontrolled reference. On the first positive event the callback holds
all remaining credit, forces a one-byte refusal, then requests cancellation.
On retraction it reverses the order. Both delivery passes check signed
relation-qualified content and uniqueness, committed relation rows, aggregate
denials, clean STEP attribution and report, reset without replay, checked
destruction and zero residual credit. The 512 MiB budget is fixture capacity.

Remaining E11/E13/F09 evidence includes the synchronous registry and
arrangement scans in wl_columnar_session_budget_denial_clear and
wl_columnar_session_budget_denied, nested reader checks in receipt retry,
and cross-route lease, replacement and overflow interactions. In particular
test_evaluation_cold_sources.c edb_head_cases still asserts refusal for
two_heads and recursive EDB heads. Refusal proves no committed delivery
for those cases and cannot qualify their integrated resource lifecycle.

### E13 and F09 — serial denial reporting and cold schema lookup (#2303)

In session.c, col_session_step_invocation opens a serial report with two
scalar stores. While it owns the report, wl_columnar_session_budget_denied
reads only session fields. A successful return clears the session flag
without a fallible post-publication walk. The scoped denial observation
and the existing transfers from private owners remain live across EAGAIN.
The legacy clear invalidates the report before mutation, as does entry
into evaluating snapshot work. Stable SNAPSHOT delivery keeps the scalar
report and resets its value for payload admissions, so an unused cache
flag cannot resurface. Workers retain the existing aggregation.

The first default target byte and observed LOOKUP visit can each clear one
stale relation flag within the existing charged action. In arrangement.c
wl_columnar_arrangement_diff_image clears one unpinned arrangement flag
after its entry debit and validation. Untouched descriptors are not an
authority for the serial STEP report. controlled_recovery_serial_report
uses a stale flag, counts legacy scans across every recursive STEP and poll
(zero), and checks snapshot, mutation and successor evaluation. The other
controlled_recovery cases cover real denials, ENOMEM and quiescent reads.

WL_SESSION_OBSERVED_SCHEMA now resolves a missing resident input using
one cold node and one byte pair per 256-unit turn, including each mismatch
and terminator. The list is closed to sealing before execution and owned
by the session. The transaction retains a borrowed cursor, resets the byte
on each link, rejects end of list and checks SIZE_MAX before increment.
A match clears both fields. A failed transaction owns no cold storage and
a fresh zeroed transaction starts at the head. Resident checks still visit
one declared lane per turn. evaluation_cold_schema_registry drives evaluating
SNAPSHOT on two sealed or loaded names sharing 80 bytes. It forces a stop
on the mismatch or matching prefix, checks zero delivery and credit parity,
then observes 244 comparisons (81 + 82 + 81) and full JOIN content on retry.

This replaces the serial denial scan caveat above. Admission-time cold plan
validation and raw lookup callers outside SCHEMA are separate boundaries.

### E11 and F09 — pending ownership and nested reader release (#2303)

In eval_stack.c the only pending insertion is cleanup_finish_internal.
An outstanding ROW borrow or prepared owner keeps the active handle.
After that guard the handle is consumed and cleanup_continuations visits
four fixed entries and at most COL_STACK_MAX (32) stack entries before
disposal or publication. A continuation leaves its slot even if publication
defers its destroy callback. The producer retains the deferred release.
A live source reader still blocks checked destruction. No mutable frame
handle escapes transfer. Neither list retry nor receipt retry needs to
rescan pending continuation slots.

After the existing full receipt match, pending_target reads one owner
slot, verifies its session, location, birth key, identity and two adjacent
links. Missing ownership returns ENOENT and conflicting evidence returns
EINVAL before disposal. Both funded and direct retries use that check.
A keyed retry selects one frame, including a middle frame, and saves the
links before free. A refusal preserves the links, receipt and outstanding
credit. Success repairs at most two links. The unkeyed close sweep still
processes up to 32 frames. Each disposal visits at most 36 entries and
keeps visiting lower entries after refusal to release dependencies.

eval_cleanup/test_indexed_nested_retry cycles three governed frames three
times with a continuation borrowing a 257-column peer. It checks missing
and mismatched ownership, held readers, middle/tail/head retirement,
duplicate retry and ACK, primary result, commit bit, one callback and
the exact remaining credit after each unlink. test_frame_refund separately
checks physical release before refund and the 383/384 funding boundary.
evaluation_serial exercises all 32 pending slots, mixed unlinks and
cross-frame continuations. test_deferred_publishing_cleanup checks deferred
destruction. These checks supersede the pending-reader rescan caveat above.

The fixed host debit covers dispatch. It does not establish a width bound
for arbitrary raw col_rel_destroy_checked payloads. The wide case above
qualifies ownership and accounting. Scalar retirement, raw pooled/alias
teardown and integrated route-specific costs remain distinct.

### Binary recursive fact heads (#2301)

The earlier recursive refusal for `d(x,z) :- d(x,y), c(y,z)` is historical.
For two declared binary INT64 inputs the controlled seed route checks
the folded JOIN against the preserved body. It checks one name byte or
one fixed slot per audit action, including two four-byte keys, two
seven-byte variable projections and a zero-worker EXCHANGE. The first
difference probes one fact cell per action, so equal first columns do
not suppress a new second column. Later rounds use the canonical merge.
No additional callback, allocation or cancellation allowance is needed.

`evaluation_cold_edb_head_sources` checks malformed projection and worker
metadata refusal, cancellation and work exhaustion during JOIN, unpublished
state and credits, retry, exact signed closure through edge removal and
restoration, overlapping explicit facts, timestamps when present and
snapshot parity. This qualifies this compiler shape only.

### One fact head feeding a downstream projection (#2301)

This supersedes the earlier `two_heads` refusal in default and configured
batch sessions. At session creation, two nonrecursive strata must each have
one VARIABLE, optional FILTER, MAP and CONSOLIDATE. Exactly one of the
two inputs is also the first head. It reads the other input. The second
head is a pure IDB reading the first. The name checks use immutable plan
metadata at creation. The controlled transaction still pays for its
registry scan one byte at a time. No extra scan is hidden in an action.

Only head zero aliases its EDB binding. Its explicit facts remain separate
from its derived result. Head one reads that private result and has a
distinct candidate slot after the inputs. Lookup, publication, rollback
and retirement use the same mapping. Committed recovery checks the second
candidate's registry slot and snapshot as well as the seed identity.
The fixed extra slot check adds no loop. The 256-unit quantum, prepaid
publication, callback and mandatory cleanup boundaries are unchanged.

`evaluation_cold_edb_head_sources` interrupts evaluation of head one after
head zero is ready, then interrupts registry staging with both candidates
present. It checks both public images and held credits before
retry, then compares both relations to raw execution and checks exact
signed events for insert, removal and restoration. Cancellation during
retirement preserves the committed result and the next STEP emits no
duplicate changes. The test also checks denial
before evaluating SNAPSHOT, no delivery, reset and retry. The same test
changes a distinct ANTIJOIN negative source and closes a cycle through
out-of-order binary seed facts.

#### Representation evidence and limits

| Predicate | Evidence and scope |
| --- | --- |
| O01, F07b | `source_access`, `evaluation_copy`, `evaluation_relation_creation` and `evaluation_output_materialization` exercise reader and owned storage contracts. The downstream test reads a private result and verifies its lifetime through stop and retry. |
| O07, O08 | `evaluation_source_shapes` traces generated UNION and consolidation paths. Segment boundaries live on stack entries. `evaluation_consolidate` exercises segmented and timestamped inputs separately. The downstream projection introduces no new physical segment or weight layout. |
| F07, F07a | `evaluation_compound_sources`, `evaluation_side_compounds` and `evaluation_cold_inline_sources` cover distinct INLINE, SIDE and cold readers. `spill_segments` and `session_spill` cover storage transitions. Signed callback checks here cover logical changes. Physical timestamp comparisons apply only where arrays exist. |
| C05 | Existing adapters still hand off to session relations or extension callbacks. The new paths receive plan bindings, never transport buffers. Extension snapshot and expression tests exercise those handoffs. No new Arrow transport or foreign callback lifetime is qualified here. |

A second fact-bearing head needs its own shadow and publication ownership.
The `two_seed_heads` case with batching still succeeds raw and returns
`ENOTSUP` under control before publication. This is an outstanding route,
not evidence of parity. General multi-head plans, recursive batching and
an exhaustive adapter cross-product are outside this evidence.

### Two explicit fact heads in a projection chain (#2301)

This replaces the preceding `two_seed_heads` refusal. The same two-stratum
shape admits three distinct EDBs when both heads have explicit facts.
The transaction matches each head name one byte per paid action and aliases
each head to its own EDB slot. The second rule reads the first private
candidate. Its model, fact shadow and candidate remain separate from the
first rule's. The next actor starts only after the preceding actor ends and
its arena credit settles. Both actors share the transaction's maintenance
control. Publication prepays one shadow update per fact head. Rollback
restores both input bindings before disposing private candidates, starting
with the active actor. Neither actor frees a published candidate.

`evaluation_cold_edb_head_sources` compares both relations and signed events
under both declaration orders, with and without batching and observation.
It stops at second preparation, evaluation, rebind and registry staging,
checks unpublished images and held credits, then interrupts retirement and
checks committed delivery across reset. Independent removal of overlapping
facts tests each shadow. Evaluating SNAPSHOT checks denial and retry.

### Recursive batching and representation audit (#2301)

The binary seed JOIN above also admits configured batches in a controlled
single-worker session. Both entry paths validate the same private plan
after its paid body audit. The four-slot body becomes VARIABLE, JOIN, MAP,
full-head VARIABLE, CONCAT and CONSOLIDATE. The full-head read must name
the same relation and the union must be the transaction's declared INT64
union. This is a fixed shape check. The JOIN producer retains strict
policy and its ordinary work and output limits. Other recursive bodies
do not acquire C1 admission through this exception.

`evaluation_cold_edb_head_sources` repeats the recursive tests with strict
batching. The numerical producer hook ignores round zero, then injects
cancellation or work exhaustion in a later round. The test checks the
unpublished image, credits, retry, signed changes, cycle and SNAPSHOT.
The two-head tests also fail the second arena allocation before actor
initialization. They require ENOMEM and the same rollback guarantees as
a stop during evaluation.

The following evidence supplements the representation table above.

- O01 and F07b. CSV and adapter reads in `session_facts.c` hand physical
  rows to `wl_session_insert`. The adapter allocation is freed after the
  insertion. No adapter pointer is retained by VARIABLE. `io_dispatch`,
  `io_adapter` and `csv_wide_columns` check this boundary. Empty, nullary
  and stale inputs are covered by `evaluation_copy` and
  `evaluation_relation_creation`. Reader authority and release remain
  covered by `source_access` and `source_access_contract`.
- O07, O08 and F07a. The recursive UNION uses a private full relation
  beside the current projection. A physical segment descriptor belongs
  to the stack entry, as described in the source-shapes audit. The copy
  tests exercise signed multiplicity, iteration, worker and stratum.
  `evaluation_consolidate` checks the retained representative against
  saved timestamps and the raw result. These physical checks complement
  signed deletion and re-insertion in the generated session tests.
- C05. Arrow schema children are relation-owned in `relation.c`.
  `evaluation_relation_creation` compares child names and formats and
  tests invalid import metadata. `session_extension_snapshot`,
  `evaluation_extension_lookup` and
  `evaluation_expression_extensions_session_positive` exercise the
  extension boundary. External transport and callback bodies are not
  engine traversal steps. Neither new route changes their lifetime.

The new paths retain the 256-unit control quantum. Each name step reads
one byte per side. The second actor uses the same paid prepare, copy,
compact and release steps as the first. Both shadow updates are prepaid.
No empirical host allowance replaces the primitive exact and one-short
tests. This qualification covers the serial representation handoffs.
It does not extend the language, worker protocol or installed API.

### Terminal integer expressions after later cold JOINs (#2301)

This supersedes the earlier controlled-only refusals for constant and
arithmetic MAP lanes after a later JOIN. For a final MAP immediately
between JOIN and CONSOLIDATE, seal and load may admit an INT64 literal or
an INT64 variable followed by an INT64 literal and ADD. The latter checks
the decoded column against the pre-MAP schema. Its projection index alone
does not identify the operand. The audit examines at most 26 bytecode
bytes per computed lane. Computed lanes cannot feed another key, filter
or reduction through this exception. Controlled MAP still owns arithmetic
and output materialization. No expression runs at admission.

`evaluation_cold_later_maps_sources` covers eight generated plans through
seal and load, including self, intervening resident, later right and two
cold inputs. It verifies nonempty parity against raw execution, scan and
JOIN stops and a cancelled evaluating SNAPSHOT after the MAP. Edited
bytecode cases cover a truncated or extended expression, a floating tag,
an invalid column and an unsupported operator. The original lane can be
sealed after each refusal. `evaluation_cold_edb_head_sources` also checks
both outputs of a projection chain over a sealed or loaded source with
one or two explicit fact heads. It checks no snapshot delivery before
publication, restored credits and a successful reset and retry. Spill
mode excludes delta observation in both sessions, so signed event tests
use resident inputs.

### Empty declared left input and repeated cold right reads (#2301)

The right-input admission check now uses the same type and width lookup
as the JOIN source for a registered left relation with no columns or rows.
STEP and SNAPSHOT recheck the binding after loading closes. The existing
key and suffix checks still apply. Admission borrows the plan metadata,
allocates no rows and leaves scan accounting and copy ownership unchanged.

`evaluation_cold_twice_sources` checks empty output width, types and
snapshot parity after sealing and loading for two reads, a filter, three
reads and composite keys. Three plans that also require the missing input
on the right return ENOTSUP on both routes at STEP when that input
remains absent. The controlled check precedes any scan and retains credits.
Loading that input before STEP permits alternating reads. For an intervening
third relation the test checks both populated and absent bindings. The
execution check looks up each right binding in the existing cold list or
resident registry without allocating a hash.
`evaluation_cold_both_right_first_sources` and
`evaluation_cold_later_maps_sources` also load the left after the right
and check populated results. The MAP suite rejects a valid variable that
points at a symbol instead of an integer, checks credit preservation and
retries with the original operand.

### E11, E13 and F09 — checked relation retirement (#2541)

The tested source and test tree is `de2c7408cca7da903c3ac27ad0b3a9123c4564b6`
on main `2baaa42ac0fbfb815682b3fb607aee1624d2978c`. The PR records the
commit including this ledger. This slice covers checked disposal of a raw
relation after a frame or receipt has selected its slot.

* ENTRY_DRAIN and CANDIDATE_ABORT take at most one raw step per paid
  attempt action. The existing 384-unit host precharge is separate from
  the 256-unit observation quantum. Refusal before dispatch permits zero
  raw steps. After admission the maximum extra maintenance is the current
  step. No raw step scans a relation, allocates rows, evaluates an operator
  or publishes a candidate. The cursor binds its address, slot and target
  through the final refund, even when the target has become null.
* Claim tries the descriptor writer once and then one root writer or
  reader. A root requires zero live borrows. An alias drops its borrow once
  under the root reader and retains that reader through array release.
  A busy gate leaves the slot intact. Each lane visits one active buffer,
  one backup, one merge buffer and one name. Shared and arena data add
  zero owned bytes. Each schema step releases one flat nanoarrow leaf or
  the empty parent. Array and auxiliary steps each make at most six free
  calls. Allocator internals and foreign callbacks have no engine work or
  latency bound here. Wirelog builds flat primitive children on these paths.
* Ledger admission tries one writer CAS, with at most two clamped events
  (four counter loads and stores) under the gate. Each credit step tries
  one token claim and at most one aggregate CAS. Contention retries the
  same phase. Physical storage goes first. Descriptor credit moves to the
  cursor before heap free. Pool headers clear at most 64 bytes per step
  before terminal gate and tombstone publication. The cursor reset fits
  256 bytes by construction. These are per-step bounds. Total steps depend
  on width and contention.
* Synchronous receipt finish and retry drain mandatory cleanup only.
  With a live loan or receipt they sample the matching operation before
  each raw step, even after a stop. Manual cleanup can outlive its control.
  The prior 36-entry and 32-frame limits still apply. A refusal preserves
  the primary result and commit bit while lower entries can release pins.
  The synchronous pool pass checks geometry, then classifies one slot
  (including skips) or advances one retirement. Session and worker teardown
  run heap and pool alias passes before root passes. The slab stays pinned
  until return. Quiescent teardown and fusion pool cleanup have no active
  STEP grant. No constant bound on the entire terminal sweep is assumed.

Run the following with both the native build and the Clang ASan/UBSan
build, substituting the corresponding build directory for BUILD.

```sh
meson test -C BUILD -j10 --timeout-multiplier 4 --print-errorlogs \
  eval_cleanup evaluation_physical_retirement evaluation_retry \
  evaluation_serial evaluation_serial_join_batch_env \
  evaluation_running_join_reduce_row evaluation_running_framed_source_end \
  evaluation_cold_edb_head_sources evaluation_join_host_policies \
  memory_admission_relation memory_admission_join source_access \
  relation_mutation_set memory_governor evaluation_snapshot_cutoff \
  evaluation_seed_hosts_retirement evaluation_seed_hosts_committed-end \
  state_map_anchors source_access_contract evaluation_work evaluation_join \
  evaluation_numeric_plan evaluation_numeric_operators controlled_recovery
```

`eval_cleanup` checks three 257-column cycles, ledger contention,
physical-before-credit ordering, copied and redirected cursors, two
pool aliases of a heap root and repeated pool retirement. The indexed
receipt tests above cover both commit dispositions. The 383/384 check
in `test_frame_refund` is exact for dispatch. In `evaluation_serial`,
`test_entry_generated_join_abort_cleanup_retry` stops a nonempty JOIN
before release and again between descriptor free and refund, checks
unchanged inputs and absent output, then resets and retries. Its host
turn count is a test guard. The JOIN policy, committed-end, recovery
and snapshot cases retain their path-specific denial, delivery and
cutoff checks. Raw retirement makes no admission request and writes no
denial metadata. Whole-path Source accounting remains with #2370.
Registry, other admission paths and integrated reconciliation remain
with #2303 and its other children.

### E11, E13 and F09 — controlled JOIN reader and index handoff (#2540)

Tested code and test tree `c4fe36b4a5c26375812abd4aef61c5fc2522390f`
on main `73b7a620f2666fa3791fcd6e10964d84d4d577da`. The PR records the
commit including this ledger. Scope is the ordinary serial JOIN with a
public scalar RIGHT input. INLINE describes the left input here.

#### Bounds and owners

The observation quantum is 256 work units. Each precharge below admits
at most its current action before the next check. Refusal admits zero
actions at that site. A CAS miss can require further paid rounds. Neither
the number of retries nor allocator latency has a fixed bound.

* In `relation.c` the scalar source owns distinct descriptor and root
  reader tokens. BEGIN costs 256. Each gate has a 96-unit entry and
  144 per round for at most one reader CAS. Descriptor acquisition
  precedes owner resolution (224), root acquisition and validation (224).
  Snapshot capture costs 192. With nonzero capacity each additional
  224-unit check visits at most eight column pointers.
  Writer and saturation return EBUSY and EOVERFLOW. A retained partial
  source carries its tokens into END. Independent funding pays 128 per
  END turn for at most one release CAS or one fixed field group, root
  before descriptor. The release cursor advances only on completion.
  `source_access` covers partial acquisition, unwind and release retries.
* In `session.c` the authorized dynamic binding pays 128 per public EDB
  comparison and per domain lane. Pinned preflight pays 128 per slot
  and, on fallback, validates metadata before using a private JOIN.
  The pin keeps its reader and index. Pending transactions and unpinned
  deferred invalidation refuse admission. Zero and exhausted generations
  are invalid. The controlled transaction excludes raw registry mutation
  through `diff_txn_count` and borrows old indexes in its private image.
* In `arrangement.c`, `diff_pay` charges 128 and polls again after the
  hook. Image preparation visits one old slot, duplicate pair, plan op,
  name byte including NUL, key, zeroed byte or copied entry per payment.
  For N old slots this includes up to N(N-1)/2 duplicate comparisons.
  Capacity covers old slots plus plan ops. Metadata reserves all eligible
  spellings including repeats and trims excess before publication.
  Governor entry, claim, retry round and publish tariffs are 74, 54, 84
  and 29 respectively where used. One allocation site follows its own
  admission. Controlled capacity denial sets session denial and ENOSPC.
  Allocator NULL gives ENOMEM. The separate raw growth witness checks
  ENOSPC with pending denial on the working index and clear session denial.
* Lookup pays per candidate, name byte and key. A hit requires matching
  identity, view and storage generations, row extents and valid shape.
  First use checks one key, bucket or descending row link per payment.
  A miss builds privately, paying per bucket sizing turn, header byte,
  key and head or link cell. Slot ownership and the generation increment
  move together. Phases 13 and 14 witness reuse and build. JOIN owns row
  insertion and probing while its sources are live.
* CLAIMS prepares one retiring original at a time. Scalar prepare charges
  one unit per advance. A writer round attempts at most two gates and
  unwinds a partial pair on refusal. Earlier claims remain reversible.
  Differential prepare pays 128 per call and rechecks registry identity,
  count and capacity, then one old generation and flags or one source
  snapshot and indexed extent per turn. Trim and credit commit are
  separate steps. A rejected attempt drains private builds and credits.
* CUTOFF prepays old count + new count + 18, plus zero to two seed units
  and 128 for a started differential transaction, then polls at zero.
  The admitted publication includes the old-slot loop and can exceed
  one quantum. Index publication itself moves at most two reservations
  and installs the image and its extents. Delivery has already been
  admitted. Drain owns the old registry and displaced indexes after
  commit, or the private image and owned slots on abort. Shared indexes
  survive. A live trim is completed before release. `arrangement_diff_drain`
  checks 127 refusal and 128 admission on individual maintenance turns.
  Ledger description and commit have separate charges.

#### Nonempty witnesses

The six `leases` cases run scalar and INLINE across observed STEP, plain
STEP and SNAPSHOT. Each compares persistent, private and raw histories.
A test-only decrement of the cached view generation isolates freshness
with intact row counts. Two real remove/insert cycles change results at
equal RIGHT cardinality and invalidate the indexed extents. On each cycle
a reader first observes EBUSY on an earlier claimed head, then holds a
later head through a writer retry and cancellation. The row stays readable
and the earlier gate reopens. After release, arrangement phase 15 stops
after two of three old slots, once by cancellation and once by work limit.
Both failures preserve public heads, pending inputs, old registry, credit
and empty delivery. Reset and retry advance each generation once, with
three builds and one shared hit. Cancellation in session RETIRE leaves
success and relation-qualified delivery intact. A clean repeat checks
delivery and the next left append requires four hits and zero builds.
Signed events are checked on observed STEP. All profiles end at zero
reserved bytes. Host allowances are empirical.

Run in the repository's Meson environment with GCC for builddir and
Clang for build-san. The lifetime stress name does not imply a TSan run.

```sh
CC=gcc meson setup builddir --buildtype=debug -Db_lto=false -Dexamples=false -DmbedTLS=disabled
CC=clang meson setup build-san --buildtype=debug -Db_lto=false -Dexamples=false -DmbedTLS=disabled -Db_sanitize=address,undefined -Db_lundef=false
for d in builddir build-san
do
  meson test -C "$d" -j 30 --timeout-multiplier 4 --logbase focus2540 --print-errorlogs \
    'evaluation_join_cache_*_leases' source_access source_access_contract \
    source_access_contract_selftest arrangement_diff_drain arrangement_source_lifetime_tsan
  meson test -C "$d" -j 30 --timeout-multiplier 4 --logbase wide2540 --print-errorlogs \
    'evaluation_join_cache_*' evaluation_work evaluation_snapshot_cutoff \
    evaluation_physical_retirement controlled_recovery_serial_report eval_cleanup \
    evaluation_join_host_policies arrangement_cache_reuse arrangement_incr_invalidation \
    diff_arrangement relation_mutation_set
  meson test -C "$d" -j 6 --timeout-multiplier 4 --logbase index2540 --print-errorlogs \
    'evaluation_join_runtime_cache_*' evaluation_attempt_identity
done
```

Physical retirement belongs to #2541. Whole-path Source accounting for
#2300 stays with #2370. #2303 retains sibling integration and broader
resource qualification under #2293 and #1817.

### E11, E13 and F09 — serial policy precedence (#2542)

Tested source and test tree `2d8bc4245ccb0aaf0692adf43465851e998ae246`
on main `d989291a59d80c941f27e09e74e3bfa9c09a3a13`. The PR identifies the
commit including this ledger. Scope is a single-worker controlled STEP,
its numeric batch JOIN, and observed publication. The matrix combines
`evaluation_join_policy_precedence` with the existing resource and output
policy fixtures. Each order describes the first decision that can affect
this attempt. A competing reservation is a separate call on the same
governor. It cannot set the JOIN's own denial flag.

* C and W mean CANCELLED and WORK_LIMIT. When either wins, result and
  stop_reason match, with zero execution_status. A request becomes C
  only when sampled. In `evaluation_control.c`, charge_locked checks a
  sticky outcome, cancellation, finite work limit and finally unlimited
  counter overflow, in that order. A refused debit consumes zero.
* O is unrepresentable reservation arithmetic. L is a reached JOIN output
  limit. Both return EOVERFLOW with that execution_status. M is enforcing
  memory denial at key reservation, returning ENOSPC with that execution_status.
  Only an engine M here sets both session denial indicators. No key request
  creates relation-level pending denial. All rows have zero cleanup_status
  and zero stop_reason unless a stop is specified. FINISH prioritizes
  execution error, then cleanup error, then the latched stop.

| Pair | First then second | Second then first |
| --- | --- | --- |
| C, W | Request C before the oversized debit. C wins even on that debit. | W latches first. Request C and poll again. W persists. |
| C, O | C before key reserve prevents the overflow CAS. | O at VERDICT wins with C recorded by the tail. |
| W, O | W before reserve prevents the overflow CAS. | O at VERDICT wins with W recorded. |
| C, L | C before ACK prevents extent publication. | L before AFTER_ACK wins. Late C remains unsampled. |
| W, L | W before ACK prevents extent publication. | L wins with W recorded by the explicit late debit. |
| C, M | C before reserve prevents denial. | M at VERDICT wins with C recorded. |
| W, M | W before reserve prevents denial. | M at VERDICT wins with W recorded. |
| O, L | Key O ends the JOIN before any ACK under limit 1. | L at extent 4 survives an independent O in AFTER_ACK. |
| M, L | Key M ends the JOIN before any ACK under limit 1. | L survives an independent denial in AFTER_ACK. Only the governor count increases. |
| O, M | An independent O leaves the total unchanged. The real key request then returns M. | An independent denial increments the count once. The key request returns O with both session denial indicators clear. |

#### Decision sites and bounds

In `join_pipeline.c`, KEYS_ALLOC and ACK each charge one unit to the
original attempt before dispatch. The host records its first error while
that attempt still owns the producer. KEYS_ALLOC checks the product before reservation
and allocates only on admission. The test leaves one byte for two
uint32_t indexes. With 512 MiB the sum is representable and refused.
With a synthetic enforcing limit of UINT64_MAX minus one, a real peer
reservation brings the total to UINT64_MAX minus two. The checked sum
overflows without allocating that footprint. The successful unchanged-total
CAS is observed before VERDICT. A single admission cannot yield both O and
M. In `memory_governor.c`, admit checks the limit only for a representable
sum. Either error ends this request. The same host cannot issue a second
forward reservation after terminal L. The independent calls above exercise
both orders without inventing a second engine error.

At the 256-unit observation quantum, reserve_checked_controlled charges
3 for entry, 1 per token claim (at most two), 5 for the snapshot, 4 for
preparation, 1 per admission round and 1 for successful publication.
Each round attempts at most one strong total CAS. A retry pays again.
A stop after provisional credit but before publication restores the old
token and refunds credit. A typed refusal survives a negative tail stop.
The slack is the current admitted action, with no next round on refusal.
External allocator latency and total contention retries have no fixed bound.

GROW checks the widened base plus source row count before capacity
admission, then clamps speculative doubling. A row sum beyond UINT32_MAX
cannot reach that batch's ACK or memory request. A previously terminal
cap or failed growth cannot reach a later row sum. The session O witness
uses the aggregate boundary above, without manufacturing billions of rows.
The earlier exact-growth section covers the optional retry. An exact
allocation failure after a recovered denial gives ENOMEM with clear
session denial. A failed exact capacity request retains its own denial.
The raw index growth witness separately checks pending denial on its
working index. A local allocator NULL also remains ENOMEM across a peer
denial. The allocator cannot fail before its own required admission.

The ACK funding calculation adds proof 242, precommit 227 and commit 115
to the phase cost. These are separate charges in `join_pipeline.c` and
`join_batch.c`. Commit advances one validated generation and extent.
The host updates the peak and checks extent >= limit before AFTER_ACK.
One whole admitted batch may cross the threshold. Here four pairs reach
a limit of one. With limit five, the two-stop cases retain a peak of four
after the first private ACK and stop before the second. They check the
unchanged debit, empty public output, returned credit and all 64 pairs
on reset and retry. There is no worker queue submission on this route.

#### Partial progress and committed delivery

`evaluation_join_host_lifecycle_delivery-retry` stops after the first
ACK of the second head. Cancellation on insertion restarts both heads.
Work exhaustion on retraction retains the first private head and retries
only the second. Both preserve the public head pointers and original
notification baseline. No callback runs on either failure. Retry checks
both relations and every signed event against a raw session. As in
`delivery-pressure`, the first positive callback forces a one-byte refusal
then requests cancellation. The first negative callback reverses those
operations. Delivery completes once, with a successful report, clear
session denial and no replay after reset. Destruction returns all credit.

The CUTOFF prepayment and publication bounds are recorded under #2540.
No original work debit occurs inside the prepaid callback loop. A fresh W
there would require an artificial charge from a callback, outside the host
serialization contract in `evaluation_control.h`. Late cancellation remains
legal. The leases cases cover cancellation during RETIRE. Observer cleanup
uses independent funding. Parallel partial submissions stay with #1822.

#### Reproduction

The host work allowances are empirical. `evaluation_work` separately checks
exact capacity costs and one-short region boundaries. Run with the Meson
environment active. Each build runs five focused and 27 regression cases,
including seven isolated growth processes. These native and ASan/UBSan
builds omit TSan.

```sh
CC=gcc meson setup builddir --buildtype=debug -Db_lto=false -Dexamples=false -DmbedTLS=disabled
CC=clang meson setup build-san --buildtype=debug -Db_lto=false -Dexamples=false -DmbedTLS=disabled -Db_sanitize=address,undefined -Db_lundef=false
for d in builddir build-san
do
  meson test -C "$d" -j 8 --timeout-multiplier 4 --logbase policy2542 --print-errorlogs \
    evaluation_join_policy_precedence evaluation_join_host_lifecycle_delivery-retry \
    evaluation_join_host_lifecycle_delivery-pressure evaluation_join_resource_policies \
    evaluation_join_host_policies
  meson test -C "$d" -j 18 --timeout-multiplier 4 --logbase routes2542 --print-errorlogs \
    evaluation_control evaluation_work evaluation_attempt_identity \
    evaluation_observer_error_metadata evaluation_observer_prepare_discard_work \
    controlled_recovery_serial_report \
    evaluation_join_host_lifecycle_recovery evaluation_join_host_lifecycle_private-cap \
    evaluation_join_host_lifecycle_snapshot-retained-overflow 'evaluation_join_cache_*_leases' \
    'evaluation_join_cache_scalar_observed_cap*' evaluation_join_runtime_cache_raw-growth-denied \
    evaluation_join_cache_scalar_observed_index-key1-denied
  for test in stop partial precommit table exact exact-oom denied
  do
    meson test -C "$d" --timeout-multiplier 4 --logbase "growth2542-$test" \
      --print-errorlogs "evaluation_join_hosts_growth-$test"
  done
done
```

#2303 retains integrated resource qualification, including the separate
#2539 work. #2370 owns whole-path Source accounting for #2300.

### E11, E13 and F09 — cold execution admission and registry traversal (#2538)

The controlled STEP and evaluating SNAPSHOT entries check the count of open
loaders before closing sealing. Each successful begin increments once, each
successful finish decrements once, and failed transitions leave it alone.
There is at most one loader per removed resident slot (uint32_t). Even on
EAGAIN reentry, admission uses a fixed set of mode flags, an intern pointer
comparison and one stored verdict. There is no binding or plan walk before
the attempt. Pending loads still return EBUSY and incompatible modes or a
failed final audit return ENOTSUP before any delivery.

The expensive validation belongs to quiescent loading. The plan is immutable,
input_sealed excludes resident mutations and a loading trace cannot execute.
Seal and the last finish refresh the final verdict over the resulting list.
The loading check remains separate so a caller may supply another input
after sealing the right side first. Only the final check requires every
intervening right schema for an empty left with a repeated cold JOIN.
For B bindings, it checks B source declarations and their physical lanes,
and revisits the plan per binding, including the nested rule, key, layout
and schema searches. A cold lookup compares at most B names and a declaration
or resident search at most its table size. Each string comparison ends on
the first mismatch or NUL. This work can grow superlinearly during loading.
Raw sessions retain their live audit.

The following bounds apply to the controlled registry path, with a 256-unit
quantum. Charges precede the indicated work.

- Observed COUNT advances a stratum, relation or operator cursor. ALLOCATE
  and ZERO charge 64 per action. ZERO clears at most 64 bytes in one of six
  arrays and only exposes initialized metadata after the last array. PLAN
  charges 256 for one EDB name reference or plan action. NAMES and LOOKUP
  charge one per cursor action, comparing at most one byte pair, including
  generated prefixes. For T entries, NAMES has T(T+1)/2 candidate pairs.
  Each old slot tries at most five sets of T names, with at most five
  generated prefix bytes per candidate. The delta marker check reads at
  most three bytes. A hole advances one slot. LEASES advances one original
  or drives its controlled reader. REGISTRY handles one image slot at a time.
- SCHEMA retains the #2519 cursor. Each 256-unit action checks one resident
  column or one byte pair of a missing slot against the cold list. For a
  name of length L, at most B(L+1) comparisons include all mismatches and
  terminators. Exhaustion refuses the missing input. A mismatch advances
  the node in that action. No further byte is compared on the same payment.
- Numeric PREFLIGHT folds the leading MAP/FILTER range into its existing
  operator walk. READY pays 128 for initialization and 128 per byte pair
  with the same B(L+1) bound per VARIABLE or JOIN, including a complete
  miss. Pending lookup excludes JOIN setup. Hits and misses survive a return
  at that operator. The held right copy uses immutable binding identity,
  so setup and stack checks take constant work even on repeated JOINs.
  The scan's own RESOLVE charges one per pair, at most 256 per turn.
- The final loading audit also validates the left scan prefix. RESOLVE
  collects its last MAP and FILTER count without a second synchronous
  decode. It prepays one dispatch plus up to 255 MAP or REDUCE lanes,
  retaining a 64-bit lane cursor for the aggregate operand plus group keys.
  Each operator contributes its base cost once. The original checked
  decode allowance is paid in at most 256-unit chunks. DECODE and TYPES
  trace a column backwards through at most 255 earlier operators after
  paying one plus that count. Remaining operators require another turn.
  These bounds exclude downstream expression evaluation, row production
  and allocation growth.

Code and test tree `5d22591630ec91d4c187936ce991229310fbf6ef` on
`da604e123f2a379c77c413fccc80247a0217a6d7` uses the two #2542 build
configurations above. Run in each build directory from the repository root.

```sh
for d in builddir build-san
do
  meson test -C "$d" -j 18 --timeout-multiplier 8 --print-errorlogs \
    evaluation_cold_schema_registry evaluation_cold_snapshot_sources \
    session_cold_relation evaluation_join_policy_precedence \
    evaluation_join_host_lifecycle_delivery-retry controlled_recovery_serial_report
done
```

All six passed in each configuration. The extended schema test interrupts
STEP on a mismatch and evaluating SNAPSHOT on the matching terminator,
then resets and retries. Eight names share 80 bytes. Both orders yield
8 matches, 28 mismatches and 2,924 READY comparisons (8×82 + 28×81).
It checks precommit silence, unchanged credits, no spurious budget denial
and the raw session's relation-qualified hash of 36 delivered rows.
An edited prefix widens a MAP to 1,024 lanes and adds 256 identity MAPs.
It cancels after 510 lanes, retries through four partial slices and checks
the exact decode allowance, two resumed type traces and output parity.
Two simultaneous loaders exercise duplicate finish and EBUSY through the
penultimate finish. The same test covers repeated JOIN results, empty-left
schema parity and missing intervening inputs via seal and load. The serial
report and #2542 regressions check denial attribution and committed delivery
including signed events. Cold mode excludes delta callbacks. These are
session regressions, with no new exact or one-short primitive thresholds.

#2303 retains integration, #2539 covers growth and #2370 owns whole-path
Source accounting for #2300.

### E11, E13 and F09 — serial allocation preparation and capacity (#2539)

Audited the controlled single-worker routes on
`fd9b35fc14ea559b3e66c46b06746278bde63f2c`. The bounds below cover engine
work around the allocator. They do not bound allocator latency. Each debit
precedes its slice. At the 256-unit quantum the largest in-flight slice is
one paid chunk. A refused debit admits no bytes or cells of the next chunk.
An already acquired private prefix can outlive the issuing attempt until
maintenance releases it. The original attempt keeps its consumed work.

#### Capacity and ownership by route

* In `relation.c`, `wl_columnar_relation_reserve_capacity_retained` checks
  shape, ownership, aliases and generation headroom. It pays one per existing
  column, including at exact capacity. For width W and requested rows C the
  incoming grid costs W pointer slots plus W×C int64 cells and, when present,
  C timestamps. The live footprint also accounts for scratch, merge and
  backup grids and backup timestamps. The grid and shape helpers check
  uint64 products and sums. Lane, pointer-table and timestamp lengths must
  fit size_t. Ledger deltas are checked before admission. Scratch survives
  unchanged and is counted once. Peak credit is the original aggregate plus
  the entire incoming allocation, even if only the table succeeds.
* The retained path pays 40 before growth admission. The attempt-specific
  governor in `memory_governor.c` pays 74 for entry, 54 for claim, 84 per
  admission round and 29 for publication. A round can attempt one strong
  CAS, including a same-value CAS to confirm overflow. Contention requires
  another payment. A denied limit and overflow both skip publication.
  The growth token holds the old ownership and incoming credit separately.
  One unit buys each table, lane or timestamp allocation. Each copy pays
  for at most 256 cells, or 51 five-field timestamps (255 units). Timestamp
  tail zeroing uses the same 51-row limit. Publication costs 4, the commit
  wrapper 11 and pinned prepare plus finish 228 (184 + 44). The successful
  cutoff swaps storage once and leaves the view generation unchanged.
  On error the original grid remains live. The retirement receipt owns
  exactly the initialized prefix and the refund, or the displaced image and
  downsize after commit. A different control pays 192 per lane, table,
  timestamp buffer or credit transition. The 191/192 boundary is exercised
  by `test_retained_capacity`.
* In `join_pipeline.c` host and stage zeroing pay per byte up to 256.
  The GROW phase uses the widened sum and clamped doubling described in
  the #2303 exact-growth section above. Only a denied larger probe with
  no retirement target can retry at the smaller required size. A real
  denial sets the relation bit and returns ENOMEM to the host, which maps
  it to ENOSPC. The replacement probe restores the prior thread-local bit
  and clears the speculative private bit. Allocator ENOMEM, overflow,
  cancellation and debt never enter this fallback. Index admission and
  private fallback retain the #2540 bounds above, including 128 per
  arrangement image action and the separate raw pending-denial contract.
* The operator row writer in `relation.c` rejects a wrapped doubling, full
  row counter, exhausted generation or mismatched timestamp capacity before
  staging. It widens per-lane and table sizes, checks products, aggregate
  sums and size_t limits, and admits the replacement before allocating.
  ROW allocation costs 32 per buffer. The operator byte copier pays 183
  per at most eight bytes. Candidate stamping checks capacity times stamp
  size and spare credit range, then uses the same copier for zero-fill.
  Attempt constructor byte copies and fills pay 224 per at most 16 bytes.
  The separate plain controlled constructor pays per byte up to 256.
  The existing row stop, resource, auxiliary-peer and denial-precedence
  tests in `evaluation_work` exercise these writer boundaries.
* Seed restore and append double at most once per phase, rejecting capacity
  above UINT32_MAX/2 before doubling. The seed reserve and compact machines
  in `relation.c` pay 256 per step, processing one arithmetic component,
  table slot, allocation or at most eight copied or cleared bytes. They
  check the old and incoming grids, timestamps, final scratch and aggregate
  before handoff. An empty grid can take fresh credit. A live grid holds
  replacement credit. Mandatory reserve denial returns ENOSPC. Optional
  compaction can keep the old image on denial, overflow of admission or
  allocation failure. Cleanup precedes refund and can resume. The compact
  test compares these decisions with raw compaction, including failed
  rollback. The physical resource sweep covers restore and append denial.
* Fixed workspaces have no general growth retry. Managed merge in `merge.c`
  checks the widened row sum before building the replacement and scratch
  at that capacity (minimum one). REDUCE in `ops.c` widens the doubled
  target, charges 128 per checked power-of-two step, checks slot, group
  and lane products against size_t and pays 192 per scratch dispatch.
  Cold scan sizes row pairs, indices and predicates with checked products
  and sums after the #2538 prefix walk. LFTJ in `lftj.c` checks input
  cells and scratch work and prepays at most 256 units per turn before
  allocating the row and input arrays. Observer and registry preparation
  use the #2542 and #2538 transaction boundaries above.
* A source search under `wirelog/` finds no production caller of
  `col_join_batch_runner_start`, `wl_columnar_relation_append_all_controlled`
  or `wl_columnar_relation_append_growth_attempt_begin`. The runner calls
  the synchronous capacity wrapper. Its inline lane cleanup and the
  standalone append cleanup do not establish session retirement bounds.
  The controlled JOIN host passes a retirement receipt on both probes.

#### Independent witnesses

`evaluation_work/test_retained_capacity_slices` grows three columns from
257 live rows to 360 with timestamps. The exact uncontended debit is
3 + 40 + 241 + 1 + 3×(1 + 257) + 1 + 5×360 + 4 + 11 + 228 = 3,103.
One short stops before the indivisible 228-unit payment. The test also
stops between cell blocks, timestamp blocks and zero-fill blocks, and
fails allocations three and five. It checks the original pointers and
contents before retirement, aggregate credit while physical debt exists,
the full original snapshot after refund and successful exact retry.
A one-byte budget deficit and a peer pushing the next total one past
UINT64_MAX distinguish denial from overflow without calling the allocator.

The seven 257-column JOIN histories use a host watchdog, not the primitive
cost formula. The first retirement checkpoint verifies old storage on
failure or compares every copied column against the displaced table on
success. Both paths check the pending bit and view generation. A stopped
or failed STEP exposes no output rows or callbacks. Retry produces all
78 distinct relation-qualified positive deltas exactly once. The
delivery-retry witness covers the committed cutoff and negative events.

Test tree `b1e3029c87f5adcc297b859fa6397ece3ec133f6` uses the GCC debug
and Clang ASan/UBSan setups in #2542. Reproduce from the repository root
with Bash. Each configuration runs eight focused cases, sixteen broader
regressions and seven isolated growth histories.

```bash
for d in builddir build-san
do
  meson test -C "$d" -j16 --timeout-multiplier 8 --logbase focus2539 --print-errorlogs \
   evaluation_work memory_governor memory_admission_relation memory_admission_join \
   evaluation_seed_physical_resource evaluation_seed_private_compact \
   evaluation_seed_hosts_governor-denials evaluation_seed_hosts_compact-recompute
  meson test -C "$d" -j16 --timeout-multiplier 8 --logbase broad2539 --print-errorlogs \
   relation_mutation_set memory_admission_delta evaluation_control evaluation_attempt_identity \
   evaluation_join_policy_precedence evaluation_join_resource_policies \
   evaluation_join_host_lifecycle_delivery-retry evaluation_lftj_hosts_admission \
   evaluation_join_probes_allocations{0,1,2} evaluation_cold_schema_registry \
   evaluation_join_runtime_cache_raw-growth-{denied,heads-nomem,next-nomem} \
   controlled_recovery_serial_report
  for t in stop partial precommit table exact exact-oom denied
  do
    meson test -C "$d" --timeout-multiplier 8 --logbase "growth2539-$t" \
      --print-errorlogs "evaluation_join_hosts_growth-$t"
  done
done
```

#2303 retains integrated qualification. #2370 owns whole-path Source
accounting for #2300. Registry traversal and final destruction are covered
separately by #2538 and #2541.

### E11, E13 and F09 — successive evaluating SNAPSHOT failures (#2303)

`evaluation_cold_snapshot_recovery` exercises the A2 → D3 → D2 path in
one W=1 session per history. The program joins cold c with resident r
and projects q into an independent second head. Both heads start empty.
For each of SEAL and LOAD, cross cancellation and work exhaustion at
the first JOIN checkpoint with full governor pressure on a **separate**
attempt, in both orders. The pressure attempt must return ENOSPC before
JOIN. Only that attempt may report a budget denial. The JOIN stop must
reach both the scan and the requested hook. This tests isolation across
resets. The ten within-attempt policy pairs remain with #2542.

Each failure delivers nothing, leaves both heads empty, retains the registry
base and count, clears the active attempt and all cleanup receipt slots,
and restores the measured reservation after pressure removal. STEP must
return EBUSY before reset. The third SNAPSHOT compares a name, width and
tuple digest plus delivery count with the uncontrolled session. Both
nonempty head images (types and sorted tuples) must match individually,
including after a quiet STEP. Checked destruction and teardown return the
governor to zero. This is a host regression, with no inferred exact work
threshold or claim about replacing an existing nonempty image.

In `wirelog/columnar/session.c`, `col_session_snapshot_controlled` clears
the evaluating denial report on entry and retains retry state on failure.
The private evaluation uses the #2538 scan and #2540 JOIN bounds above.
In `wl_session_snapshot_prepare`, the initial charge is 256. Counting
charges one per stratum and relation. Metadata initialization prepays at
most 128 bytes per chunk. Lookup charges 32 per entry, one per registry
slot and one per compared byte pair. A stop can leave the current paid
chunk unfinished. The initialized prefix bounds mandatory source cleanup
to at most one check per entered entry, with release only for live sources.
Checked cell accumulation and byte sizing precede value allocation.
Each row prepays eight units for dispatch before controlled scalar gather.
After cutoff the callback batch is finite by entry and row counts.
Callback duration and individual allocator calls are external boundaries.
`wl_session_snapshot_free` frees storage before rolling back its credit.

Representative companion checks on the same code tree:

| Routes in #2293 | Checks |
| --- | --- |
| A1/A2 | `controlled_recovery_serial_report`, `evaluation_snapshot_cutoff` |
| B1/B2 | `evaluation_recursive_nonlinear_recovery`, `evaluation_differential_generated-mutations` |
| C1/C2 | `evaluation_join_host_lifecycle_delivery-retry` (signed delivery), `evaluation_lftj_hosts_admission` |
| D1/D2/D3 | `evaluation_expression_bytes`, `evaluation_join_policy_precedence`, `evaluation_cold_schema_registry` |
| Shared ownership | `evaluation_source_bank`, `evaluation_physical_retirement`, `evaluation_join_resource_policies` |

On base `09e26099fdd5d88904af15cd204e63478b177938`, test tree
`4b641c0562f0aabdf192e70c3d1a6436bec23786` before this ledger update,
33 checks passed in each Linux debug build (GCC and Clang ASan/UBSan).
Replay the new history with
`meson test -C builddir evaluation_cold_snapshot_recovery --print-errorlogs`.
Final #2303 acceptance still needs #2539 growth on the integrated tree
and #2300 whole-path Source evidence from #2370.
