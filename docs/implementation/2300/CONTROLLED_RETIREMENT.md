# Controlled parent retirement (#2368)

This inventory covers disposal by the session parent. Counts are upper
bounds in admitted calls or actions, not elapsed time. Each rejected attempt
adds its actual paid work. There is no fairness assumption about a competing
thread and no bound on the number of times a caller may choose to retry.
The formulas below use mathematical integers and are never allocation sizes.

## From parent selection through report consumption

In `wirelog/columnar/session.c`, one invocation of
`wl_columnar_session_observed_observer_resources` selects at most one
REGISTER, resource call, FINISH or RELEASE, or consumes the already selected
result. The selected path returns without falling through to the next
selection. The readers-only barrier can interleave a relation retirement
but keeps the observer journal. A finished transaction is descriptive only.

The outer observed drive visits at most 64 actions per invocation.
A newly dispatched retirement yields to its caller. Rollback visits one
claim at a time. Count every presentation of a pending packet, including
an unsuccessful one, against the caller that presents it.

For each selected MAIN packet the following bounds include the caller.

1. `main_action` authenticates the actor and tuple. A matching READY consumes
   once and returns. An unrelated READY with live ledger debt cannot be
   dropped. An inactive differential cannot steal a sibling's result. New
   selection stores a fixed tuple. It rejects a missing or unretained
   terminal financier. No observer action allocates one. The prepared
   parent or observed transaction acquires MAIN before use.
2. EMPTY settles the initial grant before AVAILABLE. An AVAILABLE packet
   checks the native tuple before rebegin and again in `main_execute`.
   There is at most one native dispatch, on one grant of at most 256 work.
   Rebegin uses the retained allocation, or CLOSE wakes its parked grant.
   The action saves its result before the immediate report dispatch.
   No cursor loop runs inside selection, execution or report dispatch.
3. `main_dispatch_body` selects one settlement at a time. Its live-ledger
   READY path changes to AVAILABLE before calling back into `main_action`.
   That action changes to REPORT before its nested dispatch. Thus this
   re-entry cannot take the READY branch twice. A scheduled Source result
   returns immediately. `financier_settle` takes pending outer/metadata
   delivery or selects one metadata role. An unavailable role defers one
   recipe. The next presentation resumes that role, never the native effect.
4. For a retained grant FINISH, REPORT and OBSERVED are at most three
   financial actions. Terminal release additionally has DETACH, RELEASE and
   CONSUME. For a successful packet allow one wake/rebegin, one native
   action, three retained finance actions, one outer acknowledgment and one
   READY consumption. Count the initial settlement separately and allow a
   wake confirmation on a stopped wake. For each deferred presentation add
   one dispatch, at most one metadata action, one delivery and one defer.
   An interrupted action that already advanced phase uses its saved phase
   on retry. The ledger capture occurs at most once before outer ACK. The
   single merge acknowledgment suffix consumes a pending report only.
   Neither suffix opens another grant.
5. Source validation, READY progress, financial role delivery and return
   are the handoffs to `wirelog/session.c`. The retained grant, Source
   metadata and Original are separate accounts. The native bound above
   cannot be used to pay a Source action. #2370 owns containing issuance,
   activation and correlated accounting. #2369 owns the running child.

## Observer and checked CLOSE

In `eval_delta.c` the main-owned wrappers prove one permit each. OBSERVE
takes at most one reader barrier and STEP rechecks its quote. REGISTER,
BEGIN, OBSERVE, FINISH, ACK and RELEASE cost 128 each. STEP uses its phase
quote or delegated reader, hold or GC debit. A scan consumes one unit per
entry. The quote is not an additional debit on self-charging phases.

Let N be the bound entry count, G the selected GC generation's entry count
(zero without a scan), and A the number of resource ACK packets. Here `resource` denotes
`wl_columnar_eval_delta_observer_resource_t`.

    A = 2 + ceil((sizeof(resource) - offsetof(resource, index)) / 16)
    successful resource STEPs <= 64 + 6 N + G
    MAIN observer actions <= 5 + A + 2 (64 + 6 N + G)

ACK enters CLEAR once, clears at most 16 bytes per packet and invalidates
the inert header separately. Per entry allow two reader gate releases
plus advancement, CURRENT, ROWS and NAME. The constant covers all 21
phase exits from BUILD_READER through GC, up to four extra turns per
BUILD, PREPARE and STREAM reader, three extra turns for each of four
credits, three hold transitions and eight GC transitions outside SCAN.
The formula allows an OBSERVE per STEP and a final OBSERVE, plus REGISTER,
BEGIN, FINISH and RELEASE. Partial ownership skips phases. Add one action
per refused call and one extra OBSERVE per invalidated quote.

Prepared CLOSE adds at most N + 9 validation packets. Count BEGIN, HEADER,
N entry checks and their end transition, optional PREPARE, STREAM, three
credit checks and LEASE_PUBLISH. Each costs 256 on the retained grant.
Each turn of `close_drive` handles a selected action, its continuation,
a new selection or terminal settlement. A lost reader, credit, hold or GC
CAS with unchanged cursor returns custody after report consumption on
checked CLOSE. A financial refusal or an unchanged progress counter also
exits. Thus repeated contention cannot extend a checked call indefinitely.
For fallback CLOSE without a retained MAIN, the pre-existing Snapshot END
reserve pays a wake and settlement per BEGIN, STEP, reader barrier, FINISH
or ACK. A pending settlement resumes without running the action twice.
The synchronous void fallback retries contention and requires eventual
progress. It has no unconditional wall-time or retry-count bound.

## Scalar and differential owners

The scalar selection is fixed work per owner. Even the recursive alias
mapper checks at most nine slots. Let C be the column count and B the
ceiling of the scalar receipt size divided by 64. For one successful scalar
retirement use this conservative action inventory.

- Initializer BEGIN, B zeroes, four token initializations, BIND and RESET
  take B + 7 calls. Preparation checks two writer gates, four tokens,
  at most C column headers, C column advances, C(C-1)/2 earlier-column
  comparisons and at most C inline arities. Allow 16 more transitions for
  fixed header, payload, readiness and commit. Original claims remain
  reversible up to publication. The cutoff charges for both registry
  passes before publishing and retiring committed originals.
- Four detachments and governor transfer precede at most C column frees
  and C schema children. Allow 16 more transitions for phase changes,
  schema and storage arrays, inline map, timestamps, terminal gate and
  header free. Phase 13 uses the embedded managed receipt. It consumes the
  terminal writers, finishes four tokens (prepare, credit and ACK for each)
  and releases the governor. Allow 20 transitions for this tail. Scalar
  CLEAR takes B chunks and a final unregister. Allow two additional actions
  for recursive metadata and alias clearing. Each owner contributes at most
  `2 B + 6 C + C(C-1)/2 + 80` successful actions plus ledger work.
- Phase 11 detaches the scalar owner, progress and MAIN targets on
  header free, including on a refusing footer. Staging already removed
  the registry entry at commit. A recursive owner records five alias
  bits before free and clears those slots without comparing stale values.
  The partial managed builder detaches on FREE_DESCRIPTOR. Each receipt
  retains its credit tail. Parent and slot identity survive through READY. A borrowed IDB binding is no longer a source after child ACK and
  may persist until rebind or teardown. It is never the disposal owner.
  Round retirement holds one selected slot at a time. Sum the bound over
  the actual previous, frontier, next frontier, snapshot and append deltas,
  then the private EDB entries and unpublished heads. For abort allow one
  extra cancel and clear sequence per outstanding reversible claim.
- In `arrangement.c`, differential cleanup visits each registry entry once
  with at most four outer transitions, plus its selected retirement.
  Allow one additional in-flight builder. Per retired arrangement allow
  SNAPSHOT, four frees, a credit preparation and return, governor release
  and ACK. The array and slot tails have two frees, two credit sequences
  and one final ACK. Add at most two trim steps (CLAIM and CREDIT).
  Physical removal precedes credit. The two tail ledger sites and each
  retired index ledger use the same journal rule below.
- For each scalar or differential ledger description allow DESCRIBE,
  COMMIT, report capture and paid observation/consume. A refused COMMIT
  that consumed its description adds one acknowledgment and a fresh
  description before retry. A refused round preserves the initial 166
  debit. Capture is before rebegin. No retry refunds the consumed grant.
  For MERGE_ACK the count per merge is BEGIN plus one action per retirement,
  one per token, one per token atomic and the sum of rounded-up 64-byte
  gaps around those atomics. Each costs 256. The report suffix consumes
  its own pending action after settlement and cannot run a second clear.

## Shared cleanup intersections

The following are source inventories of one drained clear, excluding test
hooks. `relation.c` checks three arguments and one chunk range, computes
end and begin, writes at most eight eight-byte units, sets done and updates
the byte cursor. The size guard in `internal.h` limits B to UINT8_MAX.
Every branch below charges 256 before that one chunk. A refused charge
moves no cursor. The last chunk clears the identity and resets the cursor.

| Caller | Selection before the chunk | Suffix after the chunk |
|---|---|---|
| `join_batch.c` prepare abort | One thread and active-generation check, busy guard, drained and producer selection, one initializer check | Clear three retirement latches on completion, return and release busy. No producer destroy or credit in that call. |
| `lftj.c` attempt release | STEP or abort dispatch, inactive writer and writer-drain checks, semantic error and output ownership selection | Clear three retirement latches on completion and return. Writer drain and output transition have separate calls. |
| `join_pipeline.c` host retire | Select shape, transformed or retiring output, check initializer and bound entry/direction | Clear three latches, direction and entry, set done. Shape updates one retiring flag. TRANSFORM_RETIRE can also clear pending and schema exchange and select one next phase. |
| `eval_stack.c` scalar owners | The existing scalar action inventory allows 87 fixed units | One chunk adds at most eight units. |

For the first three rows the drained branch has no row, column, token or
stage iteration. Counting the fixed selection, helper and suffix separately
allows 128 scalar operations for the caller (up to 32 field tests with a
load, comparison and branch each, plus 32 assignments and returns), 32
for the chunk arithmetic, argument checks and cursor updates and eight for
the zeroed words. This inventory is local to the clear paths. It does not
assign the enclosing operator's own work to this grant.

## Executable checks

The following Meson selectors exercise the boundaries on real sessions.

- `evaluation_private_main_stops` covers roles 1 through 6. The staging,
  original, round and recursive alias histories cancel two grants before
  charge, cancel inside the free footer and leave one unit spent on each
  of two refused CLEAR attempts. Private EDB and IDB histories exercise
  127 of 128, final slot restoration and exact ACK generations with
  cancellation and external END. The retry compares signed reference
  events and checks no replay.
- `evaluation_diff_main_stops`, `evaluation_merge_ack_main_stops` and
  `evaluation_committed_observer_main_stops` distinguish private stops
  from user cancellation on the Original. The merge preserves the previous
  path before cutoff. Post-cutoff differential and observer cancellation
  preserves delivery, action history, Original consumption and the ledger.
  The observer test derives the ACK count from the actual resource layout.
- `evaluation_observer_prepare_discard_work` loses two consecutive credit
  CASes on the same retained token. `evaluation_prepared_close_validation`,
  `evaluation_observer_fallback_close` and
  `evaluation_observer_resources_abort_close` cover retained and fallback
  ownership. Idle fixtures compare to creation at the destroy seal.
  A populated differential registry is checked later, after backend index
  and lease release and before relation destruction. The final governor
  balance is checked after program and plan release.
- `evaluation_recursive_int64_map`, `evaluation_seed_hosts_retirement` and
  `evaluation_observer_error_metadata` retain the denial, error and result
  distinctions. `join_batch_controlled_setup`, `evaluation_numeric_plan`
  and `evaluation_join_hosts_funding` exercise the chunk cursors.
