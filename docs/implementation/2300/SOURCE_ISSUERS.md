# Source issuance and handoff inventory (#2370)

The census includes the session ACK observer. The units below are call
sites and branches, not unique controllers. An operation can use more
than one. These inventories overlap. Adding their sizes does not yield
a path length. They do not certify optimized caller cost or carry.

## Reproducing the physical census and retained payment windows

On a Linux Clang build with tests enabled, run
`meson test -C builddir ci_k3_issuers ci_k3_msvc_c11_toolset`.
[The census](../../../scripts/ci/check-k3-issuers.py) uses the Meson
compilation database to check direct BEGIN references in the production
library. Eight BANK callers and attached birth, three columnar callers
and two session callers make 14. Forwarding through begin_record and
fused starts are separate. In evaluation_control.c the compiler sees 13
activations with zero initialization, 12 deactivations and three positive
store sites. The two direct 10 stores bypass charge_locked. The hooked
build must contain the same physical stores plus matching receipt calls
on the same expressions in the same functions. The test-only counter
seed is excluded. This is a lexical check of direct operations. It cannot
establish control-flow dominance or count dynamic generations.

The normal provider command runs the [payment checker](../../../scripts/ci/check-k3-receipts.py)
on the four prepared session logs. Each positive store first matches its
live receipt's owner, allocation, attempt, limit and accumulated debit.
The issue ordinal survives slot compaction and distinguishes successive
BANK uses of attempt one. The trace records scalar values under the lock.
The test reads them after settlement. It rejects a window that no longer
fits in the ring. The first window starts six stores before the request
cut, at BOOT248. Each subsequent window starts at the preceding end,
including payments before the next BOOT. A missing window fails the run.

Each route supplies 33 windows. Generation exhaustion contributes six
including the predispatch retry and a combined private and emergency
exhaustion. The two private refusals contribute
one each. The retained launch contributes thirteen ADVANCE calls with
twelve intervening STATUS calls on distinct payers. STATUS shares the
prefix through private 40, then uses private 96, two HOST384 debits,
157, 80, 72 and 176. The 135 floor in
[K3 frame accounting](K3_FRAME_ACCOUNTING.md#outstanding-accepted-work)
leaves 96, 157, 102, 72 and 176 after those private stores. Both BODY
tariffs stay in the grant report and supply no additional floor.

For the conditional carry calculation use the [BOOT and retry floors](#stopped-consumption-and-the-next-ordinary-child-attempt).
Collapse the 33,153 nonnegative Source and Native splits of at most 256
to their totals before applying each disjoint floor once. For an emergency
debit count 92 from the independent BEGIN and 80 through its accepted
store. Between consecutive emergency debits count another 52 from two
lock and unlock pairs in settlement and owned report retrieval. Use only
172 for the last 176 when an intervening generic 10 is possible. The
one-short fixture's 256, 256 and 4 are verified setup inputs and give
no production credit.

When the first generation exhausts, 204 after private 140 becomes 256
at reserve 224. STEP executes at least ten more scalar units before the
next generic 10. Count the owned report lookup alone, including control,
owner and expected-ID tests, the mutex call front, and the active and
generation checks. These operations occur after 224 and before the
next BOOT prefix. The residual stays at most 256. Snapshot omits the
generic 10. At the second or third exhaustion, 128 or 102 before the
emergency debit leaves 224, covered before the next reserve 157 or 72.
No branch receives a refund for FINISH or for unused capacity.

The incoming bound remains a premise. These windows establish neither
the prefix before BOOT nor scalar spacing on the entire public call.
The physical census and the selected observations do not enumerate all
feasible issuer and finisher pairs.

## Lexical finance in the columnar backend

There are ten direct `wl_session_source_finance_start*` call sites in
`wirelog/columnar/session.c`. The checked and checked-early wrappers
exist but have no direct production call in that file. The ordinary
wrapper's call to start_observed in `wirelog/session.c` is forwarding.
Check the first column against the function containing each call.

| Caller | Birth or continuation | Obligation |
| --- | --- | --- |
| col_controlled_step_host_action | String pair uses early. Otherwise observed selects the ordinary parent when the refusal output is supplied, or the lexical constructor when absent. | Keep the observer separate from the Native grant. A parked body and the K3 recovery reserve transfer an existing attachment and rebegin instead. |
| col_controlled_step_finish_mode | 240 | Both rebegin sites in finish_inner operate on that lexical record. |
| unary_forward_consume and join_forward_consume | 2304 each | Distinguish forwarding from terminal retirement and release. Neither limit is a per-action price. |
| seed_maintenance_recover and seed_host_close | 240 each | The explicit generation finish clears the active owner before rebegin or detach. |
| join_cleanup_dispatch and unary_cleanup_dispatch | Per-dispatch limit | Three rebegin sites each. Constructor refusal returns through the parent footer. |
| col_session_snapshot_controlled | 240 | Four rebegin sites. The snapshot observer does not acquire the Original's right to publish. |

The remaining columnar rebegin calls are in join_birth_register,
body_source_return_phase, host_action_financed_body, body_financier_resume
and k3_recovery_body_begin (one each), plus two in
`eval_serial.c` framed_relation_internal and one in `eval_stack.c`
cleanup_receipt_host_internal. This gives 22 calls including the rows
above. The held LATE call adds one more reference via rebegin_held.
Both functions share the same physical BEGIN. Rebegin advances an attached control. Fresh birth can return
attempt one again. Retain the control identity, owner and generation
together. A successful charge advances the lexical total once. A
refusal, FINISH and unused capacity never reduce work already consumed.

## Session BANK

Count the sixteen direct `wl_evaluation_control_source_bank_run_*`
expressions in `wirelog/session.c` separately from metadata entry.
These are alternatives, including early constructors and terminal paths.

| Sites (session function suffixes) | Calls | BANK route |
| --- | ---: | --- |
| metadata_immediate_recipe, step_metadata_execute_recipe | 2 | metadata_recipe |
| metadata_immediate, step_metadata_execute | 2 | metadata |
| run, footer, admission_retire_sources, gate_read_locked | 4 | lexical |
| run_birth, join_birth | 2 | lexical_constructor_loan, financed_constructor |
| run_birth_early | 2 | status_constructor or lexical_constructor_early |
| run_pair, finance_close_then_final_metadata | 2 | lexical_pair, lexical_pair_final |
| final_metadata, finance_close_early_owned | 2 | lexical_final, lexical_close_early |

The four direct metadata_enter_issued sites are the inline role in
metadata_role_owned_mode and ROLE, BIND and TAKE in operation_begin_step.
The first also admits CLOSE or an observed Original. ROLE and BIND can
instead use an observed Original or attach a retained ticket. TAKE can
adopt an issued observation. In `evaluation_control.c`, operation_observe_owned
also enters issued metadata. The test rejection driver is excluded.
A parked READY attaches to the existing issuance. An ordinary C1 entry
uses observation_open. The own-control footer and the CLOSE lane must
not be counted as two observations of the same control.

An OPEN result provides live context. The claim, bind or continuation
must settle that context or transfer it before the activation returns.
ROLE, BIND, TAKE and the parked-subject branch have distinct refusal
returns. On the READY path, staging the report, parking it and consuming
it through finish_issued_ready are separate edges. A rejected claim does
not grant authority to release another actor's slot. The fixed OPERATION
lane can publish attempt 1 repeatedly. The linked context, lane and
issuance occurrence distinguish those reports.

## Stopped generic observation to a private ACK

The session attaches the reserve to its own permanent slot before use.
The real final receipt arms a generic observation. The BANK consumes the
arm once. On a stop it attempts one private BEGIN before publishing the
BANK report. Store the stop even if that BEGIN refuses. Success records
the private ID. The stopped BANK cannot fund any subsequent action.

| State at rest | Next owner and effect |
| --- | --- |
| No saved stop | No ACK reserve handoff. A parked live observation still belongs to its linked context. |
| Saved stop, no ID | The actor retains a request only. A fresh public STEP by that actor can retry BEGIN once under admission exclusion. Foreign entry returns EBUSY. Terminal release clears the request without FINISH. |
| Saved stop and ID | Sample the private generation. The matching action takes its ID for one payment of 224 or terminal cleanup settles the zero-only generation. |
| In flight after take | Admission excludes another STEP. The consuming action finishes the generation, acknowledges completion or requests a new generation for remaining mandatory work. |

At the original BANK settlement the stop store is the same field write
as for success. The refused branch skips ID publication and both private
samples. A parked tick or failed move may already retry the reserve once
on the call that first sees a stop. If that also fails, the request survives return.
At reentry with no ID, check the parked actor, closing and exclusive
attempt, validate the parked request and stopped code and make at most
one BEGIN. Failure returns its protocol after the checked unlock, with
no backend dispatch. There is no loop on persistent exhaustion. A retry
that succeeds polls that exact ID before continuing. The normal success
intervals appear in [K3 return](K3_SOURCE_RETURN.md). The failed branch
has no successful Source cut. Its outstanding whole-call accounting must
include the public refusal and any inherited carry.

- `evaluation_source_bank` holds a real private generation with 17 units
  consumed or exhausts the generation counter. Both freeze the cancelled
  BANK report at 10 without adopting another generation or inventing one.
- `evaluation_materialized_selectors_root-ack-stop-refusal` refuses four
  BEGINs on an observed K3 STEP. Its `-in`, `-late`, `-tls` and `-entry` variants
  stop on reentry, after transfer under the gate, just before dispatch
  with the thread-local scope installed and at the first backend check
  before semantic work. A refused transfer restores
  admission and any installed scope before returning. At least two
  public retries each consume one injected refusal. A foreign actor consumes none. The test checks the
  224 payment, the previous public image, cancellation and healthy retry.
  Existing early, outgoing, resumed and turnover cases exercise the normal
  handoff and the separate Original.
- `evaluation_source_finance` checks copied payment refusal, the unsigned
  work domain, fresh slot reuse, over-limit refusal and frozen reports.

Open certification includes optimized containing callers and actor layouts,
nonempty C1 forwarding and cleanup, retained launch carry, unary BEGIN and
its commit and delta publication contracts. The inventory gives no credit
for a default-off path, an unused reservation or a failed observation.

### Live automatic transport before key validation

There are five prefix samples A through E followed by the fifteen
numbered samples below on a successful live non-REDUCE action. Only
the explicit attached support may be sampled. Its owner keeps the
allocation alive. Frame authentication, exclusion of the Original and
retained launch, and the pending-action check precede A. Replay and REDUCE retain the general geometry checks. A session ACK uses
its own live observer for the same checks as the automatic action.

A precedes the embedded-owner checks. B precedes the request range,
C is inside that range and D follows it. Only then may the driver
load the reply pointer. E is inside the reply range. Each range
keeps the retirement progress and both recursive progress calls of
the general path. Requiring the target and optional prepared pointer
to name the embedded receipt, and both numeric owners to name the
child, makes the complete allocation sufficient for each check.

Apply the 76 endpoint allowance below to healthy supports with no
active recursive verdict, retirement lease or REDUCE cleanup. Count
each recursive progress call at up to 44 (call and frame check 7,
identity comparison 10, inner call with two fields 12, TLS lookup,
null branch and returns 15). Allow 40 for frame progress including
the session argument, TLS scope, session, lease and cleanup guards.
These figures cover scalar C on the inactive branches only.

| Interval | Interior caps | With endpoints |
| --- | --- | ---: |
| A–B | Target and two numeric comparisons 24, optional prepared comparison 12, decisions 12 | 124 |
| B–C and D–E | Range call and arguments 12, frame progress 40, null and wrap guards 14, recursive progress 44 | 186 |
| C–D | Recursive progress 44, disjointness 26, result selection, return and caller check 12 | 158 |
| E–1 | Same 82, transport disjointness and branch 32, reply, funding and id checks 32 | 222 |

The serial fixture also rejects null, wrapping and embedded transport
addresses and a reply overlapping its request. The new observations
charge zero. They add no positive work credit. The interval from the
journal through actor authentication to A still requires its own proof.

### Automatic initializer receipt validation

Use the evaluated scalar C convention in
[STRING_SOURCE_CARRY](../2299/STRING_SOURCE_CARRY.md#expanded-upper-counts).
On a successful live action outside REDUCE, the former interval between
the launch report and the end of key validation exceeded 256 even without
counting the registered owner lookup. The slot, frame index and framed
receipt each call `wl_columnar_eval_cleanup_receipt_key_equal_observed`.
Each costs at least 77 on equality. Five nonzero field loads cost 15,
five comparisons of two fields cost 35, seven negations cost 7 and
six OR plus four AND operations with their short-circuit decisions cost
20. The framed session, receipt, epoch, attempt and operation comparisons
add another 35. This gives **3 × 77 + 35 = 266** before wrapper costs.

The live grant now samples after the slot, index and framed checks. The
existing sample after registered lookup remains. The serial fixture
injects cancellation at each of the twenty samples on a fresh grant, checks
zero support and Original debit, and retries the same retained launch.
Inspection and replay have no live grant. Session ACK uses a separate
observer after support FINISH.

A separate lower bound concerns positive work before a successful
256-unit support debit. Count only these disjoint comparisons once.

| Successful validation in the same action | Units |
| --- | ---: |
| Four groups of five field pairs above | 140 |
| Request and context operation, id, identity, bindings, capture flag, output and fallback | 49 |
| Previous funding, id and protocol against locals | 15 |
| Numeric cursor, end and binding checks against the automatic owner | 21 |
| Owner and initializer session, control, attempt, plan, cursor and phase | 42 |
| Total | 267 |

For incoming residual R at most 256 before these comparisons, with no
intervening charge or other assignment of this work, the residual at that
debit is max(0, R − 267) + 256 = 256. No sample, refusal, platform call,
unused reservation or ACK contributes credit. This local recurrence gives
no entry bound or Original credit. The split removes the known overlong
sequence. The following calculation covers one resulting gap.

### Registered owner veto between live samples eight and nine

The slot is already RESERVED or PREPARED and matches all five key fields.
The indexed frame and framed request also match. Between that proof and
the veto, the exclusive owner runs no mutating callback. The live samples
can return early on cancellation. No other thread may change the slot.
Consequently a matching registered index requires no second slot read.
An unequal index vetoes exactly the same full key, including when the
registered index is out of range. Dual ownership is invalid even for an
unindexed JOIN. An unindexed JOIN alone imposes no restriction. This rule
cannot authorize a lookup. Other readers still validate the registered
slot and keep their Source observations.

For a successful live interval outside REDUCE, count from the issuing
support's cancellation RMW in the last key sample through entry to the
next cancellation RMW. The scalar convention above excludes the atomic
interior and test hooks. The bounds include both C atomic and MSVC
Interlocked argument fronts, with extra room for casts.

| Segment | Upper | Terms |
| --- | ---: | --- |
| Exit sample eight | 12 | Negate and branch, return zero, wrapper return, bind and test rc |
| Call and step | 20 | Target and call, two frame fields and key, step load and store, null branch |
| Select registration | 24 | Up to three nested fields with branches and negations |
| Compare index and enter equality | 20 | Nested field, index, comparison, OR and decision, call target, key and nested address |
| Compare key | 44 | Five field pairs at seven, four AND and four decisions, return |
| Return through key proof | 12 | Negation, return, conditional and literal, return, bind and test rc |
| Enter sample nine | 20 | Sample call with grant, null guard, owned call with three grant fields |
| Owned guards | 24 | Three null tests, owner pair, four OR and decisions, branch |
| Active generation | 24 | Call with control, null branch, atomic address and order or casts and zero, return, id and comparison |
| Cancellation front | 12 | Atomic address and order or casts, zero, intrinsic and production macro front |
| Total | 212 | No payment assigned for this bound |

The longest comparison is possible when a different indexed owner
differs only in the last key field. The protected-owner fixture checks
this case, the exact index and a conflicting index with a real registered
JOIN. The generic reader must still reject a corrupted slot. This upper
does not extend to refusal returns, completed ACK, other intervals or
optimized native instructions.

### Other live receipt intervals

For samples five through eight, under the same successful non-REDUCE
conditions, a tighter common endpoint allowance is 76.

- Exit costs 8 for negation, branch, literal, two returns, status store,
  status read and branch.
- Entry costs at most 18 for the sample call (3), grant check (3) and
  owned call (two for target and call plus three member loads at three).
- The three null tests cost 6, comparison against owner costs 5, four
  OR decisions with operations cost 8 and the branch costs 1.
- Active generation costs at most 18 for call (3), null check (3),
  atomic address, order or zero, casts and intrinsic (at most 9),
  return (1), id and comparison (2).
- Keep 12 for the cancellation front as above.

With a null Source, a complete receipt equality costs at most 96.
Add to the 77 above two pointer reads, the guard branch, Source read
and branch, and return. The outer call with key and member address
costs six. The wrapper adds six for the inner call with three arguments
and its return. The distinct framed comparisons below are additional.

| Live interval | Interior upper | Including endpoints |
| --- | ---: | ---: |
| Five to six | Key proof call 7, index guard 12, slot address and binding 12, two state comparisons with AND and OR 14, equality 96, negation and branch 2 | 219 |
| Six to seven | Equality 96, negation and branch 2 | 174 |
| Seven to eight | Framed call 10, five pairs 35, three AND operations with decisions 6, two stores 2, two field-result guards 6, two inactive REDUCE guards 10, equality 96, return, negation and branch 3 | 244 |

These four adjacent intervals cover live key validation on the action and
on the separate session ACK observer. The
launch report, prepared-owner proof and work after the final sample
remain separate obligations.

### Automatic action surrounding the key proof

With an active support and no pending ACK, the automatic driver samples
after binding its launch and support, then after the request, previous
reply, launch and numeric correspondence, and completed launch report.
This makes the report exit sample five. The four key intervals end at
nine. Initializer identity, numeric owner, plan tuple, unary binding,
JOIN context and output geometry end at ten through fifteen respectively.
Neither the pending replay nor completed ACK owns this live support.
The serial fixture arms a twenty-first cancellation on ordinary turns and
checks that exactly twenty observations ran, including on a short grant.

The following successful non-REDUCE bounds use the same 76 endpoint
allowance. Each row adds the listed interior caps, with short-circuit
operations and decisions counted separately from operands.

| Samples | Interior caps | Total |
| --- | --- | ---: |
| 1–2 | Automatic and child guards 24, seven request pairs 49, embedded target 8, decisions and branch 26 | 183 |
| 2–3 | Previous validity, kind and three saved fields 24, both consumed selectors and selected context fields 40, logical operations and branches 36 | 176 |
| 3–4 | Identity and active generation with comparisons 40, plan and cursor through operation address 56, busy and saved binding through generation 28, decisions 28 | 228 |
| 4–5 | Call, null guards and status 26, two mutex fronts 42, completed report copy 56, result guards and return 40 | 240 |
| 11–12 | JOIN selector 8, six owner pairs 42, plan, bounds and operation address 54, Original identity 18, decisions 28 | 226 |
| 14–15 | Proof return and branch 10, null and wrap checks 12, three range calls at 26, remaining decisions 14, initializer, pending and grant setup 34 | 224 |

For the report, count seven scalar fields with up to eight units per
field for load and destination store. Mutex fronts follow
[K3 frame accounting](K3_FRAME_ACCOUNTING.md). Each disjointness call
takes four arguments, two local casts and stores, one ordering decision,
one subtraction, one comparison and a return. The proof requires the
target to be the embedded automatic receipt, the numeric owner to be
the framed child and any prepared pointer to equal that target. Thus
checking the full allocation covers these objects. The two remaining
checks exclude request and reply. The fixture passes each embedded
address, the frame, both transports, null and a wrapping address as
outcome storage. All must fail after nineteen samples with zero debit.

These rows do not assign a price to an actor call or count the recursive
payer path as empty. Samples 9–11 and 12–14 include those additional
obligations. Entry through frame authentication, the debit and its physical suffix,
and completed-support consumption remain separate.

### Completed support and launch disposition

The prepared parent has one unfinished action per MAIN generation. A
performed action owes one ACK. Settlement completes FINISH and the outer
financial observation before marking the action settled. A later call
checks the completed report, allocation and actor. While settled it can
only retry the ACK. It cannot settle twice or begin another generation.

Before rebegin, the parent still inspects the initializer before issuing
a new support. On the settled path it builds the request from the checked
frame and the actual ordinary, observed or recursive route. The consuming
stack call now performs the initializer proof once. It requires the
embedded target, framed child and plan, saved cursor and operation,
Original pointer, identity and generation, full receipt key, active
frame, launch and completed support identity. The final ACK verifies
the exact completed report and 256 debit before clearing the obligation.

The seven recorded result fields must agree with the performed action.
In particular, physical cancellation and consumption of the retained
launch are different events. A cancellation ACK can leave the launch
pending. Only the subsequent consuming action transfers it to the
initializer and releases its own reference. The parent releases its
separate reference only after the matching consumed ACK. A mismatch
returns before clearing the obligation or touching the reply.

The four public initializer fixtures present an inverted consumption bit
twice at each settled ACK, then retry the unchanged result. The serial
driver also corrupts each field and both allocation identities separately. It pairs an incorrect
support generation with the same incorrect request id and verifies EINVAL
and an untouched reply before retrying the correct generation.
No completed grant is sampled. Removing the second inspection reduces
the return work but does not turn FINISH or a caller return into a credit.

### Independent observation of the delayed session ACK

The parent keeps its settled MAIN, outcome and previous launch through
each failed ACK. At creation a controlled session with a JOIN in relation or
body operations attaches a private control even for unrewritten recursive
plans that need neither the two frame reserves nor metadata. It uses the
address of slot 3 as owner. Workers inherit no slot. Creation unwind and
CLOSE retire this attachment through the existing grant release path.

After building its request the exclusive parent resets cancellation on
the inactive slot and calls
`wl_evaluation_control_private_source_begin_observed` with that stable
owner. It publishes the active generation and observes cancellation
under the same mutex. A stop latches on this generation. The proof
must still return through its matching FINISH. This direct issuance
is separate from the lexical starts in the census.
Its limit of one permits BEGIN. Only the completed support paid for the
action and discharge. The observer consumes zero. Opening a fresh
allocation here can strand Snapshot recovery after identity exhaustion.
Repeated attempts advance the private generation on the same allocation.

On a live non-REDUCE ACK the observer is distinct from MAIN, the launch
and the Original. It samples the cancellation word of its own active
generation. It shares A through E and 1 through 14 with the action proof.
In particular, the three complete key comparisons and framed field
checks formerly costing at least 266 together now span the intervals
5–6, 6–7 and 7–8, bounded above by 219, 174 and 244 respectively under
the assumptions of the live key table. The registered slot veto ends at
9. No comparison or sample earns credit.

The four remaining samples follow the saved identity tuple, the parent
outcome, the inactive support guards and the exact completed report.
The final locked check belongs to the observer. It can still stop the
ACK after all 23 samples. The parent retries a stopped observation or
final cancellation with the same settled support. A malformed tuple
keeps its error. Only after successful settlement can the stack clear the
obligation and write the reply. The parent then releases its last launch
reference only for a consumed disposition. The manual serial test driver
has a separate test-only entry without a session observer.

The contended session fixtures bind every observer report to the same
completed MAIN and retained launch until discharge. The post-commit hook
runs after the reply is written and before the parent releases the launch.
It checks the stopped MAIN still reports 256 consumed and the observer
reports zero. Every observer generation advances by one on its original
allocation. A refused MAIN creates no observer generation.

The K3 verifier checks one ordered ACK record per paid turn. A normal
turn uses three generations for two stale requests and one discharge.
The first turn and each publication or cancelled launch additionally
stop at each of the 23 samples and immediately before FINISH. Each such
turn therefore advances by 27 generations. For N completed constructions
and S clear steps, expect N × (S + 8) paid turns and a final generation of
3 × N × (S + 8) + 24 × (N + 1). For cancellation during CLAIM the four
turns end at generations 27, 30, 33 and 60, independently for retry and
immediate CLOSE. The records mark publication with P, consumed launch
with L and all other actions with A.

These histories establish issuance order and one-use disposition. They
leave the scalar bounds for creation, CLOSE, actor ABI, nested payers,
refusal returns, final settlement, release and correlated carry open.

### MAIN opening and failed support ownership

On the prepared parent route, request inspection and the parent checks
run before rebegin. The parent owns the terminal financier, which retains
its allocation across generations. The last completed id is an input to
rebegin. A refused rebegin publishes no id and creates no action. After
a successful rebegin MAIN has a distinct active generation, including
when the opening observation sees cancellation.

The parent journals the returned id, resets the outer footer, selects
CLOSE_FINISH and records a pending attempt with an empty outcome before
checking that exact generation. A stop skips stack dispatch but still
returns through settlement. For both an opening stop and a refused debit,
no physical action occurred and no initializer ACK is owed. FINISH still
belongs to this MAIN. After the outer observation the parent may rebegin
with the same retained launch. A performed action takes the delayed ACK
path instead. No part of a failed observation is a monetary credit.

For an ordinary successful opening on a healthy support, count from
the cancellation RMW inside the locked zero charge through the post-journal
owned sample. The positive limit is 256, consumed is zero and work is
zero. Include the finite-limit and overflow tests and the consumed store.

| Segment | Scalar cap |
| --- | ---: |
| Charge tail through return, including finite and overflow decisions | 42 |
| Inactive lease, result stores, unlock and both two-field returns | 54 |
| Protocol check, id copy, outer_start with assertions and phase | 52 |
| Request id, pending flag and empty seven-field journal | 46 |
| Call with control, step and id, owned guards, active generation and cancellation front | 62 |
| Total | 256 |

The return cap allows 21 for unlock, 8 for stores, 20 for two result
transfers and 5 for the lease branch and routing. The owned call front
uses up to 12 units plus the 20, 18 and 12 components of the live proof.
This interval starts after activation. It does not bound the preceding
factory or request, the unsuccessful lock path or subsequent stack entry.

The public STEP, recursive STEP, observed STEP and Snapshot fixtures
repeat a 255-unit offer three times per action, then in separate runs
repeat cancellation at MAIN opening with a full 256-unit offer. Each
retry reads the preceding completed report on the same allocation with
generation advanced exactly once, zero debit and the expected stop. It
checks the retained launch id, original attempt, cursor, phase and target.
The same matrix covers drain after an Original cancellation, including
the turn that consumes the launch. Healthy reruns compare Original totals
and successor behavior independently of the support reports.

### Session receipts by provider

The K3 provider check requires four MAIN histories in each of the
default, recursive, observed and Snapshot test logs. Each offer captures
the MAIN allocation and previous generation. A completed report belongs
to that offer only if the allocation is unchanged and the id has advanced
by one. Across a construction, including refused offers and the consuming
turn, both the allocation identity and attempt id of the retained launch
must match. A different MAIN use between constructions need not be an
initializer offer.

Only the first settlement notice adds the report's consumed value.
Deferred ACKs, zero-debit refusals and the successor's Original report
are excluded. Two separate histories use either three short grants or
three stops at opening per paid action. For s owner clear chunks, a
successful construction has s + 6 paid actions. At cancellation on the
last CLEAR, CAPTURE and ADMIT precede s − 1 completed CLEAR actions,
s cancellation actions and one launch consumption, totaling 2s + 2.
The checker uses the lifecycle layout from the same build. It compares
the two refusal modes within each route and checks the reported debit,
retained generations and repeated ACK deferrals. The counts describe
the session's automatic JOIN. They do not certify a unary production
caller or a time or instruction bound.

### Reconcile the whole fixture lifetime

The single-thread initializer fixtures open a test ledger before creating
the controlled session and require it empty after CLOSE and release. This
window includes any retry, reference session, successor and cleanup. Each
of the 13 activation sites in evaluation_control.c opens a slot keyed by
allocation identity. The slot records owner, BANK affiliation, generation
and limit. A second live issuance for that allocation fails. The same
BANK owner can issue attempt one again only after the prior slot retires.
The 128-slot bound applies to simultaneous test obligations. Exhaustion
fails the test without dropping an event.

Only a successful positive locked charge or either direct fixed observation
debit (open or standby attach) adds to the slot. At each deactivation, including the common
inactive publisher, check the owner and generation again, compare the
completed limit, attempt, stop and debit with the live fields, and require
the debit to equal the sum of accepted payments. Neither staging a READY
report nor reading an inactive report retires a slot. The MAIN checks
above separately verify the consumer and launch disposition.

The provider verifier compares issuance, BANK subset, empty reports and
paid totals between short and opening cancellation for each outcome on
the same build. These totals combine distinct payers for reconciliation
only. They cannot be spent as a common balance or used to infer performed
work, observation distance or inherited carry. This instrumentation is
absent from production. It covers only the paths reached on the test
thread and does not prove that every possible issuer is reached.

### Paid automatic actions and the FINISH boundary

The session keeps the exact MAIN allocation attached to the step, with
the same attempt id, from rebegin through the synchronous action. The
stack receives the grant separately from the transport. No other actor
can charge, reset or finish that private control during the action. An
asynchronous cancellation can still change its cancellation word.

A successful 256 charge commits one action. A subsequent support stop
belongs to MAIN and cannot be used as an Original cause. Each paid
observation checks the owner and active id and samples that cancellation
word. On cancellation it records the sticky stop through the locked
observer. The normal footer still returns the support status after the
physical journal. An action error retains precedence. If Original
validation itself returns EBUSY, the debit remains but no physical
transition or ACK is manufactured.

| Paid point | Construction or cancellation | Consuming the retained launch |
| --- | --- | --- |
| First | Before Original validation | Before saving launch identity |
| Second | After validation | After recording semantic results |
| Third | After phase selection, before execution | After clearing the pending binding, before releasing the launch |
| Fourth | After physical execution | After release |
| Fifth | After the one-use ACK journal | After the consumed flag and ACK journal |

An ended Original has two additional observations around the completed
report read. An active successor cannot be charged in its place. ADMIT
has one extra observation before every strong reference claim, including
a retry. Only the first ADMIT charge can spend the Original's 256. A
lost compare-exchange acquires no reference and repeats only the claim.
The last cancellation chunk has one additional observation before
releasing an acquired reference. The independent component entry points
have no parent grant and retain their original reference acquisition.

#### Successful scalar intervals

Use the 76-unit endpoint allowance above for two automatic support
samples on the non-stopped path. The paid helper ignores the returned
status in production, saving the branch on exit. There is no lease or
recursive payer in these rows. The table separates bounded local work
from the remaining nested and return paths.

| Interval | Interior allowance | With endpoints |
| --- | --- | ---: |
| Second to third, construction | Status and cancellation decisions 24, cause and phase stores 14, before-phase, busy and pointer setup 20 | 134 |
| Third to fourth, CAPTURE | Phase dispatch 12, binding pair 24, top and index casts and stores 18, next phase and exit 10 | 140 |
| Third to fourth, CLEAR | Phase dispatch 12, length and clamp 20, address and call 16, at most 64 byte stores, cursor update and final-step branch 26 | 214 |
| Third to fourth, PUBLISH | Dispatch and reference guard 20, seven pointer, flag and phase stores at up to eight each, completion and exit 10 | 162 |
| One failed strong claim to the next observation | Call and argument 6, null and reference read 22, zero and saturation guards 16, CAS arguments, intrinsic and selection 32, return, status and retry 12 | 164 |
| Fourth to fifth, normal action | Support pointer, allocation identity call and id 30, result and three journal flags 24, busy store 6 | 136 |

For CLEAR only the actual last chunk is touched. The scalar byte count
does not certify the target's emitted memory helper. The retry row bounds
a single lost claim, with no assumption about the number of contenders.
These rows do not bound slow stop returns, the ADMIT nested charge,
platform actor copies, the live entry and return through the dispatcher
or the entire delayed ACK. None of the new observations grants monetary
credit. The earlier 267 lower is assigned at most once to its support.
The retained launch and the Original have distinct outstanding promises.

#### Settlement and fault witnesses

A pending retained initializer now asks FINISH for an observed report.
The last check and publication occur under the same controller lock.
A repeated FINISH on an inactive generation reads the sealed result.
Session still delivers REPORT separately, completes its outer observation
and only then offers the paid ACK. A refusal without a physical action
has no ACK. No paid sample runs during replay, inspection or ACK.

On each public route the fixture cancels immediately before or after
FINISH and separately at each paid ordinal. Each ordinal trial first
refuses one short support. The fixture changes the Original reference
count twice during ADMIT and demands three claim attempts. It checks the
number of observations returning cancellation, not just the eventual
FINISH status. Ordinal nine must never fire in these active-Original
histories. Successful and last-CLEAR cancellation runs require exact
debits, two rejected ACK offers per paid action, the expected launch
disposition, reference balance and healthy successor results.

#### Contended launch and Original references

The launch uses one strong reference claim per CHILD turn. Losing the
claim ends the turn before the launch, pending request or initializer is
installed. The numeric child stays at the same operation. A later turn
must pass the funding and owner checks again.

For the automatic initializer, ADMIT pays the Original once. ADMIT and
CLAIM each try at most three strong claims. Every try has its own paid
observation, including the first try on a resumed CLAIM. After three
losses the journal records CLAIM and the parent settles the support and
delivers its ACK. A subsequent CLAIM needs a new support generation. It
repeats the live proof, including the disjoint 267 lower above, and keeps
the same launch and Original generation. It never repeats the Original
debit. An unsuccessful reference claim earns no additional credit.

With L lost claims before success, ADMIT and CLAIM together require
1 + floor(L / 3) paid actions. The physical acquisition occurs once.
Cancellation in CLAIM owns no reference and no target bytes. It ends
registration in one paid action, followed by the separately paid launch
disposition. The ordinary CHILD consume cannot bypass either ACK.
These bounds apply per turn. A competing thread can force further turns.

Each session route loses two launch claims before construction and two
more at FINISH after publication. The fixture counts one successful FINISH
claim per construction. Each construction loses six Original claims
with one short grant before each action,
two denied ACKs and cancellation before each support FINISH. They compare
the Original total with the uncontended session and count each additional
support debit. Separate cases stop the Original before the first resumed
CLAIM and check both a retry and destruction. The tests exercise the
automatic filter JOIN. The batch host requires its own COMMIT payment.

### Native observation across a retained launch

The serial dispatcher calls `wl_columnar_eval_serial_source_body` before
entering automatic maintenance. That call finishes any active Source
body. The launch is also inactive. Neither can observe maintenance.
For non-REDUCE plans, selection and maintenance check the current
Native grant with `wl_evaluation_control_observe_attempt` and its exact
attempt ID. REDUCE keeps its existing progress protocol.

| Observation | Checks just completed | Native debit since entry |
| --- | --- | ---: |
| 1 | Embedded frame, session and active cleanup frame | 320 |
| 2 | Framed owner including thread | 320 |
| 3 | Numeric owner including thread | 320 |
| 4 | Child, plan, range and cursor | 320 |
| 5 | Capture output range when present | 320 |
| 6 | Busy guard and saved or new binding proof, before saving a binding | 320 |
| 7 | Previous reply and launch tuple | 512 |
| 8 | Pending CHILD, funding and distinct current grant | 512 |
| 9 | Launch identity and inactive status | 512 |
| 10 | Completed launch report and status | 512 |
| 11 | Cursor and operation identity | 512 |

The first six checks share the 128-unit entry and 192-unit binding
admissions. Only maintenance uses 7–11, after its next 192-unit
admission. These totals omit caller charges. The two later 128-unit
admissions still follow the PREPARED_MORE reply write. A stop at 7–11
leaves the original reply untouched. The host retires the failed grant
and retries with the previous launch still held. No observation pays
for work, transfers a claim or clears accumulated Source work.

Each of the four initializer session fixtures cancels six selection
turns, eleven publication maintenance turns and eleven FINISH maintenance
turns. It checks the frozen grant against live consumption at the cut,
the 192-unit increase from the first observation on each maintenance
turn, the unchanged Original total and the launch identity and generation
across the eleven stops. The session must then match the uncontended
construction count and Original debit and complete its successor calls.
The tests establish retry behavior. Scalar bounds on actor and binding
calls, refusal and return costs and the simultaneous Source carry still
require separate proof.

### Final consumption of the retained CHILD

The framed caller checks that the pending grant is inactive and its
completed report matches the pending generation. That report cannot
authenticate the constructor's return code. On an automatic launch,
the stack additionally matches the pending CHILD to the registered
launch pointer, generation, allocation identity and saved protocol.
A different protocol returns EINVAL before any automatic abort or
release. A refused FINISH constructor retains its own nonzero protocol
through consumption and can then retry FINISH. Cancelled initialization
uses its separate prepaid disposition and ACK.

Non-REDUCE consumption observes the current Native grant after the
launch proof (12) and after choosing the abort disposition and cause
locally (13). Neither observation charges work. Both precede the first
automatic state write. From there the same turn records the disposition,
resets the pending fields and releases the launch once. The facade may
already have recorded native cleanup intent at entry.

On the tested framed route two 384-unit host charges precede the
128-unit automatic consume. A limit of 895 refuses that last charge.
With 896 the ABORT fixture stops at each observation in succession,
checks the completed Native debit of 896 and preserved launch, then
retries successfully at 896. The four session fixtures extend the
six selection and twenty-two maintenance stops above with two final
consumption stops each for publication and FINISH. The serial fixture
also submits stale ADVANCE and ABORT protocols after publication, a
refused FINISH constructor and completed FINISH. Each refusal preserves
the launch reference count and Original debit before a correct retry.

These tests do not price the nested validation, release, stopped return
or the caller's inherited Source work. The 896 threshold is specific to
this host path.

#### Validation of the retained launch before HOST384

For an authenticated pending CHILD the facade has checked the session,
frame, owner, plan and previous tuple, accepted the first HOST384
and finished the private BODY before entering the consumer. Restrict
the extra checks to a non-REDUCE CHILD matching an automatic launch
pointer and generation. The automatic state is embedded in the frame.
The prepared pointer has already been cleared by ACK. Its absence
does not mean the launch is gone.

| Current Native sample | Last check or action |
| --- | --- |
| P1 | Complete locked check of the active generation after BODY |
| P2 | Writable frame identity, stack extent and session |
| P3 | No conflicting prepared owner or pending initializer |
| P4 | Serial owner, actor and phase |
| P5 | Inactive pending grant distinct from the payer |
| P6 | Completed report read on the pending grant |
| P7 | Report generation and statuses |
| P8 | Second HOST384 accepted on the same payer |

P2–P7 use the generation held after P1. A failed payment returns
immediately. P8 starts from the successful locked check in that
payment. Only cancellation can race the owner between those checks.
No sample authorizes a mutation. The direct serial consumer has no
facade admission and still validates the original writable frame.
The automatic consumer still checks launch identity and protocol
after its separate 128 payment.

The parked ABORT cancels eight consecutive fresh grants, once at
each point. The first seven report 384 and the eighth reports 768.
The original launch identity, generation, reference count, receipt,
cursor, phase and Original debit survive every stop. The same session
then exercises both 896 refusals and the irreversible disposition.

For the successful ordinary live ADVANCE, take the incoming combined
residual immediately **after** the last private S112. Count no
subsequent positive Source price before the 128 store. HOST384 is
a distinct BODY tariff on the actual grant, as specified in
[operator accounting](OPERATOR_SOURCE_ACCOUNTING.md). It remains in
the frozen debit. Count only work performed, using these disjoint
subsets across the two controls.

| Performed subset | Lower |
| --- | ---: |
| Private charge suffix after the accepted S112 store | 22 |
| Completed report read on the inactive launch, lock and unlock only | 26 |
| Second finite HOST384 through the accepted store | 80 |
| Entry to automatic consumption and validation before charging | 48 |
| Finite 128 payment through the accepted store | 80 |
| Total | 256 |

The 22 is the [ordinary store suffix](K3_FRAME_ACCOUNTING.md).
Each 80 uses five for the call, six for inputs and TLS checks,
thirteen for the mutex, thirteen for generation and kernel call,
and 45 for the finite kernel through its store, rounded down from
82. The 48 uses three for the consumed flag, four for allocation
binding, five for the pending call, fourteen for its three negative
tests, four for the launch, seven for the funding call and fourteen
for input and generation checks, rounded down from 51. Do not also
take the 135 between-store lower from the frame worksheet.

For an incoming bounded split (s,n), the combined remainder at the
128 store is at most max(0,s+n−256)+128 = 128. For a sample refusal
before 128, use just the executed prefix and do not add that price.
The successful calculation does not cover a control replacement, a
different private price or a new payment made by cleanup. FINISH,
remaining capacity and failed checks supply no refund. The upper on
elapsed scalar work between cancellation observations is a separate
obligation, including the actual actor transfer between P3 and P4.

#### Stopped consumption and the next ordinary CHILD attempt

The first HOST384 and BODY settlement precede the retained predicate.
A failed P1–P8, second HOST384, automatic 128 or check 12–13 can
return CANCELLED or WORK_LIMIT before the launch is removed. The
facade now distinguishes that Native stop from release. A protocol
error, an unsuccessful BODY or a missing automatic launch cannot
set the refusal bit. The direct consumer has no reply. Both bits
are cleared at the two reply reuse sites. In the request worksheet
allow an extra 12 for the two pre-dispatch writes and 12 for the
two facade writes, each pair in its own interval. The last request
and fresh-generation maxima become 191 and 252.

On refusal the old reference, protocol and inactive grant generation
still belong to the pending tuple. The payer remains live, including
during receipt capture. The ABORT poll after physical consumption is
unreachable. A late price or FINISH cannot clear the previous tuple.
The next payer must pass the full entry proof and pay again.

For the ordinary non-REDUCE scope use the larger mutex and atomic
fronts, no outer host, no retirement lease, no REDUCE cleanup ID,
no first bootstrap and no independent receipt ACK. Include a held
tail of 12 and the next guarded ID and Native RMW front of 44 where
both ends are held. A stopped predicate already latched the result.
The following reads check progress without re-entering the lock.

| Native interval on refusal | Scalar allowances | Upper |
| --- | --- | ---: |
| Positive cancellation read to locked read at P2–P8 | Branch and call 14, argument and TLS guards 30, lock 21, active and generation 19, kernel through RMW 24 | 108 |
| Last locked read to first held progress | Stop or failed finite comparison and result 38, unlock and return 31, pending or automatic unwind including unmatched extrema cut 60, stop classification 24, held front 44 | 197 |
| First held progress to facade read, then to host read, each | Endpoints 56, bit store or return 12, call exits and protocol binding 24, reply and disposition predicates 32 | 124 |
| Host read through inactive BODY classification | Endpoints 56, null host and bridge tests 32, frame progress 32, ordinary predicates and completed write 56 | 176 |
| Across ordinary reply assignment | Endpoints 56, 17 fields at five per field, both bases and redirection 16, branches 12 | 169 |
| Without Source, host read through reply bypass | Endpoints 56, dispatch and inactive tests 40, frame progress 32, branches 16 | 144 |
| After reply through entry to capture | Endpoints 56, bootstrap and ACK tests 36, frame progress 32, loan setup 22 | 146 |
| Within parent and binding proof, each | Endpoints 56, frame progress 32, calls and exits 32, body and observe predicates 18, longest predicate group 96 | 234 |
| Key validation through return | Endpoints 56, frame progress 32, dispatch and child 32, five key checks 52, empty slot and five-field copy 46 | 218 |
| Capture return to 8 | Endpoints 56, outer, bootstrap and ACK predicates 30, frame progress 32 | 118 |

The reply contains three result or kind scalars, three booleans,
five key fields and six status fields. The parent checks separate
session and phase, operation and mode, child extent, binding identity
and generation, and plan and dynamic entries. Each group uses at
most eight scalar predicates with their branches. For the last group
allow 24 for the indexed plan comparison within the 96. A failed
group exits to the caller's read. The key copy requires successful
authentication and an empty slot. No observer has permission to
publish a key on failure.

An inactive ordinary BODY follows the same held rebegin, LATE price
and registration as a release. Allow four extra units at the selection
of 9 for the additional disposition test, taking 208 to 212. The
BEGIN interior and the 249 charge interval are unchanged. The three
short registration and return observations each bracket the private
locked check with held Native reads. Refusal skips the sticky latch
at 11. It reaches the same post-decision and terminal reads. With
no Source the rotation and charge are absent. Between 8 and 9 and
between 9 and 10 allow 56 for endpoints, 32 for the selection and
absent record branches and 24 for setup or dispatch, at most 112
each. The finisher uses the explicit held flag even with no LATE
record. The ordinary terminal bounds below cover the shorter null
record path as well. Neither a failed BEGIN nor a replacement payment
can borrow the successful BEGIN or private price proof.

For the ordinary retry take the combined incoming split from the
[BOOT lower](ORDINARY_JOIN_PARENT.md#outstanding-combined-work-at-boot).
Use 248, 95, 104 and 120 before BANK 248, 88, 104 and private 105.
The combined residuals are at most 256, 249, 249 and 234. The
[ordinary 135 floor](K3_FRAME_ACCOUNTING.md#outstanding-accepted-work)
before 100, 140, 120, 56, 56, 176, 40, 112 and 112 leaves 199, 204,
189, 110, 56, 176, 81, 112 and 112. Keep each accepted HOST384 in
the Native report as a BODY tariff. No new private price is assigned
to it. A refused 128 leaves at most 112. With an accepted 128 and
a later stop use the successful prefix above, leaving at most 128.

Before an ordinary accepted 157, count only five complete held reads
after the failed predicate and the finite positive debit through
its store. The reads are in the consumer, facade and host, before
the reply copy and after it. Each contributes at least 16 from three
call-front units, four for ID and short-circuit, five for the active
accessor and return, two for comparison and branch and two for the
cancellation access. The 80-unit debit lower gives at least 160,
enough to retire either residual. The ordinary 135 floor before
80, 72 and 176 leaves 102, 72 and 176. Allow another 10 on STEP
without using any work credit. Carry 186 on STEP or 176 on Snapshot
through the boundary into the next BOOT. This is closed under
repetition. On the no-Source ABORT fixture there is no LATE price.
Before another attempt the same first three reads, the two capture
boundary reads and the reads at 7, 8 and 9 supply at least 128.
An earlier refusal never receives the lower for an unexecuted debit.

The four prepared histories each cancel P1–P8 including three
consecutive P4 stops and use limits 767, 895 and 896. They require
13 distinct paying generations, an unchanged launch until the last
attempt, one disposition and matching successor content. From the
stopped predicate the held-read counter covers 33 reads outside
capture, two at its boundaries and either one or five inside the
parent and key proof. The parked ABORT uses 16 outside capture and
seven across it. The counters include private progress where present.
They test execution of the branches independently of the scalar caps.

#### Irreversible launch disposition and return

The last refusal point is 13. After it the retained reference and
the session's previous grant still name the same inactive allocation.
The session owns the latter through FINISH of the paying grant, so
release inside automatic consumption is a nonfinal decrement. The
reply records that consumption separately from the new grant's status.
Both the facade and the caller clear that bit before reuse. An early
gateway rejection cannot inherit a successful disposition. A late
cancellation cannot put the previous tuple back into the session.

On the non-REDUCE route BODY has already finished before consumption.
The following samples use the current Native grant and generation.
They cannot fail the committed action. A cancellation remains visible
in that grant's frozen report, including when first seen just before
FINISH. Neither Original nor the old inactive launch pays for these
observations.

| Sample | State on entry |
| --- | --- |
| 1 | Abort disposition recorded, retained launch still pending |
| 2 | Pending fields cleared, CHILD resumed, retained reference still held |
| 3 | Retained reference released and consumption recorded |
| 4–5 | Serial delivery before and after the optional ABORT poll |
| 6–7 | Host return before and after ordinary reply handling |
| 8–9 | Before and after the transition to LATE |
| 10–11 | After LATE pricing and before the paying grant finishes |

After 9, an active private LATE generation also samples its own
cancellation field before its first charge. An absent private control
uses the existing return owner. These samples add no debit. They do
not discharge another generation's promise or replace its observation.

The ABORT fixture runs the exact 896 path once uninterrupted and once
per late stop. It checks the single decrement, the cleared receipt,
the frozen result, the Original cancellation and the four literal
rows after reset. Each of the four session fixtures stops publication
at 1 and FINISH at 11 and compares the Original debit and construction
history with the uninterrupted session, including successor calls.

On a committed ABORT, five additional Native samples subdivide
the work between 4 and 5. These are labelled 12 through 16 in the
disposal test, separately from the earlier fallible launch checks.
The first two check the frame and plan, then the live cursor,
operation and absence of a launch. The third follows the receipt
check. Only a bound numeric child reaches the fourth, after the
numeric identity and saved cause are known. The fifth follows the
drain decision, including an early negative decision. A positive
decision preserves the child's existing cause. A negative decision
still uses the Original to record the abort. No other caller of
the read-only drain predicate supplies a paying grant.

The parked ABORT has a bound numeric child. It must visit all five
checks in order inside 4–5 even when cancellation is already sticky.
Each check is also the first cancellation site on a fresh run. The
fixture requires the exact 896 debit and one fewer launch reference
at every such site, the cancelled grant report and a healthy successor.

#### Native progress during LATE rotation

With a consumed automatic CHILD, a retained private control and
an inactive BODY, the first return phase requests zero work and
rotates directly. A successful BEGIN publishes the new private
generation under its own lock. A failed BEGIN returns through the
same refusal policy as before. The general phase still handles an
active BODY, replacement finance and all unrelated returns.

The Native grant is still active. Between 8 and 9 its cancellation
field is sampled immediately before and after the private BEGIN,
including a failed BEGIN. Match the active Native ID before each
production RMW. Neither check takes the Native mutex, latches a
private result or pays work. The sole owner cannot reset cancellation
during an active generation. Native progress at 9 and 10 precedes
the required registration latch at 11 before FINISH. FINISH
alone does not sample. Never use either check as a private Source cut.

For a successful untagged rotation with no extrema host or bridge,
use the registration endpoints below. Allow 12 for the preceding
sample tail and 36 for the next active ID check, plus eight for the
extra wrapper and volatile transfer. Only 8 can add the 104 sticky
observer cost. A fresh stop there reaches the locked cancellation
sample with a shorter tail. Count the following interiors once.

| Interval | Interior scalar caps | With endpoints |
| --- | --- | ---: |
| 8 to pre-BEGIN | Released and retained inactive tests 18, call 6, record guards 27, scope and tag 14, branch and progress arguments 10 | 235 |
| Across BEGIN | Call and guards 16, inactive TLS and bridge selections 32, two mutex fronts 42, owner, activity and overflow checks 26, stores and active publication 48, untaken progress branches, result and next call 32 | 252 |
| Post-BEGIN to 9 | Result and tag checks 12, record writes 10, null-host recursive progress 24, result and successful rotation checks 12, dispatch 10, held tuple setup and private sample 84 | 208 |

These caps use the larger portable mutex and MSVC atomic fronts.
The interior counts cover a nullable scope with no REDUCE cleanup
ID. The core overflow exit skips publication and the record writes.
The last row does not extend through replacement finance on refusal.

Each of the four prepared session routes cancels first at 8 and at
each new point on separate runs. Verify the inactive record before
BEGIN, the new active ID before the record is marked active, the
unchanged debit and single launch decrement, the frozen grant result
and healthy successor calls. The standalone financial fixture exhausts
the private generation counter. It checks both points, rejected reset,
the unchanged private report, the independent cancelled Native report
and successful reuse.

#### Exhaustion of a fresh ordinary private owner

The four session routes seed a fresh private allocation with one to
four remaining generations before ADVANCE on an ACKed launch. Production
birth starts with an empty counter. The test forces the boundary while
leaving the actual BEGIN, charges, FINISH and dispatch in place.
Only a failed rebegin with EOVERFLOW on the attached inactive owner
can enter this settlement. The completed generation must be UINT64_MAX,
with matching limit and debit and a clean result. Its report stays
unchanged. The admission reserve pays 224 to dispose of the owner.
It uses a separate generation for each remaining return price.

| Available generations | Last private debit at failure | Reserve debits in order | Disposition |
| --- | --- | --- | --- |
| 1 | 105 + 100 + 140 | 224 | Release unused grant and retry before dispatch |
| 2 | 120 + 56 + 56 + 176 + 40 + 112 + 112 | 224, 157, 80, 72, 176 | Preserve the gateway result |
| 3 | 157 + 80 | 224, 72, 176 | Preserve the gateway result |
| 4 | No failure | None | Normal return |

Every history checks the same Original total as its healthy control,
one consumed launch, a finished Native grant charged 896, output and
successor calls. These fixtures exclude parked and recovery allocations
and exhaustion of the reserve itself. A successful payment on the
reserve does not imply a cut on the held Native generation.

#### LATE pricing and replacement after consumption

The ordinary path holds the exact Native grant from 9 through 11.
It samples that grant at 9, after observing
the private generation and on either side of the private attempt
charge. The first private check still uses the private ID. Holding
the Native grant confers no right to reuse a stopped Source.

The frame is live in the four prepared histories. The LATE price
is 157. Each history distinguishes the following two interruptions.

| Intervention | Private report | Emergency reserve before Native FINISH |
| --- | --- | --- |
| Pay down to exactly 156 remaining before the 157 call | WORK_LIMIT, consumed limit minus 156 | 224, then 157 on the same allocation with the next ID |
| Cancel after the successful 157 store | CANCELLED, consumed 157 | Only 224 |

The test fills the first generation with real payments of at most
256, including the record journal. Neither intervention changes the
Original debit, the already consumed CHILD or the successor results.
The extra reference is held only to inspect the private report after
settlement. Separate runs stop the paying grant at 9 and immediately
before and after the price. All runs retain the single launch release.

A payment failure seals the private record under the 224 reserve.
Only the exact registered refusal permits the replacement price.
Cancellation after payment is discovered by the ordinary observation
at registration. That observation may clear the record. Read the
current record again on each later entry. Do not keep a private ID
across the handoff. The caller still latches Native cancellation at
11 before FINISH.

For the one-short case, from immediately before the fourth LATE
sample through the 224 report, the test counts eleven generation-
checked Native RMWs. These are the fourth sample itself, six around
the emergency BEGIN, payment, disposition, FINISH and report, and
four inside sealing. The latter precede the private lock, precede
publication after validating the private owner, precede unlock and
precede releasing the two private references. Neither a mutex nor
a test callback is nested under that private lock by the new samples.
The replacement adds seven, one before dispatch and six in the
emergency path. Counters are thread-local in test builds only.

For an ordinary finite LATE debit, use the positive endpoints in
[K3 frame accounting](K3_FRAME_ACCOUNTING.md) between the third
and fourth LATE samples. Retain 107 and 74 including the return
journal. Allow 56 for the two Native sample ends and 12 for the
held context and dispatch. The resulting 249 covers the inner
successful attempt. A one-short WORK_LIMIT stores the stop in
place of overflow and consumed work. It does not add a price or
discharge the work still owed.

The admission observation, frame getter, authentication and key
checks remain in place on routes that reach them. The four prepared
histories take the short return after the initial ordinary observation,
with no cleanup owner to register. Their receipts do not qualify a
frameless 48 payment, an exhausted private counter, a failed reserve
or an independent fresh cleanup birth. Counting observations alone
does not bound the calls between them.

#### PARKED and recovery generation boundaries

The private PARKED return keeps a completed generation through
`UINT64_MAX / 2` inclusive. Above that threshold a clean return disposes
of the allocation. A resumed request then needs a fresh lexical owner.
If birth fails with ENOMEM or EOVERFLOW while a frame or receipt is held,
authenticate that debt and the Original before latching the constructor
error. The next turn uses the existing failed-Native recovery path.
A retryable identity claim still retries before dispatch.

For a recovery activation reserve six generation numbers before transfer.
Count the opening request, gateway, at most one cleanup or receipt split,
LATE, unary registration and the return tail. A failed activation can
use fewer. No successful rebegin can wrap within this budget. Below six
remaining, check the inactive owner, allocation identity, completed
attempt and exclusive pair of references. The admission owns a sealed
pair of 672 controllers. Rotation selects its dormant member without
a new global identity, memory allocation or retry loop.

On the replacement path the first validated FRAME_OBSERVE keeps its
private 224 payment live through the exchange. The three same-generation
samples in the [replacement ledger](K3_SOURCE_RETURN.md#rotation-of-a-settled-pair)
leave that payment and the terminal decision unchanged. FINISH and any
rotation of the 256 payer follow the exchange. The second FRAME_OBSERVE
still runs before activation.

The STEP and Snapshot selectors seed counters before real BEGIN calls.
They exercise equality and both sides of the parking decision, failed
replacement birth, and a cancelled recovery with zero, five or six
generations left after global identity exhaustion. The zero-remaining
case also forces the 256 payer to its last generation for the exchange.
Its final receipt checks that three samples have occurred and the 672
slot has changed. The next frame receipt must show a different 256
allocation at generation one and the same new 672 slot. The allocation fault
also runs the healthy successor sequence. The repeat variant cancels
four recovery attempts at the maximum ID. Each reentry visits the other
allocation. On the third and fourth activations the last cancellation
report must survive the next BEGIN. The fifth activation starts at one.

#### Emergency payments across a final generation

Core holds a distinct attached 256 standby for the emergency payment
slot. BANK keeps the address of the slot through ACK observation and
adoption. The active ID is cleared on adoption or after the zero-only
FINISH. Only a checked final report at `UINT64_MAX` permits replacement.
This applies to the zero-only ACK, metadata, proof and paid JOIN return.
The next BEGIN reads the new slot. The old attempt number stays in the
old report. No generation is transferred while active. No new physical
BEGIN site or debit is needed for the swap.

A still-live Native grant or successfully checked proof body spans the
emergency exchange on two routes. The [interval ledger](K3_SOURCE_RETURN.md#emergency-exchange-under-a-surviving-obligation)
counts their own cancellation observations through this exchange.
Neither one refunds the stopped Source. Without a live enclosing owner
the exchange performs no middle observation.

Before retirement the actor may sample a separate emergency payment.
During synchronous settlement and ACK classification only the matching
session can use the borrowed control and active ID. Recovery selectors
borrow the new recovery generation instead. Restore the previous view
before returning or ending the attempt. Native observation does not
sample a concurrent 157 payment. That payment checks its slot owner
and ID separately. None of these neutral reads authorizes new work.
The [retirement and successor checks](K3_SOURCE_RETURN.md#retirement-and-successor-checks)
separate the old active tail, the settled pair and any subsequent
publication from the surrounding caller interval.

Both pairs maintain the same invariant. At creation both members are
inactive with counter zero and two references. The current member
alone can leave its home for a synchronous lexical activation. The
recovery store consumes that record on return. A paid emergency action
relinquishes its ACK before FINISH, and a zero-only close clears its ID
before rotation. BANK holds only the stable home address across rearm.
The dormant member has no active publication, pending job or loan.
Check the matching home seal on both allocations, the current identity,
completed ID and limit, quiescence and both reference counts. Clear the
old cancellation and private counter, preserve the report and exchange
the pointers. No operation that can refuse remains after the first
write. The new dormant member therefore satisfies the same invariant
for the next depletion. Ordinary Normal and Original sequences cannot
use this transition. Each real BEGIN still creates a separate lifetime.

In the `reserve` window the private owner reaches its final generation
at the gateway. The emergency owner pays 224 and 157 on its last two
generations. A different allocation pays 80, 72 and 176 on generations
one through three. STEP still incurs BANK 10 before 176. The same
performed-work floors as `max2` apply without credit for replacement.
All four prepared histories check a single completed launch, the same
Original debit, healthy output and successors. The receipt checker
rejects a repeated allocation, a premature switch and a skipped ID.

The stopped ACK history adopts the final generation for a real 224
payment before rearming on the new owner. It repeats on a fresh
session with the last ID positioned at the zero-only close. The first
run's observed turn count positions the fault and supplies no work
credit. A monotonic seed of zero checks that the replacement remains
unused. Separate K1 and flat K4 selectors exhaust the global namespace
and finish a 224 proof on the last emergency generation. K1 Snapshot checks one rotation. On the longer histories three more
payments force the same boundary before a payment on attempt one.
Adjacent allocations must differ. The standalone finance fixture also
checks eight distinct issue ordinals, stale identity, live and borrowed
refusals, frozen completion and ordinary Normal exhaustion.

The receipt-only STEP and
Snapshot histories retain the terminal private report, fail replacement
birth, then observe exactly one resumed ACK and removal of its full key.
They verify nonpublication before a successful retry. These histories
do not certify the optimized caller cost of the slot transfer.

#### The two live generations at Native FINISH

The LATE generation and the paying Native generation have separate
cancellation fields. A Native observation cannot substitute for a
private one. After successful rotation check the newly active LATE
generation before 9. Check it again after the charge outside the
inner 249 interval, before 10. On refusal, re-read the record. The
224 settlement can already have cleared it. No subsequent operation
may rely on a captured private control pointer.

Native 9 and 10 now perform a generation-checked cancellation RMW
without entering the sticky observer. Neither the price nor the
registration path spends another unit of that Native grant. Neither
may hand it off or return before 11. At 11 the registration observer
still records a first cancellation, including one requested at 9 or
10. Reset cannot clear the request while the grant is active.

On the successful ordinary branch, sample the live LATE control just
before and after 11, then again before and after Native FINISH. The
second pair is inside the session helper, after selecting the ordinary
branch. The parent path retains its own finisher. A call completing
the private controller itself has no peer. The new checks are outside
the mutex and none read the Native slot after its active ID is cleared.

For private-to-private progress immediately around 11 allow 56 for
the two held endpoints, 28 for the record and generation guards
outside them, 56 for the dispatch, active ID and cancellation RMW
on the paying grant, and 104 for its sticky observer. The total is
244. With no cancellation the 104 is unused. On a fresh stop
allow another 12 for the short circuit, cancellation RMW and stop
write in the locked observer, giving 256. The mutex fronts and
the stop predicate are already in the 104.

Each of the four session fixtures tests a fresh Native stop at 10.
It also pairs a stop from 8 with each private interruption, stops
at 9 with the one-short payment and at 10 with the accepted payment,
and stops FINISH at 11 with each interruption. Starting at the hook
for 11, exactly three successful private RMWs remain before the
grant report hook. Both settlement paths require zero after the
private owner is gone. These counts are independent of the checks
made while closing the refused generation.

The two intervals use different payers. A private sample cannot
bound the live Native grant. On a sticky stop the locked observation
at 11 returns the existing stop without another cancellation RMW.
Previously the two private samples and parent selection could leave
the grant without a Native read through the entire FINISH.

On this non-parent route 11 fixes the result. Read Native again after
the caller's post-11 private sample and before the helper's pre-FINISH
private sample. Match the live grant ID on both reads. Neither read
can change a result after the decision, even if cancellation first
arrives there. A cleared private record still selects this path but
short-circuits before touching its former control.

For an ordinary release with matching scope, no REDUCE cleanup ID,
no outer Native record and successful mutexes, use the larger of
the portable and MSVC fronts. Test hooks and the meter are absent.

| Native interval | Scalar allowances | Total |
| --- | --- | ---: |
| 11 to first terminal read | Registration tail 12, sticky observer 104, whole private sample 72, dispatch and Native front 46 | 234 |
| First to second terminal read | Tail 8, dispatch 24, scope 4, two scope checks 24, cleanup early exit 16, parent early exit 20, next Native front 46 | 142 |
| Second through deactivation | Tail 8, private sample 72, FINISH call 6, inputs and lock 28, validation and status 48, report 46, absent outer record and active clear 24, exchange 20 | 252 |

A fresh stop at 11 reaches the locked RMW within the observer
allowance. From that RMW use 40 for the locked remainder in place
of 104. Include the MSVC exchange helper, argument casts, sizeof,
width switch, Interlocked call front and return in the last 20.
The exchange is the end of ownership and earns no Source credit.

Independently, for the private RMWs immediately surrounding FINISH
allow 10 for the previous tail and next helper entry, 27 for the
record check and call and 30 for the ID guard, accessor and next RMW.
The FINISH call and null guard cost 14, lock and unlock 42, ownership,
active and stop checks 26, accounting error and result 22, report 46,
absent outer record 14, and deactivation including exchange and
return 24. This totals 255. The seven-field report includes 15 for
the inputs, 21 for temporary writes, reads and destination writes,
nine for the base and field addresses and one spare.

On all four routes cancel first after 11 on a live LATE record
and on each transferred record. The grant still reports success.
The test checks one or zero private reads before that interruption
and five or two total reads after 11, unchanged work, one launch
release and the healthy successor. A stop at 11 still cancels.

### Batch BEGIN before registration

A quiescent batch COMMIT still has a numeric PENDING action. Its
pending action is JOIN_BATCH, and the host owns the COMMIT phase.
Consuming that action first would invalidate the delta proof. The
constructor takes a separate active support and its generation. It
rejects the Original as that support. A stop leaves selection false.
The caller must supply a fresh live grant to retry.

| Live support observation | Proof just completed |
| --- | --- |
| 1 | Output isolation, pending veto, registered owner pointer and distinct support |
| 2 | Numeric owner including actor |
| 3 | External target disjoint from allocation and owner, or exact authenticated automatic receipt disjoint from owner |
| 4 | Inert or acknowledged phase and actor if reused |
| 5–7 | Parent, control and cursor fields, one group each |
| 8–9 | Old and output entries |
| 10–11 | Old and output readers |
| 12–13 | Snapshots and canonical identities |
| 14 | Pending and stream vetoes, inert filter and active unary actor |
| 15 | Original attempt, plan bounds, stack and retirement slot |
| 16 | Scalar retirement eligibility when the old entry is owned |
| 17 | Initializer identity and availability on a batch host |
| 18 | Pending batch action and host initialization extent |
| 19 | Host COMMIT, tail extent, operation, drain and output identity |

The first sixteen apply to unary construction. The last three belong
to batch admission. An ordinary delta query has no BEGIN support.
The host samples the Original after observation 19 and charges one
unit on first admission or probes an already paid COMMIT. No fallible
support check separates that payment from registration. The subsequent
initializer still needs its own supports and Original admission of 256.
None of the nineteen observations pays for work or clears Source carry.

Run the Meson test `evaluation_prepared_lifecycle` and the provider
check on the same build. The six BATCH rows cover unprojected,
projected and streamed shapes in that order, first one short and
then exact. The first shape publishes delta and the others publish
full results on the matching successful routes. Each boundary run
cancels nineteen fresh observers in sequence before the final attempt.
Each completed observer reports zero work. The host retains the same
delta and Original debit after every stop. The verifier checks the
paired local prefixes and the independent zero or one unit difference.
Those prefixes are measured host work, not portable admission bounds.

#### Holding the pending batch across the call

A Linux Clang O2 build without LTO has one call from auto_select to
unary_prepared_begin in each thread configuration. The stack translation
unit retains seventeen held samples across selection and BEGIN, one
locked observation in BEGIN and two current-thread calls in these
functions combined. The pipeline contains three calls to begin_cut
and a held sample between the operation and output checks. The same
96 production translation units have 4,282 control and lexical-finance
references in each configuration. The seven added references are
four held samples, a launch identity lookup and the two calls in
held_sample. The 178 references selected by the existing issuance
and settlement inventory are unchanged. These counts are static.

The last positive selection charge authenticates the active Native
generation. A successful retain transfers no consumption. For the exact
embedded receipt the selector samples after installing the launch and
BEGIN samples after validating the output address. No external caller
gets the embedded address exemption. Check 1 locks and rejects a
preexisting stop. Checks 2 through 18 read the active generation and
perform the cancellation RMW on that same support. Cancellation takes
the locked slow path. Between 1 and 19 the owner executes synchronous
predicates without a debit, handoff, reconfiguration or user callback.
Check 19 locks again before the host attempts its Original payment.
The six registration observations after that decision cannot revoke
the result. On a non-batch component path there is no host payment.

| Boundary | Active payer and retained obligation |
| --- | --- |
| Serial dispatch to CHILD | source_body finishes the active lexical generation before physical dispatch. No observation of the finished record is possible. The current Native grant pays selection 128, binding 192, then 128 and 128. |
| Launch to registration | The pending numeric action stays frozen. Losing the retain yields before installing a launch. A failed BEGIN after retain has a protocol to consume, without a registered initializer. The admitted COMMIT belongs to the host until retirement. |
| PREPARED_MORE | The parent retains the completed launch and its protocol. The current maintenance grant is separate and is released after settlement. The private Source return charges 80 and 72, or 80 and 96 with a registered unary tail. A short action has no paid ACK. |
| MAIN to ACK | Each successful action spends 256 on its own generation. The 267 lower above retires incoming residual up to 256 before that store. It is unavailable to a second simultaneous promise. ACK uses a new private observer and validates the completed MAIN and launch. |
| Launch consumption to retirement | The original pending numeric action survives CHILD consumption. A successful swap leaves RETIRE, and an error leaves the numeric owner responsible for rollback. The filter's WAIT_FINISH does not own the batch. |

A failed offer contributes no new positive store. The per-action lower
above applies to an actual successful initializer. It cannot be applied
to a refusal, an arbitrary public return or a different payer. In
particular, counting a completed launch as an active Source observer,
or applying the same 267 to both a still outstanding Source promise and
the Native action, would give an invalid carry proof.

#### Interior successful intervals, observations 4 through 13

For production without test hooks or the meter, apply the
[scalar convention](../2299/STRING_SOURCE_CARRY.md) to an active matching
support with no latched error or stop, no recursive or outer extrema
host, and successful mutex operations. The legacy recursive progress
calls cannot observe this support. BEGIN evaluates the same field predicates directly between actual
cancellation samples. The locked endpoint allowances below also cover
the shorter successful held sample, which checks only generation and
cancellation in this interval. Other
callers retain the recursive progress calls.

| From one successful cancellation RMW to the next | Scalar upper |
| --- | ---: |
| Finish the conditional, read stop, return, assign rc | 12 |
| Unlock including caller, mutex wrapper and system call front | 24 |
| Return through observe_attempt and begin_cut, assign and test rc | 12 |
| One field group including call, return and malformed-state branch | 84 |
| Both call fronts to enter observe_attempt and its input and TLS guards | 32 |
| Lock on the same terms as unlock | 24 |
| Active generation match, conditional and locked observer call | 20 |
| Accounting and stop guards and cancellation intrinsic front | 28 |
| Total | 236 |

Each group has at most eight field tests. Eight units per field cover
the base, up to two member calculations, load, negation or comparison
with a literal, logical operator and short-circuit branch. The remaining
20 cover the target and argument including an entry address, return
and caller test. Each mutex allowance includes the null guard, argument
address, call, assignment, result comparison, conditional and return.
The C11 and pthread wrappers have the same shape. The Windows critical
section wrappers omit the result comparison. Both cancellation fronts
fit the same allowance including the MSVC pointer cast. Thread-library
and atomic interiors are opaque under the linked convention.

This subtotal covers nine adjacent intervals on the stated successful
path. It gives no performed-work credit and no bound on the caller's
inherited promise, a failed return, or the remainder of BEGIN. Windows
execution of the matching revision is independently required.

#### Admission return and registration

The synchronous caller keeps the same support generation active and
exclusively attached until BEGIN returns. Only cancellation can race
registration. The six registration samples check the saved generation
and read cancellation with the production RMW even after a previous
sample latched a stop. On cancellation the ordinary observer latches
the status under the controller lock. Its return cannot reverse a
completed host payment. The caller must FINISH the support and handle
its report independently of the constructor result.

| Sample | Immediately after |
| --- | --- |
| R1 | Host admission or refusal, or initializer availability for non-batch unary |
| R2 | Target, owner, host and Original identity |
| R2a | Binding, plan, cursor, numeric phase and operation index on funded registration only |
| R3 | Actor, prior target and scalar flags |
| R4 | Key, cursors, causes and admission flags |
| R5 | Remaining journal flags and CAPTURE phase |
| R6 | Selection output |

On a one-short Original the constructor returns WORK_LIMIT even if R1
observes cancellation. There is no target. Once COMMIT succeeds the
constructor publishes its registration and returns success through R6.
A stopped support still requires initializer disposition and ACK. The
registered target remains at its inert address. An already paid host
probes the Original on retry. JOIN retains its recursive progress
protocol and receives no registration support here.

On the same ordinary successful path as the previous table, the
interval from observation 19 to R1 includes the nested Original charge.
The Original sample itself does not cut this Native interval.

| Source operations between the two support RMWs | Upper |
| --- | ---: |
| Complete the locked observation, unlock, return through begin_cut and test rc | 40 |
| Host admission, conditional work selection and Original call fronts | 28 |
| Input and two extrema TLS guards in charge_attempt | 12 |
| Mutex wrappers, including calls, at 21 each | 42 |
| Active and generation checks, conditional and locked call | 18 |
| Locked kernel through payment, receipt elision and return | 62 |
| Result binding and charge return | 4 |
| Host paid flag, nested returns and admission result binding | 14 |
| Funding branch, R1 call, active ID proof and cancellation front | 36 |
| Total | 256 |

The nested call fronts allow five for the host selection, ten for the
work selector and call, and thirteen for the two parent field chains,
work and direct call. The [locked kernel](../2299/STRING_SOURCE_CARRY.md)
uses 56 through the accepted store. A production receipt expands to
a void expression. The finite-limit refusal stores the stop and binds
rc instead of doing the overflow test and consumed update. A paid
zero probe still performs the kernel checks. The 36 includes the
active-generation accessor and its acquire load or Interlocked read.
This worksheet assumes a live, matching generation with no preexisting
error and no recursive or outer extrema host.

For consecutive registration samples reserve 48 for the two ends,
including the first cancellation comparison and return and the next
funding branch and active ID proof. On a stopped grant add up to 104
for the call to observe_attempt. Its call front uses four, input and TLS
guards 12, mutex wrappers 42, active-generation check and locked call
18, accounting check, sticky stop check and locked return 16, and
result binding, return and unused result at most 12. This last case
assumes the stop is already latched. The **first** stop on a clean
grant reaches a second real cancellation RMW in observe_locked.
The prefix from the registration RMW through that locked sample fits
the same 104 (only one mutex wrapper). From that locked sample allow
12 for the branch, stop store, return and binding plus 24 for unlock
and four for returning. Neither a sticky status nor a failed check
alone supplies another RMW.

| Interior | Operations including stores | Upper | With both ends and sticky call |
| --- | --- | ---: | ---: |
| R1 to R2 | Admission test, identity, frame, session, target, owner, host, Original pair and identity accessor | 80 | 232 |
| R2 to R2a | Binding pair, plan, cursor, phase and operation index | 39 | 191 |
| R2a to R3 | Complete actor return, prior phase and commit, join and scalar flags | 107 | 155 |
| R3 to R4 | Key and reset of cursors, causes and six flags | 96 | 248 |
| R4 to R5 | Seven journal and phase stores | 56 | 208 |
| R5 to R6 | Selection store | 8 | 160 |

R2a is a neutral held observation of the same support. It never enters
observe_attempt. Only R2 to R2a needs the preceding 104 sticky allowance.
The 48 endpoint allowance includes the funding test and generation
proof at either endpoint. R3 still latches a pending stop before R4.
The six cancellation positions and the earlier Original decision are
unchanged. No new support or performed-work credit is created.

For R2 to R2a allow eight for the binding pair, 18 for plan, cursor and
phase, and 13 for the operation index. For R2a to R3 reserve 80 for the
actor, 12 for the two prior fields and 15 for join and scalar flags
including the snapshot ownership read. The actor allowance covers up
to 16 bytes each for the hidden result write, caller read and store,
plus 32 for the call, argument and result addresses and binding. The
thread library interior remains opaque. The same allowance covers the
scalar return on Linux x86-64 and Windows DWORD. Count subscript and
address separately and include the logical and short-circuit decisions.
R3 to R4 allows 48 for five 64-bit field copies
including addressing, and 48 for eleven chained scalar resets.
The bounds include cancellation inside registration. They do not
price the caller past R6, a recursive or outer extrema host, or
inherited Source carry.

The Windows provider check reads the production map and linked x64
dump. It records seven sites in six callers under `actor_transfers` in
each manifest. The counts refer to bytes read and written by explicit
caller transfers or the corresponding DWORD operand width. C11 register
uses the returned address and a full 16-byte copy. Each of the six
C11 comparisons materializes two independent 16-byte operands and
passes them by address. The check follows the import thunks and binds
the two operands to the stored actor and the current result. Native
Windows uses the DWORD returned by GetCurrentThreadId. The sites are
registration, both comparisons in initializer proof, prepared and unary
thread checks, numeric owner validation and framed owner validation.
These are static sites. They do not count dynamic executions, prove
all surrounding comparison costs or certify Source carry.

The lifecycle test adds 21 REGISTER rows on fresh hosts. Three refusals
cancel at R1. On the three output shapes, each of R1 through R6 stops
both a first admission and a paid replay after explicit initializer
cancellation and ACK. The 39 stopped supports report zero work. The
fixture checks the actual RMW count after each stop, the independent
Original debit, retained delta and eventual direct host resumption.
The provider verifier reconstructs those rows from the earlier three
host prefixes and requires the same single cumulative debit.

### Native actor replay

For a Windows PR build, download and extract the Actions artifact
`k3-msvc-<checkout SHA>`. Verify the artifact digest against Actions.
Fetch the exact PR test merge locally and run the verifier from the
corresponding implementation HEAD.

```sh
git fetch origin "refs/pull/$pr/merge"
python scripts/ci/k3_routes.py "$extracted" FETCH_HEAD
```

The checkout must be HEAD or a test merge with HEAD as second parent
and the same tree. Both MSVC providers must name that checkout and tree.
A new base or head can invalidate a prior test merge. Rerun on the new
revision if that happens.

The verifier re-reads the linked map and disassembly, matches the seven
actor sites, and recomputes per-call read and write bytes for 22 ordinary
and 22 batch calls. Each native test executable enables thread-local
counters only during the public operation and its retries. Its public
output must match the fixture with counters disabled. The production DLL
provides operand widths and the test archive provides execution counts.
The two initializer comparisons have the same operand widths and separate
counters. JOIN and batch can reach different comparisons. The native
manifest also retains 132 independently checked payment windows. Neither
transfer bytes nor these windows establish a complete scalar upper or
carry proof for the linked DLL.
