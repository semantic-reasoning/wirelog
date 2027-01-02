# Default K3 return and reentry

This worksheet covers the successful return from a retained Native child to
the next public STEP. It starts with the actual generic OPERATION observer,
its stable admission and a continuation with the same child, Original,
thread and generation. No actor runs application code within the ledger.
The moment at which the application calls STEP again may be arbitrarily late.

The public caller moves the same live generic observation into the admission
slot under the admission mutex. The BANK records the slot at construction and
publishes its saved generation only on a successful generic move. The fast
checkpoint compares the slot, actor and real active generation, then performs
a neutral cancellation RMW on the actual private OPERATION control. Neither
the controller nor a Native authorization escapes Core. Settlement or another
transfer revokes the saved generation. A stop returns through the full locked
generic checkpoint, which preserves the actual financial report.

## Complete calls at the pending admission boundary

The Linux Clang gate `ci_k3_call_bounds` uses the production translation
units from the Meson compilation database. Its [ledger](../../../scripts/ci/k3-call-bounds.txt)
lists the upper for each path, then the local cost of each reached
statement. Nested functions contribute their own local costs on **each**
call, including the two exclusivity checks. The gate compares predicates,
branch choices, callees, stores and returns with this independent review
surface. A new loop, indirect call, unknown callee, missing return or
changed guard requires review. Negative fixtures also exercise recursion
and a one-unit overflow.

Use the [scalar convention](../2299/STRING_SOURCE_CARRY.md). Include
literal and identifier reads, explicit casts, destination addresses,
stores, load and arithmetic operations, direct targets, decisions, calls
and returns. Count both operands of logical expressions even when C
skips one. The resulting overestimate gives no observation credit.
Lease initialization costs 12 scalar stores, 11 implicit zeroes and the
explicit null expression. Count a handling cost for the comma and void
expression left by the disabled meter. Expand both mutex wrappers. Only
the actual system mutex calls and atomic interiors are opaque. The
pthread ledger normalizes the two equivalent mutex names and success
constant after counting their arguments. This is a source bound, with
no credit for optimizer elimination or elapsed time.

| Complete public call, from function entry through return | Upper |
| --- | ---: |
| STEP, foreign actor with a parked context | 169 |
| STEP, foreign actor after ACK birth refusal | 193 |
| STEP, foreign actor with a live ACK | 197 |
| STEP, busy admission without a stopped ACK | 181 |
| STEP, busy admission rejecting financial reentry | 224 |
| STEP, immediate repeat of a committed ordinary JOIN | 256 |
| Snapshot and try_destroy during pending STEP, no source ticket | 208 and 142 |
| STEP, Snapshot and try_destroy on admission lock failure | 117, 142 and 50 |
| Unsupported controlled STEP and Snapshot | 73 and 114 |
| Null STEP, null Snapshot and try_destroy with an empty slot | 52, 6 and 12 |

For an ordinary JOIN the no-fail STEP commit can record an inert,
published result after validating the retired transaction and a clean
denial report. The bit belongs to idle admission. A generic operation
clears it before release, including a mutation or callback replacement.
A successful Snapshot admission clears it before dispatch. A STEP
miss clears it before retirement or dispatch. Neither an adopted
Snapshot transaction nor a C1 completion can grant it.

The repeat checks idle admission, pending ownership, both parked channels,
ACK, the financial head, input status and the real active Original ID.
It releases admission after writing only the local disposition. No
attempt is issued, no callback runs and no work is refunded. On Linux
C11 and POSIX the wrapper costs 37, scoped caller 42 and local admission
116. The lock, unlock, active ID and lease-end bodies add 61. The sum
is 256 from entry through return, with a one-unit overflow fixture.
The preceding commit and the first STEP after invalidation are outside
this bound. The hooked history checks two consecutive hits, then input
removal, Snapshot and callback replacement on successive passes.

The Snapshot refusal ledger expands both callback choices separately.
For each choice the caller accounts for selection of the local entry
slot and the return guard. The pending path also checks whether this
call owns a guard to finish. The pending, lock-error and unsupported
paths all refuse before issuing a guard or changing the active set.

For the pending cases the caller holds a valid controlled session.
No retirement lease has been installed on this invocation. A pending
STEP excludes Snapshot and CLOSE. The foreign parked check runs only
under idle admission. It may refuse, never authorize a continuation.
The original actor still authenticates its actual slot and generation.
Previously the foreign parked path traversed retirement setup and both
lease cuts. Expanding that path gave 327 even with no retirement ID.
The regression performs three consecutive STEP, Snapshot and checked
CLOSE refusals on another thread and checks no callback, slot loss,
new ACK sample or ID change before resuming.

On owner reentry with a live ACK the complete successful poll costs 87.
The foreign and owner paths share the prefix through the call front.
From 197 remove the foreign poll body (19), checked unlock body (7)
and mutex unlock body (15). Keep all remaining post-call costs as
slack. Adding 87 gives **243** through the return of the successful
owner poll. Only the real cancellation sample is an observation.
This bound ends before dispatch.

### Consecutive BANK payments on a fresh lane

For the generic, lexical and locked metadata runners,
`ci_k3_call_bounds` expands the successful BOOT and CURRENT debit
expressions with the production Linux C11 and POSIX mutex wrappers.
The same lane owns both stores. Its capacity is positive, its saved ID
matches, no host or outer Native loan is installed, cancellation is
clear, and neither charge fails. The success path traverses every
operand of the guards. The scalar convention counts source operations
even if an optimizer removes them. System mutex and atomic interiors
supply no work.

The previous direct pair cost at most 167 from one consumed store to
the next. The complete successful BANK charge costs 157, including
both wrappers, and the next decision and call cost 10. The two
identical charges contribute one suffix and one prefix, hence one
complete body. Even with no incoming carry, the CLOSE reserve-release
policy's 208 followed by 224 needs at least 176 between stores.
The old pair left at least 265 outstanding.

Before authorizing CURRENT, BANK now checks the invocation's context,
actor, report state, actual BOOT receipt and published generation. A
stale claim refuses the action. The existing FINISH checks the real
report, and the next invocation must acquire its own lane. The test
understates the claim on three consecutive CLOSE invocations, checks
zero callback deliveries, then checks one successful successor.

| Success path | Between corresponding cancellation checks, upper | Between corresponding positive stores, lower |
| --- | ---: | ---: |
| Generic | 246 | 224 |
| Lexical and locked metadata | 247 | 225 |

The [checked ledger](../../../scripts/ci/k3-call-bounds.txt) records
the two statements, their branch choices and the expanded callees.
Remove the first call front and the synthetic fallthrough. Subtract
one complete charge for the repeated parts before and after the two
corresponding events. This includes the CURRENT wrapper's return in
the upper, although the return occurs after the second event.
For the lower discard 22 units from that sum. Discard seven for the
disabled meter and receipt expressions including the comma, eleven
for extra logical-operator decision costs, one for the wrapper return
and three more for slack. All other operands execute on these named
successes, including both sides of the positive-limit test. The two
compound assignments count a destination, old value, right operand,
addition and store. No matching operation is counted twice.

For any combined incoming carry x up to 256 just after BOOT, a CURRENT
price W up to 224 leaves at most max(0, x − 224) + W, at most 256.
This local proof gives no credit on refusal. It assumes the incoming
bound, and excludes first admission, other issuers, larger test prices,
the callback and its CLOSE payment. It cannot establish the whole
caller or Windows bound.

### Unhosted lexical BEGIN

For a lexical action and a constructor with neither a loan nor a parent,
Core checks for a recursive host, outer Native issuer and bridge. With
all three absent, `source_metadata_start` holds BANK through context
installation. A fixed settlement preserves the private id of one, class,
attachment, reference pair, inactive publication and fixed limit under
that exclusion. Only a lexical request on a quiescent lane can consume
that proof. Other reports and all metadata requests still take the control
lock and check the full tuple before resetting the private counter. The NULL entry selects
the same neutral cancellation read as generic BEGIN. BOOT still decides
whether work can proceed. Both issuers publish private generation one
directly. An unhosted lexical action rechecks the host after dispatch and
uses the locked constructor settlement only if still unhosted. It verifies
the saved generation, actual debit and report, samples before retirement
and verifies the previous active ID returned by the exchange. Hosted calls
retain their outer progress and publication callbacks.

The rejection fixture presents both issuers with extra references,
a transferred owner, an active attempt, an unverified report, foreign
controls at exhaustion and during a live successor, and a changed limit.
All must refuse before dispatch and preserve the previous accounting.

On a non-nested controlled columnar C1 Snapshot with a callback, the
first fixed OPERATION payment stays linked through backend entry. The
first bind or state read ends it before acquiring BANK for a new action.
An earlier return settles the same context in the caller. A stop before
the debit consumes zero. A stop after it or at preflight exit consumes
ten. No authority reaches a tuple callback. Other unhosted fixed
observations use the locked constructor settlement immediately and
retain the actual final checkpoint and report verification.

A shorter rearm can leave the largest connected interval equal to the
largest single membership slice. To catch resets at an overlapping BEGIN
or FINISH, the probe independently adds the disjoint LIVE slices and
compares the running sum and peak with the direct counter at every
membership edge and access. A nonempty vacant slice clears both sums.
BOUND includes the reconstructed peak and count of nonempty joins before
the unary phase and delta fields. Every evaluating batch call must
exercise a join. Both methods retain all vacant work in the whole-call
count and give no payment credit for these diagnostic boundaries.

### Rotation of a settled pair

Admission exclusion and the
[private pair protocol](../../THREADING.md#admission-private-financial-pairs)
protect both members during exchange. The caller checks both active
publications, reference counts, attachment owners and the previous
completion. The exchange needs no new controller lock or owner transfer.

For recovery, Core takes the exact 672 pair from the authenticated
operation admission. A successful 224 FRAME_OBSERVE payment and backend
validation now precede the exchange on the same live frame. Three neutral
cancellation RMWs check that frame's active generation, before the call,
after the pair's home and threshold checks, and after the caller binds
the result. The middle sample precedes both exclusivity checks. There is
no callback between these checks and the swap. Even on its last generation
the distinct 256 frame settles only after the third sample. The second
FRAME_OBSERVE remains in place on success.

The ledger charges the full caller assignment, the full recovery wrapper
and both endpoint sample bodies to each adjacent interval. The successful
bounds are **187** through the middle sample and **232** from there through
the last sample. The observations authorize no new work and provide no
refund. Costs before the first sample and after the third remain outside
these two bounds.

### Emergency exchange under a surviving obligation

Emergency exchange follows the 256 generation's FINISH. In the prepared
`reserve` history the last 157 has settled, while the same live Native
grant spans the swap. In the failed Native constructor proof a distinct
lexical body is still active. Its successful checked observations bracket
the swap. Neither FINISH nor rotation is a successful observation.

The [pre-fix ledger](https://github.com/semantic-reasoning/wirelog/blob/930ed575/scripts/ci/k3-call-bounds.txt)
gives 229 and 227 for the corresponding call expressions. To derive a
**lower** bound on these particular successful paths, inspect the branch
choices. Every failure disjunction runs to its last operand, both
exclusivity conjunctions run to completion and the identity and 256
branches take the recorded arms. Every counted call runs. Drop two
explicit casts, the implicit wrapper return and one unit each from
the two slot reads and two slot writes. This leaves at least 222 for
the Native call and 220 for the body call.

* Native adds the final-ID test (4), next call front (3), held test (2),
  inner call front (8), generation guard (10) and active ID accessor (9).
  The interval costs **at least 258** before the next cancellation RMW.
* Body adds the final-ID test (4), the next body call front (3), null
  and three live-body tests (3 and 17), checked sample front (9) and
  active ID accessor (9). Even omitting the ownership guard and caller
  stop tests the interval costs **at least 265**.

Core now forwards the exact live control and generation through the
exchange. An intervening neutral RMW grants no new work. The checked
body sample still latches a concurrent cancellation. On Linux C11 and
POSIX the ledger includes both caller tails and the generation guards.
It bounds Native at **208 and 214**, and the active proof body at
**251 and 249**. The suffix omits the middle sample's ID guard, which
precedes its cancellation RMW. Both parts include its RMW expression.
A changed live argument or an eight-unit suffix increase fails the gate.

For metadata and body-free proof with a retained Original the two
enclosing bounds are **185 and 232**. The three samples use that
Original on the same actor and active generation. The enclosing bounds
start at the first held call and end at the last one. They exclude the
selection guard and the return to the outer caller.

With no live grant or successfully observed body there is no such cut.
The bare rotation costs 193 and the wrapper 223. The call expressions
alone cost 229 for zero-only ACK, metadata and absent or stopped body,
and 235 for a missing held grant. Their outer bounds remain open.

### Correlated payment windows

For a covered window let x be incoming Source plus Native carry, with
both components nonnegative and x at most 256. A priced store with a
disjoint performed floor L and work W maps x to max(0, x − L) + W.
Every prefix therefore has the form max(B, x + D). Start B and D at
zero. Update B to max(0, B − L) + W and add W − L to D. Check
max(B, 256 + D) at every prefix, including a final payment before
rearm. The receipt checker compares this expression with the actual
inherited set for every checked window. An accepted window preserves
the input domain, so any legal repetition of those same windows also
preserves it. Denial, FINISH and rotation are the identity. No positive
payment or floor is inferred from a refusal. Existing HOST384 and setup
exclusions remain as described in the issuer worksheet.

These bounds cover the listed calls on Linux C11 and POSIX. They do
not certify a sequence of refusals as a new Source cut, the complete
successful STEP or Snapshot, or the Windows profiles. In particular,
the earlier successful reentry worksheet below predates the current
admission guards. Its central row requires re-expansion before use on
this implementation.

## Snapshot admission and classification

For an ordinary controlled JOIN with a callback, an idle admission
without a retained ticket, parked subject, financial head, outer scope
or saved COMPLETE result may need a state scan and static preflight.
A single OPERATION observation owns these reads. The admission mutex
protects the first scan, then the active operation protects dispatch.
The lexical slot belongs to the invoking thread and session. It is
unlinked before settlement. Rejection settles under admission or
before public release. A pending metadata bind or observer error
settles before its own issuer runs. Successful preflight settles
before creating the Snapshot financier and before Original BEGIN.

The generic OPEN charges its established ten once. The pre-debit and
post-debit cancellation fixtures expect respectively zero and ten,
including the final preflight stop. All twelve denials preserve the
previous Original report or its absence. Each of the three evaluating
ordinary histories adds exactly one BANK generation with one store
and one matching FINISH of ten. Original totals, other private totals,
callback payloads and public return counts are unchanged. No unused
capacity or failed observation offsets the debit.

An immediately preceding completed STEP can instead provide the
ordinary read-only classification. This dispatch consumes a single-use
permission before the backend can start Original or deliver a tuple.
The raw backend cannot acquire it during completion. For an evaluated
JOIN the return classifier can borrow the still-active Snapshot payer
after Original FINISH. It restores the incoming observer before unbind.
A pending terminal phase or failed settlement retains the public scan.

The 18 Snapshot histories now reject any whole-call gap above 256.
Separate mutations exercise the interior and return of each evaluating
history. These are checks of the instrumented lower bounds. The
successful traces alone cannot bound the upper or certify all carry.

## C1 JOIN post-FINISH return

The columnar endpoint authenticates the exact current receipt before
opening a separate lexical OPERATION for the subsequent return. The
earlier observation has been settled. Its verdict is immutable. The
return guard cannot reopen Original or fund a terminal action. Each
of the three successful evaluating STEP traces has 48 such guards.
Each guard pays the existing fixed ten once, adding 480 to the BANK
stores and reports for that call. Non-BANK receipts are unchanged.

The current thread owns the linked context until pending pin publication
or committed ACK. At HANDOFF an unsuccessful OPEN or a failed final
precommit sample leaves the same ticket pending. After successful
precommit observation the mandatory commit and release run to completion.
Even a late stop remains visible in the guard report. The five injections
exercise zero or ten paid units, preserved Original, retry on the same
ticket and a stop during irrevocable release. Every guard retires before
admission is released. The reentry hint requires a pending owner, no
competing channel, a complete financial head and successful settlement.
The next actor still passes the admission, busy and actor checks. A
binder or result descriptor goes through ordinary selection.

## C1 JOIN initial bind

Before Original activation, deferred C1 binding can use the existing
bounded role protocol. Keep the admission observation live until the
first pending bind is published. Only reuse a complete head after
excluding competing owners and a failed final observation. Check busy
again under the next admission. The four role publications use a BANK
cookie for the exact parked context, so a different thread may claim the
next role. The last standby becomes the regular paid C1 observation
instead of an unpaid ordinary entry. A bind with a live Original stays
on its existing path.

The fixture cancels the first standby, drains the stopped attempt with
no payment, retries on another thread and takes back its live standby.
The cursor advances from one to two to three before publishing an operation ID.
The connected lower-bound regression checks both ends and the interior
of all nine C1 STEP calls. A synthetic 257 in each interior fails even
when both endpoints and every receipt are intact. The successful bind
adds no payment or generation relative to the previous C1 binder. These
checks do not establish independent upper bounds.

## Checked JOIN CLOSE preparation

An admitted checked CLOSE with a BANK and a prepared backend opens one
lexical OPERATION before invoking the backend. Its own ten-unit debit
covers the guard. It cannot pay a child action. The outer link remains
live through the controlled drain and arrangement teardown. The current
CLOSE metadata link and its enclosing guard are sampled independently.
Under the BANK lock only the current thread's generic OPERATION receives
the two extra held reads around the action. No cancellation sample
changes the child's verdict or replays a paid terminal action.

Settle the guard before the emergency grants are released. Earlier
refusals settle it on return from preparation. Cancellation leaves the
same slot parked. The hooked cases stop on both sides of the payment
and on final settlement, then retry to a single successful destruction.
The four success histories each add one BANK generation, one debit and
ten reported units. The independent private maximum remains at most
256, including the 19 terminal actions after Snapshot. A second gap
and a matching debit/report shortfall are rejected in every history.

The preparation guard ends before BANK retirement. A distinct paid
lifecycle generation covers the later observation points. The connected
measurement includes the final BANK release and committed destruction.

## Fresh ordinary STEP

A fresh ordinary JOIN with no pending turn or active Original opens
a separate OPERATION under admission. It reaches the shared static
preflight and stays linked through the pending first bind or the
classification of a quiet successor. The immediate repeat of the
inert committed STEP still exits before OPEN. The pending bind takes
the same verified reentry path as the initial C1 bind. The completed
owner consumes the actual Source verdict before publishing its pin.

Three evaluating calls and three quiet successors of Snapshot each
add a single ten-unit BANK debit and matching report. The latter
retain their zero-work Original. The 14 Original accesses at this stage
became 15 with the plain BEGIN observation described below.
The guard has its own samples at binding and after Original FINISH.
No later read-only Snapshot reissues the admission. The fixture
refuses initial admission on either side of the debit before retry.
Neither cancellation nor an extra balanced debit can stand in for
successful entry.

## Ordinary STEP after FINISH

An evaluating STEP can return repeatedly after Original FINISH. In the
three ordinary histories the old gaps counted 15,486 and 6,655 apiece.
The first starts at the Original clear. The second starts at settlement
of a delivered role. Both include public reentry and end at Native rearm.

After the successful Original retirement, a reserved completion selects
a distinct OPERATION for capture. A refused OPEN retains the verdict.
The endpoint consumes it before a separate guard can cover the pending
pin. With no live Original, retirement or parked role, admission may
use the complete financial head on the next turn. A delivered turn
rechecks the parked slot after settlement. Before terminal REBEGIN,
settle the generic observation. A stop returns to the same pending
owner without starting terminal work.

Each evaluating STEP adds ten post-FINISH generations in the ordinary
fixture, in addition to its initial admission. Each pays and reports ten.
The twenty terminal actions retain 83 samples each and a peak of 218.
The observed whole-history maximum is 255 across all nine ordinary
STEP calls. The checker rejects a 257-unit interior or return gap in
each evaluating STEP and a duplicate debit even with a matching report.
Cancellation at capture and endpoint OPEN checks the same pin and
seven Original fields before retry. Cancellation at delivered release
retains the pin but disables direct financial reentry. None of these lower bounds establishes a whole-path upper.

## Construction and committed storage release

The admission owns a private control in a stable slot. A fresh positive
Source birth creates the attachment after Original attachment and before
BANK creation. As for Snapshot funding, a lost identity claim is retried
without credit. Charge the ten units for opening the observation before
dispatch, sample the same occurrence through construction and settle it
before returning the session. Failure unwinds the actual attachment. The
Snapshot reservation remains a separate zero-consumption generation.

A prepared CLOSE retires BANK first. It then rearms the private slot by
owner, allocation identity, completed attempt and exclusive references.
A payment refusal or unsuccessful transfer settles only this attempt and
parks the same session. Retry does not require a surviving BANK. After
transfer there is no fallible admission or BANK work. A late stop is
reported during mandatory FINISH without retrying freed storage. Detach
the private owner before freeing admission. Original retains its own
attachment until backend storage has been released.

After the last generation settles, the same exclusive owner can replace
the exhausted allocation before transfer. A lost identity claim, failed
allocation or failed mutex initialization leaves the old report attached
and CLOSE parked. A successful birth starts at one on a fresh identity.
It owes its own payment and report even if the transfer later fails.
Both JOIN fixtures force two successive exhaustions, all three birth
failures at each boundary, and a final successful release.

The synchronous backend borrow is thread-local. Dispatch replaces it
even for an uncontrolled nested session and restores the previous owner
before FINISH. The progress checks only read cancellation. They neither
pay for nested work nor change its existing Native authority.

The two production success fixtures each create two sessions. For every
session the diagnostic follows the same unique allocation from generation
one through generation two. Each generation has exactly one positive
ten-unit payment and a matching report. Separate hooks cover allocation
and mutex failures, refusal before and after payment, two consecutive
transfer races after BANK retirement and cancellation after commit.

On both Linux providers the connected creation prefix is 243 and its
suffix is 30. The largest individual constructor slice is 249. The
checked CLOSE prefix is 219 and its suffix is 78. The 44 connected
histories have no measured interval above 256. The ordinary and batch
maxima are 255 and 256. These scalar lower bounds do not establish
upper bounds, including contention on the identity counter, deeper cgroup
trees, larger plans, overlapping owners or correlated carry.

## Expanded scalar counterexamples

The preceding lower counts are from the historical probe. The same
production fixture now maintains a second clock. Every candidate boundary
closes both intervals together, including on the last return. A retry
closes neither. EXPANDED gives the operation, interval count, work, peak
and number above 256. It retains the original scalar count and adds one
for each internal call target, evaluated explicit cast and directly loaded
member, the evaluated member address on assignment, and simple internal
returns including their operand. The independent assignment fixture
counts two for the destination member, three for the loaded source, one
for a cast and one store. A skipped right operand contributes nothing.
This baseline omitted fixed arguments. Complex argument expressions,
aggregate widths and unexecuted branches remain incomplete. This is still a lower count.

The additional count exposes excess work between lexical child FINISH,
report validation, disposal and the next caller observation. Observe
the caller only through the live actor binding, including at STEP scope
initialization and Snapshot progress. The three clean batch STEPs after
Snapshot had 28 explicit Original progress samples and 29 accesses
including the existing controller access before the plain BEGIN change.
At `6c101707` they have 30 accesses. At the earlier revision, removing just the
observation after child FINISH restored the previous counts. No additional payment or
permission results. The linked issued context and the active JOIN frame
supply separate observations during setup, cleanup selection and filter
batch drain.

| Expanded lower | Before, excess intervals | After, excess intervals | Affected calls | Peak |
| --- | ---: | ---: | ---: | ---: |
| Ordinary | 3,496 | 1,304 | 19/22 | 487 |
| Batch | 123,282 | 1,651 | 22/22 | 446 |

The writer and row-copy paths had passed a null observer while preparing
the mutation set, including a peak of 487 from the accepted copy charge
through initialization to the next charge. The controlled path now passes
the actual control and generation. Observe the held attempt during
initialization and scalar retirement validation. Recursive grants retain
their existing path. A framed JOIN also observes the active caller before
checking the three unary entries. The expanded counts then fall to 937
ordinary intervals (peak 387) and 1,462 batch intervals (peak 412).

A C1 validation callback still receives no BANK authority. Sample
the linked caller before that callback. After a staged presentation,
only a test callback can separate the two adjacent retirement checks.
Production keeps the one before release. The same two histories now
contain 808 and 1,132 expanded excess intervals respectively. The peaks
remain 387 and 412.

The OPERATION now spans its own context retirement. Under BANK exclusion
the issuer samples the published generation, links the paid context and
samples again. On return it keeps the generation active through report
construction and unlink, then takes a neutral read before publishing
inactivity. No reader can start a successor before BANK unlock. A late
request cannot change the fixed report. Bind and STEP setup use the linked
context, including before the final status check. Bootstrap under CLOSE
uses the separate CLOSE guard. Scalar recipient checks and terminal
transitions sample the existing actor binding without consuming a new
permit. The 44 ledgers and all per-occurrence terminal read counts agree
with the preceding revision.

A nonrecursive framed JOIN previously dropped its observer during private
batch drain. Pass the caller's live pair into writer validation, release
and final clear for serial evaluation, filter and merge. No observer is
saved across calls. The separate recursive funding path still enforces
its charges and the original unobserved entry still passes a null pair.

This leaves 324 ordinary and 572 batch intervals above 256. The peaks
remain 387 and 412. Of these intervals, 236 include work with no active
generation. An overlapping attempt does not establish ownership of the
remaining work.

On a settled STEP reentry the publisher has already excluded a live
Original, terminal sample, retained subject and retirement lease. A
matching published role still checks identity, session, busy state and
actor before opening its own OPERATION. No previous payment is reused.
This removes 69 batch gaps between settlement and reentry. Together with
the lexical changes there are 316 ordinary and 474 batch excess intervals
(peaks 382 and 405). Of the 790 remaining intervals, 136 contain work
without an active generation.

The prepared parent now checks the bound caller on both sides of its
ACK. A filter checks the current JOIN frame before program retirement
and before returning its progress status. Reader initialization, observer
build and credit, writer retirement and token movement sample the actual
held generation. During relation construction the lifecycle borrower
covers the transition from allocation to identity and reservation setup.
These neutral reads do not establish new payment or publication authority.
All 44 ledgers agree with the preceding revision. The remaining expanded
excesses are 220 ordinary (peak 379) and 282 batch (peak 405), including
136 intervals with work outside an active generation.

The larger count refutes the complete bound on these histories even
where the historical count alone no longer does. The gate rejects either
kind of excess and still requires a separate upper proof after both
reach zero.

## Whole success histories and replacement neighborhoods

The earlier local 254 recovery expression was **insufficient** for the interval.
In the implementation at b8e36726 the successful threshold check adds
eight, the result bind one and its test two. The subtotal is 265 before
the FRAME_OBSERVE tails. An upper above 256 leaves the path open.

Run the diagnostic from the repository in the project's Python environment.
Use a separate static Clang build per provider. The diagnostic retains a nonzero exit until the
independent upper proof is supplied, even when there are no measured
counterexamples.

```sh
for provider in native posix
do
    CC=clang meson setup "build-k3-$provider" --default-library=static \
        -Db_lto=false -Dthreads="$provider" --buildtype=debugoptimized
    python scripts/ci/check-k3-success.py "build-k3-$provider"
done
```

The normal Meson test `evaluation_k3_calls` has two independent controlled
sessions. One evaluates a nonempty two-JOIN chain with signed delivery
through STEP. The other evaluates directly through Snapshot. Each removes
and reinserts one input and checks literal output, a positive completed
report, a subsequent clean STEP, a read-only Snapshot and checked CLOSE.
The diagnostic relinks the fixture with the normal production archive
without fault hooks, then compares the same fixture against a temporary
instrumented copy. A different tuple, sign, callback multiplicity,
terminal status or continuation count fails the comparison. Counts below
exclude the client's input edits between operations.

The probe uses Clang's preprocessed C AST. It counts a **subset** of
the scalar convention, including function entries, reached simple
declaration stores and call-free predicates, assignments and loop tests.
It omits argument and return overhead, most member loads, expressions
containing calls and opaque interiors. It takes only the mandatory left
side of short circuits. A candidate boundary is a cancellation access or
a potential payment store in the controller. Even a failed or unrelated
sample may split the trace. This optimistic split gives **no** credit
against the accounting contract. Neither a small count nor a matching
result proves an upper. No hardware-instruction conversion is used.

Production CALL lines give the API, result, number of invocations, number
of candidate boundaries, total, entry prefix, peak including both ends,
return suffix, peak endpoints and the function crossing 256. EAGAIN
keeps the open interval. No successor call is charged for the client's
time. The forced-generation histories separately use test objects,
including test callbacks, to locate every replacement site. SWAP lines
give the caller, previous candidate, counts before, inside and after the
replacement, and next candidate or public return. For a live exchange, HEAD
ends and SWAP starts inside the call at the middle sample. The probe
requires a matching live controller identity and generation at all three
samples. The missing outside portion at this shared endpoint is zero.
These diagnostic rows
include test overhead and use individual public calls. They establish
reachability only. An observed held grant does not service Source.

### Counterexamples on the rebased production sources

Through 706dd881, Linux x86-64 Clang 23 C11 and POSIX produced identical
results for these histories. The 22 completed operations included 11,150
EAGAIN continuations. The temporary instrumented objects use -O1 and the
production preprocessing flags. These are partial counts before any
external or prepaid boundary classification.

| Complete operation | Peak counted work | Location |
| --- | ---: | --- |
| Creation | 5,674 | Entry to return |
| Evaluating STEP | 21,963 | Generic zero sample to the next locked charge sample |
| Evaluating Snapshot | 5,115 | Locked payment to the next locked charge sample |
| Clean STEP | 7,355 or 11,331 | Entry to return |
| Read-only Snapshot | 1,703 or 1,756 | Entry to first candidate |
| Checked CLOSE | 60,862 | Last locked payment to return |

### Isolating a real violation after evaluating Snapshot

Each production CALL has a PAYER row. Its fields are API, number of
activations, Original attempt ID (zero if absent), Original candidates,
Original peak, issuer of the largest other peak, that peak, number
of bound terminal attempts, matching terminal reads and the largest
interval on those attempts from publication to retirement. STEP and
Snapshot identify the Original through the session. For each active ID
publication the probe starts a separate interval on that controller
address. Clearing the ID ends the interval. Reusing the address or ID
does not join attempts. Only cancellation accesses and positive payment
stores on that controller split its spans. The probe retains the active
set across EAGAIN and rejects overlapping publications on one controller
or a live attempt at terminal return. This serial fixture does not
establish ownership of all intervening work. Another controller can
finance a nested operation while the Original is live.

An unchanged STEP after an evaluating STEP has no activation. After
evaluating Snapshot it now has two activations, a paid admission guard
and a zero-work Original. The Linux probe counts 245 before the first
cut and 145 after the last. The largest partial slice is 251 for the
guard and 90 for the Original. Fourteen held reads cover the Original.
These are diagnostic counts. The additional BANK samples at binding,
bootstrap, frontier and cold DONE change the expanded costs. Neither
of the two historical worksheets below establishes a current upper.

Before the admission guard, this successor had one activation. Before the fix, attempts 2, 5
and 8 each ran **1,174** counted units from publication to retirement
without a payment or observation. The dispatch through the committed
transaction and FINISH alone accounted for 1,104 between the BEGIN
return and the FINISH call. There was no other grant, callback, input
edit or public return in that span. This exceeds 256 on one live
Original even excluding the unowned ends of the 11,331-unit call.

For the resident JOIN's quiet adopted DONE transaction, STEP retains the ordinary
BEGIN, owner binding and FINISH but skips repeat producer dispatch.
Any cold binding keeps the observed DONE checkpoint on each unchanged
STEP. The following historical measurements cover only the earlier resident path.
Thirteen neutral held observations sample this same Original. They do
not authorize a charge or change the completed result. All three attempts
have zero consumption and no delivery. A wrong attempt or an injected
257-unit gap fails the diagnostic. The earlier entry prefix was 12,687 and the
suffix was 2,073. The largest live partial count was **69**.

### Historical quiet STEP expansion before the admission guard

The following worksheet applies only to attempts 2, 5 and 8 on the two
Linux providers. The committed transaction is already adopted, there is
no unbound parent, the recursive bootstrap and prepared retry tests are
false, the ordinary FINISH path owns the current ID and the mutex calls
succeed. The two producer loops are never entered. These are the branch
choices of this reproducer. A changed predicate or route needs a fresh
expansion.

Expand the preprocessed expressions on this path, including each nested
call. Count direct targets, decisions, returns, stores and argument
expressions. Include even the address and load for destination members,
one entry per function, both costs of every enclosing logical operator
and the actual operands reached by short circuit. Charge declaration
initializers at the declaration and the whole call front at the caller.
The held sample and active ID accessor contribute 33 through the RMW
and 3 on return. Include the preceding tail and the next front when both
exist. The 17-unit system mutex wrapper includes the system call front.
As in the call ledger, exclude only the opaque system and atomic interiors.

| Successive endpoints | Local and nested contributions | Subtotal |
| --- | --- | ---: |
| Publication to first sample | BEGIN 24, unlock 17, drive 25, sample 33 | 99 |
| ID binding | Drive 35, samples 36 | 71 |
| Abort intent and completed owner | Drive 117, samples 36 | 153 |
| Parent binding | Drive 48, parent live 51, samples 36 | 135 |
| Handoff and old receipt | Drive 61, samples 36 | 97 |
| Bookkeeping | Drive 28, cold binding test 4, samples 36 | 68 |
| Finish selection | Drive 9, mode 42, main 19, debt 41, close 17, parent 51, samples 36 | 215 |
| Error dispatch | Mode 42, dispatch 19, samples 36 | 97 |
| Inner finish admission | Mode 15, inner 21, debt 41, close 17, samples 36 | 130 |
| Bootstrap | Inner 17, bootstrap 66, reduce progress 68, samples 36 | 187 |
| Retry | Inner 26, retention 8, custody 83, samples 36 | 153 |
| Frontier | Inner 69, frontier 34, retirement 8, inactive Original check 40, private checks 20, samples 36 | 207 |
| Receipt checks | Inner 83, completed owner 17, samples 36 | 136 |
| Last sample to active ID clear | Tail 3, inner 16, FINISH 167, lock 17, stop 10 | 213 |

The additional bootstrap tests cost at most 14. Allow four per
single member predicate and six for the terminal flag through admission.
The other branch tests only the absent Snapshot binding after the STEP
predicate (four plus at most eight including both logical operators).
At the frontier, allow nine for the private STEP and open predicates
and eleven for admission and its terminal flag. Neither path invokes
a private observer on this quiet Original.

Allow an additional 40 in **every** row. This covers 11 for duplicating
the sample expression across its split, 10 for the ID publication front
and 19 for result transport. The two-field BEGIN result crosses three
returns and a binding (at most four scalar reads or stores per transfer).
The dispatch pair crosses one return and a binding in a separate row.
FINISH writes the seven completion fields before clearing the ID, with
the field initializers already expanded. Its own result returns after
the clear. The largest sum is **255**. This manual bound is local to the
live witness. The automated diagnostic checks the shape and partial
counts and does not enforce the expanded worksheet.

The previous 23,129 STEP span crossed public returns. Its longest
Original-only slice counted 22,506 on turns 2,551 through 2,553.
The trace at 2e7ed68c entered `wl_session_source_status_observe` 114
times within this slice. Counting only entry and the read and binding of
the TLS scope gives **114 × 3 = 342**. No other controller was active
and there was no matching observation across these retries. This is a
production violation independent of the diagnostic's other counts.

The admitted ordinary JOIN now binds its Original separately from the
Native cleanup attempt, including the early BEGIN during dirty Snapshot.
The actor retains it across EAGAIN, checks the active ID and drops the
binding on completion. During the step reset the ID is retained outside
the header and the Original is sampled between clears of up to 64 bytes.
No payment, ACK or stop verdict is inferred from these neutral reads.
The largest Original-only slice in the two histories is now 206.
This partial count is not a whole-call upper.

### Historical cold JOIN checkpoint before the admission guard

The sealed `third` and loaded `third_self` fixtures take the same held
Original path. A cold binding selects one additional action between two
samples. In both unchanged STEPs, the DONE checkpoint sees the new
attempt after six samples. FINISH reports that ID with zero work after
fourteen samples. Neither STEP scans a cold input or runs a JOIN or REDUCE.

For this additional interval, the production transaction is committed,
has no child or selected seed, and is in DONE (17). A terminal check
after the test checkpoint returns through the second frame progress
call. Both frames have no ordinary JOIN binding, retirement or reduce
cleanup. The inactive Original binding adds at most 23 per frame (call front 6,
entry 1, full predicate 15, return 1). Include the same 14 per frame for the private predicates
as in the bootstrap row above. The hook is absent in production.

| Inside the additional interval | Units |
| --- | ---: |
| Dispatch, arguments and result binding | 6 |
| Action entry, locals and both frame call fronts | 27 |
| DONE predicate and zero return | 8 |
| Both frame progress bodies, including returns | 144 |
| Held sample endpoints and expression overlap | 36 + 11 |
| Extra scalar result transport allowance | 4 |
| Total | **236** |

This interval crosses neither the BEGIN publication nor the FINISH
report. It carries a single integer result. This local calculation
does not qualify other cold paths or any entire public call.

### Forced replacement histories

At b8e36726 the five replacement sites produced 17 forced intervals. Each
of the eight recovery switches had a 203 prefix and 160 suffix. Emergency
metadata, zero-only close and the body-free proof also crossed 256 in the
fault builds. The two held returns and the proof with a body had shorter
intervals bounded by samples of a different obligation. Treating any of
these samples as a Source refund would hide the outstanding work.

Through 7c2d29f6 the same 17 switches produce 28 intervals on each
provider. All eight recovery switches have a prefix of 2, a first part
of 35, a second part of 48 or 22, and a suffix of 5. The six longer
emergency intervals remain above 256 in the fault builds. The two live
Native returns and one live proof now also have a middle observation.
The probe checks the three allocation and generation pairs and invalidates
its match across any intervening controller activation or settlement.
The production bounds above rely on the checked scalar ledger.

At `21519a30` the two root ACK switches have a new last cancellation
read inside `wl_evaluation_control_financier_finish_report_mode`, while
the generation is still active. The next locked charge and public return
remain the respective right endpoints. On both Linux providers, the
failure payment changes from 110 + 44 + 97 to 63 + 44 + 97 and ACK
completion changes from 108 + 44 + 31 to 61 + 44 + 31. The trace must
identify this read on both paths. Neither publication of inactivity nor
the FINISH report supplies an observation. These are fault-build counts.

### Live controllers in the 22 completed operations

Each LIVE row names the API and the cumulative activation ordinal on
the caller. Six pairs follow, each giving the total counted work and the
largest contiguous slice. O denotes an active Original. P denotes one
other active controller and M denotes two or more others. Classify
each unit once, at the set of publications on this actor when it ran.
An access to an active controller or a change in membership ends a
slice. Neither ending resets any other controller's PAYER interval.
A public retry preserves both the membership and the pending interval.
The fixture has no overlapping public callers.

The two sessions include 11,207 EAGAIN
continuations. The table shows totals in execution order. A and B evaluate through
STEP and Snapshot respectively. The three rounds use the initial input,
removal and reinsertion. Read denotes the subsequent read-only Snapshot.
In every row the six columns sum to CALL. Zero in the O column can
mean that a private controller was already active when Original began.

| Operation | CALL | None | P | M | O | O + P | O + M |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| A create | 5674 | 5578 | 96 | 0 | 0 | 0 | 0 |
| A evaluate 1 | 88047365 | 36131 | 1174338 | 110140 | 3452691 | 58641310 | 24632755 |
| A quiet STEP 1 | 11720 | 11720 | 0 | 0 | 0 | 0 | 0 |
| A read 1 | 13726 | 3170 | 0 | 0 | 8849 | 1707 | 0 |
| A evaluate 2 | 100727857 | 36899 | 1174338 | 110140 | 4127114 | 69611818 | 25667548 |
| A quiet STEP 2 | 11720 | 11720 | 0 | 0 | 0 | 0 | 0 |
| A read 2 | 13237 | 3170 | 0 | 0 | 8360 | 1707 | 0 |
| A evaluate 3 | 113105983 | 36899 | 1174338 | 110140 | 3814895 | 79559560 | 28410151 |
| A quiet STEP 3 | 11720 | 11720 | 0 | 0 | 0 | 0 | 0 |
| A read 3 | 13726 | 3170 | 0 | 0 | 8849 | 1707 | 0 |
| A CLOSE | 70559 | 67149 | 3410 | 0 | 0 | 0 | 0 |
| B create | 5674 | 5578 | 96 | 0 | 0 | 0 | 0 |
| B evaluate 1 | 50145338 | 3337 | 11906 | 1269 | 0 | 18142373 | 31986453 |
| B quiet STEP 1 | 15175 | 14672 | 0 | 0 | 503 | 0 | 0 |
| B read 1 | 13639 | 3083 | 0 | 0 | 8849 | 1707 | 0 |
| B evaluate 2 | 53293478 | 3544 | 7191 | 252 | 0 | 20402927 | 32879564 |
| B quiet STEP 2 | 15175 | 14672 | 0 | 0 | 503 | 0 | 0 |
| B read 2 | 13150 | 3083 | 0 | 0 | 8360 | 1707 | 0 |
| B evaluate 3 | 53457776 | 3544 | 7191 | 252 | 0 | 20468312 | 32978477 |
| B quiet STEP 3 | 15175 | 14672 | 0 | 0 | 503 | 0 | 0 |
| B read 3 | 13639 | 3083 | 0 | 0 | 8849 | 1707 | 0 |
| B CLOSE | 262528 | 117389 | 94998 | 50141 | 0 | 0 | 0 |

The largest individual slices in column order were 63,297, 197,
176, 206, 251 and 251. The 63,297 is after the last CLOSE
settlement. The three 11,720 quiet calls in A have no publication.
In B the corresponding calls have a single zero-work Original,
503 units while live and a largest slice of 69. The largest CALL
peaks for evaluating STEP and Snapshot are 15,560 and 2,411.
A membership change need not be an observation. No active publication
does not establish an exemption, and a surviving Original does not
automatically pay all nested work. All 22 complete histories still
contain unresolved intervals.

### Snapshot entry before Original and full receipt reconciliation

At 840faf67, Snapshot B had a single live financier before Original
BEGIN. Its longest uninterrupted slice was 2,971 on removal and
reinsertion. This included the admission checks, producer selection
and preflight. An Original observation cannot serve this earlier
financier. During this synchronous interval the outer driver retains
the registered record. The entry checks sample its active ID at
dispatch, preflight and before binding a fresh host. Neither the
Original nor a successor inherits the elapsed prefix. The diagnostic
now requires a positive P peak of at most 256 for all three evaluating
Snapshots. The observed peak is 197 in each. This check covers neither
the mixed intervals nor STEP's separate private reentry.

Each BOOK follows the two MIX rows, naming the public operation and last issuance
ordinal. In order, the three groups below give counts of cleared IDs,
empty reports, positive stores, summed debits and reported consumption.
The probe matches each positive store to a live allocation and attempt
and checks the prior balance. At ID clear it compares that occurrence
with the completed attempt, current consumption and reported consumption.
A new publication starts a distinct record even on the same allocation
and numeric ID. The serial trace retains outstanding records across
EAGAIN. Initialization with no live ID cannot create a receipt.

| Controller at settlement | Closed | Empty | Positive stores | Debits | Reported |
| --- | ---: | ---: | ---: | ---: | ---: |
| Original | 15 | 3 | 34,534 | 4,630,056 | 4,630,056 |
| BANK | 27,431 | 302 | 62,489 | 6,973,446 | 6,973,446 |
| Other private | 86,558 | 8,125 | 252,974 | 36,243,664 | 36,243,664 |
| Total | 114,004 | 8,430 | 349,997 | 47,847,166 | 47,847,166 |

These sums check storage and settlement. They are not a shared tariff.
In particular a non-BANK private controller may serve different roles.
There is no deduction for unused capacity, zero, FINISH or reentry.
The trace does not assign disjoint work floors or authorize inheritance
beyond the correlated windows above. The CLOSE tail and independent carry remain open.

### Checking the 256 limit across a complete operation

On 3a2573d0 the two Linux providers produced the same 22 histories.
BOUND independently sums the gaps at each candidate, including the entry
prefix and final return. Each public EAGAIN retains the open gap. The
checker requires the sum to equal CALL, and the number of gaps to be one
more than the number of candidates. A call with no candidates has one gap.

There are 8,067,081 such gaps and 15,611 exceed 256 even under the
optimistic scalar count. **All 22 entry prefixes alone refute an
unconditional upper of 256.** For each one BOUND records the counts
immediately before and after the first crossing and its function.
No decision depends on rounding, a machine instruction estimate or
a payment by some other controller. A raw crossing requires a repair or
an independently justified external or prepaid boundary. These counts
cannot classify every crossing as a violation by a specific owner.
A lower count at or below 256 cannot establish a passing upper either.
The command deliberately exits nonzero.

| Operation | Entry | Peak | Return | Gaps over 256 | First crossing in function (wl_ omitted) |
| --- | ---: | ---: | ---: | ---: | --- |
| A create | 5674 | 5674 | 5674 | 1 | `evaluation_control_source_bank_create_parked` |
| A evaluate 1 | 9575 | 15560 | 129 | 2495 | `session_source_scope_initialize` |
| A quiet STEP 1 | 11720 | 11720 | 11720 | 1 | `session_source_scope_initialize` |
| A read 1 | 2282 | 2282 | 1139 | 2 | `session_source_step_observe_entry` |
| A evaluate 2 | 10343 | 15560 | 129 | 2511 | `session_source_scope_initialize` |
| A quiet STEP 2 | 11720 | 11720 | 11720 | 1 | `session_source_scope_initialize` |
| A read 2 | 2282 | 2282 | 1134 | 2 | `session_source_step_observe_entry` |
| A evaluate 3 | 10343 | 15560 | 129 | 2967 | `session_source_scope_initialize` |
| A quiet STEP 3 | 11720 | 11720 | 11720 | 1 | `session_source_scope_initialize` |
| A read 3 | 2282 | 2282 | 1139 | 2 | `session_source_step_observe_entry` |
| A CLOSE | 1777 | 63336 | 63336 | 11 | `session_source_join_original_progress` |
| B create | 5674 | 5674 | 5674 | 1 | `evaluation_control_source_bank_create_parked` |
| B evaluate 1 | 2204 | 2204 | 1014 | 2496 | `session_source_k3_progress` |
| B quiet STEP 1 | 12687 | 12687 | 2073 | 2 | `session_source_scope_initialize` |
| B read 1 | 2216 | 2216 | 1118 | 2 | `session_source_step_observe_entry` |
| B evaluate 2 | 2411 | 2411 | 1014 | 2524 | `session_source_step_observe_entry` |
| B quiet STEP 2 | 12687 | 12687 | 2073 | 2 | `session_source_scope_initialize` |
| B read 2 | 2216 | 2216 | 1113 | 2 | `session_source_step_observe_entry` |
| B evaluate 3 | 2411 | 2411 | 1014 | 2532 | `session_source_step_observe_entry` |
| B quiet STEP 3 | 12687 | 12687 | 2073 | 2 | `session_source_scope_initialize` |
| B read 3 | 2216 | 2216 | 1118 | 2 | `session_source_step_observe_entry` |
| B CLOSE | 3443 | 63336 | 63336 | 52 | `session_source_join_original_progress` |

The last CLOSE candidate precedes 63,336 units of work. The last
39 units before the private ID clears and the following 63,297 units
without a live controller belong to different LIVE slices.

### Mixed observations and debits

At e26616d9 the two mixed columns contained 18,673 slices above 256.
The largest reached 1,264 in each column. During a synchronous framed
CHILD, ordinary JOIN now binds the Native loan and Original to their
specific pointers and generations. Frame checkpoints read cancellation
only on the matching live generation. The binding restores the previous
frame before FINISH and never retains a lexical Source. A neutral read
cannot decide a stop or change the held-grant retry count. Additional
reads cover reader validation, publication after cutoff, retirement,
constructor installation, drain and Snapshot dispatch. The checker
rejects a 257-unit mixed slice in either column and requires both
classes on each evaluating operation.

MIX groups 0 and 1 correspond to O + P and O + M. A slice ending at an
access follows the observed occurrence to settlement. The first table
attributes counted work by this endpoint. Carry ends at a membership
change without an access. No other controller inherits this work.
The four columns are disjoint and sum to the corresponding LIVE total.

| Live set | Original endpoint | BANK endpoint | Other private endpoint | Carry | Total |
| --- | ---: | ---: | ---: | ---: | ---: |
| O + P | 182,409,292 | 40,012,195 | 38,988,870 | 5,426,185 | 266,836,542 |
| O + M | 63,226,416 | 15,264,708 | 88,582,109 | 9,481,715 | 176,554,948 |

The second table assigns actual positive stores to their controller
at debit time. The role comes from that same occurrence at settlement.
MIX records the serial watermark and class, carry and then three triples
of endpoint work, store count and debit amount. The checker subtracts
both payment partitions from BOOK by role and checks the remaining
balances. Neither the last publication nor an access alone identifies
a payer. A read on a different controller leaves the independent
interval intact. The largest independent intervals reached 2,461 on
Original and 15,313,618 on a private attempt. A long-lived parked
attempt can overlap another payer's work.

| Live set | Original stores / debits | BANK stores / debits | Other private stores / debits |
| --- | ---: | ---: | ---: |
| O + P | 11,710 / 943,268 | 4,020 / 36,855 | 38,407 / 6,197,851 |
| O + M | 22,515 / 3,662,992 | 57,746 / 6,917,523 | 214,482 / 30,034,405 |

### Production unary path

The original two-JOIN histories never enter the batch unary BEGIN.
Run `meson test -C BUILD evaluation_k3_batch` for a separate INLINE
pair JOIN with a streamed filter and a 64-byte batch budget. The Clang
probe additionally runs this fixture twice against the production
archive, once with private instrumentation. Both runs must match
on all public results, signed changes, continuations and successors.

Each of three STEP and three Snapshot evaluations passes through
`wl_columnar_eval_stack_auto_select` and the actual unary BEGIN.
The probe checks registration against a paid private launch, the
same Original occurrence at HEAD and SEAL, a positive 128-unit debit,
the prepaid latch before COMMIT, the transferred relation and flag,
a single host transition to RETIRE with both output pointers cleared,
and a fresh 192-unit ACK debit on the grant clearing the receipt. Only these six calls may
reach phase 7. An unfinished receipt at return fails the run.
The streamed tail suppresses the internal delta flag. The public STEP
callback still reports positive, negative and positive changes.
The [prepared lifecycle cases](CLOSURE_MATRIX.md#batch-publication-through-the-unary-receipt-2370)
cover the alternative flag, denial and cancellation.

The batch run is separate from the 22 rows above. Its mixed peaks
reach 4,068 and 4,075. Reaching COMMIT and ACK validates the execution
path while its whole cost and inherited carry remain open.

### Terminal funding after Original retirement

On d989291a the three evaluating STEPs crossed 60 long private
intervals while returning a completed owner through public retries.
Of these, 48 counted 1,955 units and 12 counted 1,946.
The Snapshot history's CLOSE crossed nineteen 837-unit
intervals. Its longest interval on a single private attempt reached
2,033 even though changes of membership split LIVE. In both cases
the Original could no longer cover a terminal action. A BANK visit
could end a LIVE slice without observing that action.

With 1f0bb091 the admission carries the terminal root value, allocation identity,
generation, actor and a resolver. The resolver checks the current
controlled step, owner, stored and live identities and CLOSE_FINISH
phase. A matching held read observes cancellation without processing
the result. FINISH still owns the verdict and successful retirement
removes the binding. No reference is added to the rebegin pair.
The OPERATION and CLOSE lanes have separate reads against their own
linked contexts. A CLOSE borrow ends before the automatic context
leaves the issuing function. Only the split issuer requests the
extra parent poll before bootstrap. It runs inside the sealed BANK
callback and cannot lock the bank, charge work or advance a group.

For each terminal observation the probe requires the next cancellation
access to reach that same controller, allocation and generation through
the held reader. It follows the publication even before the first such
read and includes the tail through active ID clear. An intervening
BANK, a public retry or another controller with an equal numeric ID
cannot shorten that interval. Each occurrence paid 128 once.

| History | Bound attempts | Matching reads | Largest interval on a bound attempt |
| --- | ---: | ---: | ---: |
| A, each evaluating STEP | 20 | 1,660 | 217 |
| B, CLOSE | 19 | 741 | 226 |

The hooked fixture also stops between STEP invocations at a pending
CLOSE_FINISH with no live Original. A different thread attempts STEP
three times. Each attempt returns EBUSY without a held observation.
The terminal view stays identical. The owner resumes, verifies signed
output and completes a quiet STEP and read-only Snapshot.

Each STEP occurrence requires exactly 83 matching reads and each CLOSE
occurrence requires 39. The checker verifies both totals independently.
Two negative fixtures remove one read while retaining the number of
occurrences and the peak. The checker also rejects missing terminal
attempts, a 257-unit terminal
interval, and separate 257-unit P and M slices. Both CLOSE calls also
require the independent maximum over **all** private attempts to fit
256. The first CLOSE reaches 106 and the second 226. These are partial
counts on successful histories. The extra observations have a cost.
The first evaluating STEP now counts 88,047,365 units against
78,355,564 on d989291a. No debit, receipt or retry was removed.
Mixed work, the unowned ends and whole-call carry still need proof.

### Retirement and successor checks

For the fault builds the actor clock advances only inside public calls.
The live set can outlast the invocation. OWNER records the caller, turn,
action, old and new allocation identities, completed generation, issuance
ordinal, report consumption and limit, last matching access to retirement,
retirement to wrapper entry, surviving Original and other count, middle
frame identity, terminal peak and number of positive payments. The probe
matches the actual slot store to one unused retirement on the old allocation.
Neither member may still be live. The peak starts at the final positive
payment or the last private ACK poll for a zero-only close. It includes
all subsequent gaps on that generation through clearing its active ID.
For exchanges with a frame the live identity and ID must match the three
observations. NEXT identifies the first new activation between wrapper
return and the next candidate and counts publication to that access.
Three zeroes mean no such birth in this interval.

The six long neighborhoods at 7c2d29f6 came from two selector modes.
The table compares the old and new active tails. The settled column
ends at wrapper entry. The next prefix belongs to a new publication.
The last column sums HEAD and SWAP with hooks, including both
outer ends. The columns overlap and must not be added together.

| Mode and action | Consumed | Active tail before → after | Settled | Active peak now | Next prefix before → after | SWAP now |
| --- | ---: | ---: | ---: | ---: | --- | ---: |
| root ACK, settlement 1 | 224 | 324 → 55 | 55 | 96 | new ACK 1, 23 → 23 | 248 |
| root ACK, unpaid close | 0 | 1384 → 55 | 53 | 111 | none | 183 |
| status STEP, proof 8 | 224 | 34 → 34 | 45 | 196 | none | 84 |
| status STEP, metadata 4, first | 224 | 140 → 55 | 72 | 117 | recovery 1, 472 → 50 | 84 |
| status STEP, metadata 4, second | 224 | 140 → 55 | 72 | 117 | recovery 5, 472 → 50 | 84 |
| status STEP, metadata 4, third | 224 | 140 → 55 | 72 | 117 | recovery 9, 472 → 50 | 58 |

In `root-ack-stop-max` the first payment leaves Original active. The
second close has no surviving grant. On that close at 7c2d29f6, between
the last private ACK poll and clearing its ID, the production classifier
alone calls `wl_session_source_step_observe_entry` 19 times and
`wl_session_source_classifier_progress` 11 times on the closed-scope
branch. Count only entry, the scope initializer, the mandatory parts of
the predicates and the capture-admission initializer. The first contributes
1 + 2 + 5 + 2 + 3 each and the second 1 + 2 + 3 + 4 + 2 + 3.
Thus **19 × 13 + 11 × 15 = 412** even without the test hooks, private
FINISH or caller work. The stopped operation cannot supply an observation
and no other generation interrupts this segment. This witnesses a real
gap on the exercised path. It does not use all 1,384 as production work.

In `fusion-root-1-ids-max-proof-status-step` Original and another
controller survive. A zero store can split SWAP without observing the
old payment. In the old trace the proof suffix extended to public return.
It now ends at the same Original five units after SWAP. Each subsequent
metadata exchange reverses the same pair. The following recovery opens
on a third allocation. It cannot borrow the metadata receipt. Sampling
its ID at successful rebegin shortens its first gap. The synchronous
selectors retain that identity until they return. Their later work
still needs independent bounds.

The ACK actor now observes through classification and settlement, then
drops the borrowed view before FINISH. A held Native return also samples
its separate 157 payer through the checked slot. These reads do not
increase consumption, repay Source, change the recorded stop or restart
a retired generation. The four previously long diagnostic intervals
now split at a matching Original sample. All 32 intervals over the
17 exchanges are within 256 in both fault builds. The probe separately
requires the recovery prefix after each metadata return. Neither an
intervening sample nor an unrelated successor can replace this check.
Only the expanded portions above have production bounds.

## Earlier scalar upper between observations

Use the scalar C convention in the [Source carry worksheet](../2299/STRING_SOURCE_CARRY.md).
Include the mutex wrappers through the actual system-call fronts. Exclude
the opaque native-call and RMW interiors. These sums apply to a successful
finite operation, using the four established combinations of mutex and
atomic implementations. The quantum is 256.

| Previous real OPERATION RMW to next real OPERATION RMW | C11/pthread | Windows mutex | Windows/MSVC | C11/MSVC |
| --- | ---: | ---: | ---: | ---: |
| Successful outbound move into the admission slot to its last fast checkpoint | 216 | 211 | 220 | 225 |
| Last fast checkpoint in outgoing STEP to first fast checkpoint in next STEP | 245 | 235 | 241 | 251 |
| First fast checkpoint to inbound move into the new automatic scope | 221 | 216 | 222 | 227 |
| Inbound move to the canonical sample before releasing admission | 240 | 230 | 240 | 250 |
| Canonical sample before release to the ordinary STEP runner entry sample | 244 | 229 | 238 | 253 |
| Runner entry to predispatch sample | 216 | 206 | 215 | 225 |

The central row has these component caps, in table order.

| Component | C11/pthread | Windows mutex | Windows/MSVC | C11/MSVC |
| --- | ---: | ---: | ---: | ---: |
| Prior private-RMW success, result binding and successful outer branch | 9 | 9 | 9 | 9 |
| Real checked admission unlock | 26 | 21 | 21 | 26 |
| Runner return and public TLS scope consistency check | 12 | 12 | 12 | 12 |
| Fresh public controlled STEP and backend-shape selection, including begin call | 34 | 34 | 34 | 34 |
| Admission lookup, presence test, real mutex lock and success | 34 | 29 | 29 | 34 |
| Closing, active, exclusive, fallback and real parked-continuation guards, two arguments and call | 52 | 52 | 52 | 52 |
| Matched immutable BANK slot, actual actor, saved active ID and private RMW front | 78 | 78 | 84 | 84 |

The outbound move success suffix, including genuine destination stores and
BANK unlock, fits 92/87/90/95. The caller uses at most 46 through the next
fast sample front, including the closed local-scope check and TLS removal.
At inbound move the preceding fast suffix, scope initialization and next
move front fit 82. The locked move prefix uses at most 136/131/137/142.
It checks both endpoints, the thread, held generic lane and the actual zero.
The inbound success suffix is shorter because the source is the registered
parked slot. It fits 76/71/75/80. The successful resume-state writes and
next call add at most 44. The canonical generic tick prefix uses at most
114/109/115/120 including the actual BANK lock and zero helper. The next
sample in the runner uses that prefix after a 42/37/40/45 success suffix
and 88/83/83/88 across the checked unlock, public selector and TLS binding.
The runner-to-predispatch row allows 60 for the actual capability, role and
dispatch checks. Backend entry also performs an authentic checkpoint before
entering the resumed Native body.

## Controlled EDB classification at public entry

The session classifies its immutable plan and configured policy at construction, after the final recursive C1 decision. The public STEP and evaluating SNAPSHOT read one stored rejection bit. An admitted real EDB head and an ordinary IDB head follow the same false branch. A true rejection exits before acquiring a Native frame, a new Original attempt or any new private payment. A publicly supported configuration has no setter for this session policy. The live seed routing decision at preflight/COUNT still consults the current C1/batch fields and the cached plan facts. Later paid name comparisons, actual source lookup, lease and child owner validation retain their original work and authority. The private reserve and the 248 BOOT lower credit none of the constructor's plan scan.

On STEP the guard reads one pointer identifier, calculates the field address, reads the field and branches. It costs four units before any optional pointer-cast count. The old local cast-and-bind to `sess` is removed: it cost a read of `session` and a local store, plus the same optional cast. Reading the existing step pointer directly from `COL_SESSION(session)` needs only that same typed pointer view. The **net addition before the backend entry observation is at most 3**: two if the representation-preserving pointer cast is free and three if each explicit cast is charged. This delta applies to every supported mutex/atomic profile. The existing reload of the step after the invocation still reads the then-current pointer (the invocation may replace it). It has no extra pointer load, store or operation in the source accounting convention; even charging a unit to the extra type cast would add at most one on that separate exit side. The 240-unit BIND-outcome/backend-return and 239-unit ORIGINAL_ENTRY completion/backend-return allowances would then be at most 241 and 240 respectively. The reload does not occur on the incoming edge.

The paid public STEP now selects the immutable backend callback once, moves `dispatched=true` before the financial predispatch sample, and calls the saved callback afterwards. On a legal route the previous callback checks cost at most 16 scalar units. Selecting/storing the callback, checking it and input state, and setting dispatched cost at most 19. Intermediate failed observations return directly. The previous successful runner-to-predispatch upper thus becomes 216/206/215/225 instead of 213/203/212/222. The existing successful adopted setup expansion of 68+64+118 = 250 becomes at most 253, still inside 256. Missing callback/input-load failures still select their original return. Core sets the const backend pointer once when construction completes. The test/source observation between selection and dispatch cannot replace the backend or an active admitted session.

| Generic predispatch to first backend-entry RMW on the same returned OPERATION generation | C11/pthread | Windows mutex/C | Windows mutex/MSVC | C11 mutex/MSVC |
|---|---:|---:|---:|---:|
| Successful preceding canonical tick suffix | 42 | 37 | 40 | 45 |
| Bind returned status and take successful direct return (5), call the selected callback with the session (3) | 8 | 8 | 8 | 8 |
| Columnar control entry and busy checks, including the cached EDB classification and alias removal | 46 | 46 | 46 | 46 |
| Lookup and store Scope (2), shared positive identity/session/metadata check (12), open check (4), recipe check (4), actual positive returned BODY and ENTRY branch (9), actual resume helper (3) | 34 | 34 | 34 | 34 |
| Source helper’s tick call to the real BANK cancellation RMW | 118 | 113 | 117 | 122 |
| **Total** | **248** | **238** | **245** | **255** |

The final prefix allows 9 for the addressed context call and zero-observer wrapper, 31 for the context, lane, owner thread and BANK binding, and 33/28/28/33 for checked mutex acquisition. It allows 6 for lane selection, 18 for context, retained-state and generic-role checks, 3 for the zero helper, 4 for its control binding, 6 for the sticky result and 8/8/12/12 through the actual cancellation RMW.

**Adopted READY.** Compared with the original READY dispatcher, the open recipe's successful selection now costs 24 units (12 for identity/session/metadata, 4 for open, 4 for recipe, 4 for the C1 guard), versus 28 for the four original qualified checks. Both count the separate TLS bind alike. The direct BACKEND cuts also remove the forwarding static-function call, including target, session, cut and call, for four further units. The historical 153 scoped front therefore applies conservatively as **145** at direct BACKEND cuts or **149** through the ordinary public progress wrapper, whose forwarding call persists. The original RMW and locked error handling are unchanged. From public dispatch to backend entry, 57−6 (the descriptor reload and dispatched store), 43+3 (EDB classification), and 153−8 yield **242**. Ignoring any smaller return cost, the following entry-to-completed selection upper is 225, completed-to-owner is 248, and owner-to-regular-invocation is 243. The separate 255 body-to-validation and subsequent validation proof are unaffected. A first public SNAPSHOT still performs the one cached read before the lexical 240; a synchronous retry in its loop does not reenter this guard.

**Zero-paid ORIGINAL_ENTRY and related unpaid roles.** Open non-recipe scopes spend four units testing false BODY, which uses up the legacy guard savings. The direct BACKEND cuts still save the four-unit forwarding call. The public 247/239 pair is therefore at most **240/239** (first 247−6+3−4, second conservatively left unchanged). Ordinary, MAIN_REBEGIN, COMPLETED_REBEGIN and COMPLETED_ACK retain their own active saved generation, distinct cut, committed outcome and EAGAIN handling. For ordinary wrappers on the legacy non-recipe route the scoped selection has no net increase. The final reload of the step reads its actual current value after possible replacement; there is no extra pointer load. If a representation-preserving type cast is charged as one unit, the separate BIND and ORIGINAL_ENTRY return-to-observation bounds of 240 and 239 become at most 241 and 240.

**Closed financial receipt.** Scope initialization gives `observation_stop=0` and `observation_open=false`. A failed OPEN remains closed. The authoritative generic tick and all ready/unpaid/classifier stop paths either clear open as the context loses identity or finish a stopped unpublished context; `observation_poll` refuses to reopen a stopped scope. The incoming failed parked move sets both fields as complements. Thus a real sticky receipt needing reserve ACK reaches the closed branch. The new order first proves admission and non-C1, then checks the sticky stop and the saved ACK id, and samples the same reserve with the original admission. An absent reserve or zero stop still uses status observation. The C1 closed path still returns without a poll, and a foreign or snapshot scope is still excluded by the common guard. The new closed selector traverses no added lookup or lock compared to the previous duplicate wrapper/fallback and does not enlarge the documented independent ACK settlement or reentry bounds 155/150/158/163, 227/222/231/236, 175/170/178/183, 185/185/194/194, 216/206/214/224.

The BODY+recipe alternatives are disjoint on a live authentic STEP controller. The incoming generic move sets recipe NULL, a fresh scope starts with BODY false, and the ordinary classifier refuses an already open adopted/unpaid role. The checkpoint that sets BODY must match the actual generic BANK kind; a recipe-owned context cannot satisfy that proof. The C1 exception still executes only for a matching open returned BODY on the actual backend ENTRY. Other cuts on that BODY require non-C1, NONE metadata and NONE refusal state, as before. A no-work receipt earns no positive credit. No control observation is replaced by a field read.

## Separate monetary lower

A positive admission that physically parked its paid private controller
transfers ownership back from the same stable admission slot. This is not
a new 248 BANK bootstrap. The first private payment in this successful
resumed host is 105. Starting from an already bounded joint promise of 256,
the following real work is sufficient to accommodate 105, even on the shorter
Windows mutex path.

| Work credited once, outside all Original and Native payment kernels | Lower |
| --- | ---: |
| Checked outgoing admission unlock plus caller return and consistency check | 28 |
| Fresh public controlled backend selection and begin call | 27 |
| Admission lookup, real lock, and real closing/active/exclusive guards | 34 |
| Authentic retained-continuation and source-ticket checks | 12 |
| Actual transfer from the parked control slot, first checks of its allocation and generation | 8 |
| Total disjoint lower before accepted 105 | 109 |

These lower assignments use existing ownership and admission work. They
exclude the new fast samples, additional zero checkpoints, compiler traversal,
Original, Native charges and allocator interiors. From incoming 256 this puts
the next 105 at most at 252. If the private controller was released, the public STEP handoff may
still physically transfer the same generic observation out and back in.
Count only 101 of the ordinary admission work above, excluding the private
resumption. Each actual generic move additionally performs at least 80
scalar actions in the common successful path. Of these, 20 are the two
endpoint, distinctness, context, thread and lane checks, 18 the BANK lock,
state and holder lookup, 18 the checked generic class and active ownership,
and 24 the actual destination initialization, lane publication, revocation
of the source context and BANK unlock. On both transfers the destination
was initially empty. These are real ownership changes and exclude any zero
checkpoint credited by the private constructor. The two moves and 101
admission actions supply at least 261 before a fresh accepted 248 when no
intervening charge was accepted. A refused charge did not consume or fund
its successor.

## Exercised boundaries

The direct BANK fixture rejects an unpublished address, a copy, a wrong BANK,
a foreign thread, a slot reopened by an ordinary observer and a revoked
transfer. It verifies the real private report and rejection of checked
destruction while the live context is parked. The public long-name K3
fixtures run through STEP and SNAPSHOT, observe the actual moves and verify
their Original, rows, retraction history and Native custody.

## Synchronous SNAPSHOT

Evaluating SNAPSHOT retains a private outer controller whose limit is 240.
The lexical binding verifies the actual record, owner, allocation identity,
active generation, attachment and zero balance before exposing it to Core.
A successful K3 return saves that generation. The driver samples the same
generation before and after the nested controlled step. The ordinary
controlled dispatcher and the Native host's status checkpoints sample it
also. The payment is zero. An unbound record, another role, or a rebegin
does not select this handoff. The synchronous driver retains its own
callback payload throughout this interval.

For the ordinary loop with no separately registered cleanup producer, use
the following scalar caps. The inner column shows work outside the two
observation calls. The four totals use the same profile order as above.

| SNAPSHOT interval | Intervening driver work | C11/pthread | Windows mutex | Windows/MSVC | C11/MSVC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Loop-head private zero to predispatch saved-generation zero | 53 | 247 | 237 | 246 | 256 |
| Predispatch saved-generation zero to first controlled-step saved-generation zero | 54 | 224 | 214 | 223 | 233 |
| Saved-generation zero after the controlled step to the next loop-head private zero | 53 | 183 | 173 | 182 | 192 |

The zero charged by the loop head performs the actual generation check and
the two unsigned checks even with work zero. Allow 76/71/74/79 for its
post-sample return. The direct saved-generation observation's successful
core/caller suffix is bounded by 52/47/50/55. Its entry, lexical binding
checks, private mutex and actual RMW front fit 118/113/119/124. The
loop-head charge's entry is bounded by 78/73/79/84. The 53-unit driver
allowance includes the real session-step lookup, false constructor-stop
branch, unselected financier dispatch, and source-enabled branch. The
54-unit allowance is for the unregistered-cleanup selection, controlled
call, reset check, and entry into its first saved-generation observation.
When cleanup has its own registered financier or a constructor owns an
error, that producer's own checks and charges apply.

## Final receipt and negative reentry

The physical ACK compares the immutable receipt identity and the actual
Native reply. SNAPSHOT may consume that physical ACK without a STEP
journal. Both routes revoke the child's private financier exactly once.
On a pending public STEP the generic observation can cross once even
though the child financier is gone. The mark selecting this transfer is
local to the STEP which consumed that receipt. A terminal public return
settles its observation locally. An application may inspect a WORK_LIMIT
result without calling STEP a second time.

The issued transaction remembers a physical K3 ACK until another child
starts. A cancelled generic observation can therefore classify an existing
unpublished, uncommitted discard after the child and receipt have already
been cleared. The public dispatcher authenticates the saved transaction
and Original origin before giving this specific discard to the separately
provisioned mandatory Source. The Native ACK is never dispatched again.
The original WORK_LIMIT or CANCEL, an ended generation, and an unrelated
live successor retain their recorded results. The post-ACK fixtures cut
the outgoing generic observation, its first resumed observation, and the
same resumed observation after Original turnover. They check the frozen
BANK report, exact Original report, unpublished rows, repeated snapshot
and subsequent removal, and zero consumption on the live successor.
The transacted child's saved boolean fits its existing packed flag block.

## Transfer from a stopped public ACK owner

A genuine final ACK arms the live generic OPERATION observation. Only the
closed physical child of the uncommitted STEP can select this transfer.
The admission constructed a separate Normal controller with limit 256 and
attached it to its permanent owner slot. When the generic BANK observes a
stop, it attempts to begin the Normal generation under the private mutex before freezing
the seven-field BANK report. On success it samples the generation around
freezing the report. The BANK never waits for a Native lock. The Normal
controller's charge and FINISH routines release its mutex before invoking a
backend or reentering the BANK.

The saved generation only performs zero observations until a matching actor
takes it for the first positive 224. Its slot, actor, active generation and
actual cancellation RMW are checked when leaving and reentering STEP. A
foreign STEP returns EBUSY. A terminal zero-only generation finishes with
a zero-consumed report. No additional control allocation, process identity,
Native ACK, Original charge or result publication is required.

| Negative handoff interval between actual cancellation RMWs | C11/pthread | Windows mutex | Windows/MSVC | C11/MSVC |
| --- | ---: | ---: | ---: | ---: |
| Refusing hot parked sample to authoritative locked generic sample | 155 | 150 | 158 | 163 |
| Authoritative generic sample to reserve's checked BEGIN zero | 227 | 222 | 231 | 236 |
| BEGIN zero to the reserve sample preceding the BANK report | 175 | 170 | 178 | 183 |
| Reserve sample across the BANK report to the following reserve sample | 185 | 185 | 194 | 194 |
| Final outgoing reserve sample to first matching public reentry sample | 220 | 210 | 218 | 228 |

The first row allows 35 through the slow dispatch and 120/115/123/128
through the generic mutex, exact context/lane checks and zero. The second
allows 80 through the sticky store, checked generic settlement and the
private BEGIN call. The remaining 147/142/151/156 covers its real mutex,
owner and inactive/overflow checks, fresh limit, consumed/stop/accounting
fields, generation publication and the zero-charge kernel's RMW. The third
row permits 38 for the finite kernel tail, 39/34/38/43 for BEGIN's result
and unlock, 25 for the two saved receipt fields and 73/73/77/77 for the
private slot/attempt sample. The fourth allows 9 for its preceding sample
return and 103/103/108/108 to freeze the report, publish inactive, clear
four lane members, revoke the parked id where applicable and select the
next sample. The public-return row allows 12 for the preceding sample
return, the checked unlock (26/21/21/26), public return and lookup (46),
the next admission lock (34/29/29/34), 27 for the actor/continuation
selection and at most 75/75/83/83 for the incoming real private sample.
These bounds cover the successful transfer to the independently admitted
reserve, including a stopped OPERATION. A denied private BEGIN supplies
neither a zero nor a positive payment.

The four additional public-return units count the admission's ID load
and branch after selecting the saved stop. See the [issuer inventory](SOURCE_ISSUERS.md)
for the separate refused-BEGIN path. The two paths share no authority
until a successful BEGIN has produced an ID.

For a first mandatory 224 with no intervening positive, disjoint lower
assignments are 58 for the successful private BEGIN owner/attempt work,
30 for its zero kernel after the cancellation RMW, 39 for the previous
BANK report and lane revocation, 35 for each of the two new-generation
samples around that report, and 52 through the later accepted finite
charge store. This gives at least 249 before that payment. For two
successive mandatory 224 actions, take at least 51 for the previous
generation's checked FINISH, 44 for its physical report read and receipt
validation, 58 for the next BEGIN owner/attempt work, 30 for its zero
kernel suffix and 52 for the newly accepted finite store. This gives 235.
The counts exclude Original and Native work, the interior of all atomics
and OS calls, and obligations of intervening financial owners.

The early public fixture stops immediately after the final receipt while
Original is still healthy. It reaches a previously published MAIN offer.
The dispatcher validates binding, actor, actual offer, and unissued status,
sampling the reserve between each check. It retracts only that description
and lets the selected MAIN owner finish its old account before discarding
the uncommitted transaction. The other fixtures stop the outgoing generic
observer, the resumed observer, and the resumed observer after Original
turnover. Each checks that every observed reserve generation either paid
224 once or closed once at zero, along with rows, callback history, pending
input, successor balance and retry.

### Expanded whole-call regression checks

The production histories include two creations, nine STEP calls, nine
Snapshots and two checked destructions per configuration. The checker
requires each series in order and rejects an injected 257 at each of its
22 positions. EAGAIN keeps the same unfinished interval. No work is
deducted when a controller finishes or a private loan changes hands.

The following baseline was measured at `6c101707`. Its expanded count
omits actual arguments. Counting even one unit for each named parameter
at traced internal entries exposes 94,246 additional overlong intervals
on those same histories. Of these, 91,116 end at the constructor callback's
first BEGIN observation. The paid CURRENT now observes the linked lane
before invoking the action. A parked READY observes its linked generation
under BANK. A private STEP checks its own OPERATION during terminal
validation without borrowing the checked CLOSE owner.

| Linux fixture | Intervals | CREATE peak | STEP peak | Snapshot peak | CLOSE peak |
| --- | ---: | ---: | ---: | ---: | ---: |
| Ordinary | 8,546,337 | 253 | 256 | 255 | 246 |
| Batch | 22,504,803 | 253 | 256 | 255 | 246 |

A plain BEGIN reads cancellation after publishing the generation and
leaves the disposition to the existing charge. For the clean STEP after
Snapshot this adds exactly one Original access to the previous 14 or 29.
Removing only that read restores both counts and reintroduces six
ordinary and three batch excesses. The 44 BOOK records stay unchanged.

On quiet admission the current backend must still report no offer,
pending bind or refusal. A preflight loan covers C1 Snapshot scope
initialization. BANK excludes lane readers while the active id is
published and observed, before installing the new lane totals.
A private JOIN batch row retains its single Original debit through
the entire copy. Only completed rows become visible. On return, a
surviving financier spans metadata reset and Snapshot payload release.
C1 can open its return observation before detaching a settled financier.

### Fixed arguments on actual internal calls

The two tables in this section describe the measurement at `7ce650a2`.
Each instrumented internal entry adds one target evaluation and one unit
per fixed argument to the historical call unit. The declaration supplies
the arity even for indirect calls. A call expression contributes nothing
to the expression floor. A skipped call has no entry. No extra allowance
comes from a FINISH, an EAGAIN or the caller changing controllers.

| Linux fixture | Intervals | CREATE peak | STEP peak | Snapshot peak | CLOSE peak |
| --- | ---: | ---: | ---: | ---: | ---: |
| Ordinary | 8,661,295 | 254 | 256 | 256 | 256 |
| Batch | 22,824,282 | 244 | 254 | 256 | 256 |

The last two fields of each EXPANDED row also join the same work
across every unmatched candidate, including a zero-work store. Only
an access registered to a live occurrence or the final return ends
this interval. A cancellation read and a positive debit both count
as accesses here. Neither proves that its controller pays every
intervening cost. The number of intervals must equal one plus the sum
of all retired occurrences' access counts. Keep work without any
live controller and carry across EAGAIN. Inject 257 independently
into both peaks at every call position.

At `d4d694d6` the first clock missed nine ordinary and seven batch
overages. The longest joined interval was 266. Observe the paid
terminal grant before its action, the authenticated lane before bind
preparation and the saved copy attempt before writer admission.
The 44 receipt records match the previous revision.

| Linux fixture | Joined intervals | CREATE peak | STEP peak | Snapshot peak | CLOSE peak |
| --- | ---: | ---: | ---: | ---: | ---: |
| Ordinary | 8,420,466 | 254 | 256 | 256 | 256 |
| Batch | 22,275,914 | 244 | 255 | 256 | 256 |

At `d64a1a0b` the same argument count still had 31 ordinary and 36
batch excesses. The integrated paths retain the paid C1 read even when
an idle OPERATION can dispatch straight to BANK. The checked Snapshot
repeat consumes the same one-use authorization. The Original check
between the abort fields belongs to Snapshot. Adding it to the successor
STEP as well raised the three clean batch successors from 28 explicit
samples to 29. They remain at 28, with 30 total Original accesses.

Fresh private storage starts zeroed. The attempt limit is live before
the first observation and the configured limit is installed before
escape. Destruction verifies lane ownership under BANK and drops the
private allocation and attachment together only after closing. Extra
references survive. Differential retirement accounts the recorded bytes
before freeing storage and clears the ledger link to avoid a second debit.

### Incoming held cancellation read before schema staging

An atomic initializer is outside the call-free expression floor. Include
the held cancellation front before its endpoint. The control identifier,
member address and address operator cost three. The zero, memory order
and intrinsic cost another three. Charging only those six omitted units
at `7ce650a2` exposed 80 ordinary and 117 batch intervals above 256. The
peak was 262 in both histories.

Sample the live constructor during classification, including each stratum,
relation and operator, and the destructor before releasing the hash.
Bracket Original entry under the checked CLOSE guard. During completion,
retain the active financier through the origin check, observe the terminal
grant before owner validation and observe the linked STEP before the pin
outside READY. The 44 BOOK rows and both public transcripts are unchanged.

| Linux Clang C11 and POSIX | Intervals | Joined | CREATE | STEP | Snapshot | CLOSE |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Ordinary | 8,661,344 | 8,420,515 | 244 | 256 | 256 | 250 |
| Batch | 22,824,700 | 22,276,332 | 244 | 255 | 256 | 250 |

The four peaks include unmatched spans. These remain mandatory counts.
These measurements still omit operations listed under expanded scalar
counterexamples. Passing the regression checks leaves the independent
whole-call upper, correlated carry and platform qualifications open.
The diagnostic continues to fail closed without that proof.

### Whole-call expression bounds

Use the [two static configurations](#whole-success-histories-and-replacement-neighborhoods)
and run `meson test -C "$build" ci_k3_upper ci_k3_call_bounds ci_k3_issuers`
on each. The [44-row worksheet](K3_WHOLE_COST.md) gives separate C11 and
POSIX bounds for each entry through final return. The histories include
nested calls and all EAGAIN turns. The upper diagnostic deliberately exits
nonzero when a span is still unresolved.

**Scope.** Apply the [scalar rules](../2299/STRING_SOURCE_CARRY.md#expanded-upper-counts)
to the reached expressions in the production archive. Use the preprocessed
Clang AST from each translation unit. Count arguments at the call front
and visit the actual callee body separately. Include internal inline
wrappers. Count only the call front for external libraries, system calls,
compiler intrinsics, reserved double-underscore helpers and client code
outside the instrumented archive. The synthetic trace itself is excluded.
These are bounds on that scalar projection of these executions. Opaque
work such as a variable-length copy still needs its own prepaid or
external boundary justification. The worksheet cannot certify other
inputs, the fault build, Native carry or Windows ABI costs.

**Derivation.** For a local expression sum the node prices and evaluated
operands recursively. Pay the condition and decision, then add the
selected arm once. Do the same for the right operand of a short circuit
when reached. A zero initializer pays a value and a store per scalar leaf,
recursing through records and multiplying fixed array lengths. By-value
aggregate transfer adds the leaf count. Each executed loop condition,
body and increment contributes separately. Sum these local costs over
all frames for the whole-call work bound W. A reached unpriced expression,
an overflowing sum or an exhausted trace stack aborts the diagnostic.

For each span, charge the current expression before execution. When a
direct matched access splits it, replay its full price in the new span.
A suspended caller does no work while its child runs. On a child return
across one or more splits the caller still owes the suffix. For an
expression with a single unconditional call, the target and arguments,
argument transfers and invocation have necessarily completed before
entry to the child. Deduct these from the replay only. Keep the result
transfer and all surrounding work. For nested or sibling calls, priced
choices, atomic expressions and ambiguous initializers, retain the full
replay. Induction over child returns covers every pending frame before
its next operand. The sum of padded span costs is W plus these replays.
No replay changes a payment, grant or lifetime.

The span counter ignores unmatched events. For a fresh occurrence begin
with the entire open span, then measure through each of its own accesses
and retirement. An unrelated observation cannot reset this gross count.
Check that the number of such intervals equals matched accesses plus
births. Gross counts overlap. A match alone does not establish that this
owner finances every action, or that every matched access is a valid
Source boundary for that action.

| History | W on C11 | W on POSIX | Replay | Matched spans including return | Upper above 256 | Peak |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Ordinary | 1,564,531,251 | 1,564,562,210 | 213,236,096 | 8,629,193 | 1,863,881 | 676 |
| Batch | 4,152,656,841 | 4,152,793,288 | 531,379,806 | 22,933,927 | 5,076,960 | 717 |

For ordinary STEP calls 3, 6 and 9 the expanded floor is 118. The replay
upper and independent `repeat-step` static upper both give 256.
Across 8,870,022 ordinary and 23,482,295 batch raw
intervals the mandatory lower count finds no excess. A wide padded span
leaves the quantum unresolved. Its upper alone cannot demonstrate an
actual violation. Further qualification requires tighter ordering and
disjoint cost attribution, plus the carry and ABI evidence above.

**Repairs.** The two schema paths used complete zero-initialized relation
images. Each had 144 scalar leaves on the inspected Linux layout, costing
288 before surrounding work. Stage only 14 leaves for schema installation
and build directly into a private Arrow schema for type replacement.
Observe construction while populating names and Arrow fields. In the
arrangement retirement path, observe the paid generation again before
the prepaid ACK. The earlier trace reached 264 on this path. The new
observation preserves the existing amount and acknowledgement sequence.

On checked JOIN destruction, the preparation guard opens before scope
setup. After the emergency grants settle, a remaining Snapshot funding
attachment uses its own CLOSE metadata action. BOOT pays 208, CURRENT
pays 224 and CLOSE pays 80. A refusal before the action preserves the
slot. A refusal after detach preserves the cleared slot. Neither failure
commits destruction. The successor proceeds from the retained state.
For each successful fixture this adds one BANK issue, three stores and
512 settled BANK units. The Original and private totals are unchanged.

The last unhosted BANK call uses the same sealed rearm and verified
settlement as the lexical constructor. Under BANK exclusion it proves
every lane is quiescent and verifies the final CLOSE report before
marking the bank closed. No new borrowers are admitted. Each private
controller then releases its allocation and attachment references
together after clearing its owner.

### Revision-bound route evidence

Use a clean implementation checkout. Build both static Clang configurations
as above. Choose an existing directory outside the checkout for the outputs.
Run each command separately so that the diagnostic status is retained.

```sh
python scripts/ci/check-k3-success.py build-k3-native --certificate "$out/native.json"
python scripts/ci/check-k3-success.py build-k3-posix --certificate "$out/posix.json"
```

A nonzero exit with a scalar upper diagnostic leaves **partial** evidence.
Require a fresh file with the expected commit and tree. The generator checks
the build roots, provider, compiler version, command database and archive
before and after replay. It records binary hashes and the issuer and static
bound checks. Never treat the existence of a file as qualification.
The schema keeps `qualified` false while the full predicates are outstanding.

* Key a route by history and 1-based index. In each history, rows 1–11
  drive STEP and 12–22 drive Snapshot. Each session creates, evaluates
  initial content, removes a row, restores it and closes. A repeated
  STEP and Snapshot readback follow each evaluation. Retry turns stay
  with their public call. The executable checks row values and signs.
* Each route records the API result, observed mask, turns, seven actor
  counters, unary ACK and delta, births and cumulative serial, plus
  Original, BANK and private FINISH totals. Empty reports stay visible.
  Positive work requires actual stores and matching reported work. A
  quiet STEP can have zero stores. Do not infer payment from its upper.
* `classes` gives [count, wide count] for same occurrence, changed
  occurrence and entry/return spans. A sole entry-to-return span counts
  once. The peak endpoints preserve site, issuer, allocation key, attempt
  and occurrence serial by value even across address or BANK id reuse.
  These identify the endpoints. They do not assign all intervening work.
* `retained_windows` preserves 33 ordered windows per default, recursive,
  observed and Snapshot profile, including positive payments and the
  correlated carry transform. These fixtures do not establish carry for
  the entire public history. `rotations` retains the separate forced
  replacement records and lower-count result. Fault probes have no
  whole-call upper. See [the Windows procedure](SOURCE_ISSUERS.md#native-actor-replay)
  for the independent ABI evidence.

The current repair observes the lifecycle during the intern segment and
string scans, CLOSE before native error dispatch, and the enclosing JOIN
during initializer inspection without a support grant. The standalone
finance charge observes its own generation when no held or related owner
supplies progress. The original-entry and Snapshot helpers validate their
session scope once. No additional observation changes the WORK tariff.
