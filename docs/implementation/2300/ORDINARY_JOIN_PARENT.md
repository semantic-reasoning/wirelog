# Ordinary JOIN parent and constructor

The controlled single-worker public STEP and evaluating SNAPSHOT select an
actual direct or captured JOIN head. A direct plan cursor pays Original 1
once for each opcode examined. The cursor and discovered slot survive
EAGAIN. A captured head must still belong to the current transaction and
its audited plan. A configured specialized body has a separate issuer.

## Who owns each observation

| Point in the operation | STEP | Evaluating SNAPSHOT |
| --- | --- | --- |
| Opcode and selected-host checks | Current OPERATION generic observation, limit 768, charge 10 on a new OPEN | Current NORMAL 240 bound to the stack-owned snapshot payload |
| Changing BANK to the constructor role | Independent admission NORMAL 240, attached to its permanent slot; actually starts a zero-only attempt | Same registered 240, same generation |
| BANK BEGIN and bootstrap | The constructor pins its lane; its independent 240 remains live | Same |
| Claim, storage, mutex, child BEGIN and publication | Real saved 240 is polled at each of the five edges of the empty-allocation constructor | Same |
| Checked BANK FINISH and new child's first payment | Checked new private generation bridges actual close of the independent 240 | The bound 240 remains live |
| After Native and before checked private FINISH | Actual private child funds the initial OPEN of the next generic parent; registered parent covers physical retirement | The bound 240 covers return |
| Across the next public call or driver loop | The same paid generation moves to the admission slot, then back to the next scope | The live lexical record remains bound until its own footer |

Only BANK-to-independent-NORMAL nesting occurs. Allocation and Native callbacks
run outside BANK. No holder of the independent NORMAL mutex calls BANK or
acquires Original. The admission excludes another simultaneous STEP or
SNAPSHOT. No ordinary reader, Native grant or public API receives the STEP
slot pointer. A peer may retain the previously stopped SNAPSHOT account.
Its exact saved-generation report is finalized before detach and release.

## Work between successful Source samples

The scalar convention counts arguments, field/address access, branches,
returns and synchronization fronts. Native and OS interiors are opaque.
A Source sample is a real cancellation RMW on an active matching financial
generation. An Original debit or inspection of an active id is not that
sample. The quantum is 256. The four columns are pthread/C11, Windows
mutex/C11, Windows mutex/MSVC, and C11 mutex/MSVC.

| Bounded successful segment | pthread/C11 | Win/C11 | Win/MSVC | C11/MSVC |
| --- | ---: | ---: | ---: | ---: |
| Direct classifier fast sample, full Original debit, next fast sample | 213 | 203 | 221 | 233 |
| Outgoing parked sample, public return and next entry sample | 245 | 235 | 241 | 251 |
| Inbound generic move to first local sample | 240 | 230 | 240 | 250 |
| Rechecked snapshot binding, producer/selector branch and next bound poll | 245 | 235 | 244 | 254 |
| Normal sample, actual constructor selection/role or policy and next saved Normal sample | 241 | 231 | 240 | 250 |
| Checked independent generation through real lane context/eligibility or rearm to next sample | 237 | 227 | 236 | 246 |
| Saved Normal through claim, allocation/init, or fresh child BEGIN to next Normal sample | 240 | 230 | 239 | 249 |
| BANK FINISH through callback result and session receipt to live Normal sample | 245 | 235 | 244 | 254 |
| Saved private through the other subject's FINISH and zero-result receipt to next saved private | 240 | 230 | 239 | 249 |

For the ordinary driver, the direct full saved-status success suffix fits
52/47/50/55. Entry to the next direct saved-status RMW fits 78/73/79/84.
When binding also checks the lexical session and current record, use
118/113/119/124 and a shorter intervening selector allowance of 75. This includes up to three
units for testing the saved transaction before reading the selected fusion head.
The driver samples its existing returned parent around the MAIN and prepared
selectors, before authenticating the next ordinary head, and again before
the full owner/identity validation of the snapshot binding. A newly selected
head opens its own eligible parent. The public-return and Original-debit
rows use the expanded component counts in
[K3_SOURCE_RETURN.md](K3_SOURCE_RETURN.md) and
[K3_FIRST_SOURCE.md](K3_FIRST_SOURCE.md). An ordinary inbound move samples
the actual generic before updating the role flags and before its customary
pre-unlock sample.

The remaining direct-sample ceilings allow 107 intervening scalar units for
lane rearm, or 111 for constructor eligibility. The constructor checks for
a parked control before selecting shared recovery. Those groups include
policy/range validation, BANK lock and lane tuple creation; or actual
control lock, quiescent class and owner/ref2 predicates, reset stores and
unlock. The saved Normal is also sampled *inside* rearm before the
control mutex. The allocation groups allow 110 for the one-shot claim,
allocation and mutex setup, fresh fields and BEGIN fronts. They are
separated in the actual constructor and never form a single interval.
The checked BANK footer is a separate real BANK RMW; its result, checked
report, lane revocation, mutex release and direct receipt allow 115 before
the next saved Normal front. The Session samples the new private both before
and after physically finishing the zero-only STEP reserve. No private actor
or public payload transfer can perform a scan over plan, input rows, or
pending cleanup in those intervals.

## Outstanding combined work at BOOT

Use the recurrence `next = max(0, previous - performed) + accepted`. Lower
bounds count only work actually performed outside all independently promised
Original or Native bodies. From a bounded incoming residual of 256, a fresh
248 requires at least 248 before its accepted store. The generic OPEN's
separate 10 is covered by its own quiescent class, identity, owner,
capacity and exclusive reference checks before its store.

| Disjoint work completed before successful BOOT, shortest public path | Lower |
| --- | ---: |
| Common session, mode, actual actor/record, saved-attempt and selected parent eligibility and binding | 45 |
| Two authenticated fast samples, including actual control, generation and cancellation reads, plus lexical drop | 27 |
| Actual separate Normal custody, or reading the still-live registered SNAPSHOT record; exact issuer and helper dispatch | 28 |
| Four direct saved-generation Normal samples outside rearm, counting only control/id/saved-owner or active, stop, accounting and cancellation operations | 40 |
| BANK role/policy validation, real lock, lane state, context, saved observer binding and rearm predicate | 58 |
| Private lane ref2/quiescence check, reset, real BEGIN, current status and transition into BOOT | 50 |
| **Total** | **248** |

The source code on both routes supplies the four samples separately from
the two classifier fast samples. The shorter SNAPSHOT route has the direct
post-selection checkpoint, the pre- and post-end direct samples and the
actual financial constructor entry. STEP additionally starts and settles an
independent Normal. The optional public transfer has another independent
lower of 261 from two actual moves and the admission/exit work. This is an
alternative proof for that transfer, never added to the total above.

The accepted BANK vector remains 248, 88, 104. Its common positive kernels
and transition to private 105 retain the disjoint performed lower
95, 104, 120. With pre-BOOT residual at most 8, the promises after each
store are at most 256, 249, 249 and 234. The additional saved Normal
observations issue zero positive work. Subsequent private and Native
transitions use the actual request/frame and return financial vector.
See [the lexical BANK recurrence](../2299/STRING_SOURCE_CARRY.md),
[K3_FRAME_ACCOUNTING.md](K3_FRAME_ACCOUNTING.md) and
[K3_NATIVE_ACCOUNTING.md](K3_NATIVE_ACCOUNTING.md).

## Refusal and ownership

A failed identity claim leaves all Native inputs and receipts in their
previous state. A permanent denial or a genuinely stopped selected financial
parent goes through authenticated empty/frame/receipt recovery. There is no
accepted 105 for a child that never existed. A stopped STEP bridge finishes
with its own zero-consumed report and resets the cancellation bit only on
that private, exclusive reserve. A stopped SNAPSHOT primary is authenticated
by exact binding, control and generation. The separately preattached 240
takes custody before settling the failed record, and stays registered until
the public footer. The retired source's report and any independent reference
remain valid. The replacement is private to that same admitted call;
no application or Native callback can separately address it. Allocation and
process-wide identity issuance are unnecessary for either recovery.

The normal acceptance and permanent-denial fixtures use real current
identities for cold direct, warm plain, observed and evaluating SNAPSHOT
calls. The parent-stop fixture cuts the first constructor, live STATUS and
receipt ACK, and checks unpublished rows, retained changes, finance receipts,
closed writers and checked destruction. Its `birth-work` histories first
latch an actual WORK_LIMIT on Original before cancelling the independent
constructor source. The public and recursive fixtures verify the first
Original outcome, cleanup, writer availability and subsequent input retry.

## Settled STEP cancellation and public retry

A cancelled private OPERATION remains sticky after physical cleanup. Clearing
only the caller's evaluation control previously left the next cold STEP in
EAGAIN. An observed or plain warm STEP could return the old stop again.
The physical refusal marks its admission only when the current STEP actually
observed cancellation on its OPERATION. After the last physical receipt, Core
holds the admission lock and verifies quiescence, with no remaining offer or
completion owner. A separate admission reserve pays 224 of 256 for this
disposition. It checks the private BANK lane, immutable report and generation
before clearing the cancellation bit. A retained report still contains the
original stop. Snapshot's independently replaced 240 does not enter this STEP
disposition.

The reserve observes its own saved generation before taking the BANK lock,
before locking the OPERATION, before the cancellation exchange and again after
both locks are released. The two nested observations use its cancellation word
without taking its mutex. The checked FINISH and receipt use the existing
mandatory 224 sequence in [the public return worksheet](K3_SOURCE_RETURN.md).

The last private zero occurs under the FINISH mutex after validating the
owner and active generation. The same critical section freezes and returns
the seven-field report. The upper bounds from that zero through the public
return use the largest wrapper cost across the four supported profiles.

| Operations after the final private sample | Maximum |
| --- | ---: |
| Zero-work kernel checks, remaining-capacity check, store and return | 36 |
| Freeze and copy the report and publish the inactive generation | 88 |
| Release the private mutex and return the FINISH result | 26 |
| Verify the returned report and disposition | 49 |
| Clear the pending rearm, unlock admission, verify the lexical scope and return from STEP | 47 |
| **Maximum through public return** | **246** |


An evaluating SNAPSHOT that completed Native cleanup after Original ended
used to report IDLE despite its saved snapshot-retry flag. Returning the
registered snapshot disposition allows the next public SNAPSHOT to evaluate
its pending rows. The public STEP and SNAPSHOT fixtures reset Original, repeat
the same input, remove one RHS row and repeat again. They check every visible
row, each signed callback on the observed route, a quiet repeat, source
writers and a zero governor balance at destruction.

## Configured captured fusion and scalar cleanup

The plan scan records a JOIN actually present in the serial body. For
configured K_FUSION, the current captured head must point to that plan,
and its replacement descriptor must match the compiler's preserved
K_FUSION_EQUIVALENT lineage, k and sealed opaque identity. A registered
nonrecursive scalar Native cleanup can dispatch without its observed-child
argument; the checked child/head remains current through its final receipt.
Both use the same financed geometry, request copy, Native authorization,
late reply and private settlement as the ordinary body. Neither path changes
batch admission, strict fallback, the Original debit or the Native384 tariff.

The four-profile classifier, parent BOOT and public transfer bounds above
apply to these producers. The extra successful fusion classification performs
one constant-time provenance check on the already audited head. Its body,
op, lineage, opaque identity, arity and two compiled array checks fit 56
private scalar units, independent of k and operation count. The eligible
caller samples its previously issued parent after that check and before
binding the classifier. For scalar cleanup the existing scalar head proof
retains its generation and plan; selecting CLEANUP/RETRY/ACK adds only
action and registered-kind checks. The private Native384 gate lies between
actual same-private-generation observations. The previous-S100-to-S140
bound and entered geometry intervals are in
[K3_FRAME_ACCOUNTING.md](K3_FRAME_ACCOUNTING.md). The distinct financial
lower 248 precedes fresh BOOT in each selected captured host. The checked
originally configured first S176 seal retains its positive report, including
when a borrower cancels or retains the financial controller after that payment.

The strict middle INLINE public fixture executed 78,230 captured JOIN calls.
All reached the observed private controller and retained the literal 7/9/5
history. Cancelling or exhausting the *private* Source at a genuine held
STATUS gate also completed that history. In the scalar recovery fixture
3,569 Native cleanup calls and 17 no-frame receipt ACK calls reached the
same checked request path. All 1,239,335 JOIN calls there had an active
observed Source. The registered tests assert physical ownership at both
cleanup and ACK without depending on these implementation-specific counts.

A preserved scalar private generation may have limit 2048. The same parked
owner/ref2 check returns the capacity which BEGIN will actually use under
the controller mutex. This adds a checked output pointer, one capacity read
and one write within the existing pre-BOOT interval. The stable reference
and generation stay with their actual owner. An unentered, rejected lexical
descriptor settles and releases exactly its still-owned generation. The
named-fusion fixture checks the resumed capacity against the prior frozen
report and exercises the 2048 route under allocation leak detection.

## Parent refusal after a physical Native result

An outgoing classifier retains its first refusal until the private child has
finished and detached. The initial ADVANCE or live STATUS leaves a real frame.
A terminal ADVANCE can already have published a FREED or TRANSFERRED receipt,
although the outer STEP or SNAPSHOT has not recorded the returned key yet.
A successful ACK has already removed its slot and returned the TERMINAL tuple.
These are separate custody states on the same synchronous return.

A stopped terminal return uses the preattached mandatory 256 account. The
admitted operation pays 224 and passes its actual slot and saved generation
to the physical proof. Each unconsumed-receipt group visits at most four
slots, with an actual cancellation sample before each slot. It compares all
five key fields against the physical slot. A successful ACK authenticates
the outer issuer's saved key, the returned key and the absence of frame and
previous funding. An observed STEP also checks its indexed FREE slot, saved
ACK key, session generation and both receipt counters. A SNAPSHOT confirms
the still-pending synchronous ACK, and a direct or recursive STEP validates
its own pending key. The original Native protocol and reply remain available
to their established caller. A returned ACK is consumed exactly once.

The mandatory owner also samples across the old Original generation check,
its locked first-result capture or frozen report read, and the final custody
stores. It marks the registered cleanup route and retains the physical
outcome separately from the outer financial stop. An ended Original's
successor receives zero work. A failed live STATUS is recovered by the
existing frame proof. The selected STEP freezes the distinct stopped
OPERATION and rearms it after physical settlement.

The following ceilings are per adjacent cancellation observation of that
same mandatory account. These are source-operation upper bounds on the
successful custody check. Early predicate failure returns to the subsequent
sample in the caller. A single-slot iteration never crosses into its
successor before the next sample.

| Interval | C11/pthread | Windows mutex | Windows/MSVC | C11/MSVC |
| --- | ---: | ---: | ---: | ---: |
| Positive 224 through entry into the mandatory proof | 182 | 177 | 188 | 193 |
| Captured allocation/child, actor/epoch, compiler selector, or saved-key portion | 239 | 239 | 251 | 251 |
| One receipt slot, including checked group and element index | 227 | 227 | 239 | 239 |
| Observed STEP indexed ACK proof | 217 | 217 | 229 | 229 |
| Saved Original id, locked capture or frozen report | 236 | 226 | 242 | 252 |
| Fixed custody stores, callback return or final checked FINISH sample | 204 | 199 | 210 | 215 |

The read-only rows allow 12 for the preceding sample return, up to
75/75/83/83 for the following private slot, owner, generation and actual
cancellation RMW, and up to 152/152/156/156 for the heaviest predicate.
The captured allocation and child guards end before the registered
actor/epoch check begins. The selected compiler predicate traverses no
ops or plans. The ACK and slot rows reserve at most 130/130/134/134
between those sample fronts for the five-field comparisons. The grouped
slot scan adds at most ten units after its existing sample. Checking the
unsigned group against the eight groups costs up to six. Forming the
index costs up to four more. A group below eight and an offset below four
bound the index at 31 for either receipt range. The two-subject version
allows another four, giving 231/231/243/243 per slot. The
Original row allows 12 for the previous return, 30 for call/selection,
72/62/70/80 for both mutex fronts, 47 for the locked owner, id, stop or
report payload, and 75/75/83/83 for the next saved-id sample. The final
report checks the actual private cancellation word again inside the mutex
before marking the paid generation inactive.

For a first STEP payment after a stopped OPERATION, the previously
established negative handoff has a disjoint lower of 249. Across two
returned receipt-group payments count at least 70 for two checked private
samples in the first group, 51 for its checked FINISH, 58 for the next
BEGIN, 30 for its zero-kernel suffix and 52 for accepting the next positive
charge. This gives 261 without counting the receipt scan or an application
or Native debit. Public fixtures stop at a positive Native FINISH, verify
the disappeared physical ACK key, check the unique paid ACK disposition,
and compare exact rows and callback multiplicity through retry, removal,
a quiet repeat and destruction. They include mixed prior WORK and Original
rollover, on cold STEP, warm STEP, observed STEP and evaluating SNAPSHOT.
The one- and two-JOIN recursive fixtures exercise the same returned tuples.

The outgoing positive first ADVANCE and live STATUS also retain their own
224 generation through the saved Original check and custody stores.
The physical frame proof samples the private slot immediately before and
after authenticating the current stack header, framed identity, pin, phase
and actor. It compares the plan, session, Original, operation and binding
identities, then copies the five-field receipt key. A separate private sample
precedes checking or installing that key on the saved issuer. These portions
fit the captured predicate row above. The longest frame-authentication
portion allows 12 for the preceding return, 15 for its call and current
frame selection, 37 for the active-frame header, 56 for framed owner, pin
and actor, 20 through the result and next sample call, and 75/75/83/83
through the actual private RMW, giving 215/215/223/223. The public fixtures
verify the same 224-consumed controller and id before and after recording the
stop, compare its frozen report and the frame's original physical key, and
then drive the existing Native recovery to completion.

## Incoming physical refusal and the live Native constructor caller

The same mandatory packet authenticates an incoming empty head, live frame
or unconsumed receipt group before it stamps the matching Original and
records its actual disposition. A refused lexical constructor still has no
physical Native. A refused Native constructor still has its enclosing
lexical Source. The latter stays attached and active until its original
caller returns. A control refusal, an allocation errno and a previously
ended Original retain their existing precedence and cleanup states.

For a Native constructor failure, the callback receives the checked
mandatory slot/id and a separate lexical control/record/id. Each paired
observation checks both owners and active ids and performs a cancellation
RMW on each distinct allocation. A negative gets its authoritative result
from the affected generation. No work is charged to the lexical Source
during proof. The caller performs its locked check around the complete
handoff. Inside Core, the lexical owner is checked around mandatory BEGIN,
the prepayment mandatory observation, the accepted 224, and final report.
An enclosing refusal before payment closes the mandatory generation with
zero consumed. A refusal during proof preserves the accepted 224 and
prevents the not-yet-authorized Original write.

| Interval on a constructor with both private controls | C11/pthread | Windows mutex | Windows/MSVC | C11/MSVC |
| --- | ---: | ---: | ---: | ---: |
| Lexical RMW around mandatory BEGIN and its initial zero | 239 | 229 | 240 | 250 |
| Lexical RMW across mandatory finite payment, or its checked FINISH/report | 242 | 232 | 244 | 254 |
| Either subject across the captured child, compiler selector, exact key or frame owner | 243 | 243 | 255 | 255 |
| Either subject across the guarded Original errno or completed-report read | 240 | 230 | 244 | 254 |
| Either subject across the fixed incoming disposition stores/return | 211 | 211 | 223 | 223 |

The paired call has one entry. Its two fronts allow 7 for caller arguments,
10 for null/id gates, 5 for pointer binds, 14 for matching the two owners,
18/22 for the two active-generation reads and 12/16 for the two
cancellation-word RMWs. Including one unit for converting the slot address to its opaque owner type
gives 67/75 on C/MSVC atomics, inside the
previous 75/83 entry envelope. Measured from the lexical RMW, include the
following mandatory RMW on the outgoing side and omit that RMW from the
incoming side. The table conservatively adds four to the earlier predicate
envelope for the two result branches. The longer original-result load and
priority branch belongs to a parent financial stop. Positive constructor
errno passes a null first-result output and skips that branch. The
reserved-control BEGIN and FINISH mutually exclude their own mutex only.
Their complete fixed kernels, including the successful zero, report copies,
publication and both lock fronts, fit 152/142/145/155 between the lexical
sample fronts. With a 12-unit previous return and a 75/75/83/83 next
entry the longest such interval is 239/229/240/250. Add up to four for
binding/skipping a report result in the finalization interval.

A fresh mandatory 224 also has a lower bound independent of the prior
phase, including evaluating SNAPSHOT. Assign at least 50 executed units
to the two authenticated scope bounds, the admitted session's control and
lane checks, selecting its reserved slot and checking it against Original,
and the unused zero-only receipt lookup. The fresh checked BEGIN contributes
58 for owner/generation setup and 30 for its zero-kernel suffix. The
distinct saved-id check after BEGIN contributes 35 and the accepted finite
store contributes 52. The total is at least 225. An adopted mandatory
generation retains its preceding stopped-OPERATION handoff lower of 249.
Each amount excludes Native, Original, reservation capacity and OS work.

The permanent-failure fixtures bind one actual mandatory owner, id and
charged 224 before and after original capture, then match the immutable
report. The Native-constructor histories also confirm its distinct live
lexical account. Twelve process-isolated public cases cancel that lexical
account between physical authentication and the Original write. The first
mandatory report retains 224 while Original remains healthy. The next
actual constructor failure records EOVERFLOW on the same application
attempt, and all held resources return to baseline.

## Direct plan indexing before a later relation starts

On a direct public STEP the next relation can differ from the one selected
by preflight. The plan index examines one authenticated opcode, with its
existing Original tariff of one. It samples the bound OPERATION before and
after that debit and immediately after storing the cursor and possible JOIN
slot. A parent failure during binding or at any of those samples enters the
same mandatory 224 escrow. The checker authenticates the current nonrecursive
STEP, stratum and relation, exact plan/op array and extent, cursor (including
zero and the terminal extent), and the last actual JOIN opcode if recorded.
It verifies the absence of frame, previous funding and pending receipt.
It then reads or stamps the old Original under its mutex and marks the direct
attempt before the mandatory report closes. The cursor does not invent a
Native frame. A previously completed head retains its physical output.

The positive classifier-to-classifier interval retains its 213/203/221/233
baseline across the actual one-unit Original debit. For explicit parent
sampling allow up to 18 additional units for the current TLS and scope
match, returning the stopped generation's result, and branching on that
result. This gives 231/221/239/251 across the four providers. The final
scan reads one opcode and stores at most two cursor values between adjacent
samples. On a negative the saved mandatory owner samples between the
direct-route guard, plan/extent/cursor match and empty physical-custody
check. Each part needs at most 98 scalar units for its fixed field accesses,
comparisons, final array element and result; including a 12-unit previous
return and 75/75/83/83 next-sample front gives 185/185/193/193. The
locked old Original uses the preceding custody worksheet. The selected
public OPERATION is independently rearmed after rollback.

The public double-JOIN and copy-head history inserts two result rows before
its first STEP. It cancels at genuine pre-BIND, after binding, at a partial
opcode, on the found JOIN and after the last opcode of a non-JOIN. Additional
cases preserve prior WORK and an already finished Original with a healthy
successor. Each requires a frozen 224 direct-index proof, checks all three
heads against literal rows before and after retry, removes one input,
checks a quiet repeat, and verifies both source writers and zero governor
balance.
