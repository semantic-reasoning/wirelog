# Source carry for ordinary unary STRING STEP (#2299)

The ordinary columnar STEP uses one declared STRING input and one monotone,
nonaggregate recursive stratum with one or two declared unary STRING pure-IDB
heads. Bodies are projections composed of VARIABLE, identity MAP and
CONSOLIDATE. CONCAT can join two such projections. FLOAT, wider or mixed typed
SCCs, additional topology, expression or K bodies, evaluating Snapshot/C1/batch,
seeded heads and pool/prepared-sort transport are outside this qualification.

The four fixture configurations vary head count and observer use. Each
performs a warm STEP and then inserts a fresh value. The second STEP uses the
ordinary OP scope with C1 disabled. The tests observe the actual canonical
MAIN recipe after BANK settlement and compare the published rows and signed
events with a separate raw session.

| Heads | Observer | Issued BANK recipes | Private MAIN actions | Terminal actions |
| --- | ---: | ---: | ---: | ---: |
| 1 | off | 475 | 215 | 20 |
| 1 | on | 637 | 296 | 20 |
| 2 | off | 1,199 | 577 | 20 |
| 2 | on | 1,377 | 666 | 20 |

The by-value observation is emitted by
`wl_session_source_step_metadata_execute_issued` after the canonical recipe
runs and its result is published. It records the selected role, phase,
preparation and action outcomes. The BANK readback is taken in that same
synchronous callback after the real controller settles. The issued lane rearms
its private attempt as id 1, so the callback identifies the occurrence.
The successful BANK report has limit 768 and consumption 29, composed of
BOOT 10, CURRENT 13 and CLOSE 6. Actual Original reports, private MAIN
reports and the terminal 128-work actions have their own owners and
accounting. The expanded source counts below use the C path independently
of all those report totals.

## Successful issued MAIN CLOSE_CONSUME

The corpus reaches CLOSE_CONSUME once per healthy STEP. The actual path is
`wl_session_source_step_metadata_execute_issued` →
`wl_session_source_issued_continue` →
`wl_evaluation_control_source_metadata_continue_issued` →
`wl_evaluation_control_source_metadata_continue_mode`. The real group 2 zero
precedes CURRENT 13 and the selected
`wl_columnar_session_financier_action_consume`. The action checks that the
released private controller pointer is null and the saved report is valid,
then stores CLOSE_OBSERVED. CLOSE 6 is followed by the finisher's initial
zero. The physical reference release is the preceding CLOSE_RELEASE, outside
the selected action.

### Expanded upper counts

These bounds cover successful scalar C evaluation in the Linux POSIX and C11
builds. Count one unit per evaluated scalar identifier or literal, one per
member address calculation and a separate unit for its value load. Taking an
address counts the address operator and the member address calculation, with
no value load. Each arithmetic, comparison or logical operation costs one.
A branch, short-circuit decision, call or return costs one, separate from
its evaluated operands. Direct calls include the static target at the call
front. An indirect call also reads its target. A named local assignment costs
one store, with its right side evaluated separately. A member assignment
also evaluates the destination address. Compound assignment and increment
count the read, arithmetic and store, including the implicit addend for
increment. Argument values are counted where evaluated. The two mutex wrappers
are expanded through the system thread call and its result. The system thread
call interiors and the cancellation atomic RMW interior are opaque. A call to
the atomic intrinsic costs one plus its argument and comparison fronts. The
count uses production code with test hooks elided.

Positive charges are anchored at the accepted
`control->consumed += work` store. Issued preparation and settlement
zeroes are anchored at the successful cancellation RMW in
`wl_evaluation_control_source_observation_zero_locked`. It runs on the
same active BANK generation and makes no consumed store. A sticky stop
returns before that RMW. An RMW that observes cancellation refuses the
preparation zero. Neither refusal supplies the successful edge below.

| Locked charge kernel prefix | Reached source operations | Upper |
| --- | --- | ---: |
| Kernel initialization and first guards | `rc` initialization (2), inactive check (5), accounting check (4), stop check (6) | 17 |
| Kernel cancellation check | Address argument (3), zero and order arguments (2), intrinsic (1), comparison right operand, comparison and branch (3) | 9 |
| Kernel finite-limit check | Left comparison (5), short-circuit decision (1), remaining calculation and right comparison (9), branch (1) | 16 |
| Kernel overflow and store | Overflow predicate and branch (8), consumed address, load, work read, add and store (6) | 14 |

The kernel prefix sums to **56**, capped at **64**. On the unretained
issued path, the caller adds one retained-mode argument (1). Inside the
payment helper the two mode/work checks (5) and the direct kernel
arguments and call (5) add **11** before the accepted store. The
success suffix through the caller's result bind holds the kernel
return (2), local bind (1), success branch (3), charged-total update
(6), helper return (2) and caller bind (1). Its sum is **15**, capped at
**16**. The issued preparation zero's success suffix through that same
bind holds cancellation binding and guard (3), stop read and return (4),
helper return (1) and caller bind (1). It also fits the 16-unit cap.

| Connected interval | Actual continuation before the next charge prefix | Total upper with reserve |
| --- | --- | ---: |
| Group 2 zero → CURRENT 13 | Increment (4), loop return and termination test (8), action/result readiness guard (13), next-success guard (3), policy argument and call (5) and extra issued payment front (11). Sum 44, cap 48. | 16 + 48 + 64 = **128** |
| CURRENT 13 → CLOSE 6 | Success guard (3), two active flag stores (6), action and payload reads, indirect call and outcome store (11), consume body (17), three clear/called stores (11), policy argument and call (5) and extra issued payment front (11). Sum 64. | 16 + 64 + 64 = **144** |
| CLOSE 6 → settlement preproof RMW | Payment suffix (15), settle front and deferred report initialization (3), preparation guard (2), direct zero front (3), observation through RMW (16). | **39** |

The 17 in `wl_columnar_session_financier_action_consume` are payload
binding (2), control read, short-circuit decision, report-valid read,
negation and branch (9), phase address, value and store (4) and return (2).
Each edge stays within quantum 256 on the specified successful path.
Earlier preparation and later return travel are separate obligations below.
The counted branches are in
[`evaluation_control.c`](../../../wirelog/evaluation_control.c) and
[`columnar/session.c`](../../../wirelog/columnar/session.c).

### Performed lower and carry

Use disjoint performed C work as the lower, with no private MAIN or physical
release credited here.

- From the BOOT store to the binding RMW, count the issued payment
  suffix through the caller bind. Lower **15**.
- From the CURRENT store to the CLOSE store, count the success predicate
  (1), callback-active and locked-metadata flag stores (2), action and
  payload evaluations (2), the two consume member reads (2), phase store
  and callback return (2), returned action result store (1), lock flag
  clear, action-called store and callback-active clear (3). Lower **13**.
- From the CLOSE store to the settlement preproof RMW, count the issued payment
  suffix, including the actual charged-total update. Lower **15**.
- Use lower 0 for the other intervals ending at preparation zeroes and from
  the group 2 zero to CURRENT.

Let `P` be the combined incoming Source promise immediately before the
accepted BOOT 10. BOOT raises it to `P + 10`. The suffix through the
binding RMW performs at least 15, leaving at most `P`. The preparation
zeroes add no coupon. CURRENT raises the residual to at most `P + 13`.
Before CLOSE it drops to at most `P`. CLOSE raises this to at most
`P + 6`, and the residual at the finisher zero is at most `P`. The
largest peak is at most `P + 13`, so this successful path from BOOT to
public return stays within 256 when `P <= 243`. The settlement zeroes add
no coupon, so the residual at public return is also at most `P`. It passes
to the actual successor.

Let `Q` be the combined incoming promise at the successful OPEN RMW.
The five context and lane stores in the OPEN suffix perform at least 20
units, disjoint from the later payment suffixes. No positive coupon is
accepted before BOOT. Thus `P <= max(0, Q - 20)` and the incoming BOOT
condition holds for `Q <= 256`. The remaining entry proof precedes OPEN
and includes carried promise from FINISH, REPORT, DETACH and RELEASE.
The outgoing residual applies to the next public operation and deferred
TAKE. Neither private rearm nor settlement discards it. Other financial
recipes, production protocol refusals and MSVC widths have separate
proof obligations.

### Repeated scalar MAIN funding while Original is active

The four STRING fixtures exercise consecutive scalar MAIN actions while
the same Original generation is still active. They cover entry from a
private charge of at most 128 to a charge of 256 and repetition at 256.
Between a pair, the actual MAIN FINISH issue, its TAKE,
the MAIN REPORT issue and its TAKE occur in that order. The test records
the active Original ID and its consumption at both MAIN endpoints and
requires an unchanged pair. In that same active generation the consumed
counter is monotone, so the witnessed interval has no additional Original
coupon. The recorded amounts identify the executed financial products.

For successful FINISH and REPORT, the three actual payment suffixes are
the same issued helper suffix counted above. Each performs at least 15
following its accepted store. The OPEN suffix performs at least 20.
One issue reduces the incoming promise by at least 36, with floor zero,
from lower 65 and payment 29. Its READY TAKE reduces it by at least 25
from lower 35 and payment 10. The four actual stages therefore lower the
residual by at least 122, with floor zero. These lower subsets are disjoint
across the four stages. Each stage's local peak remains within 256 on
incoming promise at most 256.

Before the next private rebegin, `wl_columnar_session_main_action` invokes
the actual `wl_columnar_session_main_native_prove` on the selected scalar
route. Its live BASE checks perform at least 73, from the 12 predicate
operand and call fronts (61) and their decisions (12). The financier
checks perform at least 82, from the 15 predicate fronts (67) and their
decisions (15). The total lower of 155 excludes the called helpers' work,
the remaining tuple and slot checks and the later `main_execute` proof.
This is a separate invocation of the checks from those counted in the
previous Source stages.

For entry, let the combined promise be at most 256 before the actual
prelude of a qualifying charge of at most 128. The lower of 155 leaves
at most 101, so the private payment leaves at most 229. The four Source
stages and the next distinct prelude then reduce it to zero before the
first 256. From that point each 256 acceptance starts with zero and
reaches 256. Its four Source stages and the following prelude reduce it
to `max(0, 256 - 122 - 155) = 0` before the next acceptance.

This result assumes the given entry promise, the selected order and no
additional coupon between the listed payments. The containing Original
prefix must still establish that incoming promise. Original generation
changes, unsuccessful branches and the remaining physical intervals
require separate proof.

### Issued OPEN and offer claim

Ordinary offer admission opens the actual BANK at the final context
address. It recognizes the canonical policy and initializes the rest of
the automatic scope between two live BANK observations. It publishes
the scope and releases admission only after successful OPEN. The canonical
executor observes again after initializing its preparation prefix.
CLAIM then checks the exact stable slot, the actual actor and result
link, the canonical offer, and the offer's policy and idle state in
four packets. Each uses the same validation helpers as synchronous
generic CLAIM. Only the last successful packet sets busy. After the
issuer schedules the result, continuation authenticates the saved
context and observes before checking and charging BOOT. These
observations issue no work and retain a sticky stop. A refused CLAIM
does not publish a result.

Issued settlement records that the sealed private OP controller retained
its fixed ID, capacity and two references, and publishes inactivity under
BANK. A later issued OPEN can reuse that proof under the same lock if
there is no context, running action, observation, retained frame or close.
It still creates the active attempt and performs the actual cancellation
RMW. The ordinary BIND issuer uses the same checked settlement, including
an actual zero-consumed report when it selects binding complete. That
report establishes the rearm proof for the first subsequent offer just
as a settled metadata action does. The constructor finisher also
publishes the same proof after checking the actual fixed attempt and
settled report. Its callers all rearm the private counter before the
first BEGIN. This covers the two-head Source constructor that precedes
an issued offer. The constructor's paid work still carries into its
continuation. Other reports select the full checks.

The Columnar producer publishes its actual offer address in the Session
head. An ordinary no-ticket STEP with a nonempty recipe reads that slot
under admission and checks the live busy slot and current actor before
opening BANK. The ordinary deferred binding also publishes its exact
root and busy slot before opening. A typed ready MAIN receipt replaces
the offer after binding completes. A no-ticket STEP checks that receipt
and its live actor before running the general offer and binder selectors.
A foreign call falls back and leaves the receipt and report intact.

| Successful STEP entry → OPEN interval | Expanded upper |
| --- | ---: |
| Published offer after a fixed rearm proof | **256** |
| Published ordinary BIND on a newly attached private control | **256** |
| Published ordinary BIND after a fixed rearm proof | **248** |
| Ordinary MAIN result receipt opening a fresh retry | **240** |

The private factory proves the owner and reference pair before exposing
BANK, and initializes the inactive controller's limit. This state has
no report and does not activate a generation. OPEN still publishes the
actual attempt ID and observes cancellation. The full-check offer path
after another kind of report remains outside these bounds. The real
active-generation RMW samples cancellation before the three private
accounting and report-status resets. BANK excludes readers through the
resets, cancellation report and context publication. Moving these three
stores costs 12 units after OPEN and saves 12 before it. The earlier
typed receipt check adds six units to BIND and offer entry and avoids
eight units in ordinary ready entry. The admission-owned context test
adds six units when it falls through to a fresh OPEN. These
intervals give no bound on the combined promise carried in from a prior
STEP or on the BIND work after OPEN.

| Successful interval | Expanded reached work | Upper |
| --- | --- | ---: |
| OPEN RMW → first admission RMW | OPEN suffix (60), result and recipe checks (7), canonical eligibility (35), observation front (9), saved context and observation (128). Sum 239. | **248** |
| First → second admission RMW | Observation return (33), scope setup (79), observation front (7), saved context and observation (128). Sum 247. | **248** |
| Second admission RMW → executor RMW | Observation return (33), admission release (26), STEP dispatch (26), executor setup and preparation prefix initialization (34), observation call (7), saved context and observation (128). Sum 254. | **256** |
| Executor RMW → pre-CLAIM RMW | Observation return (33), offer and receipt stores (34), recipe/eligibility checks (33), claim call (10), arguments (9), context call and checks (108), result guard (2), observation (18). Sum 247. | **248** |
| Pre-CLAIM RMW → slot RMW | Loop and callback front (40), adapter and resolver (31), slot proof (72), status and observation (20). Sum 163. | **176** |
| Slot RMW → actor RMW | Loop through observation fronts (62), adapter and resolver (32), actual actor checks (147). Sum 241. | **248** |
| Actor RMW → offer check RMW | Loop through observation fronts (62), adapter and resolver (32), offer checks (60). Sum 154. | **160** |
| Offer check RMW → claimed offer RMW | Loop through observation fronts (62), adapter and resolver (37), offer policy and busy publication (116). Sum 215. | **224** |
| Claimed offer RMW → continuation RMW | Claim return (40), issuer binding and checks (7), result scheduling (20), canonical guard and calls (26), context lookup, pending-report guard and observation (138). Sum 231. | **240** |
| Continuation RMW → BOOT store | Observation return (7), preparation setup (20), policy guard (52), success guard and call (10), payment helper and kernel (66). Sum 155. | **160** |

The context lookup's 102 units cover context guards (20), thread
cookie (7), BANK binding (4), lock and status (30), lane address (6),
lane ownership and active-state checks (30) and output and return (5).
The actor proof above covers the observed completed terminal route.
Different actor and terminal selectors need their own counts.

### Issued BANK settlement

The former generic finisher exceeded the interval quantum after the
accepted final zero. In the healthy Linux POSIX/C11 path, a conservative
performed lower of **264** reached only the report's first five field
checks. It comprises the zero return (23), FINISH call and binding (8),
FINISH predicates and result selection (67), report construction (22),
inactive publication, unlock and return (30), report call and getter
(5 + 71), active-ID accessor (13), and the first five field checks (25).
The getter's aggregate copy counts seven scalar loads and seven stores.

The issued finisher now uses the authenticated live OP context while BANK
is held. Issued OPEN establishes the actual controller owner, two private
references and active generation. Continue checks the live context and
thread, requires the quiescent retained state and excludes an active
callback or observation. BANK serializes private controller consumers.
The final zero still executes the charge kernel against the saved
generation and latches cancellation before publishing the seven report
fields and inactive ID. The retained path still uses the generic
finisher. These facts bound the specific preceding edge in the table.

Issued payments now run the same finite charge kernel under BANK exclusion.
OPEN establishes an active saved generation with no accounting error.
Successful payments keep the count within capacity and update the lane
ledger once. Preparation zero therefore requires only the existing real
stop observation. The retained path continues to use generic payments.
The change removes the duplicate private-control lock pair from each
issued positive payment. With binding and group 0 in one callback, this
alone left a performed lower of **260** from BOOT to the group 0 RMW.
The canonical issued adapter now observes a real BANK zero between
binding proof and group 0. The public reservation, admitted actor and
CLAIM busy slot protect the recipe throughout both calls. The binding
proof writes the already validated financial record and exact recipe
into the automatic preparation workspace. Group 0 matches and clears
the recipe receipt, then checks the busy slot and phase. The retained
and generic paths still perform binding within group 0.

| Successful interval | Expanded reached work | Upper |
| --- | --- | ---: |
| BOOT store → binding RMW | BOOT return (15), binding guard and call front (12), callback guard stores and indirect call (12), adapter (16), resolver dispatch and binding call (8), MAIN binding proof (147), receipt store and resolver return (9), callback clears and return (8), result guard (2) and BANK observation (19). | **248** |
| Binding RMW → group 0 RMW | Observation return (8), loop and callback front including the false tuple and action guards (42), adapter (15), resolver and receipt checks (43), callback clears and return (8), status and group count (10), and BANK observation (28). Sum 154. | **160** |

The MAIN binding proof's 147 units cover six local bindings (22),
identity and binding guards (62), MAIN selection (8), canonical recipe,
result, phase and busy addresses (38), preparation and phase checks (9),
record store (6) and return (2). The binding RMW accepts no work.
Outstanding carry passes through it subject to performed work.

### Ordinary BIND after OPEN

The selected published binder observes the same live BANK before and
after initializing its scope and before dispatching the backend. The
backend observes after the reset guard and again after authenticating
the actual bind root and busy slot. The first backend observation
matches the admitted root without dereferencing it. The subsequent
root, cursor and busy checks retain their original protocol order. A
stop at the first observation leaves the cursor and root pending and
records zero in all five cursors. The Core binder uses the same sealed
controller for its preparation observations, payment 10 and settlement.

| Successful interval | Expanded upper |
| --- | ---: |
| OPEN RMW → admission RMW | **208** |
| Admission RMW → initialized scope RMW | **244** |
| Initialized scope RMW → executor RMW | **213** |

For cursors zero through three, the ordinary binder keeps slot and protocol
validation ahead of payment. Within the same BANK lock, a separate read-only
preparation resolves the already validated role's recipe, result, busy slot
and phase. The role publisher receives only that automatic receipt. It runs
after the real payment of 10 and an accepted observation, writes the same
role fields and advances the cursor last. A stop before publication leaves
the role and cursor unchanged. The STRING tests exercise refusal after
preparation with consumption 0 and after payment with consumption 10, for
each role in each configuration, followed by one successful publication.

| Successful interval | Expanded reached work | Upper |
| --- | --- | ---: |
| First Core BIND RMW → pre-slot RMW | Observation return (8), outcome initialization (32), callback and root guard (24), and next observation front (20). | **112** |
| Pre-slot RMW → group 0 RMW | Observation and loop fronts (17), callback entry (18), common root and slot checks (148), output cursor stores (13), and callback return and observation (38). | **256** |
| Group 0 RMW → group 1 RMW | Observation return, loop and callback fronts (55), common root and cursor guards (77), slot selection and unpublished-role checks (65), and callback return and observation (38). | **256** |
| Group 1 RMW → prepared role RMW | Observation, loop exit, cursor checks and callback front (74), slot selection and receipt stores (68), and callback exit and observation (40). | **192** |
| Prepared role RMW → payment 10 | Observation return, branch and payment front (28), and charge kernel to the accepted store (64). | **96** |
| Payment 10 → post-payment RMW | Actual issued payment suffix (15), bounded branch and observation front (28). | **64** |
| Post-payment RMW → role-published RMW | Observation and callback fronts (37), role publication including MAIN's three offer stores (96), and callback return, outcome/cursor checks and next observation (58). | **208** |

The accepted role payment has the same performed suffix of at least 15
before its next observation. With the actual OPEN suffix's lower of 20,
incoming promise `Q` suffices for a payment peak no greater than
`max(10, Q - 10)` and residue no greater than `max(0, Q - 25)`. Cursor four
adds no coupon and retains at most `max(0, Q - 20)` from its OPEN. This is
conditional Source carry for the binder, with the actual residue still
owed to the next operation.

At cursor four, the existing slot checks still precede the completion
check. The bounded binder then verifies the last-role journal and the MAIN,
MAINTENANCE, OBSERVER and CONSTRUCTOR recipe/result pairs in that order.
Every successful packet reaches a real observation under the same BANK
lock. No role runs and no positive work is charged. A cancellation leaves
the cursor and published bind offer intact for retry. All four STRING
fixtures cancel after each of the five packets, then complete the binding
once. The generic and retained binders keep the synchronous check.

The post-slot intervals include the zero helper, iteration and group
selection, the callback fronts, the common root/cursor checks and the
entire selected header or role check. The header interval reserves 256
units and each role interval reserves 240. From the last role observation
to the settlement pre-report observation the cursor guard, completion
outcome and finisher fit within 176. These bounds cover the selected
successful cursor-four path. The backend dispatch to the first Core
observation and the later settlement to public return still require
separate counts.

### Ready receipt observation

The canonical result publisher identifies a successful called MAIN
receipt before settling BANK. The next ordinary STEP checks the same
result's ready flag, final financial result and current thread before
opening the private OP generation. It adopts that context at its
original address, pays 10 and observes cancellation. The scope is
initialized before a further observation under admission. Only the
matching result can use its TAKE observations. Refusal before delivery
keeps the existing ready receipt and does not repeat the financial
action. The cancellation reports consume 0 before payment and 10 after
it.

| Successful interval | Expanded upper |
| --- | ---: |
| OPEN RMW → adoption RMW | **208** |
| Adoption RMW → accepted payment 10 | **100** |
| Payment 10 → post-payment RMW | **36** |
| Post-payment RMW → initialized scope RMW | **240** |
| Initialized scope RMW → pre-backend RMW | **256** |

An adopted observation kind is set only after the same issued OP context
pays 10 and passes its next real RMW. Settlement clears that kind under
BANK. Both READY progress and proof still check the current thread, actual
context, bank lock, callback exclusion and adopted kind. The adoption
proves the running, quiescent and paid state for the linked context. A
generic observation with the same payment cannot use these READY cuts.
The repeated Core progress front through the actual RMW is bounded at
105 units, including context and thread checks (27), BANK lock and lane
selection (40), live context and kind checks (20) and the RMW front (18).

The pre-backend observation follows selection of the legal STEP callback.
The successful interval includes the setup observation return and
admission unlock (68), STEP mode, scope and callback selection (67), and
the direct READY call and Core observation (118), for upper **253**. A stop takes the
unstarted cleanup path, which restores the previous pending state while
leaving the ready receipt intact. The tests inject that stop on all four
STRING fixtures and consume the same result once on retry.

Columnar observes again after the live backend and endpoint busy checks
and before changing the completed owner's invocation markers. The selected
completed branch observes before and after the actual owner scope check.
Stops at these boundaries return through the admitted unstarted
cleanup. The tests retain the same completed ticket, operation identity,
attempt ID and receipt across the stop. The selected pre-backend to
Columnar entry interval comprises the Session return and backend call
(51), the Columnar entry checks and call front (46), and the scoped
progress observation (145), for upper **242**. The 46 includes at most
three additional units for the EDB refusal bit after eliminating the
local session-pointer binding. The
[public entry worksheet](../2300/K3_SOURCE_RETURN.md#controlled-edb-classification-at-public-entry)
accounts for both supported outcomes of that bit. On the healthy
completed-owner path, the next edges are entry to completed selection
(57 + 23 + 145 = **225**), completed selection to owner
(57 + 46 + 145 = **248**) and owner to the first invocation observation
(57 + 37 + 149 = **243**). Each sum includes the preceding observation's
return and the next full scoped observation.

The second invocation observation formerly led through the full
completed-owner validation before the next READY observation. A disjoint
performed subset on the selected CLEANUP path was **274**. It includes
the preceding RMW suffix (7), the four initial guards (34), two local
bindings (8), the main completed-owner predicates (104), the origin
predicates (52) and a subset of the next Core observation (69).

The invocation observes again before entering the backend body.
Completed dispatch checks the same predicates in order with the actual
adopted BANK locked. It checks the owner envelope, the Original and
published state, and the observed origin before the existing transaction
or terminal proof. Each successful packet takes a real observation.
The read-only validation releases the BANK before changing invocation
acceptance or starting cleanup. Successful validation leaves the adopted
generation available for the same receipt. An actual stop settles that
generation with its earlier payment of 10. It leaves the receipt and
completion pin pending for retry. The surrounding invocation clears its
temporary backend marker on return. The four STRING configurations
exercise cancellation before the body and at each new packet boundary.

The selected healthy completed CLEANUP path reaches these observations
with C1 disabled and no reset or prepared acknowledgement.

| Interval | Expanded reached work | Upper |
| --- | --- | ---: |
| Invocation second RMW → body RMW | Prior scoped return (57), unselected C1 checkpoint (38), scoped body observation (153). | **248** |
| Body RMW → validation entry RMW | Prior scoped return (57), body dispatch and validator call (42), Session scope front (40), BANK authentication and observation (116). | **255** |
| Validation entry RMW → envelope RMW | Entry return, proof setup and callback (31), callback binds and initial guards (52), envelope predicates and observation (82). | **165** |
| Envelope RMW → state RMW | Observation return (11), Original and published-state checks (67), next observation (36). | **114** |
| State RMW → origin RMW | Observation return (11), no prepared ACK (4), origin and actor checks (58), next observation (36). | **109** |
| Origin RMW → validation exit RMW | Observation return (11), transaction checks (38) or terminal checks (29), clear the temporary proof and flags (9), final zero (18). | **76** |
| Validation exit RMW → cleanup progress RMW | BANK and Session return (50), result and owner bind (7), current actor and acceptance (18), phase and cleanup checks (26), scoped observation (153). | **254** |

The former path from completed cleanup progress to terminal financier
progress had a performed lower of **269**. It includes a subset of MAIN
dispatch (12), both reached bootstrap eligibility checks and their
dispatcher (111), the terminal birth proof (70), and the surrounding
observation subsets (7 and 69). The four fixtures select the completed
terminal route with a pending financier and no selected MAIN, frontier
or bootstrap dispatcher. They include both live and freed transaction
states.

The admitted completed caller now checks those read-only dispatch
conditions under the same adopted BANK with an observation after each
group. It checks the actual terminal birth proof before releasing BANK
and invokes the existing terminal financier only on that selection.
When an earlier dispatcher is eligible, the original disposal path
keeps priority. It acquires no selection from this proof. The injected
stops after the frontier, bootstrap and terminal selection checks retain
the same pin, financial phase and pending receipt with actual payment 10.

The terminal financier observes a ready ordinary receipt before preparing
its local outcome and retains its observation before TAKE. The early
observation requires the actual ready receipt and an absent outer-source
result. The outer-source route retains its precedence. A stop at
financier entry returns through the ordinary TAKE refusal path, leaving
the terminal phase, completed pin and ready receipt unchanged. All four
STRING configurations exercise this stop with actual consumption 10.

The selected completed terminal FINISH and retained REPORT deliveries
can leave the actual adopted observation active after ACK. The old
FINISH path to Core's completion capture had a performed lower of
**286**. The subset includes the post-ACK settlement and return (88)
and separately reached completion guards (198). The four configurations
reach completed CLEANUP with the same owner before and after delivery.
FINISH advances to a pending REPORT offer. A retained REPORT advances
the financier to REBEGIN.

The typed proof selects this continuation under BANK for the completed
terminal route. It checks the actual ready output, live invocation and
financial phase, then delivers the same receipt once. A stop at the
existing post-ACK observation still settles immediately. A successful
observation keeps the controller active through receipt application,
the financier's scalar continuation and backend return. Only the
future offer descriptor may be published before Core settles. No new
payment or BANK phase is made in this tail.

A later stop records the actual payment of 10 and preserves the
already copied phase. All four STRING configurations exercise each of
the new post-ACK boundaries on FINISH and check that the old receipt
stays consumed and the next REPORT remains pending. The public
completion capture and the following OPEN need separate bounds.

The FINISH successor offer used to leave a performed lower of **264**
between the financier and terminal return observations. The shared
defer routine now separates its read-only eligibility checks from the
descriptor stores. An already delivered FINISH observes at entry and
holds its actual BANK through the slot proof. The descriptor publishes
after release under the same Session reservation. A stop during the
read-only proof settles the actual controller and completes the shared
checks synchronously before the required publication. Tests stop at
both boundaries and verify the same pending REPORT, consumed FINISH,
and preserved completion pin. The selected healthy upper counts are
252 from financier to defer entry, 217 to the held check's entry,
147 to the slot observation, 102 to proof exit, and 249 through the
descriptor stores and next terminal observation.

The delivered receipt can keep its actual observation through Core's
first completion capture, the admitted completion endpoint and the
second capture. The endpoint keeps its ordinary Source kind. The
separate READY observation observes cancellation during the same
read-only checks, using its existing adopted generation. Stops leave
the copied FINISH or retained REPORT state intact and the completion
pin pending. Core settles the controller under the acquired admission
lock before releasing the last active operation. No backend callback
executes under that admission lock.

The tests cover the new Core boundaries on the actual FINISH receipt
and the final settlement boundary after a retained REPORT. The report
records 10 consumed, with the FINISH successor pending at REPORT or
the already received REPORT advanced to REBEGIN. The next operation
still needs its own incoming carry and observation-distance proof.

The former Core return observation to completion endpoint observation
had a performed lower of **263**, from the exact contract guards,
return classification, endpoint event setup, and observation fronts.
The guards keep their original order with separate observations after
the backend ownership checks and after the Session scope and protocol
checks. A real observation also precedes the shared completed
validator on the continued delivery. A stop keeps the existing
completion event and the pending continuation. The selected contract
edges have uppers 246, 254 and 235. The capture and recapture fronts
reach the shared validator entry through bounds of 246 and 217.

The preceding Core recapture to admission release had a performed
lower of **266** with the existing completion pin. Core now observes
after proving the endpoint event's Session and admission. It keeps
the same observation through the copied completion values, the two
owner comparisons and the pending record. The actual comparison still
checks each receipt's shape followed by its exact identity and result.
The second comparison runs with admission held and takes BANK in that
order. Only those read-only checks execute during the held BANK
comparison. Cancellation preserves the same mandatory comparison,
pending receipt and existing completion pin. No copied completion
record acquires its own controller or authority.

The pending release finishes the exact adopted READY generation with
one BANK acquisition and one final cancellation observation. This
replaces the earlier release observation followed by a separate generic
end. It records the actual report and invalidates the context before
Core releases admission. Generic observations and copies of the actual
context cannot use this finalizer. The four FINISH and retained REPORT
fixtures stop at the actual final observation and preserve the
delivered phase and settled payment of 10.

The compact final observation alone left a performed lower of **258**
before the next issued REPORT OPEN. All four configurations matched
the completed FINISH, actual READY payment of 10, exact pending REPORT
descriptor and the next opening of the same BANK.

The successful FINISH now names its actual next phase in the typed
delivery proof. After the pending completion comparisons, Session
checks the exact next descriptor and phase, actor, empty retained
ticket and settled presentation. It seals the FINISH receipt report
and starts the next issued generation at the stable admission address.
The old report remains readable. Both parked modes attach at the same
real observation before reading the successor kind. The same actor's
subsequent STEP rechecks the exact REPORT offer and runs the ordinary
issued CLAIM and payments. A STEP scope uses one context address for
its mutually exclusive issued and observation modes. Confirmed
REPORT-to-REBEGIN and unmatched phases use the normal settlement.

A stop before the handoff records 10 for the delivered receipt.
A stop at parked OPEN or admission release records 0 when the next
actor attaches. That stop leaves the pending REPORT untouched.
The four configurations check healthy 10-to-29 settlement, sticky
0 recovery and unchanged reports on foreign, copied, cross-BANK,
reset and destroy refusals. The carried promise survives the handoff.

Dispatch observes the adopted generation at the invocation, relevant
MAIN or terminal branch, and the matching receipt. The read-only TAKE
proof holds the actual BANK and uses that same generation between
validation packets. Its private context is cleared before release. On
the observed live MAIN branch, the base and financier packets have
expanded upper bounds of 197 and 191. The proof authenticates the ready
receipt, mask and head before the final observation. The caller copies
the result, clears readiness and publishes the confirmation only after
that observation succeeds. The same BANK lock protects the sealed
delivery callback, and the read-only proof capability is revoked first.
A real observation after delivery determines the report's stop before
settlement. A refusal before delivery keeps the existing receipt. A stop
after delivery leaves the receipt consumed and the backend applies the
already copied phase. Four real STRING cases exercise that latter stop
and check that the old ready flag stays clear and CONSUME runs once.

The confirmation observation to the post-delivery observation includes
the pre-delivery guards and callback front (24), the Session receipt
binding, output copy and ready clears (76), typed confirmation and
head publication (58), and the callback return and real observation
front (24). The selected successful interval fits within **208**. The
stop-affected report and public return are subsequent work.

The observed completed MAIN branch selects the terminal origin after the
constructor, observer, live CLOSE, active MAIN and prepared-parent route
checks. It makes a real observation after the origin identity checks
and before selecting the financial record, owner and operation ID. It
then verifies the completed kind at operation ID zero before the next
observation. Each of the four STRING fixtures cancels at this origin
observation for the terminal CONSUME receipt and consumes the existing
receipt once on retry.

| Completed MAIN receipt interval | Expanded reached work | Upper |
| --- | --- | ---: |
| Route entry RMW → origin RMW | Observation return (13), constructor and observer exclusions and origin bind (16), CLOSE, active MAIN and prepared-parent selectors (106), origin identity checks (14), and held-BANK observation front (75). | **256** |
| Origin RMW → tuple selection RMW | Observation return (13), record and owner selection (19), prior and bootstrap route checks and operation ID bind (35), completed kind guard and assignment (15), and held-BANK observation front (75). | **192** |

The sole positive READY payment is 10. The same issued payment suffix
performs at least 15 before the post-payment observation, without using
receipt validation or private MAIN work as evidence. With incoming
promise `Q` at OPEN, the five actual OPEN stores perform at least 20
before payment. The payment peak is at most `max(10, Q - 10)` and
remaining promise is at most `max(0, Q - 25)`. These are conditional on
the given incoming promise. Receipt proof, settlement and delivery add
no Source coupon and do not discard that residual. This does not bound
intervening grants or the bridge to the next OPEN.

The remaining dispatch, phase-transition and confirmation-to-public-return
intervals and cross-call carried-promise proof remain separate.

### Completed terminal tuple preparation

The four reference configurations reach group 1 for a completed
CLOSE_CONSUME with terminal operation ID zero and an inactive, complete
step. The earlier, bootstrap, prepared CLOSE, main action and prepared
parent selectors take their false branches in those observations. The
former group 0 to group 1 interval had a conservative lower of **309**
on this branch. Canonical issued preparation runs role selection, origin
validation, terminal record selection and terminal validation as separate
packets. Each packet reaches a real BANK observation before the next.
The last group records the validated tuple. Session admission and the
claimed busy slot protect the same local recipe and record throughout.
Generic and retained callers use the shared checks synchronously.

| Successful interval | Expanded reached work | Upper |
| --- | --- | ---: |
| Group 0 RMW → role selection RMW | Loop through resolver entry (91), role routing (101), receipt and callback return (17), status guard (2), BANK observation (19). Sum 230. | **240** |
| Role selection RMW → terminal origin RMW | Through resolver dispatch (73), receipt and validation call (27), origin checks (118), callback return, guard and observation (29). Sum 247. | **256** |
| Terminal origin RMW → terminal selection RMW | Through resolver dispatch (77), receipt and selection call (25), selection body (56), callback return, guard and observation (29). Sum 187. | **208** |
| Terminal selection RMW → terminal validation RMW | Through resolver dispatch (81), receipt and validation call (27), terminal validation (113), callback return, guard and observation (29). Sum 250. | **256** |
| Terminal validation RMW → group 1 RMW | Through resolver entry including the false action guard (95), receipt and tuple call (25), tuple stores (27), tuple kind validation (17), callback return, status and completed group store (18), BANK observation (27). Sum 209. | **224** |

The origin checks include the actual allocation identity and actor thread
checks. Terminal validation includes the completed route's full identity,
session, inactive step, operation, controller, actor thread, phase and
owner checks. It records the selected kind in the automatic workspace
before its zero. The group 1 completion then copies the tuple and applies
the existing kind guard. The packet observations contribute no coupon.

### Active MAIN tuple preparation

The four fixtures also reach the selected MAIN route for FINISH and REPORT
with a live transaction, an inert prepared parent and no begin failure.
The preceding implementation performed at least 261 units from group 0
while still validating the tuple. The same packets now route and check
the Original and actor, check the current financier, and validate the
transaction context. The final packet checks the reported funding identity
and ID when required, then builds and validates the tuple. Each boundary
uses the real BANK observation and adds no coupon.

| Successful interval | Expanded reached work | Upper |
| --- | --- | ---: |
| Group 0 RMW → MAIN role selection RMW | Common route less the terminal and prepared-parent paths. Sum 214. | **224** |
| MAIN role selection RMW → Original and actor RMW | Entry (59), receipt, route and call (21), Original and actor checks (111), callback, status and observation (29). Sum 220. | **224** |
| Original and actor RMW → financier RMW | Entry (59), receipt and call (18), financier checks (106), callback, status and observation (29). Sum 212. | **224** |
| Financier RMW → transaction context RMW | Entry (59), receipt, route and call (21), live context and origin checks (145), callback, status and observation (29). Sum 254. | **256** |
| Transaction context RMW → group 1 RMW | Entry (63), receipt, route and call (29), report agreement and tuple (71), kind validation (17), callback, status and observation (45). Sum 225. | **240** |

Within the separate CURRENT → CLOSE interval, the selected FINISH action
with an active attempt and the selected REPORT action each have an upper
of 250. Both use 118 for the common payment and callback fronts. FINISH
adds 21 for its wrapper and 111 for its checked active finish. REPORT adds
30 for its wrapper and 102 for its checked report, including a 24-unit
cap for copying the seven fields of the saved report. These are local
bounds. The full FINISH and REPORT carry paths and the PARKED and
begin-failure tuple branches still need their own proof.

### Action selection and group 2 publication

Canonical issued preparation selects the same action as the synchronous
path and stores it with the exact recipe in the automatic workspace.
Between selection and publication, the actual BANK observes cancellation.
The admitted operation and busy slot keep the action inputs and phase
stable. Group 2 consumes the receipt, copies the tuple and sets the
published flag last. A stop at the selection observation leaves the
action uncalled and group 2 incomplete.

| Successful interval | Expanded reached work | Upper |
| --- | --- | ---: |
| Group 1 RMW → action selection RMW | Observation return, loop and packet guards (32), callback front (19), adapter and resolver (51), action selection (88), callback return, status and BANK observation (29). Sum 219. | **224** |
| Action selection RMW → group 2 RMW | Observation return and status (10), prepare call and callback front (21), adapter and resolver (55), publication (76), callback return, status and group count (18), BANK observation (27). Sum 207. | **224** |

Action selection includes the phase check, role dispatch and the actual
48-unit financier selector for CONSUME. Publication counts six result
field assignments (38), receipt checks, clear and result binding (17),
source action and payload stores (14), publish flag (5) and return (2).
These bounds connect group 1 and group 2 in the successful completed-id0
MAIN CLOSE_CONSUME path. Other selector branches, financial predecessors
and containing caller intervals need separate bounds.

### Claimed result and public return

The former post-settlement resolver path reached a performed lower of
**283** before public return. The typed canonical issued path now runs
the shared result checks in two packets under the live BANK. The first
authenticates the role, step, busy slot and bound recipe/result pair.
The second validates scheduled/ready state and offer consistency,
computes the exact receipt mask and stores the protocol, action outcome
and semantic validity. The next packet stages the checked mask and head
under the same active BANK. The exact receipt records that the publisher
ran. The financial result and ready flag are set after the final BANK
observation and report settlement. The occupied Session reservation and
busy slot protect the staged descriptor until it can be consumed. A failed
CLAIM never earns a publication receipt.

| Successful interval | Expanded reached work | Upper |
| --- | --- | ---: |
| Preproof RMW → result auth RMW | Observation return and status (13), prepare callback and adapter (35), resolver dispatch and call (16), actual bound-pair proof (67), receipt and callback return (17), next observation (19). Sum 167. | **176** |
| Result auth RMW → prepared result RMW | Observation return and status (13), prepare/callback/adapter (30), resolver receipt and call (23), scheduled and offer proof (60), publisher receipt (9), outcome copy (42), callback return (8), direct observation and status (21). Sum 206. | **208** |
| Prepared result RMW → pre-report RMW | Observation return and status (13), eligibility callback and adapter (30), immutable TAKE eligibility proof (34), typed staging and receipt flag (52), callback return (9), finisher entry, ownership and observation (70). Sum 208. | **224** |
| Pre-report RMW → next report RMW | Observation return (7), five invariant report field stores (31), continuation selection and call fronts (16), next observation (18). Sum 72. | **80** |
| Active report handoff RMW → final RMW | BANK release and return to Session (44), exact pending continuation, admission lock, holder checks and parked argument (77), same-context BANK reentry and both context checks (110), final report observation (24). Sum 255. | **256** |
| Active handoff's final RMW → public return | Stop, result and inactive publication (42), linked context settlement and result bind (55), settled and staged checks (18), ready/busy/scheduled stores (13), and already-held admission release (56). Sum 184. | **192** |

The staged report is private under BANK exclusion. Stop and result are
stored after the actual final observation and the report becomes visible
only on settlement. A sticky stop returns without another cancellation
RMW and does not furnish the successful edge in the table.

An accepted ordinary READY-producing issuer can leave its real active
context registered while Session reacquires admission. It still owns the
sole active operation. It first releases BANK, then acquires admission
before BANK in the normal order. The final driver checks the exact live
context, actor and preparation before the late RMW, settles the real
report and releases the reservation once. No public call inherits that
automatic context. Cancellation after reacquisition records 29 for the
selected CONSUME action and retry observes that action once.

The four STRING fixtures also cancel after the typed presentation is
staged and before the first report observation. The report records 29
consumed, and retry delivers the already performed action without a
second CONSUME.

The completed issued-to-READY bridge on `0c0ca863` still exceeded 256.
Actual matching traces in all four STRING configurations paired the
active issuer's last RMW with the successor OPEN and the same TAKE. A
conservative performed subset after removing doubtful branches was 114
units in the predecessor and 149 in the successor. This excluded user
and mutex interiors and was a lower bound of 263.

An eligible settled issuer now starts the next real zero-paid OP phase
at a stable address owned by its existing admission. The predecessor's
actual completed report stays intact. The next same-thread STEP attaches
that generation to its own automatic scope. The active token excludes
other BANK use, a foreign STEP and destruction while the receipt is
pending. The prior report can still be read by diagnostics. A reset
while the pending generation is active returns EBUSY. A stop at either
of the two predecessor observations remains sticky and settles in the
next STEP with consumption 0. That stop leaves the receipt pending for
retry, with a single CONSUME in all four fixtures.

Installation requires an empty retained ticket. A new retained ticket
requires a successful standby prepare before writing that ticket. The
attached parked context makes that prepare fail. The other retained
ticket writers advance an existing ticket. A copied parked context, a
context presented to another BANK and a replay after attachment all
fail before observing or transferring the pending generation.

| Selected healthy interval | Expanded reached work | Upper |
| --- | --- | ---: |
| Issuer final RMW → parked OPEN RMW | Prior settlement suffix and context release (61), next activation stores and actual observation (45). | **112** |
| Parked OPEN RMW → before receipt publication | Actual BANK suffix and stable context setup (71), next call and guards (16), and parked observation (89). | **176** |
| Before receipt publication → admission release RMW | Parked-observation suffix (32), Session receipt, scope and release fronts (81), saved terminal-kind check and store (21), and sealed BANK observation (89). | **240** |
| Admission release RMW → first reentry RMW → next attach RMW | The first parked observation uses the exact actor cookie before selecting the attach. The completed pin variant includes the additional identity checks. | **251 / 168** |
| Next attach RMW → adoption RMW | BANK relink, return and Session transition (80) and adopter authentication and observation (132). | **224** |

For an issued terminal BEGIN refusal, the qualified receipt keeps its existing
foreign WORK_LIMIT result after it is parked. A foreign STEP checks the exact
published result slot and actor and leaves the BANK, paid report and pending
receipt intact. Active MAIN finance retains its existing EBUSY precedence.

These intervals use the real active parked generation at both sides of
the public boundary. No extra coupon is accepted at OPEN or attach. The
remaining carried promise is retained through both, with the actual
READY payment made only by successful adoption. The terminals and
transition-to-public-return paths that do not select this parked form
need their own proof.

### BIND role through public return

The completed ordinary role-0 report to the next opening on the same
BIND root previously had a performed lower bound of **284**. The four
STRING configurations paired the successful report of 10, the actual
cursor advance to 1 and the next opening of the same BANK.

After publishing a successful ordinary role, Core now seals that real
report and opens the next zero-paid BIND phase at the stable admission
address. Session releases its inner admission lock before Columnar
receives the binding outcome. The sole active operation still reserves
the context. The bound route observes the parked generation through
the result return and public admission release. The next STEP attaches
it before rechecking the published root and invoking the same binder.
The owning BANK is the cookie for that BIND standby, so a different
thread may continue the existing root, even after the previous thread
leaves. READY and issued REPORT retain their thread cookies.

The parked report remains readable at 10. Stops at parked OPEN or
public admission release settle the successor at 0 on attachment,
leaving the already advanced cursor and root available for retry.
The four configurations check thread transfer, copy and cross-BANK
rejection, reset and destroy refusal, cancellation and completion.
Roles 0 through 3 can open the next BIND phase after successful
publication. The cursor-4 validation selects completion with no role
payment and no new BIND standby.

| Selected successful interval | Expanded upper |
| --- | ---: |
| Authenticated root RMW → before admission lock RMW | **233** |
| Before admission lock RMW → admission-held RMW | **203** |
| Admission-held RMW → first Core BIND RMW | **181** |
| Role report final RMW → next BIND parked OPEN RMW | **108** |
| Parked OPEN RMW → binding outcome observation | **216** |
| Binding outcome observation → backend return observation | **240** |
| Backend return observation → public admission release RMW | **187** |
| Public admission release RMW → attach RMW, including a changed thread | **250** |
| Attach RMW → BIND-kind RMW | **218** |
| BIND-kind RMW → initialized BIND scope's first RMW | **225** |

These counts use the expanded production C rules above. The
result-return interval includes the paid role's actual cursor journal.
The attach interval includes the additional owning-BANK cookie
comparison before its real zero. The completion return after cursor 4
and the carry through the subsequent Original remain separate.

The ordinary issued admission sets pending and sole active operation
before OPEN. Both public destroy APIs check that state under admission
before setting closing. Neither can set it during this scope. The typed
return still uses the shared checked unlock and closing signal for the
callers that can reach that branch. The test calls `wl_session_try_destroy`
before release and checks EBUSY plus unchanged ownership.

## Injected private BANK cancellation at the consume boundary

The test targets the real terminal MAIN phase before its BANK call, outside
the BANK lock. It uses cancellation seams on either side of the action and
after CLOSE pays. In every fixture the Original was already committed and
inactive, and the cutoff batch and Original report remain intact during
recovery. These tests request cancellation on the real private BANK
through test hooks. In the production build that controller is private
and never loaned, and the lane-cancel requests are hook-only. Cancellation
on the separately owned Original does not write the BANK flag.

| Stop | Settled BANK report | Action and continuation |
| --- | ---: | --- |
| Before the initial OPEN cancellation observation | CANCELLED, consumed **0** | No issued preparation or action runs and no scope is published. The pending step retries the same action. |
| After slot, actor, offer check or final offer claim | CANCELLED, consumed **0** | The actual CLAIM completes, BOOT refuses, and no preparation group or action runs. |
| After binding proof | CANCELLED, consumed **10** | No preparation group completes, CONSUME is omitted and the same phase is retried. |
| After preparation group 0 | CANCELLED, consumed **10** | Exactly one preparation group completes. The action is omitted and the same phase is retried. |
| After role selection, terminal origin, terminal selection or terminal validation | CANCELLED, consumed **10** | Group 0 is complete, group 1 and CONSUME are omitted, and the same phase is retried with a fresh workspace. |
| After action selection | CANCELLED, consumed **10** | Groups 0 and 1 complete. Group 2 leaves the tuple unpublished and the action uncalled. |
| Before consume at CURRENT | CANCELLED, consumed **10** | The consume action is omitted. The same phase is retried and applies once. |
| After consume at CLOSE | CANCELLED, consumed **23** | The action has advanced to CLOSE_OBSERVED. Retry observes that phase and does not repeat consume. |
| After accepted CLOSE, after result authentication, after result preparation or after staging the report fields | CANCELLED, consumed **29** | Retry observes CLOSE_OBSERVED and preserves the once-applied consume. |

The actual public EAGAIN retains the completion pin. The quiescent test
reset captures and matches the stopped BANK report before allowing recovery.
All refusal histories finish with one consume, the unchanged Original report,
settled private reports, ACK and pin release, raw-matching rows and events,
and zero governor reservations after teardown. The success recurrence above
covers the healthy production interval. The injected stops supply no
new accepted cut and do not provide a source bound for a refused interval.

The original 12 registered histories passed with native and ASan/UBSan builds
with mbedTLS disabled and enabled, and POSIX GCC and Clang TSan builds.
Native and ASan/UBSan also passed 85 adjacent Source, completion and STRING
registrations each before the cancellation tests were added. The remaining
caller and host proofs are tracked under #2299.

### Live Original scalar FINISH to issued REPORT

The separate live MAIN branch permits an adopted READY observation to remain
active through a successful FINISH-to-REPORT application only for the actual
SCALAR retirement roles two and three. The existing MAIN tuple and actor proof,
matching active Original generation, retained funding, and successful called
FINISH receipt remain required. REPORT application and journal capture do not
use this extension.

Once the future REPORT descriptor is published and MAIN clears its busy slot,
the actual READY observation follows that delivery through the backend return
and Core's existing pending-state classification. The classifier can return
the existing native-cleanup-pending state for an outstanding MAIN action.
Session keeps the ordinary pending operation under admission and validates the
published REPORT descriptor, actor and phase before opening its zero-paid
issued standby. The completed-owner endpoint and ticket remain separate.

All four fixtures see the same active Original ID and consumption at MAIN
return and next REPORT attach. They reach live retirement roles two and
three. A stop before the standby opens records the delivered FINISH payment
of 10. Stops at parked OPEN and public release leave that report readable and
settle the successor at 0 on attachment. The FINISH receipt remains consumed,
and the same REPORT proceeds once after retry.

| Selected successful interval | Expanded upper |
| --- | ---: |
| Presentation entry → bound-pair proof | **171** |
| Bound-pair proof → staged receipt | **133** |
| Staged receipt → live MAIN eligibility | **140** |
| Live MAIN eligibility → pre-ACK | **207** |
| Financier return → defer entry | **246** |
| Defer entry → held proof → slot checks → proof exit | **217 / 147 / 102** |
| Held proof exit → MAIN return | **249** |
| MAIN return → body return → invocation return → Core return | **203 / 252 / 240** |
| Capture → outer ordinary observer → first seed guard → second seed guard | **237 / 242 / 233** |
| Ordinary observer → state read → before admission | **249 / 248** |
| Before admission → next-offer observation | **242** |
| Parked OPEN → public release → attach | **211 / 256** |

The ordinary state capture counts both seed predicate checks even though the
selected transaction has no seed. Descriptor validation and issued attach use
the same header, actor and phase checks as the completed FINISH successor.
The incoming combined carry and the later REPORT journal capture remain
separate obligations.

### Completed BIND to Original entry

The previous successful cursor-four final observation to the next Original
BEGIN had a performed lower of **260**. All four configurations reached the
same completed bind root. The six ordinary dispatch checks in the old branch
returned without observing an active Source context.

A successful ordinary bounded cursor-four completion seals its genuine zero-work
BIND report and opens a real zero-paid successor at the existing stable
admission-owned address. Its distinct parked ORIGINAL_ENTRY kind denotes the
same completed bind root. It uses the BIND BANK cookie so attachment remains
actor-free; it is neither a READY receipt nor an issued financial offer.

The next STEP transfers the actual context and authenticates a distinct
ORIGINAL_ENTRY observation kind without accepting a positive charge. A genuine
dispatch observation and observations at the existing Columnar source-checkpoint
wrappers run on that generation. The frame is genuinely settled before the
selected Original `begin_attempt`; the Original's owner, begin checks and
subsequent work accounting remain unchanged. Earlier exits finish the frame
through the owning Session cleanup. An owned checkpoint refusal uses the
existing pre-work refusal path and preserves the completed BIND result.

The four healthy STRING configurations now cancel at actual ordinary dispatch
from a different thread after cursor-four completion. They verify consumption
zero, cancellation, an inactive Original, unchanged completed bind cursor/root
state, copied/cross-BANK context rejection, and successful normal retry. Core
checks distinguish this zero-paid observation from GENERIC and ADOPTED READY
observations.

| Selected successful interval | Expanded upper |
| --- | ---: |
| Cursor-four outcome → completion publication → backend return | **220 / 239** |
| Standby adoption → initialized Session observation | **235** |
| Public dispatch → backend entry → initial invocation | **240 / 239** |
| Ordinary body entry → first Source observation | **255** |
| Prepared-parent entry and exit, with the parent absent | **225 / 243** |
| Prepared-parent exit with reserve allowed on the observed root | **247** |
| Observer-error check → producer entry → producer return | **230 / 217 / 252** |
| Producer return → continuation and recursive selection | **254** |
| Unselected reserve → Original-entry settlement | **230** |

The retained-ticket read for an attached Original-entry scope uses the
empty ticket checked under admission at attachment. The sole active operation
excludes a new ticket until release. The repeated ordinary dispatch functions
observe their own live Source scope between independent route selectors.
The table covers the stated successful intervals through the zero-paid
settlement. The actual Original BEGIN interior and earlier refusal paths have
their own bounds.

For the selected ordinary Original mark-sorted path, the first ten evaluated
guards perform at least 40 units. Three accepted positive charges and their
three saved-generation tails each execute the same charge kernel, giving six
disjoint lower bounds of at least 36. The resulting performed lower is **256**.
The actual Original WORK charges and the separate framed BODY charges add no
assigned Source coupon in this interval. An inherited Source promise at most
256 is therefore discharged by mark-sorted on this successful path. The
incoming condition and the later scalar-head STATUS financier still require
their own carry proof.

### Original BEGIN through the first work admission

The selected BIND successor reaches the real Original BEGIN with an unbound
prepared parent. The old interval to the first cancellation observation had
a performed lower of **261**. This counts reached BEGIN guards and stores,
the returned ID and active fields, and the mandatory unbound-parent predicate.
Publishing the active generation is separate from observing cancellation.

The actual owned Source frame settles its unpaid report under BANK before
the Original lock is acquired. The existing BEGIN guards and publication
then run, followed by an actual zero observation on the new Original.
The returned generation and bound root identify the remaining checks in
that public call. The parent predicates preserve their evaluation order
and publish the same single abort-intent decision. The existing first
operation at 64 remains the first positive Original payment.

| Selected successful interval | Expanded upper |
| --- | ---: |
| Final Source observation → in-BEGIN Original zero → returned BEGIN zero | **238 / 216** |
| Returned BEGIN → copied ID → abort head → abort middle → abort decision | **224 / 232 / 232 / 254** |
| Abort decision → binding → parent → final bookkeeping | **216 / 208 / 246** |
| Bookkeeping → observed drive → producer selector → producer return | **200 / 254 / 254** |
| Producer return → retirement owner → pre-work zero → accepted 64 store | **200 / 216 / 176** |

Each fixture reached fourteen accepted Original zeroes on the same initial
generation before the 64 payment. Across four configurations, 56 injected
stops settle a genuine Original report as cancelled with zero consumed
and leave the head rows and events unpublished. After reset the same input
completes through the existing retry path. The added zeroes preserve the
existing first work refusal and create no Source coupon.

### Live scalar REPORT with an inert retirement journal

The four healthy fixture traces reach scalar roles two and three at actual
REPORT TAKE with an INERT retirement-journal description and no saved journal
report. The report-capture function is not called in these observed runs.
This is a branch witness, not a claim that all scalar journals are inert.

The live MAIN continuation also admits that exact successful retained
REPORT-to-OBSERVED receipt when its journal remains INERT and report-invalid.
The dispatcher evaluates the existing capture condition. A CONSUMED journal
follows its usual capture path.
DIFF and MERGE_ACK remain outside it. The mandatory scalar transition clears
the saved funding-report validity and publishes MAIN READY / finance REBEGIN
before the live MAIN return observation, without accepting a new work coupon.

The new cancellation fixture observes the actual MAIN-return cut after REPORT,
keeps the old receipt consumed, checks that no future REPORT offer was minted,
and verifies the same active Original generation and consumption. Its report is
an actual cancelled ten-work Source report. After reset, a later actual Native
advance must occur in that same Original generation and the full run still
consumes once.

The delivered REPORT closes the ten-work attempt and opens a zero-paid
successor for the same root and actor. The first resumed STEP consumes the
saved MAIN result and clears its READY journal. Admission transfers the same
active zero-paid Source observation back to its stable slot for the following
STEP. The charged total stays at zero and the preceding ten-work report
remains readable until the observation settles.

On the subsequent STEP, the Source observation covers the existing MAIN
root, finance, Original, and scalar proofs. That path settles Source under
BANK, releases BANK, and performs a real zero observation under the newly
active Native generation's lock. The Native owner, allocation and predecessor
generation are checked on rebegin. The existing proof and first Native payment
still determine the action outcome.

The healthy fixtures exercise both scalar roles and check cancellation at
dispatch before consuming the saved MAIN result and after consuming it. They
also cancel at the final actual Source observation after staging the report
fields. That refusal returns EAGAIN to the live transaction before Native
begins, so the retry completes without a semantic failure being saved.
They verify the settled zero-work Source report, unchanged Native and active
Original state, and foreign/copy/cross-BANK rejection. The same fixtures
must also reach observed Native rebegin for both roles. Native traces of the
two roles recorded the first actual positive awards of 256 and 1, respectively,
with the Original generation and its consumed work preserved at rebegin.
Those payment amounts are separate from the performed-work interval counts.

| Selected successful interval | Expanded upper |
| --- | ---: |
| Financier return → before outer ACK → after outer ACK | **246 / 208** |
| After outer ACK → READY publication → before arming rebegin | **243 / 237** |
| Before arming rebegin → MAIN return | **232** |
| Before admission → pre-finish observation | **251** |
| Saved result repark → public release → next attach | **206 / 256** |
| Final Source observation → actual Native zero | **233** |
| Actual Native zero → first execution observation | **245** |

The saved-result path checks the actual active Original ID before releasing
the MAIN journal. The live continuation observes its unpaid BANK around
the journal release. The active-ID read identifies the Original generation
without sampling its cancellation flag. An ended Original follows the
existing Native cleanup classification.

The Source-to-Native interval includes the actual Source report suffix, BANK
unlock, and the full Native owner, completed report, active generation,
reference and overflow checks through the newly active cancellation
observation. The next interval includes publishing the actual returned
generation to MAIN before executing its action. The repark intervals use the
same active Source observation with zero paid work. These counts cover the
listed selected edges. Other scalar action phases, wider refusal paths and
the remaining incoming carry checks are separate obligations.

### Completed REPORT to terminal Native rebegin

The four fixture configurations reach retained terminal REPORT after the
Original has completed. The terminal cleanup holds its existing completion
ticket and the next actual Native generation pays 128. The previous final
Source observation to the next actual terminal Native observation had a
performed lower of 323 on this path.

The applied retained REPORT keeps the ten-work generation observable
through its owner and funding checks. Session caches the existing completed
pin under admission, seals that report and parks a zero-paid successor.
The next STEP observes the actual parked generation and checks the live
actor through its BANK context. It checks the same completion ticket,
operation identity and ended Original attempt before attaching. A foreign
STEP returns EBUSY. A stale pin returns EINVAL and retains the parked
generation and previous report.

The attached Source observes the actual completed envelope, generation,
disposal and finance birth predicates through the last Source seal. The
funding envelope, outer receipt and limit checks retain their protocol
priority when an earlier Source check refuses. The shared bridge completes
Source under BANK before taking the Native mutex. The actual newly activated
Native generation observes zero, then the prior terminal action path makes
its 128 payment and evaluates its existing funded proof.

| Selected successful interval | Expanded upper |
| --- | ---: |
| Financier return → first REPORT observation → completed-owner observation | **246 / 231** |
| Owner observation → funding observation → terminal return | **222 / 242** |
| Park OPEN → public release → first reentry observation → attach | **204 / 251 / 168** |
| Completed rebegin inner pin proof | **242** |
| Birth proof exit → finance entry → mid-guard → post-guard observation | **239 / 234 / 241** |
| Post-guard observation → initial seal observation | **229** |
| Final Source seal → actual Native zero → accepted Native 128 store | **233 / 238** |

The expanded 238 includes the Native 128 charge's cancellation observation
and the suffix through its accepted store. It is a source-operation count.
The 128 is the independent payment. The healthy fixtures check those actual
Native payments under the same completed pins. Across four configurations,
36 injected stops settle the actual unpaid Source report at zero while
preserving the ended Original, completion pin and Native action before
rebegin. Each fixture resumes through the same real terminal work, preserves
once-only consume and compares the final rows and signed events.

### Repeated two-head scalar host continuation

The two-head STRING fixtures with observer off and on both pass through
successive STATUS and ADVANCE activations on the same Original attempt.
STATUS returns EAGAIN across public STEP admission. A live-frame ADVANCE can
invoke STATUS again in the same call. An ADVANCE that removes its frame can
also return a terminal receipt for the next call to acknowledge.
The ordinary observed-child caller selects this financier for STATUS,
ADVANCE and receipt ACK in the actual owned STEP scope. The previous CLOSE and
Native error callers continue to use their existing financial path.

After the existing tail payment, the same active lexical Source observes
around the actual Native grant detach, final reference release and receipt
journal cleanup. A frame-free ADVANCE can release both a previous ended grant
and its current ended grant. The lexical financier then accepts the existing
final 176 payment under its authenticated private control. Its real zero
observation precedes FINISH.
After publishing the result and clearing the private owner, it unlocks before
observing the current Original. It releases the same two private references.
A further Original observation runs after both reference releases and before
the by-value report returns. An earlier Native result keeps precedence over a
later financier stop.

The Session's saved attempt and actor identify the active Original through
the selected public continuation. These checks observe cancellation with
zero work. The existing Native action and retirement path handle the sticky
result. A terminal receipt produced by ADVANCE retains its original ACK
owner. After successful ACK the existing child path consumes the receipt,
and the saved observation ends at the next actual Original work admission.

The next BANK constructor validates the retained Original against its
Session owner and saved active ID. Its first check runs before locking BANK.
The rearm checks observe Original before locking and after unlocking the BANK
lane controller. They hold BANK while briefly checking Original. The Original
charge kernel and its owner lifecycle do not acquire BANK. The constructor
then begins its actual BANK attempt and observes that attempt before the
existing 248 payment.

| Selected successful constructor interval | Expanded upper |
| --- | ---: |
| Pre-BANK Original observation → linked-context Original observation | **236** |
| Linked-context Original observation → pre-lane-lock Original observation | **204** |
| Pre-lane-lock Original observation → post-rearm Original observation | **251** |
| Post-rearm Original observation → actual BANK BEGIN observation | **191** |

| Selected successful private retirement interval | Expanded upper |
| --- | ---: |
| First retirement observation → Session-bound private observation | **224** |
| Session-bound private observation → locked owner observation | **240** |
| Locked owner observation → accepted final 176 payment | **144** |
| Accepted final 176 payment → private FINISH observation | **40** |
| Private FINISH observation → Original observation before release | **220** |
| Original observation before release → Original observation after release | **208** |

The table includes Linux C11 and POSIX wrapper work and the finite Original
zero suffix. BANK still accepts 248, 88 and 104. The selected private
generations retain their existing payment vectors, including the final 176.
The new zeros add no Source coupon. The successful adjacent constructor path
performs at least 179 between that final payment and the next actual BOOT.
The disjoint lower is 46 through the successful positive suffix and private
FINISH kernel, 42 for its active/report/owner publication and unlock
front, 36 in the genuine same-Original kernel before the reference
releases, and 55 in the next accepted BANK payment kernel. This discharges
the bounded residual before the new coupon. These components exclude the
constructor and public return work. When the next product is MAIN, its
separately counted 155 lower and the actual private tail lower of 88
discharge the same bound before rebegin.

Cancellation tests stop after the private final payment, at the retained
Original through STATUS, at an unframed receipt, and after successful ACK.
They check the same Original attempt and consumption, completion through the
existing retry flow, and the eventual rows and signed events. Core tests
check that a stale attempt or foreign owner cannot latch Original's pending
cancellation or change BANK's action. The table covers the listed constructor
intervals. The other public and Native intervals have separate bounds.

### First BANK constructor after a unary frame is registered

The first funded STATUS in each measured two-head configuration follows the
actual unfinanced ADVANCE that registers the unary frame. The previous final
Original observation occurred in registration stage 106. Successful
registration published at least 54 units of frame and receipt metadata.
The next constructor performed at least 218 more through its real BANK BEGIN
observation. Those disjoint operations give a lower of 272 before counting
any of the intervening callers.

The ordinary two-head registration now checks the same Original before
binding its receipt index and while publishing the existing frame fields.
After the canonical unary state is visible, the owned STEP saves the actual
Original attempt and actor. The saved observation carries through the existing
bootstrap reply and Native grant FINISH to the first funded STATUS. The first
BANK constructor consumes this witness through the same Original checks used
by repeated STATUS. No additional positive work is accepted.

The first reply retains the existing session, child and binding proofs before
capturing its receipt key. Same-generation observations separate the proof
groups, and another follows the existing previous-grant tuple publication.

The special grant FINISH authenticates the existing grant owner and attempt
under its private mutex. It observes Original without changing the grant's
result or first-error precedence. Original's charge kernel takes no grant or
BANK lock. The registration completes its mandatory publication, and the
existing Native path handles a sticky Original stop. The ordinary FINISH
entry retains its existing behavior.

| Selected successful first-host interval | Expanded upper |
| --- | ---: |
| Stage 106 observation → private frame fields observation | **192** |
| Private frame fields observation → owner-thread observation | **192** |
| Owner-thread observation → published registration witness observation | **240** |
| Published registration witness → bootstrap reply observation | **232** |
| Reply capture entry → owner proof → child proof | **208 / 184** |
| Child proof → binding identity proof → receipt-key proof | **196 / 208** |
| Before real Native FINISH → observation while holding the Native grant | **224** |
| Native grant observation → Original observation after FINISH | **240** |

The two cancellation fixtures target the actual first registration with the
observer off and on. They check an active canonical unary frame at the stop,
the same Original attempt and consumed work in its final report, and normal
retry with the expected rows and events. Warm and fresh traces both reach the
first BANK constructor on the saved Original and still accept BOOT 248.

### Combined promise across the selected warm and fresh STEP

Let `R` be the outstanding Source promise. Before each actual payment
of `p`, a disjoint performed lower `L` gives the new bound
`max(0, R - L) + p`. A zero observation adds no payment. Parking,
attachment, settlement and rearm retain the residual.

At cold creation the private BANK controls are inactive. The selected
first payments are the four BIND payments of 10. Each real payment
suffix performs at least 15 before the next payment, so this sequence
leaves zero. Cursor 4 and its unpaid handoff add no payment. The selected
Original mark-sorted path then performs at least 256. The six Original
charge kernels in that proof contribute their performed operation count.
Their WORK amounts add no assigned Source payment. The selected framed
BODY prices also add no assigned Source payment here.

For the two-head cases, both observer settings execute the same counts
of lexical host payment vectors. The warm and fresh STEP each use
one matching live Original generation.

| Actual lexical vector | Warm per observer | Fresh per observer | Highest promise | Final promise |
| --- | ---: | ---: | ---: | ---: |
| STATUS with live frame | 1,480 | 1,506 | 256 | 176 |
| ADVANCE with live frame | 1,477 | 1,503 | 256 | 176 |
| ADVANCE without frame, including LATE 48 | 3 | 3 | 256 | 176 |
| RECEIPT ACK | 3 | 3 | 256 | 176 |

The vector recurrence takes `R <= 8` before BOOT 248. The performed
lowers between the common BOOT 248, CURRENT 88, BANK CLOSE 104 and first
private 105 payments are respectively 95, 104 and 120. Those four
payments leave at most 256, 249, 249 and 234. The adjacent private
payments have performed lower 150. The remaining prices in each observed
vector leave at most 176 at the final private CLOSE and keep the
intermediate promises at most 256.

In an adjacent lexical repeat, the actual private retirement, same
Original observation and next finite BOOT kernel give a disjoint
performed lower of 179. With no intervening assigned payment this
reduces 176 to zero before the next BOOT. The first BOOT of each selected
block follows a real mark-sorted path with no intervening assigned
payment. The final lexical block before a private MAIN action gets
at least 88 in the actual retirement tail and another 155 in the
successfully evaluated MAIN BASE and finance prelude. These terms
also reduce the inherited 176 to zero before the next actual MAIN
payment.

After a private Native payment, an issued FINISH 29 and its READY TAKE
10, followed by an issued REPORT 29 and its READY TAKE 10, reduce the
promise by at least 122. The selected MAIN prelude performs at least
155 more, so each subsequent finite MAIN generation can accept up to
256 from zero. For each selected completion generation, the existing
terminal prelude performs at least 6 after the two pairs, so an inherited
promise of at most 134 falls to at most 128 before its actual Native 128
payment. The last warm terminal generation is followed by five actual
issue-and-TAKE pairs before the measured input insert. Their combined
performed lower net of payments is at least 305. The warm tail therefore
passes zero into the next input and BIND sequence. Neither Original
generation publication nor BANK settlement is used as a reset.

### Exact-width MSVC control observations

The existing Windows width-dispatch helpers select eight bytes for
the evaluation control's cancellation and active-attempt fields.
The direct paths use the same Interlocked operations on those named
fields. The containing control checks their width and eight-byte
alignment. Casting an active attempt to the old signed intrinsic
argument preserves its representation under the same Windows conversion.
The cancellation sample is used as a truth value.

The C11 paths retain the same relaxed cancellation RMW, acquire
active-attempt read and release active publication. On Windows the
direct cancellation expression uses the address cast in place of
the C11 order operand. Active publication adds the argument cast
through the exact-width intrinsic, and the rebegin cancel reset keeps
the same returned value discarded. Generation publication is separate
from cancellation observation.

The selected 233 Source seal to Native zero interval has actual BANK
unlock and Native lock wrapper fronts. The existing Windows wrapper
comparison saves five on each. The existing direct Source inactivity
cast and the active publication cast together add at most two. No
new Windows width-dispatch helper appears in the cancellation sample
or the two rebegin exchanges. The existing 233 bound remains a
conservative upper for those selected Windows primitive expansions.
The selected Native zero to next Native zero and Native zero to the
accepted terminal 128 clauses retain their existing 245 and 238
uppers by the same wrapper comparison and direct cancellation prefix.
These rows do not transfer to unrelated branches.

An isolated Clang frontend probe built the actual new intrinsic
expressions for x86_64-pc-windows-msvc and aarch64-pc-windows-msvc.
Both generated four aligned i64 sequentially consistent RMWs.
The probe compiles the intrinsic expressions, with their declarations
and equivalent control fields, independently of the repository build.
The hosted Windows compiler and test workflow is a separate check.

### Nonretained HANDOFF predecessors before final CONSUME

The completed HANDOFF path applies FINISH to REPORT, REPORT to DETACH,
DETACH to RELEASE, and RELEASE to CONSUME on the same funding recipe.
The old paid TAKE discarded its observation at HANDOFF. A disjoint source
subset after its final post-ACK zero and through the later same-call completed
validation performs at least 286. This includes 88 for the zero, runner,
settlement and unlock, plus 198 for the separate CLEANUP validation. The
lower applies to the reached CLEANUP path with acknowledgement still pending.

The successful nonretained receipt now keeps that actual ten-work observation
through the mandatory future-offer publication. Exact before/after phase pairs,
completed owner, actor, current invocation, outcome and report ownership remain
required. RELEASE clears the funding pointer and ID before its CONSUME
successor, which validates both cleared fields.
The existing next-issued phase and parked ISSUE header/actor/phase checks
transport a real zero-paid successor. No Native grant or price changes.
The final CONSUME receipt and its terminal acknowledgement are separate.

| Selected successful interval | Conservative expanded upper |
| --- | ---: |
| Existing completed eligibility cut to HANDOFF eligibility cut | **255** |
| HANDOFF eligibility to common-owner proof cut | **146** |
| Common-owner proof cut through exact phase selection to pre-ACK | **144** |
| Financier return to mandatory defer entry | **252** |
| Defer entry through pure receiver, slot proof and exit | **217 / 147 / 102** |
| Pure defer exit through future offer to terminal return | **249** |

The first bound includes the existing completed predicate and the explicit
CONSUME exclusion. The latter defer intervals cover the read-only receiver
and offer publication. The parked ISSUE OPEN, release, attach and CLAIM
proofs apply to the same exact recipe and actor. The table covers these
successful local intervals in the Linux build.

All four healthy STRING fixtures sample all four actual phase pairs. They
alternate cancellation at real parked OPEN and public release, preserve the
old paid report at ten, then attach and settle the actual successor at zero.
The completion pin, ended Original and pending next recipe survive. Foreign
and copied contexts refuse. Retry applies the next action once and the existing
final rows/events and consume checks remain in force. The earlier before-OPEN
CONSUME regression now targets the actual parked successor OPEN and retains
its zero-consumed refusal/reset checks.

### Final CONSUME through the completed ACK

The final nonretained CONSUME advances the actual funding phase to
CLOSE_OBSERVED on the existing completion pin. The previous path then
reached the scalar ACK without an active Source observation. The selected
successful interval with assertions enabled performed at least 257 from
the last paid observation through ACK and the backend's completed-drive
return. The unpaid continuation preserves the paid result and Original's
ended report.

The delivered CONSUME parks a zero-paid generation on the same admitted
completion root. The next same-actor STEP authenticates the existing pin
before adopting the observation. The held validator observes the actual
terminal predicates under BANK. The ACK commit writes the existing fields,
including `source_ready = false`. The mandatory NOT_REQUIRED endpoint
sets `source_ready`, and the same call recaptures and commits the prior
semantic result. The active ACK observation settles before admission release.

A refusal before ACK preserves the pending pin for retry. A refusal after
ACK settles the actual zero-paid report and still permits the required
completion of the original result. The four fixture configurations exercise
dispatch, prepare, commit and the held inert check. They check the same
ended Original, no duplicate CONSUME or publication, and exact rows and
signed events.

| Selected terminal ACK interval | Conservative expanded upper |
| --- | ---: |
| Common HANDOFF cut to final CONSUME pre-ACK | **144** |
| Recapture to actual observer entry | **229** |
| ACK-prepared validator STATE to inert cut to validator exit | **207 / 150** |

The actual completed observer checks the matching scope both at entry and
before validating the selected receipt. The paid completed and live MAIN
paths use their own existing BANK observation. These checks preserve
mandatory descriptor and endpoint publication after a sticky stop.

### STATUS classifier and admission transport

Repeated two-head STATUS observes the saved Original across synchronous
classification and the next admission. The previous path from the actual
backend-return zero to the next actual classifier zero performed at least
263 units. The intervening Session selection and wrapper work contributed
at least 141. The disjoint Original suffix and prefix contributed at least
50 and 72 respectively.

The classifier borrows the admitted Session while its ordinary automatic
scope is restored. It observes the same active Original at the selected
scope, seed, producer, unary ownership and native-error proofs. Shared
classified MAIN returns instead observe their existing paid or unpaid BANK
on the matched scope. Ordinary issued and BIND admission stay in the public
caller ahead of the backend runner. The runner completes its borrow before
returning to that caller.

The last public release and first no-head admission check observe the same
Original generation. The compact zero kernel holds its mutex, verifies the
attempt ID and preserves the accounting error, sticky stop and cancellation
order. The selected release-to-reentry upper is 256. It includes 28 for the
previous zero suffix, 27 for unlock and return, 11 for the runner and public
return, 31 for public entry, 62 for admission and ticket, 9 for typed offer
selection, and 88 for the next zero prefix. On the no-ticket, no-offer path
the retained-role defaults are set after this observation. The zero kernel
leaves the active attempt's work unchanged.
