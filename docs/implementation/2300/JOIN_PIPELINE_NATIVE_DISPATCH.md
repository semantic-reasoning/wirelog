# Native checks before dispatching a compiled JOIN pipeline phase

The public configured JOIN/FILTER/MAP stream enters
`wl_columnar_eval_plan_numeric_composed_attempt_step`. Its established host
goes through `wl_columnar_join_pipeline_numeric_step_funded`. This route
owns a Native grant distinct from the query's Original. The first Native
charge is 256. The accepted subsequent phase quote is 1, 192 or 384. The
actual saved control and generation are checked three times between those
two admissions. An independently cancelled grant returns before changing
the composed phase, pending action, host, stack, cursor or Original.

## Independent counting

Use the evaluated-C metric in [Source carry](../2299/STRING_SOURCE_CARRY.md).
Start at the actual cancellation RMW of one healthy finite grant and end at
the next such RMW on that same grant. The RMW itself has bounded scalar
fronts. Count lock wrappers, calls, arguments, branches, short circuits,
loads, stores and returned status. The phase quote is a tariff, independent
of the number of scalar operations in the guarded interval.

| Adjacent Native cancellation RMWs | Portable C | Windows C | Windows MSVC | Portable MSVC |
| --- | ---: | ---: | ---: | ---: |
| Initial 256 to first saved-grant observation | 150 | 140 | 141 | 151 |
| First observation through stack, numeric owner and creator thread to second observation | 246 | 236 | 237 | 247 |
| Second observation through complete numeric parent/plan/cursor proof to third observation | 244 | 234 | 235 | 245 |
| Third observation through host owner, current op, busy and phase quote to second accepted charge | 209 | 199 | 200 | 210 |

Portable finite charge tail upper 65 includes the post-RMW branch (3),
finite-limit subtraction/comparison (16), overflow (8), consumed update (6),
kernel return/bind (3), unlock (21), return/bind and caller branch (8).
A previous neutral observation has tail at most 33, including its wrapper
return and result branch. Entering the next neutral observation costs at
most 73 through the actual saved-id/pending-stop/accounting checks and RMW.
Entering the next positive from the host, including argument binding, lock,
generation and kernel, is at most 82. These endpoint bounds include one
departing unlock and one entering lock. Two Windows critical-section fronts
save ten. The arriving MSVC cancellation intrinsic needs one additional cast
front. The portable-thread cost below also bounds the Windows creator
thread comparison.

Between the neutral endpoints the stack-owner portion allows 140 units.
It includes the numeric-owner call/arguments (7), immutable unary frame
identity/session/stack and numeric-owner pointer checks (42), numeric owner
record's identity/frame/session and both compose phase ranges (52), creator
thread validity and actual thread-ID comparison (20) and composed returns
and result checks (19). The next parent portion allows 138, including the
five initial mode/control predicates (25), owning session/active frame and
phase (18), plan and op array (14), cursor/begin/end/op-count (34), presence,
initialized extent and actual JOIN opcode (32) and branch/result reserve
(15). The last row allows 94 above its two endpoints for the actual host
pointer, identity/parent/indexed op, busy, two phase ranges, operand reads,
call and result. Refused entries take only the executed prefix. A previously
sticky failure produces no artificial subsequent sample.

Before these checks, the first Native256 and next phase quote enclosed
both complete owner proofs without cancellation sampling. A disjoint lower
on every profile was 40 for the first successful finite charge suffix, 72
for stack plus actual numeric and thread ownership, 83 for the parent
predicate, 18 for host ownership, 13 for quote and call, and 40 for the
incoming healthy charge. Their sum is 266.

## Executable witnesses

The existing `evaluation_join_hosts_funding` fixture independently cancels
each of the three checks on the active Native grant. The two accepted
charges preceding these failures are composed HOST384 and the initial
Native256. Every stopped report therefore contains exactly 640. The
fixture compares the complete host and stack snapshots, numeric record and
Original consumed work at refusal. Resetting the Native grant allows an
exact 641 turn to enter the next phase. The existing exact and one-short
phase and consumer tests still check each positive tariff.

The public `evaluation_join_inline_streamed_{observed,plain,snapshot}_kind2_strict0`
fixtures run compiled INLINE on both inputs and independently verify signed
output, consumption, restore, ACK and FINISH. Interposition on the real
saved Native in those three fixture runs witnessed the counts below.
Three neutral checks separate **every** accepted pair, including all three
phase-price branches, without changing any positive charge.

| Public route | Native256 / phase1 | Native256 / phase192 | Native256 / phase384 |
| --- | ---: | ---: | ---: |
| Observed STEP | 25,290 | 49 | 8,705 |
| Plain STEP | 25,280 | 39 | 8,705 |
| Evaluating Snapshot | 25,290 | 49 | 8,705 |

The subsequent producer, consumer, ACK and FINISH have their own semantic
and financial points. The prepared reader and chunk bounds are in
[operator source accounting](OPERATOR_SOURCE_ACCOUNTING.md). The actual
consumer-specific semantic and cache evidence is in the
[ordinary JOIN inventory](ORDINARY_JOIN_CACHE_ACCEPTANCE.md).

## Prepared batch exclusion (#2370)

An ordinary JOIN_BATCH fails the new COMPOSE_PENDING discriminator before
the initial Native256 charge. On this path the phase expression reads the
record, computes the member address and loads its value, reads the enum
constant, compares and short-circuits. That work precedes the first RMW
in the table. The direct step checks the frame marker after the second
charge and before setting the host busy. Neither guard changes any of
the four intervals above.

An already pending batch with a prepared marker is a different path.
The funded entry checks the pending action, numeric owner and current
session frame before rejecting it. The direct entry checks the marker
after numeric owner validation. Neither charges the caller or advances
the host. Neither refusal constitutes a successful cancellation sample.
Include the executed guard and return in the containing caller's ledger.
