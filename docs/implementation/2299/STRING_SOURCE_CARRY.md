# Source carry for ordinary unary STRING STEP (#2299)

The one- and two-head fixtures run compiled recursive STRING projections
with one declared input. Each performs a warm STEP and then inserts one fresh
value. The second STEP uses the ordinary OP scope with C1 disabled. The tests
observe the actual canonical MAIN recipe after BANK settlement and compare the
published rows and signed events with a separate raw session.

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

The table anchors each accepted charge at the successful
`control->consumed += work` store in `wl_evaluation_control_charge_locked`.
The group 2 and finisher zeroes traverse the same successful store in the
source counting model. The counts include evaluated operations through that
store and exclude the subsequently executed return.

| Charge prefix | Reached source operations | Upper |
| --- | --- | ---: |
| `wl_evaluation_control_source_bank_charge` | Read control and id (3 each), work (1) and call (1) | 8 |
| `wl_evaluation_control_charge_attempt` arguments | Two local reads, two negations, short-circuit decision and branch | 6 |
| Acquire mutex | Caller address expression and call (4), wrapper null check (3), system address, call and result bind (5), result read, comparison, literals, selection and return (6) | 18 |
| Saved attempt selection | Active member read (3), short-circuit decision (1), id read (3), expected id read (1), comparison (1), ternary decision (1), two kernel arguments and call (3) | 13 |
| Kernel initialization and first guards | `rc` initialization (2), inactive check (5), accounting check (4), stop check (6) | 17 |
| Kernel cancellation check | Address argument (3), zero and order arguments (2), intrinsic (1), comparison right operand, comparison and branch (3) | 9 |
| Kernel finite-limit check | Left comparison (5), short-circuit decision (1), remaining calculation and right comparison (9), branch (1) | 16 |
| Kernel overflow and store | Overflow predicate and branch (8), consumed address, load, work read, add and store (6) | 14 |

These rows sum to **101**, capped at **112**. The finisher directly invokes
the attempt helper with no BANK adapter and uses the same conservative
ceiling. The same mutex expansion applies to `wl_mutex_lock` and
`wl_mutex_unlock` in [POSIX](../../../wirelog/thread_posix.c) and
[C11](../../../wirelog/thread_c11.c). The success suffix from the accepted
store to its caller result has the kernel return (2), attempt result bind
(1), expanded unlock (18), attempt return (2), BANK bind and successful
guard (4), charged-total address, old value, work, add and store (6), BANK return (2) and
caller result bind (1). The sum is **36**, capped at **48**.

| Connected interval | Actual continuation before the next charge prefix | Total upper with reserve |
| --- | --- | ---: |
| Group 2 zero → CURRENT 13 | Increment (4), loop return and termination test (8), action/result readiness guard (13), next-success guard (3), policy argument and call (5). Sum 33, cap 48. | 48 + 48 + 112 = **208** |
| CURRENT 13 → CLOSE 6 | Success guard (3), two active flag stores (6), action and payload reads, indirect call and outcome store (11), consume body (17), three clear/called stores (11), policy argument and call (5). Sum 53, cap 64. | 48 + 64 + 112 = **224** |
| CLOSE 6 → finisher zero | Settle transition (1), finisher call (2) and direct zero charge arguments and call (8). Sum 11, cap 16. | 48 + 16 + 112 = **176** |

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

- From the CURRENT store to the CLOSE store, count the success predicate
  (1), callback-active and locked-metadata flag stores (2), action and
  payload evaluations (2), the two consume member reads (2), phase store
  and callback return (2), returned action result store (1), lock flag
  clear, action-called store and callback-active clear (3). Lower **13**.
- From the CLOSE store to the finisher zero store, count the charge kernel
  return, attempt result binding, unlock call, attempt return, BANK result
  binding and successful charged-total store. Lower **6**.
- Use lower 0 between group 2 zero and the CURRENT store.

Let `P` be the combined incoming Source promise immediately after the
group 2 zero. CURRENT raises it to `P + 13`. Before CLOSE its residual
is at most `max(0, P + 13 - 13) = P`. CLOSE raises this to at most `P + 6`,
and the residual at the finisher zero is at most `P`. The largest peak is
at most `P + 13`, so the checked interval has peak at most 256 when
`P <= 243`. The finisher zero adds no coupon and the outgoing residual
passes to its actual successor.

The incoming 243 condition must be established by the caller. That proof
includes OP admission, BANK OPEN, recipe selection/CLAIM, BOOT 10,
preparation groups 0–2 and any carried promise from prior FINISH, REPORT,
DETACH and RELEASE. The outgoing residual still applies through the rest of
BANK FINISH, report readback and unlock, the issuer's result publication,
the admission epilogue and the next deferred TAKE or public return. Neither
the private attempt rearm nor the settled report discards it. Those caller edges,
other financial recipes, refused paths and MSVC source widths have separate
proof obligations.

## Actual cancellation at the consume boundary

The test targets the real terminal MAIN phase before its BANK call, outside
the BANK lock. It uses the existing cancellation seams on either side of
the action. In every fixture the Original was already committed and inactive,
and the cutoff batch and Original report remain intact during recovery.

| Stop | Settled BANK report | Action and continuation |
| --- | ---: | --- |
| Before consume at CURRENT | CANCELLED, consumed **10** | The consume action is omitted. The same phase is retried and applies once. |
| After consume at CLOSE | CANCELLED, consumed **23** | The action has advanced to CLOSE_OBSERVED. Retry observes that phase and does not repeat consume. |

The actual public EAGAIN retains the completion pin. The quiescent test
reset captures and matches the stopped BANK report before allowing recovery.
Both histories finish with one consume, the unchanged Original report,
settled private reports, ACK and pin release, raw-matching rows and events,
and zero governor reservations after teardown. The success recurrence above
covers the healthy interval. Each refused interval needs its own expanded
count and performed lower.

The 12 registered histories passed with native and ASan/UBSan builds
with mbedTLS disabled and enabled, and POSIX GCC and Clang TSan builds.
Native and ASan/UBSan also passed 85 adjacent Source, completion and STRING
registrations each before the cancellation tests were added. The remaining
caller and host proofs are tracked under #2299.
