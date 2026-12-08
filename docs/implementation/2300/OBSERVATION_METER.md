# Observation-interval meter (#2370)

The Source accounting documents bound the source work between consecutive
evaluation-control observations by hand: each interval is expanded into
predicates, stores and call fronts and compared with the admission that
funds it. Those expansions cannot be rerun, and two independent counts of
the same code can disagree by a factor of two. This meter measures the
intervals on real executions instead. It is an independent witness for the
paths a run exercises. It is not a static bound, it does not use the
documents' source units, and it does not certify any route.

## What it measures

Build with `-Dwirelog_observation_meter=true` (Linux only; the option is off
by default and must never be enabled in a release build). Every observation
then reads a user-space instruction counter (`perf_event_open`,
`PERF_COUNT_HW_INSTRUCTIONS`, kernel excluded). An observation is any entry
to the controller that can stop the attempt:

- the public charges `wl_evaluation_control_charge`,
  `wl_evaluation_control_charge_attempt` and
  `wl_evaluation_control_observe_attempt`;
- `wl_session_source_finance_charge`;
- every locked charge (`wl_evaluation_control_charge_locked`) and every
  cancellation sample that does not go through a public charge, which covers
  the Source BANK, metadata and lexical-finance checks.

A public charge and the locked charge it makes are one observation. The
controller structure is private to `evaluation_control.c`, so no other file
can sample cancellation or the work limit.

For each pair of consecutive call sites the meter keeps the largest, the
count and the sum of the instructions between them, minus one counter read.
The report is written at exit to `WL_OBSERVATION_METER_OUT`. Allocator and
library interiors are included, so a measured interval can only be larger
than the work the documents count, never smaller. With the option off,
every hook expands to nothing. A cancellation sample whose value is
discarded (`WL_EVALUATION_CONTROL_NEUTRAL_READ`) keeps its fetch-add only
with the option on, so a measured interval still ends there; with the
option off it is a relaxed load, whose cost the meter does not see, and the
observation-only extrema helpers that RECURSIVE_AGGREGATES.md lists skip
those reads.

`tests/test_observation_meter.c` (`meson test --suite observation_meter`)
drives nine controlled, single-worker histories on the C1 Source admission
route (`WIRELOG_JOIN_BATCH_BYTES=256`, acyclic plans) with no test hook
installed:

- direct keyed ANTIJOIN, its explicit-IR SEMIJOIN mirror, and projected,
  constant, comparison and earlier-stratum-right ANTIJOIN variants;
- an ANTIJOIN and a SEMIJOIN that consume a JOIN on the streamed route;
- a FILTER/MAP baseline with no probe.

Each history inserts and removes rows between evaluations, and each
evaluation runs STEP and then SNAPSHOT. The first evaluation repeats under
work limits 1, 2, 4, ... until it completes, so the stop and cleanup paths
run too. Two driver tags bracket every public call, so the report includes
entry to the first observation and the last observation to return.
`tests/observation_meter_report.py BINARY REPORT [TOP]` symbolizes the
report.

## Calibration

The meter counts machine instructions; the documents count logical source
units. In the existing probe's hash and per-row loops, intervals that a hand
expansion puts at 90 to 134 units (each including a 64-unit controller front)
measure 212 to 247 instructions (`-Os`, no LTO, x86-64, GCC), at most 2.4
instructions per unit.

That ratio holds only where the documents count everything in the interval.
Several documented regions are logical counts that leave native, control and
reference interiors (owner/thread proofs, host authorization) to separate
qualification. A measured interval over such a region also includes those
interiors, so it cannot show that the region's bound is wrong.

## Results at f98b51b8

The run measured 1401 call-site pairs: median 191, 90th percentile 572 and
99th percentile 2265 instructions. The largest intervals, and what the
documents claim about each:

| Interval (largest measured) | Instructions | Documented status |
|---|---:|---|
| Host check `join_pipeline.c:3134` to the next session action charge `columnar/session.c:13281` | 4417 | Not qualified. SEMANTICS.md bounds only the empty host STEP (259) and a separate consumer ACK (363), and states that nonempty START/STEP, forwarding, FINISH and the complete consumer call are not qualified |
| Framed child step `eval_serial.c:406` to `columnar/session.c:13281` | 4347 | Not qualified as a whole interval |
| Consumer cleanup `join_pipeline.c:1748` to `columnar/session.c:13281` | 4211 | Not qualified as a whole interval |
| Source observation `evaluation_control.c:2700` to retirement steps | 2406 to 4049 | Not mapped to a documented row |
| Composed step body `eval_plan.c:3424` to `columnar/session.c:13281` | 3924 | Not qualified as a whole interval |
| Streamed probe START: host check `join_pipeline.c:3134` to the probe's first charge `join.c:7038` | 1675 | Logical prefix 358 under host384, with interiors qualified separately |

None of these rows contradicts a documented bound. They measure how large
the open intervals are on the C1 route.

The probe START prefix was split with temporary marks. In order: host
original poll to consumer entry 150, stream dispatch 358, wrapper entry 62,
consumer-stack ownership proof 602, owner/private-binding/attempt guard 303
on average (462 with a private binding), filter context 144, and the call to
the first charge 76. The ownership proof, the dispatch and the guard are mostly
the interiors that SEMANTICS.md leaves to separate qualification.

`setup_head` to `setup_tail` (`eval_plan.c:1209` to `1219`) measures up to 626
instructions. That pair is shared by every staged setup step, including the
probe STACK region that SERIAL_COVERAGE.md bounds at 161 under STACK192. The
meter cannot tell those callers apart, so it does not settle that row.

The existing probe's hash, build, probe and emit intervals stay at or below
247 instructions, and its setup prologue (`join.c:7038` to `7104`) measures
464.

## Limits

- Only exercised paths are measured. A small interval here does not bound
  the same pair on another path, and other types, representations and
  recursive routes are not driven.
- The pairs are keyed by call site, not by caller chain. A pair reached from
  several routes reports the largest over all of them.
- The numbers belong to one compiler, flag set and architecture. MSVC and
  other targets are not measured.
- An interval can be compared with a documented bound only where the
  document counts the whole interval. Where it leaves interiors to separate
  qualification, the meter is an upper witness, not a counterexample.
