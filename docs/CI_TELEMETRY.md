# PR CI Timing Telemetry (Issue #1570)

`scripts/ci/ci-run-telemetry.py` separates the time a PR CI job spends waiting
for a runner from the time it spends running, attributes the running part to
named phases, and walks the run's critical path two different ways so that
scheduling delay can be told apart from work the dependency graph forces.

It is an offline analyzer.  It reads saved GitHub REST responses from disk, is
wired into no workflow, and needs no build directory.  Only its self-test runs
in CI, registered in `tests/meson.build` under the `abi` suite.

## What it does not do

It does not change `ci-pr.yml`.  The changes this measurement informs belong
to #1574, #1571, #1572 and #1573, the publication path to #1577, and runner
placement to #1581, which exists because this measurement found the effect.
Two of those sequence behind this issue: #1574 names it an explicit
prerequisite, and #1577 ships the publication path second by design.  #1571
and #1573 say they can start independently, #1572 says only that timing
telemetry supplies it performance evidence, and #1581's one prerequisite is
item 17 of #1583 rather than this issue -- or, failing that, naming the single
table it regenerates -- though it is the issue here that this measurement
caused.  So "measure first" is the ordering this issue chose rather than one
all six are waiting on.

It does not read job logs, so it reports no per-test durations and no
compiler-cache hit rate.  Issue #1570's scope line asks for slow tests and
cold/warm cache context; that part is **not** delivered here and is carried
by #1580.  See "Known gaps".

It never substitutes zero for something it could not measure.  Most of the
design below follows from that one rule.

## Running it

Three subcommands, in order.  The first is the only one that touches the
network, and it does so through `gh api` with a hard request budget -- plus one
`gh repo view` outside that budget when it has to work out which repository it
is in.

```
scripts/ci/ci-run-telemetry.py fetch  --out DIR --run-id ID [--run-id ID ...]
scripts/ci/ci-run-telemetry.py report --out DIR --run-id ID [--run-id ID ...]
scripts/ci/ci-run-telemetry.py aggregate --out DIR --label NAME
```

`fetch` saves the raw `runs/{id}` and `runs/{id}/jobs` responses under
`DIR/raw/`.  `report` turns each saved pair into `DIR/run-{id}.json` and a
readable `DIR/run-{id}.md`.  `aggregate` pools the reports already in `DIR`
into `DIR/{label}.json` and `DIR/{label}.md`.

`report` and `aggregate` are offline, and every figure they derive is
deterministic, so a saved capture can be re-analyzed after the tool changes
without spending API requests.  The files are not byte-identical between runs:
each carries a `generated_at` stamp.

`fetch` stops at `--max-requests` (default 40) including retries, and retries
only a rate-limit answer or an HTTP 5xx, each retry charged to the same budget.

## Metric definitions

Every metric is an object, never a bare number:

```json
{"seconds": 863, "status": "measured", "reason": null, "evidence": {...}}
```

| status | meaning |
|---|---|
| `measured` | a real duration, with evidence naming what it was derived from |
| `partial` | a real but incomplete duration; `reason` says what is missing from it |
| `unavailable` | not measurable; `seconds` is `null` and `reason` says why |
| `anomalous` | the arithmetic produced an impossible value; `seconds` is `null` and the raw figure is kept under `raw_seconds` |

There is no separate status for a run still in progress.  `run_wall_clock` and
`pr_feedback`, taken before the run is known to have ended, are downgraded to
`partial`, so a lower bound is never read as a final figure.
`first_failure_latency` is deliberately not downgraded -- a job still running
can only complete later, so it cannot produce an earlier first failure -- and
`total_required_check_completion` is a fixed `unavailable` here.  Do not
generalize the rule to all four.

A `measured` metric cannot be constructed without evidence and cannot be
negative.  Both rules are enforced in the constructor rather than by
convention, so a zero can never be published as a measurement of something that
was not observed.

Each metric under `metrics` carries an `additive` flag saying whether it may be
summed along a path: `queue_delay`, `job_wall` and `scheduler_release_latency`
are additive, `upstream_elapsed` is not.  The flag is set in every state, so a
missing key never has to be interpreted.  (Two docstrings in the source call
the additive one singular.  The flag is right and they are stale; #1583 carries
the fix.)

### Per job

| metric | definition |
|---|---|
| `queue_delay` | job `created_at` to `started_at`: waiting for a runner. Summable along a path. |
| `job_wall` | job `started_at` to `completed_at`: executing. |
| `upstream_elapsed` | run start to job `created_at`: everything upstream, including upstream queueing. Useful for ordering jobs, **not** summable along a path. |
| `scheduler_release_latency` | the last dependency finishing to this job being created: how long the scheduler took to release the job once it was eligible. |
| `unaccounted` | `job_wall` minus the phases that were attributed. Closes the job's wall time. |

The markdown report prints six metrics per job -- `queue_delay`, `job_wall` and
`unaccounted` from the table above, and the `configure`, `compile` and `tests`
phases from the phase table below -- in a table that carries the job name and
its runner population beside them, eight columns in all.

`upstream_elapsed` and `scheduler_release_latency` have no column in either
report, so read those from `run-{id}.json`, where `unaccounted` is likewise a
sibling of `metrics` rather than a key inside it.  `upstream_elapsed` is also
pooled into every aggregate cell without being displayed there; #1583 covers
giving it a column.

Under the per-job table the report lists why any number it printed is not
final: the status and the reason.  More than three entries sharing one reason
*and* one column collapse into a single line carrying the count, because one
sentence repeated once per job buries every line that is not repeated.  Entries
sharing a reason across different columns stay itemized, since a count there
would name neither the job nor the number.

### Did the job run

A job that did not run has no durations, and reporting a zero for one would
read as a job that ran instantly.  Deciding which jobs those are is awkward
because GitHub's stamps do not answer it.  A job that never ran is stamped as
starting the moment it was created, with a completion equal to that or one
second earlier, so neither a start stamp nor a zero span distinguishes it from
a job cancelled the instant it was picked up.

The rule is therefore closed on the other side.  Two kinds of conclusion skip
the evidence:

- `skipped`, which never dispatches whatever it is stamped with;
- an outcome only execution reaches -- `success`, `failure`, `timed_out` --
  where asking the stamps could only erase real seconds.  A job still going
  carries no conclusion at all and is treated the same way.

Every other conclusion is weighed, including one GitHub adds after this was
written, so a new value cannot arrive meaning "ran" by default.  The evidence
is asked in order: a step of its own that ran is conclusive; the span between
the job's own stamps settles it next, and only a positive span is work; failing
that, with no completion to judge by, a start later than the creation is the
only trace of a dispatch.  With none of the three, the job never ran.

The two possible mistakes are not symmetric, which is why the rule points this
way.  An unrecognised conclusion read as executed fabricates a zero that looks
like a measurement in the artefact, drags an aggregate's sample size with it,
and is indistinguishable from a real duration.  Read as never run, a job that
really ran and lost every stamp and every step fabricates no per-job number:
it drops out of the count of jobs that ran, and its row reports `unavailable`
in all six metric columns.

That second mistake is not free, and the document should not pretend it is.
`run_wall_clock` and `pr_feedback` are computed over the jobs that ran, and a
job excluded from that set does not downgrade them.  If the wrongly-excluded
job was the last to finish, both figures come out short and still `measured`.
So the rule buys a bounded, visible per-job absence at the price of a possible
silent shortfall in two run-level totals, rather than buying nothing at all.
It is still the better direction, because the other one fabricates a number
where none exists and does so on every job it mistakes; but "this tool may
under-claim" is the honest summary, not "the worst case is an absence".

What is silent is not the job but its effect on the two run-level totals
above.

A job that did not run carries `ran: false` and is counted in the run summary
under its own conclusion -- as a count, not by name: the line reads `jobs: 15
(10 executed, 5 skipped)`.  It still gets a per-job table row, with
`unavailable` in all six metric columns, and `none` for its population when it
never reached a runner -- a job weighed as never-run that did reach one still
reports the pool it landed on.  What it is excused from is the explanation
block under the table, which would otherwise repeat one sentence six times for
a job nobody expected a number from.  The table row is where such a job is
visible by name.

One metric can survive such a job: `scheduler_release_latency` ends at the
job's *creation*, which happens whether or not the job then dispatches.  It is
*computed* for a job cancelled, stale or failed to start rather than suppressed
with the rest, and that is why the per-job table's caption is scoped to the
table rather than claiming the job has no durations at all.  Computed is not
measured: it still comes back `unavailable` for a root job (`root job; nothing
released it` -- 21 of the baseline's 126 values), for a job absent from the
supplied graph, where no graph was supplied at all, where a named dependency is
absent from the run, and where either end of the interval has no timestamp.

Two skip rules sit on top of that, and they are separate.  A job that is itself
skipped gets `unavailable: job skipped; no execution`, suppressed alongside its
other metrics.  A job that *ran* but whose dependency was skipped gets
`unavailable: released by skipped dependency; creation batched`.  The reason
for the second is the reason both exist: GitHub materializes a whole skip
cascade in one second, so creation stamps inside it carry no ordering.  It is
also the route by which a graph walk's chain ends up weighted by nodes alone.

### Phases

Step names are mapped to a fixed phase table: `runner_setup`, `checkout`,
`cache_setup`, `deps_install`, `configure`, `compile`, `tests`, `tidy`, `sbom`,
`binary_size`, `lint`, `policy`, `post_cleanup`, `other`.  A step whose name
matches no entry lands in `other`.  It is also named in the run's
`unmapped_steps`, which is how a step rename is detected rather than absorbed
-- except for the handful in `KNOWN_UNMAPPED` (`Record bash version`, `Verify
tool version`, `Publish results`), which are deliberately suppressed because
they are known to belong nowhere.  An empty `unmapped_steps` therefore means
"nothing unexpected", not "nothing in `other`".

Two things about that table are load-bearing for anyone editing it.  It has two
tiers -- an exact-name map consulted first, then a pattern list where the first
match wins.  The tiers are what keep the specific `Install ...` names out of
the generic `^Install ` pattern, and that precedence is structural rather than
positional: they are exact entries, so their order among themselves does not
matter.

Order inside the pattern list is inert *today*: all six patterns are
`^`-anchored on prefixes no step name can match twice, so the list could be
permuted without changing any classification.  What is load-bearing is that
`^Post ` exists -- delete it and a `Post <name>` step matches none of the rest
and lands in `other`, so the cleanup time disappears from `post_cleanup` rather
than merging into the phase it follows.  Order becomes load-bearing the moment
a pattern is added that can match another pattern's input, which is why the
list is written as an ordered one.

The table also keys on the step names the **API** reports, which are not the `-
name:` values in the workflow: the runner injects `Set up job` and `Complete
job`, an unnamed `- uses:` step becomes `Run <action>`, and an action with a
post phase adds `Post <name>`.

A step that the workflow's `if:` condition skipped contributes nothing and is
recorded under `skipped_steps`.  A phase whose every step was skipped reports
`unavailable`, not `measured 0`.

### Per run

| metric | definition |
|---|---|
| `run_wall_clock` | run start to the last job that ran completing |
| `pr_feedback` | run start to the last *pinned check* completing: what a reviewer waits for |
| `first_failure_latency` | run start to the completion of the earliest-completing job that concluded `failure` or `timed_out`; its evidence names the job, its conclusion, and the steps that failed |
| `total_required_check_completion` | run start to the last *required* check completing, where the required set is knowable |

`total_required_check_completion` is the one metric that is not computed.  This
repository publishes no `required_status_checks` rule -- rulesets 13129249 and
13670289 carry none, `branches/main/protection` answers 404, and a third
ruleset, 19420631, is disabled and carries only a Copilot review rule -- so the
tool emits a fixed `unavailable` naming the first two rulesets and the 404, and
`required_checks` declares `pr_feedback` as the surrogate.  Adding a
required-checks rule will not change the string: the answer is written into the
source, and making it react to the repository is #1582.

`first_failure_latency`'s `failed_steps` list is what tells #1573 whether the
binary-size gate fired late or early: the job name alone does not say which
step inside it failed.  A job that timed out stamps its steps `cancelled`
rather than `failure`, so an empty `failed_steps` on a `timed_out` job is
expected, and the evidence carries the conclusion beside the list so an empty
one is not read as a job that failed with no failing step.

`job_counts` carries a `total` -- the number the summary line prints as `jobs:
N` -- and divides the run into `executed`, `skipped` and `never_ran`, plus
`did_not_run_by_conclusion`, a map from GitHub's conclusion to a count.  That
map is open-ended: expect keys this document does not list.  `skipped` is a
second spelling of `did_not_run_by_conclusion["skipped"]`, kept so a JSON
consumer written against the earlier shape still works.  In that rendered
summary line, every term naming a job that did not run comes from one label
table, and a conclusion the table has not met names itself; `executed` is the
one literal.  The per-job reasons come from a second table, which is why adding
a conclusion means touching both.

### Critical paths

Two, reported side by side.

- **`observed`** walks back from the last job to finish, hop by hop,
  through that job's actual declared dependencies, and sums `queue_delay +
  job_wall` per hop.  It follows the graph rather than taking the nearest
  earlier finisher, which on real runs picks a macOS matrix build as the
  predecessor of a TSan job that does not depend on it.
- **`graph`** takes the longest path over the declared graph, weighting each
  node by `job_wall` and each edge by `scheduler_release_latency`.  It
  excludes queueing.

Their difference is the part of the wait the scheduler added rather than the
part the dependency graph forces -- exactly so only when both walks pick the
same chain, which they need not.  Where they diverge, the difference also
absorbs the chain choice, and subtracts release latencies the observed walk
never counted.  On the baseline below the two walks selected the identical
chain on all seven runs, and the graph path's edge weights summed to between 1
and 3 s, so there the difference is queueing to within those few seconds.

The dependency graph is read out of `.github/workflows/ci-pr.yml` at analysis
time, not hardcoded, so a job rename shows up as drift in
`critical_path.graph_drift` instead of a silently stale answer.  The `lint` job
is a reusable workflow; its caller edges are wired to the callee's roots and
the caller's dependents to the callee's sinks.  A `needs:` form this parser
does not read is refused outright rather than read as "this job is a root".

The two walks also treat a job that *did not run* differently, which matters to
anyone reading these paths to decide what to reorder.  The observed walk
refuses to step into such a job -- walking through it at zero weight would
erase the gap it represents -- so the chain **stops there**, and the path is
`partial` with the reason `walk stopped: X's dependencies did not run`.  The
graph walk instead routes **through** it at a zero node weight, keeping the
chain intact and qualifying the total.  So a short `observed` chain and a short
`graph` chain mean opposite things, and the reason string is the only way to
tell a path that ended from a path that was cut off.  Read the status, not the
length.

Both walkers refuse to sum a hop they could not time.  Beyond that, if any job
that ran, or may still run, went untimed -- on the reported chain or not -- the
path is `partial` and names those jobs.  That is deliberately over-inclusive,
because either walk can exclude such a job without leaving a trace on the chain
it reports: the graph walk weighs an untimed node at zero and routes the
longest path around it, and the observed walk starts at the last job it could
time and steps over an untimed later finisher.

Whether a job may still move depends on the run as well as the job, and the run
has three states rather than two.  A run whose status this tool does not
recognise is neither known to be going nor known to be over, so nothing about a
job's future in it is settled and the report says that rather than guessing.
The run-level totals take the opposite default and become lower bounds, because
an unreadable status might mean the run is unfinished.  Each errs in the
direction that cannot overstate.

## Provenance and caveats

- Job-level timestamps come from GitHub's server clock; step timestamps
  come from the runner's clock.  Two of the figures the tool reports subtract
  across the two.  `clock_offset_estimate` subtracts a server-clock job start
  from a runner-clock first step, which is how the offset is measured at all.
  It is on every job in `run-{id}.json`, and it has no column in the markdown,
  which mentions it only inside a `runner_clock_skew` anomaly line.
  **`unaccounted` is the one that is printed**, as a column in the per-job
  table, and it subtracts a sum of runner-clock step spans from a server-clock
  job window.  Every other reported duration stays inside one clock.
  `unaccounted` is why `steps_exceed_job_wall` exists as an anomaly kind, and
  on the baseline its exposure cancels -- see the clock skew paragraph there --
  but it is the one printed number a reader should not assume is clock-safe on
  an arbitrary run.  Where a runner's clock differs from the server's, the
  offset is estimated per job and reported as a `runner_clock_skew` anomaly.
- `pr_feedback` equals `run_wall_clock` by construction on a run where
  every job that ran is a pinned check.  They are not two agreeing
  measurements.
- `critical_path.observed` is a lower bound on run wall clock: it omits
  the first job's upstream wait and every scheduler release latency.
- Percentiles are nearest-rank, so a median is a sample value rather
  than the midpoint of two.  Where n is under 20, the p95 column is the sample
  maximum, not a percentile estimate.
- Aggregation never pools across runner populations, and a pooled cell
  that still spans more than one self-hosted machine is flagged, because those
  machines are not interchangeable.
- The aggregate carries no per-cell reason, so feed it completed, first-attempt
  runs.  Note what that does and does not guard against.  A per-job metric is
  never `partial`: only `run_wall_clock`, `pr_feedback` and the two critical
  paths are ever downgraded, and none of those is pooled.  Exclusion is per
  metric rather than per job, which is what makes a live run dangerous to pool.
  A job that has started but not finished yields `unavailable` for `job_wall`
  only: its `queue_delay` and `upstream_elapsed` are `measured` and pool
  normally.  So a half-done run contributes wall times for its finished jobs
  alone -- biased fast -- while also contributing the queue delays of the jobs
  still running, so the two metrics end up pooled over different sets of jobs.
  Which way that biases the queue figures depends on where the capture falls,
  and this baseline cannot say: it contains no half-done run.  Each metric's
  `n` says how many values it actually pooled -- in the JSON for all three, in
  the markdown for `queue_delay` and `job_wall`, which are the two with
  columns.  That gives a partial check: a cell whose `queue n` exceeds its
  `wall n` pooled queue delays from jobs whose wall times it did not, so the
  two columns are not describing the same jobs.  It is neither necessary nor
  sufficient for "a live run got in".  A completed run trips it too when a job
  lost its completion stamp, and it stays silent on a live run whose unfinished
  jobs have not started, since those have no `queue_delay` either.
- Half of "completed, first-attempt" the tool enforces itself: a report
  whose `run_attempt` is not 1, or is missing, is dropped into the aggregate's
  `excluded` list with the reason.  Cells are keyed by job name, runner
  population **and** run conclusion, so a failed run's jobs never pool with a
  successful run's.  Nothing enforces completeness, which is the half left to
  the operator.

## Known limits of the rule above

None of them affects the baseline, which was taken from completed successful
runs, but they are not all alike in whether anything is filed to change them.
Four have an owner: limits 1, 3 and 6 are items 7, 8 and 9 of #1583, and limit
5 names #1582 item 15.  Limits 2 and 4 have none, and follow from the design
rather than from missing work.

1. A job cancelled while it was still queued is reported with no durations at
   all, including the `created_at` to `started_at` wait it genuinely accrued.
   One flag gates all six metrics.  Splitting "ran" from "was queued" would
   recover a real queue measurement, which is the thing #1570 exists to
   measure.
2. `failure` is treated as proof of execution, and a self-hosted job that
   exhausts the queue limit, or whose `runs-on` matches no runner, can reach it
   without dispatching.  Routing `failure` through the evidence instead would
   be worse: a job that ran, failed and lost its stamps would become never-run,
   dropping out of `executed`, out of the wall clock and out of the failure
   scan, so `first_failure_latency` would report no failure on a run that
   failed.  That metric is read precisely when things are broken.
3. An in-flight job counts as executed in `job_counts`, so a run still
   going reports every job that has not yet concluded without running as
   executed.  A job that has already concluded `cancelled`, `stale`,
   `startup_failure` or `action_required` mid-run is weighed by the evidence
   like any other, so it *can* drop out -- but one cancelled after its own
   steps ran stays in `executed`, which is correct.
4. A *required* check that never ran leaves `pr_feedback` measuring less
   than the feedback a reviewer actually waits for.  The reader's signal is
   that job's per-job row, which is present and reads `unavailable`; the run
   summary gives a count by conclusion but no name.
5. `pr_feedback` -- the headline run-level number, and the declared surrogate
   for a required set this repository does not publish -- is scoped by
   `PINNED_CHECK_PREFIXES`, a hand-maintained tuple matched by prefix against
   job names.  It is not checked against the run and not covered by
   `graph_drift`.  Today it matches every job in `ci-pr.yml`, which is why
   `pr_feedback` equals `run_wall_clock` on this baseline.  A rename changes
   what the number covers, and so does an *added* job that matches no prefix --
   the case #1582 item 15 records and no issue has promised against.  Two
   traces exist and both are weak.  `non_pinned_executed` in the JSON evidence
   counts the jobs that fell outside the list, but the report mentions it only
   when it is zero, so a lapse shows up as a caveat disappearing rather than a
   warning appearing.  And `pr_feedback` diverges from `run_wall_clock` in the
   run-level table only when the unmatched job is the last to finish.
6. Adding a conclusion to the tool means touching its reason table, its
   label table and, if it proves execution, the ran list.  Nothing forces an
   author to find all three; the reason and label tables are pinned against
   each other, and both fall back to naming the conclusion itself, which is
   always true.

## Changed wording

Strings the reports print changed during development.  A reader grepping saved
CI artefacts for the old ones will miss silently.

| old | new |
|---|---|
| `N finished job(s) ... were not timed` | `N job(s) ... reported no duration` |
| `job has not completed`, on a job the API called completed | `job reported no completion time` |
| `job never started`, on a job whose steps ran | `job reported no start stamp; its first step ran at ...` |

## Measured baseline

**Sample.**  Seven `CI PR` runs, all `conclusion: success`, all `run_attempt:
1`, all from 2026-09-10, 126 jobs in total.  Failed runs were excluded on
purpose: a failure truncates the graph, so its critical path measures a
different thing.  These seven are not that day's successful runs; by the same
first-attempt rule the sample itself applies, they are the last seven of
twenty-eight, and `CI PR` ran sixty-five times in all, sixty-three of them
first attempts.  The selection is recency, not a random draw, so the sample is
the day's tail -- which is also where the three clustered runs below sit.
Unless a figure says otherwise, anything below that counts *other runs* counts
only these seven.

| start (UTC) | run | head | branch | self-hosted jobs |
|---|---|---|---|---|
| 12:36:36 | 34477686557 | 8b893e3f | `issue-1471-program-free-guard` | 3 |
| 13:41:32 | 34484224868 | b0bc5f1f | `issue-1473-public-denial-mapping` | 2 |
| 14:08:34 | 34487103833 | d41b4349 | `issue-1515-tombstone-reuse` | 6 |
| 17:34:10 | 34509006108 | 3544a3c6 | `issue-1528-consolidate-fix` | 0 |
| 18:23:45 | 34514058197 | f5667e80 | `issue-1473-public-denial-mapping` | 6 |
| 18:26:50 | 34514377419 | d9e09c80 | `issue-1469-intern-governor-rebind` | 7 |
| 18:27:11 | 34514413925 | d6b217c2 | `issue-1500-empty-index-lease` | 6 |

The start times are in the table because the queueing figures below cannot be
read without them.  **The last three runs began within 3 minutes 26 seconds of
each other**, and those three are exactly the three that queue heavily.
Nothing here separates "this pipeline queues" from "three PRs were pushed at
the same minute".

Nor is there a clean control to compare against, and the sample cannot see most
of the contention.  Taking each run's window as its start plus its wall clock,
every one of the seven overlaps two or three *of the other six*: the first
three overlap each other, and the fourth overlaps the cluster it precedes.
Against the day's sixty-five `CI PR` runs the test gives five to sixteen
overlapping runs each -- the same range whether a retried run is taken as one
window or attempt by attempt -- so the in-sample count understates real
concurrency several-fold, and it counts no other workflow at all.  That is also
a loose test: an overlapping run may have nothing executing.  Sampling each
run's window at one-minute resolution, two of the seven spend 45 percent of it
with no job from the other six running, and the mean number of those running
ranges from 3.2 to 6.0.  Read both as within-sample quantities.  So the runs
are not uniformly contended -- and none is isolated, in the sample or outside
it.

What the sample does show is where the long waits sit.  Twelve jobs queued 1000
s or more; the next longest wait in the sample is 892 s.  Here is every one of
them, with the run it belongs to and the number of *sampled* runs in flight
when it was created -- by the same start-plus-wall-clock window as above, but
counting the job's own run.  This is an instantaneous count at one moment, so
it does not line up with the whole-window overlaps quoted in the paragraph
above:

| created | queue | sampled runs | run | job |
|---|---|---|---|---|
| 18:59:50 | 1145 s | 4 | 34514413925 | `Sanitizers / macos-latest / clang` |
| 18:59:50 | 1202 s | 4 | 34514413925 | `Sanitizers / ubuntu-latest / gcc` |
| 18:59:50 | 1295 s | 4 | 34514413925 | `Sanitizers / ubuntu-latest / clang` |
| 18:59:50 | 1346 s | 4 | 34514413925 | `Build / ubuntu-latest / gcc` |
| 19:22:00 | 1142 s | 4 | 34514058197 | `TSan-native / ubuntu-latest / gcc` |
| 19:22:00 | 1408 s | 4 | 34514058197 | `TSan / ubuntu-latest / gcc` |
| 19:22:00 | 1599 s | 4 | 34514058197 | `TSan / ubuntu-latest / clang` |
| 19:54:17 | 1081 s | 3 | 34514377419 | `TSan / ubuntu-latest / gcc` |
| 19:59:58 | 1868 s | 3 | 34514413925 | `Build / ubuntu-latest / clang` |
| 20:25:47 | 1629 s | 2 | 34514413925 | `TSan / ubuntu-latest / gcc` |
| 20:25:47 | 1645 s | 2 | 34514413925 | `TSan / ubuntu-latest / clang` |
| 20:25:47 | 1979 s | 2 | 34514413925 | `TSan-native / ubuntu-latest / gcc` |

They fall in an eighty-six minute span.  The `sampled runs` column counts only
the sampled seven, and over this span it does not merely undercount, it points
the wrong way: across all sixty-five `CI PR` runs of the day the count at those
five creation stamps is 7, 9, 11, 11, 12 against a sampled 4, 4, 3, 3, 2.  A
run counts while any of its attempts is in flight, each attempt taking its own
start and end, so a retried run counts during its attempts and not in the gaps
between them.  That distinction is not academic here: one of the sixty-five was
retried twice, and treating it as one window opening at its last attempt's
start loses the two earlier attempts and undercounts the 19:22:00 stamp by one.
Read the column as a property of the sample, never as concurrency.  The table
locates the long waits; it does not explain them, and it cannot be pushed into
explaining them.  Little of it is independent -- twelve rows, but five creation
stamps and three runs, eight rows from one run -- and it is a threshold
selection, so the groups it appears to form are shaped by the threshold as much
as by anything in the pipeline.  Comparing those groups against each other
supports no conclusion: on the full 126 jobs the same comparison points the
other way -- nearest-rank median queue delay is 384, 13, 10 and 3 s at four,
three, two and one sampled runs in flight -- a count that sees six other runs
at most, where the day had sixty-four.  The two ends of that gradient are drawn
from disjoint sets of runs -- four in flight is only the three simultaneous
runs, one in flight only the two that spend 45 percent of their window with no
job from the other six running -- while the middle two groups draw on four and
five runs each.  Within a run the direction is not even consistent: of the six
runs that span more than one level, three follow it, one is flat, one inverts,
and one runs 834, 415 and 1645 s (n = 10, 5 and 3) as its own concurrency
falls.  So the comparison is confounded with run identity, since branch, head
commit, self-hosted placement and the time of day all travel with the run.  A
sample that could apportion any of this would space the runs deliberately and
record the queue depth at each job's creation; this one does neither.

Two of the seven sit on the same branch.  That matters for the cache argument
below rather than for the timings: the GitHub Actions cache is branch-scoped,
so those two are not independent observations of cache warmth.

n = 7 is a small sample.  The two p95 figures below are over 126 jobs, so they
are ordinary nearest-rank percentiles; the aggregate's per-cell columns are
sample maxima instead, since every cell is far under the n = 20 threshold (1 to
7 across all cells, 1 to 6 in the placement table below).

The sample is not on hosted runners only, which #1570's acceptance asks for,
and #1570 should not be read as having delivered that.  #1581 carries it:
controlling the split is its first scope item, and its re-measurement pins one
arm of each pair to the hosted pool, which is a hosted-only baseline.  It is
not the same shape as the one published here: #1581 pairs on a single head
commit where these medians and p95s spread over seven, it covers the eight job
classes of its own table rather than all eighteen jobs a run carries, and its
acceptance asks for the variance *after* the change where #1570 asks for a
before-change baseline.  It answers the placement question rather than
reproducing this distribution on hosted runners alone.  96 of the 126 jobs ran
on GitHub-hosted runners and 30 on four self-hosted machines.  The labels in
use do not control that split -- both pools answer to `ubuntu-latest` and
`windows-latest` -- though the workflow could: self-hosted runners always carry
an implicit `self-hosted` label, so `runs-on: [self-hosted, ubuntu-latest]`
would pin jobs to that pool today.  Pinning the other way needs either a label
the self-hosted machines do not answer, or for those machines to stop answering
the bare labels.  No label in this sample is a candidate: the two that only
ever reached hosted runners, `ubuntu-24.04-arm` and `macos-latest` at 14 of 14
jobs each, select a different OS or architecture, so they cannot stand in for
`ubuntu-latest` on these jobs.  The capture could not settle it anyway -- it
records the labels each job requested, not what each machine offers.  The split
moves a single job's duration by as much as 3022 s of median wall time.
Nothing in this baseline ranks that against the other effects below.  No
measurement compares them; they are not even the same kind of quantity -- a
per-job median difference, a per-run path range, a share of summed execution --
and the placement gap's cause is not established at all.  Read what follows as
four separate measurements, not as a league table.

**How long a PR waits.**

| metric | n | median | max |
|---|---|---|---|
| `run_wall_clock` | 7 | 7414 s | 10366 s |
| `pr_feedback` | 7 | 7414 s | 10366 s |
| `first_failure_latency` | 0 | unavailable | unavailable |
| `total_required_check_completion` | 0 | unavailable | unavailable |

Both `unavailable` rows are unavailable rather than zero, for different
reasons.  `total_required_check_completion`: this repository has no
`required_status_checks` rule in any of its three rulesets -- 13129249 and
13670289 are active and carry none, 19420631 is disabled and carries only a
Copilot review rule -- and `branches/main/protection` answers 404.  The report
records `pr_feedback` as the surrogate and says so.  Any later comparison
against a repository that does pin required checks must not treat these two as
the same measurement.

`first_failure_latency`: all seven runs succeeded, so there is no first failure
to time.  #1570's acceptance asks for this figure, and #1570 should not be read
as having delivered it; this sample cannot supply it -- the runs were chosen
successful on purpose, because a failure truncates the graph and its critical
path measures a different thing.  Getting it needs a second sample of failed
runs, read for this metric alone.  Both #1573 and #1574 need this figure for
their own before-and-after comparisons, so both will produce one.  Neither
covers publishing it as part of *this* baseline, which is what #1583 item 23
carries.

**Where the time goes.**  Across all 126 jobs:

| | n | median | p95 | sum |
|---|---|---|---|---|
| `queue_delay` | 126 | 29 s | 1346 s | 32582 s |
| `job_wall` | 126 | 1083 s | 3605 s | 150623 s |

35 of 126 jobs waited longer than they ran.  Queueing is 18 percent of summed
job lifetime, counting queue and execution together, but it is concentrated:
the median job waits half a minute and the worst waits 33 minutes.

**The critical path.**

| | median | min | max |
|---|---|---|---|
| observed | 7412 s | 6659 s | 10362 s |
| graph | 6822 s | 5001 s | 7987 s |
| queueing on the observed path | 996 s | 12 s | 4853 s |

The path terminates at `Build / windows-latest / msvc` on five of the seven
runs and at `TSan / ubuntu-latest / clang` on the other two, over five or six
hops.

Queueing is 11.1 percent of the critical path, taking the median of the seven
per-run shares.  Dividing the two medians in the table instead, 996/7412, gives
13.4 percent, but those medians come from different runs and no run had both
values; the per-run shares are 0.2, 1.0, 1.9, 11.1, 21.4, 26.4 and 46.8
percent.  The spread is what matters, not either central figure: 12 s of
queueing on the best run and 4853 s on the worst.

The three runs at the top of that spread are the three that started within
three and a half minutes of each other, so the spread is at least partly a
property of this sample rather than of the pipeline.  It is still the right
shape to plan against -- a queueing figure quoted as a median will understate
what a PR meets when it arrives alongside others -- but it does not establish
how often that happens.

The two runs whose path terminates at `TSan / ubuntu-latest / clang` rather
than the Windows build are the two where the graph path covers least of the
observed one, at 74 and 53 percent.  Both queue heavily, at 1797 s and 4853 s,
but they are not simply the two worst: a run that still terminated at the
Windows build queued 1855 s.  Heavy queueing does not by itself move where the
path ends.

**Execution time dominates, and compilation dominates execution.**  Phase
totals summed over all 126 jobs:

| phase | seconds | share of `job_wall` |
|---|---|---|
| `compile` | 131602 | 87% |
| `tests` | 13840 | 9% |
| `configure` | 1582 | 1% |
| `deps_install` | 1532 | 1% |
| `tidy` | 674 | <1% |
| everything else | 819 | <1% |
| `unaccounted` | 574 | <1% |

Attribution closes to within 0.4 percent of summed job wall time, and the
`other` catch-all holds 4 seconds across all 126 jobs, so the compile share is
not an artifact of steps falling into it.  `unmapped_steps` was empty on every
run, but on its own that would prove less than it looks: the three
`KNOWN_UNMAPPED` names are suppressed from it while still landing in `other`.
The 4 seconds is the claim that carries.

**The same job's duration differs by 2.4x to 4.5x between the two runner
pools.**  Both the GitHub-hosted pool and the self-hosted pool of four machines
answer the plain `ubuntu-latest` and `windows-latest` labels, so the same job
lands on either pool from run to run and nothing in the workflow chooses.
Three of the four machines served only `ubuntu-latest` jobs here and one served
only `windows-latest`, and none served both -- but that is what they were sent,
not what they offer, and the `windows-latest` machine rests on n = 2.  The
eight jobs below are the compile-heavy ones; four shorter jobs go the other way
and are named after the table.

| job | hosted n/median | self-hosted n/median | ratio |
|---|---|---|---|
| `Sanitizers / ubuntu-latest / clang` | 3 / 3861 s | 4 / 849 s | 4.5x |
| `mbedtls-enabled / ubuntu-latest / gcc` | 5 / 2268 s | 2 / 610 s | 3.7x |
| `Build / windows-latest / msvc` | 5 / 4399 s | 2 / 1377 s | 3.2x |
| `TSan-native / ubuntu-latest / gcc` | 4 / 1320 s | 3 / 433 s | 3.05x |
| `Sanitizers / ubuntu-latest / gcc` | 4 / 3108 s | 3 / 1027 s | 3.03x |
| `TSan / ubuntu-latest / gcc` | 6 / 1502 s | 1 / 544 s | 2.8x |
| `Build / ubuntu-latest / clang` | 5 / 1160 s | 2 / 476 s | 2.44x |
| `Build / ubuntu-latest / gcc` | 4 / 1215 s | 3 / 502 s | 2.42x |

The gap sits in the `compile` phase, in the same direction and of the same
order: compile ratios for those eight jobs run 2.9x to 4.9x against job ratios
of 2.4x to 4.5x, close but not equal -- `Build / ubuntu-latest / clang` is 2.4x
by job and 3.2x by compile.  So it is not a difference in what the job does.
Four jobs invert, all of them short: `lint / EditorConfig check`, `lint /
uncrustify check`, `RC changelog freeze gate` and `Detect build-triggering
changes` are slower self-hosted, which is fixed startup overhead on a job that
does almost no work.

Five things bound how hard these ratios can be pushed.  Sample sizes per cell
are 1 to 6 here, though the aggregate's other cells reach 7.  The two sides of
a cell come from different head commits, and two of the seven runs from one
branch, since each run contributed whichever placement it happened to get.
Self-hosted placement is far from uniform: the seven runs took 0, 2, 3, 6, 6,
6 and 7 of their eighteen jobs self-hosted.  And six of these eight
self-hosted cells pool more than one machine -- the aggregate flags them for
exactly this reason, `yes` in its `mixed machines` column and
`"mixed_machines": true` in its JSON, since those machines are not
interchangeable.  Two rows are worse than flagged: `Build / ubuntu-latest /
clang` and `mbedtls-enabled / ubuntu-latest / gcc` each have n = 2 spanning
two machines, so each self-hosted median is one machine's single sample.  And
every one of the 126 jobs is from a single day, so hosted throughput -- the
one side of every ratio outside this repository's control -- varies however it
varied that day, unmeasured and uncontrolled.  #1581's paired same-commit
design does not remove that bound; it holds it deliberately instead of by
accident.  Treat the ratios as an order of magnitude, not a calibration.

**The cause is not established, and the obvious mechanism for it is not.**  A
warm compiler cache would land exactly where this gap is, and nothing here
rules that out -- what is ruled out is the reflex explanation of *why* one pool
would be warmer, machine persistence: `ci-pr.yml` sets `SCCACHE_GHA_ENABLED` at
workflow level and each compiling job runs a `Setup sccache` step, so both
pools route through the same GitHub Actions cache backend rather than through
anything local to a machine.  Nothing in this measurement bounds how much of
the gap is cache behaviour and how much is machine throughput -- it could be
all of one.  The per-run cache hit rate would bound it, and it lives in the
job log this tool does not read -- that is gap 1 below, filed as #1580, and it
is the same signal #1571 is chasing.  It is not the only route: running one
commit through both pools would separate them without any log, which is
what #1581 proposes.

**Clock skew.**  22 `runner_clock_skew` anomalies across the seven runs.  The
split is by machine rather than by pool: 20 of the 22 are the two
`semantic-reasoning-i401-6*` machines, consistently 8 to 9 seconds behind
GitHub's clock, and the other two are one hosted runner and one self-hosted
machine at 3 seconds.  The partition is not clean: the self-hosted machine that
raised one of those two, `B2A1`, sits at 2 to 3 seconds, inside the hosted
range of 0 to 3, and so does the one remaining machine, which never raised an
anomaly at all.  Only the two `i401-6*` machines are separated from the hosted
pool by their offsets.

It changes no figure above, and the reason is arithmetic rather than avoidance:
`unaccounted` does cross the two clocks, but a constant offset cancels between
the head gap and the tail gap of the same job.  On the 20 jobs from those two
machines the median head gap is -8 s and the median tail gap +17 s, summing to
a skew-free 9 s, and no job in the sample raised a `steps_exceed_job_wall`
anomaly -- `runner_clock_skew` is the only anomaly kind the baseline produced
at all.  The skew is recorded because a future step-level comparison would not
have that cancellation.

## What this says about the planned work

First, one distinction the numbers above will not survive without.  The 87
percent compile share is a share of **summed job wall time across 126 jobs** --
a throughput figure, counting parallel jobs separately.  What a PR waits for is
the critical path, where the denominator is different: on the observed chain,
compile is 50, 68, 68, 72, 74, 77 and 84 percent of the path across the seven
runs, median 72.  Both figures are real and they answer different questions.  A
lever sized against the wrong one is mis-sized.

- **#1574 (job graph).**  The graph-path share of the observed path --
  100, 99, 98, 89, 79, 74 and 53 percent -- does *not* measure what reordering
  can recover, and it is easy to read as though it did.  It measures how much
  of the wait was queueing rather than chain execution, so it bounds capacity
  work, not graph work.  A share near 100 percent means the wait *is* the
  dependency chain, which is an argument for restructuring it, not against.

  What reordering could move is the work sitting on the chain ahead of the
  terminal job.  Its execution alone is 1675, 2727, 2875, 2987, 3293, 3566 and
  3904 s across the seven runs, median 2987; counting the queueing those hops
  would carry off the path with them, the figures are 2738, 3010, 3051, 3336,
  3491, 4560 and 7112 s, median 3336.  The first series is the conservative
  reading and the second the optimistic one, and neither is a promise: both
  assume the terminal job stays terminal.

  Three different chains produce those numbers, as `ci-pr.yml` stood when this baseline was collected (it has since been reordered: the `tsan` and `tsan-native` legs now run after `lint` and `tsan-native` releases `sanitizer-matrix`; the `tsan` leg released the build chain until #2475 returned that edge to `lint`).
  Five runs end at `Build / windows-latest / msvc`, which `build-matrix`
  reaches only after `build-arm` and `build-mbedtls`, both of which need
  `build-primary`, which needs `lint`, which needs `rc-changelog-freeze` --
  four of those runs enter through `build-mbedtls` and one through `build-arm`.
  The other two end at `TSan / ubuntu-latest / clang`, where `tsan` needs
  `sanitizer-matrix` and `sanitizer-matrix` needs `lint`.  Every build and
  sanitizer job named here also needs `build-scope`; `lint` needs only
  `rc-changelog-freeze`.  Every observed chain in the baseline starts at
  `rc-changelog-freeze` because the walk enters through `lint`, and
  `rc-changelog-freeze` behind it is a root -- `build-scope` is a root too, so
  rootness alone does not pick the branch.

  The chains do not sort the figures cleanly.  The two TSan runs rank fifth and
  seventh of seven in both series -- a `build-mbedtls` run sits between them in
  each, at a conservative 3566 s and an optimistic 4560 s -- and in the
  conservative series a single Sanitizers job is almost the whole figure for
  each: 3252 s of 3293, and 3861 s of 3904.  The two went through different
  legs of the matrix, the gcc and the clang sanitizer job respectively.  The
  conservative minimum, 1675 s, is the one run that entered through
  `build-arm`, on a 681 s hop where the four `build-mbedtls` runs carry 1483,
  2268, 2272 and 2434 s.

  That run is worth following, because it shows the two effects are not
  separable.  Its `mbedtls-enabled / ubuntu-latest / gcc` landed self-hosted
  and took 619 s against the arm hop's 681 s, so the graph walk, which weighs
  nodes by wall time, took `build-arm`.  The observed walk agreed by a narrower
  margin: mbedtls also queued 39 s longer, so the two finished 23 s apart
  rather than 62.  Either way the longest path went through `build-arm`
  *because* the mbedtls branch happened to be fast, and that is the same
  placement effect the table above sizes at 3.7x for that exact job.  For this
  run's figure, chain choice and machine speed are not competing explanations;
  they are one.  (This is the low end of the conservative series only -- in the
  optimistic series the same run is fourth of seven.)  Attacking only the
  Windows chain would still leave the two TSan runs untouched.  Whether any of
  these edges is necessary is a question about the build that this measurement
  does not answer, and it is #1574's actual subject.

  Reordering does not reduce total compile seconds.  It changes how many of
  them are serialized on the path, which is the 50 to 84 percent above, not the
  87.
- **Runner placement**, which no open issue owned before this measurement and
  which #1581 owns now: 2.4x to 4.5x on the same job, up to 3022 s of median
  difference on `Build / windows-latest / msvc`.  Its cause is not established
  -- see the cache confound above -- so this is a variance worth removing
  before other measurements are taken, ahead of being a lever worth pulling.
- **Queueing** is a tail, not a median: 12 s on a good run, 4853 s on a
  bad one.  Whether the tail is the pipeline or the three concurrent runs that
  produced it is exactly what this sample cannot say.
- **#1571 (compiler cache) and #1572 (duplicate test compilation)** act on
  compile time, which dominates by either denominator: 87 percent of summed
  execution, a median 72 percent of the observed path.  Neither settles the
  placement question.  #1580 would supply the per-run hit rate and #1571 a
  cache-disabled control, but #1571's own controls compare "equivalent
  SHA/compiler/runner/configuration", holding the runner constant -- the one
  comparison that cannot separate the two pools.  #1581 owns that question and
  settles it by running the same commit through both pools, which needs
  neither of them.

  That is a direction for #1572, not a size.  This tool attributes compile
  seconds per job; nothing in the job and step API says *which* translation
  units a job compiled, so the share of those seconds that is duplicated --
  which for #1572 is repeated work inside one build, not work repeated across
  jobs -- cannot be derived from this capture at all.  Sizing #1572 needs a
  build-level instrument.  See gap 3 below.
- **#1573 (early size failure, and specialized builds scoped to their
  contracts).**  The measurement speaks to both halves, in different terms: the
  first it sizes only in part, the second it only locates.  `Check binary size`
  ran once per run, on `Build / ubuntu-latest / gcc`, and took under a second
  every time, so the gate costs nothing to run on a run where everything before
  it passed -- which all seven were.  What it costs where an earlier gate
  fails, the case #1573's first half exists for, has no observations here.  Its
  cost is where it sits: step 12 of 16, entered 6 to 21 minutes into its job
  (391 to 1251 s, median 948 -- a job stamp subtracted from a step stamp, so it
  crosses the two clocks, immaterial at this size), which is 126 to 277 s after
  the `Build` step it guards has finished (median 158).  Five steps separate
  them -- `Test`, then a clang-tidy install and the tidy ratchet gate, then a
  syft install and the SBOM gate -- and the tidy pair, which the size check has
  nothing to do with, is the larger contributor in four of the seven runs.
  Moving the gate up past those five alone would cut about two to four and a
  half minutes from the wait for a size verdict.  #1573 proposes more than
  that: building the production shared-library target first puts the gate ahead
  of the compile as well, and the compile is 195 to 1042 s of the same offset
  -- 55 to 84 percent of it in six of the seven runs, and just under half in
  the seventh.  The sample brackets that larger saving without locating it: the
  shared-library build is somewhere between nothing and the whole compile, so
  the saving is at least the gap and at most the gap plus the compile -- 126 to
  277 s at the low end, 347 to 1222 s at the high end, per run.  Narrowing it
  needs an observation this sample does not contain, because `Build` here is an
  unrestricted `meson compile`, the whole default target set, never the
  shared-library target alone.  On a passing run that buys nothing: the gate
  takes under a second either way.  What it buys is failure-signal latency on a
  run where the gate fails, which is the first half of #1573.
  `first_failure_latency` does not measure this interval: it runs from the
  run's start to the failing *job's* completion.  `failed_steps` is what names
  the step.

  The second half -- scoping the mbedTLS and native-TSan builds to their
  documented contracts -- is what the evidence below speaks to.  That evidence
  appears under #1574 above as well, only because that is where the critical
  path is discussed.  `mbedtls-enabled / ubuntu-latest / gcc` sits on the
  observed chain in four of the seven runs, carrying 1483, 2268, 2272 and 2434
  s, and it is the 3.7x row of the placement table.  A job that runs the full
  default build to validate a narrower contract is paying that on the critical
  path.  `TSan-native / ubuntu-latest / gcc` sits on no observed chain in this
  baseline, so what the measurement lacks for the native-TSan half is
  critical-path presence rather than cost: it has a measured wall, median 1320
  s hosted over n = 4 against 433 s self-hosted over n = 3, and a share of the
  87 percent.  And it does not show how much of the mbedTLS cost the
  contract actually needs -- that is a build-level question, the same one gap 3
  raises for #1572.

## Known gaps

The first two entries cover three #1570 scope lines this branch does not meet:
one is a measurement the job and step API cannot yield at all, the others are
delivery rather than measurement -- the numbers exist, but not where the issue
says they should appear.  The third entry is not a #1570 criterion at all; it
is the question #1572 will ask, which this capture cannot answer either.  One
of #1570's acceptance bullets also goes unmet in two of its three asks, and
they are recorded where their numbers are, under "Measured baseline": the
hosted-only sample and first-failure latency.  Its remaining ask, median and
p95 with sample-size limitations, is delivered.  A second bullet is short
rather than absent -- "Reproducing the baseline" below records that six of the
seven baseline tables are derived by hand -- from the per-run JSON, except the
long-wait table's `sampled runs` column, which is not in those files either --
and that the seventh is only partly machine-generated, which #1583 item 17
carries.  Gap 4 below is where a third bullet, "Failed runs preserve useful
timing evidence; missing telemetry never silently represents successful
validation", is half unmet: the first clause holds, but on a run that triggers
gap 4 the tool publishes a wrong number as final, with nothing in the artefact
saying so.  It does not fire on `ci-pr.yml` as it stands, because no two jobs
in it share a name, and it is listed rather than fixed here so that the fix is
reviewed on its own.  Gaps 5 to 9 are limits that would mislead on some run
other than the ones the baseline above was taken from.  #1582 carries the
defect and the two limits that sit in the same walkers, #1583 the remaining
three.  Internal items this list omits go to both: #1582 takes the two named at
the `pr_feedback` limit and the required-checks metric, #1583 the rest.  This
accounting is not claimed to be exhaustive; of everything in this document it
is the part most likely to be incomplete.

1. **Slow tests and cold/warm cache context are not captured.**  #1570's
   scope asks for them.  Both need job logs, and this tool deliberately reads
   only the job and step API, which bounds its request count and keeps it
   offline after `fetch`.  Filed as #1580; #1570 should not be read as having
   delivered this.
2. **The report reaches an operator, not the pull request author.**  #1570
   asks for two things this tool produces but does not deliver:
   machine-readable timing published with a concise job summary, and reports
   preserved after failures.  Both exist for someone who runs the script by
   hand.  Neither reaches a pull request author, because the tool is wired
   into no workflow.  #1577 carries the `workflow_run` publication path;
   until it closes, #1570 should not be read as having delivered those two
   criteria either.
3. **Duplicated compilation is not visible.**  Compile seconds are attributed
   per job, but the API names no translation units, so nothing here separates
   work done twice from work done once.  #1572 gets a direction from this
   baseline and no size, and no capture this tool can take will supply one.
4. **Defect.**  Two jobs with the same name in one run collapse in the
   per-name index and produce no drift entry.  This also defeats the run-wide
   rule in "Critical paths" above: an untimed job whose name is shared with a
   timed one is filtered out as though it were on the chain, and the total is
   published as final.
5. An untimed node weighs zero while the graph walk is *choosing* a
   chain, so the reported chain can be the wrong one.  The tool says so rather
   than fixing it.  The same is true of an unusable edge weight, and only
   on-chain unusable edges are reported.
6. A per-edge release latency uses the dependent's single value for
   every incoming edge, which understates when the path enters through an
   earlier-finishing dependency.
7. An unreadable `--workflow` leaves the critical path reporting "no
   dependency graph was supplied", which is true of what reached the walker but
   not of what the operator passed.  The distinction survives only on stderr.
   Relatedly, a graph that *was* supplied and resolved to no jobs is reported
   correctly by the critical path and incorrectly by each job's release
   latency, because the two derive the fact differently.
8. `upstream_elapsed` is pooled into every aggregate cell and printed by
   neither report.  It also influences which aggregate rows are suppressed.
9. The explanation block groups by status and reason across the whole run,
   not per job, so how it scales depends on the reason.  One confined to a
   single column collapses to a single counted line once more than three
   entries share it, and is itemized below that; one spanning several columns
   is itemized however many there are, because a count there would name
   neither the job nor the number.  A run whose reasons span several columns
   is therefore several lines per job -- bounded and linear, but long.
   Reasons confined to one column, which is the common case, collapse
   instead: the baseline's `run-34477686557.md` reports `configure` on five
   jobs in a single line.

## Reproducing the baseline

```
scripts/ci/ci-run-telemetry.py fetch --out ci-telemetry \
  --run-id 34477686557 --run-id 34484224868 --run-id 34487103833 \
  --run-id 34509006108 --run-id 34514058197 --run-id 34514377419 \
  --run-id 34514413925
scripts/ci/ci-run-telemetry.py report --out ci-telemetry \
  --run-id 34477686557 --run-id 34484224868 --run-id 34487103833 \
  --run-id 34509006108 --run-id 34514058197 --run-id 34514377419 \
  --run-id 34514413925
scripts/ci/ci-run-telemetry.py aggregate --out ci-telemetry --label success-7
```

Fourteen budgeted API requests, two per run.  As printed the sequence also
spends one unbudgeted `gh repo view` to learn the repository, since it passes
no `--repo` and assumes no `GITHUB_REPOSITORY`; set either to keep it at
fourteen.  `ci-telemetry/` is gitignored.  Re-running `report` and `aggregate`
over the saved `raw/` directory needs no network, so the figures above can be
recomputed after the tool changes.

Two things that sequence does not do for you.

`aggregate` pools per-job cells only, over `queue_delay`, `job_wall` and
`upstream_elapsed`.  It emits no run-level statistics, no phase pooling and no
`sum` column anywhere.  So of the seven baseline tables only the runner
placement one falls out of `success-7.md`, and only its `n` and median columns
do; the `ratio` column beside them and the compile ratios below it are derived
by hand.  The other six -- sample, long-wait, run-level, job-lifetime,
critical-path and phase -- are derived from the seven `run-{id}.json` files by
hand, and the long-wait table's `sampled runs` column is not in those files
either: it is cross-run window arithmetic the tool never emits.

`report` reads the dependency graph from the **working tree's** `ci-pr.yml`,
not from each run's head commit, and the seven runs sit at seven different
commits.  The numbers above were produced against `ci-pr.yml` as of this
commit.  Re-running `report` over the same `raw/` if #1574 changes the graph
will yield different critical-path figures for the same runs, signalled only by
`graph_drift` and only where a name actually moved.  Pass `--workflow` with the
file as of the run's commit to compare like with like.

## Self-test

```
meson test -C build --suite abi ci_run_telemetry_selftest
python3 scripts/ci/test-ci-run-telemetry.py          # same tests, directly
```

The fixtures under `scripts/ci/ci-telemetry-fixtures/` are trimmed captures of
real runs -- a success, a skip cascade, which is also the failed-run case, and
a clock-skewed run -- plus hand-written queued, missing-data and re-run cases.
The self-test uses no network, no `gh` and no build directory.

## Linux Clang PR lane (#2397)

The `Build / ubuntu-26.04 / clang` leg of `build-matrix` ran the whole suite
in one hosted job and began hitting its 60-minute timeout.  It now runs as
five `build-linux-clang-shards` jobs, each executing
`meson test --slice K/5`, plus a `build-linux-clang` job that keeps the
original context name.  It started at three shards; the count was raised to
five when run 45104151262 crossed the re-sharding trigger (below).  This
section records what was measured before each change, kept apart from what
was inferred from it.

### Observed facts

All figures come from GitHub job and step timestamps and the job logs.
Configuration: hosted runner, runner image `ubuntu-26.04` versions
20261111.82.6, 20261111.196.1 and 20261116.202.1, `CC=clang`, distro
Meson 1.10.1, `meson setup builddir -Dtests=true -DmbedTLS=disabled`,
`meson test` at the default parallelism.  Setup and configure took about
0.3 min in every successful run.

| run | build min | test min | job min | tests |
| --- | --- | --- | --- | --- |
| 44267216163 | 13.0 | 44.5 | 58.1 | 1035 |
| 44310167205 | 8.7 | 31.1 | 40.2 | 1138 |
| 44449305995 | 9.2 | 32.7 | 43.3 | 1145 |
| 44483642375 | 11.2 | 42.3 | 54.4 | 1281 |
| 44503772372 | 9.2 | 32.7 | 42.6 | 1146 |
| 44657253886 | 9.6 | 36.6 | 46.7 | 1326 |
| 44670249612 | 8.7 | 34.5 | 43.5 | 1282 |

Run 44664182053 (PR #2394, 1410 tests) was cancelled at the limit on both
attempts.  Attempt 1 had reached test 1227 of 1410 at 60 minutes.  Attempt 2
spent 16.5 min on setup and build, then reached test 1105 of 1410 after
43.3 min of test step.

- Summed per-test durations were 108-127 CPU-min per run.
- Effective parallelism (summed test time over test-step wall time) was 2.93
  on the cancelled attempt 2 (job 136192547575: 126.8 CPU-min in 43.3 min)
  and 3.16 on a normal run (job 136102787105: 115.6 CPU-min in 36.6 min).
- Over the 1104 tests both of those jobs ran, the cancelled attempt was 1.41x
  slower in aggregate.  Per-test ratios varied widely: among the 259 shared
  tests that took at least 5 s on the normal run, they ran from 1.01x to
  2.56x, and 230 were below 1.5x.  Two long examples: `clang_tidy_ratchet`
  353 s against 196 s (1.8x), `candidate_consumer_contract` 251 s against
  168 s (1.5x).
- Heaviest families by summed duration:
  `evaluation_seed_hosts_unloaded_frontier` 17-23 min,
  `evaluation_seed_hosts_frontier` 11-17 min,
  `evaluation_seed_hosts_declared_frontier` 7-11 min,
  `evaluation_recursive_string_bottom_cuts_{1,2}` about 11 min,
  `clang_tidy_ratchet` 3-6 min and `candidate_consumer_contract` 3-4 min.
  The longest single test took 353 s.
- The suite grew from 1035 tests (Nov 18) to 1410 (Nov 20, PR #2394) and 1454
  on `main` when this change was made.

### Hypotheses

These were not established and the change does not depend on them.

- The cancellations come from runner speed variance on top of test growth,
  not from a hang.
- The suite will keep growing at a similar rate, so a larger single-job
  budget would only postpone the next timeout.

### Original decision: three shards (1454 tests)

Three shards, each a separate job with its own 60-minute limit.  The test
step inside each shard has a 40-minute limit, so a timed-out suite still
leaves the verify and upload steps time to keep the partial results; the
collecting job has 10 minutes.  The worst observed setup plus build was 16.5
minutes, so 40 minutes of test step leaves about 3.5 minutes for verify and
upload; a build that grows past about 19 minutes would let the job limit
pre-empt the upload again.  The re-sharding rule below is on total job time
for that reason.

The worst case was projected by applying Meson's `tests[K-1::N]` assignment
to the 1454-test list.  Each test took the cancelled attempt's duration where
it had one, the normal run's duration times 1.41 otherwise, and the mean
times 1.41 when neither run measured it.  That gives 178.4 CPU-min for the
suite and [67.9, 56.6, 53.9] CPU-min per shard.  At the slow runner's
parallelism of 2.93 the worst shard job is about 0.3 setup + 16.5 build +
23.2 test + 5.9 allowance for the longest test + 1 for listing, checks and
upload, about **46.9 min, or 78% of 60**.  The same projection for one
unsharded job is about 0.3 + 16.5 + 60.9 + 5.9 + 1, about 84.6 min, or 94%
of the 90-minute budget `main` had raised it to.

Four shards were not chosen: the build runs in every shard, so the same
projection only falls to about 41 min (49.4 CPU-min worst shard) while every
PR pays another 9-16 runner-minutes.

### Re-sharding rule

Raise the shard count when any hosted shard job exceeds 45 minutes (75% of
its limit).  The projected worst case above is over that trigger on purpose:
a hosted run that comes close to it means the slow-runner case has arrived,
and the count should rise while there are still about 13 minutes of
headroom, not after a job hits 60.  The count is `SHARD_COUNT` in
`scripts/ci/test-ci-pr-build-timeouts.py`, which requires the shard job
name, its `shard:` list, `--slice K/N` and both `--count` arguments in the
workflow to agree with it; `scripts/ci/test-ci-run-telemetry.py` reads the
shard job name from the workflow.  Those are the only places a test checks.
Prose also states the count and goes stale silently: the header comment of
`build-linux-clang-shards` in `ci-pr.yml`, the shell-seed range in its
walltime comment, and the opening paragraph of "Linux Clang PR lane
(#2397)" above.

The rule fired first on run 45104151262 (45.3 min), and the count went from
three to five.

### Hosted runs with the sharded lane

Run 44882426643, attempt 1, head 65efd0ea: 1511 tests, runner image
`ubuntu-26.04` 20261116.202.1, Meson 1.10.1.  Times are minutes from the
job and step timestamps; queue is the gap between a job's creation and its
start.  Parallelism is the aggregate table's summed test seconds over its
elapsed seconds.

| job | queue s | setup | build | test | job min | of limit | tests | parallelism |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| shard 1 (136861471833) | 2 | 0.4 | 9.2 | 17.4 | 27.1 | 45% | 504 | 2.86 |
| shard 2 (136861471755) | 2 | 0.3 | 16.2 | 22.3 | 38.9 | 65% | 504 | 3.18 |
| shard 3 (136861471844) | 2 | 0.4 | 16.1 | 18.6 | 35.3 | 59% | 503 | 3.43 |
| collecting (136871269767) | 1 | | | | 0.1 | <1% | | |

- The collecting job's aggregate step reported "1511 tests in 3 shards,
  each executed exactly once"; no test failed (4, 5 and 8 runtime skips).
- The lane took 39.1 min from the shards' creation to the collecting job's
  end, and 101.4 runner-minutes in total.
- The slowest shard job, 38.9 min, is under the 45-minute re-sharding
  trigger.  Two of the three shards built in about 16 minutes, the slow
  build the headroom projection assumed.

Run 44917119134, head 5375ba46 (PR #2401), 1511 tests, three shards, the same
image and Meson.  Job minutes, with the share of the 60-minute limit:

| attempt | shard 1 | shard 2 | shard 3 | collecting | attempt result |
| --- | --- | --- | --- | --- | --- |
| 1 | 25.6 (43%) | 38.6 (64%) | 31.0 (52%) | 9 s | success |
| 2 | 40.6 (68%) | 36.3 (61%) | 21.6, failed | 2 s, failed | failure |
| 3 | kept from 2 | kept from 2 | 27.0 (45%) | 7 s | success |

- Attempt 1: queue about 2 s per job; builds 8.5, 16.1 and 13.1 min; test
  steps 16.6, 22.1 and 17.4 min; aggregate "1511 tests in 3 shards, each
  executed exactly once".
- Attempt 2: shard 3's `doop_validation` was killed by SIGTERM after 0.15 s.
  Its verify step passed and its evidence was uploaded; the collecting job
  failed at "Require every shard to succeed", as designed.  The cause was a
  race in `scripts/run_doop_validation.sh`, which could signal its own
  process group.  PR #2412 fixed it (commit 1e2c813c on `main`); run
  45104151262 below, on that PR's head 1002d4fa, is the first run of this
  lane that includes the fix.
- Attempt 3 re-ran only the failed jobs on the same head, without the fix:
  shard 3 passed in 27.0 min and the collecting job succeeded.

Run 45104151262, attempt 1, head 1002d4fa (PR #2412, merge commit
93d4737d): 1658 tests, three shards, Meson 1.10.1, image 20261116.202.1 for
shards 1 and 2 and the collecting job, 20261116.88.1 for shard 3.  Queue is
in minutes here.

| job | queue min | setup | build | test | job min | of limit | tests | parallelism |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| shard 1 (137568310900) | 24.7 | 0.4 | 16.7 | 28.1 | 45.3 | 76% | 553 | 2.86 |
| shard 2 (137568311055) | 39.0 | 0.3 | 12.8 | 22.5 | 35.7 | 59% | 553 | 3.27 |
| shard 3 (137568310750) | 3.3 | 0.8 | 9.5 | 14.4 | 24.7 | 41% | 552 | 3.45 |
| collecting (137603273605) | 11.6 | | | | 0.1 | <1% | | |

- The aggregate step reported "1658 tests in 3 shards, each executed exactly
  once"; no test failed (4, 5 and 8 runtime skips).
- Summed test time was 203.3 CPU-min (4816, 4408 and 2974 s per shard).
- The lane took 86.3 min from the shards' creation to the collecting job's
  end, most of it queueing, and 105.8 runner-minutes.  Queue time does not
  count against `timeout-minutes`; the trigger is on job time.
- Shard 1's 45.3 min is over the 45-minute re-sharding trigger.

Five-shard runs are recorded under "Five shards on hosted runners" below.

For comparison, every successful unsharded `Build / ubuntu-26.04 / clang`
job in the ci-pr runs created on 2026-11-20 and 2026-11-21 (UTC):

| run | job | build | test | job min |
| --- | --- | --- | --- | --- |
| 44657253886 | 136102787105 | 9.6 | 36.6 | 46.7 |
| 44670249612 | 136208072335 | 8.7 | 34.5 | 43.5 |
| 44734020758 | 136421106736 | 14.3 | 63.8 | 79.1 |
| 44734940574 | 136454245873 | 9.7 | 44.5 | 55.1 |
| 44812128737 | 136674047989 | 9.2 | 42.9 | 53.2 |
| 44881958767 | 136844043722 | 9.5 | 43.9 | 54.1 |
| 44882505982 | 136853825568 | 16.6 | 64.9 | 82.1 |

Two of those seven ran past the original 60-minute limit and passed only
under the 90-minute budget.  The same window also holds four jobs cancelled
at the 60-minute limit their PR heads still carried: 136153935963 and
136179688707 (run 44670249612, attempts 1 and 2), 136157126966 and
136192547575 (run 44664182053, attempts 1 and 2).

The evidence artifacts are kept for 7 days.  Re-running only the
collecting job after that cannot pass: either the download step fails or
`check-test-shards.py aggregate` rejects a folder without every shard's
evidence.  Re-run the shard jobs with it.

### Re-sharding to five shards (1658 tests)

No hosted run with five shards had been measured when the count was raised.

Arithmetic on run 45104151262's evidence (facts).  Applying Meson's
`tests[K-1::N]` to that run's 1658-test list, with each test's measured
duration, gives these CPU-min per shard:

| N | CPU-min per shard | worst |
| --- | --- | --- |
| 3 | 80.3, 73.5, 49.6 | 80.3 |
| 4 | 46.4, 60.8, 40.8, 55.3 | 60.8 |
| 5 | 47.8, 43.0, 36.9, 39.1, 36.5 | 47.8 |
| 6 | 36.0, 44.6, 22.4, 44.3, 28.9, 27.2 | 44.6 |

The N=3 row equals the observed per-shard sums by construction; it checks the
slicing, not the model.  Shell-seeded tests per slice, from the local build's
introspection with the shared `shell_seed_from_cmd` classifier that
`check-shell-gate-walltime.py` uses, are 18, 20 and 20 at N=3 (the hosted
counts) and 12, 11, 11, 12 and 12 at N=5.

Shard 1's low parallelism has a visible cause in its results.
`clang_tidy_ratchet` (358 s) runs first in slice 1.  The first non-parallel
test in that slice, `perf_batch_append_execution_contract` (20th of 553),
could not start until the ratchet finished, and the tests behind it waited
too.  Only the 18 short tests before it, about 10 s in total, overlapped the
ratchet's 358 s.

Projection (hypotheses).  A replay of that scheduling, in list order with 4
slots and each non-parallel test running alone, reproduces the three shards'
elapsed test time from the aggregate table (1684, 1347 and 861 s) to within a
second.  That fit is in-sample: the durations come from the same run,
measured on three runners with different parallelism and two images.  Adding
0.4 min setup, the worst observed build of 16.7 min and 1 min for listing,
checks and upload:

| N | test step per slice, min | worst job min |
| --- | --- | --- |
| 4 | 16.8, 23.2, 11.9, 16.1 | 41.3 |
| 5 | 16.7, 16.3, 11.5, 12.8, 9.6 | 34.8 |
| 6 | 9.3, 15.4, 6.6, 13.8, 8.4, 8.0 | 33.5 |

The assignment moves whenever tests are added ahead of the heavy ones.
Replaying 300 random insertions of 1 to 40 one-second parallel tests (Python
`random.seed(1)`; the replay script is not kept in the repository), with no
other growth, put the worst job at a median of 39.1, 34.9 and 32.5 min for
N=4, 5 and 6, a 90th percentile of 41.8, 36.4 and 34.4, and a maximum of
46.3, 42.2 and 39.5.

Decision: five.

- Four leaves 3.7 min under the trigger on the replay, and reordering alone
  crossed it in that sample.
- Six gains 1.3 min on the point estimate for one more build per PR.
- At five, the test step and the worst build are about equal (16.7 min each).
  Each further shard repeats the build for a shrinking gain, so raising the
  count is not a lasting answer to suite growth.  Expect to revisit it within
  weeks at the recent pace (hypothesis): summed test time went from about
  184.5 CPU-min on run 44882426643 (1511 tests) to 203.3 on run 45104151262.
- Five shards also run two more concurrent jobs per PR.  That will cost about
  25 to 30 more runner-minutes per PR (hypothesis), and it may lengthen
  queueing: on run 45104151262 shard 2 already waited 39.0 min for a runner,
  longer than its 35.7-minute job.  The measurement exceeded that
  hypothesis: the shard jobs of run 45172454684 attempt 1 took 139.0
  runner-minutes against 105.7 for those of run 45104151262, 33.3 more.
  The shard jobs of run 45539317908, on 1704 tests (46 more), took
  147.5 runner-minutes on attempt 1 and 137.5 on attempt 2, so their figures
  are not a delta against 105.7.  They queued from 1 to 573 s on attempt 1
  (573 s for shard 2) and 2 s each on attempt 2.

The hard-cancel budget still holds with the new build figure.  The worst
setup plus build is now 17.2 min (shard 1 of run 45104151262, from job start
to the end of its build step), so a test step that runs to its 40-minute
limit leaves about 2.8 min of the job's 60 for verify and upload.  A build
past about 19 minutes would again let the job limit pre-empt the upload.
Run 45172454684's shards did not raise it: their worst setup plus build was
16.7 min on attempt 1 and 17.1 on attempt 2.
Run 45539317908's shards did not raise it either: 16.9 min on attempt 1 and
17.1 on attempt 2.

### Five shards on hosted runners

Facts.  Run 45172454684, attempt 1, head 9e3ec039 (PR #2415, merge commit
e2f2d6ba): 1658 tests, Meson 1.10.1, image 20261116.202.1 for every shard.
Columns as in the tables above; queue is in seconds.  In this subsection a
job's minutes run from its start to its completion as the jobs API reports
them.

| job | queue s | setup | build | test | job min | of limit | tests | parallelism |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| shard 1 (137897222345) | 2 | 0.4 | 11.4 | 15.0 | 26.9 | 45% | 332 | 3.16 |
| shard 2 (137897222398) | 2 | 0.3 | 11.2 | 14.1 | 25.7 | 43% | 332 | 2.75 |
| shard 3 (137897222357) | 2 | 0.4 | 16.1 | 13.0 | 29.5 | 49% | 332 | 3.21 |
| shard 4 (137897222276) | 2 | 0.5 | 14.9 | 13.6 | 29.1 | 49% | 331 | 3.22 |
| shard 5 (137897222286) | 2 | 0.4 | 16.4 | 10.9 | 27.7 | 46% | 331 | 3.90 |
| collecting (137915787075) | 2 | | | | 0.2 | <1% | | |

- The aggregate step reported "1658 tests in 5 shards, each executed exactly
  once"; no test failed (3, 3, 2, 2 and 7 runtime skips).
- Summed test time was 214.3 CPU-min.  The lane took 29.7 min from the
  shards' creation to the collecting job's end.  The worst job, 29.5 min,
  compares with the 34.8 projected above.

Attempt 2 re-ran the same head.  Shard 1 (138106321819) failed:
`wirelog_advanced_spill` reached its 120 s timeout (TIMEOUT at 120.11 s,
SIGTERM); 328 tests passed, 3 skipped and 1 timed out of 332.  Its build
took 16.6 min, its test step 19.6 and its job 36.8.  Shards 2 to 5 succeeded
in 23.0, 29.7, 31.3 and 28.2 min, and the collecting job failed at "Require
every shard to succeed", as designed.

Attempt 3 re-ran only the failed jobs on the same head.  Shard 1
(138151056170) failed the same way: `wirelog_advanced_spill` TIMEOUT at
120.12 s while the ratchet took 446.71 s; 328 tests passed, 3 skipped and 1
timed out.  Its build took 16.2 min, its test step 19.2 and its job 35.8,
and the collecting job failed again.  Its evidence was not downloaded, so
the table below has no row for it; these figures come from its job log.

Shard 1's results, from each test's start time and duration:

| run | shards | `wirelog_advanced_spill` | its overlap with the ratchet | `clang_tidy_ratchet` |
| --- | --- | --- | --- | --- |
| 45104151262 | 3 | 70.9 s, OK | 0 s | 358 s |
| 45172454684 attempt 1 | 5 | 110.4 s, OK | 110.4 s | 332 s |
| 45172454684 attempt 2 | 5 | 120.1 s, TIMEOUT | 120.1 s | 461 s |

- At five shards the first non-parallel test in slice 1 is 140th, so 138
  tests ran beside the ratchet: 588 s of their time on attempt 1 and 743 s
  on attempt 2.  At three shards the first was 20th (see above).
- The ratchet runs `min(8, ncpu)` clang-tidy processes by default; at most
  4 tests ran at once in each downloaded five-shard result.
- The tests in shard 1 other than the ratchet summed 1.26 times more on
  attempt 2 than on attempt 1, so that runner was slower throughout.
- The replay above modelled each test at its measured duration and modelled
  no CPU contention, so it could not show this.

Hypothesis: the timeout came from the ratchet's processes taking the
runner's CPUs, on a runner that was already slower, not from a change in the
test.  The three rows support it but come from different runners.

Change: `clang_tidy_ratchet` is `is_parallel: false`.  Meson waits for every
running test before it starts a non-parallel test and waits for that test
before it starts the next, so the ratchet now runs alone at the head of
slice 1.  The slices do not change with it; a test inserted ahead of
another moves that test's slice (see run 45539317908 below).

Projection (hypotheses).  The same replay as above, with the ratchet
non-parallel, gives shard 1 a test step of 18.6 min on attempt 1's
durations (measured 15.0) and 23.8 min on attempt 2's (measured 19.6).
Without the change the replay reproduces the six five-shard elapsed times
in the downloaded evidence (attempt 1 shards 1 to 5, attempt 2 shard 1)
within a second; that fit is in-sample.  The other tests' durations were
measured under contention and probably overstate their solo times.  The
ratchet's hosted durations with little else beside it are 316 and 345 s
(`build-primary`'s tidy step on attempts 1 and 2) and 358 s (run
45104151262).  Attempt 1's 332 s lies inside that range, and those three
durations put attempt 1's replay at 18.3 to 19.0 min.  Attempt 2's 461 s was
measured beside 138 other tests and may include contention, so its 23.8 min
is an upper estimate; with the ratchet at 358 s the same replay gives 22.1
min.  With the worst setup plus build of 17.2 min and 1 min for listing,
checks and upload, shard 1's job is about 36.8 min (61%) on attempt 1's
durations and at most about 42.0 min (70%) on attempt 2's.

- Shard 1's test step, already the longest (15.0 and 19.6 min against at
  most 14.3 in shards 2 to 5), grows further; the replay of shards 2 to 5
  does not change.
- Both job projections are under the 45-minute trigger, the slow one by at
  least 3.0 min, so growth in slice 1 can cross it first.  Both test steps
  are under the 40-minute step limit, and the hard-cancel arithmetic above
  does not depend on this change.
- The change adds about 3.6 runner-minutes per run to shard 1 on attempt
  1's durations.

Facts.  Run 45539317908, head cc99cba1 (PR #2415 with the change above,
rebased onto `main` 42309861; merge commit 12ff31d6): 1704 tests, Meson
1.10.1, image 20261116.202.1 for every shard and collecting job and for
`build-primary`, except attempt 2's shard 4 (20261116.88.1).
`git range-diff` shows its four commits identical to f1ecb8b6, e28d9245,
9b2d7597 and 1fa07f68 on `main`.  Columns and conventions as in the first
table of this subsection; values are rounded half up, and parallelism is the
aggregate table's summed seconds over its elapsed seconds.

Attempt 1:

| job | queue s | setup | build | test | job min | of limit | tests | parallelism |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| shard 1 (139090493924) | 139 | 0.4 | 16.5 | 16.9 | 33.8 | 56% | 341 | 2.86 |
| shard 2 (139090493964) | 573 | 0.4 | 16.2 | 14.3 | 31.0 | 52% | 341 | 3.32 |
| shard 3 (139090493854) | 1 | 0.4 | 16.3 | 17.4 | 34.1 | 57% | 341 | 2.75 |
| shard 4 (139090494085) | 96 | 0.3 | 9.0 | 9.5 | 18.9 | 32% | 341 | 3.07 |
| shard 5 (139090493893) | 52 | 0.3 | 16.0 | 13.4 | 29.7 | 50% | 340 | 3.31 |
| collecting (139112113738) | 55 | | | | 0.1 | <1% | | |

Attempt 2, a re-run of the whole run on the same head:

| job | queue s | setup | build | test | job min | of limit | tests | parallelism |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| shard 1 (139347688445) | 2 | 0.4 | 12.9 | 14.7 | 28.0 | 47% | 341 | 2.96 |
| shard 2 (139347688499) | 2 | 0.4 | 11.5 | 11.6 | 23.6 | 39% | 341 | 3.30 |
| shard 3 (139347688325) | 2 | 0.4 | 16.6 | 17.8 | 34.9 | 58% | 341 | 2.76 |
| shard 4 (139347688283) | 2 | 0.7 | 9.6 | 9.8 | 20.1 | 34% | 341 | 3.05 |
| shard 5 (139347688363) | 2 | 0.4 | 16.7 | 13.8 | 31.0 | 52% | 340 | 3.29 |
| collecting (139370249047) | 2 | | | | 0.1 | <1% | | |

- Both attempts' aggregate step reported "1704 tests in 5 shards, each
  executed exactly once"; no test failed (7, 2, 3, 2 and 3 runtime skips on
  both).
- Summed test time was 217.1 CPU-min on attempt 1 and 206.0 on attempt 2.
  The lane took 41.5 and 35.1 min from the shards' creation to the
  collecting job's end, and the shard jobs took 147.5 and
  137.5 runner-minutes.
- The worst job was shard 3 on both attempts, 34.1 and 34.9 min, 10.9 and
  10.1 min under the 45-minute trigger.
- In shard 1, `clang_tidy_ratchet` started first and no other test's run
  overlapped it: 361.1 s on attempt 1 and 284.1 s on attempt 2.
  `build-primary` ran it in its Test step (360.74 and 355.52 s) and again in
  its "clang-tidy ratchet gate" step (350.75 and 345.21 s).
- No test was removed.  One of the 46 added tests sits at index 50 of the
  list and shifted the tests from there to index 1648 by one place; the
  other 45 sit at indices 1649 to 1693.  So only 10 of slice 1's 341 tests,
  those at indices 0 to 45, were also in slice 1 of run 45172454684, and
  `wirelog_advanced_spill` moved from index 690 (slice 1) to 691 (slice 2),
  which does not hold the ratchet.  It passed in 70.5 and 60.2 s.

Against the projection.  The shard-1 projection above (a test step of
18.6 min and at most 23.8; a job of about 36.8 min and at most 42.0) was
made on run 45172454684's 1658-test slice 1, on other runners.  These runs
are not a like-for-like test of it: 46 more tests, a slice 1 that shares 10
of 341 tests with the modelled one, no spill test beside the ratchet, and
different runners.  They neither confirm nor refute the replay.  They do
show the ratchet running alone at the head of slice 1 on both attempts, and
every shard job finishing under the trigger; shard 1's test step was 16.9
and 14.7 min and its job 33.8 and 28.0 min.

- "Shard 1's test step ... grows further" is not tested: slice 1 changed,
  and its test step was not the longest on either attempt (shard 3's took
  17.4 and 17.8 min).
- "the slow one by at least 3.0 min" remains a projection for the modelled
  slice.
- "about 3.6 runner-minutes per run" cannot be measured from these runs:
  neither attempt ran these tests with the ratchet parallel.

Hypotheses, unchanged by these runs:

- The contention hypothesis above is not tested.  `wirelog_advanced_spill`
  no longer shares a slice with the ratchet, its neighbours in slice 2
  differ, and its 120.1 s TIMEOUTs on attempts 2 and 3 of run 45172454684
  are lower bounds on its duration, so these runs cannot attribute the
  difference from its 70.5 and 60.2 s to the ratchet.
- In shard 1, with no other test beside it, the ratchet took 361.1 and
  284.1 s.  Run 45172454684's 461 s on attempt 2 and 446.71 s on attempt 3
  are above both, but its attempt 1 took 332 s with 138 tests beside it,
  below this run's 361.1 s with nothing beside it, on an earlier tree and
  another runner.  These runs cannot separate contention from a slow runner.
- The suite-growth pace hypothesis under "Decision: five" is not tested.
  Summed test time differed by 11.1 CPU-min between the two attempts on the
  same tests, and is 2.8 above and 8.3 below run 45172454684 attempt 1's
  214.3 at 1658 tests, so these runs do not measure suite growth.

Run 45378953021, on the earlier head 41c5dab9, measured nothing about this
lane.  `build-primary` stopped at its "Check binary size" step with "tested
merge first parent differs from event base SHA; refresh/retrigger this PR"
(event base add4983c, merge built on `main` 08d82566), so no shard ran and
the collecting job failed at "Require every shard to succeed".  The branch
was then rebased, giving run 45539317908's head.

## Runtime TSan PR checks

The two gating `TSan / ubuntu-26.04 / {gcc,clang}` legs ran the whole runtime
suite in one hosted job each, under the #1728 policy's `--timeout-multiplier
4`, and were the dominant cost of the PR lane.  They now build in
`tsan-{gcc,clang}-build` and run the suite as sharded jobs -- three
`tsan-gcc-shards` and three `tsan-clang-shards` (GCC reduced from six to
three in #2482 after expanding `tsan-pr-exempt`) -- each executing
`meson test --no-rebuild --slice K/N` over the shared build tree the build
job ships as an artifact, plus a `tsan-{gcc,clang}` job that keeps the
original required-check context name.  This section records what was measured
before the change, kept apart from what was inferred from it, the same way
the #2397 lane above does.

### Observed facts

All figures come from GitHub job and step timestamps on a single successful
PR run (47039299697), before the TSan leg was sharded.  The build step is a
near-constant ~7 min; the test step dominates and is where the leg spent its
time.

| leg | build min | test min | job min |
| --- | --- | --- | --- |
| `TSan / ubuntu-26.04 / clang` | 6.9 | 297 | 305 |
| `TSan / ubuntu-26.04 / gcc` | 6.5 | 213 | 220 |

For comparison, the ASan/UBSan legs are build-dominated rather than
test-dominated (gcc: 87 build / 106 test; clang: 43 / 53; arm: 55 / 47;
macOS: 37 / 45), so sharding their test stage would recover far less than it
rebuilds.  Only the TSan legs are test-dominated enough to shard.

- The whole runtime suite (thousands of tests, `perf`/`bench`/`stress`
  mostly self-skipped by their governor/environment gates) ran under the
  sanitizer's ~10x slowdown and the 4x multiplier.
- Effective parallelism was already at the hosted runner's core limit
  (~3x), so there is no further speedup to take inside one job.
- The sanitizer legs did not shard in this run; only `build-matrix`'s
  Linux Clang leg did (#2397).
- After sharding was in place, the first sharded run (PR #2466, four shards,
  80-minute test-step budget) measured the positional skew directly: the
  heaviest slice needed about 95 minutes of test step, and 478 of its 568
  tests had run when the step limit cut it off.
- The `ubuntu-26.04` label resolves to a mixed fleet: GitHub-hosted runners
  and self-hosted ones (e.g. `semantic-reasoning-i401-6`) that share the
  label but not the toolchain.  In the six-shard revalidation run
  (47515986036), the two shards that landed on `semantic-reasoning-i401-6`
  failed at the plan step with `meson: error: unrecognized arguments:
  --slice` (its image's Meson predates test slicing), while every shard on
  a GitHub-hosted runner proceeded.

### Decision: sharded slices over a shared build, reusing the #2397 infrastructure

The #2397 `check-test-shards.py` (plan/verify/aggregate) is already
parameterised by `--builddir/--shard/--count`, so it is reused, extended
only by `--no-suite` for the exclusion below (#2473).
The aggregate still proves every scheduled test ran exactly once across the
slices, so sharding only moves where the wall time is spent.  What the lane
schedules is the suite less the thread-free `tsan-pr-exempt` tests (#2473),
described below.

More than a naive even split: TSan's heavy evaluation tests skew a
positional slice, so the worst shard is slower than suite/N and the shard
count must buy headroom for that skew, not just split the wall time.  The
count started at four, and the first sharded run (PR #2466) showed that
was not enough -- the heaviest slice needed about 95 minutes of test step
against the 80-minute step budget.  GCC ran with six positional slices until
#2482 exempted the remaining verified single-worker evaluation sweeps and
reduced GCC back to three slices alongside Clang's three; the existing step
and job budgets (330/360 min GCC, 300/330 min Clang) remain unchanged.

Each slice runs up to four concurrent tests. Each compiler check verifies
the workflow run, tested SHA, compiler and full catalog, including skips and
expected failures. A rerun of a failed shard can use successful sibling
results from the same workflow run and SHA.

Both compilers leave out the thread-free suite `tsan-pr-exempt`: 1,619
registrations (1,321 through #2478/#2482 plus 298 additional verified
thread-free sweeps in #2473/#2301), while retaining fast representatives from
every family in PR TSan. In run 47813559784 the cold sweeps alone took
41,039 of GCC's 79,975 summed test seconds and 46,442 of Clang's 91,320,
51.3% and 50.9% of each lane. In run 50064493895 (1,552 scheduled tests;
1,284 recorded above zero with 1,321 excluded), the remaining PR TSan
families totaled 40,968.4 s on Clang and 50,414.9 s on GCC across
`evaluation_observer_resources` (7,572.3 s Clang / 9,684.4 s GCC),
`evaluation_join_host_lifecycle` (4,736.9 s / 5,820.2 s),
`evaluation_join_probes` (3,735.0 s / 4,431.4 s),
`evaluation_recursive_string` (3,088.4 s / 3,951.3 s),
`evaluation_join_hosts` (2,707.6 s / 3,367.1 s),
`recursive_extrema_*` (3,412.5 s / 4,225.8 s),
`evaluation_serial*` (2,127.1 s / 2,743.2 s),
`evaluation_frontier_original` (1,048.2 s / 1,269.9 s),
`evaluation_expression_extensions` (898.2 s / 1,140.7 s),
`evaluation_lftj_hosts` (667.5 s / 823.5 s), and the remaining suites.
Exempting the 296 additional thread-free sweeps removes 12,987.4 s on
Clang and 16,334.5 s on GCC from PR TSan (projected 27,981.0 s Clang and
34,080.3 s GCC, a 53.4% reduction from #2473's ~60,000 s Clang baseline
and 57.4%–69.4% below run 47813559784). Under
`wirelog-tsan-exemption-proof/2` (#2482), `Build / ubuntu-26.04 / gcc`
probes the exempt suite with env-aware matching (`env_sha256` in local
`$RUNNER_TEMP`) and records the plain-build catalog minus
`--allow-missing-suite examples`; `TSan / ubuntu-26.04 / exemption proof`
checks both exact excluded-registration equality and that each TSan lane's
`registered.txt` is a superset of that plain-build catalog; see
[the exemption](THREADING.md#pr-tsan-exemption-for-thread-free-tests-2473-2478-2482).

In the first two-slice run, one GCC shard finished in 237.6 test minutes.
The other reported twelve individual timeouts and reached the 300-minute
step deadline with 136 registrations outstanding. Applying its measured
throughput to the catalog projects roughly 230–268 minutes for three GCC
slices. The GCC test step has 330 minutes and its job has 360. The Clang
step and job budgets are 300 and 330 minutes. The per-test allowances are
documented in the [TSan timeout policy](THREADING.md#tsan-test-timeout-policy-1728).
[Measured run](https://github.com/semantic-reasoning/wirelog/actions/runs/47396933919) · [Original shard and collector changes](https://github.com/semantic-reasoning/wirelog/commit/b09964e14333f76e39f232896be1760e4467a275)

A `tsan-{gcc,clang}-build` job (45-minute budget) configures and compiles
the instrumented tree and ships it as an artifact -- the tree minus its `*.o`
payloads, compressed by zstd with a 2 GB long-distance window, with a 1.9 GB
guard that turns a future 2 GB artifact-ceiling breach into a named failure
instead of a mid-upload error.  Each test executable compiles in the same
instrumented sources, debug information included, and the window finds that
repetition: GCC's 4.18 GB tree from run 47650080996 took 1.85 GB as gzip, 97%
of the guard, and 0.76 GB this way.  The tree is kept seven days and a re-run
of the build job replaces it, so a failed shard can be re-run on its own.
The shard jobs download and extract it, then run
`meson test --no-rebuild --slice K/N`; a shard on the shipped tree never
compiles (and would fail without the object payloads it is shipped without).
Every job in the lane installs the pinned Meson 1.12.0 through
`./.github/actions/setup-meson` instead of the image-bundled one: that is
also the fix for the 47515986036 skew, where `--slice` failed only on the
shards that landed on a self-hosted runner whose Meson predates test
slicing.

Every job in the lane requests the plain `ubuntu-26.04` label.  Meson's
bookkeeping records absolute paths, so a tree configured on one runner can be
driven from another only if both share one workspace path.  The hosted
runners share `/home/runner/work/wirelog/wirelog`; the self-hosted runners
the label also resolves to use other paths
(`/actions-runner/_work/wirelog/wirelog` on i401-6, i401-6-2 and i406-d2),
and the build job and the shards each land on either.  The build job
therefore records its workspace in the tree, and a shard whose workspace
differs from it discards the shipped tree and rebuilds it with the build
job's own configure and compile steps.  That shard pays the build time the
shared tree otherwise saves, and its test step keeps less of the job budget
for plan, verify and upload after a test-step timeout; the lane still fails
closed.  (An earlier revision added a `"GitHub Actions"` label to force the
hosted fleet; GitHub-hosted runners carry no custom labels and no self-hosted
runner registered here does either, so the combination matched no runner and
the build jobs queued for over twelve hours before the lane was corrected.)

Hosted timings for the sharded TSan lane are to be recorded here, as in the
"Hosted runs with the sharded lane" subsection above, after the first
post-change PR run.

## Parallel PR build-chain release (#2482)

In #2482, `build-primary`, `build-arm`, `build-mbedtls`, `build-matrix`
(macOS Clang and Windows MSVC), and `build-linux-clang-shards` all release
directly from `[lint, build-scope]` in parallel instead of chaining
`build-primary -> {build-arm, build-mbedtls} -> {build-matrix,
build-linux-clang-shards}`, and `build-primary`'s main `Test` step passes
`--no-suite tidy` so `clang-tidy` runs once in the dedicated
`clang-tidy ratchet gate` step against the pinned toolchain.

Releasing the Linux Clang shards alongside `tsan-{gcc,clang}-build` and
`build-primary` increases simultaneous `ubuntu-26.04` demand immediately
after `lint`.  Post-merge hosted runs should therefore verify `queue_delay`
on the `ubuntu-26.04` jobs (`tsan-*-build`, `build-linux-clang-shards`) using
`scripts/ci/ci-run-telemetry.py` to confirm that parallel fan-out does not
introduce runner-queue contention that erases the critical-path savings.

## macOS build budget (#2477)

`Build / macos-latest / clang` runs the whole suite in one job on a hosted
runner. Its budget was 60 minutes. On #2482's head 618e3110 (run
48294694957) the job took 54.4 minutes: 12.1 to compile and 41.4 to run
2,701 tests. Of the other `CI PR` runs created from 6 to 9 December, ten ran
the job successfully in 45.9 to 57.5 minutes and an eleventh in 23.2.

On #2477's head d3603fc8 (run 48428872849) the job compiled in 13.1 minutes
and was cancelled at 60 minutes after 1,564 of 2,795 tests. Against the same
tests of the #2482 run, the tests outside `evaluation_*` took 0.92x their
time, so the runner was not slower; the cold sweeps took 1.47x and the other
`evaluation_*` tests 1.65x, the cost of the recursive aggregates #2477 adds.
Scaling the #2482 run by those factors at its parallelism of 2.77 puts the
test step at 62 minutes, and at 65 with the 94 new tests the cancelled run
reached; the tests it did not reach add more. With the compile, the job
needs more than 75 minutes.

The macOS budget was raised to 120 minutes. In PR run 48504150383, the
job hit that limit after 2,670 of 2,810 tests. In PR run 48719796622,
Windows MSVC also hit 120 minutes, with its final tests still running.
Both platforms now have a 150-minute job limit. The individual test
watchdogs remain in force. `scripts/ci/test-ci-pr-build-timeouts.py` pins
both job budgets.
[macOS job log](https://github.com/semantic-reasoning/wirelog/actions/runs/48504150383/job/149007329930)
[MSVC job log](https://github.com/semantic-reasoning/wirelog/actions/runs/48719796622/job/149763671516)

## Linux x64 test deadlines on i401

GitHub assigns the runner after evaluating the job timeout. PR and main
sanitizer shards share a 600-minute job budget across runners, subject to
the platform limit. The PR Linux Clang build shards already use 600 minutes.
Only test steps on `semantic-reasoning-i401-*` get the longer deadlines below.
The runner image also doubles the Meson test multiplier (default 1 to 2,
ASan/UBSan 2 to 4, TSan 8 to 16). A step deadline still ends all its tests.

| Test step | Other runners (min) | i401 (min) |
| --- | ---: | ---: |
| PR Linux Clang build shard | 40 | 80 |
| PR and main ASan/UBSan | 250 | 360 |
| PR TSan GCC / Clang | 330 / 300 | 360 |
| Main TSan | 240 | 360 |

## Linux x64 PR sanitizer budget

In run 48553629023, the Linux x64 GCC ASan/UBSan lane reached GitHub's
six-hour cap before completing its catalog. It now runs two disjoint
Meson slices, each with a default 250-minute test deadline. Each runner builds
the same instrumented configuration in its own checkout. The existing
GCC sanitizer check requires both slices to pass and compares their ordered
test catalog digests. Each slice omits only
the duplicate SBOM snapshot, which build-primary still requires.

Linux x64 GCC and Clang PR ASan/UBSan use a twofold per-test timeout
multiplier. In the same run, the Linux x64 Clang lane finished the suite
with three individual test timeouts. The multiplier provides headroom
for those tests while keeping the lane and shard deadlines bounded.
[GCC job log](https://github.com/semantic-reasoning/wirelog/actions/runs/48553629023/job/149178612048)
[Clang job log](https://github.com/semantic-reasoning/wirelog/actions/runs/48553629023/job/149178612261)

The Linux x64 Clang lane reached GitHub's six-hour cap in runs 50638100642
and 50758689135.  In job 156725051138 of the second run, the instrumented build
took 70 minutes, and the tests had reached 2831 of 2887 when the job was
cancelled after 290 minutes of testing.  The Clang lane now runs the same
way as GCC: two slices with a default 250-minute test deadline in jobs limited to
600 minutes, and a collector, `Sanitizers / ubuntu-26.04 / clang`, that
requires both slices and compares their catalog digests.  Unlike the GCC
shards, the Clang shards request the hosted `ubuntu-26.04` label.  Each
pull request now builds the instrumented Clang configuration twice instead
of once.

`ci-main.yml` ran its Linux x64 GCC and Clang ASan/UBSan legs unsplit.  In
the twelve CI Main runs from 50478759462 to 50941875405, each of the two
legs was cancelled at the six-hour cap three times, both of them in run
50718188682.  Each now runs the same way as in pull requests: two slices
with a default 250-minute test deadline in jobs limited to 600 minutes, and a
collector that keeps the old name (`Sanitizers / ubuntu-26.04 / gcc` or
`Sanitizers / ubuntu-26.04 / clang`) and compares the slices' catalog
digests.  All of these jobs request the hosted `ubuntu-26.04` label and keep
CI Main's `continue-on-error`.  Rather than rely on `needs`, each collector
reads its shards' conclusions from the run's job list, which records a failed
job as `failure` even under `continue-on-error`, as it did for the GCC leg in
run 50797253790.  The macOS leg stays in `sanitizer-matrix`, and the Main
TSan builds now wait for the two collectors as well as that matrix.  Each
push to `main` builds each instrumented Linux configuration twice instead of
once, and the four shards run at the same time as the macOS leg.

## Runner pools (#2510)

Before #2510, GitHub-hosted runners and the organization's self-hosted runners
both answered `ubuntu-latest`, `ubuntu-26.04` and `windows-latest`, so a job
that requested one of those labels could land in either pool ("Measured
baseline" above records the effect).  #2510 changes what the workflows
request:

- `build-linux-clang-shards` and `sanitizer-gcc-shards` in `ci-pr.yml` request
  `[self-hosted, X64, ubuntu-26.04-ci]`.  Their collecting jobs,
  `Build / ubuntu-26.04 / clang` and `Sanitizers / ubuntu-26.04 / gcc`, request
  `ubuntu-26.04`, and no job name changed.
- The perf jobs keep their own label sets.  `[self-hosted, X64, Windows-ci]` is
  reserved; no job requests it.
- Every other job requests one of the labels GitHub provides for its hosted
  runners: `ubuntu-26.04`, `ubuntu-26.04-arm`, `ubuntu-24.04-arm`,
  `macos-latest`, `windows-latest` or `xcode-27`. The iOS arm64 smoke job uses
  `xcode-27`. No job requests `ubuntu-latest` or a
  pinned macOS image such as `macos-15`.  This includes `sanitizer-clang-shards`
  and its collector, `Sanitizers / ubuntu-26.04 / clang`.  They were split out
  of `sanitizer-matrix` after #2510; the collector kept the old job name, and
  the two shards have new names.  `ci-main.yml` likewise splits GCC and Clang
  out of its `sanitizer-matrix`: all four shards have new names and request
  `ubuntu-26.04`, and the two collectors keep the old job names.

Until the self-hosted runners stop carrying `ubuntu-latest`, `ubuntu-26.04` and
`windows-latest`, a job that requests one of those labels can still be served
by a self-hosted runner, as before.  Once the labels are removed from them,
only a GitHub-hosted runner can serve such a request.  The text elsewhere in
this document that describes the mixed pools records the state before that
removal.

The self-hosted CI runners can carry different compiler versions: in job logs
from 2026-12-12 to 2026-12-18, i406-d2 built with gcc 13.3 and clang 18.1.3 and
i401-6 with gcc 15.2 and clang 21.1.8.  Each shard of the two moved jobs
records its runner and compiler version lines, and the collecting jobs print
them in the log and the step summary.  The re-sharding rule in "Linux Clang PR
lane (#2397)" was set from hosted shard times; shard times from the
self-hosted pool are a different population.

A fork pull request that runs `ci-pr.yml` unmodified skips both moved jobs:
their `if:` requires the pull request's head repository to be this repository.
When the change needs a build (`build-required` is `true`), the collecting jobs
then fail, so such a pull request cannot pass those two checks.  A fork runs its
own copy of the workflow, so this guard does not stop an edited copy; that takes
a repository or runner-group setting, such as requiring approval before outside
contributors' workflows run.

`scripts/ci/test-runner-pool-partition.py` (abi suite) reads what the
workflows request, not which runner served a job, and fails on any `runs-on:`
it cannot resolve.  It checks the exact label sets allowed in each pool; the
jobs allowed on the self-hosted CI runners, each with its one label set;
hosted-only requests for `release-tag.yml`, the workflows it calls and the
workflows listed in the test's `HOSTED_ONLY_WORKFLOWS`; hosted requests for
every job that holds a write permission; one label set per TSan lane; and job
names that do not interpolate the matrix key selecting a self-hosted request.
In a workflow a fork can trigger, and in every workflow such a workflow calls
through a local `uses:`, no job may request a perf label set, and a job on the
self-hosted CI runners must carry the fork guard and be needed by a hosted
collector of a fixed shape:

- a single-line `if:` of `always()` or `!cancelled()` followed only by
  comparisons of needed jobs' outputs, the same ones as the job's own `if:`
  without the fork guard;
- no `continue-on-error` in the job or any step, and no `defaults:` in the
  job or the workflow;
- a step with only `name`, `id`, `env` and `run` keys that runs
  `test "$V" = success`, or an `if [ "$V" != success ]` block whose other
  lines are `exit 1` and `echo "TEXT"` lines, `TEXT` holding no `"`,
  backtick, `$(`, `;`, `&` or `|`, with `V` set to the job's result.

The test checks that shape; it does not run the shell.

## Tier 1 release sanitizers

`release-tag.yml` calls `tier1-sanitizers.yml`, whose ASan/UBSan and TSan
lanes each ran the whole suite in one job with Meson's default process
count, TSan at `--timeout-multiplier 4` and ASan/UBSan unscaled. Neither
v0.72.0 nor v0.73.0 passed it.

### Observed facts

Minutes come from the job logs' timestamps and are rounded to whole
minutes: build from the start of the `meson compile` step to the start of
the `meson test` step, test from there to the last result line. "At once"
is summed test time over test-step time, the average number of tests
running.

| release | lane | job | runner | build | test | reported | TIMEOUT | at once |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| v0.72.0 | ASan x64 gcc | 138959512333 | i401-6 | 39 | 32 | all | 22 | 13.6 |
| v0.72.0 | TSan x64 gcc | 138959512399 | i401-6-3 | 6 | 108 | all | 22 | 13.7 |
| v0.72.0 | TSan x64 clang | 138959512238 | i401-6-2 | 9 | 70 | all | 0 | 12.2 |
| v0.72.0 | TSan arm64 gcc | 138959512212 | hosted | 10 | 121 | all | 0 | 3.1 |
| v0.72.0 | TSan macOS | 138959512136 | hosted | 10 | 213 | all | 0 | 2.6 |
| v0.73.0 | TSan x64 gcc | 151349811873 | a401 | 6 | 314 | 1,397/2,858 | 54 | 8.3 |
| v0.73.0 | TSan x64 clang | 151349811925 | atlas-perf | 4 | 162 | all | 2 | 15.6 |
| v0.73.0 | TSan arm64 gcc | 151349811860 | hosted | 11 | 339 | 1,257/2,858 | 2 | 3.1 |
| v0.73.0 | TSan macOS | 151349811975 | hosted | 4 | 336 | 1,232/2,829 | 6 | 3.9 |
| v0.73.0 | ASan x64 gcc | 151349811929 | hosted | 73 | 157 | all | 0 | 3.8 |
| v0.73.0 | ASan x64 clang | 151349811939 | hosted | 69 | 273 | 2,827/2,856 | 43 | 3.8 |
| v0.73.0 | ASan arm64 gcc | 151349811999 | hosted | 62 | 124 | all | 0 | 3.6 |
| v0.73.0 | ASan macOS | 151349811897 | hosted | 41 | 158 | all | 0 | 2.9 |

The `ubuntu-latest` label was answered by self-hosted runners (named) and
by hosted `ubuntu-26.04` images, with different toolchains: the
`semantic-reasoning-i401-6*` and `i406-d2` runners built v0.72.0 and
v0.73.0 with gcc 13.3.0 or clang 18.1.3, while `a401`, `atlas-perf` and
the hosted image built with gcc 15.2.0 or clang 21.1.8. The unfinished
v0.73.0 jobs all stopped at 08:19 UTC, 321 to 352 minutes after they
started. Scaling each unfinished TSan lane's test step by its scheduled
over its reported tests gives 643 to 772 minutes for the whole suite;
weighting the reported tests by main run 50041251216's hosted gcc
durations instead gives 630 to 1,236.

Over the tests that passed in both and took over 5 s on main, v0.73.0's
x64 gcc TSan job on `a401` took 1.46x the summed time of main run
50041251216's hosted gcc shards, and v0.73.0's x64 clang job on
`atlas-perf` took 0.70x the summed time of that run's hosted clang
shards.

### Decision: shard every lane

Each lane runs `meson test --slice K/N` in N shard jobs that each build
their own tree, at four Meson processes on Linux and min(4, CPUs) on
macOS. TSan runs at `--timeout-multiplier 16` on Linux and macOS (basis in
`docs/THREADING.md`, "TSan test timeout policy"), ASan/UBSan at 2. The
whole suite runs in every lane; ASan/UBSan leaves out only
`sbom_snapshot`, whose Syft scan the release SBOM job already runs.

Each shard job has 350 minutes: 15 for checkouts, packages and Meson, the
build step, the test step and 10 for verify, outcome and upload. TSan's
build step has 30 minutes against 4 to 11 measured before the rehearsal
and up to 20 in it, leaving 295 for the test step; ASan/UBSan's has 110
against 39 to 73 measured before the rehearsal (73 times 1.46 is 107) and
up to 94 in it (ASan x64 gcc, below), leaving 215. A shard whose setup and
build took longer than 45 (TSan) or 125 (ASan/UBSan) minutes fails before
its test step instead of losing its evidence to the job limit. The
`coverage` job has 20 minutes.

The shard count of a lane is the smallest N with

    1.3 x W / N <= 0.5 x T

- W is the lane's whole-suite test-step minutes at four processes, from
  the runs named below;
- 1.3 is the allowance for the slowest shard over the mean;
- T is the test-step budget, 295 or 215 minutes;
- 0.5 is the re-sharding trigger below, so a lane starts at or under it.
  It also keeps 1.3 x W / N inside the budget on a runner up to twice as
  slow as W's; the largest summed slowdown measured above is 1.46x, but a
  replay of one slow runner's own durations can exceed the budget (below).

For TSan, W is a replay of Meson's scheduling (list order, four processes,
a non-parallel test runs alone) over per-test durations. The x64 lanes use
main run 50041251216's hosted shards, so their W is the hosted class's.
The arm64 and macOS lanes use the larger of v0.73.0's own and main's gcc
duration for each test, scale a v0.73.0 TIMEOUT row by the multiplier then
planned (12 on Linux, 16 on macOS) over 4, and take the tests v0.73.0 did
not reach from main's gcc shards times the lane's summed ratio over the
tests both ran, raised to at least 1: arm64's is 0.95 and is used as 1.00,
macOS's is 1.07. For ASan/UBSan, W is v0.73.0's measured test step; x64
clang's is a lower bound because the job did not finish.

| lane | W | N by the formula | planned N | 1.3 x W / N | of T | replay slowest |
| --- | --- | --- | --- | --- | --- | --- |
| TSan x64 gcc | 1,061 | 10 | 10 | 138 | 47% | 142 |
| TSan x64 clang | 941 | 9 | 10 | 122 | 41% | 126 |
| TSan arm64 gcc | 1,114 | 10 | 10 | 145 | 49% | 147 |
| TSan macOS | 1,333 | 12 | 13 | 133 | 45% | 184 |
| ASan x64 gcc | 157 | 2 | 2 | 102 | 47% | 81 |
| ASan x64 clang | 273 | 4 | 4 | 89 | 41% | 89 |
| ASan arm64 gcc | 124 | 2 | 2 | 81 | 38% | 63 |
| ASan macOS | 158 | 2 | 2 | 103 | 48% | 65 |

Two lanes were not planned at the formula's count. TSan x64 clang keeps
ten shards: main's hosted clang shards took 1.7x as long (median per test)
in run 50041251216 as in run 49705366951, and W is the slower run. TSan
macOS was planned at thirteen: the replay put the slowest of twelve shards
at 225 minutes, 1.65x their mean, because the longest tests fall into one
slice, and the slowest of thirteen at 184. ASan x64 clang takes four where
three were planned: three would put it at 118 minutes, 55% of T. The
rehearsal below changed three of the planned counts.

The ASan/UBSan replays use v0.73.0's per-test durations with its TIMEOUT
rows doubled and its mean for the tests it did not report, and so differ
from 1.3 x W / N. Replays are hypotheses fit to past runs; the macOS
replay was over the trigger, and the release rehearsal (below) decided
that lane.

Both x64 gcc release jobs ran on self-hosted runners, and v0.73.0's on
`a401` took 1.46x the hosted summed time (above). Replaying `a401`'s own
v0.73.0 durations at ten shards puts the slowest shard at 192 minutes with
its TIMEOUT rows as measured and at 336 with them scaled by the 12 then
planned over 4, against a 295-minute test step. Whether ten shards hold
when the lane lands on that class was left to the release rehearsal
(below).

### Rehearsal (run 50260290377)

On 2026-12-18 a throwaway workflow called `tier1-sanitizers.yml` as this
change had it before its rebase onto the `ubuntu-26.04` label change, at
the planned counts. Test-step minutes come from each shard's uploaded
`results.jsonl`, from the first test's start to the last test's end:

| lane | shards run | runner | slowest test step | mean | of T |
| --- | --- | --- | --- | --- | --- |
| TSan x64 gcc | 10 of 10 | 7 hosted, 3 self-hosted | 236 | 120 | 80% |
| TSan x64 clang | 10 of 10 | hosted | 125 | 94 | 42% |
| TSan arm64 gcc | 10 of 10 | hosted | 124 | 105 | 42% |
| TSan macOS | 11 of 13 | hosted | 185 | 144 | 63% |
| ASan x64 gcc | 2 of 2 | hosted | 159 | 117 | 74% |
| ASan x64 clang | 4 of 4 | 3 hosted, 1 self-hosted | 53 | 45 | 25% |
| ASan arm64 gcc | 2 of 2 | hosted | 65 | 52 | 30% |
| ASan macOS | 2 of 2 | hosted | 70 | 60 | 33% |

TSan x64 gcc's slowest shard ran on `semantic-reasoning-i401-6-2`; its
slowest hosted shard took 158 minutes. Every shard that ran passed. Two
macOS TSan shards never started: GitHub cancelled them after 705 and 955
minutes in the queue with "The job was not acquired by Runner of type
hosted even after multiple attempts", alongside notices that "jobs
targeting macOS arm64 runners may experience longer queue times". At most
three macOS jobs ran at once, and the run took 18.5 hours. `macos-latest`
reported three CPUs, so the macOS shards ran three Meson processes, not
four.

Three lanes exceeded the re-sharding trigger. A replay of Meson's
scheduling over this run's own per-test durations reproduces each
measured shard's test step to within 0.1 minute, and sets the new counts:

- ASan x64 gcc: three shards, slowest 83 minutes (39% of T).
- TSan x64 gcc: fourteen shards, slowest 106 minutes (36% of T), over the
  durations of both the hosted and the self-hosted shards; thirteen would
  put it at 152 and fifteen at 155. The figure depends on where the
  longest tests fall in the list: a few tests added to it can move the
  slowest of fourteen past the trigger without a change of runner.
- TSan macOS: ten shards, at three processes. This lane takes fewer
  shards than the rule, because each extra macOS job is one more job the
  hosted macOS pool may fail to acquire. The 438 tests of the two shards
  that never ran are filled in from their neighbours in list order. Ten is
  the fewest shards whose slowest replayed shard stays inside T with those
  filled-in durations doubled, 271 minutes (92% of T), and under the 85%
  trigger below without doubling, 225 (76%). Nine would put it at 312 and
  251, eight at 309 and 261, seven at 369 and 287: on the undoubled figures
  alone seven to nine also fit inside T, so ten is a margin choice.
The lanes now run 55 shard jobs, 12 of them macOS.

The rehearsal's build steps took up to 20 minutes for TSan against 30, and
up to 94 for ASan/UBSan against 110, on an ASan x64 gcc shard. Each ASan
x64 gcc shard builds the whole tree, so three shards are three chances to
reach the build budget; a shard that does fails before its test step and
needs a re-run.

### Evidence and re-runs

Each shard records its slice with `check-test-shards.py plan --lane`,
which also records the lane, `b_sanitize`, the host CPU family, the C
compiler id and version, and the runner's name, environment and CPU count.
It uploads its evidence as `tier1-<lane>-shard-<K>-a<attempt>` whatever
its steps concluded, unless the job itself is cancelled first. `coverage`
downloads every attempt's evidence of the run, takes the latest attempt of
each shard, and runs `aggregate --lane` for all eight lanes before it
fails on a lane that is not proven or a shard job that did not succeed.
The aggregate fails if a shard is missing, two folders claim one shard and
attempt, or the shards disagree on the lane's sanitizer, CPU family or
compiler id. The compiler version is not compared, because one runner
label mixes toolchains (above); each shard's runner, CPU count and
compiler version are listed. A shard whose earlier attempt failed, or left
no evidence, is listed as "passed on re-run" in the job summary and the
aggregate output.

The shard jobs and `coverage` take `check-test-shards.py` and the
`setup-meson` action from a checkout of `github.workflow_sha`, while the
MSan job uses `inputs.ref`'s own `setup-meson`; the tests run from the
`inputs.ref` checkout, which must resolve to `inputs.expected_sha`, the
SHA all evidence binds to. v0.73.0, which predates `--lane` and
`--exclude`, was configured (not built) with Meson 1.12.0 and planned,
verified and aggregated with these tools offline.

### Re-sharding rule

Raise a lane's shard count when any of its shards' test steps exceeds 50%
of its budget, 147 of 295 minutes for TSan or 107 of 215 for ASan/UBSan,
to the fewest shards whose slowest shard, in a replay of Meson's
scheduling over that run's per-test durations, stays at or under the
trigger. TSan macOS is the exception (above): raise it when a shard's test
step exceeds 85% of its budget, 251 of 295 minutes, to the fewest shards
whose replay stays at or under 251 and stays inside the budget with any
test the run did not measure filled in from its neighbours and doubled.
The replay reproduces a run it was fitted to; it does not show that
per-test durations hold from one run or runner to the next. The counts are
pinned in `scripts/ci/test-tier1-sanitizers-contract.py` (lanes, shard
lists, coverage aggregates) and, for TSan,
`scripts/ci/test-tsan-timeout-policy.py` (each job's `--slice`).

### Not verified by the rehearsal

- That `actions/download-artifact` without a run ID returns earlier
  attempts' artifacts in a re-run attempt, and that a re-run of failed
  jobs leaves the passing shards' artifacts in place. The rehearsal was
  not re-run.
- That `github.workflow_sha` in this called workflow names the commit of
  the caller's workflow file, the same commit release-tag.yml's own
  `Checkout workflow tools` steps use. The rehearsal's caller and the
  called workflow were on one commit, so it could not tell them apart.
- That the hosted macOS pool acquires all twelve macOS shards of a run.
  It did not acquire two of the rehearsal's fifteen.
