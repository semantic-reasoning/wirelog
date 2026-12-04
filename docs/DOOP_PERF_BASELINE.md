# DOOP performance-nightly contract

The scheduled `perf-nightly` workflow has two different responsibilities:

* `perf-stable` is the required execution and correctness lane. It runs on
  `[self-hosted, Linux, X64, perf]`, executes the pinned DOOP workload with
  `W=2` and `repeat=5`, and fails for missing data, an oracle or manifest
  mismatch, incorrect tuple/iteration sentinels, an incomplete result, or a
  non-zero benchmark exit. The gate ran at `W=8` until December 2026; the
  tagged runner does not support DOOP at `W=8`. It needs the `perf` matrix:
  the CRDT/CSPA perf suite shares the runner and has it first, and DOOP
  still runs when that suite fails.
* The tagged dedicated runner uses `WIRELOG_DOOP_PERF_MODE=strict-tagged`.
  The cpufreq governor is recorded as host provenance but is not a gate
  requirement.

A configured `WL_DOOP_PERF_GATE_TARGET_MS` repository variable is enforced as
the dedicated-runner regression threshold, and the result reports
`timing=enforced`. While the variable is unset the gate still runs and checks
correctness, reports `timing=advisory target_ms=unconfigured`, and the run
carries a warning annotation. The retained `perf-doop-evidence` artifact
records that timing status and target together with the candidate commit,
workflow run, runner image, permitted CPU affinity, governor observation,
oracle row, facts manifest, raw Meson log, and the `workers=2` / `repeat=5`
contract.

The correctness oracle is the `doop` row in
`scripts/release/downstream-matrix-oracles.tsv`. Its tuple count, iteration
count, and dataset manifest are independent of timing calibration. A new
strict-tagged target must be produced by an independent five-repetition `W=2`
calibration and must include its host, compiler, commit, dataset manifest,
median, and margin; the README's single-run number is not a calibration. The
advisory medians that `perf-stable` reports are candidate calibration
evidence for that host.
