#!/usr/bin/env python3
import argparse
import json
import os
import subprocess
import sys


def extract_json(stdout):
    start = stdout.find("{")
    end = stdout.rfind("}")
    if start < 0 or end < start:
        raise AssertionError("bench_flowlog did not print a JSON object")
    return json.loads(stdout[start : end + 1])


def validate_exchange_phases(row):
    tdd_phase = row.get("tdd_phase_ms")
    exchange_phase = row.get("tdd_exchange_phase_ms")
    if not isinstance(tdd_phase, dict):
        raise AssertionError("missing tdd_phase_ms object")
    if not isinstance(exchange_phase, dict):
        raise AssertionError("missing tdd_exchange_phase_ms object")

    exchange = tdd_phase.get("exchange")
    if not isinstance(exchange, (int, float)) or exchange < 0:
        raise AssertionError("tdd_phase_ms.exchange must be nonnegative")

    keys = ("matrix", "coordinator", "scatter", "gather", "broadcast")
    subtotal = 0.0
    for key in keys:
        value = exchange_phase.get(key)
        if not isinstance(value, (int, float)):
            raise AssertionError(f"missing numeric exchange phase: {key}")
        if value < 0:
            raise AssertionError(f"negative exchange phase: {key}")
        subtotal += float(value)

    # Separate short measurements may all quantize to zero even when the
    # enclosing timer crosses a tick (MSVC uses GetTickCount64). The parent
    # also includes unclassified overhead. Timings cannot prove work happened;
    # main checks the actual strategy, rounds, tasks and result instead.
    # Allow that overhead and printed millisecond rounding in the subtotal.
    tolerance = max(1.0, exchange * 0.25)
    if subtotal > exchange + tolerance:
        raise AssertionError(
            f"exchange sub-counters exceed parent: {subtotal} > {exchange}"
        )


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("benchmark")
    parser.add_argument("data")
    parser.add_argument("--timeout", type=int, default=20, help="seconds per benchmark run")
    args = parser.parse_args()
    if args.timeout <= 0:
        parser.error("--timeout must be positive")

    env = os.environ.copy()
    for key in list(env):
        if key.startswith("WIRELOG_TDD_"):
            del env[key]
    env.pop("WIRELOG_RADIX_BENCH_LOG", None)
    env["WIRELOG_TDD_MIN_ROWS_PER_WORKER"] = "1"
    env["WIRELOG_TDD_STRATUM_PROFILE"] = "1"

    proc = subprocess.run(
        [
            args.benchmark,
            "--workload",
            "tdd-bdx",
            "--data",
            args.data,
            "--workers",
            "8",
            "--repeat",
            "1",
            "--format",
            "json",
        ],
        check=False,
        text=True,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        env=env,
        timeout=args.timeout,
        encoding="utf-8",
    )
    if proc.returncode != 0:
        print(proc.stdout, end="")
        print(proc.stderr, end="", file=sys.stderr)
        return proc.returncode

    if "[radix-bench" in proc.stderr:
        raise AssertionError("radix benchmark logs should be opt-in")

    row = extract_json(proc.stdout)
    assert row["tuples"] == 4950, row
    records = [dict(token.split("=", 1) for token in line.split()[2:])
               for line in proc.stderr.splitlines()
               if line.startswith("TDD stratum ")]
    recursive = [r for r in records if r["recursive"] == "1"]
    assert len(recursive) == 1, records
    record = recursive[0]
    assert record.get("strategy") == "bdx", record
    assert record["selected_workers"] == "8", record
    assert int(record["completed_rounds"]) > 0, record
    assert int(record["submitted_tasks"]) == 8 * int(record["completed_rounds"]), record
    assert record["replay"] == "none" and record["rc"] == "0", record

    # The ordinary benchmark must keep identical results without diagnostics.
    quiet_env = env.copy()
    del quiet_env["WIRELOG_TDD_STRATUM_PROFILE"]
    quiet = subprocess.run(proc.args, capture_output=True, text=True,
                           env=quiet_env, timeout=args.timeout, check=True,
                           encoding="utf-8")
    assert "TDD stratum " not in quiet.stderr, quiet.stderr
    assert extract_json(quiet.stdout)["tuples"] == 4950

    adaptive_env = env.copy()
    adaptive_env["WIRELOG_TDD_MIN_ROWS_PER_WORKER"] = "1000000000"
    adaptive = subprocess.run(proc.args, capture_output=True, text=True,
                              env=adaptive_env, timeout=args.timeout, check=True,
                              encoding="utf-8")
    assert extract_json(adaptive.stdout)["tuples"] == 4950
    assert "selected_workers=1 submitted_tasks=0 completed_rounds=0" in adaptive.stderr
    validate_exchange_phases(row)

    return 0


if __name__ == "__main__":
    sys.exit(main())
