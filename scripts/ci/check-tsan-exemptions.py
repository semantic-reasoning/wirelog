#!/usr/bin/env python3
"""Prove that the tests the PR TSan lanes skip create no thread (#2473).

The PR ThreadSanitizer lanes run ``meson test --no-suite tsan-pr-exempt``.
A data race needs two threads, so a test that never creates one gains no race
detection from TSan.  This script turns "never creates one" into evidence
from the plain build, which still runs every exempt test:

  wrap    a ``meson test --wrapper``: run the test under
          ``strace -f -e trace=clone,clone3,fork,vfork`` and record its
          argv, exit status and trace in $WL_TSAN_EXEMPT_PROBE_DIR.
  prove   fail unless
          - the suite is non-empty and no two of its tests share a command
            line (a probe record must name exactly one registration);
          - every test in the suite was probed, exited 0, has a trace that
            records its own exit, and no traced process in it, the test or
            any child, called clone or clone3 with CLONE_THREAD;
          - the threaded control registration, which is outside the suite,
            was probed through the same wrapper and did create a thread (a
            probe that cannot see threads proves nothing);
          then write a proof file: the suite, the commit, the workflow run
          and the normalised registrations (executable name, arguments,
          environment, working directory) of its tests.  A failed prove
          leaves no proof file.
  match   fail unless the proof belongs to this commit and workflow run, and
          each TSan lane's shard evidence, from the same commit and run,
          excluded the proof's suite and recorded exactly its registrations,
          so the tests the lane skipped are the tests that were probed.

What this proves is bounded: the exempt tests created no thread in the plain
build's configuration and environment.  Exit status is 0 (proven), 1 (not
proven) or 2 (usage error).
"""

from __future__ import annotations

import argparse
import json
import os
import signal
import subprocess
import sys
import uuid
from pathlib import Path

PROBE_ENV = "WL_TSAN_EXEMPT_PROBE_DIR"


class NotProven(Exception):
    pass


def cmd_wrap(args: argparse.Namespace) -> int:
    directory = os.environ.get(PROBE_ENV)
    if not directory:
        print(f"check-tsan-exemptions: wrap needs {PROBE_ENV}", file=sys.stderr)
        return 2
    command = args.command[1:] if args.command[:1] == ["--"] else args.command
    if not command:
        print("check-tsan-exemptions: wrap needs a command", file=sys.stderr)
        return 2
    probe = Path(directory)
    probe.mkdir(parents=True, exist_ok=True)
    stem = uuid.uuid4().hex
    trace = probe / f"{stem}.trace.txt"
    strace = args.strace or ["strace"]
    proc = subprocess.run(strace + ["-f", "-q", "--seccomp-bpf",
                                    "-e", "trace=clone,clone3,fork,vfork",
                                    "-e", "signal=none", "-o", str(trace),
                                    "--", *command])
    record = {"argv": command, "returncode": proc.returncode, "trace": trace.name}
    (probe / f"{stem}.json").write_text(json.dumps(record), encoding="utf-8")
    if proc.returncode < 0 and hasattr(signal, "SIGKILL"):
        # strace re-raises the test's fatal signal; do the same, so meson
        # reports "killed by signal N" rather than an exit status.  SIGKILL
        # and SIGSTOP cannot be reset and need no reset.
        try:
            signal.signal(-proc.returncode, signal.SIG_DFL)
        except (OSError, ValueError):
            pass
        os.kill(os.getpid(), -proc.returncode)
    return proc.returncode


def build_roots(builddir: str) -> list[tuple[str, str]]:
    """Same as check-test-shards.py: build and source roots, longest first."""
    roots = [(str(Path(builddir).resolve()), "@BUILD@")]
    info_path = Path(builddir) / "meson-info" / "meson-info.json"
    if info_path.exists():
        try:
            info = json.loads(info_path.read_text(encoding="utf-8"))
            roots.append((str(Path(info["directories"]["source"]).resolve()), "@SOURCE@"))
        except (OSError, ValueError, KeyError, TypeError) as exc:
            raise NotProven(f"cannot read the source directory from {info_path}: {exc}") from exc
    return sorted(roots, key=lambda root: -len(root[0]))


def library_path(key: str, value):
    """Meson writes the build directories of the project's shared libraries
    into LD_LIBRARY_PATH in an order that differs between configurations.
    Order decides only which of two same-named libraries loads; this tree
    builds no two with one name, so the sorted list identifies the same
    libraries."""
    if key == "LD_LIBRARY_PATH" and isinstance(value, str):
        return ":".join(sorted(value.split(":")))
    return value

def normalise(entry: dict, roots: list[tuple[str, str]]) -> dict:
    """Same normal form as check-test-shards.py records for a TSan shard."""
    def norm(value):
        if isinstance(value, str):
            for path, placeholder in roots:
                value = value.replace(path, placeholder)
        return value
    cmd = entry.get("cmd") or [""]
    project = (entry.get("suite") or [":"])[0].split(":")[0]
    return {"name": f"{project}:{entry.get('name')}",
            "exe": Path(cmd[0]).name, "args": [norm(a) for a in cmd[1:]],
            "env": {k: library_path(k, norm(v))
                    for k, v in sorted((entry.get("env") or {}).items())},
            "workdir": norm(entry.get("workdir")), "protocol": entry.get("protocol")}


def load_json(path: Path, label: str):
    try:
        return json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError) as exc:
        raise NotProven(f"cannot read {label} {path}: {exc}") from exc


def read_trace(probe: Path, record: dict, label: str) -> list[str]:
    try:
        lines = (probe / record["trace"]).read_text(encoding="utf-8").splitlines()
    except (OSError, KeyError, TypeError) as exc:
        raise NotProven(f"{label}: unreadable trace: {exc}") from exc
    # strace writes "+++ exited with N +++" for every traced process that
    # exits normally (with -e signal=none, a signal death writes nothing,
    # and the returncode check rejects it).
    if not any("+++ exited with" in line for line in lines):
        raise NotProven(f"{label}: trace has no exit record; the probe did not run")
    return lines


def created_thread(lines: list[str]) -> bool:
    return any(("clone(" in line or "clone3(" in line) and "CLONE_THREAD" in line
               for line in lines)


PROOF_FORMAT = "wirelog-tsan-exemption-proof/1"


def cmd_prove(args: argparse.Namespace) -> None:
    out = Path(args.out)
    out.unlink(missing_ok=True)  # a failed run must not leave an older proof
    builddir = build_roots(args.builddir)
    entries = load_json(Path(args.introspect), "introspection")
    suite = args.suite
    keyed = {normalise(e, builddir)["name"]: e for e in entries}
    exempt = [e for e in entries
              if any(s.split(":", 1)[-1] == suite for s in e.get("suite") or [])]
    if not exempt:
        raise NotProven(f"no test is in suite {suite}")
    control = keyed.get(args.control)
    if control is None:
        raise NotProven(f"control {args.control} is not registered")
    if control in exempt:
        raise NotProven(f"control {args.control} is in suite {suite}")

    probe = Path(args.probe)
    records = [load_json(p, "probe record") for p in sorted(probe.glob("*.json"))]
    by_argv: dict[tuple, list[dict]] = {}
    for record in records:
        by_argv.setdefault(tuple(record.get("argv") or []), []).append(record)
    commands = [tuple(e["cmd"]) for e in exempt + [control]]
    if len(set(commands)) != len(commands):
        raise NotProven("two probed registrations share a command line")

    problems = []
    for entry in exempt:
        name = normalise(entry, builddir)["name"]
        found = by_argv.get(tuple(entry["cmd"]), [])
        if len(found) != 1:
            problems.append(f"{name} was not probed" if not found
                            else f"{name} was probed {len(found)} times")
            continue
        record = found[0]
        if record.get("returncode") != 0:
            problems.append(f"{name} exited {record.get('returncode')}")
            continue
        try:
            if created_thread(read_trace(probe, record, name)):
                problems.append(f"{name} created a thread; remove it from suite {suite}")
        except NotProven as exc:
            problems.append(str(exc))
    found = by_argv.get(tuple(control["cmd"]), [])
    if len(found) != 1:
        problems.append(f"control {args.control} was not probed" if not found else
                        f"control {args.control} was not probed exactly once")
    elif not created_thread(read_trace(probe, found[0], f"control {args.control}")):
        problems.append(f"control {args.control} created no thread; the probe cannot "
                        "see threads")
    if problems:
        raise NotProven("; ".join(problems))

    proof = {"format": PROOF_FORMAT, "result": "proven", "suite": suite,
             "control": args.control, "sha": args.sha, "run_id": args.run_id,
             "run_attempt": args.run_attempt, "tests": len(exempt),
             "registrations": sorted((normalise(e, builddir) for e in exempt),
                                     key=lambda r: r["name"])}
    out.parent.mkdir(parents=True, exist_ok=True)
    partial = out.with_name(out.name + ".partial")
    partial.write_text(json.dumps(proof, indent=1, sort_keys=True) + "\n", encoding="utf-8")
    partial.replace(out)
    print(f"check-tsan-exemptions: {len(exempt)} tests in suite {suite} created no thread; "
          f"control {args.control} did; proof written to {out}")


def cmd_match(args: argparse.Namespace) -> None:
    try:
        proof = json.loads(Path(args.proof).read_text(encoding="utf-8"))
    except (OSError, ValueError) as exc:
        raise NotProven(f"no exemption proof: Build / ubuntu-26.04 / gcc did not prove "
                        f"the exemption ({exc})") from exc
    if not isinstance(proof, dict) or proof.get("format") != PROOF_FORMAT:
        raise NotProven(f"exemption proof is not {PROOF_FORMAT}")
    if proof.get("result") != "proven":
        raise NotProven("exemption proof does not record a proven result")
    if proof.get("sha") != args.sha or proof.get("run_id") != args.run_id:
        raise NotProven("exemption proof belongs to another commit or workflow run")
    attempt = str(proof.get("run_attempt", ""))
    if not attempt.isdecimal() or not 1 <= int(attempt) <= int(args.run_attempt):
        raise NotProven(f"exemption proof has an invalid run attempt {attempt!r}")
    suite = proof.get("suite")
    expected = proof.get("registrations")
    if not suite or not isinstance(expected, list) or not expected \
            or len(expected) != proof.get("tests"):
        raise NotProven("exemption proof records no suite or registrations")

    problems, lanes = [], []
    for directory in args.evidence or []:
        directory = Path(directory)
        manifest = load_json(directory / "manifest.json", "TSan manifest")
        compiler = manifest.get("compiler", directory.name)
        if compiler in lanes:
            problems.append(f"{compiler} TSan evidence given twice")
            continue
        lanes.append(compiler)
        if manifest.get("sha") != args.sha or manifest.get("run_id") != args.run_id:
            problems.append(f"{compiler} TSan evidence belongs to another commit or "
                            "workflow run")
            continue
        if suite not in (manifest.get("no_suite") or []):
            problems.append(f"{compiler} TSan lane did not exclude suite {suite}")
            continue
        rows = load_json(directory / "excluded-registrations.json",
                         "TSan excluded registrations")
        if not isinstance(rows, list) or \
                sorted(rows, key=lambda r: str(r.get("name", ""))) != expected:
            problems.append(f"{compiler} TSan excluded registrations differ from the "
                            "plain build's suite")
    if not lanes:
        problems.append("no TSan lane evidence given")
    if problems:
        raise NotProven("; ".join(problems))
    print(f"check-tsan-exemptions: the TSan lanes ({', '.join(lanes)}) excluded exactly "
          f"the {len(expected)} tests of suite {suite} that the plain build proved "
          "thread-free")


def main(argv: list[str]) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    sub = parser.add_subparsers(dest="mode", required=True)
    wrap = sub.add_parser("wrap")
    wrap.add_argument("--strace", action="append",
                      help="strace command token (repeat; default: strace)")
    wrap.add_argument("command", nargs=argparse.REMAINDER)
    prove = sub.add_parser("prove")
    prove.add_argument("--introspect", required=True,
                       help="`meson introspect --tests` output of the plain build")
    prove.add_argument("--builddir", required=True)
    prove.add_argument("--probe", required=True)
    prove.add_argument("--suite", required=True)
    prove.add_argument("--control", required=True,
                       help="project:name of a registration that creates a thread")
    prove.add_argument("--out", required=True, help="proof file to write")
    match = sub.add_parser("match")
    match.add_argument("--proof", required=True)
    match.add_argument("--evidence", action="append",
                       help="a TSan lane's shard evidence directory (repeat per lane)")
    for mode in (prove, match):
        mode.add_argument("--sha", required=True)
        mode.add_argument("--run-id", required=True)
        mode.add_argument("--run-attempt", required=True)
    args = parser.parse_args(argv)
    if args.mode == "wrap":
        return cmd_wrap(args)
    try:
        cmd_prove(args) if args.mode == "prove" else cmd_match(args)
    except NotProven as exc:
        print(f"check-tsan-exemptions: FAIL: {exc}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
