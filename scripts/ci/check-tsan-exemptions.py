#!/usr/bin/env python3
"""Prove that the tests the PR TSan lanes skip create no thread (#2473).

The PR ThreadSanitizer lanes run ``meson test --no-suite tsan-pr-exempt``.
A data race needs two threads, so a test that never creates one gains no race
detection from TSan.  This script turns "never creates one" into evidence
from the plain build, which still runs every exempt test:

  wrap    a ``meson test --wrapper``: run the test under
          ``strace -f -e trace=clone,clone3,fork,vfork`` and record its
          argv, exit status, trace, and SHA-256 hashes of process environment
          values (``env_sha256``) in local $WL_TSAN_EXEMPT_PROBE_DIR
          ($RUNNER_TEMP, never uploaded as a workflow artifact).
  prove   fail unless
          - the suite is non-empty, canonical test names are unique, and no
            two probed registrations share the same ``(cmd, env)`` signature
            (shared-``cmd`` variants are matched by distinguishing
            non-``LD_LIBRARY_PATH`` ``env_sha256`` hashes, keeping unset
            distinct from ``""`` and failing closed on ambient leakage);
          - ``--allow-missing-suite`` does not overlap the exempt suite, any
            exempt test, or the control registration;
          - every test in the suite was probed once with matching declared
            environment, exited 0, has a trace that records its own exit, and
            no traced process in it (the test or any child) called ``clone``
            or ``clone3`` with ``CLONE_THREAD``;
          - the threaded control registration, which is outside the suite,
            was probed once through the same wrapper with matching declared
            environment, exited 0, and did create a thread (a probe that
            cannot see threads proves nothing);
          then write a ``wirelog-tsan-exemption-proof/2`` proof file carrying
          the suite, commit, workflow run, ``allow_missing_suites``, the
          plain-build canonical ``catalog`` (minus allowed missing suites),
          and the normalised registrations of the exempt tests.  A failed
          prove leaves no proof file.
  match   fail unless the proof uses ``wirelog-tsan-exemption-proof/2`` and
          belongs to this commit and workflow run, and each TSan lane's shard
          evidence, from the same commit and run, excluded the proof's suite,
          recorded exactly its registrations, and recorded a valid duplicate-
          free ``registered.txt`` whose canonical test names are a superset
          of the proof's plain-build ``catalog`` (preventing silent TSan-only
          test omissions).

What this proves is bounded: the exempt tests created no thread in the plain
build's configuration and environment.  Exit status is 0 (proven), 1 (not
proven) or 2 (usage error).
"""

from __future__ import annotations

import argparse
import hashlib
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


def sha256_str(value: str) -> str:
    return hashlib.sha256(value.encode("utf-8", "surrogateescape")).hexdigest()


def entry_suites(entry: dict) -> set[str]:
    return {s.split(":", 1)[1] for s in entry.get("suite") or [] if ":" in s}


def valid_env_sha256(record: dict) -> dict[str, str] | None:
    env_sha = record.get("env_sha256")
    if not isinstance(env_sha, dict):
        return None
    if not all(isinstance(k, str) and isinstance(v, str) for k, v in env_sha.items()):
        return None
    return env_sha


def check_declared_env(entry: dict, record: dict, label: str) -> str | None:
    env_sha = record["env_sha256"]
    for key, value in sorted((entry.get("env") or {}).items()):
        if key == "LD_LIBRARY_PATH":
            continue
        if not isinstance(value, str) or env_sha.get(key) != sha256_str(value):
            return f"{label} probe environment mismatch for {key}"
    return None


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
    # $WL_TSAN_EXEMPT_PROBE_DIR lives only under local $RUNNER_TEMP and is never
    # uploaded as a workflow artifact; store SHA-256 hashes of env values so
    # prove can distinguish shared-cmd env variants without persisting raw values.
    env_sha256 = {k: sha256_str(v) for k, v in os.environ.items()}
    record = {"argv": command, "returncode": proc.returncode,
              "trace": trace.name, "env_sha256": env_sha256}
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


PROOF_FORMAT = "wirelog-tsan-exemption-proof/2"


def cmd_prove(args: argparse.Namespace) -> None:
    out = Path(args.out)
    out.unlink(missing_ok=True)  # a failed run must not leave an older proof
    builddir = build_roots(args.builddir)
    entries = load_json(Path(args.introspect), "introspection")
    if not isinstance(entries, list):
        raise NotProven("introspection is not a JSON list")
    suite = args.suite
    allow_missing_suites = set(args.allow_missing_suite or [])
    if any(not s for s in allow_missing_suites):
        raise NotProven("empty suite name in --allow-missing-suite")
    if suite in allow_missing_suites:
        raise NotProven(f"--allow-missing-suite must not include exempt suite {suite}")

    keyed: dict[str, dict] = {}
    for entry in entries:
        name = normalise(entry, builddir)["name"]
        if name in keyed:
            raise NotProven(f"duplicate canonical test name in introspection: {name}")
        keyed[name] = entry

    exempt = [e for e in entries if suite in entry_suites(e)]
    if not exempt:
        raise NotProven(f"no test is in suite {suite}")
    control = keyed.get(args.control)
    if control is None:
        raise NotProven(f"control {args.control} is not registered")
    if control in exempt:
        raise NotProven(f"control {args.control} is in suite {suite}")
    for entry in exempt:
        overlap = sorted(entry_suites(entry) & allow_missing_suites)
        if overlap:
            name = normalise(entry, builddir)["name"]
            raise NotProven(
                f"exempt test {name} carries --allow-missing-suite {overlap}")
    control_overlap = sorted(entry_suites(control) & allow_missing_suites)
    if control_overlap:
        raise NotProven(
            f"control {args.control} carries --allow-missing-suite {control_overlap}")
    catalog = sorted(
        normalise(e, builddir)["name"] for e in entries
        if not (entry_suites(e) & allow_missing_suites))
    # Defensive invariant guard: non-empty exempt tests cannot overlap allow_missing_suites.
    if not catalog:
        raise NotProven("plain build catalog is empty after --allow-missing-suite")

    probe = Path(args.probe)
    records = [load_json(p, "probe record") for p in sorted(probe.glob("*.json"))]
    by_argv: dict[tuple, list[dict]] = {}
    for record in records:
        if not isinstance(record, dict) or valid_env_sha256(record) is None:
            raise NotProven("probe record is missing a valid env_sha256 map")
        by_argv.setdefault(tuple(record.get("argv") or []), []).append(record)

    groups: dict[tuple, list[dict]] = {}
    for entry in exempt + [control]:
        groups.setdefault(tuple(entry["cmd"]), []).append(entry)

    matched_records: dict[str, list[dict]] = {}
    for cmd, group in groups.items():
        cand = by_argv.get(cmd, [])
        if len(group) == 1:
            entry = group[0]
            matched_records[normalise(entry, builddir)["name"]] = cand
            continue
        distinguishing_keys = sorted({
            k for e in group for k in (e.get("env") or {}) if k != "LD_LIBRARY_PATH"
        })
        by_sig: dict[tuple, list[dict]] = {}
        for record in cand:
            env_sha = record["env_sha256"]
            rec_sig = tuple((k, env_sha.get(k)) for k in distinguishing_keys)
            by_sig.setdefault(rec_sig, []).append(record)
        sigs_seen: set[tuple] = set()
        for entry in group:
            e_env = entry.get("env") or {}
            sig_parts = []
            for k in distinguishing_keys:
                if k in e_env:
                    if not isinstance(e_env[k], str):
                        name = normalise(entry, builddir)["name"]
                        raise NotProven(
                            f"registration {name} has non-string env value for {k}")
                    sig_parts.append((k, sha256_str(e_env[k])))
                else:
                    sig_parts.append((k, None))
            entry_sig = tuple(sig_parts)
            if entry_sig in sigs_seen:
                raise NotProven(
                    "two probed registrations share a command line and environment")
            sigs_seen.add(entry_sig)
            matched_records[normalise(entry, builddir)["name"]] = by_sig.get(entry_sig, [])

    problems = []
    for entry in exempt:
        name = normalise(entry, builddir)["name"]
        found = matched_records[name]
        if len(found) != 1:
            problems.append(f"{name} was not probed" if not found
                            else f"{name} was probed {len(found)} times")
            continue
        record = found[0]
        env_problem = check_declared_env(entry, record, name)
        if env_problem:
            problems.append(env_problem)
            continue
        if record.get("returncode") != 0:
            problems.append(f"{name} exited {record.get('returncode')}")
            continue
        try:
            if created_thread(read_trace(probe, record, name)):
                problems.append(f"{name} created a thread; remove it from suite {suite}")
        except NotProven as exc:
            problems.append(str(exc))

    control_name = normalise(control, builddir)["name"]
    found = matched_records[control_name]
    if len(found) != 1:
        problems.append(f"control {args.control} was not probed" if not found else
                        f"control {args.control} was not probed exactly once")
    else:
        record = found[0]
        env_problem = check_declared_env(control, record, f"control {args.control}")
        if env_problem:
            problems.append(env_problem)
        elif record.get("returncode") != 0:
            problems.append(f"control {args.control} exited {record.get('returncode')}")
        else:
            try:
                if not created_thread(read_trace(probe, record, f"control {args.control}")):
                    problems.append(f"control {args.control} created no thread; the probe cannot "
                                    "see threads")
            except NotProven as exc:
                problems.append(str(exc))
    if problems:
        raise NotProven("; ".join(problems))

    proof = {"format": PROOF_FORMAT, "result": "proven", "suite": suite,
             "control": args.control, "sha": args.sha, "run_id": args.run_id,
             "run_attempt": args.run_attempt, "tests": len(exempt),
             "allow_missing_suites": sorted(allow_missing_suites),
             "catalog_tests": len(catalog), "catalog": catalog,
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
    allow_missing = proof.get("allow_missing_suites")
    if not isinstance(allow_missing, list) \
            or not all(isinstance(s, str) and s for s in allow_missing) \
            or suite in allow_missing:
        raise NotProven("exemption proof has invalid allow_missing_suites")
    catalog = proof.get("catalog")
    if not isinstance(catalog, list) or not catalog \
            or not all(isinstance(name, str) and name for name in catalog) \
            or catalog != sorted(set(catalog)) \
            or len(catalog) != proof.get("catalog_tests"):
        raise NotProven("exemption proof has invalid catalog")
    catalog_set = set(catalog)
    expected_names = {r["name"] for r in expected
                      if isinstance(r, dict) and isinstance(r.get("name"), str)}
    if len(expected_names) != len(expected) or not expected_names <= catalog_set:
        raise NotProven("exemption proof registrations are not contained in its catalog")
    if proof.get("control") not in catalog_set:
        raise NotProven("exemption proof control is not contained in its catalog")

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
        if not isinstance(rows, list) or not all(isinstance(r, dict) for r in rows) or \
                sorted(rows, key=lambda r: str(r.get("name", ""))) != expected:
            problems.append(f"{compiler} TSan excluded registrations differ from the "
                            "plain build's suite")
            continue
        try:
            reg_text = (directory / "registered.txt").read_text(encoding="utf-8")
        except OSError as exc:
            problems.append(f"cannot read {compiler} TSan registered list: {exc}")
            continue
        registered_lines = [line for line in reg_text.splitlines() if line]
        if manifest.get("registered_tests") != len(registered_lines):
            problems.append(
                f"{compiler} TSan registered_tests count "
                f"{manifest.get('registered_tests')!r} != {len(registered_lines)}")
            continue
        tsan_names = [line.split(" - ", 1)[-1] for line in registered_lines]
        if len(set(tsan_names)) != len(tsan_names):
            problems.append(
                f"{compiler} TSan registered.txt contains duplicate canonical test names")
            continue
        missing = sorted(catalog_set - set(tsan_names))
        if missing:
            problems.append(
                f"{compiler} TSan lane omitted {len(missing)} catalog test(s): "
                f"{missing[:20]}")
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
    prove.add_argument("--allow-missing-suite", action="append", default=[],
                       help="suite allowed to be absent from TSan catalog (repeat)")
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
