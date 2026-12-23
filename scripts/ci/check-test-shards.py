#!/usr/bin/env python3
"""Prove a sharded `meson test --slice K/N` lane ran every test exactly once.

Issue #2397 splits the Linux Clang PR suite into N jobs that each run
`meson test --slice K/N`.  Meson's slice is ``tests[K-1::N]`` over the same
filtered list that `meson test --list` prints, so the N slices partition the
default run by construction -- but only if every shard saw the same list and
actually executed its whole slice.  This script turns that into evidence that
fails closed:

  plan       before the suite: record the full list, this shard's slice and a
             manifest (shard, count, commit SHA, run attempt, Meson version).
             With ``--no-suite S`` (#2473) the full list is what
             ``meson test --no-suite S`` schedules; the plan also records
             every registration, the excluded tests and their normalised
             registrations (executable name, arguments, environment, working
             directory) for the check that they may be excluded.  With
             ``--exclude NAME`` (Tier 1 ASan's ``sbom_snapshot``) the same is
             recorded for the named tests; each name must match exactly one
             registered test.  Meson 1.12 applies both filters before
             ``--slice``, so the slice is taken over the scheduled list.
             With ``--lane L`` the manifest also records the lane, the
             configured ``b_sanitize``, host CPU family, C compiler id and
             version, and the runner name, environment and CPU count the
             workflow passes in.
  verify     after the suite: check that ``testlog.json`` names every assigned
             test exactly once and nothing else, and keep a trimmed
             ``results.jsonl`` (name/result/starttime/duration/returncode
             only; the raw log carries each test's full environment and
             output and is never copied into the evidence).
  aggregate  in the collecting job: require exactly shards 1..N for one SHA
             and count, identical non-empty duplicate-free full lists, each
             slice equal to ``full[K-1::N]``, pairwise-disjoint slices whose
             union is the full list, each shard's executed set equal to its
             slice, and no failing result.  With an exclusion, every shard
             must also record the same suites, registrations and excluded
             tests, and the excluded tests plus the full list must be exactly
             the registrations.  Prints a per-shard table and
             appends it to ``--summary`` when given.  With ``--lane`` the
             root holds one folder per shard and workflow attempt, named
             ``...-shard-K-aM``; the latest attempt of each shard is the
             evidence, and every shard must carry the same lane,
             sanitizer, host CPU family and compiler id.  Each shard's
             runner, CPU count and compiler version are listed, not
             compared, because one runner label can mix toolchains.  A
             shard whose earlier attempt failed or left no evidence folder
             is reported as "passed on re-run".

Exit status is 0 (proven), 1 (not proven) or 2 (usage error); there is no
skip outcome (77).
Every CI-provided value is an explicit argument -- the script reads no
GitHub environment variable -- so its selftest cannot leak into a real job.
"""

from __future__ import annotations

import argparse
from collections import Counter
import json
import re
import subprocess
import sys
from pathlib import Path

KEPT_FIELDS = ("name", "result", "starttime", "duration", "returncode")
PASSING_RESULTS = {"OK", "SKIP", "EXPECTEDFAIL"}


class NotProven(Exception):
    pass


def read_lines(path: Path) -> list[str]:
    try:
        text = path.read_text(encoding="utf-8")
    except OSError as exc:
        raise NotProven(f"cannot read {path}: {exc}") from exc
    return [line for line in text.splitlines() if line]


def write_lines(path: Path, lines: list[str]) -> None:
    path.write_text("".join(line + "\n" for line in lines), encoding="utf-8",
                    newline="")


def trim(row: dict) -> dict:
    return {key: row.get(key) for key in KEPT_FIELDS}


def read_jsonl(path: Path, label: str) -> list[dict]:
    try:
        text = path.read_text(encoding="utf-8")
    except OSError as exc:
        raise NotProven(f"cannot read {label} {path}: {exc}") from exc
    rows = []
    for number, line in enumerate(text.splitlines(), 1):
        if not line.strip():
            continue
        try:
            row = json.loads(line)
        except ValueError as exc:
            raise NotProven(f"{label} {path} line {number} is not JSON: {exc}") from exc
        if not isinstance(row, dict) or not isinstance(row.get("name"), str):
            raise NotProven(f"{label} {path} line {number} has no test name")
        rows.append(row)
    return rows


def check_count(shard: int, count: int) -> None:
    if count < 1 or not 1 <= shard <= count:
        raise NotProven(f"invalid shard {shard}/{count}")


def check_execution(label: str, assigned: list[str], executed: list[str]) -> None:
    seen: dict[str, int] = {}
    for name in executed:
        seen[name] = seen.get(name, 0) + 1
    problems = []
    twice = sorted(name for name, n in seen.items() if n > 1)
    if twice:
        problems.append(f"ran more than once: {twice}")
    extra = sorted(set(seen) - set(assigned))
    if extra:
        problems.append(f"ran tests not assigned to it: {extra}")
    missing = [name for name in assigned if name not in seen]
    if missing:
        problems.append(f"{len(missing)} assigned tests not executed: {missing[:20]}")
    if problems:
        raise NotProven(f"{label}: " + "; ".join(problems))


def run_meson(meson: list[str], args: list[str]) -> list[str]:
    proc = subprocess.run(meson + args, capture_output=True, text=True,
                          encoding="utf-8")
    if proc.returncode != 0:
        raise NotProven(f"{' '.join(meson + args)} exited {proc.returncode}: "
                        f"{proc.stderr.strip()}")
    return [line for line in proc.stdout.splitlines() if line.strip()]


def suites_of(name: str) -> list[str]:
    """Suites of a `meson test --list` name, "a+b - project:test"."""
    return name.split(" - ", 1)[0].split("+") if " - " in name else []


def build_roots(builddir: str) -> list[tuple[str, str]]:
    """Absolute build and source directories of a configured build, longest
    first, with the placeholders that replace them in registrations."""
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

def normalise_registration(entry: dict, roots: list[tuple[str, str]]) -> dict:
    """The fields of a registration that decide what its process runs, with
    the checkout and build locations replaced so two jobs compare equal."""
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


def excluded_registrations(meson: list[str], builddir: str,
                           excluded: list[str]) -> list[dict]:
    proc = subprocess.run(meson + ["introspect", "--tests", builddir],
                          capture_output=True, text=True, encoding="utf-8")
    if proc.returncode != 0:
        raise NotProven(f"meson introspect --tests exited {proc.returncode}: "
                        f"{proc.stderr.strip()}")
    try:
        entries = json.loads(proc.stdout)
    except ValueError as exc:
        raise NotProven(f"meson introspect --tests is not JSON: {exc}") from exc
    roots = build_roots(builddir)
    by_key: dict[str, list[dict]] = {}
    for entry in entries:
        row = normalise_registration(entry, roots)
        by_key.setdefault(row["name"], []).append(row)
    rows = []
    for name in excluded:
        key = name.split(" - ", 1)[-1]
        found = by_key.get(key, [])
        if len(found) != 1:
            raise NotProven(f"excluded test {name} has {len(found)} registrations")
        rows.append(found[0])
    return rows


def canonical_name(name: str) -> str:
    """Canonical project:test identifier from a `meson test --list` line."""
    return name.split(" - ", 1)[-1]


def named_by(line: str, name: str) -> bool:
    """Whether `meson test --exclude name` names this `--list` line.  Meson
    takes "project:test", or a bare "test" for the main project; a bare name
    is matched against every project here, which can only reject more."""
    canonical = canonical_name(line)
    return name in (canonical, canonical.split(":", 1)[-1])


def filter_flags(no_suite: list[str], exclude: list[str]) -> str:
    return " ".join([f"--no-suite {s}" for s in no_suite] +
                    [f"--exclude {n}" for n in exclude])


def unexplained_exclusions(excluded: list[str], no_suite: list[str],
                           exclude: list[str]) -> list[str]:
    return [line for line in excluded
            if not set(suites_of(line)) & set(no_suite)
            and not any(named_by(line, name) for name in exclude)]


# Every shard of a lane must agree on these.  The compiler version is only
# recorded: the runner pool behind one label mixes toolchain releases.
IDENTITY_KEYS = ("lane", "sanitizer", "cpu_family", "compiler")
RECORDED_KEYS = ("compiler_version", "runner_name", "runner_environment", "nproc")


def read_intro(builddir: str, name: str):
    path = Path(builddir) / "meson-info" / name
    return json.loads(path.read_text(encoding="utf-8"))


def lane_identity(builddir: str) -> dict:
    try:
        compiler = read_intro(builddir, "intro-compilers.json")["host"]["c"]
        options = {o["name"]: o["value"]
                   for o in read_intro(builddir, "intro-buildoptions.json")}
        sanitize = options["b_sanitize"]
        cpu_family = read_intro(builddir, "intro-machines.json")["host"]["cpu_family"]
        identity = {"compiler": compiler["id"], "compiler_version": compiler["version"],
                    "cpu_family": cpu_family,
                    "sanitizer": ",".join(sanitize) if isinstance(sanitize, list) else sanitize}
    except (OSError, ValueError, KeyError, TypeError) as exc:
        raise NotProven(f"cannot read the lane identity from meson-info: {exc}") from exc
    if not all(isinstance(v, str) and v for v in identity.values()):
        raise NotProven(f"incomplete lane identity in meson-info: {identity}")
    return identity


def cmd_plan(args: argparse.Namespace) -> None:
    check_count(args.shard, args.count)
    meson = args.meson or ["meson"]
    version = run_meson(meson, ["--version"])
    base = ["test", "-C", str(args.builddir), "--no-rebuild", "--list"]
    registered = run_meson(meson, base)
    if len(set(registered)) != len(registered):
        raise NotProven("duplicate lines in registered test list")
    if len({canonical_name(n) for n in registered}) != len(registered):
        raise NotProven("duplicate canonical test names in registered test list")
    no_suite = args.no_suite or []
    exclude = args.exclude or []
    for suite in no_suite:
        base += ["--no-suite", suite]
    for name in exclude:
        base += ["--exclude", name]
    for name in exclude:
        matches = [line for line in registered if named_by(line, name)]
        if len(matches) != 1:
            raise NotProven(f"--exclude {name} matches {len(matches)} registered tests")
    filtered = bool(no_suite or exclude)
    full = run_meson(meson, base) if filtered else registered
    if filtered:
        scheduled = set(full)
        excluded = [name for name in registered if name not in scheduled]
        if no_suite and not any(set(suites_of(name)) & set(no_suite) for name in excluded):
            raise NotProven(f"--no-suite {' '.join(no_suite)} excludes no test")
        if unexplained_exclusions(excluded, no_suite, exclude) or \
                [n for n in registered if n in scheduled] != full:
            if not exclude:
                raise NotProven("meson --no-suite excluded a test outside the named suites "
                                "or reordered the remaining ones")
            raise NotProven(f"meson {filter_flags(no_suite, exclude)} excluded a test other "
                            "than the named ones or reordered the remaining ones")
        missing = [name for name in exclude
                   if not any(named_by(line, name) for line in excluded)]
        if missing:
            raise NotProven(f"meson did not exclude {missing}")
    if args.count > len(full):
        raise NotProven(f"shard count {args.count} exceeds the {len(full)} "
                        "scheduled tests")
    assigned = run_meson(meson, base + ["--slice", f"{args.shard}/{args.count}"])
    if assigned != full[args.shard - 1::args.count]:
        raise NotProven("meson --slice no longer selects full[K-1::N]; the "
                        "coverage proof does not hold for this Meson")
    out = Path(args.out)
    manifest = {"shard": args.shard, "count": args.count, "sha": args.sha,
                "run_attempt": args.run_attempt,
                "meson_version": version[0] if version else "",
                "full_tests": len(full), "slice_tests": len(assigned)}
    if no_suite:
        manifest.update(no_suite=no_suite)
    if exclude:
        manifest.update(exclude=exclude)
    if filtered:
        manifest.update(registered_tests=len(registered), excluded_tests=len(excluded))
    if args.compiler:
        info = Path(args.builddir) / "meson-info" / "intro-compilers.json"
        try:
            configured = json.loads(info.read_text(encoding="utf-8"))["host"]["c"]["id"]
        except (OSError, ValueError, KeyError, TypeError) as exc:
            raise NotProven(f"cannot identify configured C compiler: {exc}") from exc
        if configured != args.compiler:
            raise NotProven(f"configured compiler {configured!r} != {args.compiler!r}")
        manifest.update(compiler=configured, run_id=args.run_id)
    if args.lane:
        manifest.update(lane=args.lane, **lane_identity(str(args.builddir)),
                        runner_name=args.runner_name,
                        runner_environment=args.runner_environment,
                        nproc=int(args.nproc))
    out.mkdir(parents=True, exist_ok=True)
    write_lines(out / "full.txt", full)
    write_lines(out / "slice.txt", assigned)
    if filtered:
        write_lines(out / "registered.txt", registered)
        write_lines(out / "excluded.txt", excluded)
        rows = excluded_registrations(meson, str(args.builddir), excluded)
        (out / "excluded-registrations.json").write_text(
            json.dumps(rows, indent=2) + "\n", encoding="utf-8")
    (out / "manifest.json").write_text(json.dumps(manifest, indent=2) + "\n",
                                       encoding="utf-8")
    print(f"check-test-shards: shard {args.shard}/{args.count}: "
          f"{len(assigned)} of {len(full)} tests (meson {manifest['meson_version']})")
    if filtered:
        print(f"check-test-shards: {len(excluded)} of {len(registered)} registered "
              f"tests excluded by {filter_flags(no_suite, exclude)}")


def cmd_verify(args: argparse.Namespace) -> None:
    out = Path(args.evidence)
    assigned = read_lines(out / "slice.txt")
    rows = read_jsonl(Path(args.testlog), "testlog")
    # Keep what was measured even when the proof fails: a partial log after a
    # step timeout is the diagnostic the collecting job and humans need.
    write_lines(out / "results.jsonl", [json.dumps(trim(r)) for r in rows])
    check_execution("shard", assigned, [r["name"] for r in rows])
    print(f"check-test-shards: executed exactly the {len(assigned)} assigned tests")


def load_shard(directory: Path) -> dict:
    try:
        manifest = json.loads((directory / "manifest.json").read_text(encoding="utf-8"))
    except (OSError, ValueError) as exc:
        raise NotProven(f"{directory}: unreadable manifest.json: {exc}") from exc
    shard = manifest.get("shard")
    if not isinstance(shard, int):
        raise NotProven(f"{directory}: manifest has no integer shard")
    suffix = re.search(r"-(\d+)$", directory.name)
    if suffix and int(suffix[1]) != shard:
        raise NotProven(f"folder {directory.name} holds manifest of shard {shard}")
    exclusion = None
    if manifest.get("no_suite") or manifest.get("exclude"):
        try:
            registrations = json.loads((directory / "excluded-registrations.json")
                                       .read_text(encoding="utf-8"))
        except (OSError, ValueError) as exc:
            raise NotProven(f"{directory}: unreadable excluded-registrations.json: {exc}") from exc
        exclusion = {"no_suite": manifest.get("no_suite") or [],
                     "exclude": manifest.get("exclude") or [],
                     "registered": read_lines(directory / "registered.txt"),
                     "excluded": read_lines(directory / "excluded.txt"),
                     "registrations": registrations}
    return {"dir": directory, "manifest": manifest, "shard": shard,
            "exclusion": exclusion,
            "full": read_lines(directory / "full.txt"),
            "slice": read_lines(directory / "slice.txt"),
            "results": read_jsonl(directory / "results.jsonl", "results.jsonl")}


ATTEMPT_FOLDER = re.compile(r"-shard-(\d+)-a(\d+)$")
STEPS = ("build", "plan", "test", "verify")


def read_outcome(directory: Path) -> dict:
    try:
        outcome = json.loads((directory / "outcome.json").read_text(encoding="utf-8"))
    except (OSError, ValueError) as exc:
        raise NotProven(f"{directory.name}: unreadable outcome.json: {exc}") from exc
    if not isinstance(outcome, dict):
        raise NotProven(f"{directory.name}: outcome.json is not an object")
    return outcome


def attempt_problem(shard: dict) -> str:
    """Why one attempt of a shard did not pass, or "" when it passed."""
    problems = [f"step {step} concluded {shard['outcome'][step]}" for step in STEPS
                if shard["outcome"].get(step) not in (None, "success")]
    try:
        check_execution("attempt", shard["slice"], [r["name"] for r in shard["results"]])
    except NotProven as exc:
        problems.append(str(exc))
    bad = sorted(f"{r['name']}={r.get('result')}" for r in shard["results"]
                 if r.get("result") not in PASSING_RESULTS)
    if bad:
        problems.append(f"failing results {bad[:5]}")
    return ", ".join(problems)


def load_lane(root: Path, args: argparse.Namespace) -> tuple[list[dict], list[str]]:
    """Pick the latest attempt of each shard from attempt-qualified folders;
    return the selected shards and a line for each shard that passed only on
    a re-run."""
    attempts: dict[int, dict[int, Path]] = {}
    for directory in sorted(root.iterdir()):
        match = ATTEMPT_FOLDER.search(directory.name)
        if not directory.is_dir() or not match:
            raise NotProven(f"{directory.name}: not a shard evidence folder")
        shard, attempt = int(match[1]), int(match[2])
        if not 1 <= attempt <= int(args.run_attempt):
            raise NotProven(f"{directory.name}: attempt {attempt} is outside "
                            f"1..{args.run_attempt}")
        if attempt in attempts.setdefault(shard, {}):
            raise NotProven(f"duplicate evidence for shard {shard} attempt {attempt}")
        attempts[shard][attempt] = directory
    indices = sorted(attempts)
    if indices != list(range(1, args.count + 1)):
        raise NotProven(f"expected shards 1..{args.count}, found {indices}")
    selected, reruns = [], []
    for shard in indices:
        # An attempt below the latest with no folder at all uploaded
        # nothing, e.g. a job the runner pool never acquired.
        earlier = [f"attempt {attempt} left no evidence"
                   for attempt in range(1, max(attempts[shard]))
                   if attempt not in attempts[shard]]
        for attempt in sorted(attempts[shard]):
            directory = attempts[shard][attempt]
            latest = attempt == max(attempts[shard])
            if not (directory / "manifest.json").exists():
                if latest:
                    raise NotProven(f"shard {shard}: latest attempt {attempt} has no shard evidence")
                earlier.append(f"attempt {attempt} failed: no shard evidence")
                continue
            try:
                loaded = load_shard(directory)
                loaded["outcome"] = read_outcome(directory)
                manifest = loaded["manifest"]
                if (loaded["shard"], str(manifest.get("run_attempt"))) != (shard, str(attempt)):
                    raise NotProven(f"{directory.name} holds the manifest of shard "
                                    f"{loaded['shard']} attempt {manifest.get('run_attempt')}")
            except NotProven as exc:
                if latest:
                    raise
                earlier.append(f"attempt {attempt} failed: {exc}")
                continue
            if latest:
                loaded["attempt"] = attempt
                selected.append(loaded)
            else:
                problem = attempt_problem(loaded)
                if problem:
                    earlier.append(f"attempt {attempt} failed: {problem}")
        if earlier:
            reruns.append(f"shard {shard} ({'; '.join(earlier)}; "
                          f"attempt {max(attempts[shard])} passed)")
    return selected, reruns


def cmd_aggregate(args: argparse.Namespace) -> None:
    root = Path(args.root)
    if args.count < 1:
        raise NotProven(f"invalid shard count {args.count}")
    reruns: list[str] = []
    if args.lane:
        loaded, reruns = load_lane(root, args)
    else:
        dirs = sorted(p.parent for p in root.glob("*/manifest.json"))
        if args.compiler and any(p.is_dir() and p not in dirs for p in root.glob("*")):
            raise NotProven("shard evidence directory has no manifest")
        loaded = [load_shard(d) for d in dirs]
    indices = sorted(s["shard"] for s in loaded)
    if indices != list(range(1, args.count + 1)):
        raise NotProven(f"expected shards 1..{args.count}, found {indices}")
    loaded.sort(key=lambda s: s["shard"])
    full = loaded[0]["full"]
    if not full:
        raise NotProven("empty full test list")
    if len(set(full)) != len(full):
        raise NotProven("duplicate names in the full test list")
    exclusion = loaded[0]["exclusion"]
    if exclusion:
        registered, excluded = exclusion["registered"], exclusion["excluded"]
        suites = " ".join(exclusion["no_suite"])
        flags = filter_flags(exclusion["no_suite"], exclusion["exclude"])
        both = sorted(set(full) & set(excluded))
        if both:
            raise NotProven(f"tests both scheduled and excluded: {both[:20]}")
        if sorted(full + excluded) != sorted(registered):
            raise NotProven("registrations are not the scheduled list plus the excluded tests")
        outside = unexplained_exclusions(excluded, exclusion["no_suite"], exclusion["exclude"])
        if outside and not exclusion["exclude"]:
            raise NotProven(f"excluded tests outside --no-suite {suites}: {outside[:20]}")
        if outside:
            raise NotProven(f"excluded tests not named by {flags}: {outside[:20]}")
        for name in exclusion["exclude"]:
            matches = [line for line in registered if named_by(line, name)]
            if len(matches) != 1 or matches[0] not in excluded:
                raise NotProven(f"--exclude {name} does not name exactly one excluded test")
        if len(set(registered)) != len(registered):
            raise NotProven("duplicate lines in registered test list")
        if len({canonical_name(n) for n in registered}) != len(registered):
            raise NotProven("duplicate canonical test names in registered test list")
    union: list[str] = []
    for s in loaded:
        label = f"shard {s['shard']}"
        other = s["exclusion"]
        if bool(other) != bool(exclusion):
            raise NotProven(f"{label}: manifest no_suite differs from shard 1")
        if exclusion:
            for key, what in (("no_suite", "manifest no_suite"), ("exclude", "manifest exclude"),
                              ("registered", "registered list"),
                              ("excluded", "excluded list"), ("registrations", "registrations")):
                if other[key] != exclusion[key]:
                    raise NotProven(f"{label}: {what} differs from shard 1")
        manifest = s["manifest"]
        if manifest.get("count") != args.count:
            raise NotProven(f"{label}: manifest count {manifest.get('count')} != {args.count}")
        if manifest.get("sha") != args.sha:
            raise NotProven(f"{label}: manifest sha {manifest.get('sha')} != {args.sha}")
        if args.lane:
            for key in IDENTITY_KEYS + RECORDED_KEYS:
                if manifest.get(key) in (None, ""):
                    raise NotProven(f"{label}: manifest has no {key}")
            if manifest["lane"] != args.lane:
                raise NotProven(f"{label}: lane {manifest['lane']!r} != {args.lane!r}")
            for key in IDENTITY_KEYS:
                if manifest[key] != loaded[0]["manifest"].get(key):
                    raise NotProven(f"{label}: {key} {manifest[key]!r} differs from shard 1's "
                                    f"{loaded[0]['manifest'].get(key)!r}")
            if (manifest.get("exclude") or []) != (args.exclude or []):
                raise NotProven(f"{label}: manifest exclude {manifest.get('exclude') or []} "
                                f"!= {args.exclude or []}")
            for step in STEPS:
                result = s["outcome"].get(step)
                if result is not None and result != "success":
                    raise NotProven(f"{label}: step {step} concluded {result}")
        if args.compiler:
            if manifest.get("compiler") != args.compiler or manifest.get("run_id") != args.run_id:
                raise NotProven(f"{label}: wrong compiler or workflow run")
            attempt = str(manifest.get("run_attempt", ""))
            if not attempt.isdecimal() or not 1 <= int(attempt) <= int(args.run_attempt):
                raise NotProven(f"{label}: invalid workflow run attempt {attempt!r}")
        if s["full"] != full:
            raise NotProven(f"{label}: full test list differs from shard 1")
        if s["slice"] != full[s["shard"] - 1::args.count]:
            raise NotProven(f"{label}: slice is not full[{s['shard'] - 1}::{args.count}]")
        if manifest.get("full_tests") != len(full):
            raise NotProven(f"{label}: manifest full_tests {manifest.get('full_tests')} != {len(full)}")
        if manifest.get("slice_tests") != len(s["slice"]):
            raise NotProven(f"{label}: manifest slice_tests {manifest.get('slice_tests')} != {len(s['slice'])}")
        if exclusion:
            if manifest.get("registered_tests") != len(exclusion["registered"]):
                raise NotProven(
                    f"{label}: manifest registered_tests {manifest.get('registered_tests')} "
                    f"!= {len(exclusion['registered'])}")
            if manifest.get("excluded_tests") != len(exclusion["excluded"]):
                raise NotProven(
                    f"{label}: manifest excluded_tests {manifest.get('excluded_tests')} "
                    f"!= {len(exclusion['excluded'])}")
        check_execution(label, s["slice"], [r["name"] for r in s["results"]])
        bad = sorted(f"{r['name']}={r.get('result')}" for r in s["results"]
                     if r.get("result") not in PASSING_RESULTS)
        if bad:
            raise NotProven(f"{label}: failing results {bad}")
        union.extend(s["slice"])
    # Implied by shards 1..N each holding full[K-1::N]; stated directly so the
    # claim this script exists to prove is also the last thing it checks.
    if len(union) != len(set(union)) or sorted(union) != sorted(full):
        raise NotProven("slices are not a disjoint cover of the full test list")

    results = Counter(r["result"] for s in loaded for r in s["results"])
    if args.lane:
        first = loaded[0]["manifest"]
        title = (f"{args.lane} shards ({first['sanitizer']}, {first['compiler']}, "
                 f"{first['cpu_family']}): {len(full)} scheduled "
                 f"tests in {args.count} shards, {results['OK']} OK, {results['SKIP']} SKIP, "
                 f"{results['EXPECTEDFAIL']} EXPECTEDFAIL.")
        column = "recorded"
    elif args.compiler:
        title = (f"TSan ({args.compiler}) shards: {len(full)} scheduled tests in {args.count} shards, "
                 f"{results['OK']} OK, {results['SKIP']} SKIP, {results['EXPECTEDFAIL']} EXPECTEDFAIL.")
        column = "recorded"
    else:
        title = f"Linux Clang shards: {len(full)} tests in {args.count} shards, each executed exactly once."
        column = "executed"
    if exclusion:
        n = len(exclusion["excluded"])
        title += (f" {n} registered test{'s' if n != 1 else ''} excluded by "
                  f"{filter_flags(exclusion['no_suite'], exclusion['exclude'])}.")
    if args.lane:
        lines = [title, "", "| shard | attempt | runner | environment | nproc | compiler | "
                 f"assigned | {column} | summed test s | elapsed s |",
                 "| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |"]
    else:
        lines = [title, "", f"| shard | assigned | {column} | summed test s | elapsed s |",
                 "| --- | --- | --- | --- | --- |"]
    for s in loaded:
        rows = s["results"]
        summed = sum(float(r.get("duration") or 0) for r in rows)
        starts = [float(r["starttime"]) for r in rows if r.get("starttime") is not None]
        ends = [float(r["starttime"]) + float(r.get("duration") or 0)
                for r in rows if r.get("starttime") is not None]
        elapsed = max(ends) - min(starts) if starts else 0.0
        runner = ""
        if args.lane:
            m = s["manifest"]
            runner = (f"{s['attempt']} | {m['runner_name']} | {m['runner_environment']} | "
                      f"{m['nproc']} | {m['compiler']} {m['compiler_version']} | ")
        lines.append(f"| {s['shard']} | {runner}{len(s['slice'])} | {len(rows)} | "
                     f"{summed:.0f} | {elapsed:.0f} |")
    if args.lane:
        lines += ["", "Passed on re-run: " + ("; ".join(reruns) if reruns else "none") + "."]
    report = "\n".join(lines) + "\n"
    print(report, end="")
    if args.summary:
        with open(args.summary, "a", encoding="utf-8") as handle:
            handle.write(report)


def main(argv: list[str]) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    sub = parser.add_subparsers(dest="command", required=True)
    plan = sub.add_parser("plan")
    plan.add_argument("--builddir", required=True)
    plan.add_argument("--shard", type=int, required=True)
    plan.add_argument("--count", type=int, required=True)
    plan.add_argument("--sha", required=True)
    plan.add_argument("--run-attempt", default="")
    plan.add_argument("--out", required=True)
    plan.add_argument("--no-suite", action="append",
                      help="leave this suite out of the planned list (repeat)")
    plan.add_argument("--runner-name", help="runner.name of the job (with --lane)")
    plan.add_argument("--runner-environment",
                      help="runner.environment of the job (with --lane)")
    plan.add_argument("--nproc", help="CPU count of the runner (with --lane)")
    plan.add_argument("--meson", action="append",
                      help="meson command token (repeat; default: meson)")
    verify = sub.add_parser("verify")
    verify.add_argument("--evidence", required=True)
    verify.add_argument("--testlog", required=True)
    aggregate = sub.add_parser("aggregate")
    aggregate.add_argument("--count", type=int, required=True)
    aggregate.add_argument("--sha", required=True)
    aggregate.add_argument("--summary")
    aggregate.add_argument("--run-attempt", default="")
    for command in (plan, aggregate):
        command.add_argument("--compiler", choices=("gcc", "clang"),
                             help="require evidence for this runtime TSan compiler "
                                  "(Meson's id; Apple Clang is clang)")
        command.add_argument("--run-id", help="workflow run that produced the evidence")
        command.add_argument("--lane", help="sanitizer lane label; requires --compiler")
        command.add_argument("--exclude", action="append",
                             help="leave this test out of the planned list (repeat)")
    aggregate.add_argument("root")
    args = parser.parse_args(argv)
    try:
        if args.command in ("plan", "aggregate"):
            if bool(args.compiler) != bool(args.run_id):
                raise NotProven("--compiler and --run-id must be supplied together")
            if args.compiler and (not args.run_id.isdecimal() or not args.run_attempt.isdecimal()
                                  or int(args.run_id) < 1 or int(args.run_attempt) < 1):
                raise NotProven("TSan requires a positive workflow run ID and attempt")
            if args.lane and not args.compiler:
                raise NotProven("--lane requires --compiler and --run-id")
        if args.command == "aggregate" and args.exclude and not args.lane:
            raise NotProven("aggregate --exclude requires --lane")
        if args.command == "plan" and args.lane:
            if not args.runner_name or not args.runner_environment:
                raise NotProven("--lane requires --runner-name and --runner-environment")
            if not (args.nproc or "").isdecimal() or int(args.nproc) < 1:
                raise NotProven(f"--lane requires a positive --nproc, not {args.nproc!r}")
        {"plan": cmd_plan, "verify": cmd_verify,
         "aggregate": cmd_aggregate}[args.command](args)
    except NotProven as exc:
        print(f"check-test-shards: FAIL: {exc}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
