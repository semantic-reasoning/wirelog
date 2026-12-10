"""Bind Main TSan artifacts to the authoritative Actions job attempts."""

import argparse
from datetime import datetime
import hashlib
from io import BytesIO
import json
import os
import platform
import shutil
import shlex
from pathlib import Path
import subprocess
import sys
from urllib.request import Request, urlopen
from zipfile import BadZipFile, ZipFile


def read(path):
    return path.read_text(encoding="utf-8")


def write_json(path, value):
    path.write_text(json.dumps(value, indent=2) + "\n", encoding="utf-8")


def command(*argv):
    return subprocess.check_output(argv, encoding="utf-8").strip()


def latest_jobs(jobs, names, sha, run, attempt):
    latest = {}
    seen = set()
    for job in sorted(jobs, key=lambda row: row["run_attempt"]):
        name = job["name"]
        if name not in names:
            continue
        version = job["run_attempt"]
        if str(job["run_id"]) != run or job["head_sha"] != sha or not 1 <= version <= attempt:
            raise ValueError(f"{name}: invalid Actions job provenance")
        if (name, version) in seen:
            raise ValueError(f"{name}: duplicate Actions job for attempt {version}")
        seen.add((name, version))
        previous = latest.get(name)
        # Actions can copy a completed check into the new attempt without
        # executing the job. The copied row is created *after* the old job
        # completed and has the old execution window and steps.
        completed = job.get("completed_at")
        if completed and datetime.fromisoformat(completed) < datetime.fromisoformat(job["created_at"]):
            fields = ("started_at", "completed_at", "conclusion", "steps")
            if previous and all(job[key] == previous[key] for key in fields):
                continue
            # Actions can finish evaluating a skipped job before publishing
            # its check row. Its start timestamp then matches creation.
            if not (job["status"] == "completed" and job["conclusion"] == "skipped"
                    and job["steps"] == [] and job["started_at"] == job["created_at"]):
                raise ValueError(f"{name}: copied Actions check has no matching execution")
        latest[name] = job
    return latest


def fingerprint(compiler):
    if compiler == "gcc":
        runtime = Path(command(compiler, "-print-file-name=libtsan.so"))
    else:
        # Debian and upstream Clang use different archive spellings.
        # Read the linker arguments selected by the compiler itself.
        driver = subprocess.run([compiler, "-###", "-fsanitize=thread", "-x", "c", os.devnull],
                                capture_output=True, encoding="utf-8", check=True)
        paths = [Path(arg) for arg in shlex.split(driver.stderr.splitlines()[-1])
                 if Path(arg).name.startswith("libclang_rt.tsan") and arg.endswith(".a")]
        if len(paths) != 1:
            raise ValueError("could not identify the Clang C TSan runtime archive")
        runtime = paths[0]
    with runtime.open("rb") as stream:
        runtime_hash = hashlib.file_digest(stream, "sha256").hexdigest()
    return {
        "runner": [os.environ.get(key) for key in ("ImageOS", "ImageVersion", "RUNNER_ARCH")],
        "os": platform.freedesktop_os_release().get("PRETTY_NAME"),
        "compiler": command(compiler, "--version"),
        "compiler_runtime_sha256": runtime_hash,
        "runtime": command("dpkg-query", "-W", "libc6", "libstdc++6"),
        "meson": command("meson", "--version"),
    }


def identity(args, attempt):
    return {"sha": args.sha, "run_id": args.run, "run_attempt": str(attempt),
            "compiler": args.compiler}


def build_metadata(args):
    directory = args.directory
    info = directory / "meson-info"
    host = json.loads(read(info / "intro-compilers.json"))["host"]["c"]
    if host["id"] != args.compiler:
        raise ValueError(f"configured compiler {host['id']} != {args.compiler}")
    options = {row["name"]: row["value"] for row in
               json.loads(read(info / "intro-buildoptions.json"))}
    expected = {"threads": "posix", "b_lundef": False, "optimization": "1",
                "debug": True, "tests": True, "examples": False}
    if options["b_sanitize"] not in ("thread", ["thread"]):
        raise ValueError("build does not have only ThreadSanitizer enabled")
    for key, value in expected.items():
        if options[key] != value:
            raise ValueError(f"unexpected Main TSan setting {key}={options[key]}")
    # Meson records a few absolute installation paths; compare only the
    # build configuration that determines which tests/binaries are produced.
    observed = {key: options[key] for key in (*expected, "b_sanitize", "mbedTLS", "b_ndebug")}
    return {"environment": fingerprint(args.compiler), "options": observed}


def build_identity(directory, args, attempt):
    manifest = json.loads(read(directory / "build.json"))
    if any(manifest.get(k) != v for k, v in identity(args, attempt).items()):
        raise ValueError("shared build provenance differs from the selected build job")
    return manifest


def prepare(args):
    args.artifact.mkdir(exist_ok=True)
    meta = build_metadata(args)
    meta.update(identity(args, args.attempt), workspace=os.environ["GITHUB_WORKSPACE"])
    write_json(args.artifact / "build.json", meta)
    full = command("meson", "test", "-C", str(args.directory), "--no-rebuild", "--list")
    if not full:
        raise ValueError("empty canonical Main TSan inventory")
    (args.artifact / "full.txt").write_text(full + "\n", encoding="utf-8")


def inspect(args):
    meta = build_identity(args.artifact, args, args.build_attempt)
    compatible = (meta["environment"] == fingerprint(args.compiler)
                  and meta["workspace"] == os.environ["GITHUB_WORKSPACE"])
    print("reuse" if compatible else "rebuild")


def verify_build(args):
    meta = json.loads(read(args.artifact / "build.json"))
    current = build_metadata(args)
    if meta["options"] != current["options"]:
        raise ValueError("restored/fallback build has different effective options")
    if args.mode == "reuse" and meta["environment"] != current["environment"]:
        raise ValueError("restored build provenance differs from the local environment")
    full = command("meson", "test", "-C", str(args.directory), "--no-rebuild", "--list")
    if full.splitlines() != read(args.artifact / "full.txt").splitlines():
        raise ValueError("restored/fallback inventory differs from the unsliced build")


def request(endpoint):
    root = os.environ.get("GITHUB_API_URL", "https://api.github.com")
    repo = os.environ["GITHUB_REPOSITORY"]
    req = Request(f"{root}/repos/{repo}/{endpoint}",
                  headers={"Accept": "application/vnd.github+json"})
    # Artifact downloads redirect to signed storage URLs. Authenticate the
    # Actions API request without forwarding the token to the redirect target.
    req.add_unredirected_header("Authorization", "Bearer " + os.environ["GH_TOKEN"])
    return urlopen(req, timeout=60)


def pages(endpoint, key):
    separator = "&" if "?" in endpoint else "?"
    for page in range(1, 101):
        with request(f"{endpoint}{separator}per_page=100&page={page}") as response:
            rows = json.load(response)[key]
        yield from rows
        if len(rows) < 100:
            return
    raise ValueError(f"too many Actions API pages for {endpoint}")


def jobs(args, names):
    ledger = pages(f"actions/runs/{args.run}/jobs?filter=all", "jobs")
    return latest_jobs(ledger, names, args.sha, args.run, args.attempt)


def download_evidence(args):
    prefixes = (f"main-tsan-inventory-{args.compiler}-",
                f"main-tsan-build-outcome-{args.compiler}-",
                f"main-tsan-evidence-{args.compiler}-")
    for artifact in pages(f"actions/runs/{args.run}/artifacts", "artifacts"):
        name = artifact["name"]
        if artifact["expired"] or not name.startswith(prefixes):
            continue
        directory = args.artifact / name
        if directory.parent != args.artifact or directory.name != name:
            raise ValueError(f"invalid evidence artifact name {name}")
        directory.mkdir(parents=True)
        try:
            with request(f"actions/artifacts/{int(artifact['id'])}/zip") as response:
                with ZipFile(BytesIO(response.read())) as archive:
                    for filename in ("build.json", "full.txt", "outcome.json", "manifest.json",
                                     "slice.txt", "results.jsonl", "build-attempt.txt"):
                        if filename in archive.namelist():
                            (directory / filename).write_bytes(archive.read(filename))
        except (OSError, BadZipFile) as error:
            print(f"cannot download {name}: {error}", file=sys.stderr)


def build_name(compiler):
    return f"TSan / ubuntu-26.04 / {compiler} / build"


def succeeded(job, step_name):
    return (job["conclusion"] == "success" and any(step["name"] == step_name
            and step["conclusion"] == "success" for step in job["steps"]))


def minutes(job, start, end):
    if not job.get(start) or not job.get(end):
        return None
    return (datetime.fromisoformat(job[end]) - datetime.fromisoformat(job[start])).total_seconds() / 60


def duration_text(duration):
    return "unavailable" if duration is None else f"{duration:.1f}"


def collect(args):
    build = build_name(args.compiler)
    names = [build] + [f"TSan / ubuntu-26.04 / {args.compiler} / shard {i} of {args.count}"
                       for i in range(1, args.count + 1)]
    ledger = jobs(args, names)
    lines = [f"## Main TSan {args.compiler} (run attempt {args.attempt})", "",
             "| Job | Attempt | Outcome | Queue min | Execution min |",
             "| --- | ---: | --- | ---: | ---: |"]
    problems = []
    elapsed = []
    if args.download:
        download_evidence(args)
    for index, name in enumerate(names):
        job = ledger.get(name)
        if not job or job["status"] != "completed":
            lines.append(f"| {name} | | Missing or incomplete | | |")
            problems.append(f"{name}: missing or incomplete job")
            continue
        if job["conclusion"] == "skipped":
            duration = queued = None
        else:
            duration = minutes(job, "started_at", "completed_at")
            queued = minutes(job, "created_at", "started_at")
        if duration is not None:
            elapsed.append(duration)
        lines.append(f"| {name} | {job['run_attempt']} | {job['conclusion']} | "
                     f"{duration_text(queued)} | {duration_text(duration)} |")
        attempt = job["run_attempt"]
        if index:
            folder = args.artifact / f"main-tsan-evidence-{args.compiler}-{index}-a{attempt}"
            expected = {"plan": "success", "test": "success", "verify": "success"}
        else:
            folder = args.artifact / f"main-tsan-build-outcome-{args.compiler}-a{attempt}"
            expected = dict(identity(args, attempt), compile="success", package="success", upload="success")
        try:
            outcome = json.loads(read(folder / "outcome.json"))
            if outcome != expected:
                problems.append(f"{name}: nonpassing raw outcomes {outcome}")
        except (OSError, ValueError) as error:
            problems.append(f"{name}: missing or unreadable outcome receipt ({error})")
        if not succeeded(job, "Upload shard evidence" if index else "Upload build evidence"):
            details = ", ".join(f"{s['name']}={s['conclusion']}" for s in job["steps"]
                                if s["conclusion"] in ("failure", "cancelled", "timed_out"))
            problems.append(f"{name}: {job['conclusion']} ({details or 'missing successful upload'})")
    totals = "Total" if len(elapsed) == len(names) else "Partial total"
    lines += ["", f"{totals} build and shard execution minutes: {sum(elapsed):.1f}.", "",
              "| Job | Step | Elapsed min |", "| --- | --- | ---: |"]
    measured_steps = {"Build with TSan", "Package the shared build tree", "Upload TSan build tree",
                      "Download the shared TSan build", "Restore the shared tree",
                      "Install Main TSan dependencies", "Fetch wrap sources for tests",
                      "Configure Main TSan", "Configure for a different runner environment", "Rebuild for a different runner environment",
                      "Test TSan shard", "Upload shard evidence"}
    for name, job in ledger.items():
        for step in job["steps"]:
            if step["name"] in measured_steps and step.get("started_at") and step.get("completed_at"):
                lines.append(f"| {name} | {step['name']} | "
                             f"{minutes(step, 'started_at', 'completed_at'):.1f} |")
    lines.append("")
    if len(elapsed) == len(names):
        slowest, fastest = max(elapsed[1:]), min(elapsed[1:])
        lines.append(f"Slowest shard: {slowest:.1f} min. Shard skew: {slowest-fastest:.1f} min.")
        if slowest > 240:
            lines.append("Shard exceeded the 240-minute measurement target. Rebalance from timings.")
    with args.summary.open("a", encoding="utf-8") as summary:
        summary.write("\n".join(lines) + "\n\n")
    if problems:
        raise ValueError("; ".join(problems))

    # Select by the authoritative ledger before reading any artifact. An old
    # success must never cover a newer job that failed before upload.
    args.directory.mkdir(exist_ok=True)
    build_attempt = ledger[build]["run_attempt"]
    inventory_prefix = f"main-tsan-inventory-{args.compiler}-a"
    canonical_dir = args.artifact / f"{inventory_prefix}{build_attempt}"
    canonical = read(canonical_dir / "full.txt")
    if not canonical.strip():
        raise ValueError("empty build inventory")
    build_manifest = build_identity(canonical_dir, args, build_attempt)
    for index, name in enumerate(names[1:], 1):
        attempt = ledger[name]["run_attempt"]
        folder = args.artifact / f"main-tsan-evidence-{args.compiler}-{index}-a{attempt}"
        manifest = json.loads(read(folder / "manifest.json"))
        if any(manifest.get(k) != v for k, v in identity(args, attempt).items()):
            raise ValueError(f"shard {index}: wrong evidence provenance")
        if manifest.get("no_suite") or read(folder / "full.txt") != canonical:
            raise ValueError(f"shard {index}: not the complete, ordered Main inventory")
        consumed_attempt = int(read(folder / "build-attempt.txt"))
        if not 1 <= consumed_attempt <= attempt:
            raise ValueError(f"shard {index}: invalid build attempt {consumed_attempt}")
        consumed = args.artifact / f"{inventory_prefix}{consumed_attempt}"
        prior = build_identity(consumed, args, consumed_attempt)
        if (any(prior[key] != build_manifest[key] for key in ("environment", "options"))
                or read(consumed / "full.txt") != canonical):
            raise ValueError(f"shard {index}: build configuration or inventory changed between attempts")
        selected = args.directory / f"shard-{index}"
        selected.mkdir()
        for filename in ("manifest.json", "full.txt", "slice.txt", "results.jsonl"):
            shutil.copyfile(folder / filename, selected / filename)
    subprocess.run([sys.executable, str(Path(__file__).with_name("check-test-shards.py")),
                    "aggregate", "--compiler", args.compiler, "--run-id", args.run,
                    "--run-attempt", str(args.attempt), "--sha", args.sha, "--count",
                    str(args.count), "--summary", str(args.summary), str(args.directory)],
                   check=True)


def resolve(args):
    name = build_name(args.compiler)
    build = jobs(args, [name]).get(name)
    if not build or not succeeded(build, "Upload TSan build tree"):
        raise ValueError("latest build did not successfully publish the shared tree")
    print(build["run_attempt"])


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    handlers = {"prepare": prepare, "inspect": inspect, "verify-build": verify_build,
                "collect": collect, "resolve": resolve}
    parser.add_argument("operation", choices=handlers)
    parser.add_argument("--compiler", required=True, choices=("gcc", "clang"))
    parser.add_argument("--sha", default=os.environ.get("GITHUB_SHA"), required="GITHUB_SHA" not in os.environ)
    parser.add_argument("--run", default=os.environ.get("GITHUB_RUN_ID"), required="GITHUB_RUN_ID" not in os.environ)
    parser.add_argument("--attempt", type=int, default=os.environ.get("GITHUB_RUN_ATTEMPT"),
                        required="GITHUB_RUN_ATTEMPT" not in os.environ)
    parser.add_argument("--build-attempt", type=int)
    parser.add_argument("--mode", choices=("reuse", "rebuild"), default="reuse")
    parser.add_argument("--download", action="store_true")
    parser.add_argument("--artifact", type=Path, default=Path("tsan-artifact"))
    parser.add_argument("--directory", type=Path, default=Path("builddir-tsan"))
    parser.add_argument("--count", type=int)
    parser.add_argument("--summary", type=Path)
    args = parser.parse_args()
    try:
        handlers[args.operation](args)
    except (ValueError, KeyError, OSError, subprocess.CalledProcessError) as error:
        print(f"Main TSan evidence: {error}", file=sys.stderr)
        if args.summary:
            with args.summary.open("a", encoding="utf-8") as summary:
                summary.write(f"**Coverage unverified**\n\n{error}\n")
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
