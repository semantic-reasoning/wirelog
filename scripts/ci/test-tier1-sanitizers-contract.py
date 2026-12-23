#!/usr/bin/env python3
"""Pin the sharded shape of the release Tier 1 sanitizer workflow.

release-tag.yml calls .github/workflows/tier1-sanitizers.yml, which runs
each sanitizer lane as N shard jobs of `meson test --slice K/N` and a
`coverage` job that proves, per lane, that the slices covered the whole
suite (scripts/ci/check-test-shards.py).  A lane whose shard list, slice
denominator, planner count and aggregate count drift apart would silently
drop tests, so this contract reads the workflow text and requires:

  - the lane set, each lane's runner, compiler and shard list 1..N, and the
    same N in `--slice K/N`, `plan --count` and `aggregate`;
  - the timeout multiplier and process cap of each shard job, the whole
    suite (no `--no-suite`, no exclusion beyond ASan's `sbom_snapshot`);
  - fail-fast off, no job-level `if:` on shard jobs, and no
    `continue-on-error` anywhere in the workflow;
  - `coverage` needs every shard job, runs unless cancelled, aggregates every
    lane and fails on any shard job result other than success, and its
    aggregate step's only `exit` is its last line, `exit "$status"`;
  - evidence bound to `inputs.expected_sha` and tools taken from a second
    checkout of `github.workflow_sha`;
  - the job and step budgets: job <= 350 minutes, and setup reserve + build
    step + test step + upload reserve within the job.

Like test-tsan-timeout-policy.py this is a structural check over literal
text, not a YAML parser, so the abi suite needs no third-party module.
"""

from pathlib import Path
import re
import unittest

ROOT = Path(__file__).resolve().parents[2]
WORKFLOW = ROOT / ".github/workflows/tier1-sanitizers.yml"
RELEASE = ROOT / ".github/workflows/release-tag.yml"

# Minutes outside the build and test steps: checkouts, packages and Meson
# before the build, then verify, outcome and upload after the test step.
SETUP_RESERVE = 15
UPLOAD_RESERVE = 10
JOB_CAP = 350

# lane: (job, runs-on, matrix cc, Meson compiler id, shard count)
LANES = {
    "asan-x64-gcc": ("asan-ubsan", "ubuntu-26.04", "gcc", "gcc", 3),
    "asan-x64-clang": ("asan-ubsan", "ubuntu-26.04", "clang", "clang", 4),
    "asan-arm64-gcc": ("asan-ubsan", "ubuntu-24.04-arm", "gcc", "gcc", 2),
    "asan-macos-apple-clang": ("asan-ubsan", "macos-latest", "clang", "clang", 2),
    "tsan-x64-gcc": ("tsan-linux", "ubuntu-26.04", "gcc", "gcc", 14),
    "tsan-x64-clang": ("tsan-linux", "ubuntu-26.04", "clang", "clang", 10),
    "tsan-arm64-gcc": ("tsan-linux", "ubuntu-24.04-arm", "gcc", "gcc", 10),
    "tsan-macos-apple-clang": ("tsan-macos", "macos-latest", "clang", "clang", 10),
}
MACOS_PROCESSES = "${{ steps.procs.outputs.count }}"
# job: (build dir, test command, build step minutes, test step minutes)
JOBS = {
    "asan-ubsan": ("builddir-san",
                   "meson test -C builddir-san --timeout-multiplier 2 --exclude sbom_snapshot "
                   "--slice ${{ matrix.shard }}/${{ matrix.count }} --print-errorlogs "
                   "--num-processes " + MACOS_PROCESSES,
                   110, 215),
    "tsan-linux": ("builddir-tsan",
                   "meson test -C builddir-tsan --timeout-multiplier 16 --no-rebuild "
                   "--slice ${{ matrix.shard }}/${{ matrix.count }} --print-errorlogs --num-processes 4",
                   30, 295),
    "tsan-macos": ("builddir-tsan",
                   "meson test -C builddir-tsan --timeout-multiplier 16 --no-rebuild "
                   "--slice ${{ matrix.shard }}/10 --print-errorlogs --num-processes "
                   + MACOS_PROCESSES,
                   30, 295),
}
# The release SBOM gate already runs the Syft scan that sbom_snapshot repeats.
EXCLUDE = {"asan-ubsan": ["sbom_snapshot"]}
# Linux shards run four Meson processes; macOS min(4, CPUs).
PROCESS_CAP = {
    "asan-ubsan": ("count=4\n"
                   "          if [ \"$RUNNER_OS\" = macOS ]; then\n"
                   "            count=$(getconf _NPROCESSORS_ONLN)\n"
                   "            if [ \"$count\" -gt 4 ]; then count=4; fi\n"
                   "          fi\n"),
    "tsan-macos": ("count=$(getconf _NPROCESSORS_ONLN)\n"
                   "          if [ \"$count\" -gt 4 ]; then count=4; fi\n"),
}
TOOLS = "python3 workflow-tools/scripts/ci/check-test-shards.py"
ARTIFACT = "tier1-${{ matrix.lane }}-shard-${{ matrix.shard }}-a${{ github.run_attempt }}"


def jobs(text: str) -> dict:
    body = text.split("\njobs:\n", 1)[1]
    found = re.findall(r"^  ([\w-]+):\n(.*?)(?=^  [\w-]+:\n|\Z)", body, re.M | re.S)
    names = [name for name, _ in found]
    assert len(names) == len(set(names)), f"duplicate job ids: {names}"
    return dict(found)


def flow(value: str):
    """A YAML flow list `[a, b]` or mapping `{k: v, ...}` of plain scalars."""
    value = value.strip()
    inner = [part.strip() for part in value[1:-1].split(",") if part.strip()]
    if value.startswith("["):
        return inner
    assert value.startswith("{"), value
    return dict(part.split(": ", 1) for part in inner)


def combinations(block: str) -> list:
    """Matrix combinations: the lane x shard product extended by include
    entries, or the include entries alone, as Actions expands them."""
    matrix = re.search(r"^      matrix:\n((?:^        .*\n)+)", block, re.M)
    assert matrix, "shard job has no matrix"
    text = matrix[1]
    axes = {key: flow(value) for key, value in
            re.findall(r"^        (\w+): (\[.*\])$", text, re.M)}
    include = [flow(v) for v in re.findall(r"^          - (\{.*\})$", text, re.M)]
    assert set(axes) <= {"lane", "shard"}, f"unexpected matrix axes {sorted(axes)}"
    if not axes:
        return include
    rows = [{"lane": lane, "shard": shard}
            for lane in axes["lane"] for shard in axes["shard"]]
    for row in rows:
        for extra in include:
            if extra.get("lane") == row["lane"]:
                row.update(extra)
    assert all(extra["lane"] in axes["lane"] for extra in include), \
        "include names a lane outside the lane axis"
    return rows


def steps(block: str) -> list:
    return re.findall(r"^      - (name: .*?)(?=^      - |\Z)", block, re.M | re.S)


def step(block: str, name: str) -> str:
    """The named step's text without comment lines (a comment above the next
    step belongs to this one's text)."""
    found = [s for s in steps(block) if s.startswith(f"name: {name}\n")]
    assert len(found) == 1, f"expected one step named {name!r}, found {len(found)}"
    return "".join(line for line in found[0].splitlines(keepends=True)
                   if not line.lstrip().startswith("#"))


def minutes(text: str, indent: int) -> int:
    found = re.findall(rf"^{' ' * indent}timeout-minutes: (\d+)$", text, re.M)
    assert len(found) == 1, f"expected one timeout-minutes at indent {indent}: {found}"
    return int(found[0])


def folded(text: str) -> str:
    return " ".join(text.split())


def validate_shard_job(job: str, block: str, lanes: dict) -> None:
    builddir, command, build_minutes, test_minutes = JOBS[job]
    validate_tools(job, block)
    job_minutes = minutes(block, 4)
    assert job_minutes <= JOB_CAP, f"{job}: job budget {job_minutes} > {JOB_CAP}"
    assert SETUP_RESERVE + build_minutes + test_minutes + UPLOAD_RESERVE <= job_minutes, \
        f"{job}: setup, build, test and upload budgets exceed the job's {job_minutes}"
    assert re.search(r"^    strategy:\n      fail-fast: false\n", block, re.M), \
        f"{job}: shard jobs must not fail fast"
    assert "continue-on-error" not in block, f"{job}: continue-on-error hides a failed shard"
    assert not re.search(r"^    if:", block, re.M), f"{job}: a job-level if: can skip shards"

    runner = re.findall(r"^    runs-on: (.*)$", block, re.M)
    assert len(runner) == 1, f"{job}: expected one runs-on"
    runner = runner[0]
    rows = combinations(block)
    by_lane: dict = {}
    for row in rows:
        by_lane.setdefault(row["lane"], []).append(row)
    assert set(by_lane) == set(lanes), f"{job}: lanes {sorted(by_lane)} != {sorted(lanes)}"
    for lane, (_, runs_on, cc, _, count) in lanes.items():
        shards = sorted(int(r["shard"]) for r in by_lane[lane])
        assert shards == list(range(1, count + 1)), \
            f"{job}: {lane} shards {shards} are not 1..{count}"
        for row in by_lane[lane]:
            assert row.get("cc") == cc, f"{job}: {lane} compiler {row.get('cc')} != {cc}"
            os_name = row.get("os") if runner == "${{ matrix.os }}" else runner
            assert os_name == runs_on, f"{job}: {lane} runs on {os_name} != {runs_on}"
            if "count" in row:
                assert int(row["count"]) == count, f"{job}: {lane} matrix count != {count}"

    # The slice denominator and the plan count are literal for a job whose
    # lanes share one count, else the matrix count checked above.
    counts = {lanes[lane][4] for lane in lanes}
    denominator = str(counts.pop()) if len(counts) == 1 else "${{ matrix.count }}"
    if denominator == "${{ matrix.count }}":
        assert all("count" in row for row in rows), \
            f"{job}: every matrix row must carry the count its slice divides by"
    assert denominator in command, f"{job}: expected test command has no /{denominator}"

    test = step(block, f"Test {'TSan' if job.startswith('tsan') else 'ASan/UBSan'} shard")
    run = re.findall(r"^        run: (meson test .*)$", test, re.M)
    assert run == [command], f"{job}: test command {run} != {command!r}"
    assert minutes(test, 8) == test_minutes, f"{job}: test step budget != {test_minutes}"
    assert not re.search(r"^        if:", test, re.M), f"{job}: the test step may not be skipped"
    assert "--no-suite" not in run[0], f"{job}: the whole suite must run"
    assert re.findall(r"--exclude (\S+)", run[0]) == EXCLUDE.get(job, []), \
        f"{job}: only {EXCLUDE.get(job, [])} may be excluded"
    assert f"/{denominator} " in run[0], f"{job}: Tier 1 must slice by its lane's count"

    if job in PROCESS_CAP:
        cap = step(block, "Cap test processes")
        assert "        id: procs\n" in cap and PROCESS_CAP[job] + \
            '          echo "count=$count" >> "$GITHUB_OUTPUT"\n' in cap, \
            f"{job}: test processes must be 4 on Linux and min(4, CPUs) on macOS"

    build = step(block, f"Build {'TSan' if job.startswith('tsan') else 'ASan/UBSan'}")
    assert minutes(build, 8) == build_minutes, f"{job}: build step budget != {build_minutes}"
    reserve = step(block, "Reserve the test budget")
    assert f"$(( {SETUP_RESERVE + build_minutes} * 60 ))" in reserve, \
        f"{job}: the test budget reserve must be setup plus build"

    plan = folded(step(block, f"Plan {'TSan' if job.startswith('tsan') else 'ASan/UBSan'} shard"))
    want = (f"{TOOLS} plan --builddir {builddir} --shard ${{{{ matrix.shard }}}} "
            f"--count {denominator} --sha \"$EXPECTED_SHA\" --lane ${{{{ matrix.lane }}}} "
            "--compiler ${{ matrix.cc }} --run-id \"$GITHUB_RUN_ID\" "
            "--run-attempt \"$GITHUB_RUN_ATTEMPT\" --runner-name \"$RUNNER_NAME\" "
            "--runner-environment \"$RUNNER_ENVIRONMENT\" "
            "--nproc \"$(getconf _NPROCESSORS_ONLN)\"")
    assert want in plan, f"{job}: plan must bind lane, count, SHA, run and runner"
    assert "EXPECTED_SHA: ${{ inputs.expected_sha }}" in plan, \
        f"{job}: evidence must bind inputs.expected_sha"
    exclude = " ".join(f"--exclude {name}" for name in EXCLUDE.get(job, []))
    assert plan.endswith(f"{exclude + ' ' if exclude else ''}--out shard-evidence"), \
        f"{job}: plan must record the test step's exclusions exactly"

    verify = folded(step(block, "Verify shard coverage"))
    assert f"{TOOLS} verify --evidence shard-evidence --testlog " \
           f"{builddir}/meson-logs/testlog.json" in verify, f"{job}: verify the testlog"
    assert re.findall(r"^        if: (.*)$", step(block, "Verify shard coverage"), re.M) == \
        ["${{ always() && steps.plan.outcome == 'success' }}"], \
        f"{job}: verify must run after a failed test step"
    upload = step(block, "Upload shard evidence")
    assert f"name: {ARTIFACT}\n" in upload and "if: ${{ always() }}" in upload, \
        f"{job}: evidence must upload under its attempt-qualified name"

    checkout = step(block, "Checkout exact tag commit")
    assert "ref: ${{ inputs.ref }}" in checkout, f"{job}: tests run from inputs.ref"
    identity = step(block, "Verify checkout identity")
    assert "EXPECTED_SHA: ${{ inputs.expected_sha }}" in identity and \
        'test "$actual_sha" = "$EXPECTED_SHA"' in identity, f"{job}: verify the checkout"


def validate_tools(job: str, block: str) -> None:
    tools = step(block, "Checkout workflow tools")
    for line in ("ref: ${{ github.workflow_sha }}", "path: workflow-tools",
                 "persist-credentials: false"):
        assert line in tools, f"{job}: workflow tools checkout lacks {line!r}"
    assert "./.github/actions/setup-meson" not in block, \
        f"{job}: setup-meson must come from the workflow's own commit"
    for use in re.findall(r"^\s+uses: (\./\S+)$", block, re.M):
        assert use.startswith("./workflow-tools/"), f"{job}: local action {use} from inputs.ref"
    for call in re.findall(r"\S*check-test-shards\.py", block):
        assert call == "workflow-tools/scripts/ci/check-test-shards.py", \
            f"{job}: {call} is not the workflow's own checker"


def validate_coverage(block: str, shard_jobs: list) -> None:
    needs = re.findall(r"^    needs: \[(.*)\]$", block, re.M)
    assert len(needs) == 1 and sorted(n.strip() for n in needs[0].split(",")) == \
        sorted(shard_jobs), f"coverage must need exactly {sorted(shard_jobs)}"
    assert re.findall(r"^    if: (.*)$", block, re.M) == ["${{ !cancelled() }}"], \
        "coverage must run unless cancelled"
    assert minutes(block, 4) == 20, "coverage budget must be 20 minutes"
    validate_tools("coverage", block)
    download = step(block, "Download shard evidence")
    assert "uses: actions/download-artifact@" in download and "pattern: tier1-*" in download, \
        "coverage must download every lane's evidence from this run"
    assert "run-id" not in download and "github-token" not in download, \
        "coverage downloads same-run artifacts only"
    aggregate = step(block, "Aggregate every lane and require every shard job")
    assert "if: ${{ !cancelled() }}" in aggregate, \
        "aggregation must run after a failed download so the summary is complete"
    assert "EXPECTED_SHA: ${{ inputs.expected_sha }}" in aggregate
    assert '--sha "$EXPECTED_SHA"' in aggregate and \
        '--run-attempt "$GITHUB_RUN_ATTEMPT"' in aggregate and \
        '--summary "$GITHUB_STEP_SUMMARY"' in aggregate, \
        "aggregate must bind the SHA, run attempt and summary"
    calls = re.findall(r"^          aggregate (\S+) (\d+) (\S+)(.*)$", aggregate, re.M)
    want = sorted((lane, str(spec[4]), spec[3],
                   " ".join(f"--exclude {n}" for n in EXCLUDE.get(spec[0], [])))
                  for lane, spec in LANES.items())
    got = sorted((lane, n, compiler, rest.strip()) for lane, n, compiler, rest in calls)
    assert got == want, f"coverage aggregates {got}, expected {want}"
    for job in shard_jobs:
        variable = re.findall(rf"^          (\w+): \$\{{\{{ needs\.{re.escape(job)}\.result \}}\}}$",
                              aggregate, re.M)
        assert len(variable) == 1 and f'"{job}=${variable[0]}"' in aggregate, \
            f"coverage must check {job}'s result"
    assert 'if [ "${job#*=}" != success ]; then' in aggregate and \
        'exit "$status"' in aggregate, "coverage must fail on a job result other than success"
    # Aggregation must not stop at the first failing lane.
    assert '"lanes/$lane" || status=1' in aggregate and "set -e" not in aggregate, \
        "aggregation must not stop at the first failing lane"
    # The step's only exit is its last line, after the job-result loop, so
    # nothing can end it successfully before every lane and job is judged.
    script = [line.strip() for line in aggregate.splitlines() if line.strip()]
    exits = [line for line in script if re.search(r"(^|[;&|{(\s])exit\b", line)]
    assert exits == ['exit "$status"'] and script[-1] == 'exit "$status"', \
        f"coverage must end with its only exit, exit \"$status\"; found {exits}"


def validate(text: str, release: str) -> None:
    assert "workflow_dispatch" not in text, "Tier 1 is called by release-tag.yml only"
    assert "continue-on-error" not in text, \
        "no job or step may continue on error: a soft failure reads as a pass"
    assert "github.sha" not in text, "evidence binds inputs.expected_sha, not github.sha"
    assert re.findall(r"^ *permissions:.*$", text, re.M) == ["permissions:"] and \
        "\npermissions:\n  contents: read\n\n" in text, "permissions stay contents: read"
    found = jobs(text)
    shard_jobs = sorted({spec[0] for spec in LANES.values()})
    for job in shard_jobs:
        assert job in found, f"missing shard job {job}"
        validate_shard_job(job, found[job],
                           {lane: spec for lane, spec in LANES.items() if spec[0] == job})
    assert "coverage" in found, "missing coverage job"
    validate_coverage(found["coverage"], shard_jobs)

    caller = re.search(r"^  sanitizers:\n(.*?)(?=^  [\w-]+:\n)", release, re.M | re.S)
    assert caller and "uses: ./.github/workflows/tier1-sanitizers.yml" in caller[1], \
        "release-tag.yml must call the Tier 1 workflow"
    assert "contents: read" in caller[1], "the caller grants contents: read only"
    gate = re.search(r"^  release-verification:\n(.*?)(?=^  [\w-]+:\n)", release, re.M | re.S)
    needs = re.findall(r"^    needs: \[(.*)\]$", gate[1], re.M)
    asserted = re.findall(r'test "\$\{#statuses\[@\]\}" -eq (\d+)', gate[1])
    assert needs and "sanitizers" in needs[0] and \
        asserted == [str(len(needs[0].split(",")))], \
        "release-verification must need the sanitizers and count its needs"


class Tier1SanitizersContract(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.text = WORKFLOW.read_text(encoding="utf-8")
        cls.release = RELEASE.read_text(encoding="utf-8")

    def test_actual_workflow(self):
        validate(self.text, self.release)

    def assert_rejected(self, old, new, message, count=1, release=False):
        text = self.release if release else self.text
        if count is None:
            self.assertIn(old, text, f"fixture drift: {old!r}")
        else:
            self.assertEqual(text.count(old), count, f"fixture drift: {old!r}")
        mutated = text.replace(old, new)
        with self.assertRaisesRegex(AssertionError, message):
            if release:
                validate(self.text, mutated)
            else:
                validate(mutated, self.release)

    def test_shard_list_must_match_the_slice(self):
        self.assert_rejected("shard: [1, 2, 3, 4, 5, 6, 7, 8, 9, 10]\n",
                             "shard: [1, 2, 3, 4, 5, 6, 7, 8, 9]\n", "are not 1..10")
        self.assert_rejected("--slice ${{ matrix.shard }}/10", "--slice ${{ matrix.shard }}/9",
                             "test command")
        self.assert_rejected("--count 10 --sha", "--count 9 --sha", "plan must bind")
        self.assert_rejected(
            "          - {lane: tsan-x64-gcc, os: ubuntu-26.04, cc: gcc, count: 14, shard: 14}\n",
            "", "are not 1..14")
        self.assert_rejected(
            "{lane: tsan-x64-gcc, os: ubuntu-26.04, cc: gcc, count: 14, shard: 2}",
            "{lane: tsan-x64-gcc, os: ubuntu-26.04, cc: gcc, count: 10, shard: 2}",
            "matrix count")

    def test_lane_set_is_pinned(self):
        self.assert_rejected("{lane: tsan-x64-clang, os:", "{lane: tsan-x64-icc, os:",
                             "lanes", count=10)
        self.assert_rejected("{lane: tsan-arm64-gcc, os: ubuntu-24.04-arm, cc: gcc, count: 10, shard: 1}",
                             "{lane: tsan-arm64-gcc, os: ubuntu-26.04, cc: gcc, count: 10, shard: 1}",
                             "runs on")
        self.assert_rejected("{lane: tsan-x64-clang, os: ubuntu-26.04, cc: clang, count: 10, shard: 1}",
                             "{lane: tsan-x64-clang, os: ubuntu-26.04, cc: gcc, count: 10, shard: 1}",
                             "compiler")

    def test_multiplier_and_processes_are_pinned(self):
        self.assert_rejected("--timeout-multiplier 16 --no-rebuild --slice ${{ matrix.shard }}/${{",
                             "--timeout-multiplier 12 --no-rebuild --slice ${{ matrix.shard }}/${{",
                             "test command")
        self.assert_rejected("--timeout-multiplier 16 --no-rebuild --slice ${{ matrix.shard }}/10",
                             "--timeout-multiplier 12 --no-rebuild --slice ${{ matrix.shard }}/10",
                             "test command")
        self.assert_rejected("/${{ matrix.count }} --print-errorlogs --num-processes 4",
                             "/${{ matrix.count }} --print-errorlogs", "test command")

    def test_rows_and_steps_cannot_drop_a_slice(self):
        self.assert_rejected(
            "{lane: tsan-x64-clang, os: ubuntu-26.04, cc: clang, count: 10, shard: 3}",
            "{lane: tsan-x64-clang, os: ubuntu-26.04, cc: clang, shard: 3}", "count its slice")
        self.assert_rejected("      - name: Test TSan shard\n",
                             "      - name: Test TSan shard\n        if: false\n",
                             "may not be skipped", count=None)
        self.assert_rejected("        if: ${{ always() && steps.plan.outcome == 'success' }}\n",
                             "        if: false\n", "verify must run", count=None)

    def test_whole_suite(self):
        self.assert_rejected("--no-rebuild --slice ${{ matrix.shard }}/${{ matrix.count }}",
                             "--no-rebuild --no-suite tsan-pr-exempt "
                             "--slice ${{ matrix.shard }}/${{ matrix.count }}",
                             "test command")

    def test_shard_jobs_cannot_be_skipped_or_softened(self):
        self.assert_rejected("    strategy:\n      fail-fast: false\n",
                             "    strategy:\n      fail-fast: true\n", "fail fast", count=None)

    def test_budgets(self):
        self.assert_rejected("    timeout-minutes: 350\n", "    timeout-minutes: 360\n",
                             "job budget", count=None)
        self.assert_rejected("        timeout-minutes: 295\n", "        timeout-minutes: 320\n",
                             "test step budget", count=None)
        self.assert_rejected("$(( 45 * 60 ))", "$(( 60 * 60 ))", "reserve", count=None)
        self.assert_rejected("    timeout-minutes: 20\n", "    timeout-minutes: 30\n",
                             "coverage budget")

    def test_evidence_binds_the_expected_sha(self):
        self.assert_rejected('--sha "$EXPECTED_SHA"\n          --lane',
                             '--sha "${{ github.sha }}"\n          --lane', "github.sha",
                             count=None)

    def test_tools_come_from_the_workflow_commit(self):
        self.assert_rejected("uses: ./workflow-tools/.github/actions/setup-meson",
                             "uses: ./.github/actions/setup-meson", "setup-meson", count=None)
        self.assert_rejected("ref: ${{ github.workflow_sha }}", "ref: ${{ inputs.ref }}",
                             "tools checkout", count=None)
        self.assert_rejected("python3 workflow-tools/scripts/ci/check-test-shards.py verify",
                             "python3 scripts/ci/check-test-shards.py verify",
                             "not the workflow's own checker", count=None)

    def test_coverage(self):
        self.assert_rejected("          aggregate tsan-macos-apple-clang 10 clang\n",
                             "          aggregate tsan-macos-apple-clang 9 clang\n",
                             "coverage aggregates")
        self.assert_rejected("          aggregate tsan-x64-clang 10 clang\n", "",
                             "coverage aggregates")
        self.assert_rejected("\n    if: ${{ !cancelled() }}\n", "\n    if: ${{ success() }}\n",
                             "unless cancelled")
        self.assert_rejected('"tsan-macos=$TSAN_MACOS_RESULT"', '"tsan-macos=success"',
                             "tsan-macos's result")
        self.assert_rejected('"lanes/$lane" || status=1', '"lanes/$lane"',
                             "first failing lane")

    def test_no_soft_failures(self):
        self.assert_rejected("      - name: Download shard evidence\n",
                             "      - name: Download shard evidence\n"
                             "        continue-on-error: true\n", "continue on error")
        self.assert_rejected("    runs-on: macos-latest\n",
                             "    runs-on: macos-latest\n    continue-on-error: true\n",
                             "continue on error")
        self.assert_rejected("          if [ -d evidence ] &&",
                             "          exit 0\n          if [ -d evidence ] &&",
                             "only exit")
        self.assert_rejected("            shift 3\n",
                             "            shift 3\n            [ -d evidence ] || exit 0\n",
                             "only exit")
        self.assert_rejected('          exit "$status"\n', '          exit 0\n',
                             "job result other than success")

    def test_asan_lanes(self):
        self.assert_rejected(
            "          - {lane: asan-x64-clang, os: ubuntu-26.04, cc: clang, count: 4, shard: 4}\n",
            "", "are not 1..4")
        self.assert_rejected(
            "{lane: asan-x64-gcc, os: ubuntu-26.04, cc: gcc, count: 3, shard: 2}",
            "{lane: asan-x64-gcc, os: ubuntu-26.04, cc: gcc, count: 2, shard: 2}",
            "matrix count")
        self.assert_rejected("--timeout-multiplier 2 --exclude sbom_snapshot",
                             "--timeout-multiplier 1 --exclude sbom_snapshot", "test command")
        self.assert_rejected("--exclude sbom_snapshot --slice",
                             "--exclude sbom_snapshot --exclude session --slice", "test command")
        self.assert_rejected("--exclude sbom_snapshot --out shard-evidence",
                             "--out shard-evidence", "exclusions exactly")
        self.assert_rejected("          aggregate asan-x64-clang 4 clang --exclude sbom_snapshot\n",
                             "          aggregate asan-x64-clang 3 clang --exclude sbom_snapshot\n",
                             "coverage aggregates")
        self.assert_rejected("        timeout-minutes: 110\n", "        timeout-minutes: 130\n",
                             "build step budget")
        self.assert_rejected('"asan-ubsan=$ASAN_RESULT"', '"asan-ubsan=success"',
                             "asan-ubsan's result")

    def test_process_cap(self):
        self.assert_rejected("          count=4\n          if [ \"$RUNNER_OS\" = macOS ]",
                             "          count=8\n          if [ \"$RUNNER_OS\" = macOS ]",
                             "test processes")
        self.assert_rejected('if [ "$count" -gt 4 ]; then count=4; fi',
                             'if [ "$count" -gt 8 ]; then count=8; fi', "test processes",
                             count=None)

    def test_release_caller_count(self):
        self.assert_rejected('test "${#statuses[@]}" -eq 10', 'test "${#statuses[@]}" -eq 9',
                             "count its needs", release=True)


if __name__ == "__main__":
    unittest.main()
