#!/usr/bin/env python3
"""Keep CI budgets, the production/test LTO boundary and the clang-tidy
ratchet's exclusive scheduling explicit.

This is intentionally a small structural check rather than a general YAML
parser.  The build-matrix block has a stable layout, and checking that layout
without a third-party dependency keeps the ABI contract portable to Windows.
"""

from pathlib import Path
import re
import unittest


WORKFLOW = Path(__file__).resolve().parents[2] / ".github/workflows/ci-pr.yml"
TEST_MESON = WORKFLOW.parents[2] / "tests/meson.build"
PROJECT_MESON = WORKFLOW.parents[2] / "meson.build"
EXPECTED_TIMEOUTS = {
    "macos-latest": 150,
    "windows-latest": 150,
}
# Issue #2397: Linux Clang runs as SHARD_COUNT `meson test --slice K/N` jobs
# with a per-shard job budget, a shorter test-step budget (so the evidence
# steps still run after a test-step timeout) and a collecting job that keeps
# the `Build / ubuntu-26.04 / clang` context.  Raise SHARD_COUNT and the
# workflow's count sites together; docs/CI_TELEMETRY.md records why the count
# is what it is.
SHARD_COUNT = 5
# The self-hosted job budget includes compilation before the test step.
SHARD_JOB_TIMEOUT = 600
SHARD_TEST_STEP_TIMEOUT = 40
COLLECT_TIMEOUT = 10
SHARD_JOB = "build-linux-clang-shards"
COLLECT_JOB = "build-linux-clang"

# Issue #2466: the runtime TSan legs (gcc and clang) build in the TSAN_LANES
# build jobs and then run the suite, less tsan-pr-exempt (#2473), as
# `meson test --no-rebuild --no-suite tsan-pr-exempt --slice K/N` jobs each,
# in parallel over the shared build tree, so the slow instrumented suite is
# spread across runners instead of running serially for 213-297 min per
# compiler.  The tree is consumed by absolute path, so it runs only from the
# workspace path it was built in; a shard whose workspace differs rebuilds it
# with the build job's steps.  Every job in the lane takes the pinned Meson,
# never the runner image's.
# Raise the budgets below and the workflow's count sites together (the
# re-sharding trigger is ~75% of the job budget).
#
# The shard count and step budget moved from 4 shards / 80-min step when the
# first sharded run (PR #2466) timed out: at 4 shards the heaviest positional
# slice needed about 95 min of test step (478 of its 568 tests ran in the
# 80-min step before the step limit cut it off).  The final per-lane budgets
# were then sized from the measured slices (a two-slice run put one GCC shard
# at 237.6 test minutes and the other against the 300-minute step deadline),
# not from the split: docs/CI_TELEMETRY.md records both.
# (shards, per-test multiplier, test step minutes, whole job minutes)
TSAN_BUDGETS = {
    "tsan-gcc-shards": (3, 8, 330, 360),
    "tsan-clang-shards": (3, 8, 300, 330),
}
# (compile step minutes, shared build job minutes). The workspace fallback
# uses the same compile step within the existing shard job wall clock.
TSAN_BUILD_BUDGETS = {
    "tsan-gcc-build": (75, 90),
    "tsan-clang-build": (30, 45),
}
TSAN_COLLECT_TIMEOUT = 10
TSAN_ARTIFACT_CEILING_BYTES = 1900000000
# zstd's 2 GB window (--long=31) must be given to the decoder as well.
TSAN_PACK = "-I 'zstd -T0 -12 --long=31'"
TSAN_UNPACK = "-I 'zstd -d --long=31'"
# The shards' check of the shared tree's workspace, after its extract command.
TSAN_TREE_CHECK = """\
          built_in=$(cat builddir-tsan/wirelog-workspace)
          if [ "$built_in" = "$GITHUB_WORKSPACE" ]; then
            echo "rebuild=false" >> "$GITHUB_OUTPUT"
          else
            echo "::notice::the shared TSan tree was built in $built_in, not $GITHUB_WORKSPACE; rebuilding it here"
            rm -rf builddir-tsan
            echo "rebuild=true" >> "$GITHUB_OUTPUT"
          fi
"""
# #2473: the PR TSan lanes leave out exactly this suite, and build-primary
# proves in the plain build that its tests create no thread.
TSAN_EXCLUSION = "--no-suite tsan-pr-exempt"
TSAN_PROBE = 'python3 ${{ github.workspace }}/scripts/ci/check-tsan-exemptions.py wrap'
# (build job, shards job, collecting job, stable context, shard artifact)
TSAN_LANES = (
    ("tsan-gcc-build", "tsan-gcc-shards", "tsan-gcc",
     "TSan / ubuntu-26.04 / gcc", "tsan-gcc-shard"),
    ("tsan-clang-build", "tsan-clang-shards", "tsan-clang",
     "TSan / ubuntu-26.04 / clang", "tsan-clang-shard"),
)


def job_block(text: str, name: str) -> str:
    # A job ends at the next job key, not at a two-space comment, which
    # YAML lets sit between the keys of one job.  The comment and blank
    # lines just before the next job key describe that job, so drop them.
    match = re.search(r"^  " + re.escape(name) + r":\n(.*?)(?=^  [\w-]+:\n|\Z)",
                      text, re.MULTILINE | re.DOTALL)
    assert match, f"missing {name} job"
    lines = match[1].splitlines(keepends=True)
    while lines and (not lines[-1].strip() or lines[-1].startswith("  #")):
        lines.pop()
    return "".join(lines)


def build_matrix(text: str) -> str:
    return job_block(text, "build-matrix")


def step_block(job: str, name: str) -> str:
    starts = [m.start() for m in re.finditer(
        r"^      - name: " + re.escape(name) + r"\n", job, re.MULTILINE)]
    assert len(starts) == 1, f"expected exactly one '{name}' step"
    rest = job[starts[0]:]
    end = re.search(r"^      - ", rest[1:], re.MULTILINE)
    return rest if not end else rest[:end.start() + 1]


def step_lines(step: str) -> str:
    """A step's own lines, without the blank and comment lines after it,
    which belong to the next step."""
    lines = step.split("\n")
    while lines and (not lines[-1].strip() or lines[-1].startswith("      #")):
        lines.pop()
    return "\n".join(lines) + "\n"


def validate_linux_clang_shards(text: str) -> None:
    n = SHARD_COUNT
    assert "ubuntu" not in build_matrix(text), \
        "Linux Clang must not also run unsharded in build-matrix"
    shards = job_block(text, SHARD_JOB)
    collect = job_block(text, COLLECT_JOB)
    for name, block in ((SHARD_JOB, shards), (COLLECT_JOB, collect)):
        assert "continue-on-error" not in block, \
            f"{name} must not use continue-on-error"
        assert "--repeat" not in block and "retry" not in block.lower(), \
            f"{name} must not retry tests"
    assert re.search(r"^    name: Build / ubuntu-26\.04 / clang / shard "
                     r"\$\{\{ matrix\.shard \}\} of " + str(n) + r"$",
                     shards, re.MULTILINE), "shard job name must state the shard count"
    assert re.findall(r"^    timeout-minutes: (\d+)$", shards, re.MULTILINE) \
        == [str(SHARD_JOB_TIMEOUT)], f"shard jobs must keep a {SHARD_JOB_TIMEOUT}-minute budget"
    assert re.search(r"^      fail-fast: false$", shards, re.MULTILINE), \
        "one failing shard must not cancel the others"
    shard_list = re.findall(r"^        shard: \[([^]]*)\]$", shards, re.MULTILINE)
    assert shard_list == [", ".join(str(k) for k in range(1, n + 1))], \
        f"shard matrix must be exactly 1..{n}"
    test = step_block(shards, "Test (Linux Clang shard)")
    assert re.findall(r"^        run: (.*)$", test, re.MULTILINE) == [
        "meson test -C builddir --print-errorlogs --slice ${{ matrix.shard }}/" + str(n) + " --num-processes 4"], \
        "shard test step must run the whole default suite sliced, nothing else"
    assert re.findall(r"^        timeout-minutes: (\d+)$", test, re.MULTILINE) \
        == [str(SHARD_TEST_STEP_TIMEOUT)], "shard test step needs its own shorter budget"
    assert SHARD_TEST_STEP_TIMEOUT < SHARD_JOB_TIMEOUT
    for flag in ("--suite", "--no-suite", "--exclude", "--timeout-multiplier",
                 "--setup"):
        assert flag not in shards, f"shard job must not filter tests with {flag}"
    plan = step_block(shards, "Plan Linux Clang shard")
    assert re.findall(r"--count (\S+)", plan) == [str(n)] \
        and "--shard ${{ matrix.shard }}" in plan, \
        "plan step must record this shard of the same count"
    verify = step_block(shards, "Verify shard coverage")
    assert "check-test-shards.py verify" in verify, "verify step must run the checker"
    assert "always()" in verify, "verify must also run after a test-step failure"
    walltime = step_block(shards, "Shell gate walltime budget (Linux Clang shard)")
    assert 'WIRELOG_WALLTIME_REQUIRED: "1"' in walltime \
        and not re.search(r"^        if:", walltime, re.MULTILINE), \
        "shard walltime gate must be required and unconditional"
    upload = step_block(shards, "Upload shard evidence")
    assert "if: ${{ always() }}" in upload and "upload-artifact" in upload \
        and "linux-clang-shard-${{ matrix.shard }}" in upload, \
        "shard evidence must upload under its shard name even on failure"

    assert re.search(r"^    name: Build / ubuntu-26\.04 / clang$", collect,
                     re.MULTILINE), "collecting job must keep the stable context name"
    assert re.search(r"^    needs: \[" + SHARD_JOB + r", build-scope\]$", collect,
                     re.MULTILINE), "collecting job must need every shard"
    condition = re.findall(r"^    if: (.*)$", collect, re.MULTILINE)
    assert len(condition) == 1 and "!cancelled()" in condition[0], \
        "collecting job must run, not skip, when a shard fails"
    assert re.findall(r"^    timeout-minutes: (\d+)$", collect, re.MULTILINE) \
        == [str(COLLECT_TIMEOUT)], "collecting job needs its own budget"
    gate = step_block(collect, "Require every shard to succeed")
    assert "needs." + SHARD_JOB + ".result" in gate and "!= success" in gate, \
        "collecting job must fail unless every shard succeeded"
    aggregate = step_block(collect, "Aggregate shard coverage")
    assert re.findall(r"--count (\S+)", aggregate) == [str(n)], \
        "collecting job must prove the same shard count"
    download = step_block(collect, "Download shard evidence")
    assert re.findall(r"^          pattern: (.*)$", download, re.MULTILINE) \
        == ["linux-clang-shard-*"] \
        and re.findall(r"^          path: (.*)$", download, re.MULTILINE) \
        == ["shard-evidence"] \
        and aggregate.rstrip().endswith(" shard-evidence"), \
        "collecting job must download every shard's upload into the folder it aggregates"


def validate_tsan_shard_lane(text: str, build_job: str, shards_job: str,
                             collect_job: str, context: str, artifact: str) -> None:
    """One (build job, shards job, collecting job) triple of the sharded
    runtime TSan legs.  The build job owns the one instrumented build and
    ships the tree; the shards plan, slice-test with --no-rebuild, verify
    and upload evidence, and rebuild the tree first only when their
    workspace differs from the build job's; the collector gates the stable
    context on both and proves the slices covered every scheduled test."""
    n, multiplier, step_minutes, job_minutes = TSAN_BUDGETS[shards_job]
    compile_minutes, build_minutes = TSAN_BUILD_BUDGETS[build_job]
    build = job_block(text, build_job)
    shards = job_block(text, shards_job)
    collect = job_block(text, collect_job)
    for name, block in ((build_job, build), (shards_job, shards),
                        (collect_job, collect)):
        assert "continue-on-error" not in block, \
            f"{name} must not use continue-on-error"
        assert "--repeat" not in block, f"{name} must not retry tests"

    assert re.search(r"^    name: " + re.escape(context) + r" / build$", build,
                     re.MULTILINE), \
        "build job name must name the lane and the build"
    assert re.search(r"^    needs: \[lint, build-scope\]$", build, re.MULTILINE), \
        "build job must share the lint and build-scope gates"
    for job, block in ((build_job, build), (shards_job, shards)):
        assert "runs-on: ubuntu-26.04" in block and \
            '"GitHub Actions"' not in block, \
            (f"{job} must stay on the plain ubuntu-26.04 label: every job "
             f"in the lane needs the same workspace path (Meson records "
             f"absolute paths), and hosted runners carry no custom labels "
             f"-- an extra one matches no runner and queues the lane "
             f"indeterminately")
    assert re.findall(r"^    timeout-minutes: (\d+)$", build, re.MULTILINE) \
        == [str(build_minutes)], \
        f"build job must keep a {build_minutes}-minute budget"
    assert "setup-meson" in build and "apt-get install -y meson" not in build, \
        "build job must take the pinned Meson, never the runner image's"
    compile_step = step_block(build, "Build with TSan")
    assert re.findall(r"^        timeout-minutes: (\d+)$", compile_step,
                      re.MULTILINE) == [str(compile_minutes)], \
        "build step needs its own shorter budget"
    assert compile_minutes < build_minutes
    package = step_block(build, "Package the shared build tree")
    assert 'echo "$GITHUB_WORKSPACE" > builddir-tsan/wirelog-workspace\n' in package \
        and package.index("wirelog-workspace") < package.index("tar "), \
        "the shared tree must record the workspace it was built in"
    assert "tar" in package and "--exclude='*.o'" in package, \
        ("shared tree must ship without object payloads; the shards run "
         "--no-rebuild")
    assert f"tar --exclude='*.o' {TSAN_PACK} -cf {build_job}.tar.zst builddir-tsan\n" \
        in package, \
        ("shared tree must ship as one zstd archive with a long window, which "
         "finds the sources and debug information every test executable repeats")
    assert str(TSAN_ARTIFACT_CEILING_BYTES) in package, \
        ("package step must fail with a named error before the 2 GB artifact "
         "ceiling is reached")
    upload = step_block(build, "Upload TSan build tree")
    assert f"path: {build_job}.tar.zst\n" in upload and "overwrite: true\n" in upload, \
        "a re-run of the build job must replace its tree, not collide with it"
    assert re.findall(r"^          retention-days: (\d+)$", upload, re.MULTILINE) == ["7"], \
        "the shared tree must outlive a day, so a failed shard can be re-run alone"
    for job, block in ((build_job, build), (shards_job, shards)):
        install = step_block(block, "Install dependencies")
        assert re.search(r"(?:apt-get install -y|install-ubuntu-26\.04-packages\.sh) [^\n]* zstd$",
                         install, re.MULTILINE), \
            f"{job} must install zstd for the shared tree"
        if build_job == "tsan-clang-build":
            assert ("        run: bash scripts/ci/install-ubuntu-26.04-packages.sh "
                    "ninja-build libmbedtls-dev clang libclang-rt-dev zstd\n") in install, \
                f"{job} must install clang and libclang-rt-dev"
    assert "upload-artifact" in upload \
        and re.search(r"^          name: " + build_job + r"$", upload,
                      re.MULTILINE), \
        "build job must publish the shared tree under its artifact name"

    assert re.search(r"^    name: " + re.escape(context) + r" / shard "
                     r"\$\{\{ matrix\.shard \}\} of " + str(n) + r"$",
                     shards, re.MULTILINE), \
        "shard job name must state the shard count"
    assert re.search(r"^    needs: \[" + build_job + r"\]$", shards,
                     re.MULTILINE), \
        "shards must consume the shared build, not build their own"
    assert re.findall(r"^    timeout-minutes: (\d+)$", shards, re.MULTILINE) \
        == [str(job_minutes)], \
        f"shard jobs must keep a {job_minutes}-minute budget"
    assert re.search(r"^      fail-fast: false$", shards, re.MULTILINE), \
        "one failing shard must not cancel the others"
    assert re.findall(r"^        shard: \[([^]]*)\]$", shards, re.MULTILINE) \
        == [", ".join(str(k) for k in range(1, n + 1))], \
        f"shard matrix must be exactly 1..{n}"
    # A shard whose workspace differs from the build job's rebuilds the tree
    # itself, with the build job's own configure and compile steps, and only
    # then: Meson's bookkeeping, rpaths and source paths are absolute.
    rebuild_if = "        if: ${{ steps.tree.outputs.rebuild == 'true' }}\n"
    for step in ("Configure with TSan", "Build with TSan"):
        own, shipped = (step_lines(step_block(job, step)) for job in (shards, build))
        assert own.count(rebuild_if) == 1 and own.replace(rebuild_if, "", 1) == shipped, \
            (f"a shard may run {step!r} only when its workspace differs, "
             "and then exactly as the build job does")
    assert shards.count("meson setup ") == 1 and shards.count("meson compile ") == 1, \
        "a shard configures and builds only in its rebuild steps"
    download = step_block(shards, "Download the shared TSan build")
    assert "download-artifact" in download and build_job in download, \
        "shards must download the lane's shared build"
    extract = step_block(shards, "Extract the shared build tree")
    assert f"tar {TSAN_UNPACK} -xf {build_job}/{build_job}.tar.zst\n" in extract, \
        ("shards must extract the tarball where download-artifact v5+ "
         "puts it: a name-specified artifact's files land directly in the "
         "download path, under the artifact's own name")
    assert re.search(r"^        id: tree$", extract, re.MULTILINE) and "if:" not in extract
    assert step_lines(extract).endswith(TSAN_TREE_CHECK), \
        "a shard must rebuild the tree when its workspace is not the build job's"
    order = [shards.index(step_block(shards, step)) for step in (
        "Extract the shared build tree", "Configure with TSan", "Build with TSan",
        "Plan TSan shard")]
    assert order == sorted(order), "the rebuild must follow the extract and precede the plan"
    fetch = step_block(shards, "Fetch the wrap subprojects")
    assert "meson subprojects download" in fetch, \
        ("shards must fetch the wrap subprojects themselves: the shared "
         "tree skips `meson setup`, which is what normally materializes "
         "the subprojects/nanoarrow, xxHash-0.8.4 and packagecache sources "
         "the abi-suite preflight contracts read out of the checkout")
    test = step_block(shards, "Test with TSan (shard)")
    assert re.findall(r"^        run: (.*)$", test, re.MULTILINE) == [
        f"meson test -C builddir-tsan --timeout-multiplier {multiplier} "
        "--no-rebuild " + TSAN_EXCLUSION + " --slice ${{ matrix.shard }}/" + str(n) +
        " --print-errorlogs --num-processes 4"], \
        "shard test step must run the default suite less the exempt suite, sliced over the shared tree, with the multiplier and process limit"
    assert re.findall(r"^        timeout-minutes: (\d+)$", test, re.MULTILINE) \
        == [str(step_minutes)], \
        "shard test step needs its own shorter budget"
    assert step_minutes < job_minutes
    assert shards.count(TSAN_EXCLUSION) == 2, \
        "the plan and the test step must both exclude the exempt suite, once each"
    for flag in ("--suite", "--no-suite", "--exclude", "--setup"):
        assert flag not in shards.replace(TSAN_EXCLUSION, ""), \
            f"shard job must not filter tests with {flag}"
    assert "shell:" not in test and "if:" not in test, \
        "TSan execution cannot be conditional or use a shell override"
    compiler = collect_job.removeprefix("tsan-")
    provenance = f'--compiler {compiler} --run-id "${{{{ github.run_id }}}}"'
    attempt = '--run-attempt "${{ github.run_attempt }}"'
    plan = step_block(shards, "Plan TSan shard")
    assert TSAN_EXCLUSION in plan, "plan must record the exempt suite it leaves out"
    assert re.findall(r"--count (\S+)", plan) == [str(n)] \
        and "--shard ${{ matrix.shard }}" in plan, \
        "plan step must record this shard of the same count"
    assert provenance in plan and attempt in plan, \
        "plan must bind compiler and workflow run"
    verify = step_block(shards, "Verify TSan shard coverage")
    assert "check-test-shards.py verify" in verify and "always()" in verify, \
        "verify must run the checker even after a test-step failure"
    upload = step_block(shards, "Upload TSan shard evidence")
    assert "if: ${{ always() }}" in upload and "upload-artifact" in upload \
        and artifact + "-${{ matrix.shard }}" in upload, \
        "shard evidence must upload under its shard name even on failure"
    assert "overwrite: true" in upload and "if-no-files-found: error" in upload

    assert re.search(r"^    name: " + re.escape(context) + r"$", collect,
                     re.MULTILINE), "collecting job must keep the stable context name"
    assert re.search(r"^    needs: \[" + build_job + r", " + shards_job
                     + r", build-scope\]$", collect, re.MULTILINE), \
        "collecting job must need the shared build and its shards"
    condition = re.findall(r"^    if: (.*)$", collect, re.MULTILINE)
    assert condition == [
        "${{ always() && needs.build-scope.outputs.build-required == 'true' }}"], \
        "collecting job must run, not skip, when a shard fails or is cancelled"
    assert re.findall(r"^    timeout-minutes: (\d+)$", collect, re.MULTILINE) \
        == [str(TSAN_COLLECT_TIMEOUT)], "collecting job needs its own budget"
    gate = step_block(collect, "Require the build and every shard to succeed")
    assert "needs." + build_job + ".result" in gate \
        and "needs." + shards_job + ".result" in gate and "!= success" in gate, \
        "collecting job must fail unless the build and every shard succeeded"
    aggregate = step_block(collect, "Aggregate TSan shard coverage")
    assert re.findall(r"--count (\S+)", aggregate) == [str(n)], \
        "collecting job must prove the same shard count"
    assert provenance in aggregate and attempt in aggregate, \
        "collector must bind compiler and workflow run"
    assert '--sha "${{ github.sha }}"' in plan and \
        '--sha "${{ github.sha }}"' in aggregate
    assert "if:" not in gate and \
        collect.index(gate) < collect.index("uses: actions/checkout"), (
            "collector must check the upstream result before using artifacts")
    download = step_block(collect, "Download TSan shard evidence")
    assert "run-id:" not in download and "github-token:" not in download, \
        "download must use the current run"
    assert re.findall(r"^          pattern: (.*)$", download, re.MULTILINE) \
        == [artifact + "-*"], \
        "collecting job must download every shard's upload"


def job_needs(text: str) -> dict:
    """Each job's needs, read from the one-line `needs:` forms ci-pr.yml uses.
    Any other form is refused rather than read as "no needs"."""
    needs = {}
    for match in re.finditer(r"^  ([A-Za-z0-9_-]+):\n(.*?)(?=^  [A-Za-z0-9_-]+:\n|\Z)",
                             text, re.MULTILINE | re.DOTALL):
        body = match.group(2)
        listed = re.search(r"^    needs: \[([^\]\n]*)\]$", body, re.MULTILINE)
        single = re.search(r"^    needs: ([A-Za-z0-9_-]+)$", body, re.MULTILINE)
        assert bool(listed or single) == ("\n    needs:" in "\n" + body), \
            f"job {match.group(1)} declares needs in a form this check cannot read"
        names = listed.group(1).split(",") if listed else [single.group(1)] if single else []
        needs[match.group(1)] = [n.strip().strip("'\"") for n in names]
    return needs


PARALLEL_BUILD_JOBS = (
    "build-primary",
    "build-arm",
    "build-mbedtls",
    "build-matrix",
    "build-linux-clang-shards",
)


def validate_build_release(text: str) -> None:
    """#2475/#2482: lint releases all five build jobs in parallel alongside
    the TSan lanes; no build job reads a TSan result."""
    needs = job_needs(text)
    builds = [job for job in needs if job.startswith("build-") and job != "build-scope"]
    for job in PARALLEL_BUILD_JOBS:
        assert job in builds, f"missing {job} build job"
    for build in builds:  # name the job that declares the TSan need first
        assert not any(job.startswith("tsan") for job in needs[build]), \
            f"{build} must not wait for any TSan job (#2475)"
    for build in builds:
        waiting, seen = list(needs[build]), set()
        while waiting:
            job = waiting.pop()
            if job in seen:
                continue
            seen.add(job)
            assert not job.startswith("tsan"), \
                f"{build} must not wait for any TSan job (#2475)"
            waiting.extend(needs.get(job, []))
    for job in PARALLEL_BUILD_JOBS:
        block = job_block(text, job)
        assert re.findall(r"^    needs: (.*)$", block, re.MULTILINE) == ["[lint, build-scope]"], \
            f"lint must release {job} in parallel (#2482)"


def validate_tsan_exemption_probe(primary: str) -> None:
    """build-primary runs the suite the TSan lanes skip, once, under the
    thread probe, plus the threaded control, proves both and uploads the
    proof.  It reads no TSan evidence: tsan-exempt-verify does the match."""
    test = step_block(primary, "Test")
    assert re.findall(r"^        run: (.*)$", test, re.MULTILINE) == [
        f"meson test -C builddir --print-errorlogs {TSAN_EXCLUSION} --no-suite tidy --num-processes 4"], \
        "build-primary's main test step must leave the probed suite to the probe step and tidy to the ratchet gate"
    probe = step_block(primary, "Test the TSan-exempt suite under the thread probe")
    control = step_block(primary, "Test the threaded control under the thread probe")
    for name, block, selector in (("exempt suite", probe, "--suite tsan-pr-exempt"),
                                  ("control", control, "tdd_channel")):
        assert selector in block and f'--wrapper "{TSAN_PROBE}"' in block, \
            f"the {name} must run through the absolute probe wrapper"
        assert "WL_TSAN_EXEMPT_PROBE_DIR: ${{ runner.temp }}/tsan-exempt-probe" in block, \
            f"the {name} must record into the absolute probe directory"
        assert "if:" not in block and "continue-on-error" not in block
    assert "--logbase tsan-exempt\n" in probe and "--logbase tsan-exempt-control\n" in control, \
        "probe runs must not overwrite the main testlog"
    prove = step_block(primary, "Prove TSan exemptions")
    for required in ("check-tsan-exemptions.py prove", "--suite tsan-pr-exempt",
                     '--probe "$RUNNER_TEMP/tsan-exempt-probe"',
                     "--control wirelog:tdd_channel",
                     '--out "$RUNNER_TEMP/tsan-exempt-proof/proof.json"',
                     '--sha "${{ github.sha }}"', '--run-id "${{ github.run_id }}"',
                     '--run-attempt "${{ github.run_attempt }}"'):
        assert required in prove, f"prove step lost {required!r}"
    assert re.findall(r"--allow-missing-suite\s+\S+", prove) == [
        "--allow-missing-suite examples"], \
        "prove step must allow only the examples suite to be absent from TSan"
    upload = step_block(primary, "Upload TSan exemption proof")
    for required in ("uses: actions/upload-artifact@", "name: tsan-exempt-proof",
                     "path: ${{ runner.temp }}/tsan-exempt-proof",
                     "if-no-files-found: error", "overwrite: true"):
        assert required in upload, f"proof upload lost {required!r}"
    for block in (prove, upload):
        assert "if:" not in block and "continue-on-error" not in block \
            and "||" not in block and "set +e" not in block, \
            "the exemption proof cannot be skipped or advisory"
    assert "download-artifact" not in primary, \
        "build-primary must read no TSan evidence (#2475)"
    assert re.search(r"apt-get install -y [^\n]*\bstrace\b", primary), \
        "build-primary must install strace for the probe"
    order = [primary.index(step) for step in (test, probe, control, prove, upload)]
    assert order == sorted(order), "the proof must follow both probe runs"
    k3 = step_block(primary, "Verify K3 portable provider results")
    assert re.findall(r"--extra-log\s+\S+", k3) == ["--extra-log tsan-exempt-python3"], \
        "K3 provider check must read tsan-exempt-python3.json alongside testlog.json"
    tidy = step_block(primary, "clang-tidy ratchet gate")
    assert "if:" not in tidy and "continue-on-error" not in tidy, \
        "clang-tidy ratchet gate must run unconditionally"
    assert 'WIRELOG_TIDY_REQUIRED: "1"' in tidy, \
        "clang-tidy ratchet gate must set WIRELOG_TIDY_REQUIRED=1"
    assert "meson test -C builddir --suite tidy --print-errorlogs" in tidy, \
        "clang-tidy ratchet gate must run the tidy suite"
    assert primary.index(probe) < primary.index(k3) < primary.index(tidy), \
        "K3 provider check must run after the exempt probe and before clang-tidy overwrites testlog.json"


EXEMPTION_GATE = (
    '          if [ "$PRIMARY_RESULT" != success ] || [ "$GCC_RESULT" != success ] \\\n'
    '              || [ "$CLANG_RESULT" != success ]; then\n'
    """            echo "::error::build-primary '$PRIMARY_RESULT', TSan gcc '$GCC_RESULT', TSan clang '$CLANG_RESULT'; all three must succeed"\n"""
    '            exit 1\n'
    '          fi\n')


def validate_tsan_exempt_verify(text: str) -> None:
    """tsan-exempt-verify joins build-primary's proof with both lanes."""
    job = job_block(text, "tsan-exempt-verify")
    assert re.findall(r"^    needs: (.*)$", job, re.MULTILINE) == [
        "[build-primary, tsan-gcc, tsan-clang, build-scope]"], \
        "the exemption match needs the proof and both TSan lanes"
    assert re.findall(r"^    if: (.*)$", job, re.MULTILINE) == [
        "${{ always() && needs.build-scope.outputs.build-required == 'true' }}"], \
        "the exemption match must run, and fail, when a need failed"
    assert "continue-on-error" not in job, "the exemption match cannot be advisory"
    gate = step_block(job, "Require the proof and both TSan lanes to succeed")
    for need, var in (("build-primary", "PRIMARY"), ("tsan-gcc", "GCC"),
                      ("tsan-clang", "CLANG")):
        assert f"{var}_RESULT: ${{{{ needs.{need}.result }}}}\n" in gate, \
            f"the gate must check {need}"
    assert "if:" not in gate, "the gate cannot be skipped"
    assert gate.split("        run: |\n", 1)[-1].rstrip("\n") + "\n" == EXEMPTION_GATE, \
        "the gate must fail unless all three needs succeeded"
    downloads = {"Download TSan exemption proof": ("tsan-exempt-proof", "tsan-exempt-proof")}
    for compiler in ("gcc", "clang"):
        downloads[f"Download TSan {compiler} exclusion evidence"] = (
            f"tsan-{compiler}-shard-1", f"tsan-exempt-evidence/{compiler}")
    fetches = re.findall(r"^\s*(?:- )?uses:\s*['\"]?actions/download-artifact@", job,
                         re.MULTILINE)
    assert len(fetches) == len(downloads) \
        and not re.search(r"gh (run|api)|download-artifact|/artifacts", job.replace(
            "uses: actions/download-artifact@", "")), \
        "the exemption match downloads only the proof and the shard-1 evidence"
    for step, (name, path) in downloads.items():
        block = step_block(job, step)
        assert f"name: {name}\n" in block and f"path: {path}\n" in block, \
            f"{step} must fetch {name} by name"
        for word in ("if:", "pattern:", "run-id:", "github-token:", "continue-on-error"):
            assert word not in block, f"{step} must fetch from this run, unconditionally"
    match = step_block(job, "Match TSan exemptions")
    for required in ("check-tsan-exemptions.py match", "--proof tsan-exempt-proof/proof.json",
                     "--evidence tsan-exempt-evidence/gcc",
                     "--evidence tsan-exempt-evidence/clang",
                     '--sha "${{ github.sha }}"', '--run-id "${{ github.run_id }}"',
                     '--run-attempt "${{ github.run_attempt }}"'):
        assert required in match, f"match step lost {required!r}"
    assert "if:" not in match and "continue-on-error" not in match \
        and "||" not in match and "set +e" not in match and ";" not in match, \
        "the exemption match cannot be skipped or advisory"
    order = [job.index(step_block(job, s)) for s in
             ("Require the proof and both TSan lanes to succeed", *downloads,
              "Match TSan exemptions")]
    assert order == sorted(order), "the match must follow the gate and every download"


def validate_tsan_shards(text: str) -> None:
    for build_job, shards_job, collect_job, context, artifact in TSAN_LANES:
        validate_tsan_shard_lane(text, build_job, shards_job, collect_job,
                                 context, artifact)
    validate_build_release(text)
    validate_tsan_exemption_probe(job_block(text, "build-primary"))
    validate_tsan_exempt_verify(text)


def validate(text: str) -> None:
    block = build_matrix(text)
    timeout_lines = re.findall(r"^    timeout-minutes: (.+)$", block,
                               re.MULTILINE)
    assert timeout_lines == ["${{ matrix.timeout_minutes }}"], \
        "build-matrix must use one matrix-specific timeout expression"

    entries = re.findall(
        r"^          - os: ([^\n]+)\n((?:            [^\n]*\n)*)",
        block, re.MULTILINE)
    operating_systems = [operating_system for operating_system, _ in entries]
    assert len(set(operating_systems)) == len(operating_systems), \
        "build-matrix must not contain duplicate platform entries"
    assert len(entries) == len(EXPECTED_TIMEOUTS), \
        "build-matrix must contain exactly one entry per platform"
    actual = {}
    for operating_system, body in entries:
        timeout = re.search(r"^            timeout_minutes: (\d+)$", body,
                            re.MULTILINE)
        assert timeout, f"{operating_system} matrix entry lacks a timeout"
        actual[operating_system] = int(timeout[1])
    assert actual == EXPECTED_TIMEOUTS, \
        f"unexpected build-matrix timeout mapping: {actual!r}"
    windows = step_block(block, "Test (Windows / MSVC)")
    command = "          meson test -C builddir --print-errorlogs --num-processes 4"
    assert re.findall(r"^ +meson test .*", windows, re.MULTILINE) == [command], \
        "Windows must run the full suite once with four test processes"
    assert command + "\n          if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }\n" in windows, \
        "Windows suite failures must propagate before provider capture"
    validate_linux_clang_shards(text)
    validate_tsan_shards(text)
    validate_gcc_sanitizer_shards(text)
    validate_clang_sanitizer_shards(text)


def validate_gcc_sanitizer_shards(text: str) -> None:
    validate_sanitizer_shards(text, "gcc", "GCC")


def validate_clang_sanitizer_shards(text: str) -> None:
    validate_sanitizer_shards(text, "clang", "Clang")
    shards = job_block(text, "sanitizer-clang-shards")
    # The Clang shards stay on the hosted label, so fork pull requests keep
    # running them; the self-hosted pool's fork guard must not appear here.
    assert "    runs-on: ubuntu-26.04\n" in shards, \
        "Clang sanitizer shards must request the hosted ubuntu-26.04 label"
    assert "self-hosted" not in shards and "head.repo.full_name" not in shards, \
        "Clang sanitizer shards must stay off the self-hosted pool"
    assert "    if: ${{ needs.build-scope.outputs.build-required == 'true' }}\n" in shards
    install = step_block(shards, "Install dependencies (Linux)")
    assert ("        run: bash scripts/ci/install-ubuntu-26.04-packages.sh "
            "ninja-build libmbedtls-dev abigail-tools clang libclang-rt-dev\n") in install, \
        "Clang sanitizer shards must install clang and libclang-rt-dev"
    assert "          CC: clang\n" in step_block(shards, "Configure with sanitizers")


def validate_sanitizer_shards(text: str, compiler: str, label: str) -> None:
    matrix = job_block(text, "sanitizer-matrix")
    shards = job_block(text, f"sanitizer-{compiler}-shards")
    collector = job_block(text, f"sanitizer-{compiler}")
    assert re.search(r"^          - os: ubuntu-26\.04\n            compiler: "
                     + compiler + "$", matrix, re.MULTILINE) is None, \
        f"{label} must run only in its dedicated shards"
    assert "run: &configure_asan_ubsan >\n" in step_block(matrix, "Configure with sanitizers")
    assert "run: *configure_asan_ubsan\n" in step_block(shards, "Configure with sanitizers")
    assert "      fail-fast: false\n" in shards and "        shard: [1, 2]\n" in shards
    # Pin the whole test step, so that no edit to it can skip the tests or
    # let a finding leave the shard green.
    test = "".join(line for line in step_block(shards, "Test with sanitizers")
                   .splitlines(keepends=True) if not line.lstrip().startswith("#"))
    assert test == (
        "      - name: Test with sanitizers\n"
        "        timeout-minutes: 250\n"
        "        run: meson test -C builddir-san --no-rebuild --exclude sbom_snapshot "
        "--slice ${{ matrix.shard }}/2 --print-errorlogs --num-processes 4 "
        "--timeout-multiplier 2\n"
        "        env:\n"
        "          ASAN_OPTIONS: abort_on_error=1:halt_on_error=1\n"
        "          UBSAN_OPTIONS: abort_on_error=1:halt_on_error=1:print_stacktrace=1\n"
        "\n"), f"{label} sanitizer shards must cover the full test catalog"
    assert "    timeout-minutes: 350\n" in shards
    # The collector trusts needs.<shards>.result, which continue-on-error
    # would turn into success for a failed shard.
    assert "continue-on-error" not in "".join(
        line for line in shards.splitlines(keepends=True)
        if not line.lstrip().startswith("#")), \
        f"{label} sanitizer shards must not continue on error"
    catalog = step_block(shards, f"Record {label} sanitizer test catalog")
    assert "meson test -C builddir-san --no-rebuild --list --exclude sbom_snapshot |\n" in catalog
    assert f"sha256sum > sanitizer-{compiler}-catalog.sha256\n" in catalog
    upload = step_block(shards, f"Upload {label} sanitizer test catalog digest")
    assert f"          name: sanitizer-{compiler}-catalog-${{{{ matrix.shard }}}}\n" in upload, \
        f"{label} shards must upload under their own artifact name"
    download = step_block(collector, f"Download {label} sanitizer test catalog digests")
    assert f"          pattern: sanitizer-{compiler}-catalog-*\n" in download, \
        f"{label} collector must download only its own artifacts"
    assert f"    name: Sanitizers / ubuntu-26.04 / {compiler}\n" in collector
    assert f"    needs: [build-scope, sanitizer-{compiler}-shards]\n" in collector
    assert "if: ${{ always() && needs.build-scope.outputs.build-required == 'true' }}" in collector
    assert f"          SHARDS: ${{{{ needs.sanitizer-{compiler}-shards.result }}}}\n" in collector
    assert '        run: test "$SHARDS" = success\n' in collector
    assert (f"run: cmp sanitizer-catalogs/sanitizer-{compiler}-catalog-{{1,2}}/"
            f"sanitizer-{compiler}-catalog.sha256\n"
            in step_block(collector, f"Require identical {label} sanitizer test catalogs"))


def call_end(text: str, start: int):
    """Return the offset of the ')' that closes a call whose body starts at
    start, ignoring comments and strings; None if it never closes."""
    depth, quote, comment = 1, None, False
    for offset in range(start, len(text)):
        char = text[offset]
        if comment:
            comment = char != "\n"
        elif quote:
            if char == quote:
                quote = None
        elif char == "#":
            comment = True
        elif char in "\"'":
            quote = char
        elif char == "(":
            depth += 1
        elif char == ")":
            depth -= 1
            if not depth:
                return offset
    return None


def library(text: str, name: str) -> str:
    """Read one balanced static_library call, ignoring comments and strings."""
    match = re.search(r"^" + re.escape(name) + r" = static_library\(",
                      text, re.MULTILINE)
    assert match, f"missing {name} archive"
    end = call_end(text, match.end())
    if end is None:
        raise AssertionError(f"unterminated {name} archive")
    return text[match.start():end + 1]


def code_only(block: str) -> str:
    """Drop meson '#' comments and blank string contents, keeping quotes."""
    kept, quote, comment = [], None, False
    for char in block:
        if comment:
            if char != "\n":
                continue
            comment = False
        elif quote:
            if char == quote:
                quote = None
            else:
                char = " "
        elif char == "#":
            comment = True
            continue
        elif char in "\"'":
            quote = char
        kept.append(char)
    return "".join(kept)


def validate_tidy_scheduling(text: str) -> None:
    """#2397: the ratchet runs min(8, ncpu) clang-tidy processes by default,
    so it must not share the runner with other tests."""
    openers = list(re.finditer(r"^[ \t]*test\('clang_tidy_ratchet',",
                               text, re.MULTILINE))
    assert len(openers) == 1, "expected exactly one clang_tidy_ratchet test"
    end = call_end(text, openers[0].end())
    assert end is not None, "unterminated clang_tidy_ratchet test"
    block = code_only(text[openers[0].start():end + 1])
    assert re.search(r"\bis_parallel\s*:\s*false\b", block), \
        "clang_tidy_ratchet must stay is_parallel: false (#2397)"


def validate_archives(text: str) -> None:
    for name in ("testlib_prod", "testlib_prod_memory_hooks",
                 "radix_workspace_hook_lib"):
        block = library(text, name)
        options = re.search(r"override_options:\s*\[([^]]*)\]", block)
        assert options, f"{name} lacks target overrides"
        assert "'b_lto=false'" in options[1], f"{name} must use native objects"
        assert "'unity=off'" in options[1], f"{name} must preserve extraction"
    memory = library(text, "testlib_prod_memory_hooks")
    assert "testlib_prod.extract_objects(testlib_prod_memory_common_src)" in memory, \
        "MEMORY archive must extract only common objects"
    assert re.search(r"^testlib_prod_no_lto = testlib_prod$", text, re.MULTILINE), \
        "allocation wrappers must alias the native archive"
    assert not re.search(r"static_library\(\s*['\"]testlib_prod_no_lto['\"]", text), \
        "do not rebuild the duplicate native archive"
    for links in re.findall(r"link_with:\s*\[([^]]*)\]", text):
        names = set(re.findall(r"\b\w+\b", links))
        assert not {"testlib_prod", "testlib_prod_memory_hooks"} <= names, \
            "MEMORY fixtures must not also link the original governor/control"


def validate_profiles(workflow: str, project: str) -> None:
    primary = re.search(r"^  build-primary:\n(.*?)(?=^  \S|\Z)", workflow,
                        re.MULTILINE | re.DOTALL)
    assert primary, "missing primary production job"
    assert "-Db_lto=" not in primary[1], "primary production profile must retain LTO"
    defaults = re.search(r"default_options:\s*\[(.*?)\]", project, re.DOTALL)
    assert defaults and "'b_lto=true'" in defaults[1], \
        "production default must retain LTO"
    sanitizer = re.search(r"^  sanitizer-matrix:\n(.*?)(?=^  \S|\Z)", workflow,
                          re.MULTILINE | re.DOTALL)
    assert sanitizer, "missing sanitizer job"
    configure = re.search(r"      - name: Configure with sanitizers\n(.*?)(?=      - name:|\Z)",
                          sanitizer[1], re.DOTALL)
    assert configure and "-Db_lto=false" in configure[1], \
        "sanitizer Configure must explicitly disable LTO"


class CiPrBuildTimeoutTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.text = WORKFLOW.read_text(encoding="utf-8")

    def test_actual_workflow(self):
        validate(self.text)

    def test_gcc_sanitizer_cannot_skip_a_partition(self):
        mutated = self.text.replace("--exclude sbom_snapshot --slice ${{ matrix.shard }}/2",
                                    "--exclude sbom_snapshot --slice 1/2")
        with self.assertRaisesRegex(AssertionError, "full test catalog"):
            validate_gcc_sanitizer_shards(mutated)

    def _mutate_clang_shards(self, old, new):
        shards = job_block(self.text, "sanitizer-clang-shards")
        self.assertEqual(shards.count(old), 1)
        mutated = self.text.replace(shards, shards.replace(old, new))
        self.assertNotEqual(mutated, self.text)
        self.assertEqual(job_block(mutated, "sanitizer-gcc-shards"),
                         job_block(self.text, "sanitizer-gcc-shards"))
        return mutated

    def test_clang_sanitizer_requires_compiler_and_runtime(self):
        for remaining in ("clang", "libclang-rt-dev"):
            with self.subTest(remaining=remaining):
                mutated = self._mutate_clang_shards(
                    " clang libclang-rt-dev\n", f" {remaining}\n")
                with self.assertRaisesRegex(AssertionError, "install clang and libclang-rt-dev"):
                    validate_clang_sanitizer_shards(mutated)

    def test_clang_sanitizer_cannot_skip_a_partition(self):
        mutated = self._mutate_clang_shards("--slice ${{ matrix.shard }}/2",
                                            "--slice 1/2")
        validate_gcc_sanitizer_shards(mutated)
        with self.assertRaisesRegex(AssertionError, "Clang sanitizer shards must cover"):
            validate_clang_sanitizer_shards(mutated)

    def test_sanitizer_shard_test_step_cannot_pass_a_finding(self):
        step = "        timeout-minutes: 250\n        run: meson test -C builddir-san"
        for job, check in (("sanitizer-gcc-shards", validate_gcc_sanitizer_shards),
                           ("sanitizer-clang-shards", validate_clang_sanitizer_shards)):
            shards = job_block(self.text, job)
            for old, new in (
                    (step, step.replace("\n", "\n        continue-on-error: true\n", 1)),
                    (step, step.replace("\n", "\n        if: false\n", 1)),
                    (step, step.replace("\n", "\n        shell: 'true {0}'\n", 1)),
                    ("    timeout-minutes: 350\n",
                     "    timeout-minutes: 350\n    continue-on-error: true\n"),
                    ("    timeout-minutes: 350\n",
                     "    timeout-minutes: 350\n  # note\n    continue-on-error: true\n")):
                with self.subTest(job=job, new=new):
                    self.assertEqual(shards.count(old), 1)
                    mutated = self.text.replace(shards, shards.replace(old, new), 1)
                    self.assertNotEqual(mutated, self.text)
                    with self.assertRaisesRegex(AssertionError, "sanitizer shards must"):
                        check(mutated)

    def test_clang_sanitizer_shards_stay_hosted(self):
        mutated = self._mutate_clang_shards(
            "    runs-on: ubuntu-26.04\n",
            "    runs-on: [self-hosted, X64, ubuntu-26.04-ci]\n")
        with self.assertRaisesRegex(AssertionError, "hosted ubuntu-26.04 label"):
            validate_clang_sanitizer_shards(mutated)

    def test_clang_sanitizer_cannot_return_to_the_matrix(self):
        old = "        include:\n          # Linux ARM64 - GCC\n"
        self.assertEqual(self.text.count(old), 1)
        mutated = self.text.replace(old, (
            "        include:\n          - os: ubuntu-26.04\n"
            "            compiler: clang\n            cc: clang\n\n"
            "          # Linux ARM64 - GCC\n"))
        validate_gcc_sanitizer_shards(mutated)
        with self.assertRaisesRegex(AssertionError, "Clang must run only"):
            validate_clang_sanitizer_shards(mutated)

    def test_global_timeout_is_rejected(self):
        mutated = self.text.replace(
            "timeout-minutes: ${{ matrix.timeout_minutes }}",
            "timeout-minutes: 90")
        self.assertNotEqual(mutated, self.text)
        with self.assertRaisesRegex(AssertionError, "matrix-specific"):
            validate(mutated)

    def test_missing_windows_budget_is_rejected(self):
        mutated = re.sub(r"\n            timeout_minutes: 150(?=\n\n    steps:)",
                         "", self.text)
        self.assertNotEqual(mutated, self.text)
        with self.assertRaisesRegex(AssertionError, "lacks a timeout"):
            validate(mutated)

    def test_windows_suite_process_limit(self):
        command = "          meson test -C builddir --print-errorlogs --num-processes 4"
        step = step_block(build_matrix(self.text), "Test (Windows / MSVC)")
        uncapped = command.removesuffix(" --num-processes 4")
        for change in ("", uncapped, command[:-1] + "8", command + " --suite abi",
                       command + "\n" + command, command + "\n          echo done"):
            with self.subTest(change=change):
                mutated = self.text.replace(step, step.replace(command, change))
                if change == uncapped:
                    mac = step_block(build_matrix(self.text), "Test (macOS)")
                    mutated = mutated.replace(mac, mac.rstrip() + " --num-processes 4\n")
                with self.assertRaisesRegex(AssertionError, "Windows"):
                    validate(mutated)

    def test_windows_budget_remains_150(self):
        mutated = self.change_platform_budget("windows-latest", 150, 120)
        with self.assertRaisesRegex(AssertionError, "unexpected"):
            validate(mutated)

    def test_duplicate_platform_entry_is_rejected(self):
        entry = ("          - os: windows-latest\n"
                 "            compiler: msvc\n"
                 "            cc: cl\n"
                 "            timeout_minutes: 150\n")
        mutated = self.text.replace(entry, entry + entry)
        self.assertNotEqual(mutated, self.text)
        with self.assertRaisesRegex(AssertionError, "duplicate"):
            validate(mutated)

    def change_platform_budget(self, operating_system, old, new):
        pattern = (r"(^          - os: " + re.escape(operating_system)
                   + r"\n(?:            [^\n]*\n)*?"
                   + r"            timeout_minutes: )" + str(old) + r"(?=\n)")
        mutated, count = re.subn(pattern, lambda match: match[1] + str(new),
                                 self.text, flags=re.MULTILINE)
        self.assertEqual(count, 1)
        self.assertNotEqual(mutated, self.text)
        return mutated

    def test_macos_budget_remains_150(self):
        mutated = self.change_platform_budget("macos-latest", 150, 120)
        with self.assertRaisesRegex(AssertionError, "unexpected"):
            validate(mutated)


# The mutation tests below derive every anchor from SHARD_COUNT, so a bump is
# one constant here; N - 1 must still be a valid shard count.
assert SHARD_COUNT >= 2
N = str(SHARD_COUNT)
FEWER = str(SHARD_COUNT - 1)
SHARD_LIST = ", ".join(str(k) for k in range(1, SHARD_COUNT + 1))
SLICE = "--slice ${{ matrix.shard }}/"
PLAN_COUNT = "--shard ${{ matrix.shard }} --count "
AGGREGATE_COUNT = "aggregate --count "
JOB_NAME = "clang / shard ${{ matrix.shard }} of "


class LinuxClangShardTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.text = WORKFLOW.read_text(encoding="utf-8")

    def mutate(self, old, new, count=1):
        self.assertEqual(self.text.count(old), count, old)
        mutated = self.text.replace(old, new)
        self.assertNotEqual(mutated, self.text)
        return mutated

    def rejects(self, mutated, message):
        with self.assertRaisesRegex(AssertionError, message):
            validate(mutated)

    def test_actual_workflow(self):
        validate_linux_clang_shards(self.text)

    def test_dropping_a_shard_is_rejected(self):
        self.rejects(self.mutate("shard: [" + SHARD_LIST + "]",
                                 "shard: [" + SHARD_LIST.rsplit(", ", 1)[0] + "]"),
                     re.escape("exactly 1.." + N))

    def test_slice_count_must_agree(self):
        self.rejects(self.mutate(SLICE + N + " --num-processes 4\n",
                                 SLICE + FEWER + " --num-processes 4\n"),
                     "sliced")

    def test_plan_count_must_agree(self):
        self.rejects(self.mutate(PLAN_COUNT + N + " ", PLAN_COUNT + FEWER + " "),
                     "same count")

    def test_aggregate_count_must_agree(self):
        self.rejects(self.mutate(AGGREGATE_COUNT + N + "\n",
                                 AGGREGATE_COUNT + FEWER + "\n"),
                     "same shard count")

    def test_plan_count_must_match_exactly(self):
        self.rejects(self.mutate(PLAN_COUNT + N + " ", PLAN_COUNT + N + "0 "),
                     "same count")

    def test_aggregate_count_must_match_exactly(self):
        self.rejects(self.mutate(AGGREGATE_COUNT + N + "\n",
                                 AGGREGATE_COUNT + N + "1\n"),
                     "same shard count")

    def test_job_name_count_must_agree(self):
        self.rejects(self.mutate(JOB_NAME + N + "\n", JOB_NAME + FEWER + "\n"),
                     "state the shard count")

    def test_download_must_match_upload_name(self):
        self.rejects(self.mutate("pattern: linux-clang-shard-*",
                                 "pattern: linux-clang-evidence-*"),
                     "download every shard")

    def test_download_path_must_match_aggregate_folder(self):
        self.rejects(self.mutate("          path: shard-evidence\n\n",
                                 "          path: evidence\n\n"),
                     "download every shard")

    def test_shard_walltime_gate_must_be_unconditional(self):
        self.rejects(self.mutate(
            "      - name: Shell gate walltime budget (Linux Clang shard)\n",
            "      - name: Shell gate walltime budget (Linux Clang shard)\n"
            "        if: false\n"),
            "unconditional")

    def test_test_filter_is_rejected(self):
        self.rejects(self.mutate("--print-errorlogs --slice",
                                 "--print-errorlogs --no-suite tidy --slice"),
                     "sliced")

    def test_collecting_context_name_is_pinned(self):
        self.rejects(self.mutate("    name: Build / ubuntu-26.04 / clang\n",
                                 "    name: Build / ubuntu-26.04 / clang / all\n"),
                     "stable context")

    def mutate_collect(self, old, new):
        """Mutate the CLANG collecting job specifically.  Several sharded lanes
        (clang plus the two TSan compilers) share identical `if:`/gate lines, so
        a whole-file replace is ambiguous; scope it to the clang job block."""
        block = job_block(self.text, COLLECT_JOB)
        self.assertIn(old, block, old)
        mutated = self.text.replace(block, block.replace(old, new, 1), 1)
        self.assertNotEqual(mutated, self.text)
        return mutated

    def test_collecting_job_must_not_skip(self):
        self.rejects(self.mutate_collect("if: ${{ !cancelled() && needs.build-scope",
                                         "if: ${{ needs.build-scope"),
                     "run, not skip")

    def test_collecting_job_must_check_shard_result(self):
        self.rejects(self.mutate_collect('if [ "$SHARDS_RESULT" != success ]; then',
                                         'if [ "$SHARDS_RESULT" = cancelled ]; then'),
                     "every shard succeeded")

    def test_continue_on_error_is_rejected(self):
        self.rejects(self.mutate(
            "      - name: Test (Linux Clang shard)\n",
            "      - name: Test (Linux Clang shard)\n        continue-on-error: true\n"),
            "continue-on-error")

    def test_shard_budget_is_pinned(self):
        self.rejects(self.mutate(f"    timeout-minutes: {SHARD_JOB_TIMEOUT}\n"
                                 "    strategy:\n"
                                 "      fail-fast: false\n      matrix:\n"
                                 "        shard:",
                                 "    timeout-minutes: 60\n    strategy:\n"
                                 "      fail-fast: false\n      matrix:\n"
                                 "        shard:"),
                     f"{SHARD_JOB_TIMEOUT}-minute")

    def test_test_step_budget_is_pinned(self):
        self.rejects(self.mutate("        timeout-minutes: 40\n",
                                 "        timeout-minutes: 60\n"),
                     "shorter budget")

    def test_fail_fast_is_rejected(self):
        block = job_block(self.text, SHARD_JOB)
        mutated = self.text.replace(block, block.replace("fail-fast: false",
                                                         "fail-fast: true"))
        self.assertNotEqual(mutated, self.text)
        self.rejects(mutated, "cancel the others")

    def test_walltime_gate_must_stay_required(self):
        block = job_block(self.text, SHARD_JOB)
        mutated = self.text.replace(block, block.replace(
            'WIRELOG_WALLTIME_REQUIRED: "1"', 'WIRELOG_WALLTIME_REQUIRED: "0"'))
        self.assertNotEqual(mutated, self.text)
        self.rejects(mutated, "walltime gate must be required")

    def test_evidence_upload_must_survive_failure(self):
        block = job_block(self.text, SHARD_JOB)
        mutated = self.text.replace(block, block.replace(
            "        if: ${{ always() }}\n        uses: actions/upload-artifact",
            "        uses: actions/upload-artifact"))
        self.assertNotEqual(mutated, self.text)
        self.rejects(mutated, "even on failure")

    def test_linux_cannot_return_to_build_matrix(self):
        block = build_matrix(self.text)
        entry = "          # macOS - Clang\n"
        self.assertEqual(block.count(entry), 1)
        mutated = self.text.replace(block, block.replace(
            entry, "          - os: ubuntu-26.04\n"
            "            compiler: clang\n            cc: clang\n"
            "            timeout_minutes: 90\n\n" + entry))
        self.assertNotEqual(mutated, self.text)
        with self.assertRaisesRegex(AssertionError, "one entry per platform"):
            validate(mutated)
        with self.assertRaisesRegex(AssertionError, "unsharded"):
            validate_linux_clang_shards(mutated)


class TsanShardTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.text = WORKFLOW.read_text(encoding="utf-8")

    def mutate_block(self, job, old, new):
        """Scope a mutation to one TSan lane's job block: the two lanes share
        identical lines, so a whole-file replace would be ambiguous."""
        block = job_block(self.text, job)
        self.assertIn(old, block, old)
        mutated = self.text.replace(block, block.replace(old, new, 1), 1)
        self.assertNotEqual(mutated, self.text)
        return mutated

    def rejects(self, mutated, message):
        with self.assertRaisesRegex(AssertionError, message):
            validate(mutated)

    def test_actual_workflow(self):
        validate_tsan_shards(self.text)

    def test_gcc_build_budgets_and_fallback(self):
        for job, old, new, message in (
            ("tsan-gcc-build", 90, 45, "build job must keep"),
            ("tsan-gcc-build", 75, 30, "build step needs"),
            ("tsan-gcc-shards", 75, 30, "exactly as the build job"),
        ):
            with self.subTest(job=job, minutes=old):
                self.rejects(self.mutate_block(
                    job, f"timeout-minutes: {old}\n", f"timeout-minutes: {new}\n"),
                    message)

    def test_shards_build_only_when_the_workspace_differs(self):
        rebuild_if = "        if: ${{ steps.tree.outputs.rebuild == 'true' }}\n"
        cases = {
            "configure always": ("      - name: Configure with TSan\n" + rebuild_if,
                                 "      - name: Configure with TSan\n"),
            "build always": ("      - name: Build with TSan\n" + rebuild_if,
                             "      - name: Build with TSan\n"),
            "other options": ("            -Doptimization=1 \\\n",
                              "            -Doptimization=2 \\\n"),
            "never rebuild": ('          if [ "$built_in" = "$GITHUB_WORKSPACE" ]; then\n',
                              '          if true; then\n'),
            "trust the tree": ("          built_in=$(cat builddir-tsan/wirelog-workspace)\n",
                               '          built_in="$GITHUB_WORKSPACE"\n'),
            "keep the stale tree": ("            rm -rf builddir-tsan\n", ""),
            "second build": ("      - name: Plan TSan shard\n",
                             "      - name: Rebuild\n        run: meson compile -C builddir-tsan\n\n"
                             "      - name: Plan TSan shard\n"),
        }
        for _build, shards_job, *_rest in TSAN_LANES:
            for change, (old, new) in cases.items():
                with self.subTest(job=shards_job, change=change):
                    with self.assertRaises(AssertionError):
                        validate(self.mutate_block(shards_job, old, new))
        for build_job, *_rest in TSAN_LANES:
            with self.subTest(job=build_job, change="workspace not recorded"):
                self.rejects(self.mutate_block(
                    build_job,
                    '          echo "$GITHUB_WORKSPACE" > builddir-tsan/wirelog-workspace\n', ""),
                    "workspace it was built in")

    def test_shards_must_download_the_shared_build(self):
        self.rejects(self.mutate_block(
            TSAN_LANES[0][1],
            "      - name: Download the shared TSan build\n"
            "        uses: actions/download-artifact@v7\n",
            "      - name: Download the shared TSan build\n"
            "        run: echo the shard builds nothing\n"),
            "download the lane's shared build")

    def test_shards_must_fetch_the_wrap_subprojects(self):
        self.rejects(self.mutate_block(
            TSAN_LANES[0][1],
            "      - name: Fetch the wrap subprojects\n"
            "        run: meson subprojects download\n",
            "      - name: Fetch the wrap subprojects\n"
            "        run: echo the shared tree carries them\n"),
            "wrap subprojects")

    def test_build_must_ship_without_objects(self):
        self.rejects(self.mutate_block(
            TSAN_LANES[0][0],
            "tar --exclude='*.o' -I 'zstd",
            "tar -I 'zstd"),
            "object payloads")

    def test_clang_tsan_build_and_fallback_require_compiler_and_runtime(self):
        for job in ("tsan-clang-build", "tsan-clang-shards"):
            for remaining in ("clang", "libclang-rt-dev"):
                with self.subTest(job=job, remaining=remaining):
                    self.rejects(self.mutate_block(
                        job, " clang libclang-rt-dev zstd\n", f" {remaining} zstd\n"),
                        "install clang and libclang-rt-dev")

    def test_shared_tree_keeps_its_archive_format(self):
        cases = (
            (TSAN_LANES[0][0], "-I 'zstd -T0 -12 --long=31'", "-z", "zstd archive"),
            (TSAN_LANES[0][0], "-12 --long=31'", "-12'", "zstd archive"),
            (TSAN_LANES[0][1], "-I 'zstd -d --long=31'", "-I 'zstd -d'", "extract"),
            (TSAN_LANES[1][0], "          overwrite: true\n", "", "re-run"),
            (TSAN_LANES[0][0], "          retention-days: 7\n", "          retention-days: 1\n",
             "outlive a day"),
            (TSAN_LANES[1][0], " libclang-rt-dev zstd\n", " libclang-rt-dev\n", "install zstd"),
            (TSAN_LANES[1][1], " libclang-rt-dev zstd\n", " libclang-rt-dev\n", "install zstd"),
        )
        for job, old, new, message in cases:
            with self.subTest(job=job, old=old):
                self.rejects(self.mutate_block(job, old, new), message)

    def test_build_must_guard_the_artifact_ceiling(self):
        self.rejects(self.mutate_block(
            TSAN_LANES[0][0],
            'if [ "$size" -gt 1900000000 ]; then',
            'if [ "$size" -gt 999999999 ]; then'),
            "artifact ceiling")

    def test_test_step_keeps_the_multiplier(self):
        self.rejects(self.mutate_block(
            TSAN_LANES[0][1],
            "meson test -C builddir-tsan --timeout-multiplier 8 "
            "--no-rebuild --no-suite tsan-pr-exempt --slice ${{ matrix.shard }}/3 --print-errorlogs",
            "meson test -C builddir-tsan "
            "--no-rebuild --no-suite tsan-pr-exempt --slice ${{ matrix.shard }}/3 --print-errorlogs"),
            "multiplier")

    def test_shards_bound_concurrent_tests(self):
        for _build, shards_job, *_rest in TSAN_LANES:
            for replacement in ("", " --num-processes 8"):
                with self.subTest(job=shards_job, replacement=replacement):
                    self.rejects(self.mutate_block(shards_job, " --num-processes 4",
                                                   replacement), "process limit")

    def test_test_step_must_slice(self):
        self.rejects(self.mutate_block(
            TSAN_LANES[0][1],
            "meson test -C builddir-tsan --timeout-multiplier 8 "
            "--no-rebuild --no-suite tsan-pr-exempt --slice ${{ matrix.shard }}/3 --print-errorlogs",
            "meson test -C builddir-tsan --timeout-multiplier 8 "
            "--no-suite tsan-pr-exempt --print-errorlogs"),
            "sliced")

    def test_test_step_must_not_rebuild(self):
        self.rejects(self.mutate_block(
            TSAN_LANES[0][1],
            "meson test -C builddir-tsan --timeout-multiplier 8 "
            "--no-rebuild --no-suite tsan-pr-exempt --slice ${{ matrix.shard }}/3 --print-errorlogs",
            "meson test -C builddir-tsan --timeout-multiplier 8 "
            "--no-suite tsan-pr-exempt --slice ${{ matrix.shard }}/3 --print-errorlogs"),
            "shared tree")

    def test_test_step_rejects_a_suite_filter(self):
        self.rejects(self.mutate_block(
            TSAN_LANES[0][1],
            "--slice ${{ matrix.shard }}/3 --print-errorlogs",
            "--slice ${{ matrix.shard }}/3 --suite unit --print-errorlogs"),
            "sliced")

    def test_build_primary_waits_for_no_tsan_job(self):
        for job in PARALLEL_BUILD_JOBS:
            for needs in ("[tsan-gcc, lint, build-scope]", "[tsan-clang, build-scope]",
                          "[tsan-native, build-scope]"):
                with self.subTest(job=job, needs=needs):
                    self.rejects(self.mutate_block(
                        job, "    needs: [lint, build-scope]\n", f"    needs: {needs}\n"),
                        f"{job} must not wait for any TSan job")
        # Re-serializing any build job behind build-primary or build-arm/build-mbedtls must fail.
        for job, serial in (
            ("build-arm", "[build-primary, build-scope]"),
            ("build-mbedtls", "[build-primary, build-scope]"),
            ("build-matrix", "[build-arm, build-mbedtls, build-scope]"),
            ("build-linux-clang-shards", "[build-arm, build-mbedtls, build-scope]"),
        ):
            with self.subTest(job=job, serial=serial):
                self.rejects(self.mutate_block(
                    job, "    needs: [lint, build-scope]\n", f"    needs: {serial}\n"),
                    f"lint must release {job} in parallel")
        # A needs form the check cannot read is refused, not read as none.
        block = job_block(self.text, "build-arm")
        mutated = self.text.replace(block, block.replace(
            "    needs: [lint, build-scope]\n",
            "    needs:\n      - build-primary\n      - tsan-gcc\n", 1), 1)
        self.rejects(mutated, "cannot read")

    def test_lanes_exclude_exactly_the_exempt_suite(self):
        for _build, job, *_rest in TSAN_LANES:
            with self.subTest(job=job, change="test step keeps every test"):
                self.rejects(self.mutate_block(job, "--no-suite tsan-pr-exempt --slice",
                                               "--slice"), "exempt suite")
            with self.subTest(job=job, change="plan records no exclusion"):
                self.rejects(self.mutate_block(job, '--no-suite tsan-pr-exempt\n          --out',
                                               '\n          --out'), "exempt suite")
            with self.subTest(job=job, change="another suite"):
                self.rejects(self.mutate_block(job, "--no-suite tsan-pr-exempt --slice",
                                               "--no-suite unit --slice"), "exempt suite")

    def test_exemption_probe_is_pinned(self):
        primary = "build-primary"
        cases = {
            "main test step": ("--print-errorlogs --no-suite tsan-pr-exempt --no-suite tidy --num-processes 4\n",
                               "--print-errorlogs --no-suite tidy --num-processes 4\n"),
            "main test workers": ("--no-suite tsan-pr-exempt --no-suite tidy --num-processes 4\n",
                                  "--no-suite tsan-pr-exempt --no-suite tidy\n"),
            "drop no-suite tidy": ("--print-errorlogs --no-suite tsan-pr-exempt --no-suite tidy --num-processes 4\n",
                                   "--print-errorlogs --no-suite tsan-pr-exempt --num-processes 4\n"),
            "absolute probe wrapper": ('--wrapper "python3 ${{ github.workspace }}/scripts',
                                       '--wrapper "python3 scripts'),
            "absolute probe directory": ("WL_TSAN_EXEMPT_PROBE_DIR: ${{ runner.temp }}/",
                                         "WL_TSAN_EXEMPT_PROBE_DIR: "),
            "main testlog": ("--logbase tsan-exempt\n", "\n"),
            "advisory": ("      - name: Prove TSan exemptions\n",
                         "      - name: Prove TSan exemptions\n        continue-on-error: true\n"),
            "lost": ("--control wirelog:tdd_channel", "--control wirelog:other"),
            "missing allow-missing-suite": ("            --allow-missing-suite examples \\\n", ""),
            "extra allow-missing-suite": (
                "            --allow-missing-suite examples \\\n",
                "            --allow-missing-suite examples \\\n"
                "            --allow-missing-suite unit \\\n"),
            "prove masked": ('--run-attempt "${{ github.run_attempt }}"\n',
                             '--run-attempt "${{ github.run_attempt }}" || true\n'),
            "upload conditional": ("          name: tsan-exempt-proof\n",
                                   "          name: tsan-exempt-proof\n        if: success()\n"),
            "proof renamed": ("          name: tsan-exempt-proof\n",
                              "          name: tsan-proof\n"),
            "evidence read": ("      - name: Prove TSan exemptions\n",
                              "      - name: Fetch\n        uses: actions/download-artifact@v7\n"
                              "        with:\n          name: tsan-gcc-shard-1\n\n"
                              "      - name: Prove TSan exemptions\n"),
            "strace": (" b3sum strace\n", " b3sum\n"),
            "k3 extra-log": ("check-k3-providers.py linux builddir --extra-log tsan-exempt-python3\n",
                             "check-k3-providers.py linux builddir\n"),
            "tsan-exempt-python3.json": ("--extra-log tsan-exempt-python3\n",
                                         "--extra-log tsan-exempt\n"),
            "tidy conditional": ("      - name: clang-tidy ratchet gate\n",
                                 "      - name: clang-tidy ratchet gate\n        if: false\n"),
            "tidy advisory": ("      - name: clang-tidy ratchet gate\n",
                              "      - name: clang-tidy ratchet gate\n        continue-on-error: true\n"),
            "tidy required env": ('          WIRELOG_TIDY_REQUIRED: "1"\n',
                                  '          WIRELOG_TIDY_REQUIRED: "0"\n'),
            "tidy suite command": ("meson test -C builddir --suite tidy --print-errorlogs",
                                   "meson test -C builddir --suite unit --print-errorlogs"),
        }
        for message, (old, new) in cases.items():
            with self.subTest(message=message):
                mutated = self.mutate_block(primary, old, new)
                with self.assertRaises(AssertionError):
                    validate(mutated)
        # Reordering K3 after clang-tidy ratchet gate must fail.
        with self.subTest(message="k3 after clang-tidy"):
            block = job_block(self.text, primary)
            k3_step = step_block(block, "Verify K3 portable provider results")
            tidy_step = step_block(block, "clang-tidy ratchet gate")
            reordered = block.replace(k3_step, "", 1).replace(
                tidy_step, tidy_step + "\n" + k3_step, 1)
            mutated = self.text.replace(block, reordered, 1)
            with self.assertRaisesRegex(AssertionError, "before clang-tidy"):
                validate(mutated)

    def test_exemption_match_is_pinned(self):
        job = "tsan-exempt-verify"
        cases = {
            "needs the proof": ("needs: [build-primary, tsan-gcc, tsan-clang, build-scope]",
                                "needs: [tsan-gcc, tsan-clang, build-scope]"),
            "needs a lane": ("needs: [build-primary, tsan-gcc, tsan-clang, build-scope]",
                             "needs: [build-primary, tsan-gcc, build-scope]"),
            "always": ("${{ always() && needs.build-scope", "${{ needs.build-scope"),
            "gate": ('|| [ "$CLANG_RESULT" != success ]', ""),
            "proof by name": ("          name: tsan-exempt-proof\n",
                              "          pattern: tsan-exempt-proof*\n"),
            "other run": ("          name: tsan-clang-shard-1\n",
                          "          name: tsan-clang-shard-1\n          run-id: 1\n"),
            "clang lane": ("--evidence tsan-exempt-evidence/clang\n", "\n"),
            "attempt": ('--run-attempt "${{ github.run_attempt }}"', '--run-attempt "1"'),
            "masked": ('--run-attempt "${{ github.run_attempt }}"',
                       '--run-attempt "${{ github.run_attempt }}" || true'),
            "advisory": ("      - name: Match TSan exemptions\n",
                         "      - name: Match TSan exemptions\n        continue-on-error: true\n"),
            "gate and": ('] \\\n              || [ "$CLANG_RESULT"', '] \\\n              && [ "$CLANG_RESULT"'),
            "gate first or": ('[ "$PRIMARY_RESULT" != success ] ||', '[ "$PRIMARY_RESULT" != success ] &&'),
            "gate skipped": ("      - name: Require the proof and both TSan lanes to succeed\n",
                             "      - name: Require the proof and both TSan lanes to succeed\n        if: false\n"),
            "gate passes": ("            exit 1\n", "            exit 0\n            exit 1\n"),
            "shared tree": ("      - name: Match TSan exemptions\n",
                            "      - name: Download the shared TSan build\n"
                            "        uses: actions/download-artifact@v7\n"
                            "        with:\n"
                            "          name: tsan-gcc-build\n"
                            "          path: tsan-gcc-build\n\n"
                            "      - name: Match TSan exemptions\n"),
            "quoted fetch": ("      - name: Match TSan exemptions\n",
                             "      - uses: 'actions/download-artifact@v7'\n"
                             "        with:\n"
                             "          name: tsan-gcc-build\n\n"
                             "      - name: Match TSan exemptions\n"),
            "gh fetch": ("      - name: Match TSan exemptions\n",
                         "      - name: Fetch the shared TSan build\n"
                         "        run: gh run download ${{ github.run_id }} -n tsan-gcc-build\n\n"
                         "      - name: Match TSan exemptions\n"),
            "job advisory": ("    timeout-minutes: 10\n    steps:\n      - name: Require the proof",
                             "    timeout-minutes: 10\n    continue-on-error: true\n    steps:\n      - name: Require the proof"),
        }
        for message, (old, new) in cases.items():
            with self.subTest(message=message):
                mutated = self.mutate_block(job, old, new)
                with self.assertRaises(AssertionError):
                    validate(mutated)

    def test_lane_name_states_shard_count(self):
        self.rejects(self.mutate_block(
            TSAN_LANES[1][1],
            "TSan / ubuntu-26.04 / clang / shard ${{ matrix.shard }} of 3",
            "TSan / ubuntu-26.04 / clang / shard ${{ matrix.shard }} of 2"),
            "state the shard count")

    def test_collecting_keeps_context_name(self):
        self.rejects(self.mutate_block(
            TSAN_LANES[0][2],
            "    name: TSan / ubuntu-26.04 / gcc\n",
            "    name: TSan / ubuntu-26.04 / gcc / all\n"),
            "stable context")

    def test_aggregate_count_must_agree(self):
        self.rejects(self.mutate_block(
            TSAN_LANES[1][2],
            "aggregate --count 3",
            "aggregate --count 5"),
            "same shard count")

    def test_collectors_run_for_required_builds_even_after_cancel(self):
        for _build, shards, collector, *_rest in TSAN_LANES:
            self.rejects(self.mutate_block(collector, "always()", "!cancelled()"), "must run")
            self.rejects(self.mutate_block(shards, "        env:\n          TSAN_OPTIONS:",
                                           "        shell: false\n        env:\n          TSAN_OPTIONS:"),
                         "shell override")

    def test_collector_binds_the_manifest_and_run(self):
        for _build, _shards, collector, *_rest in TSAN_LANES:
            self.rejects(self.mutate_block(collector, "--run-id", "--unused"), "bind compiler")

    def test_sliced_jobs_install_pinned_meson_before_configuring(self):
        jobs = [(SHARD_JOB, "meson setup ")]
        jobs += [(lane[0], "meson setup ") for lane in TSAN_LANES]
        jobs += [(lane[1], "meson test ") for lane in TSAN_LANES]
        for name, first_use in jobs:
            with self.subTest(job=name):
                job = job_block(self.text, name)
                deps = step_block(job, "Install dependencies")
                pin = step_block(job, "Install pinned Meson")
                self.assertIn("ninja-build", deps)
                self.assertIn("        uses: ./.github/actions/setup-meson\n", pin)
                self.assertNotIn("        if:", pin)
                self.assertLess(job.index(deps), job.index(pin))
                self.assertLess(job.index(pin), job.index(first_use))

    def test_download_pattern_matches_lane(self):
        self.rejects(self.mutate_block(
            TSAN_LANES[0][2],
            "pattern: tsan-gcc-shard-*",
            "pattern: tsan-clang-shard-*"),
            "download every shard")


class CiPrLtoCostTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.workflow = WORKFLOW.read_text(encoding="utf-8")
        cls.tests = TEST_MESON.read_text(encoding="utf-8")
        cls.project = PROJECT_MESON.read_text(encoding="utf-8")

    def test_actual_profiles_and_archives(self):
        validate_archives(self.tests)
        validate_profiles(self.workflow, self.project)

    def test_each_archive_requires_native_objects(self):
        for name in ("testlib_prod", "testlib_prod_memory_hooks",
                     "radix_workspace_hook_lib"):
            with self.subTest(archive=name):
                block = library(self.tests, name)
                mutated = self.tests.replace(block, block.replace("'b_lto=false'", "'b_lto=true'"))
                with self.assertRaisesRegex(AssertionError, "native objects"):
                    validate_archives(mutated)

    def test_unity_extraction_cannot_be_enabled(self):
        mutated = self.tests.replace("'unity=off'", "'unity=on'", 1)
        with self.assertRaisesRegex(AssertionError, "preserve extraction"):
            validate_archives(mutated)

    def test_memory_replacements_cannot_extract_originals(self):
        mutated = self.tests.replace("extract_objects(testlib_prod_memory_common_src)",
                                     "extract_objects(testlib_prod_src)")
        with self.assertRaisesRegex(AssertionError, "only common"):
            validate_archives(mutated)

    def test_duplicate_native_archive_is_rejected(self):
        mutated = self.tests + "\nunused = static_library('testlib_prod_no_lto', [])\n"
        with self.assertRaisesRegex(AssertionError, "duplicate native"):
            validate_archives(mutated)

    def test_memory_fixture_cannot_link_both_implementations(self):
        mutated = self.tests.replace("link_with: [testlib_prod_memory_hooks]",
                                     "link_with: [testlib_prod_memory_hooks, testlib_prod]", 1)
        with self.assertRaisesRegex(AssertionError, "original governor/control"):
            validate_archives(mutated)

    def test_sanitizer_requires_its_own_override(self):
        mutated = self.workflow.replace("          -Db_lto=false\n", "", 1)
        self.assertNotEqual(mutated, self.workflow)
        with self.assertRaisesRegex(AssertionError, "sanitizer Configure"):
            validate_profiles(mutated, self.project)

    def test_primary_override_is_rejected(self):
        mutated = self.workflow.replace(
            "run: meson setup builddir -Dtests=true -DmbedTLS=disabled",
            "run: meson setup builddir -Dtests=true -DmbedTLS=disabled -Db_lto=false", 1)
        with self.assertRaisesRegex(AssertionError, "primary production"):
            validate_profiles(mutated, self.project)

    def test_production_default_cannot_be_disabled(self):
        mutated = self.project.replace("'b_lto=true'", "'b_lto=false'", 1)
        with self.assertRaisesRegex(AssertionError, "production default"):
            validate_profiles(self.workflow, mutated)


class TidySchedulingTests(unittest.TestCase):
    FLAG = "priority: 100,\n       is_parallel: false)"
    MESSAGE = "must stay is_parallel: false"

    @classmethod
    def setUpClass(cls):
        cls.tests = TEST_MESON.read_text(encoding="utf-8")

    def mutate(self, text, old, new):
        self.assertEqual(text.count(old), 1, old)
        mutated = text.replace(old, new)
        self.assertNotEqual(mutated, text)
        return mutated

    def rejects(self, mutated):
        with self.assertRaisesRegex(AssertionError, self.MESSAGE):
            validate_tidy_scheduling(mutated)

    def test_actual_ratchet_scheduling(self):
        validate_tidy_scheduling(self.tests)

    def test_parallel_ratchet_is_rejected(self):
        self.rejects(self.mutate(self.tests, self.FLAG, "priority: 100)"))

    def test_explicit_true_is_rejected(self):
        self.rejects(self.mutate(self.tests, self.FLAG,
                                 "priority: 100,\n       is_parallel: true)"))

    def test_commented_flag_is_rejected(self):
        self.rejects(self.mutate(
            self.tests, self.FLAG,
            "priority: 100,\n       # is_parallel: false\n       )"))

    def test_flag_in_a_string_is_rejected(self):
        self.rejects(self.mutate(
            self.tests, self.FLAG,
            "priority: 100,\n       env: ['is_parallel: false'])"))

    def test_flag_on_sibling_does_not_count(self):
        mutated = self.mutate(self.tests, self.FLAG, "priority: 100)")
        mutated = self.mutate(mutated, "timeout: 300,\n       priority: 100)",
                              "timeout: 300,\n       priority: 100,\n"
                              "       is_parallel: false)")
        self.rejects(mutated)


if __name__ == "__main__":
    unittest.main()
