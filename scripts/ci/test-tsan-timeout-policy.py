#!/usr/bin/env python3
"""Check the published POSIX TSan timeout policy for each workflow and compiler.

Issue #1728.  Runtime POSIX TSan legs run the whole suite under a sanitizer
that makes some tests approach their declared Meson budget, so they run with
an explicit timeout multiplier.  The PR legs leave out only the thread-free
suite tsan-pr-exempt (#2473).  This gate pins the full test command for each
leg.

Like its sibling scripts/ci/test-ci-pr-build-timeouts.py this is deliberately
a structural check rather than a general YAML parser: it keeps the abi suite
free of a third-party dependency on Windows, and the thing being asserted is
literal command text that a YAML round-trip would normalise away.

Two separate build directories matter and must not be confused:

  builddir-tsan          runtime POSIX TSan, whole suite (PR: all but
                         tsan-pr-exempt), multiplier REQUIRED
  builddir-tsan-native   compile smoke with -Dthreads=native, one test,
                         multiplier FORBIDDEN (#1728 preserves it unchanged)

`-` is not a word character, so a `\\b` anchor after "builddir-tsan" would
also match "builddir-tsan-native" and this gate would scale the very leg it
exists to protect.  The negative lookahead below is load-bearing.
"""

from pathlib import Path
import re
import shlex
import unittest


REPO = Path(__file__).resolve().parents[2]
WORKFLOW_DIR = REPO / ".github/workflows"
THREADING_DOC = REPO / "docs/THREADING.md"

TIER1_LINUX_MULTIPLIER = 16
TIER1_MACOS_MULTIPLIER = 16
PR_MULTIPLIER = 8
MAIN_MULTIPLIER = 8
# Meson accepts both spellings.  main uses the long one; accept either so a
# maintainer who reaches for `-t` is not blocked, but pin the VALUE so the
# legs cannot drift apart or away from the documented number.
MULTIPLIER_RE = re.compile(r"(?:--timeout-multiplier[= ]|-t )(\S+)")
# Tier 1 (release) runs its whole suite in shard jobs that each build their
# own tree: fourteen slices on x64 gcc and ten on every other lane; macOS
# caps its processes at min(4, CPUs) in a step.  The lanes and counts are
# pinned in scripts/ci/test-tier1-sanitizers-contract.py.
TIER1_LINUX_COMMAND = (
    f"meson test -C builddir-tsan --timeout-multiplier {TIER1_LINUX_MULTIPLIER} "
    "--no-rebuild --slice ${{ matrix.shard }}/${{ matrix.count }} --print-errorlogs "
    "--num-processes 4")
TIER1_MACOS_COMMAND = (
    f"meson test -C builddir-tsan --timeout-multiplier {TIER1_MACOS_MULTIPLIER} "
    "--no-rebuild --slice ${{ matrix.shard }}/10 --print-errorlogs "
    "--num-processes ${{ steps.procs.outputs.count }}")
TIER1 = {"tsan-linux": (TIER1_LINUX_MULTIPLIER, TIER1_LINUX_COMMAND),
         "tsan-macos": (TIER1_MACOS_MULTIPLIER, TIER1_MACOS_COMMAND)}
# ci-pr's gating TSan legs run sharded over a build tree the lane's build job
# ships once: the whole suite except the thread-free suite tsan-pr-exempt
# (#2473), plus one positional slice per shard and `--no-rebuild` (a shard
# must never rebuild; the tree is shipped without the object payloads).
# Main and Tier 1 slice their complete inventory.  That the slices cover
# every scheduled test is proven by check-test-shards.py, and that the PR's
# excluded tests create no thread by check-tsan-exemptions.py: prove in
# build-primary, match in tsan-exempt-verify (see
# scripts/ci/test-ci-pr-build-timeouts.py::validate_tsan_shards).
PR_EXCLUSION = "--no-suite tsan-pr-exempt"
PR_COMMAND = (
    f"meson test -C builddir-tsan --timeout-multiplier {PR_MULTIPLIER} "
    f"--no-rebuild {PR_EXCLUSION} --slice ${{{{ matrix.shard }}}}/3 --print-errorlogs --num-processes 4")
MAIN_COMMAND = (
    f"meson test -C builddir-tsan --timeout-multiplier {MAIN_MULTIPLIER} "
    "--no-rebuild --slice ${{ matrix.shard }}/${{ env.TSAN_COUNT }} --print-errorlogs --num-processes 4")
NATIVE_COMMAND = (
    "meson test -C builddir-tsan-native threading_doc --print-errorlogs")

# One runtime invocation per gating workflow.  A workflow absent from this
# mapping must contribute none, so a new unscaled leg written in the
# canonical form cannot appear quietly.  Equivalent spellings a shell would
# accept -- `-C ./builddir-tsan`, a quoted path, `cd` then `meson test` --
# are outside the pattern by construction; the contract here is that an
# existing leg cannot be reverted, not that every possible way to write a
# new one is policed.
RUNTIME_LEGS = {
    # ci-pr carries two sharded legs (gcc and clang), so two whole-suite
    # (sliced) invocations; Tier 1 carries one per multiplier (Linux and
    # macOS); ci-main carries one.
    "ci-pr.yml": 2,
    "ci-main.yml": 1,
    "tier1-sanitizers.yml": 2,
}

# Runtime TSan configurations per gating workflow.  Each ci-pr lane
# configures in its build job and again in its shards' rebuild steps, which
# run only on a runner whose workspace differs from the build job's and which
# test-ci-pr-build-timeouts.py pins identical to the build job's.  Each
# Tier 1 TSan job configures its own tree in every shard.
RUNTIME_SETUPS = {
    "ci-pr.yml": 4,
    "ci-main.yml": 2,
    "tier1-sanitizers.yml": 2,
}

RUNTIME_RE = re.compile(r"meson test -C builddir-tsan(?![\w-])[^\n]*")
NATIVE_RE = re.compile(r"meson test -C builddir-tsan-native[^\n]*")


def runtime_invocations(text: str) -> list:
    return RUNTIME_RE.findall(text)


def runtime_setups(text: str) -> list:
    """Read canonical literal/folded setup flags, excluding the native prefix."""
    lines = text.splitlines()
    commands = []
    pattern = re.compile(r"meson setup builddir-tsan(?![\w-])")
    for index, line in enumerate(lines):
        match = pattern.search(line)
        if not match:
            continue
        parts = [line[match.start():].rstrip(" \\")]
        for continuation in lines[index + 1:]:
            flags = continuation.strip()
            if not flags.startswith(("-D", "--")):
                break
            parts.append(flags.rstrip(" \\"))
        commands.append(" ".join(parts))
    return commands


def job_of(text: str, position: int) -> str:
    """The id of the job whose block contains `position`."""
    jobs = re.findall(r"^  ([\w-]+):\n", text[:position], re.MULTILINE)
    return jobs[-1] if jobs else ""


def validate(sources: dict, doc: str) -> None:
    """@sources maps workflow basename to its text; @doc is THREADING.md."""
    setup_counts = {}
    for name, text in sorted(sources.items()):
        setups = runtime_setups(text)
        if setups:
            setup_counts[name] = len(setups)
        for setup in setups:
            tokens = shlex.split(setup)
            for required in ("-Db_sanitize=thread", "-Dthreads=posix",
                             "-Doptimization=1", "--buildtype=debug"):
                option = required.split("=", 1)[0] + "="
                assert [token for token in tokens if token.startswith(option)] == [required], (
                    f"{name}: runtime TSan profile requires {required!r}: "
                    f"{setup!r}")
            assert not any("NDEBUG" in token or token in (
                "-Ddebug=false", "-Db_ndebug=true") for token in tokens), (
                    f"{name}: runtime TSan profile must retain debug/assertions")
    assert setup_counts == RUNTIME_SETUPS, (
        f"expected the runtime TSan setups {RUNTIME_SETUPS!r} per gating "
        f"workflow, found {setup_counts!r}")

    counts = {}
    for name, text in sorted(sources.items()):
        found = runtime_invocations(text)
        if found:
            counts[name] = len(found)
        for match in RUNTIME_RE.finditer(text):
            command = match.group()
            # Distinguish the two ways a leg goes wrong, so the failure names
            # the actual defect: a reverted leg carries no multiplier at all,
            # a drifted one carries the wrong number.
            multiplier = MULTIPLIER_RE.search(command)
            assert multiplier, (
                f"{name}: unscaled runtime TSan invocation, every leg must "
                f"carry its timeout multiplier: {command!r}")
            job = job_of(text, match.start())
            tier1 = TIER1.get(job) if name == "tier1-sanitizers.yml" else None
            assert name in ("ci-pr.yml", "ci-main.yml") or tier1, (
                f"{name}: runtime TSan invocation outside a known leg (job {job!r}): "
                f"{command!r}")
            factor = {"ci-pr.yml": PR_MULTIPLIER,
                      "ci-main.yml": MAIN_MULTIPLIER}.get(name) or tier1[0]
            assert multiplier[1] == str(factor), (
                f"{name}: runtime TSan multiplier must be exactly "
                f"{factor}, found {multiplier[1]!r}; update "
                f"docs/THREADING.md together with the workflows")

            for required in ("-C builddir-tsan", "--print-errorlogs"):
                assert required in command, (
                    f"{name}: runtime TSan invocation lost {required!r}: "
                    f"{command!r}")

            expected = {"ci-pr.yml": PR_COMMAND,
                        "ci-main.yml": MAIN_COMMAND}.get(name) or tier1[1]
            normalized = MULTIPLIER_RE.sub(f"--timeout-multiplier {multiplier[1]}", command)
            if tier1:
                assert re.search(r" --slice \$\{\{ matrix\.shard \}\}/"
                                 r"(\d+|\$\{\{ matrix\.count \}\}) ", command), (
                    f"{name}: Tier 1 must slice its whole suite across shards: {command!r}")
            assert normalized == expected, f"{name}: runtime TSan must run the whole suite: {command!r}"
            step = "run: " + command + "\n        env:\n          TSAN_OPTIONS: halt_on_error=1:second_deadlock_stack=1\n"
            start = text.rfind("\n", 0, match.start()) + 1
            assert text[start:].startswith("        " + step), f"{name}: runtime command and TSan options must remain intact"

    assert counts == RUNTIME_LEGS, (
        f"expected exactly one runtime TSan invocation per gating workflow "
        f"{RUNTIME_LEGS!r}, found {counts!r}")

    for compiler in ("gcc", "clang"):
        job = re.search(rf"^  tsan-{compiler}-shards:\n(.*?)(?=^  \S|\Z)",
                        sources["ci-pr.yml"], re.MULTILINE | re.DOTALL)
        assert job and runtime_invocations(job[1]) == [PR_COMMAND], (
            f"{compiler}: expected the matrix slice only inside its PR runtime shard job")

    native = [command
              for name, text in sorted(sources.items())
              for command in NATIVE_RE.findall(text)
              if name == "ci-pr.yml"]
    elsewhere = [name
                 for name, text in sorted(sources.items())
                 if name != "ci-pr.yml" and NATIVE_RE.search(text)]
    assert not elsewhere, (
        f"native compile-smoke leg must live only in ci-pr.yml, also found "
        f"in {elsewhere!r}")
    assert len(native) == 1, (
        f"missing native compile-smoke leg in ci-pr.yml, found {native!r}")
    assert native[0] == NATIVE_COMMAND, (
        f"native compile-smoke leg must not be scaled and must not change: "
        f"{native[0]!r}")

    # Require the documented factor to match its specific lane.
    for lane, factor in (("PR GCC", PR_MULTIPLIER), ("PR Clang", PR_MULTIPLIER),
                         ("Main", MAIN_MULTIPLIER), ("Tier 1 Linux", TIER1_LINUX_MULTIPLIER),
                         ("Tier 1 macOS", TIER1_MACOS_MULTIPLIER)):
        assert f"| {lane} | `--timeout-multiplier {factor}` |" in doc, (
            f"docs/THREADING.md must document the {lane} multiplier")


def read_sources() -> dict:
    return {path.name: path.read_text(encoding="utf-8")
            for path in sorted(WORKFLOW_DIR.glob("*.yml"))}


def main_builds_wait(job):
    """A Main TSan build starts only after the whole ASan/UBSan phase."""
    return ("\n    needs: [sanitizer-matrix, sanitizer-gcc, sanitizer-clang]\n" in job
            and "\n    if: always() && !cancelled()\n" in job)


class TsanTimeoutPolicyTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.sources = read_sources()
        cls.doc = THREADING_DOC.read_text(encoding="utf-8")

    def mutate(self, name, old, new, count=1):
        sources = dict(self.sources)
        assert old in sources[name], f"fixture drift: {old!r} absent"
        sources[name] = sources[name].replace(old, new, count)
        return sources

    def test_actual_workflows(self):
        validate(self.sources, self.doc)

    def test_main_shard_deadlines(self):
        text = self.sources["ci-main.yml"]
        for compiler in ("gcc", "clang"):
            job = re.search(rf"^  tsan-{compiler}-shards:\n(.*?)(?=^  \S|\Z)",
                            text, re.MULTILINE | re.DOTALL)
            self.assertIsNotNone(job)
            self.assertRegex(job[1], r"(?m)^    timeout-minutes: 600$")
            if compiler == "clang":
                self.assertIn("    steps: *main-tsan-shards", job[1])
            else:
                self.assertIn("    steps: &main-tsan-shards", job[1])
                self.assertIn("        timeout-minutes: ${{ startsWith(runner.name, "
                              "'semantic-reasoning-i401-') && 360 || 240 }}\n"
                              "        run: " + MAIN_COMMAND, job[1])

    def test_main_builds_wait_for_advisory_sanitizers(self):
        for compiler in ("gcc", "clang"):
            with self.subTest(compiler=compiler):
                job_name = f"tsan-{compiler}-build"
                job = re.search(rf"^  {job_name}:\n(.*?)(?=^  \S|\Z)",
                                self.sources["ci-main.yml"], re.MULTILINE | re.DOTALL)
                self.assertIsNotNone(job)
                self.assertTrue(main_builds_wait(job[1]))
                # Every ASan/UBSan job, and both conditions, are load-bearing.
                for old, new in (
                        ("sanitizer-matrix, ", ""), (", sanitizer-gcc,", ","),
                        (", sanitizer-clang]", "]"),
                        ("    if: always() && !cancelled()\n", "")):
                    self.assertEqual(job[1].count(old), 1, old)
                    self.assertFalse(main_builds_wait(job[1].replace(old, new, 1)),
                                     old)

    def test_main_shard_matrix_matches_build_and_collector(self):
        workflow = self.sources["ci-main.yml"]
        for compiler, count in (("gcc", 8), ("clang", 6)):
            for suffix in ("-build", "-shards", ""):
                job_id = f"tsan-{compiler}{suffix}"
                with self.subTest(job=job_id):
                    job = re.search(rf"^  {job_id}:\n(.*?)(?=^  \S|\Z)",
                                    workflow, re.MULTILINE | re.DOTALL)
                    self.assertIsNotNone(job)
                    self.assertEqual(re.findall(r"^      TSAN_COUNT: (\d+)$",
                                                job[1], re.MULTILINE), [str(count)])
                    if suffix == "-shards":
                        display = f"TSan / ubuntu-26.04 / {compiler} / shard ${{{{ matrix.shard }}}} of {count}"
                        self.assertTrue(job[1].startswith(f"    name: {display}\n"))
                        self.assertIn(f"\n        shard: {list(range(1, count + 1))}\n", job[1])

    def test_unscaled_revert_is_rejected(self):
        for job, (factor, command) in TIER1.items():
            with self.subTest(job=job):
                sources = self.mutate("tier1-sanitizers.yml", command,
                                      command.replace(f" --timeout-multiplier {factor}", ""))
                with self.assertRaisesRegex(AssertionError, "unscaled"):
                    validate(sources, self.doc)

    def test_partial_revert_in_one_workflow_is_rejected(self):
        sources = self.mutate("ci-main.yml", MAIN_COMMAND,
                              MAIN_COMMAND.replace(f" --timeout-multiplier {MAIN_MULTIPLIER}", ""))
        with self.assertRaisesRegex(AssertionError, "unscaled"):
            validate(sources, self.doc)

    def test_different_multiplier_is_rejected(self):
        for factor in (TIER1_LINUX_MULTIPLIER, 5):
            with self.subTest(factor=factor):
                sources = self.mutate("ci-pr.yml", PR_COMMAND, PR_COMMAND.replace(
                    f"--timeout-multiplier {PR_MULTIPLIER}", f"-t {factor}"))
                with self.assertRaisesRegex(AssertionError, "exactly"):
                    validate(sources, self.doc)

    def test_main_and_tier1_reject_wrong_allowance(self):
        cases = (
            ("ci-main.yml", MAIN_COMMAND, MAIN_MULTIPLIER, TIER1_LINUX_MULTIPLIER),
            ("tier1-sanitizers.yml", TIER1_LINUX_COMMAND, TIER1_LINUX_MULTIPLIER, PR_MULTIPLIER),
            ("tier1-sanitizers.yml", TIER1_MACOS_COMMAND, TIER1_MACOS_MULTIPLIER, 12),
        )
        for name, original, expected_factor, wrong_factor in cases:
            with self.subTest(workflow=name, factor=expected_factor):
                wrong = original.replace(
                    f"--timeout-multiplier {expected_factor}",
                    f"--timeout-multiplier {wrong_factor}")
                with self.assertRaisesRegex(AssertionError, "exactly"):
                    validate(self.mutate(name, original, wrong), self.doc)

    def test_unexpected_slice_or_filter_is_rejected(self):
        for name in ("ci-main.yml", "tier1-sanitizers.yml", "ci-pr.yml"):
            original = {"ci-main.yml": MAIN_COMMAND, "ci-pr.yml": PR_COMMAND}.get(
                name, TIER1_LINUX_COMMAND)
            for addition in (" --slice 1/2", " --slice 1/2 --slice 1/2", " --no-suite tsan-pr-exempt", " || true"):
                with self.subTest(name=name, addition=addition):
                    with self.assertRaisesRegex(AssertionError, "whole suite"):
                        validate(self.mutate(name, original, original + addition), self.doc)

    def test_tier1_must_slice(self):
        for job, (_, command) in TIER1.items():
            with self.subTest(job=job):
                unsliced = re.sub(r" --slice \S+", "", command)
                self.assertNotEqual(unsliced, command)
                with self.assertRaisesRegex(AssertionError, "Tier 1 must slice"):
                    validate(self.mutate("tier1-sanitizers.yml", command, unsliced), self.doc)

    def test_tier1_multiplier_is_bound_to_its_job(self):
        # Swapping the two jobs' commands keeps both commands in the file;
        # only the job each one sits in can tell.  Both run at 16, so the
        # slice and the process count, not the multiplier, set them apart.
        text = self.sources["tier1-sanitizers.yml"]
        swapped = (text.replace(TIER1_LINUX_COMMAND, "@LINUX@")
                   .replace(TIER1_MACOS_COMMAND, TIER1_LINUX_COMMAND)
                   .replace("@LINUX@", TIER1_MACOS_COMMAND))
        self.assertNotEqual(swapped, text)
        with self.assertRaisesRegex(AssertionError, "exactly|whole suite"):
            validate(dict(self.sources, **{"tier1-sanitizers.yml": swapped}), self.doc)

    def test_tier1_leg_outside_a_known_job_is_rejected(self):
        sources = dict(self.sources)
        sources["tier1-sanitizers.yml"] += (
            "\n  tsan-extra:\n    steps:\n      - name: x\n        run: "
            + TIER1_LINUX_COMMAND + "\n")
        with self.assertRaisesRegex(AssertionError, "outside a known leg"):
            validate(sources, self.doc)

    def test_pr_runtime_options_and_shell_are_bound_to_each_compiler(self):
        for old, new in (("run: " + PR_COMMAND, "run: false || " + PR_COMMAND),
                         ("TSAN_OPTIONS: halt_on_error=1", "TSAN_OPTIONS: halt_on_error=0")):
            with self.subTest(change=new), self.assertRaisesRegex(AssertionError, "intact"):
                validate(self.mutate("ci-pr.yml", old, new), self.doc)

    def test_missing_leg_is_rejected(self):
        sources = self.mutate("ci-main.yml", MAIN_COMMAND, "true")
        with self.assertRaisesRegex(AssertionError, "one runtime TSan"):
            validate(sources, self.doc)

    def test_extra_unscaled_leg_is_rejected(self):
        sources = dict(self.sources)
        sources["ci-nightly-invented.yml"] = (
            "        run: meson test -C builddir-tsan --print-errorlogs\n")
        with self.assertRaisesRegex(AssertionError, "unscaled"):
            validate(sources, self.doc)

    def test_native_smoke_must_not_be_scaled(self):
        sources = self.mutate(
            "ci-pr.yml", NATIVE_COMMAND,
            NATIVE_COMMAND.replace(
                "threading_doc",
                f"threading_doc --timeout-multiplier {TIER1_LINUX_MULTIPLIER}"))
        with self.assertRaisesRegex(AssertionError, "must not be scaled"):
            validate(sources, self.doc)

    def test_native_smoke_must_exist(self):
        sources = self.mutate("ci-pr.yml", NATIVE_COMMAND, "true")
        with self.assertRaisesRegex(AssertionError, "missing native"):
            validate(sources, self.doc)

    def test_native_builddir_is_not_counted_as_runtime(self):
        """The lookahead must keep builddir-tsan-native out of the runtime set."""
        self.assertEqual(
            runtime_invocations(
                "meson test -C builddir-tsan-native threading_doc"), [])

    def test_unrelated_tsan_builddir_is_not_policed(self):
        """perf-nightly.yml runs TSan in build-stress-tsan; leave it alone."""
        for name, text in self.sources.items():
            if name != "perf-nightly.yml":
                continue
            self.assertEqual(runtime_invocations(text), [],
                             "perf-nightly.yml must not be policed")

    def test_runtime_profile_drift_is_rejected(self):
        for name in RUNTIME_LEGS:
            for flag in ("-Doptimization=1", "-Db_sanitize=thread",
                         "-Dthreads=posix", "--buildtype=debug"):
                with self.subTest(workflow=name, flag=flag):
                    sources = dict(self.sources)
                    text = sources[name]
                    start = re.search(r"meson setup builddir-tsan(?![\w-])", text).start()
                    pos = text.index(flag, start)
                    sources[name] = text[:pos] + text[pos:].replace(flag, "", 1)
                    with self.assertRaisesRegex(AssertionError, "runtime TSan profile"):
                        validate(sources, self.doc)

    def test_runtime_profile_override_is_rejected(self):
        sources = self.mutate("ci-pr.yml", "-Doptimization=1",
                              "-Doptimization=1 -Doptimization=0")
        with self.assertRaisesRegex(AssertionError, "runtime TSan profile"):
            validate(sources, self.doc)

    def test_native_setup_is_not_runtime(self):
        self.assertEqual(runtime_setups(
            "meson setup builddir-tsan-native -Db_sanitize=thread"), [])

    def test_pr_lanes_exclude_only_the_exempt_suite(self):
        for old, new in ((PR_EXCLUSION + " ", ""),
                         (PR_EXCLUSION, "--no-suite tsan-pr-exempt --no-suite unit"),
                         (PR_EXCLUSION, "--no-suite unit")):
            with self.subTest(new=new):
                sources = self.mutate("ci-pr.yml", PR_COMMAND,
                                      PR_COMMAND.replace(old, new))
                with self.assertRaisesRegex(AssertionError, "whole suite"):
                    validate(sources, self.doc)

    def test_exclusion_only_in_pr_lanes(self):
        for name in ("ci-main.yml", "tier1-sanitizers.yml"):
            with self.subTest(workflow=name):
                original = MAIN_COMMAND if name == "ci-main.yml" else TIER1_LINUX_COMMAND
                sources = self.mutate(name, original, original + " " + PR_EXCLUSION)
                with self.assertRaisesRegex(AssertionError, "whole suite"):
                    validate(sources, self.doc)

    def test_runtime_filters_are_rejected(self):
        for suffix in (" --suite unit", " evaluation_control", " --exclude smoke"):
            with self.subTest(filter=suffix):
                sources = self.mutate("ci-pr.yml", PR_COMMAND,
                                      PR_COMMAND + suffix)
                with self.assertRaisesRegex(AssertionError, "whole suite"):
                    validate(sources, self.doc)

    def test_assertion_disable_is_rejected(self):
        sources = self.mutate("ci-pr.yml", "-Doptimization=1",
                              "-Doptimization=1 -Db_ndebug=true")
        with self.assertRaisesRegex(AssertionError, "retain debug/assertions"):
            validate(sources, self.doc)

    def test_doc_drift_is_rejected(self):
        for original in (TIER1_LINUX_MULTIPLIER, TIER1_MACOS_MULTIPLIER, PR_MULTIPLIER):
            with self.subTest(factor=original):
                with self.assertRaisesRegex(AssertionError, "must document"):
                    validate(self.sources, self.doc.replace(
                        f"`--timeout-multiplier {original}`", "`-t 2`"))


if __name__ == "__main__":
    unittest.main()
