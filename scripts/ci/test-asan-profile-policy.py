#!/usr/bin/env python3
"""Keep main, PR and release Tier-1 ASan/UBSan on one optimized debug profile.

The grown lifecycle matrices time out in main's unoptimized debug profile.
This contract reads the canonical folded/literal Meson setup commands, like
our TSan policy; it is deliberately not a general YAML or shell parser.
Actual resolved compiler flags and runtime outcomes are validated separately.
"""
from pathlib import Path
import re
import shlex
import unittest

SAN_STEP_TIMEOUT = ("        timeout-minutes: ${{ startsWith(runner.name, "
                    "'semantic-reasoning-i401-') && 360 || 250 }}\n")
ROOT = Path(__file__).resolve().parents[2]
BUILDS = {"ci-main.yml": "builddir", "ci-pr.yml": "builddir-san",
          "tier1-sanitizers.yml": "builddir-san"}
JOBS = {"ci-main.yml": "sanitizer-matrix", "ci-pr.yml": "sanitizer-matrix",
        "tier1-sanitizers.yml": "asan-ubsan"}
REQUIRED = ("-Db_sanitize=address,undefined", "-Db_lundef=false",
            "-Db_lto=false", "-Dtests=true", "-Dexamples=false",
            "--buildtype=debugoptimized")
OPTIONAL = {"-Doptimization": "2", "-Ddebug": "true", "-Db_ndebug": "false"}


def sanitizer_job(text, job):
    jobs = re.findall(r"^  " + re.escape(job) + r":\n(.*?)(?=^  [\w-]+:\n|\Z)",
                      text, re.MULTILINE | re.DOTALL)
    assert len(jobs) == 1, f"expected exactly one {job} job"
    return jobs[0]


def step_block(job, name):
    starts = [m.start() for m in re.finditer(
        r"^      - name: " + re.escape(name) + r"\n", job, re.MULTILINE)]
    assert len(starts) == 1, f"expected exactly one '{name}' step"
    rest = job[starts[0]:]
    end = re.search(r"^      - ", rest[1:], re.MULTILINE)
    return rest if not end else rest[:end.start() + 1]


def code_lines(block):
    return "".join(line for line in block.splitlines(keepends=True)
                   if not line.lstrip().startswith("#"))


def validate_main_shards(text, compiler, label):
    """ci-main.yml runs Linux x64 ASan/UBSan as two advisory shards and a
    collector per compiler; the macOS leg stays in sanitizer-matrix."""
    matrix = sanitizer_job(text, "sanitizer-matrix")
    shards = sanitizer_job(text, f"sanitizer-{compiler}-shards")
    collector = sanitizer_job(text, f"sanitizer-{compiler}")
    assert "- os: ubuntu-26.04\n" not in matrix, \
        f"{label} must run only in its dedicated shards"
    assert "run: &configure_asan_ubsan >\n" in step_block(
        matrix, "Configure with sanitizers")
    assert text.index("&configure_asan_ubsan") < text.index("*configure_asan_ubsan"), \
        "the configure anchor must precede its aliases"
    configure = step_block(shards, "Configure with sanitizers")
    assert "run: *configure_asan_ubsan\n" in configure
    assert f"          CC: {compiler}\n" in configure, f"{label} shards must set CC"
    assert shards.startswith(
        f"    name: Sanitizers / ubuntu-26.04 / {compiler} / shard "
        "${{ matrix.shard }} of 2\n")
    for line in ("    needs: [mbedtls-enabled]\n", "    runs-on: ubuntu-26.04\n",
                 "    continue-on-error: true\n", "    timeout-minutes: 600\n",
                 "      fail-fast: false\n", "        shard: [1, 2]\n"):
        assert line in shards, f"{label} shards: missing {line.strip()}"
    assert "self-hosted" not in shards, f"{label} shards must stay hosted"
    install = step_block(shards, "Install dependencies (Linux)")
    assert ("        run: bash scripts/ci/install-ubuntu-26.04-packages.sh "
            "ninja-build abigail-tools" + (" clang libclang-rt-dev" if compiler == "clang" else "")
            + "\n") in install, f"{label} shards: unexpected packages"
    assert "uses: ./.github/actions/setup-meson\n" in step_block(
        shards, "Set up Meson 1.12.0")
    # Pin the whole test step, so that no edit to it can skip the tests or
    # let a finding leave the shard green.
    assert code_lines(step_block(shards, "Test with sanitizers")) == (
        "      - name: Test with sanitizers\n"
        + SAN_STEP_TIMEOUT +
        "        run: meson test -C builddir --no-rebuild --exclude sbom_snapshot "
        "--slice ${{ matrix.shard }}/2 --print-errorlogs --num-processes 4 "
        "--timeout-multiplier 2\n"
        "        env:\n"
        "          ASAN_OPTIONS: abort_on_error=1:halt_on_error=1\n"
        "          UBSAN_OPTIONS: abort_on_error=1:halt_on_error=1:print_stacktrace=1\n"
        "\n"), f"{label} sanitizer shards must cover the full test catalog"
    catalog = step_block(shards, f"Record {label} sanitizer test catalog")
    assert ("meson test -C builddir --no-rebuild --list --exclude sbom_snapshot |\n"
            in catalog)
    assert f"sha256sum > sanitizer-{compiler}-catalog.sha256\n" in catalog
    upload = step_block(shards, f"Upload {label} sanitizer test catalog digest")
    assert (f"          name: sanitizer-{compiler}-catalog-${{{{ matrix.shard }}}}\n"
            in upload), f"{label} shards must upload under their own artifact name"
    assert "          if-no-files-found: error\n" in upload
    assert collector.startswith(f"    name: Sanitizers / ubuntu-26.04 / {compiler}\n")
    for line in (f"    needs: [sanitizer-{compiler}-shards]\n",
                 "    if: always() && !cancelled()\n", "    runs-on: ubuntu-26.04\n",
                 "    continue-on-error: true\n"):
        assert line in collector, f"{label} collector: missing {line.strip()}"
    # The shards have job-level continue-on-error, so the collector reads
    # their own conclusions from the job list rather than needs.
    require = step_block(collector, f"Require both {label} sanitizer shards to succeed")
    # Pin the whole step, so that no edit to it can let it pass a failed shard.
    assert code_lines(require) == (
        f"      - name: Require both {label} sanitizer shards to succeed\n"
        "        env:\n"
        "          GH_TOKEN: ${{ github.token }}\n"
        "        run: |\n"
        "          set -euo pipefail\n"
        "          gh api --paginate \\\n"
        '            "repos/$GITHUB_REPOSITORY/actions/runs/$GITHUB_RUN_ID/jobs?'
        'filter=latest&per_page=100" \\\n'
        "            -q '.jobs[] | [.name, (.conclusion // \"none\")] | @tsv' "
        "> jobs.tsv\n"
        "          for k in 1 2; do\n"
        f'            name="Sanitizers / ubuntu-26.04 / {compiler} / shard $k of 2"\n'
        "            got=$(awk -F '\\t' -v n=\"$name\" '$1 == n { print $2 }' "
        "jobs.tsv)\n"
        '            if [ "$got" != success ]; then\n'
        '              echo "::error::$name: ${got:-missing}" >&2\n'
        "              exit 1\n"
        "            fi\n"
        "          done\n"
        "\n"), f"{label} collector must fail when a shard did not succeed"
    download = step_block(collector, f"Download {label} sanitizer test catalog digests")
    assert f"          pattern: sanitizer-{compiler}-catalog-*\n" in download, \
        f"{label} collector must download only its own artifacts"
    assert code_lines(step_block(
        collector, f"Require identical {label} sanitizer test catalogs")) == (
        f"      - name: Require identical {label} sanitizer test catalogs\n"
        f"        run: cmp sanitizer-catalogs/sanitizer-{compiler}-catalog-{{1,2}}/"
        f"sanitizer-{compiler}-catalog.sha256\n"
        "\n"), f"{label} collector must compare both catalogs"


MAIN_LANES = (("gcc", "GCC"), ("clang", "Clang"))


def setup_commands(job):
    lines = job.splitlines()
    commands = []
    for index, line in enumerate(lines):
        match = re.search(r"\bmeson setup\b", line.split("#", 1)[0])
        if not match:
            continue
        parts = [line[match.start():].strip().rstrip("\\")]
        for following in lines[index + 1:]:
            flag = following.strip()
            if flag.startswith("#"):
                continue
            if not flag.startswith(("-D", "--")):
                break
            parts.append(flag.rstrip("\\"))
        commands.append(shlex.split(" ".join(parts), comments=True))
    return commands


def validate(sources):
    assert set(sources) == set(BUILDS), "expected all known ASan workflows"
    for name, build in BUILDS.items():
        commands = setup_commands(sanitizer_job(sources[name], JOBS[name]))
        assert len(commands) == 1, f"{name}: expected one sanitizer setup"
        tokens = commands[0]
        assert tokens[:3] == ["meson", "setup", build], (name, tokens)
        for required in REQUIRED:
            key = required.split("=", 1)[0]
            actual = [t for t in tokens[3:] if t.split("=", 1)[0] == key]
            assert actual == [required], f"{name}: requires {required}: {actual}"
        for key, value in OPTIONAL.items():
            actual = [t for t in tokens[3:] if t.split("=", 1)[0] == key]
            assert actual in ([], [key + "=" + value]), (
                f"{name}: contradictory debug/optimization/assert option: {actual}")
        assert not any("NDEBUG" in t or "-fno-sanitize" in t or
                       re.search(r"(?:^|[= ])(?:-O[0-9sgz]|-Ofast|-g0)(?:$| )", t)
                       for t in tokens[3:]), (
            f"{name}: compiler arguments must not override the sanitizer profile")


class AsanProfilePolicyTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.sources = {n: (ROOT / ".github/workflows" / n).read_text(encoding="utf-8")
                       for n in BUILDS}

    def mutated(self, name, transform):
        sources = dict(self.sources)
        old = sanitizer_job(sources[name], JOBS[name])
        # Mutate commands, never an explanatory comment containing a flag.
        commands = "".join(line for line in old.splitlines(keepends=True)
                           if not line.lstrip().startswith("#"))
        new = transform(commands)
        self.assertNotEqual(commands, new, "mutation must change the actual job")
        sources[name] = sources[name].replace(old, new, 1)
        return sources

    def test_actual_workflows(self):
        validate(self.sources)
        for compiler, label in MAIN_LANES:
            validate_main_shards(self.sources["ci-main.yml"], compiler, label)

    def main_mutant(self, job_id, old, new):
        text = self.sources["ci-main.yml"]
        job = sanitizer_job(text, job_id)
        self.assertEqual(job.count(old), 1, f"anchor drift in {job_id}: {old!r}")
        return text.replace(job, job.replace(old, new, 1), 1)

    def test_main_shard_mutants_rejected(self):
        slice_ = "--slice ${{ matrix.shard }}/2"
        cases = [
            ("shards", slice_, "--slice 1/2"),
            ("shards", " --exclude sbom_snapshot --slice", " --slice"),
            ("shards", " --num-processes 4", ""),
            ("shards", " --timeout-multiplier 2", ""),
            ("shards", "    runs-on: ubuntu-26.04\n",
             "    runs-on: [self-hosted, X64, ubuntu-26.04-ci]\n"),
            ("shards", "    continue-on-error: true\n", ""),
            ("shards", SAN_STEP_TIMEOUT, ""),
            ("shards", "    timeout-minutes: 600\n", "    timeout-minutes: 360\n"),
            ("shards", "        shard: [1, 2]\n", "        shard: [1]\n"),
            ("shards", "run: *configure_asan_ubsan\n", "run: meson setup builddir\n"),
            ("shards", "UBSAN_OPTIONS: abort_on_error=1:halt_on_error=1:print_stacktrace=1",
             "UBSAN_OPTIONS: print_stacktrace=1"),
            ("collector", "    continue-on-error: true\n", ""),
            ("collector", "    if: always() && !cancelled()\n", ""),
            ("collector", "jobs?filter=latest", "jobs?filter=all"),
            ("collector", "          for k in 1 2; do\n            name=",
             "          for k in 1; do\n            name="),
            ("collector", "              exit 1\n            fi\n          done\n",
             "              true\n            fi\n          done\n"),
            ("collector", "'$1 == n { print $2 }'", "'$1 == n { print \"success\" }'"),
            ("collector", " jobs.tsv)\n", " jobs.tsv)\n            got=success\n"),
            ("collector", '(.conclusion // "none")', '"success"'),
            ("collector", "        env:\n          GH_TOKEN:",
             "        continue-on-error: true\n        env:\n          GH_TOKEN:"),
            ("collector", "        env:\n          GH_TOKEN:",
             "        if: false\n        env:\n          GH_TOKEN:"),
            ("collector", "        run: cmp ", "        if: false\n        run: cmp "),
            ("collector", "        run: cmp ", "        continue-on-error: true\n        run: cmp "),
            ("shards", SAN_STEP_TIMEOUT,
             SAN_STEP_TIMEOUT + "        continue-on-error: true\n"),
            ("shards", SAN_STEP_TIMEOUT,
             SAN_STEP_TIMEOUT + "        if: false\n"),
            ("shards", SAN_STEP_TIMEOUT,
             SAN_STEP_TIMEOUT + "        shell: 'true {0}'\n"),
        ]
        for compiler, label in MAIN_LANES:
            other = "gcc" if compiler == "clang" else "clang"
            jobs = {"shards": f"sanitizer-{compiler}-shards",
                    "collector": f"sanitizer-{compiler}"}
            lane_cases = cases + [
                ("shards", f"CC: {compiler}\n", f"CC: {other}\n"),
                ("shards", f"name: sanitizer-{compiler}-catalog-",
                 f"name: sanitizer-{other}-catalog-"),
                ("collector", f"    needs: [sanitizer-{compiler}-shards]\n",
                 "    needs: [mbedtls-enabled]\n"),
                ("collector", f"pattern: sanitizer-{compiler}-catalog-*",
                 "pattern: sanitizer-*-catalog-*"),
            ]
            if compiler == "clang":
                for remaining in ("clang", "libclang-rt-dev"):
                    lane_cases.append(("shards", " clang libclang-rt-dev\n",
                                       f" {remaining}\n"))
            for kind, old, new in lane_cases:
                text = self.main_mutant(jobs[kind], old, new)
                with self.subTest(compiler=compiler, kind=kind, old=old):
                    with self.assertRaises(AssertionError):
                        validate_main_shards(text, compiler, label)
                # The mutation is confined to one lane.
                validate_main_shards(text, other, "GCC" if other == "gcc" else "Clang")

    def test_main_shard_structure_mutants_rejected(self):
        text = self.sources["ci-main.yml"]
        matrix = sanitizer_job(text, "sanitizer-matrix")
        row = "        include:\n"
        self.assertEqual(matrix.count(row), 1)
        for compiler, label in MAIN_LANES:
            with self.subTest(compiler=compiler, mutation="linux row restored"):
                restored = text.replace(matrix, matrix.replace(
                    row, row + "          - os: ubuntu-26.04\n            compiler: "
                    + compiler + "\n            cc: " + compiler + "\n", 1), 1)
                with self.assertRaises(AssertionError):
                    validate_main_shards(restored, compiler, label)
            with self.subTest(compiler=compiler, mutation="ledger check uses needs"):
                collector = sanitizer_job(text, f"sanitizer-{compiler}")
                step = step_block(collector, f"Require both {label} sanitizer shards to succeed")
                trusting = text.replace(step, (
                    f"      - name: Require both {label} sanitizer shards to succeed\n"
                    "        env:\n"
                    f"          SHARDS: ${{{{ needs.sanitizer-{compiler}-shards.result }}}}\n"
                    '        run: test "$SHARDS" = success\n\n'), 1)
                self.assertNotEqual(trusting, text)
                with self.assertRaises(AssertionError):
                    validate_main_shards(trusting, compiler, label)
        # Moving the shard jobs above the anchor breaks the YAML alias.
        start = text.index("\n  sanitizer-gcc-shards:\n")
        end = text.index("\n  # ====", start)
        block = text[start:end]
        head = text.index("\n  sanitizer-matrix:\n")
        moved = text[:start] + text[end:]
        moved = moved[:head] + block + moved[head:]
        self.assertNotEqual(moved, text)
        with self.assertRaisesRegex(AssertionError, "anchor must precede"):
            validate_main_shards(moved, "gcc", "GCC")

    def test_main_linux_x64_test_worker_limit(self):
        main = self.sources["ci-main.yml"]
        # The Linux x64 sanitizer legs set the same options on their shard
        # test lines, which validate_main_shards pins.
        for job_id, command, options in (
            ("build-matrix", "meson test -C builddir --print-errorlogs",
             "--num-processes 4"),
        ):
            with self.subTest(job=job_id):
                job = "".join(
                    line for line in sanitizer_job(main, job_id).splitlines(keepends=True)
                    if not line.lstrip().startswith("#")
                )
                self.assertIn(
                    '          test_jobs=()\n'
                    '          if [[ "$RUNNER_OS" == Linux && "$RUNNER_ARCH" == X64 ]]; then\n'
                    f'            test_jobs=({options})\n'
                    '          fi\n'
                    f'          {command} "${{test_jobs[@]}}"\n',
                    job,
                )

    def test_tier1_shards_cap_workers_and_scale_timeouts(self):
        job = sanitizer_job(self.sources["tier1-sanitizers.yml"], "asan-ubsan")
        runs = re.findall(r"^        run: (meson test .*)$", job, re.MULTILINE)
        self.assertEqual(runs, [
            "meson test -C builddir-san --timeout-multiplier 2 --exclude sbom_snapshot "
            "--slice ${{ matrix.shard }}/${{ matrix.count }} --print-errorlogs "
            "--num-processes ${{ steps.procs.outputs.count }}"])
        self.assertIn('          count=4\n          if [ "$RUNNER_OS" = macOS ]; then\n', job)

    def test_folded_and_literal_commands(self):
        for style in (">", "|"):
            sources = {name: "  " + JOBS[name] + ":\n    steps:\n      - run: " + style +
                       "\n          meson setup " + build + "\n          " +
                       "\n          ".join(REQUIRED) + "\n"
                       for name, build in BUILDS.items()}
            validate(sources)

    def test_explicit_compatible_options(self):
        for name in BUILDS:
            sources = self.mutated(name, lambda job: job.replace(
                "--buildtype=debugoptimized", "--buildtype=debugoptimized " +
                " ".join(k + "=" + v for k, v in OPTIONAL.items()), 1))
            validate(sources)

    def test_missing_workflow_or_job(self):
        with self.assertRaises(AssertionError):
            validate({"ci-main.yml": self.sources["ci-main.yml"]})
        for name in BUILDS:
            sources = dict(self.sources)
            sources[name] = sources[name].replace("  " + JOBS[name] + ":", "  removed:", 1)
            with self.subTest(name=name), self.assertRaises(AssertionError):
                validate(sources)

    def test_duplicate_job_rejected(self):
        for name in BUILDS:
            sources = dict(self.sources)
            sources[name] += "\n  " + JOBS[name] + ":\n    steps: []\n"
            with self.subTest(name=name), self.assertRaises(AssertionError):
                validate(sources)

    def test_tier1_exact_job_boundary(self):
        name = "tier1-sanitizers.yml"
        for decoy in ("sanitizer-matrix", "tsan", "msan-fuzz"):
            sources = dict(self.sources)
            # A valid-looking other job must not replace the missing ASan job.
            sources[name] = sources[name].replace("  asan-ubsan:", "  removed:", 1)
            sources[name] += ("\n  " + decoy + ":\n    steps:\n      - run: |\n" +
                              "          meson setup builddir-san " +
                              " ".join(REQUIRED) + "\n")
            with self.subTest(decoy=decoy), self.assertRaises(AssertionError):
                validate(sources)
        # An unrelated bad profile is ignored when the real job is present.
        sources = dict(self.sources)
        sources[name] += ("\n  sanitizer-matrix:\n    steps:\n      - run: |\n" +
                          "          meson setup decoy --buildtype=debug\n")
        validate(sources)

    def test_missing_or_duplicate_setup(self):
        for name in BUILDS:
            for transform in (lambda job: job.replace("meson setup", "echo setup", 1),
                              lambda job: job + "\n          meson setup extra\n"):
                sources = self.mutated(name, transform)
                with self.subTest(name=name), self.assertRaises(AssertionError):
                    validate(sources)

    def test_each_required_option_missing_or_duplicated(self):
        for name in BUILDS:
            for option in REQUIRED:
                for replacement in ("", option + " " + option):
                    sources = self.mutated(name, lambda job: job.replace(
                        option, replacement, 1))
                    with self.subTest(name=name, option=option, replacement=replacement):
                        with self.assertRaises(AssertionError):
                            validate(sources)

    def test_old_profile_rejected_in_each_workflow(self):
        for name in BUILDS:
            sources = self.mutated(name, lambda job: job.replace(
                "--buildtype=debugoptimized", "--buildtype=debug", 1).replace(
                "-Db_lto=false", "", 1))
            with self.subTest(name=name), self.assertRaises(AssertionError):
                validate(sources)

    def test_profile_overrides_rejected_in_each_workflow(self):
        for name in BUILDS:
            for extra in ("-Doptimization=0", "-Doptimization=1", "-Ddebug=false",
                          "-Db_ndebug=true", "-Db_ndebug=if-release", "-Db_lto=true",
                          "-Dc_args=-DNDEBUG", "-Dc_args=-O0", "-Dc_args=-g0",
                          "-Dc_args=-fno-sanitize=address"):
                sources = self.mutated(name, lambda job: job.replace(
                    "--buildtype=debugoptimized", "--buildtype=debugoptimized " + extra, 1))
                with self.subTest(name=name, extra=extra), self.assertRaises(AssertionError):
                    validate(sources)

    def test_instrumentation_removal_rejected(self):
        for name in BUILDS:
            for value in ("none", "address", "undefined"):
                sources = self.mutated(name, lambda job: job.replace(
                    "-Db_sanitize=address,undefined", "-Db_sanitize=" + value, 1))
                with self.subTest(name=name, value=value), self.assertRaises(AssertionError):
                    validate(sources)


if __name__ == "__main__":
    unittest.main()
