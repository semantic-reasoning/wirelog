#!/usr/bin/env python3
"""Self-test the repository's branch-protection preparation contract.

This is deliberately a targeted static scan.  The repository does not need a
YAML dependency just to protect a small set of names and relationships, and a
full YAML parser would make this gate harder to run on every supported runner.
"""

from __future__ import annotations

import importlib.util
import re
import shutil
import sys
import tempfile
import unittest
from pathlib import Path


ROOT = Path(__file__).resolve().parents[2]
spec = importlib.util.spec_from_file_location(
    'required_correctness', ROOT / 'scripts/ci/check-required-correctness.py')
correctness = importlib.util.module_from_spec(spec)
spec.loader.exec_module(correctness)
CI_PR = Path(".github/workflows/ci-pr.yml")
CLA_REQUEST = Path(".github/workflows/cla-request.yml")
CLA_WORKFLOW = Path(".github/workflows/cla-required.yml")
LINT_PR = Path(".github/workflows/lint-pr.yml")
PERF_WORKFLOW = Path(".github/workflows/perf-suite-required.yml")
CODEOWNERS = Path(".github/CODEOWNERS")
RELEASE_DOC = Path("docs/RELEASE_PROCESS.md")


class ContractError(AssertionError):
    """A repository contract assertion failed."""


def require(condition: bool, message: str) -> None:
    if not condition:
        raise ContractError(message)


def read(root: Path, relative: Path) -> str:
    path = root / relative
    require(path.is_file(), f"missing contract input: {relative}")
    return path.read_text(encoding="utf-8")


def strip_yaml_comments(text: str) -> str:
    """Remove YAML comments while preserving live, line-oriented content."""
    live_lines = []
    for line in text.splitlines():
        quote = None
        escaped = False
        comment_at = None
        for index, character in enumerate(line):
            if escaped:
                escaped = False
                continue
            if character == "\\" and quote == '"':
                escaped = True
                continue
            if character in "'\"":
                if quote is None:
                    quote = character
                elif quote == character:
                    quote = None
                continue
            if character == "#" and quote is None and (
                index == 0 or line[index - 1].isspace()
            ):
                comment_at = index
                break
        if comment_at is not None:
            line = line[:comment_at].rstrip()
        if line.strip():
            live_lines.append(line)
    return "\n".join(live_lines)


def workflow_block(text: str, heading: str) -> str:
    """Return a top-level workflow block without attempting YAML parsing."""
    text = strip_yaml_comments(text)
    match = re.search(
        rf"(?ms)^  {re.escape(heading)}:\s*$"
        rf"(.*?)(?=^  [A-Za-z0-9_-]+:\s*$|\Z)",
        text,
    )
    require(match is not None, f"workflow is missing {heading!r}")
    return match.group(0)


def pull_request_block(text: str, event: str = "pull_request") -> str:
    text = strip_yaml_comments(text)
    match = re.search(
        rf"(?ms)^  {re.escape(event)}:\s*(.*?)(?=^  [A-Za-z0-9_-]+:\s*$|\Z)",
        text,
    )
    require(match is not None, f"workflow is missing a {event} trigger")
    return match.group(0)


def yaml_field(block: str, field: str) -> list[str]:
    """Return live, four-space-indented fields from a workflow job block."""
    return re.findall(rf"(?m)^    {re.escape(field)}:\s*(.*?)\s*$", block)


def branch_names(text: str, event: str = "pull_request") -> set[str]:
    trigger = pull_request_block(text, event)
    match = re.search(r"(?m)^    branches:\s*\[([^]]+)\]\s*$", trigger)
    require(match is not None, "pull_request trigger must declare branches")
    return {part.strip().strip("'\"") for part in match.group(1).split(",")}


def assert_branches(text: str, workflow_name: str, event: str = "pull_request") -> None:
    branches = branch_names(text, event)
    require(
        {"main", "1.0"}.issubset(branches),
        f"{workflow_name}: pull_request branches must include main and 1.0",
    )


def check_codeowners(root: Path) -> None:
    text = read(root, CODEOWNERS)
    catch_all = []
    for line in text.splitlines():
        stripped = line.strip()
        if not stripped or stripped.startswith("#"):
            continue
        fields = stripped.split()
        if fields and fields[0] == "*":
            catch_all.append(fields)
    require(
        any(len(fields) > 1 for fields in catch_all),
        ".github/CODEOWNERS must contain a repo-wide '*' catch-all owner",
    )


def check_branches(root: Path) -> None:
    assert_branches(read(root, CI_PR), "ci-pr.yml")
    assert_branches(read(root, CLA_REQUEST), "cla-request.yml")


def check_cla_workflow(root: Path) -> None:
    text = strip_yaml_comments(read(root, CLA_WORKFLOW))
    job = workflow_block(text, "cla-signoff-gate")
    require(yaml_field(job, "name") == ["CLA registry evaluator"],
            "CLA evaluator must be distinct from the published CLA signoff gate")
    require(re.findall(r"(?m)^      - uses: (.+)$", job) and re.fullmatch(
        r"semantic-reasoning/sr-cla@[0-9a-f]{40}",
        re.findall(r"(?m)^      - uses: (.+)$", job)[0]),
            "CLA checker must use a full SHA pin from semantic-reasoning/sr-cla")
    require(len(re.findall(r"(?m)^      - uses:", job)) == 1
            and not re.search(r"(?m)^\s+(?:- )?run:", job),
            "CLA workflow must execute only the trusted pinned checker")
    require("token: ${{ github.token }}" in job and "secrets." not in text,
            "CLA checker must use its repository-scoped token")
    permission_block = text.split("permissions:\n", 1)[-1].split("\njobs:", 1)[0]
    require(set(permission_block.strip().splitlines()) == {
        "contents: read", "  pull-requests: read", "  checks: write"},
            "CLA permissions must be contents/read, pull-requests/read and checks/write")
    request = strip_yaml_comments(read(root, CLA_REQUEST))
    require(request.startswith("name: CLA request\non:\n  pull_request:\n")
            and re.findall(r"(?m)^  [\w-]+:$", request) == ["  pull_request:", "  request:"],
            "CLA request must be triggered only by pull_request")
    require(request.endswith('permissions: {}\njobs:\n  request:\n    runs-on: ubuntu-26.04\n'
                             '    steps:\n      - run: echo "Request CLA verification"'),
            "CLA request must only signal completion with empty permissions")
    require(workflow_block(text, "workflow_run").strip() ==
            'workflow_run:\n    workflows: ["CLA request"]\n    types: [completed]'
            and not re.search(r"(?m)^  pull_request(?:_target)?:", text),
            "CLA evaluator must follow the completed CLA request workflow")
    run_guard = ("(github.event_name != 'workflow_run' || "
                 "(github.event.workflow_run.event == 'pull_request' && "
                 "github.event.workflow_run.conclusion == 'success')) &&")
    require(run_guard in re.sub(r"\s+", " ", job),
            "CLA evaluator must require successful PR runs")
    trigger = pull_request_block(request)
    require("types: [opened, reopened, synchronize, ready_for_review, edited]" in trigger,
            "CLA must recheck base edits as well as new heads")
    require("issue_comment:" in text and "workflow_dispatch:" in text
            and "schedule:" in text, "CLA must support comment, manual and periodic rechecks")
    guard = ("github.event_name != 'issue_comment' || "
             "(github.event.issue.pull_request && github.event.comment.body == '/cla recheck')")
    require(guard in re.sub(r"\s+", " ", job),
            "CLA comment trigger must require an exact PR recheck request")
    require(not any(token in text for token in (
        "continue-on-error", "author_association", "license/cla", "actions/checkout")),
            "CLA cannot bypass checks, poll hosted status, or check out PR code")


CONCRETE_BUILD_JOBS = (
    "build-primary",
    "build-arm",
    "build-matrix",
    "build-linux-clang-shards",
    "build-linux-clang",
    "build-mbedtls",
    "sanitizer-matrix",
    "sanitizer-gcc-shards",
    "sanitizer-gcc",
    "sanitizer-clang-shards",
    "sanitizer-clang",
    # The TSan lanes build in the *-build jobs and the shards need them
    # (rebuilding only when their workspace differs), so the build-scope gate
    # lands on the build jobs.
    "tsan-gcc-build",
    "tsan-clang-build",
    "tsan-gcc",
    "tsan-clang",
    "tsan-exempt-verify",
    "tsan-native",
)


def check_ci_pr(root: Path) -> None:
    text = read(root, CI_PR)
    build_scope = workflow_block(text, "build-scope")
    require(re.search(
        r"(?m)^      build-required:\s*\$\{\{ steps\.scope\.outputs\.build-required \}\}\s*$",
        build_scope,
    ) is not None,
            "build-scope must publish its build-required output")
    require(re.search(
        r'(?m)^\s+echo "build-required=true" >> "\$GITHUB_OUTPUT"\s*$',
        build_scope,
    ) is not None,
            "build-scope must emit build-required=true")

    jobs_text = text.split("\njobs:", 1)[1] if "\njobs:" in text else ""
    job_names = re.findall(r"(?m)^  ([A-Za-z0-9_-]+):\s*$", jobs_text)
    require("build-scope" in job_names, "ci-pr must define the shared build-scope job")
    for job_name in job_names:
        if job_name == "build-scope":
            continue
        job = workflow_block(text, job_name)
        require(not re.search(r"(?m)^\s+paths(?:-ignore)?:", job),
                f"{job_name} must not have a job-level path filter")

    for job_name in CONCRETE_BUILD_JOBS:
        job = workflow_block(text, job_name)
        if_lines = yaml_field(job, "if")
        require(len(if_lines) == 1 and
                "needs.build-scope.outputs.build-required == 'true'" in if_lines[0],
                f"{job_name} must share the build-scope gate")


def check_lint_contexts(root: Path) -> None:
    caller = workflow_block(read(root, CI_PR), "lint")
    reusable = read(root, LINT_PR)
    require("uses: ./.github/workflows/lint-pr.yml" in caller,
            "ci-pr lint caller must use lint-pr.yml")

    caller_name_match = re.search(r"(?m)^    name:\s*(.+?)\s*$", caller)
    caller_name = caller_name_match.group(1) if caller_name_match else "lint"
    editor = workflow_block(reusable, "editorconfig-check")
    uncrustify = workflow_block(reusable, "uncrustify-check")
    editor_name = re.search(r"(?m)^    name:\s*(.+?)\s*$", editor)
    uncrustify_name = re.search(r"(?m)^    name:\s*(.+?)\s*$", uncrustify)
    require(editor_name is not None and uncrustify_name is not None,
            "lint reusable jobs must have stable display names")
    contexts = {
        f"{caller_name} / {editor_name.group(1)}",
        f"{caller_name} / {uncrustify_name.group(1)}",
    }
    require(
        contexts == {"lint / EditorConfig check", "lint / uncrustify check"},
        "lint caller/reusable names must compose into both required contexts",
    )


# Issue #2084: the compaction code moved from ops.c to merge.c (9c26ca49).
# These entries must stay in the filter; check_perf_coverage() then proves
# the filter covers every in-repo file that merge.c and the required tests
# include, directly or not.
REQUIRED_PERF_PATHS = (
    "wirelog/columnar/ops.c",
    "wirelog/columnar/internal.h",
    ".github/workflows/perf-suite-required.yml",
    "tests/test_crdt_perf_gate.c",
    "wirelog/columnar/merge.c",
    "scripts/ci/check-required-correctness.py",
    # Inputs no #include reaches: the gates' data and the build itself.
    "bench/data/crdt/**",
    "bench/data/cspa/**",
    "**/meson.build",
    "meson_options.txt",
    "subprojects/*.wrap",
    "subprojects/packagefiles/**",
)

# The source each required correctness test is built from (tests/meson.build).
REQUIRED_TEST_SOURCES = {
    "crdt_correctness_full": "tests/test_crdt_perf_gate.c",
    "cspa_correctness": "tests/test_cspa_perf_gate.c",
    "consolidate_kway_merge": "tests/test_consolidate_kway_merge.c",
    "compaction": "tests/test_compaction.c",
    "k_fusion_merge": "tests/test_k_fusion_merge.c",
    "tdd_sorted_merge_atomic": "tests/test_tdd_sorted_merge_atomic.c",
    "radix_sort": "tests/test_radix_sort.c",
    "lftj": "tests/test_lftj.c",
    "lftj_integration": "tests/test_lftj_integration.c",
}

# Includes that resolve outside this repository.
EXTERNAL_INCLUDES = frozenset({"nanoarrow/nanoarrow.h"})


def glob_regex(pattern: str) -> re.Pattern[str]:
    """Translate a GitHub `paths` glob (`**/` = zero or more directories)."""
    out = []
    i = 0
    while i < len(pattern):
        if pattern.startswith("**/", i):
            out.append("(?:.*/)?")
            i += 3
        elif pattern.startswith("**", i):
            out.append(".*")
            i += 2
        elif pattern[i] == "*":
            out.append("[^/]*")
            i += 1
        else:
            out.append(re.escape(pattern[i]))
            i += 1
    return re.compile("^" + "".join(out) + "$")


def include_closure(starts) -> set[str]:
    """In-repo files reachable from @starts through `#include "..."`.

    A header meson generates is represented by its `.in` template.
    """
    include = re.compile(r'(?m)^\s*#\s*include\s*"([^"]+)"')
    seen: set[str] = set()
    stack = list(starts)
    while stack:
        path = stack.pop()
        if path in seen:
            continue
        seen.add(path)
        source = ROOT / path
        require(source.is_file(), f"required correctness input missing: {path}")
        for name in include.findall(source.read_text(encoding="utf-8",
                                                     errors="replace")):
            for base in (Path(path).parent, Path("wirelog"), Path(".")):
                resolved = (ROOT / base / name).resolve()
                try:
                    relative = resolved.relative_to(ROOT).as_posix()
                except ValueError:
                    continue
                if resolved.is_file():
                    stack.append(relative)
                    break
                if resolved.with_name(resolved.name + ".in").is_file():
                    seen.add(relative + ".in")
                    break
            else:
                require(name in EXTERNAL_INCLUDES,
                        f"{path} includes {name}, which resolves nowhere")
    return seen


def check_perf_coverage(paths: list[str]) -> None:
    require(set(REQUIRED_TEST_SOURCES) == set(correctness.TESTS),
            "REQUIRED_TEST_SOURCES must map every required correctness test")
    patterns = [glob_regex(path) for path in paths]
    starts = ["wirelog/columnar/merge.c", *REQUIRED_TEST_SOURCES.values()]
    uncovered = sorted(path for path in include_closure(starts)
                       if not any(p.match(path) for p in patterns))
    require(not uncovered,
            f"required correctness path filter does not cover {uncovered}")


def check_perf_workflow(root: Path) -> None:
    text = strip_yaml_comments(read(root, PERF_WORKFLOW))
    trigger = pull_request_block(text)
    require(re.search(r"(?m)^    paths:\s*$", trigger) is not None,
            "perf-suite-required must remain pull-request path-filtered")
    paths = re.findall(r"(?m)^\s+- ['\"]([^'\"]+)['\"]\s*$", trigger)
    require(not any(path.startswith("!") for path in paths),
            "required correctness path filter must not negate a path")
    missing = [path for path in REQUIRED_PERF_PATHS if path not in paths]
    require(not missing,
            f"required correctness path filter lost {missing}")
    check_perf_coverage(paths)
    for identity in ('name: Perf Suite Required', '  perf-gate:',
                     '    name: Perf Suite (col_rel_compact_runs / heap surfaces)',
                     '    runs-on: ubuntu-26.04'):
        require(identity in text, "required correctness check identity or host changed")
    require(not any(token in text for token in ('self-hosted', 'WIRELOG_PERF_GATE',
                'WIRELOG_PERF_REQUIRE', '--suite perf', 'taskset', 'cpupower')),
            "hosted correctness must not enable timing")
    require(re.search(r"(?m)^\s*WIRELOG_CRDT_FULL_CORRECTNESS:\s*['\"]?1['\"]?\s*$", text),
            "required correctness must opt into full CRDT")
    require('--no-rebuild' in text, "correctness must disable implicit rebuilding")
    require('python3 scripts/ci/check-required-correctness.py build-perf/meson-logs/testlog.json' in text,
            "required correctness must validate JSON evidence")
    require('performance_status=not_evaluated' in text,
            "correctness summary must not claim timing evidence")
    command = text.split('meson test -C build-perf', 1)[-1].split('\n          python3', 1)[0]
    selected = command.replace('\\\n', ' ').split()
    require(selected == ['--no-rebuild', '--print-errorlogs', '--num-processes', '1',
                         *correctness.TESTS],
            "required correctness must run all nine tests explicitly")


def check_release_docs(root: Path) -> None:
    text = read(root, RELEASE_DOC)
    normalized = re.sub(r"\s+", " ", text)
    required = (
        "#### Phase A — preparatory (repo-side readiness only)",
        "#### Phase B — final RC1 cutover (last moment)",
        "Do **not** configure GitHub branch protection yet",
        "final #746 acceptance remains gated on Phase B",
        "do not rely on path-filtered contexts for branch protection",
        "dedicated always-emitting release perf context",
        "WIRELOG_PERF_REQUIRE=1",
        "not fully present in this repository state yet",
        "Final #746 acceptance is deferred",
    )
    for needle in required:
        require(needle in normalized,
                f"release docs missing branch/perf contract text: {needle!r}")

    live_claims = re.compile(
        r"(?i)\b(?:branch protection|protection rules)\s+"
        r"(?:is|are|has been|have been)\s+"
        r"(?:currently|now|already|live\s+and)?\s*"
        r"(?:active|enabled|live|in place)\b"
    )
    require(not live_claims.search(text),
            "release docs must not claim live branch protection")


def check_contract(root: Path) -> None:
    """Check the repository contract and raise ContractError on drift."""
    check_codeowners(root)
    check_branches(root)
    check_cla_workflow(root)
    check_ci_pr(root)
    check_lint_contexts(root)
    check_perf_workflow(root)
    check_release_docs(root)


CONTRACT_FILES = (
    CODEOWNERS,
    CI_PR,
    CLA_REQUEST,
    CLA_WORKFLOW,
    LINT_PR,
    PERF_WORKFLOW,
    RELEASE_DOC,
)


class BranchProtectionContractTests(unittest.TestCase):
    """Mutation tests ensure each important assertion is actually live."""

    def setUp(self) -> None:
        self.temp = tempfile.TemporaryDirectory(prefix="branch-contract-")
        self.root = Path(self.temp.name)
        for relative in CONTRACT_FILES:
            destination = self.root / relative
            destination.parent.mkdir(parents=True, exist_ok=True)
            shutil.copy2(ROOT / relative, destination)

    def tearDown(self) -> None:
        self.temp.cleanup()

    def assert_mutation_fails(self, relative: Path, mutate, message: str) -> None:
        path = self.root / relative
        path.write_text(mutate(path.read_text(encoding="utf-8")), encoding="utf-8")
        with self.assertRaisesRegex(ContractError, message):
            check_contract(self.root)

    def test_current_contract(self) -> None:
        check_contract(ROOT)

    def test_missing_1_0_branch_is_rejected(self) -> None:
        self.assert_mutation_fails(
            CI_PR,
            lambda text: text.replace('branches: [main, "1.0"]',
                                      "branches: [main, legacy]", 1),
            "branches must include main and 1\\.0",
        )

    def test_renamed_cla_gate_is_rejected(self) -> None:
        self.assert_mutation_fails(
            CLA_WORKFLOW,
            lambda text: text.replace("cla-signoff-gate", "cla-signoff-renamed", 1),
            "missing.*cla-signoff-gate",
        )

    def test_unpinned_cla_action_is_rejected(self) -> None:
        self.assert_mutation_fails(
            CLA_WORKFLOW,
            lambda text: re.sub(r"sr-cla@[0-9a-f]{40}", "sr-cla@main", text),
            "full SHA pin",
        )

    def test_cla_base_edit_trigger_is_required(self) -> None:
        self.assert_mutation_fails(
            CLA_REQUEST, lambda text: text.replace(", edited]", "]"),
            "base edits",
        )

    def test_cla_request_is_unprivileged(self) -> None:
        self.assert_mutation_fails(
            CLA_REQUEST, lambda text: text.replace("permissions: {}", "permissions: write-all"),
            "only signal",
        )

    def test_cla_request_checkout_is_rejected(self) -> None:
        self.assert_mutation_fails(
            CLA_REQUEST, lambda text: text.replace("    steps:",
                "    steps:\n      - uses: actions/checkout@v5"),
            "only signal",
        )

    def test_cla_upstream_is_required(self) -> None:
        self.assert_mutation_fails(
            CLA_WORKFLOW, lambda text: text.replace("CLA request", "CI"),
            "completed CLA request",
        )

    def test_cla_run_guard_is_required(self) -> None:
        self.assert_mutation_fails(
            CLA_WORKFLOW, lambda text: text.replace("'success'", "'failure'"),
            "successful PR runs",
        )

    def test_cla_checkout_is_rejected(self) -> None:
        self.assert_mutation_fails(
            CLA_WORKFLOW, lambda text: text.replace("    steps:",
                "    steps:\n      - uses: actions/checkout@v5"),
            "full SHA pin|only the trusted",
        )

    def test_cla_write_scope_is_rejected(self) -> None:
        self.assert_mutation_fails(
            CLA_WORKFLOW, lambda text: text.replace("contents: read", "contents: write"),
            "permissions",
        )

    def test_cla_failure_bypass_is_rejected(self) -> None:
        self.assert_mutation_fails(
            CLA_WORKFLOW, lambda text: text.replace("    steps:",
                "    continue-on-error: true\n    steps:"),
            "cannot bypass",
        )

    def test_false_build_required_is_rejected(self) -> None:
        self.assert_mutation_fails(
            CI_PR,
            lambda text: text.replace('echo "build-required=true"',
                                      'echo "build-required=false"'),
            "emit build-required=true",
        )

    def test_always_if_with_stale_comment_is_rejected(self) -> None:
        def mutate(text: str) -> str:
            old_if = "    if: ${{ needs.build-scope.outputs.build-required == 'true' }}"
            start = text.index("  build-primary:")
            end = text.index("  build-arm:", start)
            job = text[start:end]
            self.assertIn(old_if, job)
            job = job.replace(
                old_if,
                "    if: ${{ always() }}\n"
                "    # if: ${{ needs.build-scope.outputs.build-required == 'true' }}",
                1,
            )
            return text[:start] + job + text[end:]

        self.assert_mutation_fails(
            CI_PR,
            mutate,
            "build-primary must share the build-scope gate",
        )

    def test_missing_lint_job_is_rejected(self) -> None:
        self.assert_mutation_fails(
            CI_PR,
            lambda text: text.replace("  lint:\n", "  lint-renamed:\n", 1),
            "missing.*'lint'",
        )

    def test_correctness_workflow_mutations_are_rejected(self) -> None:
        for old, new in (
            ("WIRELOG_CRDT_FULL_CORRECTNESS: '1'", "WIRELOG_CRDT_FULL_CORRECTNESS: '0'"),
            ('crdt_correctness_full cspa_correctness', 'cspa_correctness'),
            ('python3 scripts/ci/check-required-correctness.py', 'echo checker_removed'),
            ("WIRELOG_CRDT_FULL_CORRECTNESS: '1'", "WIRELOG_PERF_GATE: '1'"),
        ):
            with self.subTest(old=old):
                shutil.copy2(ROOT / PERF_WORKFLOW, self.root / PERF_WORKFLOW)
                self.assert_mutation_fails(PERF_WORKFLOW,
                                          lambda text, old=old, new=new: text.replace(old, new),
                                          'correctness')

    def test_perf_filter_without_merge_c_is_rejected(self) -> None:
        self.assert_mutation_fails(
            PERF_WORKFLOW,
            lambda text: text.replace("      - 'wirelog/columnar/merge.c'\n", "", 1),
            "path filter lost",
        )

    def test_perf_filter_negation_is_rejected(self) -> None:
        self.assert_mutation_fails(
            PERF_WORKFLOW,
            lambda text: text.replace("      - 'wirelog/**/*.h'\n",
                                      "      - 'wirelog/**/*.h'\n"
                                      "      - '!wirelog/columnar/merge.c'\n", 1),
            "must not negate",
        )

    def test_perf_filter_without_build_files_is_rejected(self) -> None:
        self.assert_mutation_fails(
            PERF_WORKFLOW,
            lambda text: text.replace("      - '**/meson.build'\n", "", 1),
            "path filter lost",
        )

    def test_perf_filter_without_headers_is_rejected(self) -> None:
        self.assert_mutation_fails(
            PERF_WORKFLOW,
            lambda text: text.replace("      - 'wirelog/**/*.h'\n", "", 1),
            "does not cover",
        )

    def test_perf_filter_without_a_test_source_is_rejected(self) -> None:
        self.assert_mutation_fails(
            PERF_WORKFLOW,
            lambda text: text.replace("      - 'tests/test_lftj_integration.c'\n",
                                      "", 1),
            "does not cover",
        )

    def test_stale_docs_perf_contract_is_rejected(self) -> None:
        self.assert_mutation_fails(
            RELEASE_DOC,
            lambda text: text.replace("path-filtered contexts", "path-aware contexts", 1),
            "path-filtered contexts",
        )


def main() -> int:
    suite = unittest.defaultTestLoader.loadTestsFromTestCase(
        BranchProtectionContractTests
    )
    result = unittest.TextTestRunner(verbosity=2).run(suite)
    return 0 if result.wasSuccessful() else 1


if __name__ == "__main__":
    sys.exit(main())
