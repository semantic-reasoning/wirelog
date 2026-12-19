#!/usr/bin/env python3
"""Keep hosted-only release jobs on GitHub-hosted Ubuntu 26.04 runners.

Self-hosted runners registered for this organization also answer the
`ubuntu-latest` and `ubuntu-26.04` labels, so a label alone does not keep a
job off them.  Every job in release-tag.yml that holds a write permission, or
that names `github-hosted` or `hosted-runner` outside a comment, as the
performance and downstream evidence do, must therefore:

- request `ubuntu-26.04`, the image GitHub serves for `ubuntu-latest` today;
- run the guard below as its first step, which fails the job unless
  `runner.environment` is `github-hosted`;
- give every step with its own `if:` the clause
  `steps.hosted.outcome == 'success'`, unless that `if:` is `success()`, so
  that no `always()`, `failure()` or `cancelled()` step runs after a refusal.

The workflow itself may not grant a write permission, since every job without
its own `permissions:` block would inherit it.

The guard runs after the job's token has been issued, so it keeps the job's
steps from running on a self-hosted runner; it does not keep the token away
from one.  Only an organization-side change, such as removing those labels
from the self-hosted runners or keeping this repository out of their runner
group, does that.
"""

from __future__ import annotations

import os
import re
import shutil
import subprocess
import sys
import textwrap
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
WORKFLOW = ROOT / ".github" / "workflows" / "release-tag.yml"

RUNS_ON = "ubuntu-26.04"
EXPECTED_JOBS = {"release-perf", "downstream", "release-artifacts"}
GUARD = """\
      - name: Require a GitHub-hosted runner
        id: hosted
        env:
          RUNNER_ENVIRONMENT_NAME: ${{ runner.environment }}
        run: |
          if [ "$RUNNER_ENVIRONMENT_NAME" != github-hosted ]; then
            echo "::error::this job runs only on GitHub-hosted runners, not ${RUNNER_ENVIRONMENT_NAME:-an unknown runner} ($RUNNER_NAME)"
            exit 1
          fi
"""

JOB_RE = re.compile(r"^  ([A-Za-z0-9_-]+):[ \t]*$", re.M)
WRITE_RE = re.compile(
    r"(?:^|[{,\s])[A-Za-z-]+:\s*['\"]?write['\"]?\s*(?:[,}]|$)"
    r"|\bwrite-all\b")
HOSTED_CLAUSE = "steps.hosted.outcome == 'success'"
STEP_IF_RE = re.compile(r"^        if:\s*(.*?)\s*$", re.M)


def jobs(text: str) -> dict[str, str]:
    start = text.index("\njobs:\n") + len("\njobs:\n")
    body = text[start:]
    heads = list(JOB_RE.finditer(body))
    out = {}
    for i, m in enumerate(heads):
        end = heads[i + 1].start() if i + 1 < len(heads) else len(body)
        out[m.group(1)] = body[m.start():end]
    return out


def code_lines(block: str) -> list[str]:
    lines = []
    for line in block.splitlines():
        if line.lstrip().startswith("#"):
            continue
        lines.append(re.sub(r"\s+#.*$", "", line))
    return lines


def grants_write(lines: list[str]) -> bool:
    return any(WRITE_RE.search(line) for line in lines)


def needs_hosted(block: str) -> bool:
    lines = code_lines(block)
    writes = grants_write(lines)
    hosted = any("github-hosted" in line or "hosted-runner" in line
                 for line in lines)
    return writes or hosted


def first_step(block: str) -> str:
    m = re.search(r"^    steps:\n", block, re.M)
    if not m:
        return ""
    rest = block[m.end():]
    items = list(re.finditer(r"^      - ", rest, re.M))
    if not items:
        return ""
    end = items[1].start() if len(items) > 1 else len(rest)
    return rest[items[0].start():end]


def problems(text: str) -> list[str]:
    found = []
    header = text[:text.index("\njobs:\n")]
    if grants_write(code_lines(header)):
        found.append("the workflow-level permissions grant a write")
    all_jobs = jobs(text)
    hosted = {name for name, block in all_jobs.items()
              if needs_hosted(block)}
    if hosted != EXPECTED_JOBS:
        found.append(f"hosted-only jobs are {sorted(hosted)}, "
                     f"expected {sorted(EXPECTED_JOBS)}")
    for name in sorted(hosted | EXPECTED_JOBS):
        block = all_jobs.get(name, "")
        if f"\n    runs-on: {RUNS_ON}\n" not in block:
            found.append(f"{name}: runs-on is not {RUNS_ON}")
        if first_step(block) != GUARD:
            found.append(f"{name}: first step is not the hosted-runner guard")
        for cond in STEP_IF_RE.findall(block):
            bare = cond.removeprefix("${{").removesuffix("}}").strip()
            if bare != "success()" and HOSTED_CLAUSE not in cond:
                found.append(f"{name}: step if '{cond}' runs after a refusal")
    return found


def guard_script() -> str:
    run = GUARD.split("run: |\n", 1)[1]
    return textwrap.dedent(run)


class ReleaseHostedRunners(unittest.TestCase):
    def setUp(self) -> None:
        self.text = WORKFLOW.read_text(encoding="utf-8")

    def test_workflow_is_clean(self) -> None:
        self.assertEqual(problems(self.text), [])

    def test_a_job_on_ubuntu_latest_is_rejected(self) -> None:
        block = jobs(self.text)["release-artifacts"]
        bad = block.replace(f"runs-on: {RUNS_ON}", "runs-on: ubuntu-latest")
        self.assertNotEqual(bad, block)
        text = self.text.replace(block, bad)
        self.assertIn(f"release-artifacts: runs-on is not {RUNS_ON}",
                      problems(text))

    def test_a_missing_guard_is_rejected(self) -> None:
        for name in sorted(EXPECTED_JOBS):
            block = jobs(self.text)[name]
            bad = block.replace(GUARD, "", 1)
            self.assertNotEqual(bad, block, name)
            text = self.text.replace(block, bad)
            self.assertIn(f"{name}: first step is not the hosted-runner guard",
                          problems(text))

    def test_a_guard_after_another_step_is_rejected(self) -> None:
        block = jobs(self.text)["release-artifacts"]
        step = "      - name: Echo\n        run: true\n"
        bad = block.replace(GUARD, step + GUARD, 1)
        self.assertNotEqual(bad, block)
        text = self.text.replace(block, bad)
        self.assertIn("release-artifacts: first step is not the "
                      "hosted-runner guard",
                      problems(text))

    def test_an_unguarded_always_step_is_rejected(self) -> None:
        block = jobs(self.text)["release-artifacts"]
        clause = f" && {HOSTED_CLAUSE}"
        self.assertIn(clause, block)
        bad = block.replace(clause, "", 1)
        text = self.text.replace(block, bad)
        self.assertTrue(any(p.startswith("release-artifacts: step if")
                            for p in problems(text)))

    def test_every_write_spelling_is_caught(self) -> None:
        block = jobs(self.text)["sbom"]
        for grant in ("    permissions: write-all\n",
                      "    permissions:\n      contents: 'write'\n",
                      "    permissions:\n      contents: write # x\n",
                      "    permissions: {contents: write}\n",
                      "    permissions: { actions: read, contents: write }\n"):
            bad = block.replace("    steps:\n", grant + "    steps:\n", 1)
            self.assertNotEqual(bad, block, grant)
            text = self.text.replace(block, bad)
            self.assertTrue(any(p.startswith("hosted-only jobs are")
                                for p in problems(text)), grant)

    def test_a_workflow_level_write_is_rejected(self) -> None:
        for grant in ("permissions:\n  contents: write\n",
                      "permissions: write-all\n"):
            text = self.text.replace("permissions:\n  contents: read\n",
                                     grant, 1)
            self.assertNotEqual(text, self.text, grant)
            self.assertIn("the workflow-level permissions grant a write",
                          problems(text))

    def test_a_new_write_job_must_be_listed(self) -> None:
        block = jobs(self.text)["sbom"]
        bad = block.replace("    steps:\n",
                            "    permissions:\n      contents: write\n"
                            "    steps:\n", 1)
        self.assertNotEqual(bad, block)
        text = self.text.replace(block, bad)
        self.assertTrue(any(p.startswith("hosted-only jobs are")
                            for p in problems(text)))

    # A bare "bash" on Windows can resolve to System32\bash.exe, the WSL
    # launcher, which exits 1 without running the script.
    @unittest.skipIf(os.name == "nt", "Windows bash may be the WSL launcher")
    @unittest.skipUnless(shutil.which("bash"), "bash is not available")
    def test_guard_script_accepts_only_github_hosted(self) -> None:
        script = guard_script()
        for value, expected in (("github-hosted", 0), ("self-hosted", 1),
                                ("", 1), ("github-hosted ", 1)):
            env = dict(os.environ, RUNNER_ENVIRONMENT_NAME=value,
                       RUNNER_NAME="probe")
            rc = subprocess.run(["bash", "-euo", "pipefail", "-c", script],
                                env=env, capture_output=True).returncode
            self.assertEqual(rc, expected, repr(value))


if __name__ == "__main__":
    sys.exit(unittest.main())
