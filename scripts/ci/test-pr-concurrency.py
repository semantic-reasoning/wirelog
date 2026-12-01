#!/usr/bin/env python3
"""Every workflow triggered by `pull_request` cancels its superseded runs.

A new push to a PR branch makes the runs for the previous head obsolete;
letting them finish only holds runners the new head is queued behind.  Each
top-level workflow with a `pull_request` trigger must therefore carry exactly
this top-level block:

    concurrency:
      group: ${{ github.workflow }}-${{ github.event.pull_request.number || github.run_id }}
      cancel-in-progress: ${{ github.event_name == 'pull_request' }}

The group keys on the PR number, so only runs of the same workflow for the
same PR replace each other.  Every other event (push to main,
workflow_dispatch) falls back to `github.run_id`, a group of its own, and
`cancel-in-progress` is false outside `pull_request`, so main-branch and
manually dispatched runs are never cancelled or collapsed into one pending
run.  `pull_request_target` workflows are out of scope (the CLA check is
cheap and keys on its own events).

Like the other workflow contract checks this reads the text structurally and
needs no YAML dependency, so it runs on every platform of the abi suite.
"""

from __future__ import annotations

from pathlib import Path
import re
import unittest


WORKFLOWS = Path(__file__).resolve().parents[2] / ".github/workflows"
EXPECTED = (
    "concurrency:\n"
    "  group: ${{ github.workflow }}-"
    "${{ github.event.pull_request.number || github.run_id }}\n"
    "  cancel-in-progress: ${{ github.event_name == 'pull_request' }}\n"
)


def top_level_block(text: str, key: str) -> str | None:
    match = re.search(r"^" + re.escape(key) + r":[^\n]*\n(?:(?:[ #][^\n]*)?\n)*",
                      text, re.MULTILINE)
    return match[0] if match else None


def has_pull_request_trigger(text: str) -> bool:
    on = top_level_block(text, "on")
    assert on is not None, "workflow has no top-level on: block"
    return re.search(r"^  pull_request:", on, re.MULTILINE) is not None


def check(text: str) -> list[str]:
    if not has_pull_request_trigger(text):
        return []
    blocks = re.findall(r"^concurrency:", text, re.MULTILINE)
    if len(blocks) != 1:
        return [f"expected one top-level concurrency block, found {len(blocks)}"]
    match = re.search(r"^concurrency:\n(?:  [^\n]*\n)*", text, re.MULTILINE)
    if match[0] != EXPECTED:
        return ["concurrency block differs from the superseded-run contract:\n"
                + match[0]]
    return []


class PrConcurrencyContract(unittest.TestCase):
    def workflows(self):
        paths = sorted(WORKFLOWS.glob("*.yml"))
        self.assertTrue(paths, f"no workflows found under {WORKFLOWS}")
        return paths

    def test_every_pull_request_workflow_cancels_superseded_runs(self):
        covered = []
        for path in self.workflows():
            text = path.read_text(encoding="utf-8")
            with self.subTest(workflow=path.name):
                self.assertEqual(check(text), [])
            if has_pull_request_trigger(text):
                covered.append(path.name)
        # ci-pr.yml carries the required PR gate; if the trigger detection
        # stopped matching it, the loop above would pass vacuously.
        self.assertIn("ci-pr.yml", covered)

    def test_checker_rejects_missing_and_wrong_blocks(self):
        base = "name: X\n\non:\n  pull_request:\n    branches: [main]\n\n"
        jobs = "jobs:\n  a:\n    runs-on: ubuntu-latest\n"
        self.assertEqual(check(base + EXPECTED + "\n" + jobs), [])
        self.assertTrue(check(base + jobs))
        self.assertTrue(check(base + EXPECTED.replace(
            "github.event_name == 'pull_request'", "true") + "\n" + jobs))
        self.assertTrue(check(base + EXPECTED.replace(
            "github.run_id", "github.ref") + "\n" + jobs))
        # Non-PR workflows are not constrained.
        self.assertEqual(check("on:\n  push:\n    branches: [main]\n\n" + jobs),
                         [])
        # pull_request_target alone does not count as pull_request.
        self.assertEqual(check("on:\n  pull_request_target:\n\n" + jobs), [])


if __name__ == "__main__":
    unittest.main()
