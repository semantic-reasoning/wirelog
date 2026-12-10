"""Exercise Main's advisory collector against partial reruns and lost jobs."""

import argparse
import importlib.util
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch


SPEC = importlib.util.spec_from_file_location("evidence", Path(__file__).with_name("main-tsan-evidence.py"))
evidence = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(evidence)
SHA = "a" * 40
BUILD = evidence.build_name("gcc")
SHARDS = [f"TSan / ubuntu-26.04 / gcc / shard {i} of 2" for i in (1, 2)]
INVENTORY = "tsan-pr-exempt+unit - wirelog:alpha\nunit - wirelog:beta\n"


def job(name, attempt, outcome="success"):
    return {
        "name": name, "run_attempt": attempt, "run_id": 42, "head_sha": SHA,
        "status": "completed", "conclusion": outcome, "steps": [{
            "name": "Upload build evidence" if name == BUILD else "Upload shard evidence",
            "conclusion": "success"}],
        "created_at": "2026-12-06T00:00:00Z", "started_at": "2026-12-06T00:01:00Z",
        "completed_at": "2026-12-06T00:02:00Z",
    }


def skipped_build(attempt):
    return dict(job(BUILD, attempt, "skipped"), steps=[],
                created_at="2026-12-09T21:17:12Z",
                started_at="2026-12-09T21:17:12Z",
                completed_at="2026-12-09T21:17:11Z")


class MainTsanEvidenceTests(unittest.TestCase):
    def setUp(self):
        fixture = tempfile.TemporaryDirectory()
        self.addCleanup(fixture.cleanup)
        self.root = Path(fixture.name)
        self.args = argparse.Namespace(
            sha=SHA, run="42", attempt=2, compiler="gcc", count=2, download=False,
            artifact=self.root, directory=self.root / "selected", summary=self.root / "summary")
        self.history = [job(BUILD, 1), *(job(name, 1) for name in SHARDS), job(SHARDS[1], 2)]
        self.canonical = self.root / "main-tsan-inventory-gcc-a1"
        self.canonical.mkdir()
        (self.canonical / "full.txt").write_text(INVENTORY, encoding="utf-8")
        evidence.write_json(self.canonical / "build.json",
                            dict(evidence.identity(self.args, 1), options={}, environment={}))
        build_outcome = self.root / "main-tsan-build-outcome-gcc-a1"
        build_outcome.mkdir()
        evidence.write_json(build_outcome / "outcome.json", dict(evidence.identity(self.args, 1),
                            compile="success", package="success", upload="success"))
        self.fixture(1, 1)
        self.fixture(2, 1)
        self.fresh = self.fixture(2, 2)

    def fixture(self, shard, attempt):
        directory = self.root / f"main-tsan-evidence-gcc-{shard}-a{attempt}"
        directory.mkdir()
        assigned = INVENTORY.splitlines()[shard - 1]
        evidence.write_json(directory / "manifest.json",
                            dict(evidence.identity(self.args, attempt), shard=shard, count=2,
                                 full_tests=len(INVENTORY.splitlines()), slice_tests=1))
        evidence.write_json(directory / "outcome.json",
                            dict(plan="success", test="success", verify="success"))
        (directory / "full.txt").write_text(INVENTORY, encoding="utf-8")
        (directory / "slice.txt").write_text(assigned + "\n", encoding="utf-8")
        (directory / "build-attempt.txt").write_text("1\n", encoding="utf-8")
        (directory / "results.jsonl").write_text(
            json.dumps({"name": assigned, "result": "OK"}) + "\n", encoding="utf-8")
        return directory

    def collect(self):
        ledger = evidence.latest_jobs(self.history, [BUILD, *SHARDS], SHA, "42", 2)
        with patch.object(evidence, "jobs", return_value=ledger):
            evidence.collect(self.args)

    def test_partial_rerun_retains_untouched_sibling_and_build(self):
        self.collect()
        self.assertEqual(evidence.read(self.args.directory / "shard-2/manifest.json"),
                         evidence.read(self.fresh / "manifest.json"))
        self.assertIn("2 scheduled tests", evidence.read(self.args.summary))

    def test_copied_check_keeps_original_attempt_and_timing(self):
        for original in self.history[:2]:
            self.history.append(dict(original, run_attempt=2, created_at="2026-12-06T01:00:00Z"))
        self.collect()
        self.assertEqual(evidence.read(self.args.directory / "shard-1/manifest.json"),
                         evidence.read(self.root / "main-tsan-evidence-gcc-1-a1/manifest.json"))
        self.assertIn(f"| {BUILD} | 1 | success | 1.0 | 1.0 |", evidence.read(self.args.summary))

    def test_copied_check_without_original_execution_fails(self):
        copy = dict(job(BUILD, 2), created_at="2026-12-06T01:00:00Z")
        with self.assertRaisesRegex(ValueError, "no matching execution"):
            evidence.latest_jobs([copy], [BUILD], SHA, "42", 2)

    def test_skipped_build_before_check_creation_is_reported(self):
        self.history[0] = skipped_build(1)
        with self.assertRaisesRegex(ValueError, r"build: skipped"):
            self.collect()
        summary = evidence.read(self.args.summary)
        self.assertIn(f"| {BUILD} | 1 | skipped | unavailable | unavailable |", summary)
        self.assertIn("Partial total build and shard execution minutes: 2.0.", summary)

    def test_newer_skipped_build_supersedes_old_success(self):
        self.history.append(skipped_build(2))
        with self.assertRaisesRegex(ValueError, r"build: skipped"):
            self.collect()
        self.assertIn(f"| {BUILD} | 2 | skipped | unavailable | unavailable |",
                      evidence.read(self.args.summary))

    def test_missing_current_receipt_does_not_reuse_old_success(self):
        self.fresh.rename(self.root / "lost")
        with self.assertRaisesRegex(ValueError, "missing or unreadable outcome"):
            self.collect()

    def test_failed_or_cancelled_latest_job_supersedes_old_success(self):
        self.history[-1]["conclusion"] = "cancelled"
        with self.assertRaisesRegex(ValueError, "cancelled"):
            self.collect()

    def test_build_failure_is_visible(self):
        self.history.append(job(BUILD, 2, "failure"))
        with self.assertRaisesRegex(ValueError, r"build: failure"):
            self.collect()

    def test_advisory_success_cannot_hide_failed_step(self):
        evidence.write_json(self.fresh / "outcome.json",
                            dict(plan="success", test="failure", verify="success"))
        with self.assertRaisesRegex(ValueError, "nonpassing raw"):
            self.collect()

    def test_consistent_exclusion_is_rejected_against_unsliced_build(self):
        (self.fresh / "full.txt").write_text(INVENTORY.splitlines()[1] + "\n",
                                            encoding="utf-8")
        with self.assertRaisesRegex(ValueError, "complete, ordered"):
            self.collect()

    def test_wrong_artifact_attempt_is_rejected(self):
        manifest = self.fresh / "manifest.json"
        row = json.loads(evidence.read(manifest))
        evidence.write_json(manifest, dict(row, run_attempt="1"))
        with self.assertRaisesRegex(ValueError, "wrong evidence provenance"):
            self.collect()

    def test_ambiguous_and_future_jobs_fail_closed(self):
        for extra, message in ((job(BUILD, 3), "invalid"), (job(BUILD, 1), "duplicate")):
            with self.subTest(message=message), self.assertRaisesRegex(ValueError, message):
                evidence.latest_jobs([*self.history, extra], [BUILD, *SHARDS], SHA, "42", 2)


if __name__ == "__main__":
    unittest.main()
