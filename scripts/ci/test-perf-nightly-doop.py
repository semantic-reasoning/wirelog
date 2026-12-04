#!/usr/bin/env python3
"""Verify the authoritative perf-nightly DOOP wiring is still active."""

from pathlib import Path
import re
import unittest


WORKFLOW = Path(__file__).resolve().parents[2] / ".github/workflows/perf-nightly.yml"
RUNNER = Path(__file__).resolve().parent / "run-perf-stable-linux.sh"


def job(text: str, name: str) -> str:
    match = re.search(
        rf"^  {re.escape(name)}:\n(.*?)(?=^  \S|\Z)",
        text,
        re.MULTILINE | re.DOTALL,
    )
    assert match, f"missing job: {name}"
    return match[1]


def step(text: str, name: str) -> str:
    matches = re.findall(
        rf"^      - name: {re.escape(name)}\n(.*?)(?=^      - |^  \S|\Z)",
        text,
        re.MULTILINE | re.DOTALL,
    )
    assert len(matches) == 1, f"expected exactly one step: {name}"
    return matches[0]


def field(body: str, key: str) -> str:
    match = re.search(
        rf"^        {re.escape(key)}:(?: [|>])?\n((?:          [^\n]*\n)+)",
        body,
        re.MULTILINE,
    )
    if match:
        return match[1]
    inline = re.search(rf"^        {re.escape(key)}: ([^\n]+)$", body,
                       re.MULTILINE)
    assert inline, f"missing {key} block"
    return inline[1] + "\n"


def validate(text: str, runner_text: str | None = None) -> None:
    if runner_text is None:
        runner_text = RUNNER.read_text(encoding="utf-8")
    stable = job(text, "perf-stable")
    assert re.search(
        r"^    runs-on: \[self-hosted, Linux, X64, perf\]$",
        stable, re.MULTILINE), \
        "authoritative DOOP path must run on the perf runner"
    assert "continue-on-error" not in stable, \
        "authoritative DOOP path must not hide failures"
    assert "github.repository == 'semantic-reasoning/wirelog'" in stable
    assert "github.ref == 'refs/heads/main'" in stable
    assert "group: wirelog-perf-linux" in stable
    assert re.search(r"^    needs: perf$", stable, re.MULTILINE), \
        "DOOP must queue behind the perf suite, which needs a quiet host"
    cond = re.search(r"^    if: (.+)$", stable, re.MULTILINE)
    assert cond and cond[1].startswith("${{ !cancelled() && "), \
        "DOOP must still run when the perf suite fails"
    assert "queue: max" in stable and "cancel-in-progress: false" in stable

    host = field(step(stable, "Verify perf runner capacity"), "run")
    assert "taskset -pc $$" in host, \
        "perf path must verify an actual permitted CPU affinity"

    wrapper = step(stable, "Run correctness and DOOP gates in the local perf image")
    assert "run-perf-stable-linux.sh" in field(wrapper, "run"), \
        "DOOP must use its local image wrapper"
    target = field(wrapper, "env")
    assert "WL_DOOP_PERF_GATE_TARGET_MS: ${{ vars.WL_DOOP_PERF_GATE_TARGET_MS }}" in target
    assert "image inspect" in runner_text and "run --pull=never" in runner_text
    assert '--user "$(id -u):$(id -g)"' in runner_text
    assert "--cpuset-cpus" not in runner_text, \
        "DOOP must retain the runner's full eligible CPU set"
    assert "bench/data/doop/download.sh" in runner_text
    assert "crdt_correctness_full cspa_correctness" in runner_text
    assert 'taskset -c "$affinity"' in runner_text, \
        "DOOP must retain the full available affinity for W=2"
    assert "doop_w2_gate" in runner_text and "--logbase doop-testlog" in runner_text, \
        "DOOP timing gate must remain registered and produce its isolated log"
    assert "check-doop-perf-gate-execution.sh" in runner_text
    assert runner_text.index("crdt_correctness_full cspa_correctness") \
        < runner_text.index('taskset -c "$affinity"')
    assert "set +e" in runner_text, \
        "the W=2 DOOP gate must still run when correctness fails"
    evidence = field(step(stable, "Capture DOOP execution evidence"), "run")
    assert '"workers": 2' in evidence and '"repeat": 5' in evidence
    assert '"governor": "%s"' in evidence, \
        "host evidence must retain the observed governor"
    assert '"mode": "strict-tagged"' in evidence, \
        "host evidence must report the governor-independent tagged mode"
    assert '"timing": "%s"' in evidence and "timing=" in evidence, \
        "host evidence must report the timing status the gate printed"
    assert '"target_ms": "%s"' in evidence and "target_ms=" in evidence, \
        "host evidence must report the target the gate applied"
    warn = step(stable, "Report an unconfigured DOOP timing target")
    assert "vars.WL_DOOP_PERF_GATE_TARGET_MS == ''" in warn, \
        "an unconfigured target must be visible on the run"
    assert "::warning" in field(warn, "run")
    upload = field(step(stable, "Upload DOOP execution evidence"), "with")
    assert "perf-artifacts/doop" in upload


class PerfNightlyDoopWorkflowTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.text = WORKFLOW.read_text(encoding="utf-8")

    def test_actual_workflow(self):
        validate(self.text)

    def test_doop_removal_fails(self):
        runner = RUNNER.read_text(encoding="utf-8").replace(
            "doop_w2_gate", "", 1)
        with self.assertRaisesRegex(AssertionError, "timing gate"):
            validate(self.text, runner)

    def test_single_cpu_affinity_fails(self):
        runner = RUNNER.read_text(encoding="utf-8").replace(
            'taskset -c "$affinity"', 'taskset -c 0', 1)
        with self.assertRaisesRegex(AssertionError, "full available affinity"):
            validate(self.text, runner)

    def test_doop_ahead_of_the_perf_suite_fails(self):
        anchor = "correctness + DOOP\n    needs: perf\n"
        self.assertEqual(self.text.count(anchor), 1)
        mutated = self.text.replace(anchor, "correctness + DOOP\n", 1)
        self.assertNotEqual(mutated, self.text)
        with self.assertRaisesRegex(AssertionError, "queue behind"):
            validate(mutated)

    def test_doop_skipped_after_a_suite_failure_fails(self):
        mutated = self.text.replace("${{ !cancelled() && ", "${{ ", 1)
        self.assertNotEqual(mutated, self.text)
        with self.assertRaisesRegex(AssertionError, "still run"):
            validate(mutated)

    def test_doop_always_run_guard_fails_when_removed(self):
        mutated = self.text.replace(
            "run-perf-stable-linux.sh", "missing-runner.sh", 1)
        with self.assertRaisesRegex(AssertionError, "local image wrapper"):
            validate(mutated)


if __name__ == "__main__":
    unittest.main()
