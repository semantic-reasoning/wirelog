#!/usr/bin/env python3
"""Self-test the uncrustify PR gate (scripts/ci/run-uncrustify-gate.py).

The gate runs `uncrustify --check` once per changed file.  It must fail when
any file is misformatted and also when uncrustify itself fails without
printing a FAIL line (a crash or parse error on any file, not only the last
one), and the results file it writes must let the summary count findings
without counting PASS or parse-progress lines.  Fake formatters stand in for
uncrustify so the test needs no installed tool.
"""

from __future__ import annotations

import os
import re
import subprocess
import sys
import tempfile
import textwrap
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
GATE = ROOT / "scripts/ci/run-uncrustify-gate.py"
LINT_PR = ROOT / ".github/workflows/lint-pr.yml"
LINT_MAIN = ROOT / ".github/workflows/lint-main.yml"

# A fake formatter: behaviour per file is chosen by the file's first line.
FAKE = textwrap.dedent("""\
    #!/usr/bin/env python3
    import sys
    path = sys.argv[-1]
    first = open(path, encoding="utf-8").readline().strip()
    sys.stderr.write("do_source_file: Parsing: %s as language C\\n" % path)
    if first == "bad":
        sys.stderr.write("FAIL: %s (File size changed from 4 to 5)\\n" % path)
        sys.exit(1)
    if first == "crash":
        sys.stderr.write("Segmentation fault\\n")
        sys.exit(139)
    print("PASS: %s (4 bytes)" % path)
    """)


class GateTest(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory(prefix="wirelog-uncrustify-gate-")
        self.dir = Path(self.tmp.name)
        script = self.dir / "fake_uncrustify.py"
        script.write_text(FAKE, encoding="utf-8")
        if os.name == "nt":
            # Windows runs no shebang script; wrap it in a batch file.
            self.fake = self.dir / "fake_uncrustify.cmd"
            self.fake.write_text(
                f'@echo off\r\n"{sys.executable}" "{script}" %*\r\n'
                "exit /b %ERRORLEVEL%\r\n",
                encoding="utf-8")
        else:
            self.fake = script
            self.fake.chmod(0o755)
        (self.dir / "uncrustify.cfg").write_text("", encoding="utf-8")
        self.results = self.dir / "format-results.txt"

    def tearDown(self) -> None:
        self.tmp.cleanup()

    def source(self, name: str, kind: str) -> str:
        (self.dir / name).write_text(kind + "\n", encoding="utf-8")
        return name

    def run_gate(self, files: list[str], formatter: Path | None = None,
                 env: dict[str, str] | None = None):
        cmd = [sys.executable, str(GATE), "--results", str(self.results),
               "--uncrustify", str(formatter or self.fake),
               "--config", "uncrustify.cfg", *files]
        return subprocess.run(cmd, cwd=self.dir, capture_output=True,
                              text=True, encoding="utf-8", env=env,
                              timeout=60)

    def findings(self) -> int:
        text = self.results.read_text(encoding="utf-8")
        return len(re.findall(r"(?m)^(?:FAIL|ERROR)", text))

    def test_all_pass(self) -> None:
        files = [self.source("a.c", "ok"), self.source("b.h", "ok")]
        r = self.run_gate(files)
        self.assertEqual(r.returncode, 0, r.stdout + r.stderr)
        self.assertEqual(self.findings(), 0)
        self.assertIn("PASS: a.c", self.results.read_text(encoding="utf-8"))

    def test_misformatted_file_fails(self) -> None:
        files = [self.source("a.c", "bad"), self.source("b.c", "ok")]
        r = self.run_gate(files)
        self.assertEqual(r.returncode, 1, r.stdout + r.stderr)
        self.assertEqual(self.findings(), 1)

    def test_crash_before_last_file_fails(self) -> None:
        files = [self.source("a.c", "crash"), self.source("b.c", "ok")]
        r = self.run_gate(files)
        self.assertEqual(r.returncode, 1, r.stdout + r.stderr)
        text = self.results.read_text(encoding="utf-8")
        self.assertIn("ERROR: a.c: uncrustify exited 139", text)
        self.assertEqual(self.findings(), 1)

    def test_missing_formatter_fails(self) -> None:
        files = [self.source("a.c", "ok")]
        r = self.run_gate(files, formatter=self.dir / "absent")
        self.assertEqual(r.returncode, 1, r.stdout + r.stderr)
        self.assertEqual(self.findings(), 1)

    def test_output_is_utf8_whatever_the_locale(self) -> None:
        # The ERROR line names the source file, which may be non-ASCII, and
        # the OSError text before it is localized on Windows.  The gate must
        # print both as UTF-8, like the results file, rather than in the
        # console's code page.
        files = [self.source("\u00e9.c", "ok")]
        env = dict(os.environ, PYTHONIOENCODING="latin-1")
        r = self.run_gate(files, formatter=self.dir / "absent", env=env)
        self.assertEqual(r.returncode, 1, r.stdout + r.stderr)
        self.assertIn("ERROR: \u00e9.c: uncrustify exited 127", r.stdout)
        self.assertEqual(self.findings(), 1)

    def test_no_files_passes(self) -> None:
        r = self.run_gate([])
        self.assertEqual(r.returncode, 0, r.stdout + r.stderr)
        self.assertEqual(self.findings(), 0)


class WorkflowWiringTest(unittest.TestCase):
    """lint-pr.yml must use the gate script and count only real findings."""

    def setUp(self) -> None:
        self.text = LINT_PR.read_text(encoding="utf-8")
        start = self.text.index("  uncrustify-check:\n")
        self.job = self.text[start:]

    def test_gate_step_runs_the_script(self) -> None:
        step = self.job.split("- name: Run uncrustify (hard gate)", 1)[1]
        step = step.split("- name:", 1)[0]
        self.assertIn("scripts/ci/run-uncrustify-gate.py", step)
        self.assertIn("--results format-results.txt", step)
        self.assertNotIn("| while read", step)
        # A renamed-and-edited file is a changed file too.
        self.assertIn("--diff-filter=ACMR", step)

    def test_summary_counts_only_findings(self) -> None:
        step = self.job.split("- name: Publish results", 1)[1]
        self.assertIn("grep -cE '^(FAIL|ERROR)' format-results.txt", step)
        self.assertNotIn("wc -l < format-results.txt", step)

    def test_main_monitor_runs_the_script(self) -> None:
        text = LINT_MAIN.read_text(encoding="utf-8")
        step = text.split("- name: Run uncrustify", 1)[1]
        step = step.split("- name:", 1)[0]
        self.assertIn("scripts/ci/run-uncrustify-gate.py", step)
        self.assertIn("--results format-results.txt", step)
        self.assertNotIn("xargs", step)

    def test_main_monitor_summary_counts_only_findings(self) -> None:
        text = LINT_MAIN.read_text(encoding="utf-8")
        step = text.split("- name: Publish results", 1)[1]
        self.assertIn("grep -cE '^(FAIL|ERROR)' format-results.txt", step)
        self.assertNotIn("wc -l < format-results.txt", step)


if __name__ == "__main__":
    unittest.main(verbosity=2)
