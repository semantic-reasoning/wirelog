#!/usr/bin/env python3
"""Ubuntu jobs call python3 unless a step provides `python` first.

`runs-on: ubuntu-latest` is served by two runner pools.  The self-hosted
pool has /usr/bin/python3 but no `python` command, so a bare `python` call
passes on one pool and exits 127 on the other (Perf Nightly run
47026127056, "Perf portfolio SKIP-rate history").  A job may still call
`python` after a step that puts one on PATH: the setup-meson action (its
uv environment), actions/setup-python, or a step that writes GITHUB_PATH.

The check covers jobs whose own runs-on line names ubuntu; a runner chosen
through a matrix expression is not resolved.  Like the other workflow
contract checks it reads the text structurally and needs no YAML
dependency.
"""

from __future__ import annotations

from pathlib import Path
import re
import unittest


WORKFLOWS = Path(__file__).resolve().parents[2] / ".github/workflows"
JOB = re.compile(r"^  ([A-Za-z0-9_-]+):\n(.*?)(?=^  [A-Za-z0-9_-]+:\n|^\S|\Z)",
                 re.MULTILINE | re.DOTALL)
BARE_PYTHON = re.compile(
    r"^\s*(?:[A-Z_][A-Z0-9_]*=\S*\s+)*python(?:\s|$)", re.MULTILINE)
PROVIDES_PYTHON = re.compile(r"setup-meson|actions/setup-python|GITHUB_PATH")


def jobs(text: str) -> list[tuple[str, str]]:
    start = re.search(r"^jobs:\n", text, re.MULTILINE)
    if not start:
        return []
    return JOB.findall(text[start.end():])


def violations(text: str) -> list[str]:
    found = []
    for name, body in jobs(text):
        runs_on = re.search(r"^    runs-on:\s*(.+)$", body, re.MULTILINE)
        if not runs_on or "ubuntu" not in runs_on[1]:
            continue
        for call in BARE_PYTHON.finditer(body):
            if not PROVIDES_PYTHON.search(body[:call.start()]):
                end = body.find("\n", call.start())
                line = body[call.start():end if end >= 0 else None].strip()
                found.append(f"{name}: {line}")
    return found


class WorkflowPythonCommand(unittest.TestCase):
    def test_ubuntu_jobs_do_not_call_an_unprovided_python(self):
        paths = sorted(WORKFLOWS.glob("*.yml"))
        self.assertTrue(paths, f"no workflows under {WORKFLOWS}")
        checked = 0
        for path in paths:
            text = path.read_text(encoding="utf-8")
            checked += len(jobs(text))
            with self.subTest(workflow=path.name):
                self.assertEqual(violations(text), [])
        self.assertGreater(checked, 20, "job parsing matched almost nothing")

    def test_checker_flags_and_accepts_the_right_shapes(self):
        head = "on: push\njobs:\n"
        bare = ("  a:\n    runs-on: ubuntu-latest\n    steps:\n"
                "      - run: |\n          python x.py\n")
        self.assertEqual(violations(head + bare), ["a: python x.py"])
        with_env = bare.replace("python x.py", 'TMPDIR="$HOME/.tmp" python x.py')
        self.assertEqual(violations(head + with_env),
                         ['a: TMPDIR="$HOME/.tmp" python x.py'])
        self.assertEqual(violations(head + bare.replace("python ", "python3 ")),
                         [])
        provided = bare.replace(
            "    steps:\n",
            "    steps:\n      - uses: ./.github/actions/setup-meson\n")
        self.assertEqual(violations(head + provided), [])
        windows = bare.replace("ubuntu-latest", "windows-latest")
        self.assertEqual(violations(head + windows), [])
        # A second job is parsed on its own: the first job's setup step does
        # not cover it.
        second = bare.replace("  a:", "  b:")
        self.assertEqual(violations(head + provided + second),
                         ["b: python x.py"])


if __name__ == "__main__":
    unittest.main()
