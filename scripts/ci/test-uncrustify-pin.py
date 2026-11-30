#!/usr/bin/env python3
"""Contract: both lint workflows check formatting with one pinned uncrustify.

The pin (release version and the sha256 of its release tarball) lives only
in .github/actions/setup-uncrustify/action.yml as input defaults.  The action
must verify the tarball before extracting it, accept a binary only when
`--version` prints exactly what a release-tarball build prints
(`Uncrustify-<version>_f`), and key its cache on the pin and the runner
image.  lint-pr.yml and lint-main.yml must install uncrustify only through
that action, pass it no inputs, and run the formatter the action reports.

This is a targeted static scan (no YAML dependency), like
test-branch-protection-contract.py.  The mutants below (a short sha, no
verify step, a version check without `_f`, a tag-pinned cache action, a cache
key without the image, the archive URL, the image read from the `env`
context, a missing path output, PATH entry, output wiring or final version
check; apt install, caller inputs and a formatter path not from the action)
show that the checks they target can fail.  Not every check has a mutant.
"""

from __future__ import annotations

import re
import sys
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
ACTION = Path(".github/actions/setup-uncrustify/action.yml")
LINT_PR = Path(".github/workflows/lint-pr.yml")
LINT_MAIN = Path(".github/workflows/lint-main.yml")
USES = "uses: ./.github/actions/setup-uncrustify"


def read(path: Path) -> str:
    return (ROOT / path).read_text(encoding="utf-8")


def input_default(text: str, name: str) -> str | None:
    block = re.search(rf"(?m)^  {name}:\n((?:    .*\n)+)", text)
    if block is None:
        return None
    default = re.search(r"(?m)^    default:\s*'?([^'\s]+)'?\s*$", block.group(1))
    return default.group(1) if default else None


def action_errors(text: str) -> list[str]:
    errors = []
    version = input_default(text, "version")
    sha = input_default(text, "sha256")
    if version is None or not re.fullmatch(r"\d+\.\d+\.\d+", version):
        errors.append("version input default is not a release number")
    if sha is None or not re.fullmatch(r"[0-9a-f]{64}", sha):
        errors.append("sha256 input default is not 64 lowercase hex digits")
    url = ("https://github.com/uncrustify/uncrustify/releases/download/"
           "uncrustify-${VERSION}/uncrustify-${VERSION}.tar.gz")
    if url not in text:
        errors.append("tarball is not the release asset URL")
    verify = text.find("sha256sum -c")
    extract = text.find("tar -xzf")
    if verify < 0 or extract < 0 or verify > extract:
        errors.append("tarball is not verified with sha256sum -c before tar -xzf")
    if 'want="Uncrustify-${VERSION}_f"' not in text:
        errors.append("version check does not expect Uncrustify-<version>_f")
    if not re.search(r'(?m)^\s*test "\$\("\$bin" --version\)" = "\$want"\s*$', text):
        errors.append("binary is not version-checked by absolute path")
    cache = re.search(r"(?m)^\s*uses: actions/cache@([0-9a-f]{40}) # v\S+$", text)
    if cache is None:
        errors.append("actions/cache is not pinned to a commit SHA")
    key = re.search(r"(?m)^\s*key:\s*(.+)$", text)
    for part in ("inputs.version", "inputs.sha256", "runner.os",
                 "runner.arch", "steps.image.outputs.image"):
        if key is None or part not in key.group(1):
            errors.append(f"cache key lacks {part}")
    if 'run: echo "image=${ImageOS:-unknown}" >> "$GITHUB_OUTPUT"' not in text:
        errors.append("image step does not read ImageOS from the shell")
    if "value: ${{ steps.build.outputs.path }}" not in text:
        errors.append("path output is not wired to the build step")
    if 'echo "path=$bin" >> "$GITHUB_OUTPUT"' not in text:
        errors.append("build step does not report the binary path")
    if 'echo "$prefix/bin" >> "$GITHUB_PATH"' not in text:
        errors.append("build step does not put the binary on PATH")
    runs = len(re.findall(r"(?m)^\s+run: (?:\||echo )", text))
    shells = len(re.findall(r"(?m)^\s+shell: bash$", text))
    if runs == 0 or runs != shells:
        errors.append("every composite run step needs shell: bash")
    return errors


def job_block(text: str, job: str) -> str:
    start = text.find(f"\n  {job}:\n")
    if start < 0:
        return ""
    end = re.search(r"(?m)^  [A-Za-z0-9_-]+:\n", text[start + 2:])
    return text[start:start + 2 + end.start()] if end else text[start:]


def workflow_errors(text: str) -> list[str]:
    errors = []
    job = job_block(text, "uncrustify-check")
    if not job:
        return ["uncrustify-check job missing"]
    step = re.search(
        rf"(?m)^      - name: Install uncrustify\n        id: uncrustify\n"
        rf"        {re.escape(USES)}\n(?!        with:)", job)
    if step is None:
        errors.append("Install uncrustify is not the setup action without inputs")
    if text.count(USES) != 1:
        errors.append("setup action must be used exactly once")
    if re.search(r"apt-get install[^\n]*\buncrustify\b", job):
        errors.append("uncrustify is still installed from apt")
    path = '"${{ steps.uncrustify.outputs.path }}"'
    if f"--uncrustify {path}" not in job:
        errors.append("formatter that checks files is not the action's path")
    return errors


def mutate(text: str, old: str, new: str) -> str:
    count = text.count(old)
    if count != 1:
        raise AssertionError(f"mutation anchor occurs {count} times: {old!r}")
    return text.replace(old, new)


class ActionContract(unittest.TestCase):
    def setUp(self) -> None:
        self.text = read(ACTION)

    def test_real_action_passes(self) -> None:
        self.assertEqual(action_errors(self.text), [])

    def test_mutants_fail(self) -> None:
        sha = input_default(self.text, "sha256")
        mutants = {
            "short sha": (f"default: '{sha}'", f"default: '{sha[:-1]}'"),
            "no verify": ("sha256sum -c", "true"),
            "no _f": ('want="Uncrustify-${VERSION}_f"',
                      'want="Uncrustify-${VERSION}"'),
            "cache by tag": ("uses: actions/cache@", "uses: actions/cache@v6 #"),
            "key without image": ("-${{ steps.image.outputs.image }}", ""),
            "image from env context": ('run: echo "image=${ImageOS:-unknown}"',
                                       'run: echo "image=${{ env.ImageOS }}"'),
            "no path output": ('echo "path=$bin" >> "$GITHUB_OUTPUT"', "true"),
            "no PATH entry": ('echo "$prefix/bin" >> "$GITHUB_PATH"', "true"),
            "output unwired": ("value: ${{ steps.build.outputs.path }}",
                               "value: uncrustify"),
            "no final version check": ('test "$("$bin" --version)" = "$want"',
                                       "true"),
            "archive url": ("/releases/download/uncrustify-${VERSION}/",
                            "/archive/refs/tags/"),
        }
        for name, (old, new) in mutants.items():
            with self.subTest(name):
                self.assertNotEqual(action_errors(mutate(self.text, old, new)), [])


class WorkflowContract(unittest.TestCase):
    def test_lint_workflows_use_the_action(self) -> None:
        for path in (LINT_PR, LINT_MAIN):
            with self.subTest(str(path)):
                self.assertEqual(workflow_errors(read(path)), [])

    def test_mutants_fail(self) -> None:
        main = read(LINT_MAIN)
        with self.subTest("main path"):
            self.assertNotEqual(workflow_errors(mutate(
                main, '--uncrustify "${{ steps.uncrustify.outputs.path }}"',
                "--uncrustify uncrustify")), [])
        text = read(LINT_PR)
        mutants = {
            "apt": (f"        {USES}\n",
                    "        run: sudo apt-get install -y uncrustify\n"),
            "inputs": (f"        {USES}\n",
                       f"        {USES}\n        with:\n          version: 0.1.0\n"),
            "path": ('--uncrustify "${{ steps.uncrustify.outputs.path }}"',
                     "--uncrustify uncrustify"),
        }
        for name, (old, new) in mutants.items():
            with self.subTest(name):
                self.assertNotEqual(workflow_errors(mutate(text, old, new)), [])


if __name__ == "__main__":
    sys.exit(0 if unittest.main(verbosity=2, exit=False).result.wasSuccessful() else 1)
