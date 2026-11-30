#!/usr/bin/env python3
"""Check each file with `uncrustify --check` and fail on any non-zero exit.

usage: run-uncrustify-gate.py --results FILE [--config CFG]
                              [--uncrustify PATH] [FILE ...]

Every file is checked even after a failure, so the results file lists all
findings.  A file whose check exits non-zero without printing a FAIL line
(a crash, a parse error, a missing formatter) gets an `ERROR:` line, so the
gate cannot pass on a formatter that never judged the file.  The results
file holds the formatter's combined output plus those ERROR lines; count
findings with `grep -cE '^(FAIL|ERROR)'`.  The per-file output is also
written to standard output, as UTF-8 regardless of the console code page.
"""

from __future__ import annotations

import argparse
import subprocess
import sys


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--results", required=True)
    parser.add_argument("--config", default="uncrustify.cfg")
    parser.add_argument("--uncrustify", default="uncrustify")
    parser.add_argument("files", nargs="*")
    args = parser.parse_args(argv)
    sys.stdout.reconfigure(encoding="utf-8", errors="replace")

    failed = 0
    with open(args.results, "w", encoding="utf-8") as results:
        for path in args.files:
            try:
                proc = subprocess.run(
                    [args.uncrustify, "-c", args.config, "--check", path],
                    stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
                    text=True, encoding="utf-8", errors="replace", check=False)
                output, code = proc.stdout, proc.returncode
            except OSError as error:
                output, code = f"{error}\n", 127
            if output and not output.endswith("\n"):
                output += "\n"
            if code != 0:
                failed += 1
                if not any(line.startswith("FAIL")
                           for line in output.splitlines()):
                    output += f"ERROR: {path}: uncrustify exited {code}\n"
            sys.stdout.write(output)
            results.write(output)

    if failed:
        print(f"uncrustify: {failed} file(s) failed the check.")
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
