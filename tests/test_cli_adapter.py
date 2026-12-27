# Copyright (C) CleverPlant
# SPDX-License-Identifier: LGPL-3.0-or-later
"""Check adapter selection in the production CLI with and without dlopen."""

import subprocess
import sys
from pathlib import Path
from tempfile import TemporaryDirectory


def main(cli, *plugins):
    with TemporaryDirectory() as directory:
        source = Path(directory) / "adapter.dl"
        source.write_text(
            '.decl src(x: int64)\n.input src(io="mock_plugin")\n'
            '.decl out(x: int64)\nout(17).\nout(x) :- src(x).\n.output out\n',
            encoding="utf-8",
        )

        def check(*args, error=None):
            run = subprocess.run(
                [cli, *args, source],
                capture_output=True,
                encoding="utf-8",
                timeout=60,
                check=False,
            )
            reads = run.stderr.splitlines().count("mock_plugin read")
            if error:
                valid = (run.returncode == 1 and error in run.stderr
                         and not run.stdout and reads == 0)
            else:
                valid = (run.returncode == 0 and reads == 1
                         and run.stdout.strip() == "out(17)")
            if not valid:
                raise SystemExit(f"expected error={error!r}, got {run!r}")

        check(error="no I/O adapter registered for scheme 'mock_plugin'")
        if plugins:
            good, bad = plugins
            check("--load-adapter", bad, error="ABI version mismatch")
            check("--load-adapter", good)
        else:
            check("--load-adapter", "unused", error="--load-adapter is not available")


if __name__ == "__main__":
    main(*sys.argv[1:])
