"""A CLI run must produce a fresh output and cannot supply its own answer."""

from pathlib import Path
import subprocess
import sys
import tempfile


def main():
    runner = Path(__file__).resolve().parents[1] / "golden_example_diff.py"
    with tempfile.TemporaryDirectory() as root:
        example = Path(root) / "example"
        example.mkdir()
        expected = example / "expected.csv"
        expected.write_text("1\n", encoding="utf-8")
        (example / "out.csv").write_text("1\n", encoding="utf-8")
        program = ('.decl seed(x: int64)\nseed(2).\n'
                   '.decl result(x: int64)\nresult(X) :- seed(X).\n')
        for outputs, diagnostic in [
            ('.output result("example/out.csv")\n'
             '.decl copy(x: int64)\ncopy(X) :- seed(X).\n'
             '.output copy("example/expected.csv")\n',
             "out.csv does not match committed expected.csv"),
            ("", "out.csv was not written"),
        ]:
            (example / "test.dl").write_text(program + outputs, encoding="utf-8")
            result = subprocess.run(
                [sys.executable, str(runner), "--cli", sys.argv[1],
                 "--root", root, "--dir", "example", "--program", "test.dl",
                 "--same", "out.csv:expected.csv"],
                capture_output=True, text=True, encoding="utf-8")
            if result.returncode != 1 or diagnostic not in result.stderr:
                sys.exit(f"Expected {diagnostic!r}, got {result!r}")
            if expected.read_text(encoding="utf-8") != "1\n":
                sys.exit("The runner modified the original reference")


if __name__ == "__main__":
    main()
