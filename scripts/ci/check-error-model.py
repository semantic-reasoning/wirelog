#!/usr/bin/env python3
"""Keep the public error enum, runtime test cases and retry table in sync."""

import re
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]


def c_source(path):
    text = (ROOT / path).read_text(encoding="utf-8")
    return re.sub(r"/\*.*?\*/|//[^\n]*", " ", text, flags=re.S)


def main():
    header = c_source("wirelog/wirelog.h")
    enum = re.search(r"typedef\s+enum\s*\{([^{}]*)\}\s*wirelog_error_t\s*;", header)
    if not enum:
        raise SystemExit("cannot find wirelog_error_t")

    # Require explicit values. An implicit or unparsed member must never vanish.
    expected = []
    for member in enum[1].strip().rstrip(",").split(","):
        entry = re.fullmatch(r"\s*(WIRELOG_\w+)\s*=\s*([0-9]+)\s*", member)
        if not entry:
            raise SystemExit(f"unrecognized wirelog_error_t member: {member!r}")
        expected.append(entry.groups())
    if len({int(value) for _, value in expected}) != len(expected):
        raise SystemExit("duplicate wirelog_error_t value")

    cases = re.findall(
        r'\bERROR_CASE\(\s*(WIRELOG_\w+)\s*,\s*([0-9]+)\s*,\s*"[^"\n]+"\s*\)',
        c_source("tests/test_wirelog_public_api.c"),
    )
    rows = []
    for line in (ROOT / "docs/ERROR_MODEL.md").read_text(encoding="utf-8").splitlines():
        if not line.startswith("| `WIRELOG_"):
            continue
        cells = [cell.strip() for cell in line.strip("|").split("|")]
        if len(cells) != 5 or not all(cells) or not re.fullmatch(r"\d+\.\d+\.\d+", cells[3]):
            raise SystemExit(f"incomplete error table row: {line}")
        rows.append((cells[0].strip("`"), cells[1]))

    for label, actual in (("ERROR_CASE", cases), ("ERROR_MODEL.md", rows)):
        if sorted(actual) != sorted(expected):
            raise SystemExit(f"{label} differs from wirelog_error_t: expected {expected}, got {actual}")
    print(f"checked {len(expected)} public error codes")


if __name__ == "__main__":
    main()
