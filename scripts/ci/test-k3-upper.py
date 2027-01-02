"""Independent scalar and resumption fixtures for the Linux K3 production replay."""

import contextlib
import io
import json
import os
import runpy
import shlex
import subprocess
import sys
from pathlib import Path
from tempfile import TemporaryDirectory

import k3_routes
from k3_upper import Layout, consumed_front, price

HERE = Path(__file__).resolve().parent
PROBE = runpy.run_path(str(HERE / "check-k3-success.py"))
SOURCE = b"""
struct pair { int a, b; };
struct block { struct pair pairs[64]; };
struct larger { struct block x; int tail; };
struct bits { unsigned v : 1; };
union value { int a; double b; };
void sizes(void) {
    struct block exact = {0};
    struct larger short_by_two = {0};
    void (*callbacks[128])(int) = {0};
    int (*single)[128] = {0};
    int (*pointers[2])[128] = {0};
    struct bits bits = {0};
    union value variant = {0};
}
static int hits;
static int tick(int x) { ++hits; return x; }
void calls(void) {
    int one = tick(2);
    int sibling = tick(1) + tick(3);
    int nested = tick(tick(5));
}
struct session { void *evaluation_control; };
int wl_session_step(struct session *session) {
    if (tick(0) && tick(1)) { return 1; }
    if (!tick(1) || tick(0)) { return 2; }
    int selected = tick(1) ? tick(0) : tick(2);
    return hits == 5 ? selected : 3;
}
"""

DRIVER = r"""
#include "k3_call_trace.c"
struct session;
extern int wl_session_step(struct session *);
int main(void)
{
    ledger.lifecycle_key = 1;
    if (wl_session_step(NULL)) return 1;
    if (upper.depth || upper.work || upper.replay) return 2;
    trace.depth = 1;
    wl_k3_upper_push();
    wl_k3_upper_price(16, "outer", 0, 0);
    for (int i = 0; i < 2; ++i) {
        wl_k3_upper_push();
        wl_k3_upper_price(120, "child", 0, 0);
        wl_k3_upper_split(false);
        wl_k3_upper_pop(NULL);
        if (upper.gap != 136) return 3;
    }
    if (upper.peak != 256 || upper.work != 256 || upper.replay != 272 ||
        upper.excess || upper.spans != 2) return 4;
    wl_k3_upper_price(121, "tail", 0, 0);
    wl_k3_upper_split(false);
    if (upper.peak != 257 || upper.excess != 1) return 5;
    wl_k3_upper_pop(NULL);
    wl_k3_upper_push();
    wl_k3_upper_price(15, "single", 0, 11);
    wl_k3_upper_push();
    wl_k3_upper_price(5, "callee", 0, 0);
    wl_k3_upper_split(false);
    wl_k3_upper_pop(NULL);
    if (upper.gap != 9) return 6;
    wl_k3_upper_pop(NULL);
    return upper.depth != 0;
}
"""


def check_schema(row):
    """Reprice both formerly oversized zero initializers on the production layout."""
    args = row.get("arguments") or shlex.split(row["command"])
    source = subprocess.check_output(
        [*args[: args.index("-MD")], "-w", "-E", "-P", row["file"]],
        cwd=row["directory"],
    )
    tree = json.loads(
        subprocess.check_output(
            [
                args[0],
                "-std=c11",
                "-x",
                "cpp-output",
                "-w",
                "-Xclang",
                "-ast-dump=json",
                "-fsyntax-only",
                "-",
            ],
            input=source,
        )
    )
    layout = Layout(tree)
    targets = {"col_rel_set_schema_impl_capacity", "col_rel_prepare_column_types"}
    seen = set()
    staged = False
    for fn in tree["inner"]:
        if fn.get("name") not in targets or fn["kind"] != "FunctionDecl":
            continue
        for node in PROBE["walk"](fn):
            if node.get("kind") == "CompoundStmt":
                seen.add(fn["name"])
            if node.get("kind") != "VarDecl" or not node.get("init"):
                continue
            if node["inner"][0]["kind"] != "InitListExpr":
                continue
            amount = price(node, layout)
            if amount > 256:
                raise ValueError(f"oversized initializer in {fn['name']} at {amount}")
            if node["type"]["qualType"] == "wl_columnar_relation_schema_stage_t":
                if amount != 28:
                    raise ValueError(f"schema staging cost changed to {amount}")
                staged = True
    if seen != targets or not staged:
        raise ValueError("missing production schema preparation")


def check_rows(trace):
    """Mutate a real trace to exercise upper pairing independently of receipts."""
    rows = trace.splitlines()
    if rows[0] != "UPPER wl_session_step 1 65 0 65 0 0 0":
        raise ValueError("wrong cost or branch selection in instrumented STEP")
    actor = {"api": "step", "turns": 1}
    span = "SPAN wl_session_step 65 1 0 0 1 0 0 0 entry - 0 0 0 return - 0 0 0"
    block = [span, *rows]
    route = k3_routes.join(block, actor)
    if route["peak_span"]["position"] != 1 or route["unresolved"]:
        raise ValueError("lost entry-to-return interval")
    corrupt = (
        [span.replace("65 1", "65 0"), *rows],
        [span.replace("entry - 0 0 0", "entry - 0 0 1"), *rows],
        [span.replace("0 0 1 0", "0 0 1 1"), *rows],
        [span, rows[0].replace("step", "snapshot"), *rows[1:]],
        [*block[:8], block[8][:-1] + "1", block[9]],
    )
    for candidate in corrupt:
        try:
            k3_routes.join(candidate, actor)
        except ValueError:
            continue
        raise ValueError("accepted damaged route")
    with contextlib.redirect_stdout(io.StringIO()):
        check = PROBE["upper_records"]
        clean, wide = check(trace * 22, "fixture")
        if wide or clean.splitlines() != rows[1:] * 22:
            raise ValueError("upper pairing changed the underlying trace")
        for bad in (
            "",
            rows[0] + "\n" + rows[0],
            "UPPER wrong 1 65 0 65 0 0 0",
            "UPPER wl_session_step 1 257 0 257 0 0 0",
            "UPPER wl_session_step 1 65 0 65 0 1 65",
        ):
            try:
                check(
                    trace.replace(rows[0] + "\n", bad + "\n" if bad else "")
                    + trace * 21,
                    "fixture",
                )
            except ValueError:
                continue
            raise ValueError(f"accepted corrupt upper row {bad!r}")


def check(build):
    db = json.loads((build / "compile_commands.json").read_text(encoding="utf-8"))
    row = next(r for r in db if r["file"].endswith("/wirelog/evaluation_control.c"))
    check_schema(
        next(
            r
            for r in db
            if r["file"].endswith("/wirelog/columnar/relation.c")
            and r["output"].startswith("libwirelog.")
        )
    )
    compiler = (row.get("arguments") or shlex.split(row["command"]))[0]
    cc = [compiler, "-std=c11", "-x", "c"]
    tree = json.loads(
        subprocess.check_output(
            [*cc, "-Xclang", "-ast-dump=json", "-fsyntax-only", "-"], input=SOURCE
        )
    )
    layout = Layout(tree)
    decl = {n["name"]: n for n in PROBE["walk"](tree) if n.get("kind") == "VarDecl"}
    for name, spent in (("one", 3), ("sibling", 0), ("nested", 0)):
        if consumed_front(decl[name], layout) != spent:
            raise ValueError(f"incorrect resumed front for {name}")
    for name, expected in (
        ("exact", 256),
        ("callbacks", 256),
        ("single", 2),
        ("pointers", 4),
        ("short_by_two", 258),
    ):
        if price(decl[name], layout) != expected:
            raise ValueError(f"wrong initialization cost for {name}")
    for name in ("bits", "variant"):
        try:
            price(decl[name], layout)
        except ValueError:
            continue
        raise ValueError(f"implicit layout accepted for {name}")
    with TemporaryDirectory() as temp:
        obj = Path(temp) / "test.o"
        exe = Path(temp) / "test"
        rewritten = PROBE["rewrite"](SOURCE, tree, False, True)
        subprocess.run([*cc, "-c", "-", "-o", obj], input=rewritten, check=True)
        subprocess.run(
            [
                compiler,
                obj,
                "-I",
                HERE.parents[1] / "tests",
                "-std=c11",
                "-x",
                "c",
                "-",
                "-o",
                exe,
            ],
            input=DRIVER.encode(),
            check=True,
        )
        result = subprocess.run(
            [exe],
            check=True,
            capture_output=True,
            encoding="utf-8",
            env={k: v for k, v in os.environ.items() if not k.startswith("WL_K3_")},
        )
        check_rows(result.stderr)


if __name__ == "__main__":
    check(Path(sys.argv[1]))
