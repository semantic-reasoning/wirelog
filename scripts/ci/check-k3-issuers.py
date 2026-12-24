"""Audit direct BEGIN references and physical K3 receipt sites in Linux Clang builds."""

from collections import Counter
import json
from pathlib import Path
import re
import shlex
import subprocess
import sys


ISSUE = """begin_record lexical_finance_fresh_birth_try source_metadata_start
source_metadata_enter_observed source_standby_prepare_owned source_metadata_enter_retained_owned
source_observation_open_from source_metadata_enter_close_owned source_metadata_park_locked
source_bank_begin_checkpoint begin_attempt_mode extrema_reserve_begin private_financier_rebegin_mode"""
FINISH = """finish finish_observe_parent lexical_finance_finish_parent lexical_finance_seal
lexical_finance_retire_status lexical_finance_close_checked source_bank_finish_observed_constructor_phase
financier_publish_inactive source_metadata_enter_observed source_metadata_enter_close_owned
finish_attempt construction_error_finish_commit"""
BEGIN = {
    "evaluation_control.c": """attached_birth_try source_bank_destroy source_bank_run
        source_bank_run_lexical source_bank_run_lexical_constructor_loan source_bank_run_lexical_final
        source_bank_run_lexical_pair source_bank_run_lexical_pair_final source_bank_run_metadata""",
    "session.c": "wl_session_source_failure_paid wl_session_source_join_return_paid",
    "columnar/session.c": """col_controlled_step_grant_begin wl_columnar_session_k3_reserve_begin
        wl_columnar_session_metadata_begin""",
}


def require(condition, message):
    if not condition:
        raise SystemExit(message)


def ast(row, kind):
    args = row.get("arguments") or shlex.split(row["command"])
    flags = args[:args.index("-MD")]
    return subprocess.check_output([*flags, "-fno-color-diagnostics", "-w", "-fsyntax-only",
                                    "-Xclang", "-ast-dump" + kind, row["file"]],
                                   cwd=row["directory"])


def walk(node):
    if node:
        yield node
    for item in node.get("inner", []):
        yield from walk(item)


def expression(node):
    kind = node["kind"]
    if kind in ("ImplicitCastExpr", "ParenExpr"):
        return expression(node["inner"][0])
    if kind == "MemberExpr":
        return expression(node["inner"][0]) + "->" + node["name"]
    if kind == "DeclRefExpr":
        return node["referencedDecl"]["name"]
    if kind in ("IntegerLiteral", "CXXBoolLiteralExpr"):
        return str(int(node["value"]))
    raise SystemExit(f"unknown receipt expression: {kind}")


def inventory(tree, hooks):
    facts = []
    for function in tree["inner"]:
        if function["kind"] != "FunctionDecl":
            continue
        name = function["name"].removeprefix("wl_evaluation_control_")
        for node in walk(function):
            op = node.get("opcode", "")
            if node["kind"] == "CallExpr":
                target, *args = node["inner"]
                if target.get("inner", [{}])[0].get("kind") != "DeclRefExpr":
                    continue
                callee = expression(target)
                if callee in ("wl_receipt_issue", "wl_receipt_finish", "wl_receipt_pay"):
                    facts.append((name, "hook", callee.removeprefix("wl_receipt_"), *map(expression, args)))
            if op not in ("=", "++", "--") and node["kind"] != "CompoundAssignOperator":
                continue
            lhs, *rhs = node["inner"]
            field = lhs.get("name")
            if field not in ("active", "consumed") or lhs["kind"] != "MemberExpr":
                continue
            base = lhs["inner"][0]
            if base["type"]["qualType"] != "wl_evaluation_control_t *":
                continue  # e.g. copying the value to a completed report
            owner = expression(base)
            require(op in ("=", "+="), f"unexpected {field} mutation in {name}")
            value = expression(rhs[0])
            if field == "active":
                require(op == "=" and value in ("0", "1"), f"unknown activation in {name}")
                facts.append((name, "store", "issue" if value == "1" else "finish", owner))
            elif hooks and (name, op, value) == ("test_seed_active_consumed", "=", "value"):
                continue
            elif op == "=" and value == "0":
                facts.append((name, "zero", "issue", owner))
            else:
                require((op, value) in (("+=", "work"), ("=", "10")), f"new price in {name}")
                facts.append((name, "store", "pay", owner, value))
    return facts


def check_sites(production, instrumented):
    stores = []
    for event, names in (("issue", ISSUE), ("finish", FINISH)):
        for name in names.split():
            owner = {"extrema_reserve_begin": "fresh", "finish_observe_parent": "grant"}.get(name, "control")
            stores.append((name, "store", event, owner))
    stores += [("charge_locked", "store", "pay", "control", "work"),
               ("source_standby_attach_owned", "store", "pay", "lane->control", "10"),
               ("source_observation_open_from", "store", "pay", "control", "10")]
    zeros = [(f, "zero", *rest) for f, _, *rest in stores if rest[0] == "issue"]
    hooks = [(f, "hook", *rest) for f, _, *rest in stores]
    for actual, expected in ((production, stores + zeros), (instrumented, stores + zeros + hooks)):
        require(Counter(actual) == Counter(expected),
                f"receipt census: missing {Counter(expected)-Counter(actual)}, extra {Counter(actual)-Counter(expected)}")
    # Require each paired transition in the reviewed lexical order too.
    for name, _, event, *args in hooks:
        hook = instrumented.index((name, "hook", event, *args))
        store = instrumented.index((name, "store", event, *args))
        require((hook < store) == (event == "finish"), f"misplaced {event} hook in {name}")


def check(build):
    db = json.loads((build / "compile_commands.json").read_text(encoding="utf-8"))
    root = Path(__file__).resolve().parents[2] / "wirelog"
    refs = []
    production, instrumented = [], []
    for row in db:
        path = (Path(row["directory"]) / row["file"]).resolve()
        if not path.is_relative_to(root) or path.suffix != ".c":
            continue
        path = path.relative_to(root).as_posix()
        if row["output"].startswith("tests/libtestlib_prod.a.p/") and path == "evaluation_control.c":
            instrumented.extend(inventory(json.loads(ast(row, "=json")), True))
        if not row["output"].startswith(("libwirelog.so", "libwirelog.a.p/")):
            continue
        if path == "evaluation_control.c":
            production.extend(inventory(json.loads(ast(row, "=json")), False))
        caller = None
        for line in ast(row, "").splitlines():
            if b"FunctionDecl " in line:
                caller = line.split(b" '")[0].split()[-1].decode()
            if b"DeclRefExpr " in line and b" Function " in line and b"'wl_evaluation_control_begin'" in line:
                refs.append((path, caller))
    check_sites(production, instrumented)
    expected = [(path, ("wl_evaluation_control_" if path == "evaluation_control.c" else "") + name)
                for path, names in BEGIN.items() for name in names.split()]
    require(Counter(refs) == Counter(expected), f"unexpected BEGIN inventory: {refs}")
    print("14 direct BEGIN references, 13 activations, 3 payment sites and 12 settlements matched")


if __name__ == "__main__":
    check(Path(sys.argv[1]))
