"""Find concrete long intervals in successful JOIN calls on Linux Clang.

Run against a static Meson build with b_lto=false. Relink the fixture with
a private copy of the production objects. No edits to the build directory.
"""

import argparse
import json
import os
import shlex
import subprocess
from collections import Counter
from concurrent.futures import ProcessPoolExecutor
from pathlib import Path
from tempfile import TemporaryDirectory

import k3_routes
import k3_upper

ROOT = Path(__file__).resolve().parents[2]
PUBLIC = {"wl_session_" + op for op in ("step", "snapshot", "try_destroy", "create_with_options")}
SWAPS = {"wl_session_source_failure_replace", "wl_session_source_k3_recovery_replace"}
PAYERS = {
    "wl_evaluation_control_" + name
    for name in (
        "charge_locked",
        "source_observation_open_from",
        "source_standby_attach_owned",
    )
}
DECLS = b"""
extern void wl_k3_ack_open(const void *, const void *, const void *, unsigned long long);
extern void wl_k3_host(const void *, const void *, int);
extern void wl_k3_launch(const void *, const void *, const void *, unsigned long long,
                         const void *, unsigned long long);
extern void wl_k3_unary(unsigned, const void *, const void *, const void *,
                       unsigned long long, const void *, int, int);
extern void wl_k3_change(void);
extern void wl_k3_terminal(const void *, unsigned long long, unsigned long long);
extern int wl_k3_reporting(const void *);
extern void wl_k3_report(const void *, unsigned long long, unsigned long long,
    unsigned long long, unsigned long long, unsigned long long, unsigned long long, int);
extern void wl_k3_payment(const void *, unsigned long long, unsigned long long,
    unsigned long long, unsigned long long);
extern void wl_k3_enter(const char *, const void *);
extern void wl_k3_publish(const void *,unsigned long long, unsigned long long, const char *);
extern void wl_k3_exchange(unsigned long long, unsigned long long, unsigned long long,
                           unsigned long long, unsigned long long, unsigned long long);
extern void wl_k3_access(const void *);
extern int wl_k3_leave(int);
extern void wl_k3_count(unsigned, const char *);
extern void wl_k3_extra(unsigned);
extern void wl_k3_swapped(int *);
extern void wl_k3_boundary(const char *, unsigned long long, unsigned long long);
extern void wl_k3_switch(const char *,unsigned);
"""


def walk(node):
    yield node
    for child in node.get("inner", []):
        yield from walk(child)


def floor(node, expanded=False):
    """Mandatory scalar work. Omit ambiguous operands and aggregate widths."""

    def cost(arg):
        return floor(arg, expanded)

    kind = node.get("kind")
    args = node.get("inner", [])
    if kind in ("ImplicitCastExpr", "ParenExpr", "CStyleCastExpr"):
        load = (
            node.get("castKind") == "LValueToRValue"
            and args[0].get("kind") == "MemberExpr"
        )
        return cost(args[0]) + int(expanded and (load or kind == "CStyleCastExpr"))
    if kind in ("IntegerLiteral", "DeclRefExpr", "FloatingLiteral"):
        return 1
    if kind == "MemberExpr":
        return 1 + cost(args[0])
    if kind == "UnaryOperator":
        return 1 + cost(args[0])
    if kind in ("BinaryOperator", "CompoundAssignOperator"):
        if node["opcode"] == "=":
            address = (
                cost(args[0]) if expanded and args[0]["kind"] == "MemberExpr" else 0
            )
            return 1 + cost(args[1]) + address
        if node["opcode"] in ("&&", "||"):
            return 1 + cost(args[0])
        if node["opcode"] == ",":
            return sum(map(cost, args))
        return 1 + sum(map(cost, args))
    if kind == "ConditionalOperator":
        return 1 + cost(args[0])
    return 0


def entry_extra(fn):
    # A reached internal callee proves a target and at least one unit
    # per fixed argument. Call expressions contribute zero to floor().
    # Do not count unproven variadic operands or evaluate arguments twice.
    return 1 + sum(child["kind"] == "ParmVarDecl" for child in fn.get("inner", []))


def held_front(op, args):
    if op != "__c11_atomic_fetch_add" or len(args) != 3:
        raise ValueError("changed held observation")
    units = [floor(arg, True) for arg in args]
    if units != [3, 1, 1]:
        raise ValueError("changed held observation arguments")
    return f"wl_k3_extra({1 + sum(units)}),"


def rewrite(source, tree, controller, production):
    edits = {}
    stores = Counter()
    exchanges = 0

    def debit(node, overhead=0):
        base = floor(node)
        extra = floor(node, True) - base
        code = f"wl_k3_count({overhead + base},__func__)"
        return code + (f",wl_k3_extra({extra})" if extra else "")

    def add(at, code):
        edits.setdefault(at, []).append(code.encode())

    def start(node):
        return node["range"]["begin"]["offset"]

    def wrap(node, prefix):
        end = node["range"]["end"]
        add(start(node), "(" + prefix + "(")
        add(end["offset"] + end["tokLen"], "))")

    def spelling(node):
        end = node["range"]["end"]
        return source[start(node) : end["offset"] + end["tokLen"]].decode()

    def receiver(node, field):
        (member,) = (n for n in walk(node) if n.get("name") == field)
        base = member["inner"][0]
        if not plain(base) or any(
            n["kind"]
            not in (
                "DeclRefExpr",
                "MemberExpr",
                "ImplicitCastExpr",
                "ParenExpr",
                "UnaryOperator",
            )
            or (n["kind"] == "UnaryOperator" and n["opcode"] != "*")
            for n in walk(base)
        ):
            raise ValueError("unsafe controller expression")
        return spelling(base)

    layout = k3_upper.Layout(tree) if production else None
    for fn in tree["inner"]:
        if fn["kind"] != "FunctionDecl":
            continue
        name = fn["name"]
        body = next((n for n in fn.get("inner", []) if n["kind"] == "CompoundStmt"), None)
        if not body or name.startswith("__"):
            continue
        if name in PUBLIC:
            root = "0"
            if name in ("wl_session_step", "wl_session_snapshot"):
                root = "session ? session->evaluation_control : 0"
            elif name == "wl_session_try_destroy":
                root = "session_slot && *session_slot ? (*session_slot)->evaluation_control : 0"
            elif name == "wl_session_create_with_options":
                root = "options ? options->evaluation_control : 0"
            add(start(body) + 1, f'wl_k3_enter("{name}",{root});')
        else:
            if name in SWAPS:
                add(
                    start(body) + 1,
                    "int wl_k3_token __attribute__((cleanup(wl_k3_swapped))) = 0;",
                )
            add(start(body) + 1, f"wl_k3_count(1,__func__);wl_k3_extra({entry_extra(fn)});")
        if production:
            choices = k3_upper.instrument(body, layout, add, start, wrap)
        for node in walk(body):
            kind, args = node.get("kind"), node.get("inner", [])
            if (
                production
                and name == "wl_columnar_eval_stack_auto_select"
                and (node.get("opcode") == "=" and args[0].get("name") == "launch_protocol")
            ):
                add(
                    start(node),
                    "if(batch) wl_k3_unary(2,&a->receipt,n->join_host,"
                    "funding,id,0,0,registered && !rc);",
                )
            if (
                production
                and name == "wl_columnar_eval_stack_prepared_batch_delta"
                and (kind == "IfStmt" and spelling(args[0]) == "seal")
            ):
                add(
                    start(node),
                    "wl_k3_unary(seal ? 4 : 3,p,p->batch_host,p->control,"
                    "p->attempt_id,p->frame->unary_output.rel,delta,"
                    "!p->committed && !p->commit_prepaid && (!seal || "
                    "(delta == p->publication_is_delta && "
                    "p->frame->unary_output.rel == p->work.output.rel)));",
                )
            if (
                production
                and name == "wl_columnar_eval_stack_unary_commit_prepared_nofail"
                and node is body
            ):
                add(
                    start(body) + 1,
                    "if(p->batch_host) wl_k3_unary(5,p,p->batch_host,"
                    "p->control,p->attempt_id,p->frame->unary_output.rel,p->publication_is_delta,"
                    "p->phase == WL_COLUMNAR_EVAL_STACK_PREPARED_SEALED && "
                    "p->commit_prepaid && !p->committed && p->frame->prepared_unary == p);",
                )
                add(
                    body["range"]["end"]["offset"],
                    "if(p->batch_host) wl_k3_unary(6,p,p->batch_host,p->control,p->attempt_id,"
                    "entry->rel,entry->is_delta,p->committed && !p->commit_prepaid && "
                    "f->unary_committed);",
                )
            if (
                production
                and name == "wl_columnar_join_pipeline_commit_prepared_nofail"
                and node is body
            ):
                add(
                    body["range"]["end"]["offset"],
                    "wl_k3_host(receipt,h,receipt->committed && !receipt->commit_prepaid && "
                    "h->committed && !h->output && !h->output_slot && "
                    "h->phase == WL_COLUMNAR_JOIN_HOST_RETIRE);",
                )
            if production and name == "wl_columnar_eval_stack_unary_prepared_ack" and node is body:
                add(start(body) + 1, "int wl_k3_batch_ack = 0;")
            if (
                production
                and name == "wl_columnar_eval_stack_unary_prepared_ack"
                and (
                    kind == "ReturnStmt"
                    and spelling(args[0]) == "rc"
                    and start(node) == start(body["inner"][-1])
                )
            ):
                add(
                    start(node),
                    "if(wl_k3_batch_ack && !rc) wl_k3_unary(7,p,p->batch_host,"
                    "funding,id,0,0,!p->busy && !p->control && !p->frame && "
                    "p->phase == WL_COLUMNAR_EVAL_STACK_PREPARED_ACKED);",
                )
            if kind == "ReturnStmt" and name in PUBLIC:
                wrap(args[0], "wl_k3_leave")
            if kind == "CallExpr":
                target = args[0]
                while target.get("kind") in ("ImplicitCastExpr", "ParenExpr"):
                    target = target["inner"][0]
                if (
                    production
                    and name == "wl_columnar_eval_stack_unary_prepared_ack"
                    and target.get("referencedDecl", {}).get("name")
                    == "wl_evaluation_control_charge_attempt"
                ):
                    wrap(
                        node,
                        "(wl_k3_batch_ack = p->batch_host != 0) ? "
                        "wl_k3_ack_open(p,p->batch_host,funding,id) : (void)0,",
                    )
                if (
                    production
                    and name == "wl_columnar_eval_stack_auto_select"
                    and (
                        target.get("referencedDecl", {}).get("name")
                        == "wl_columnar_eval_stack_unary_prepared_begin"
                    )
                ):
                    wrap(
                        node,
                        "wl_k3_launch(&a->receipt,n->join_host,n->control,"
                        "n->attempt_id,funding,id),",
                    )
                if (
                    name == "wl_columnar_session_terminal_sample"
                    and target.get("referencedDecl", {}).get("name")
                    == "wl_evaluation_control_held_progress"
                ):
                    wrap(node, "wl_k3_terminal(f->control,allocation,id),")
                if target.get("referencedDecl", {}).get("name") in SWAPS:
                    action = (
                        "action"
                        if name
                        in (
                            "wl_session_source_failure_paid",
                            "wl_session_source_join_failure_proof",
                            "wl_session_source_join_original_rotate",
                        )
                        else "0"
                    )
                    wrap(node, f'wl_k3_switch("{name}",{action}),')
            if controller:
                # Recycled private attempts may reuse an ID. Invalidate a
                # pending sample on every activation or settlement, even
                # on a different control. No handoff may split a live swap.
                if node.get("opcode") == "=" and args[0].get("name") == "active":
                    wrap(node, "wl_k3_change(),")
                if kind == "AtomicExpr" and any(
                    v.get("name") == "active_attempt_id" for v in walk(node)
                ):
                    token = spelling(node)
                    if token.startswith(
                        (
                            "__c11_atomic_store",
                            "__c11_atomic_exchange",
                            "__c11_atomic_init",
                        )
                    ):
                        # An unrelated rejection fixture temporarily corrupts the
                        # active ID. Never interpret that edit as a real birth.
                        if (
                            not production
                            and name == "wl_evaluation_control_test_source_retained_rejection"
                        ):
                            wrap(node, "abort(),")
                            continue
                        control = receiver(args[0], "active_attempt_id")
                        value = token.removesuffix(")").split(",")[1].strip()
                        if value not in ("0", "1", control + "->attempt_id"):
                            raise ValueError(f"unknown publication {token}")
                        identity = "0" if value == "0" else control + "->identity"
                        if production and value == "0":
                            c = control
                            wrap(
                                node,
                                f"wl_k3_reporting({c}) ? wl_k3_report({c},{c}->identity,"
                                f"{c}->attempt_id,{c}->consumed,{c}->completed.attempt_id,"
                                f"{c}->completed.consumed,{c}->completed.limit,"
                                f"{c}->source_bank_class != 0) : (void)0,",
                            )
                        wrap(
                            node,
                            f"wl_k3_publish({control},{identity},{value},__func__),",
                        )
                if (
                    name == "wl_evaluation_control_k3_reserve_rotate"
                    and node.get("opcode") == "="
                    and spelling(args[0]) == "*slot"
                    and spelling(args[1]) == "next"
                ):
                    exchanges += 1
                    wrap(
                        node,
                        "wl_k3_exchange(old->identity,next->identity,old->completed.attempt_id,"
                        "old->completed.consumed,old->completed.limit,frame ? frame->identity : 0),",
                    )
                atomic = store = False
                if kind == "AtomicExpr" and any(
                    child.get("name") == "cancelled" for child in walk(node)
                ):
                    # The preprocessed intrinsic survives on Clang versions
                    # whose JSON does not include AtomicExpr.name.
                    op = (
                        node.get("name")
                        or source[start(node) : start(node) + 64].split(b"(")[0].strip().decode()
                    )
                    if op in ("__c11_atomic_load", "__c11_atomic_fetch_add"):
                        atomic = True
                    elif op not in ("__c11_atomic_init", "__c11_atomic_exchange"):
                        raise ValueError(f"unclassified cancellation operation {op}")
                if (
                    name in PAYERS
                    and node.get("opcode") in ("+=", "=")
                    and args[0].get("name") == "consumed"
                ):
                    rhs = args[1]
                    while rhs["kind"] in (
                        "ImplicitCastExpr",
                        "CStyleCastExpr",
                        "ParenExpr",
                    ):
                        (rhs,) = rhs["inner"]
                    if node["opcode"] == "+=":
                        store = rhs.get("referencedDecl", {}).get("name") == "work"
                    elif rhs.get("value") == "10":
                        store = True
                    elif rhs.get("value") != "0":
                        raise ValueError("unknown payment amount")
                if atomic or store:
                    control = receiver(args[0], "cancelled" if atomic else "consumed")
                    access = f"wl_k3_access({control})"
                    if store and node["opcode"] == "+=":
                        access = f"(work ? {access} : (void)0)"
                    if store and production:
                        work = "work" if node["opcode"] == "+=" else "10"
                        wrap(
                            node,
                            f"wl_k3_payment({control},{control}->identity,"
                            f"{control}->attempt_id,{control}->consumed,{work}),",
                        )
                    wrap(node, access + ",")
                    if name == "wl_evaluation_control_held_progress" and atomic:
                        # The containing declaration is excluded by plain().
                        # Count the intrinsic, &control->cancelled, order and
                        # zero on the incoming side of the actual read.
                        wrap(node, held_front(op, args))
                    if store:
                        stores[name] += 1
                    identity = (
                        "control->identity,id"
                        if name
                        in (
                            "wl_evaluation_control_held_progress",
                            "wl_evaluation_control_owned_proof_sample",
                            "wl_evaluation_control_join_original_progress",
                        )
                        else "0,0"
                    )
                    wrap(
                        node,
                        'wl_k3_boundary("'
                        + name
                        + ("/store" if store else "/atomic")
                        + '",'
                        + identity
                        + "),",
                    )
            # A comma expression would lose the null pointer constant.
            if (
                kind == "ReturnStmt"
                and args
                and name not in PUBLIC
                and args[0].get("castKind") != "NullToPointer"
                and plain(args[0])
            ):
                wrap(args[0], f"wl_k3_extra({1 + floor(args[0], True)}),")
            # Never move a debit through a possible observation or call.
            if kind in ("IfStmt", "WhileStmt", "DoStmt", "SwitchStmt", "ForStmt"):
                cond = args[-1 if kind == "DoStmt" else 2 if kind == "ForStmt" else 0]
                if cond and plain(cond):
                    wrap(cond, debit(cond, 1) + ",")
            if kind == "CompoundStmt":
                for stmt in args:
                    if stmt["kind"] in (
                        "UnaryOperator",
                        "BinaryOperator",
                        "CompoundAssignOperator",
                    ) and plain(stmt):
                        add(start(stmt), debit(stmt) + ";")
                    if stmt["kind"] == "DeclStmt" and plain(stmt):
                        for var in stmt["inner"]:
                            if var.get("init") and not var.get("storageClass"):
                                add(
                                    start(stmt),
                                    debit(var["inner"][0], 1) + ";",
                                )
        if production:
            k3_upper.apply_choices(choices, add, start)
    if controller and exchanges != 1:
        raise ValueError("missing sealed pair exchange")
    if controller and stores != Counter(PAYERS):
        raise ValueError(f"payment site mismatch {stores}")
    pieces = [DECLS, k3_upper.DECLS]
    pos = 0
    for index, text in sorted(edits.items()):
        pieces.append(source[pos:index])
        pieces.extend(text)
        pos = index
    result = b"".join(pieces) + source[pos:]
    # This is the only cancellation read in held_progress. A charge
    # moved after the split would price the following interval.
    incoming = b'wl_k3_extra(6),((wl_k3_boundary("wl_evaluation_control_held_progress/atomic"'
    if controller and production and result.count(incoming) != 1:
        raise ValueError("missing incoming held read cost")
    return result


def plain(node):
    return not any(n.get("kind") in ("AtomicExpr", "CallExpr", "StmtExpr") for n in walk(node))


def instrument(job):
    row, out = job
    args = row.get("arguments") or shlex.split(row["command"])
    args = args[: args.index("-MD")]
    if "clang" not in Path(args[0]).name or "-flto" in args:
        raise ValueError("use a Linux Clang static build without LTO or compiler wrappers")
    cwd = row["directory"]
    src = subprocess.check_output([*args, "-w", "-E", "-P", row["file"]], cwd=cwd)
    cc = [args[0], "-std=c11", "-x", "cpp-output", "-w"]
    ast = json.loads(
        subprocess.check_output([*cc, "-Xclang", "-ast-dump=json", "-fsyntax-only", "-"], input=src)
    )
    data = rewrite(
        src,
        ast,
        row["file"].endswith("/evaluation_control.c"),
        row["output"].startswith("libwirelog.a.p/"),
    )
    subprocess.run(
        [
            *cc,
            "-O1",
            "-fPIC",
            *[f for f in args if f.startswith("-m")],
            "-c",
            "-",
            "-o",
            out,
        ],
        input=data,
        check=True,
    )
    return out


def shadow(build, work, archive, jobs):
    db = json.loads((build / "compile_commands.json").read_text(encoding="utf-8"))
    selected = []
    for row in db:
        if row["output"].startswith(archive + ".p/") and row["file"].endswith(".c"):
            selected.append((row, work / (archive.split("/")[-1] + Path(row["output"]).name)))
    if not any(row["file"].endswith("/evaluation_control.c") for row, _ in selected):
        raise ValueError(f"{archive} missing controller")
    with ProcessPoolExecutor(jobs) as pool:
        return list(pool.map(instrument, selected))


def link(build, work, binary, archive, objects):
    target = "tests/" + binary
    lines = subprocess.check_output(
        ["ninja", "-t", "commands", target], cwd=build, encoding="utf-8"
    )
    cmd = shlex.split(lines.splitlines()[-1])
    dst = work / (binary + ("-probe" if objects else "-plain"))
    cmd[cmd.index("-o") + 1] = str(dst)
    idx = cmd.index(
        "tests/libtestlib_prod_memory_hooks.a"
        if "prepared_auto" in binary
        else "tests/libtestlib_prod.a"
    )
    cmd[idx] = archive
    if objects:
        cmd[idx:idx] = [str(obj) for obj in objects] + [str(ROOT / "tests/k3_call_trace.c")]
    subprocess.run(cmd, cwd=build, check=True)
    return dst


def receipts(line, name, serial, births, original, clean):
    """Partition FINISH reports by Original, BANK and remaining private issuers."""
    tag, api, ordinal, *data = line.split()
    if (tag, api, int(ordinal)) != ("BOOK", name, serial) or len(data) != 15:
        raise ValueError(f"missing report partition at {serial}")
    closed = 0
    for position in range(0, 15, 5):
        count, empty, stores, amount, reported = map(int, data[position : position + 5])
        if (
            not 0 <= empty <= count
            or not 0 <= count - empty <= stores <= amount
            or (count == empty) != (stores == 0)
            or bool(stores) != bool(amount)
            or amount != reported
        ):
            raise ValueError(f"unreconciled payment at {serial}")
        if position == 0 and (
            count != int(bool(original)) or empty != int(clean and bool(original))
        ):
            raise ValueError(f"wrong Original settlement at {serial}")
        closed += count
    if closed != births:
        raise ValueError(f"unretired generation at {serial}")


def check_extra_costs():
    parameter = {"kind": "ParmVarDecl"}
    body = {"kind": "CompoundStmt", "inner": [parameter]}
    # Only direct parameters count. A call skipped by short circuit has
    # no callee entry and a nested declaration adds no argument.
    fixture = {"inner": [parameter, parameter, body], "variadic": True}
    if entry_extra(fixture) != 3 or entry_extra({"inner": [body]}) != 1:
        raise ValueError("changed fixed argument costs")
    call = {"kind": "CallExpr", "inner": [{"kind": "IntegerLiteral"}]}
    if floor(call) or floor(call, True):
        raise ValueError("double counted callee arguments")
    # x->a = (int)y->b costs two for the destination, three for
    # the loaded member, one explicit cast and one store. The shorter
    # historical count excludes the address, load and cast.
    member = {"kind": "MemberExpr", "inner": [{"kind": "DeclRefExpr"}]}
    address = {"kind": "UnaryOperator", "opcode": "&", "inner": [member]}
    args = [address, {"kind": "DeclRefExpr"}, {"kind": "IntegerLiteral"}]
    if held_front("__c11_atomic_fetch_add", args) != "wl_k3_extra(6),":
        raise ValueError("held RMW must take a 250 prefix to 256 and a 251 prefix to 257")
    load = {"kind": "ImplicitCastExpr", "castKind": "LValueToRValue", "inner": [member]}
    cast = {"kind": "CStyleCastExpr", "inner": [load]}
    store = {"kind": "BinaryOperator", "opcode": "=", "inner": [member, cast]}
    guard = {"kind": "BinaryOperator", "opcode": "&&", "inner": [load, store]}
    for node, old, expanded in (
        (member, 2, 2),
        (load, 2, 3),
        (cast, 2, 4),
        (store, 3, 7),
        (guard, 3, 4),
    ):
        if floor(node) != old or floor(node, True) != expanded:
            raise ValueError("changed mandatory scalar costs")


def upper_records(trace, label):
    """Pair caller envelopes with the independent occurrence and receipt rows."""
    lines = trace.splitlines()
    if len(lines) != 22 * 9:
        raise ValueError("missing whole-call upper")
    clean = []
    unresolved = 0
    for index in range(22):
        upper, *rows = lines[9 * index : 9 * (index + 1)]
        call, payer, expanded = (rows[i].split() for i in (0, 1, 7))
        tag, api, *fields = upper.split()
        spans, work, replay, peak, wide, intervals, owner_peak = map(int, fields)
        total = work + replay
        births = int(payer[2])
        if (
            (tag, api) != ("UPPER", call[1])
            or api != payer[1]
            or api != expanded[1]
            or not 0 < spans == int(expanded[6])
            or not int(expanded[3]) <= work <= total <= 2**64 - 1
            or not int(expanded[7]) <= peak <= total
            or not 0 <= wide <= spans
            or (peak > 256) != bool(wide)
            or total > wide * peak + (spans - wide) * min(peak, 256)
            or (wide and total < peak + 257 * (wide - 1))
            or intervals != spans - 1 + births
            or bool(intervals) != bool(owner_peak)
            or not max(int(payer[5]), int(payer[7])) <= owner_peak <= total
            or (not intervals and (replay or work != peak))
        ):
            raise ValueError(f"inconsistent scalar upper at {label} {index + 1}: {upper}")
        clean.extend(rows)
        unresolved += wide
        print(label, index + 1, upper)
    return "\n".join(clean) + "\n", unresolved


def expanded_records(trace, label):
    """Check the second clock on precisely the same intervals as the first."""
    parts = trace.splitlines()
    if len(parts) != 22 * 8:
        raise ValueError("incomplete expanded history")
    clean = []
    unresolved = total = peak = 0
    for i in range(0, len(parts), 8):
        *base, extra = parts[i : i + 8]
        clean.extend(base)
        call, bound = base[0].split(), base[3].split()
        kind, name, count, work, maximum, excess, spans, linked = extra.split()
        spans, linked = int(spans), int(linked)
        count, work, maximum, excess = map(int, (count, work, maximum, excess))
        if (
            kind != "EXPANDED"
            or name != call[1]
            or count != int(bound[2])
            or not 1 <= spans <= count
            or not maximum <= linked <= work
            or work > linked * spans
            or (count == spans and maximum != linked)
            or not int(call[5]) < work <= maximum * count
            or not int(call[7]) <= maximum <= work
            or not int(bound[4]) <= excess <= count
            or (maximum > 256) != bool(excess)
            or (excess and work < maximum + (excess - 1) * 257)
            or work > maximum * excess + 256 * (count - excess)
        ):
            raise ValueError(f"invalid expanded interval at {i // 8}")
        unresolved += bool(excess)
        total += excess
        peak = max(peak, maximum)
    print(
        f"{label} expanded lower: {unresolved}/22 affected, {total} over 256, peak {peak}"
    )
    return "\n".join(clean) + "\n", unresolved


def check_complete_intervals(trace):
    """Check both eleven-call histories before any per-payer reductions."""
    expected = []
    for first in ("step", "snapshot"):
        expected.extend(["create_with_options", *([first, "step", "snapshot"] * 3), "try_destroy"])
    rows = [line.split() for line in trace.splitlines() if line.startswith("EXPANDED ")]
    if [row[1] for row in rows] != [f"wl_session_{op}" for op in expected]:
        raise ValueError("missing or reordered whole-call intervals")
    for index, row in enumerate(rows):
        if len(row) != 8 or int(row[4]) > 256 or int(row[5]) or int(row[7]) > 256:
            raise ValueError(f"overlong {row[1]} interval at {index}")


def reject_overlong_calls(trace):
    check_complete_intervals(trace)
    parts = trace.splitlines()
    for index, line in enumerate(parts):
        if not line.startswith("EXPANDED "):
            continue
        for position in (4, 7):
            fields = line.split()
            fields[position] = "257"
            parts[index] = " ".join(fields)
            try:
                check_complete_intervals("\n".join(parts))
            except ValueError:
                parts[index] = line
                continue
            raise ValueError(f"accepted a 257-unit {fields[1]} interval")


def reject_corrupt_expanded(trace):
    parts = trace.splitlines()
    call = parts[7].split()
    # All intervals cannot equal a peak above 256 if only one
    # exceeds it. Two excesses require the peak plus at least 257.
    count = int(call[2])
    if count < 2:
        raise ValueError("missing constructor observations")
    for bad in (
        (76, 29032, 382, 9),
        (76, 9592, 382, 37),
        (count, count * 512, 512, 1),
        (count, 10000, 9900, 2),
    ):
        parts[7] = " ".join([*call[:2], *map(str, bad), str(bad[0]), str(bad[2])])
        try:
            expanded_records("\n".join(parts), "damaged")
        except ValueError:
            continue
        raise ValueError("accepted impossible expanded totals")


def split_records(trace):
    parts = trace.splitlines()
    if len(parts) != 22 * 7:
        raise ValueError("missing whole-call or mixed records")
    calls, details = [], []
    for i in range(0, len(parts), 7):
        call, payer, live, bound, single, multiple, book = parts[i : i + 7]
        calls.extend((call, payer, live, book))
        details.append((bound, single, multiple))
    return calls, details


def check_bound(line, call, batch, totals, peaks):
    """Disprove the proposed upper on a mandatory prefix or leave it open.

    Include the final return, even on a call without a single sample.
    No positive conclusion follows from an optimistic gap <= 256.
    """
    _, name, _, _, marks, total, prefix, peak, *_ = call.split()
    (
        tag,
        api,
        count,
        work,
        excess,
        before,
        after,
        site,
        high,
        vacant,
        exposed,
        joined,
        overlaps,
        phase,
        delta,
    ) = line.split()
    # A membership change cannot cover an overlapping controller's work.
    # Still count all entry, return and intermediate work in BOUND, even
    # when there is no live controller. This does not excuse that work.
    live = sum(totals[1:])
    if (
        int(vacant) != totals[0]
        or int(joined) != int(high)
        or not 0 <= int(overlaps) <= live
        or (batch and not int(overlaps))
        or not max(peaks[1:]) <= int(high) <= min(256, live)
        or bool(live) != bool(int(high))
        or not 0 <= int(exposed) <= int(vacant)
        or int(exposed) != int(excess)
    ):
        raise ValueError(f"invalid connected interval: {line}")
    gaps, size, over, left, right = map(int, (count, work, excess, before, after))
    if (
        (tag, api) != ("BOUND", name)
        or gaps != int(marks) + 1
        or size != int(total)
        or not 0 <= over <= gaps
        or over * 257 > size
        or bool(over) != (int(peak) > 256)
        or (int(phase), int(delta)) != (7 if batch else 0, 0)
    ):
        raise ValueError(f"invalid whole-call or unary evidence: {line}")
    if int(prefix) > 256:
        if not (0 <= left <= 256 < right <= int(prefix) and site != "-" and over):
            raise ValueError(f"missing entry counterexample: {line}")
    elif (left, right, site) != (0, 0, "-"):
        raise ValueError(f"spurious entry counterexample: {line}")
    return over


def mixed(lines, name, serial, work, book):
    """Separate interval endpoints from actual debit stores and FINISH."""
    remaining = list(map(int, book.split()[3:]))
    result = []
    for k, line in enumerate(lines):
        tag, api, ordinal, group, carry, *data = line.split()
        if (tag, api, int(ordinal), int(group)) != ("MIX", name, serial, k):
            raise ValueError(f"wrong mixed occurrence: {line}")
        values = list(map(int, data))
        if (
            len(values) != 9
            or min(int(carry), *values) < 0
            or int(carry) + sum(values[::3]) != work[k]
            or (work[k] and (not remaining[0] or remaining[5] + remaining[10] < k + 1))
        ):
            raise ValueError(f"missing or duplicated mixed cost: {line}")
        for role in range(3):
            endpoint, stores, paid = values[3 * role : 3 * role + 3]
            j = 5 * role
            if endpoint and not remaining[j]:
                raise ValueError(f"mixed endpoint without a live role: {line}")
            remaining[j + 2] -= stores
            remaining[j + 3] -= paid
            if (
                stores > paid
                or bool(stores) != bool(paid)
                or (stores and not work[k])
                or not 0 <= remaining[j + 2] <= remaining[j + 3]
                or bool(remaining[j + 2]) != bool(remaining[j + 3])
            ):
                raise ValueError(f"wrong mixed debits: {line}")
        result.append(values[1::3] + values[2::3])
    return result


def check_batch(stdout, trace):
    return check_success(stdout, *split_records(trace), batch=True)


def public_results(stdout):
    expected = []
    lines = iter(stdout.splitlines())
    for snapshot in (False, True):
        expected.append(("wl_session_create_with_options", 1))
        for mask in (3, 2, 3):
            for image in (snapshot, False, True):
                api, turns, seen = next(lines).split()
                if (
                    api != ("snapshot" if image else "step")
                    or int(turns) < 1
                    or int(seen) != (mask if image else 0)
                ):
                    raise ValueError("unexpected success output")
                expected.append(("wl_session_" + api, int(turns)))
        expected.append(("wl_session_try_destroy", 1))
    if next(lines, None) is not None:
        raise ValueError("extra public result")
    return expected


def check_success(stdout, parts, details, *, batch=False):
    expected = public_results(stdout)
    calls = []
    unresolved = 0
    payments = [Counter(), Counter()]
    if len(details) != len(expected):
        raise ValueError("missing mixed history")
    if len(parts) != 4 * len(expected):
        raise ValueError("missing lifetime or public result")
    serial = 0
    for i, line in enumerate(parts[::4]):
        (
            tag,
            name,
            result,
            turns,
            marks,
            total,
            prefix,
            peak,
            suffix,
            left,
            right,
            crossing,
        ) = line.split()
        size, first, maximum, last = map(int, (total, prefix, peak, suffix))
        if (
            tag != "CALL"
            or result != "0"
            or not 0 < maximum <= size
            or not 0 <= first <= maximum
            or not 0 <= last <= maximum
            or (int(marks) == 0 and not first == maximum == last == size)
            or (maximum > 256) != (crossing != "-")
        ):
            raise ValueError(f"inconsistent trace {line}")
        if int(marks) < 0 or (not int(marks) and (left, right) != ("entry", "return")):
            raise ValueError("invalid endpoints")
        (
            payer,
            api,
            issued,
            generation,
            samples,
            original,
            issuer,
            private,
            *terminal,
        ) = parts[4 * i + 1].split()
        births, attempt, count, own, other = map(
            int, (issued, generation, samples, original, private)
        )
        live, live_api, ordinal, *data = parts[4 * i + 2].split()
        totals, peaks = list(map(int, data[::2])), list(map(int, data[1::2]))
        serial += births
        if (
            live != "LIVE"
            or live_api != name
            or int(ordinal) != serial
            or len(data) != 12
            or sum(totals) != size
            or any(
                not 0 <= high <= value or bool(value) != bool(high)
                for high, value in zip(peaks, totals, strict=True)
            )
            or bool(attempt) != bool(sum(totals[3:]))
            or (not births and totals[0] != size)
            or (births == int(bool(attempt)) and (totals[1] + totals[2] + sum(totals[4:])))
            or peaks[3] > own
            or peaks[1] > other
        ):
            raise ValueError(f"unreconciled live set at {i}")
        position = i % 11
        # A quiet STEP after an evaluating Snapshot begins a real
        # zero-work Original. After an evaluating STEP there is no BEGIN.
        after_snapshot = i >= 11
        clean = position in (2, 5, 8)
        expected_id = 0
        if 0 < position < 10 and (after_snapshot or not clean):
            expected_id = position if after_snapshot else position - (position + 1) // 3
        if (
            payer != "PAYER"
            or api != name
            or attempt != expected_id
            or births < bool(attempt)
            or min(count, own, other) < 0
            or max(own, other) > size
            or (not attempt and (count or own))
            or (issuer == "-") != (other == 0)
        ):
            raise ValueError(f"invalid activation at {i}")
        book = parts[4 * i + 3]
        receipts(book, name, serial, births, attempt, clean)
        original_stores = int(book.split()[5])
        evaluating = position in (1, 4, 7)
        bound, single, multiple = details[i]
        check_bound(bound, line, batch and evaluating, totals, peaks)
        partition = mixed((single, multiple), name, serial, totals[4:], book)
        for k, values in enumerate(partition):
            payments[k].update(dict(enumerate(values)))
        if batch and evaluating and not after_snapshot:
            # Fixed fixture receipts before adding the completed STEP guards.
            # Each of the 48 continuations adds a distinct one-store BANK
            # generation. This checks ownership, not a host allowance.
            generations, stores, amount = {
                1: (35270, 69509, 7608477),
                4: (26133, 50786, 5368293),
                7: (35814, 70299, 7623371),
            }[i]
            guarded = amount + 48 * 10
            if tuple(map(int, book.split()[8:13])) != (
                generations + 48,
                1,
                stores + 48,
                guarded,
                guarded,
            ):
                raise ValueError(f"unexpected completed guard settlement at {i}")
        if batch and evaluating and not after_snapshot and not peaks[3]:
            raise ValueError(f"missing batch STEP Original-only work at {i}")
        if max(peaks[4:]) > 256 or (evaluating and not min(peaks[4:])):
            raise ValueError(f"unobserved or missing mixed interval at {i}")
        closing = position == 10
        if not position or closing:
            # Creation has an additional empty Snapshot reservation. CLOSE
            # after Snapshot has nineteen independently paid terminal actions.
            actions = 19 if closing and after_snapshot else 0
            empty = int(not closing)
            paid = actions * 128 + 10
            if tuple(map(int, book.split()[13:18])) != (
                actions + empty + 1, empty, actions + 1, paid, paid
            ):
                raise ValueError(f"unexpected private lifecycle settlement at {i}")
            if not 0 < other <= 256 or not 0 < first <= 256 or not 0 < last <= 256 or maximum > 256:
                raise ValueError(f"unobserved lifecycle interval at {i}")
            if not closing and (births != 2 or not peaks[2]):
                raise ValueError(f"missing independent constructor overlap at {i}")
        if closing:
            # The preparation guard pays ten. A separate CLOSE action
            # releases the Snapshot funding slot. Neither funds commit.
            prior = (51, 153, 6637) if after_snapshot else (10, 30, 5448)
            issues, stores, amount = prior
            if tuple(map(int, book.split()[8:13])) != (
                issues + 2,
                0,
                stores + 1 + 3,
                amount + 10 + 208 + 224 + 80,
                amount + 10 + 208 + 224 + 80,
            ):
                raise ValueError(f"unexpected CLOSE preparation settlement at {i}")
        if (evaluating or closing) and not peaks[1]:
            raise ValueError(f"missing single private activation at {i}")
        if (evaluating or (closing and after_snapshot)) and not peaks[2]:
            raise ValueError(f"missing concurrent private activations at {i}")
        if max(peaks[1:3]) > 256:
            raise ValueError(f"unobserved private-only work at {i}: {peaks[1:3]}")
        # These fixtures retire twenty paid terminal actions in each
        # evaluating STEP and nineteen in the Snapshot history's CLOSE.
        # Each peak follows a single publication through active ID clear.
        expected_terminal = (0, 0)
        if evaluating and not after_snapshot:
            expected_terminal = (20, 1860 if batch else 1660)
        elif closing and after_snapshot:
            expected_terminal = (19, 741)
        bound, reads, span = map(int, terminal)
        if (
            (bound, reads) != expected_terminal
            or not original_stores <= count <= int(marks) - reads
            or not 0 <= span <= min(256, other)
            or bool(span) != bool(bound)
            or (closing and other > 256)
        ):
            raise ValueError(f"invalid terminal observation at {i}: {terminal}")
        if after_snapshot and evaluating and (
            name != "wl_session_snapshot" or maximum > 256
        ):
            raise ValueError(f"unobserved evaluating Snapshot at {i}")
        if position in (3, 6, 9) and (name != "wl_session_snapshot" or maximum > 256):
            raise ValueError(f"unobserved read-only Snapshot at {i}")
        if not batch and position in (3, 6, 9) and int(book.split()[8]):
            raise ValueError(f"read-only Snapshot reissued ordinary admission at {i}")
        # Check both endpoints and every interior including the first
        # metadata bind and its transferable role standbys.
        # These are lower-bound regressions, not an upper certificate.
        if batch and name == "wl_session_step" and (
            not 0 < first <= 256 or not 0 < last <= 256 or maximum > 256
        ):
            raise ValueError(f"unobserved batch STEP interval at {i}")
        if not batch and name == "wl_session_step" and (
            not 0 < first <= 256 or not 0 < last <= 256 or maximum > 256
        ):
            raise ValueError(f"unobserved ordinary STEP at {i}")
        if not batch and evaluating and not after_snapshot:
            # One initial admission and ten post-FINISH guards. Budget
            # each separately from the twenty terminal actions.
            issues, empty, stores, amount = {
                1: (5632, 21, 11215, 1133149),
                4: (6264, 125, 12271, 1150021),
                7: (7283, 156, 14247, 1356703),
            }[i]
            if tuple(map(int, book.split()[8:13])) != (
                issues + 11,
                empty,
                stores + 11,
                amount + 110,
                amount + 110,
            ):
                raise ValueError(f"unexpected ordinary STEP settlement at {i}")
        if clean and batch:
            # A C1 STEP has its own BANK even without a new Original.
            # Both histories add one neutral read at plain BEGIN to the
            # previous 29 (batch) and 14 (ordinary) Original accesses.
            if (births, count) != ((7, 30) if after_snapshot else (1, 0)):
                raise ValueError(f"unexpected clean batch STEP at {i}")
        elif clean and (
            births != 2 * int(after_snapshot)
            or maximum > 256
            or (not after_snapshot and int(marks))
            or (
                after_snapshot
                and (
                    count != 15
                    or int(marks) <= count
                    or not 0 < own <= 256
                    or not 0 < other <= 256
                    or not peaks[4]
                    or tuple(map(int, book.split()[8:13])) != (1, 0, 1, 10, 10)
                )
            )
        ):
            raise ValueError(f"unexpected clean STEP at {i}")
        # A sole Original cannot borrow a payment from another controller.
        # The trace only supplies a lower bound, never a coverage certificate.
        if peaks[3] > 256:
            raise ValueError(f"unobserved Original-only work at {i}: {peaks[3]}")
        calls.append((name, int(turns)))
        unresolved += maximum > 256
    if not any(turns > 1 for _, turns in expected):
        raise ValueError("missing resumed operation")
    if calls != expected:
        raise ValueError("missing, reordered or truncated public call")
    # Fixture receipts, not a tariff. Reject lost or reassigned payments
    # even when each individual role still fits its total report.
    # #2538 enlarged the Linux cleanup allocation from 14168 to 14224
    # bytes. Six frames now pay three additional 16-byte ZERO chunks each.
    ordinary = [
        [11710, 4020, 38407, 943268, 36855, 6197851],
        [22533, 57746, 214482, 3667024, 6917523, 30034405],
    ]
    unary = [
        [7825, 33803, 28899, 447407, 2973494, 4648278],
        [31284, 341062, 746214, 4932969, 38129974, 108352111],
    ]
    if [[p[j] for j in range(6)] for p in payments] != (unary if batch else ordinary):
        raise ValueError("mixed receipt partition changed")
    return unresolved


def rotations(mode, lines):
    """Match chronological receipts and both sides of each real assignment."""
    paid = "wl_session_source_failure_paid"
    proof = "wl_session_source_join_failure_proof"
    native = "wl_session_source_join_return_paid"
    ack = "wl_session_source_ack_complete"
    # caller, action, consumption, limit, surviving Original, other live controls
    recovery = (paid, 4, 0, 672, 1, 3)
    original = "wl_session_source_join_original_rotate"
    metadata = (original, 4, 224, 256, 1, 1)
    expected = {
        "live-ids-reserve-depleted-repeat-step": [recovery] * 4,
        "live-ids-reserve-depleted-repeat-snapshot": [recovery] * 4,
        "root-ack-stop-max": [(paid, 1, 224, 256, 1, 0), (ack, 0, 0, 256, 0, 0)],
        "fusion-root-1-ids-max-proof-status-step": [(original, 8, 224, 256, 1, 1)] + [metadata] * 3,
        "fusion-root-1-ids-max-proof-native-ack-snapshot": [(proof, 20, 224, 256, 1, 2)],
        "--prepared-init-default": [(native, 0, 157, 256, 1, 1)],
        "--prepared-init-snapshot": [(native, 0, 157, 256, 1, 2)],
    }[mode]
    stream = iter(lines)
    previous = ordinal = turn = recovery_key = 0
    pairs = []
    for i, row in enumerate(expected):
        split = row[3] == 672 or row[0] in (native, original) or row[1] == 20
        if split:
            head = next(stream, "").split()
            if len(head) != 7 or head[:2] != ["HEAD", row[0]] or head[5] != "0":
                raise ValueError("missing exchange head")
            pairs.append(head)
        tag, caller, *args = next(stream, "").split()
        (
            call,
            action,
            old,
            new,
            generation,
            serial,
            work,
            limit,
            tail,
            settled,
            root,
            others,
            frame,
            peak,
            payments,
        ) = map(int, args)
        if (
            tag != "OWNER"
            or (caller, action, work, limit, root, others) != row
            or min(old, new, call, settled) <= 0
            or old == new
            or generation != 2**64 - 1
            or serial <= ordinal
            or call < turn
            or bool(frame) != split
            or frame in (old, new)
            or not 0 < tail <= peak <= 256
            or payments != bool(work)
        ):
            raise ValueError(f"invalid retirement {mode} {i} {args}")
        if previous and (row == metadata or row == recovery) and (old, new) != previous:
            raise ValueError("wrong sealed pair")
        previous, ordinal, turn = (new, old), serial, call
        tag, key, ident, prefix = next(stream, "").split()
        key, ident, prefix = map(int, (key, ident, prefix))
        if tag != "NEXT":
            raise ValueError("missing opening interval")
        if caller == paid and action == 1:
            if key != new or ident != 1 or not 0 < prefix <= 256:
                raise ValueError("wrong successor ACK")
        elif (key, ident, prefix) != (0, 0, 0):
            raise ValueError("unexpected intervening birth")
        swap = next(stream, "").split()
        if (
            len(swap) != 7
            or swap[:2] != ["SWAP", caller]
            or (split and (swap[2] != head[6] or swap[3] != "0"))
            or prefix > int(swap[5])
        ):
            raise ValueError("wrong exchange endpoints")
        pairs.append(swap)
        if row == metadata:
            # The new Original samples bracket the swap. Still require
            # the distinct recovery generation after the last sample.
            opening, key, ident, prefix = next(stream, "").split()
            key, ident, prefix = map(int, (key, ident, prefix))
            if opening != "RECOVERY":
                raise ValueError("missing recovery opening")
            if (
                not key
                or key in (old, new)
                or (recovery_key and key != recovery_key)
                or ident != 1 + 4 * (i - 1)
                or not 0 < prefix <= 256
            ):
                raise ValueError("wrong recovery generation")
            recovery_key = key
    if next(stream, None) is not None:
        raise ValueError("unexpected exchange")
    return pairs


def reject_corrupt_rotations(mode, lines):
    pos = next(i for i, line in enumerate(lines) if line.startswith("OWNER "))
    for index, value in ((4, "0"), (6, "1"), (7, "0"), (-2, "257"), (-1, "2")):
        bad = lines[pos].split()
        bad[index] = value
        try:
            rotations(mode, lines[:pos] + [" ".join(bad)] + lines[pos + 1 :])
        except ValueError:
            continue
        raise ValueError("accepted damaged retirement")
    for i, line in enumerate(lines):
        if line.startswith("RECOVERY "):
            for field, value in ((1, "0"), (2, "2"), (3, "257")):
                bad = line.split()
                bad[field] = value
                try:
                    rotations(mode, lines[:i] + [" ".join(bad)] + lines[i + 1 :])
                except ValueError:
                    continue
                raise ValueError("accepted damaged recovery")
    for bad_lines in (lines[:-1], lines[::-1], lines + lines[:1]):
        try:
            rotations(mode, bad_lines)
        except ValueError:
            continue
        raise ValueError("accepted damaged exchange order")


def reject_corrupt_histories(baseline, summary, details):
    # The first read-only Snapshot has no BANK. Preserve its entire
    # LIVE sum and every payment while moving one endpoint to BANK.
    changed = list(details[3])
    single = changed[1].split()
    if int(single[8]) or not int(single[11]):
        raise ValueError("missing private-only endpoint witness")
    single[8], single[11] = single[11], single[8]
    changed[1] = " ".join(single)
    try:
        check_success(baseline, summary, [*details[:3], changed, *details[4:]])
    except ValueError:
        pass
    else:
        raise ValueError("accepted an endpoint on an absent BANK")
    for row, field, value in (
        (0, 2, "1"),
        (0, 3, "0"),
        (0, 4, "1"),
        (0, 6, "256"),
        (1, 2, "1"),
        (1, 4, "0"),
        (1, 6, "3496"),
        (2, 3, "0"),
    ):
        changed = list(details[1])
        record = changed[row].split()
        if record[field] == value:
            raise ValueError(f"ineffective mutation at {row}/{field}")
        record[field] = value
        changed[row] = " ".join(record)
        try:
            check_success(baseline, summary, [details[0], changed, *details[2:]])
        except ValueError:
            continue
        raise ValueError("accepted corrupt interval or mixed cost")
    one = summary[6].split()
    one[12] = "257"
    many = summary[6].split()
    many[14] = "257"
    gap = summary[6].split()
    single = summary[6].split()
    single[6] = "257"
    concurrent = summary[86].split()
    concurrent[8] = "257"
    terminal = summary[5].split()
    terminal[-1] = "257"
    short_step = summary[5].split()
    short_step[-2] = str(int(short_step[-2]) - 1)
    short_close = summary[85].split()
    short_close[-2] = str(int(short_close[-2]) - 1)
    close = summary[85].split()
    close[7] = "257"
    missing = summary[85].split()
    missing[-3:] = ["0", "0", "0"]
    private = summary[50].split()
    private[6] = "257"
    damaged = summary[7].split()
    damaged[-1] = str(int(damaged[-1]) + 1)
    # Inject a missed sample without touching the sums or the payer peak.
    gap[10] = "257"
    for invalid in (
        [*summary[:6], " ".join(one), *summary[7:]],
        [*summary[:6], " ".join(many), *summary[7:]],
        [*summary[:6], " ".join(gap), *summary[7:]],
        [*summary[:6], " ".join(single), *summary[7:]],
        [*summary[:86], " ".join(concurrent), *summary[87:]],
        [*summary[:5], " ".join(terminal), *summary[6:]],
        [*summary[:5], " ".join(short_step), *summary[6:]],
        [*summary[:85], " ".join(short_close), *summary[86:]],
        [*summary[:85], " ".join(missing), *summary[86:]],
        [*summary[:85], " ".join(close), *summary[86:]],
        [*summary[:50], " ".join(private), *summary[51:]],
        [*summary[:7], " ".join(damaged), *summary[8:]],
        [*summary[:3], summary[7], *summary[4:]],
        summary[:-1],
        summary[::-1],
        summary[:53] + ["PAYER wl_session_step 1 2 13 257 - 0 0 0 0"] + summary[54:],
        summary[:53] + ["PAYER wl_session_step 1 1 13 57 - 0 0 0 0"] + summary[54:],
        summary[:54] + [summary[54] + " 0 0"] + summary[55:],
        [summary[0], summary[1], summary[2].rsplit(" ", 1)[0] + " 2", *summary[3:]],
        summary + [summary[0]],
        [summary[0], summary[1].replace(" 0 ", " 1 ", 1), *summary[2:]],
    ):
        try:
            check_success(baseline, invalid, details)
        except ValueError:
            continue
        raise ValueError("accepted damaged public trace")


def run(build, work, jobs, certificate=None):
    stamp = k3_routes.revision(build) if certificate else None
    check_extra_costs()
    prod = "libwirelog.a"
    hooks = "tests/libtestlib_prod.a"
    memory = "tests/libtestlib_prod_memory_hooks.a"
    fixture = "test_evaluation_k3_calls"
    selectors = "test_evaluation_materialized_selectors"
    prepared = "test_evaluation_join_prepared_auto"
    env = dict(os.environ, WIRELOG_JOIN_BATCH_BYTES="", WIRELOG_JOIN_BATCH_STRICT="")
    env.pop("WL_K3_FAULT_TRACE", None)
    env["WL_K3_ROUTE_WITNESS"] = "1"
    plain = link(build, work, fixture, prod, [])
    baseline = subprocess.check_output([plain], env=env, encoding="utf-8")
    traced = link(build, work, fixture, prod, shadow(build, work, prod, jobs))
    result = subprocess.run([traced], env=env, capture_output=True, encoding="utf-8", check=True)
    if baseline != result.stdout:
        raise ValueError("instrumentation changed public results")
    histories, result.stderr = k3_routes.separate(result.stderr)
    result.stderr, ordinary_wide = upper_records(result.stderr, "ordinary")
    print(result.stderr, end="", flush=True)
    reject_overlong_calls(result.stderr)
    reject_corrupt_expanded(result.stderr)
    result.stderr, ordinary_extra = expanded_records(result.stderr, "ordinary")
    summary, details = split_records(result.stderr)
    unresolved = check_success(baseline, summary, details)
    entries = sum(bound.split()[7] != "-" for bound, _, _ in details)
    over_limit = sum(int(bound.split()[4]) for bound, _, _ in details)
    print(f"BOUND {entries}/22 entry prefixes refute 256, {over_limit} overlong intervals")
    reject_corrupt_histories(baseline, summary, details)
    batch_env = dict(env, WIRELOG_JOIN_BATCH_BYTES="64")
    control = subprocess.check_output([plain, "--batch"], env=batch_env, encoding="utf-8")
    batch = subprocess.run(
        [traced, "--batch"],
        env=batch_env,
        capture_output=True,
        encoding="utf-8",
        check=True,
    )
    if batch.stdout != control:
        raise ValueError("instrumentation changed batch results")
    more, batch.stderr = k3_routes.separate(batch.stderr)
    histories.extend(more)
    batch.stderr, batch_wide = upper_records(batch.stderr, "batch")
    for line in batch.stderr.splitlines():
        if line.startswith("EXPANDED "):
            print("BATCH", line)
    reject_overlong_calls(batch.stderr)
    reject_corrupt_expanded(batch.stderr)
    batch.stderr, batch_extra = expanded_records(batch.stderr, "batch")
    batch_unresolved = check_batch(control, batch.stderr)
    for expected, trace, is_batch in (
        (baseline, result.stderr, False),
        (control, batch.stderr, True),
    ):
        for index in (12, 15, 18):
            # A damaged interior must fail even with both ends intact.
            for damage_return in (True, False):
                records = trace.splitlines()
                call = records[7 * index].split()
                if damage_return:
                    call[8] = "257"
                call[7], call[-1] = "257", "wl_session_snapshot"
                bound = records[7 * index + 3].split()
                bound[4] = bound[10] = "1"
                records[7 * index + 3] = " ".join(bound)
                records[7 * index] = " ".join(call)
                try:
                    check_success(expected, *split_records("\n".join(records)), batch=is_batch)
                except ValueError as exc:
                    if "unobserved evaluating Snapshot" not in str(exc):
                        raise
                else:
                    raise ValueError(f"accepted overlong evaluating Snapshot at {index}")
        for index in (3, 6, 9, 14, 17, 20):
            records = trace.splitlines()
            call = records[7 * index].split()
            bound = records[7 * index + 3].split()
            call[7], call[-1] = "257", "wl_session_snapshot"
            bound[4] = bound[10] = "1"
            records[7 * index] = " ".join(call)
            records[7 * index + 3] = " ".join(bound)
            try:
                check_success(
                    expected, *split_records("\n".join(records)), batch=is_batch
                )
            except ValueError as exc:
                if "unobserved read-only Snapshot" not in str(exc):
                    raise
            else:
                raise ValueError(f"accepted overlong read-only Snapshot at {index}")
        for index in (0, 10, 11, 21):
            for fault in ("private", "payer", "middle", "suffix", "prefix", "bank"):
                if fault == "bank" and index in (0, 11):
                    continue
                records = trace.splitlines()
                reason = "unobserved lifecycle interval"
                if fault in ("private", "bank"):
                    book = records[7 * index + 6].split()
                    paid = 16 if fault == "private" else 11
                    book[paid] = book[paid + 1] = str(int(book[paid]) + 10)
                    records[7 * index + 6] = " ".join(book)
                    reason = (
                        "unexpected private lifecycle settlement"
                        if fault == "private"
                        else "unexpected CLOSE preparation settlement"
                    )
                elif fault == "payer":
                    payer = records[7 * index + 1].split()
                    payer[7] = "257"
                    records[7 * index + 1] = " ".join(payer)
                else:
                    call = records[7 * index].split()
                    bound = records[7 * index + 3].split()
                    call[7], call[-1] = "257", call[1]
                    bound[4] = bound[10] = "1"
                    if fault == "suffix":
                        call[8], call[10] = "257", "return"
                    elif fault == "prefix":
                        call[6], call[9] = "257", "entry"
                        bound[5:8] = ["256", "257", call[1]]
                    records[7 * index] = " ".join(call)
                    records[7 * index + 3] = " ".join(bound)
                try:
                    check_success(expected, *split_records("\n".join(records)), batch=is_batch)
                except ValueError as exc:
                    if reason not in str(exc):
                        raise
                else:
                    raise ValueError(f"accepted corrupt lifecycle {fault} at {index}")
    for index in (1, 4, 7, 13, 16, 19):
        records = result.stderr.splitlines()
        book = records[7 * index + 6].split()
        book[11] = book[12] = str(int(book[11]) + 10)
        records[7 * index + 6] = " ".join(book)
        try:
            check_success(baseline, *split_records("\n".join(records)))
        except ValueError as exc:
            reason = "unexpected ordinary STEP" if index < 11 else "unexpected clean STEP"
            if reason not in str(exc):
                raise
        else:
            raise ValueError(f"accepted duplicate ordinary STEP guard at {index}")
    for index in (1, 4, 7):
        for fault in ("middle", "suffix"):
            records = result.stderr.splitlines()
            call = records[7 * index].split()
            bound = records[7 * index + 3].split()
            call[7], call[-1] = "257", "wl_session_step"
            if fault == "suffix":
                call[8], call[10] = "257", "return"
            bound[4] = bound[10] = "1"
            records[7 * index] = " ".join(call)
            records[7 * index + 3] = " ".join(bound)
            try:
                check_success(baseline, *split_records("\n".join(records)))
            except ValueError as exc:
                if "unobserved ordinary STEP" not in str(exc):
                    raise
            else:
                raise ValueError(f"accepted overlong ordinary STEP {fault} at {index}")
    # A matching report cannot authorize an extra guard charge.
    for index in (1, 4, 7):
        records = batch.stderr.splitlines()
        book = records[7 * index + 6].split()
        book[11] = book[12] = str(int(book[11]) + 10)
        records[7 * index + 6] = " ".join(book)
        try:
            check_batch(control, "\n".join(records))
        except ValueError as exc:
            if "unexpected completed guard settlement" not in str(exc):
                raise
        else:
            raise ValueError(f"accepted duplicate completed guard at {index}")
    # Change a middle gap without disturbing either endpoint, live peaks,
    # the vacant total or any financial receipt.
    for index in (1, 2, 4, 5, 7, 8, 13, 16, 19):
        records = batch.stderr.splitlines()
        call = records[7 * index].split()
        bound = records[7 * index + 3].split()
        call[7], call[-1] = "257", "wl_session_step"
        bound[4] = bound[10] = "1"
        records[7 * index] = " ".join(call)
        records[7 * index + 3] = " ".join(bound)
        try:
            check_batch(control, "\n".join(records))
        except ValueError as exc:
            if "unobserved batch STEP" not in str(exc):
                raise
        else:
            raise ValueError(f"accepted overlong batch STEP at {index}")
    records = batch.stderr.splitlines()
    live = records[9].split()
    live[3] = str(int(live[3]) + int(live[9]))
    live[9:11] = ["0", "0"]
    records[9] = " ".join(live)
    try:
        check_batch(control, "\n".join(records))
    except ValueError:
        pass
    else:
        raise ValueError("accepted missing batch STEP Original-only work")
    # Preserve all payments and totals while corrupting the first batch
    # evaluation. Include impossible, absent and overlong live peaks.
    for row, field, value in (
        (1, 4, 0),
        (1, 4, int(records[7].split()[4]) + 1),
        (1, -1, 257),
        (1, -2, 1859),
        (1, -3, 19),
        (2, 4, -1),
        (2, 6, 257),
        (2, 8, 0),
        (2, 10, 257),
        (2, 12, 257),
        (2, 14, 257),
        (2, 14, 0),
        (3, 8, 257),
        (3, 8, 0),
        (3, 9, 0),
        (3, 10, 1),
        (4, 7, 1),
    ):
        records = batch.stderr.splitlines()
        record = records[7 + row].split()
        record[field] = str(value)
        records[7 + row] = " ".join(record)
        try:
            check_batch(control, "\n".join(records))
        except ValueError:
            continue
        raise ValueError(f"accepted corrupt batch history at {row}/{field}")
    records = batch.stderr.splitlines()
    start = 12 * 7
    bound = records[start + 3].split()
    # A longer single slice can hide a missed join in the global
    # maximum. Require both the slice sum and the actual overlap witness.
    for field, value in ((11, int(bound[8]) - 1), (12, 0)):
        damaged_bound = bound.copy()
        damaged_bound[field] = str(value)
        records[start + 3] = " ".join(damaged_bound)
        try:
            check_batch(control, "\n".join(records))
        except ValueError:
            continue
        raise ValueError("accepted a missing or inconsistent overlap witness")
    for damaged in (" 0 0", " 7 1"):
        try:
            check_batch(
                control, batch.stderr.replace(" 7 0\nMIX", damaged + "\nMIX", 1)
            )
        except ValueError:
            continue
        raise ValueError("accepted missing ACK or wrong stack delta")
    print("UNARY six production BEGIN to ACK paths with sealed host publication")
    for line in batch.stderr.splitlines():
        if line.startswith(("BOUND ", "LIVE ")):
            print("BATCH", line)
    objects = shadow(build, work, hooks, jobs)
    overrides = shadow(build, work, memory, jobs)
    common = [
        o
        for o in objects
        if not any(
            o.name[len(Path(hooks).name) :] == v.name[len(Path(memory).name) :] for v in overrides
        )
    ]
    binaries = [plain, traced, build / "tests" / prepared]
    faults = {}
    env.pop("WL_K3_ROUTE_WITNESS")
    env["WL_K3_FAULT_TRACE"] = "1"
    coverage = Counter()
    over = 0
    for binary, archive, probes, cases in (
        (
            selectors,
            hooks,
            objects,
            [
                "live-ids-reserve-depleted-repeat-step",
                "live-ids-reserve-depleted-repeat-snapshot",
                "root-ack-stop-max",
                "fusion-root-1-ids-max-proof-status-step",
                "fusion-root-1-ids-max-proof-native-ack-snapshot",
            ],
        ),
        (
            prepared,
            memory,
            common + overrides,
            ["--prepared-init-default", "--prepared-init-snapshot"],
        ),
    ):
        traced = link(build, work, binary, archive, probes)
        binaries.append(traced)
        for mode in cases:
            baseline = subprocess.check_output(
                [build / "tests" / binary, mode], env=env, encoding="utf-8"
            )
            result = subprocess.run(
                [traced, mode],
                env=env,
                capture_output=True,
                encoding="utf-8",
                check=True,
            )
            if result.stdout != baseline:
                raise ValueError(f"{mode} changed output or payments")
            records = [
                line
                for line in result.stderr.splitlines()
                if line.startswith(("SWAP ", "HEAD ", "OWNER ", "NEXT ", "RECOVERY "))
            ]
            for line in records:
                print(mode, line, flush=True)
            pairs = rotations(mode, records)
            faults[mode] = records
            reject_corrupt_rotations(mode, records)
            for tag, caller, left, before, body, after, right in pairs:
                if tag == "HEAD":
                    caller += "_head"
                if int(before) < 0 or int(body) <= 0 or int(after) < 0:
                    raise ValueError("invalid rotation interval")
                coverage[caller, left, right] += 1
                over += int(before) + int(body) + int(after) > 256
    e = "wl_evaluation_control_"
    observed = e + "charge_locked/atomic"
    # The last real read is inside FINISH, before it publishes inactivity.
    finish_read = e + "financier_finish_report_mode/atomic"
    body_sample, held = e + "owned_proof_sample/atomic", e + "held_progress/atomic"
    expected = Counter(
        {
            ("wl_session_source_failure_paid_head", held, held): 8,
            ("wl_session_source_failure_paid", held, held): 8,
            ("wl_session_source_join_original_rotate_head", held, held): 4,
            ("wl_session_source_join_original_rotate", held, held): 4,
            ("wl_session_source_failure_paid", finish_read, observed): 1,
            ("wl_session_source_join_failure_proof_head", body_sample, held): 1,
            ("wl_session_source_join_failure_proof", held, body_sample): 1,
            ("wl_session_source_join_return_paid_head", held, held): 2,
            ("wl_session_source_join_return_paid", held, held): 2,
            (
                "wl_session_source_ack_complete",
                finish_read,
                "return",
            ): 1,
        }
    )
    if coverage != expected:
        raise ValueError(f"incomplete replacement coverage {coverage}")
    print(
        f"{sum(coverage.values())} intervals across 17 rotations at five sites, {over} above 256 in fault builds"
    )
    print(f"Historical lower above 256: ordinary {unresolved}/22, batch {batch_unresolved}/22")
    if certificate:
        del env["WL_K3_FAULT_TRACE"]
        evidence = {"records": faults, "intervals": sum(coverage.values()), "lower_excess": over}
        k3_routes.write(certificate.resolve(), build, stamp, histories, evidence, binaries, env)
    if ordinary_extra or batch_extra:
        return ordinary_extra + batch_extra + over
    if ordinary_wide or batch_wide:
        raise ValueError(
            f"scalar upper unresolved above 256: ordinary {ordinary_wide}, batch {batch_wide}"
        )
    # Matching an occurrence never proves it owns all work in that interval.
    if not (unresolved or batch_unresolved):
        raise ValueError("scalar replay bounded, independent ownership and carry proof required")
    return unresolved + batch_unresolved + over


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("build", type=Path)
    parser.add_argument("--jobs", type=int, default=4)
    parser.add_argument("--certificate", type=Path, help="write scoped evidence even if qualification fails")
    options = parser.parse_args()
    with TemporaryDirectory() as tmp:
        build = options.build.resolve()
        subprocess.run(
            [
                "ninja",
                "-C",
                build,
                "-j",
                str(options.jobs),
                "libwirelog.a",
                "tests/test_evaluation_k3_calls",
                "tests/test_evaluation_k3_actors",
                "tests/test_evaluation_materialized_selectors",
                "tests/test_evaluation_join_prepared_auto",
            ],
            check=True,
        )
        if run(build, Path(tmp), options.jobs, options.certificate):
            raise SystemExit("Unqualified complete intervals. See K3_SOURCE_RETURN.md.")
