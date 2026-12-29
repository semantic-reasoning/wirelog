"""Bound selected complete controlled calls in the production Linux Clang AST."""

import copy
import json
import runpy
import sys
from difflib import unified_diff
from pathlib import Path


def require(test, msg):
    if not test:
        raise ValueError(msg)


def load(build):
    dump = runpy.run_path(str(Path(__file__).with_name("check-k3-issuers.py")))["ast"]
    db = json.loads((build / "compile_commands.json").read_text(encoding="utf-8"))
    root = Path(__file__).resolve().parents[2] / "wirelog"
    functions = {}
    files = set()
    records = {}
    status = None
    lease = False
    for row in db:
        path = (Path(row["directory"]) / row["file"]).resolve()
        if (
            path.parent != root
            or path.name not in {"session.c", "evaluation_control.c", "thread_c11.c", "thread_posix.c"}
            or not row["output"].startswith(("libwirelog.so", "libwirelog.a.p/"))
        ):
            continue
        require(path.name not in files, "duplicate production source")
        files.add(path.name)
        for node in json.loads(dump(row, "=json"))["inner"]:
            if node["kind"] == "RecordDecl" and node.get("completeDefinition"):
                records[node["id"]] = node
                if node.get("name") == "wl_evaluation_control_extrema_bank":
                    lease = True
                    types = [
                        field["type"]["qualType"].replace("_Bool", "bool") for field in node["inner"]
                    ]
                    require(
                        types
                        == [
                            "struct wl_evaluation_control_extrema_bank *",
                            "wl_evaluation_control_source_bank_t *",
                            "wl_evaluation_control_source_status_attempt_t",
                            "wl_evaluation_control_t *",
                            "bool",
                            "bool",
                            "wl_evaluation_control_t *",
                            "uint64_t",
                            "wl_evaluation_control_t *",
                            "uint64_t",
                        ],
                        "lease layout",
                    )
            if (
                node["kind"] == "TypedefDecl"
                and node["name"] == "wl_evaluation_control_source_status_attempt_t"
            ):
                record = node
                while record["kind"] != "RecordType":
                    (record,) = record["inner"]
                status = records[record["decl"]["id"]]
                require(
                    [field["type"]["qualType"] for field in status["inner"]]
                    == ["wl_evaluation_control_t *", "const void *", "uint64_t"],
                    "status layout",
                )
            if node["kind"] == "FunctionDecl" and node.get("inner"):
                for child in node["inner"]:
                    if child["kind"] == "CompoundStmt" and node["name"].startswith(
                        ("wl_session_", "wl_evaluation_control_", "wl_mutex_")
                    ):
                        functions[node["name"]] = child
    (backend,) = files - {"session.c", "evaluation_control.c"}
    require(lease and status is not None and len(files) == 3, "production sources missing")
    return functions, backend


# Choices in execution order, including ?: decisions. The checked ledger
# binds each choice to its actual predicate, calls and return.
S = "wl_session_"
E = "wl_evaluation_control_"
STEP = S + "step"
BEGIN = S + "operation_begin_step"
POLL = S + "source_ack_poll"
ROTATE = E + "k3_reserve_rotate"
LOCK = "wl_mutex_lock"
UNLOCK = "wl_mutex_unlock"
COMMON = {
    LOCK: "01",
    UNLOCK: "01",
    S + "checked_unlock": "0",
    E + "extrema_bank_end": "1",
    E + "active_attempt_id": "0",
}
REFUSE = {S + "step_scoped": "0101"}
SNAP = {S + "snapshot": "00", S + "snapshot_run": "1101"}
DESTROY = S + "try_destroy"
ROUTES = {
    "foreign-parked": (STEP, {**REFUSE, BEGIN: "00011"}),
    "foreign-refused": (STEP, {**REFUSE, BEGIN: "00001011"}),
    "foreign-held": (STEP, {**REFUSE, BEGIN: "0000111", POLL: "01"}),
    "repeat-step": (STEP, {S + "step_scoped": "01001", BEGIN: "00000011"}),
    "busy-step": (STEP, {**REFUSE, BEGIN: "000001"}),
    "busy-reentry": (STEP, {**REFUSE, BEGIN: "0010001"}),
    "pending-snapshot": (S + "snapshot", {**SNAP, S + "operation_begin_controlled_snapshot": "0000"}),
    "pending-close": (DESTROY, {DESTROY: "0000001"}),
    "step-lock-error": (STEP, {**REFUSE, BEGIN: "01", LOCK: "00"}),
    "snapshot-lock-error": (
        S + "snapshot",
        {**SNAP, S + "operation_begin_controlled_snapshot": "01", LOCK: "00"},
    ),
    "close-lock-error": (DESTROY, {DESTROY: "00001", LOCK: "00"}),
    "unsupported-step": (STEP, {S + "step_scoped": "011"}),
    "unsupported-snapshot": (S + "snapshot", {**SNAP, S + "operation_begin_controlled_snapshot": "1"}),
    "null-step": (STEP, {S + "step_scoped": "1"}),
    "null-snapshot": (S + "snapshot", {S + "snapshot": "1"}),
    "empty-close": (DESTROY, {DESTROY: "01"}),
    "poll-success": (POLL, {POLL: "001", E + "private_source_sample": "001"}),
}
# The entry slot is supplied only when Snapshot has a callback.
# Exercise both caller branches even if their current costs are equal.
for refusal in ("pending-snapshot", "snapshot-lock-error", "unsupported-snapshot"):
    target, branch = ROUTES[refusal]
    ROUTES[refusal + "-null-callback"] = (target, {**branch, S + "snapshot_run": "1001"})
HELD = E + "held_progress"
RECOVERY = S + "source_k3_recovery_replace"
PAID = S + "source_failure_paid"
ROUTES["emergency"] = (ROTATE, {ROTATE: "01000"})
ROUTES["emergency-wrapper"] = (
    S + "source_failure_replace",
    {**ROUTES["emergency"][1], S + "source_failure_replace": "0", E + "identity": "1"},
)


class PathCost:
    def __init__(self, functions, backend, choices):
        self.functions = functions
        self.choices = {**COMMON, **choices}
        self.stack = []
        self.visited = set()
        self.trace = {}
        self.fronts = []
        self.external = (
            {"mtx_lock", "mtx_unlock"}
            if backend == "thread_c11.c"
            else {"pthread_mutex_lock", "pthread_mutex_unlock"}
        )

    def call(self, name):
        if name in self.external:
            return 0
        require(name in self.functions and name not in self.stack, f"unknown or recursive {name}")
        self.stack.append(name)
        self.visited.add(name)
        tape = iter(self.choices.get(name, ""))
        log = []
        nested_total = 0

        def decide():
            bit = next(tape, None)
            require(bit in ("0", "1"), f"{name} missing decision")
            return bit == "1"

        def expr(node, address=False):
            nonlocal nested_total
            kind, args = node["kind"], node.get("inner", [])
            if kind in ("ImplicitCastExpr", "ParenExpr", "CStyleCastExpr"):
                cost, label = expr(args[0], address)
                return cost + (kind == "CStyleCastExpr"), label
            if kind == "IntegerLiteral":
                return 1, node["value"]
            if kind == "DeclRefExpr":
                return 1, node["referencedDecl"]["name"]
            if kind == "MemberExpr":
                cost, base = expr(args[0], not node["isArrow"])
                return cost + 1 + (not address), base + ("->" if node["isArrow"] else ".") + node["name"]
            if kind == "UnaryOperator":
                op = node["opcode"]
                require(op in ("!", "-", "&", "*"), f"unsupported unary {op}")
                cost, operand = expr(args[0], op == "&")
                return cost + 1 + (op == "*" and not address), op + operand
            if kind in ("BinaryOperator", "CompoundAssignOperator"):
                op = node["opcode"]
                require(
                    op in ("+=", ">", "=", ",", "-", "==", "!=", "<=", "&&", "||"),
                    f"unsupported binary {op}",
                )
                left, lhs = expr(args[0], op == "=")
                right, rhs = expr(args[1])
                if kind == "CompoundAssignOperator":
                    require(op == "+=", "unexpected compound operation")
                    # The read of the old value is included by expr(lhs).
                    return left + right + 2, f"({lhs} {op} {rhs})"
                if op == "=" and args[0]["kind"] == "DeclRefExpr":
                    left = 0
                # Both sides even for && and ||. No observation credit.
                return left + right + 1 + (op in ("&&", "||")), f"({lhs} {op} {rhs})"
            if kind == "ConditionalOperator":
                pred, condition = expr(args[0])
                bit = decide()
                cost, result = expr(args[1 if bit else 2])
                return pred + 1 + cost, f"({condition} ? {int(bit)} {result})"
            if kind in ("AtomicExpr", "CallExpr"):
                if kind == "CallExpr":
                    target = args[0]
                    while target["kind"] in ("ImplicitCastExpr", "ParenExpr"):
                        target = target["inner"][0]
                    require(
                        target.get("referencedDecl", {}).get("kind") == "FunctionDecl",
                        f"{name} indirect call",
                    )
                    callee = target["referencedDecl"]["name"]
                    args = args[1:]
                    front = 2
                else:
                    # Older Clang JSON omits AtomicExpr.name. Identify the
                    # expansion spelling in the production translation unit.
                    callee = node.get("name")
                    if not callee:
                        loc = node["range"]["begin"]["expansionLoc"]
                        path = Path(__file__).resolve().parents[2] / "wirelog/evaluation_control.c"
                        token = path.read_bytes()[loc["offset"] :][: loc["tokLen"]]
                        callee = {
                            b"atomic_load_explicit": "__c11_atomic_load",
                            b"atomic_exchange_explicit": "__c11_atomic_exchange",
                            b"WL_EVALUATION_CONTROL_SAMPLE_CANCEL": "__c11_atomic_fetch_add",
                        }[token]
                    require(
                        callee
                        in ("__c11_atomic_load", "__c11_atomic_exchange", "__c11_atomic_fetch_add"),
                        f"unknown intrinsic {callee}",
                    )
                    front = 1
                parts = [expr(arg) for arg in args]
                nested = self.call(callee) if kind == "CallExpr" else 0
                nested_total += nested
                label = callee + "(" + ", ".join(part[1] for part in parts) + ")"
                return front + sum(part[0] for part in parts), label
            raise ValueError(f"{name} unsupported expression {kind}")

        def statement(node):
            kind, args = node["kind"], node.get("inner", [])
            if kind == "CompoundStmt":
                return any(statement(child) for child in args)
            if kind == "IfStmt":
                cost, cond = expr(args[0])
                bit = decide()
                log.append((cost + 1, f"if {cond} = {int(bit)}"))
                return (bit or len(args) == 3) and statement(args[1 if bit else 2])
            if kind == "DeclStmt":
                for var in args:
                    require(var["kind"] == "VarDecl", "unexpected declaration")
                    if not var.get("inner"):
                        continue
                    (init,) = var["inner"]
                    if init["kind"] == "InitListExpr":
                        fields = init["inner"]
                        require(
                            var["type"]["qualType"] == "wl_evaluation_control_extrema_bank_t"
                            and len(fields) == 10
                            and all(
                                field["kind"] == "ImplicitValueInitExpr"
                                for i, field in enumerate(fields)
                                if i != 1
                            ),
                            "lease shape changed",
                        )
                        cost, label = expr(fields[1])
                        # Twelve scalar stores plus eleven implicit zeroes.
                        log.append((23 + cost, f"lease .bank = {label}"))
                    else:
                        cost, label = expr(init)
                        log.append((1 + cost, f"{var['name']} = {label}"))
                return False
            if kind == "ReturnStmt":
                cost, label = expr(args[0]) if args else (0, "")
                log.append((cost + 1, ("return " + label).strip()))
                return True
            if kind != "NullStmt":
                log.append(expr(node))
            return False

        if not statement(self.functions[name]):
            log.append((1, "fallthrough"))
        require(next(tape, None) is None, f"{name} unused decision")
        self.stack.pop()
        if name == HELD:
            self.fronts.append(sum(cost for cost, _ in log) + nested_total)
        self.trace[name] = tuple(log)
        return nested_total + sum(cost for cost, _ in log)


def direct_calls(node, callee):
    if node.get("kind") == "CallExpr":
        target = node["inner"][0]
        while target["kind"] in ("ImplicitCastExpr", "ParenExpr"):
            target = target["inner"][0]
        if target.get("referencedDecl", {}).get("name") == callee:
            yield node
    for child in node.get("inner", []):
        yield from direct_calls(child, callee)


def recovery_interval(functions, backend, rows):
    """Enclose the replacement, including the caller, in real frame samples."""
    sites = {fn for fn, body in functions.items() if any(direct_calls(body, RECOVERY))}
    require(sites == {PAID}, f"unexpected recovery sites {sites}")
    # Require the two outer samples and the assignment in one branch.
    (branch,) = (
        node
        for node in functions[PAID]["inner"]
        if node["kind"] == "IfStmt" and any(direct_calls(node, RECOVERY))
    )
    block = branch["inner"][1]
    require(block["kind"] == "CompoundStmt", "missing paid recovery block")
    guard = {**branch, "inner": [branch["inner"][0], {"kind": "NullStmt"}]}
    proof = PathCost({**functions, PAID: guard}, backend, {PAID: "1"})
    proof.call(PAID)
    require(
        proof.trace[PAID][0][1] == "if ((replace && !paid) && !rc) = 1",
        "rotation without successful payment and frame validation",
    )
    choices = {HELD: "0", ROTATE: "00010", RECOVERY: "1"}
    path = PathCost({**functions, PAID: block}, backend, choices)
    total = path.call(PAID)
    require(len(path.fronts) == 3, "missing frame observation")
    first_call = HELD + "(source, id)"
    require(
        [label for _, label in path.trace[PAID]]
        == [first_call, "(rc = " + RECOVERY + "(admission, source, id))", first_call, "fallthrough"],
        "unmatched frame or settlement moved",
    )
    require(
        any("__c11_atomic_fetch_add(&control->cancelled" in label for _, label in path.trace[HELD]),
        "missing cancellation RMW",
    )
    # Charge both sample bodies completely on both sides of each RMW.
    # The whole wrapper and the caller assignment are also conservatively
    # counted on each side, including result stores and return overhead.
    rotate = path.trace[ROTATE]
    (pivot,) = (i for i, (_, text) in enumerate(rotate) if text == HELD + "(frame, generation)")
    require(
        sum(label.count(E + "k3_exclusive(") for _, label in rotate[pivot + 1 :]) == 2,
        "missing post-sample exclusivity checks",
    )
    left = sum(cost for cost, _ in rotate[:pivot])
    # Both exclusivity checks are after the middle sample.
    right = sum(cost for cost, _ in rotate[pivot + 1 :]) + 2 * sum(
        cost for cost, _ in path.trace[E + "k3_exclusive"]
    )
    first = total - right - path.fronts[2] - path.trace[PAID][-2][0]
    last = total - left - path.fronts[0] - path.trace[PAID][0][0]
    require(0 < first <= 256 and 0 < last <= 256, f"recovery intervals {first} {last}")
    rows.append(f"recovery enclosing frame samples {first} {last}")
    for name, log in sorted(path.trace.items()):
        rows.append(name)
        rows.extend(f"  {cost} {label}" for cost, label in log)


def emergency_intervals(functions, backend, rows):
    """Expand the two final-ID branches from the preceding real observation."""
    replace, choices = ROUTES["emergency-wrapper"]
    proof = S + "source_join_failure_proof"
    native = S + "source_join_return_paid"
    body = S + "source_join_failure_body_sample"
    owned = E + "owned_proof_sample"
    held = S + "source_held_progress"
    original = S + "source_join_original_rotate"
    sites = {fn for fn, block in functions.items() if any(direct_calls(block, replace))}
    require(
        sites == {S + "source_ack_complete", PAID, proof, native, original},
        "emergency caller inventory",
    )
    # This helper requires the saved, live Original. Its single exchange
    # has no inactive variant. Include both outer sample expressions and
    # the return from the wrapper, even on the side preceding that return.
    sources = {fn for fn, block in functions.items() if any(direct_calls(block, original))}
    require(sources == {PAID, proof}, "Original handoff callers")
    for caller in sorted(sites - {original}):
        calls = list(direct_calls(functions[caller], replace))
        require(len(calls) == (2 if caller == proof else 1), "unexpected rotation count")
        # No live generation is implied by a stopped or absent body, a
        # released grant, or a completed ACK. Bound only the expression.
        inactive = calls[-1]
        path = PathCost(
            {**functions, caller: {"kind": "CompoundStmt", "inner": [inactive]}},
            backend,
            {**choices, caller: "00" if caller == native else ""},
        )
        upper = path.call(caller) - 1
        require(upper <= 256, f"{caller} exceeded quantum at {upper}")
        rows.append(f"{caller} {path.trace[caller][0][1]} {upper}")
        if caller not in (native, proof):
            continue

        stmts = functions[caller]["inner"]
        (i,) = (i for i, stmt in enumerate(stmts) if any(direct_calls(stmt, replace)))
        require(i > 0, "missing preceding sample")
        block = {"kind": "CompoundStmt", "inner": stmts[i - 1 : i + 1]}
        path = PathCost(
            {**functions, caller: block},
            backend,
            {
                **choices,
                ROTATE: "01010",
                HELD: "0",
                held: "1",
                caller: "1111" if caller == proof else "111",
                body: "00",
                owned: "01",
            },
        )
        total = path.call(caller)
        log = path.trace[caller]
        require(len(path.fronts) == (1 if caller == proof else 3), "missing live sample")
        endpoint = owned if caller == proof else HELD
        require(
            any(
                "__c11_atomic_fetch_add(&control->cancelled" in label
                for _, label in path.trace[endpoint]
            ),
            "missing cancellation RMW",
        )
        rotate = path.trace[ROTATE]
        (pivot,) = (
            j for j, (_, label) in enumerate(rotate) if label == HELD + "(frame, generation)"
        )
        require(
            sum(label.count(E + "k3_exclusive(") for _, label in rotate[pivot + 1 :]) == 2,
            "missing post-sample exclusivity checks",
        )

        def local(name, trace=path.trace):
            return sum(cost for cost, _ in trace[name])

        # Keep the entire incoming sample body and all costs through
        # the middle sample. Only the last endpoint and post-pivot
        # rotation statements (including both exclusivity calls) drop out.
        last_body = (
            local(endpoint)
            + local(E + "active_attempt_id")
            + local(body if caller == proof else held)
        )
        post = sum(cost for cost, _ in rotate[pivot + 1 :]) + 2 * local(E + "k3_exclusive")
        first = total - last_body - post
        # For the suffix retain both complete sample bodies, the full
        # wrapper and the caller's result store. Its arguments and the
        # generation guard were evaluated strictly before the pivot.
        pre = sum(cost for cost, _ in rotate[:pivot])
        arguments = (
            "admission, body->control, body->id"
            if caller == proof
            else "scope->admission, (held ? 1 held->grant), (held ? 1 held->id)"
        )
        require(log[-3][1] == f"{replace}({arguments})", "wrong live generation")
        require(
            path.trace[replace][0][1].endswith(", frame, generation)) = 0"),
            "missing live forwarding",
        )
        last = total - last_body - pre - sum(cost for cost, _ in log[:-2])
        # The middle sample has already validated the active ID before its RMW.
        guard = path.trace[HELD][0]
        require(
            guard[1].startswith("if (!id || (" + E + "active_attempt_id("),
            "missing ID guard",
        )
        last -= guard[0] + local(E + "active_attempt_id")
        require(0 < first <= 256 and 0 < last <= 256, f"{caller} intervals {first} {last}")
        rows.append(f"{caller} enclosing samples {first} {last}")
        for name, entries in sorted(path.trace.items()):
            rows.append(name)
            rows.extend(f"  {cost} {label}" for cost, label in entries)

    stmts = functions[original]["inner"]
    require(len(list(direct_calls(functions[original], replace))) == 1, "Original handoff")
    block = {"kind": "CompoundStmt", "inner": stmts[-4:-1]}
    path = PathCost({**functions, original: block}, backend, {**choices, ROTATE: "01010", HELD: "0"})
    total = path.call(original)
    sample = HELD + "(original, generation)"
    require(
        [label for _, label in path.trace[original]]
        == [sample, replace + "(admission, original, generation)", sample, "fallthrough"]
        and len(path.fronts) == 3,
        "wrong Original observation",
    )
    rotate = path.trace[ROTATE]
    (pivot,) = (i for i, (_, label) in enumerate(rotate) if label == HELD + "(frame, generation)")
    # Remove only the opposite endpoint body and the disjoint portion of
    # rotate. Both cuts include the full middle sample and all caller work.
    post = sum(c for c, _ in rotate[pivot + 1 :]) + 2 * sum(
        c for c, _ in path.trace[E + "k3_exclusive"]
    )
    first = total - post - path.fronts[-1]
    last = total - sum(c for c, _ in rotate[:pivot]) - path.fronts[0]
    require(0 < first <= 256 and 0 < last <= 256, f"Original intervals {first} {last}")
    rows.append(f"{original} enclosing samples {first} {last}")
    for name, entries in sorted(path.trace.items()):
        rows.append(name)
        rows.extend(f"  {cost} {label}" for cost, label in entries)


def bank_interval(functions, backend, rows):
    """Enclose the two consecutive saved-ID charges on a fresh BANK lane."""
    charge = E + "source_bank_charge"
    current = E + "source_bank_current"
    run = E + "source_bank_run"
    choices = {
        charge: "1",
        current: "0",
        E + "charge_attempt": "001",
        E + "charge_locked": "000000",
    }
    callers = {name for name, body in functions.items() if any(direct_calls(body, current))}
    require(callers == {run, run + "_lexical", run + "_metadata"}, "unexpected BANK callers")
    for caller in sorted(callers):
        stmts = functions[caller]["inner"]
        (i,) = (i for i, stmt in enumerate(stmts) if any(direct_calls(stmt, current)))
        require(i > 0 and any(direct_calls(stmts[i - 1], charge)), "missing BOOT")
        # Success on both non-loaned payments takes the same complete
        # charge path. Its suffix and prefix form exactly one such path
        # between corresponding stores (or cancellation checks).
        pair = {"kind": "CompoundStmt", "inner": stmts[i - 1 : i + 1]}
        path = PathCost({**functions, caller: pair}, backend, {**choices, caller: "1"})
        both = path.call(caller)
        simple = PathCost(functions, backend, choices).call(charge)
        front = path.trace[caller]
        require(
            front[0][1] == f"(rc = {charge}(lane, policy->bootstrap_work))"
            and front[1][1] == "if !rc = 1"
            and front[-1] == (1, "fallthrough"),
            "wrong BOOT assignment",
        )
        span = both - simple - front[0][0] - 1
        require(0 < span <= 256, f"BANK interval exceeded quantum at {span}")
        # Successful checks evaluate every operand (positive lane limit).
        # Exclude disabled instrumentation, the caller return and extra
        # logical-operator prices, as itemized in K3_SOURCE_RETURN.md.
        lower = span - 22
        require(max(0, 256 - lower) + 224 <= 256, "BANK carry exceeded quantum")
        rows.append(f"{caller} BOOT to CURRENT {span} lower {lower}")
        for name, entries in sorted(path.trace.items()):
            if caller != run and name != caller:
                continue
            rows.append(name)
            for cost, label in entries:
                if backend == "thread_posix.c" and name in (LOCK, UNLOCK):
                    label = label.replace("pthread_mutex_", "mtx_").replace(
                        "result == 0", "result == thrd_success"
                    )
                rows.append(f"  {cost} {label}")


def certificate(functions, backend):
    rows = []
    visited = {}
    totals = {}
    for route, (name, choices) in ROUTES.items():
        path = PathCost(functions, backend, choices)
        total = path.call(name)
        require(choices.keys() <= path.visited, f"{route} missing callee")
        require(0 < total <= 256, f"{route} exceeded quantum at {total}")
        totals[route] = total
        rows.append(f"{route} {total}")
        if route == "foreign-held":
            # The owner and foreign peer have identical entry through the
            # call front. Drop the foreign poll and the subsequent unlock.
            # Keep all other return overhead as slack.
            common = total - sum(x for x, _ in path.trace[POLL])
            common -= sum(x for x, _ in path.trace[S + "checked_unlock"])
            common -= sum(x for x, _ in path.trace[UNLOCK])
        for function, entries in path.trace.items():
            # Pin actual evaluated predicates, calls and stores. Keep one
            # copy per distinct body and reference it from every route.
            body = "\n".join(f"  {cost} {label}" for cost, label in entries)
            if backend == "thread_posix.c" and function in (LOCK, UNLOCK):
                body = body.replace("pthread_mutex_", "mtx_").replace(
                    "result == 0", "result == thrd_success"
                )
            visited.setdefault((function, body), []).append(route)
    upper = common + totals["poll-success"]
    require(upper <= 256, f"owner-through-poll exceeded quantum at {upper}")
    rows.append(f"owner-through-poll {upper}")
    emergency_intervals(functions, backend, rows)
    recovery_interval(functions, backend, rows)
    bank_interval(functions, backend, rows)
    for (function, body), routes in sorted(visited.items()):
        rows.append(f"\n{function} {' '.join(routes)}\n{body}")
    return "\n".join(rows) + "\n"


def verify(functions, backend, reference):
    actual = certificate(functions, backend)
    require(
        actual == reference,
        "K3 call ledger changed\n"
        + "".join(
            unified_diff(
                reference.splitlines(True),
                actual.splitlines(True),
                fromfile="expected",
                tofile="actual",
            )
        ),
    )


def negative_fixtures(functions, backend, reference):
    # Perturb the production AST. Each change must trip its intended guard.
    original = functions[STEP]["inner"]

    def reject(statements, message, function=STEP):
        changed = {**functions, function: {"kind": "CompoundStmt", "inner": statements}}
        try:
            verify(changed, backend, reference)
        except ValueError as error:
            require(message in str(error), str(error))
            return
        raise ValueError(f"accepted invalid fixture {message}")

    # One extra unit takes the complete 256-unit repeat through 257.
    reject(
        [{"kind": "IntegerLiteral", "value": "0"}] + original,
        "repeat-step exceeded quantum at 257",
    )
    current = E + "source_bank_current"
    body = functions[current]["inner"]
    reject(body[-1:], "unused decision", current)
    # A shorter interval can leave more outstanding work. Drop the
    # bootstrap claim assignment but retain the original success branch.
    reject(body[1:], "BANK carry exceeded quantum", current)
    reject(
        [{"kind": "IntegerLiteral", "value": "0"}] * 11 + body,
        "BANK interval exceeded quantum at 257",
        current,
    )
    rotate = functions[ROTATE]["inner"]
    # The proof suffix costs 249. Add eight statement units after
    # the middle observation. The emergency path is still below 256.
    reject(
        rotate[:-1] + [{"kind": "IntegerLiteral", "value": "0"}] * 8 + rotate[-1:],
        "proof intervals 251 257",
        ROTATE,
    )
    # Keeping the same branch and number of reads but substituting
    # the settled id must not satisfy the active interval.
    native = S + "source_join_return_paid"
    wrong = copy.deepcopy(functions[native])
    (site,) = direct_calls(wrong, S + "source_failure_replace")
    site["inner"][-1]["inner"][1] = {
        "kind": "DeclRefExpr",
        "referencedDecl": {"name": "id"},
    }
    reject(wrong["inner"], "wrong live generation", native)
    handoff = S + "source_join_original_rotate"
    shifted = copy.deepcopy(functions[handoff])
    (swap,) = direct_calls(shifted, S + "source_failure_replace")
    swap["inner"][-1] = {"kind": "IntegerLiteral", "value": "1"}
    reject(shifted["inner"], "wrong Original observation", handoff)
    reject(functions[HELD]["inner"][:1], "missing cancellation RMW", HELD)
    reject(original[:-1], "ledger changed")
    reject([{"kind": "ForStmt"}] + original, "unsupported expression")
    reject(
        [
            {
                "kind": "IfStmt",
                "inner": [
                    {"kind": "IntegerLiteral", "value": "1"},
                    {"kind": "NullStmt"},
                ],
            }
        ]
        + original,
        "missing decision",
    )
    for callee in (STEP, "unknown_callback"):
        target = {
            "kind": "DeclRefExpr",
            "referencedDecl": {"kind": "FunctionDecl", "name": callee},
        }
        reject([{"kind": "CallExpr", "inner": [target]}] + original, "unknown or recursive")
    reject(
        [{"kind": "CallExpr", "inner": [{"kind": "MemberExpr"}]}] + original,
        "indirect call",
    )
    reject(
        [{"kind": "IntegerLiteral", "value": "0"}] * 64 + original,
        "exceeded quantum at 257",
    )


if __name__ == "__main__":
    functions, backend = load(Path(sys.argv[1]))
    reference = Path(__file__).with_name("k3-call-bounds.txt").read_text(encoding="utf-8")
    verify(functions, backend, reference)
    negative_fixtures(functions, backend, reference)
    print(f"{backend} matched {len(ROUTES)} calls, fourteen compositions and fifteen negative fixtures")
