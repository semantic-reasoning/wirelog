"""Conservative expression envelopes for the production K3 Clang replay.

A full expression pays for reached operands, with explicit probes for
short circuits and the selected arm of a conditional. Called bodies pay
separately. The replay repeats the caller envelope on resumption if a
child crossed an observation.
"""

import re

DECLS = b"""
extern int wl_k3_upper_arm(unsigned long long, unsigned long long, int);
extern void wl_k3_upper_push(void);
extern void wl_k3_upper_pop(unsigned *);
extern void wl_k3_upper_price(unsigned long long, const char *, unsigned, unsigned long long);
"""


class Layout:
    """Count scalar leaves, including fixed arrays and omitted initializers."""

    def __init__(self, tree):
        self.types = {}
        self.fields = {}
        self.names = {}
        self.cache = {}
        for node in tree["inner"]:
            if node["kind"] == "RecordDecl" and node.get("completeDefinition"):
                fields = [f for f in node.get("inner", []) if f["kind"] == "FieldDecl"]
                if node["tagUsed"] == "struct" and all(
                    f.get("name") and not f.get("isBitfield") for f in fields
                ):
                    self.fields[node["id"]] = [f["type"] for f in fields]
                if node.get("name"):
                    self.names[node["tagUsed"] + " " + node["name"]] = node["id"]
            if node["kind"] == "TypedefDecl":
                self.types[node["name"]] = node["type"]
                cur = node
                while (
                    cur["kind"] in ("TypedefDecl", "ElaboratedType", "QualType")
                    and len(cur.get("inner", [])) == 1
                ):
                    cur = cur["inner"][0]
                if cur["kind"] == "RecordType":
                    self.names[node["name"]] = cur["decl"]["id"]

    def size(self, info):
        key = info.get("desugaredQualType", info["qualType"])
        if key not in self.cache:
            self.cache[key] = self._size(
                re.sub(r"\b(const|volatile|restrict)\b", "", key).strip()
            )
        return self.cache[key]

    def _size(self, key):
        # An array of callbacks has its dimensions inside the pointer
        # declarator. A pointer to an array is still a single scalar.
        pointer = re.search(r"\(\*+\s*((?:\[\d+\])*)\)", key)
        if pointer:
            leaves = 1
            for count in re.findall(r"\d+", pointer[1]):
                leaves *= int(count)
            return leaves
        array = re.fullmatch(r"(.+)\[(\d+)\]", key)
        if array:
            return int(array[2]) * self.size({"qualType": array[1]})
        if key.endswith("*"):
            return 1
        # Clang names an anonymous record through its typedef in the
        # desugared spelling, e.g. "struct wl_columnar_memory_reservation_t".
        if (
            key.startswith("struct ")
            and key not in self.names
            and key[7:] in self.names
        ):
            key = key[7:]
        if key in self.names:
            fields = self.fields.get(self.names[key])
            if not fields:
                raise ValueError("unsupported record " + key)
            return sum(self.size(field) for field in fields)
        if key in self.types and self.types[key]["qualType"] != key:
            return self.size(self.types[key])
        if key.startswith(("struct ", "union ")) or "[" in key or "vector" in key:
            raise ValueError("unsupported type " + key)
        return 1


def zero_initializer(node):
    """Clang expands {0} through the first subobject of nested records."""
    kind = node["kind"]
    if kind == "ImplicitValueInitExpr":
        return True
    if kind == "IntegerLiteral":
        return node["value"] == "0"
    return kind in ("ImplicitCastExpr", "InitListExpr", "ParenExpr") and all(
        zero_initializer(arg)
        for arg in node.get("inner", []) + node.get("array_filler", [])
    )


def price(node, layout, choices=None):
    """Local scalar upper, excluding the bodies of callees."""
    args = node.get("inner", [])
    op = node.get("opcode")
    kind = node["kind"]

    def width(n):
        return layout.size(n["type"])

    if kind == "UnaryExprOrTypeTraitExpr":
        return 1
    if kind in ("ParenExpr", "ConstantExpr", "ExprWithCleanups"):
        base = 0
    elif kind == "ImplicitCastExpr":
        base = 0
        if node["castKind"] == "LValueToRValue":
            base = width(node) - (args[0]["kind"] == "DeclRefExpr")
    elif kind == "ConditionalOperator" and choices is not None:
        # The condition is evaluated once, before either arm. Record
        # outer wrappers first even when the ranges share their start.
        choice = [args[0]]
        choices.append(choice)
        choice.extend(price(arg, layout, choices) for arg in args[1:])
        return 1 + price(args[0], layout, choices)
    elif kind == "BinaryOperator":
        if choices is not None and op in ("&&", "||"):
            choice = [args[0]]
            choices.append(choice)
            right = price(args[1], layout, choices)
            choice.extend((right, 0) if op == "&&" else (0, right))
            return 2 + price(args[0], layout, choices)
        base = 1 + (op in ("&&", "||"))
        if op == "=":
            base = width(node)
            if args[0]["kind"] == "DeclRefExpr":
                args = args[1:]
    elif kind == "CompoundAssignOperator":
        base = 3
    elif kind == "UnaryOperator":
        base = 4 if op in ("++", "--") else 1
    elif kind == "ArraySubscriptExpr":
        base = 2
    elif kind == "InitListExpr":
        # Charge a value and a store per leaf. A complex explicit
        # initializer additionally pays for its expression evaluation.
        if zero_initializer(node):
            return 2 * width(node)
        # One value is already included for each initialized slot.
        parts = args + node.get("array_filler", [])
        return 2 * width(node) + sum(
            max(0, price(arg, layout, choices) - 1)
            for arg in parts
            if arg["kind"] != "ImplicitValueInitExpr"
        )
    elif kind == "VarDecl":
        if args[0]["kind"] == "InitListExpr":
            return price(args[0], layout, choices)
        base = width(node)
    elif kind in ("MaterializeTemporaryExpr", "CompoundLiteralExpr", "CStyleCastExpr"):
        base = width(node)
    elif kind == "CallExpr":
        # Count target evaluation in args[0]. Include by-value copies
        # for aggregate arguments and results in addition to their loads.
        base = 1 + sum(n for arg in [node, *args[1:]] if (n := width(arg)) > 1)
    elif kind == "ReturnStmt":
        base = width(args[0]) if args else 1
    elif kind in (
        "FloatingLiteral",
        "IntegerLiteral",
        "DeclRefExpr",
        "MemberExpr",
        "StringLiteral",
        "CharacterLiteral",
        "ConditionalOperator",
        "AtomicExpr",
        "ImplicitValueInitExpr",
        "GNUNullExpr",
        "PredefinedExpr",
        "OffsetOfExpr",
        "VAArgExpr",
    ):
        base = 1
    elif kind.endswith("Attr"):
        return 0
    else:
        raise ValueError("unpriced expression " + kind)
    return base + sum(price(arg, layout, choices) for arg in args)


def consumed_front(node, layout):
    """On return from a sole call, its arguments and target are already evaluated.

    Never subtract the returned aggregate. Keep the entire expression when
    another call, an atomic, or conditional evaluation could cause ambiguity.
    """
    pending = [node]
    call = None
    while pending:
        part = pending.pop()
        if part["kind"] in ("AtomicExpr", "UnaryExprOrTypeTraitExpr", "InitListExpr"):
            return 0
        if part["kind"] == "CallExpr":
            if call is not None:
                return 0
            call = part
        pending.extend(part.get("inner", []))
    if call is None:
        return 0
    width = layout.size(call["type"])
    return price(call, layout) - (width if width > 1 else 0)


def instrument(body, layout, add, start, wrap):
    # Clang cleanup also runs on early return. No operand is evaluated
    # by a probe and the compiler still chooses argument evaluation order.
    add(
        start(body) + 1,
        "unsigned wl_k3_frame __attribute__((cleanup(wl_k3_upper_pop)))=0;wl_k3_upper_push();",
    )

    choices = []

    def cost(node, branch=0, group=None):
        spent = 0
        try:
            local = []
            amount = branch + sum(price(n, layout, local) for n in group or [node])
            if not local and (not group or len(group) == 1):
                spent = consumed_front(group[0] if group else node, layout)
            choices.extend(local)
        except ValueError:
            # System inline definitions can contain arbitrary extensions.
            # Fail closed when reached, even on an otherwise clean replay.
            amount = 0
        return f"wl_k3_upper_price({amount},__func__,{start(node)},{spent})"

    def visit(stmt):
        kind = stmt["kind"]
        args = stmt.get("inner", [])
        if kind == "CompoundStmt":
            for child in args:
                visit(child)
        elif kind == "DeclStmt":
            variables = [
                d
                for d in args
                if d["kind"] == "VarDecl"
                and d.get("init")
                and not d.get("storageClass")
            ]
            if variables:
                add(start(stmt), cost(stmt, group=variables) + ";")
        elif kind == "AttributedStmt" and args[-1]["kind"] == "NullStmt":
            return
        elif kind in ("LabelStmt", "CaseStmt", "DefaultStmt", "AttributedStmt"):
            visit(args[-1])
        elif kind in ("WhileStmt", "IfStmt", "SwitchStmt", "DoStmt"):
            cond = args[-1] if kind == "DoStmt" else args[0]
            wrap(cond, cost(cond, 1) + ",")
            for child in args[:-1] if kind == "DoStmt" else args[1:]:
                visit(child)
        elif kind == "ForStmt":
            init, var, cond, step, child = args
            if var:
                raise ValueError("non-C loop")
            if init:
                if init["kind"] == "DeclStmt":
                    for decl in init["inner"]:
                        if decl.get("init"):
                            wrap(decl["inner"][-1], cost(decl) + ",")
                else:
                    wrap(init, cost(init) + ",")
            if cond:
                wrap(cond, cost(cond, 1) + ",")
            if step:
                wrap(step, cost(step) + ",")
            visit(child)
        elif kind in ("GotoStmt", "ContinueStmt", "BreakStmt", "NullStmt"):
            add(
                start(stmt),
                f"if ((wl_k3_upper_price(1,__func__,{start(stmt)},0),0)) {{}} else ",
            )
        else:
            add(start(stmt), "if ((" + cost(stmt) + ",0)) {} else ")

    visit(body)
    end = body["range"]["end"]["offset"]
    add(end, f"wl_k3_upper_price(1,__func__,{end},0);")
    return choices


def apply_choices(choices, add, start):
    for cond, yes, no in choices:
        add(start(cond), f"wl_k3_upper_arm({yes},{no},!!(")
        end = cond["range"]["end"]
        add(end["offset"] + end["tokLen"], "))")
