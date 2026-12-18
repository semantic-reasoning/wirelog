#!/usr/bin/env python3
"""Fork guard and fail-closed collectors for self-hosted CI jobs (#2510).

Two ci-pr jobs request the self-hosted CI pool
`[self-hosted, X64, ubuntu-26.04-ci]`.  A fork pull request that runs the
workflow unmodified must skip them, and must not go green by skipping them.  A
fork runs its own copy of the workflow, so this guard does not stop an edited
copy; that takes a repository or runner-group setting, such as requiring
approval before outside contributors' workflows run.  This test checks the
workflows in this tree.  So:

- R6  each job in SELF_CI_JOBS requests exactly the label set listed for it
      in every leg.  In a workflow that a fork can trigger (FORK_TRIGGERS),
      or that such a workflow calls through local `uses:`, every job that
      requests a SELF_CI set carries the same-repository fork
      guard as a top-level `&&` term of a single-line job `if:` (a term under
      `||` or inside parentheses does not count) and is needed by a
      fail-closed collector (see collector_problem).

Workflows are read structurally from their text; no YAML package is needed
on the platforms that run the abi suite.  A `runs-on:` this reader cannot
resolve fails the test when it belongs to a job in SELF_CI_JOBS.
"""

from __future__ import annotations

import itertools
import json
import re
import sys
import unittest
from dataclasses import dataclass, field
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
WORKFLOWS = ROOT / ".github" / "workflows"

HOSTED = frozenset({"ubuntu-26.04", "ubuntu-26.04-arm", "ubuntu-24.04-arm",
                    "macos-latest", "macos-15", "windows-latest"})
SELF_CI_LINUX = ("self-hosted", "X64", "ubuntu-26.04-ci")
SELF_CI_WINDOWS = ("self-hosted", "X64", "Windows-ci")
SELF_CI = frozenset({SELF_CI_LINUX, SELF_CI_WINDOWS})
# The complete list, each job with the one label set it must request.  Adding
# a self-hosted CI job is a reviewed change here.
SELF_CI_JOBS = {("ci-pr.yml", "build-linux-clang-shards"): SELF_CI_LINUX,
                ("ci-pr.yml", "sanitizer-gcc-shards"): SELF_CI_LINUX}
# Events through which a pull request or a comment from a fork can start a
# workflow run.
FORK_TRIGGERS = frozenset({"pull_request", "pull_request_target",
                           "pull_request_review", "pull_request_review_comment",
                           "merge_group", "workflow_run", "issue_comment"})
FORK_GUARD = "github.event.pull_request.head.repo.full_name == github.repository"


class Unsupported(Exception):
    """A construct this reader does not understand; always a failure."""


@dataclass
class Line:
    no: int
    indent: int
    text: str


def strip_comment(raw: str) -> str:
    quote = None
    for i, ch in enumerate(raw):
        if quote:
            if ch == quote:
                quote = None
        elif ch in "'\"":
            quote = ch
        elif ch == "#" and (i == 0 or raw[i - 1] in " \t"):
            return raw[:i].rstrip()
    return raw.rstrip()


def lines_of(text: str) -> list[Line]:
    out = []
    for no, raw in enumerate(text.splitlines(), 1):
        if "\t" in raw[:len(raw) - len(raw.lstrip())]:
            raise Unsupported(f"line {no}: tab indentation")
        code = strip_comment(raw)
        if code.strip():
            out.append(Line(no, len(code) - len(code.lstrip(" ")), code.strip()))
    return out


KEY_RE = re.compile(r"""^("[^"]*"|'[^']*'|[^\s'"{}\[\]:#][^:]*?):(?:\s+(.*))?$""")


def unquote(value: str) -> str:
    value = value.strip()
    if len(value) >= 2 and value[0] == value[-1] == "'":
        return value[1:-1].replace("''", "'")
    if len(value) >= 2 and value[0] == value[-1] == '"':
        return value[1:-1]
    return value


@dataclass
class Node:
    value: str
    children: list[Line]
    line: int


def mapping(lines: list[Line]) -> dict[str, Node]:
    """The block mapping whose keys sit at the first line's indentation."""
    out: dict[str, Node] = {}
    if not lines:
        return out
    base = lines[0].indent
    i = 0
    while i < len(lines):
        ln = lines[i]
        m = KEY_RE.match(ln.text)
        if ln.indent != base or not m:
            raise Unsupported(f"line {ln.no}: expected a key at column {base}")
        key, value = unquote(m.group(1)), (m.group(2) or "").strip()
        j = i + 1
        while j < len(lines) and (
                lines[j].indent > base or
                (not value and lines[j].indent == base and
                 (lines[j].text == "-" or lines[j].text.startswith("- ")))):
            j += 1
        if key in out:
            raise Unsupported(f"line {ln.no}: duplicate key '{key}'")
        out[key] = Node(value, lines[i + 1:j], ln.no)
        i = j
    return out


def sequence(lines: list[Line]) -> list[list[Line]]:
    """The block sequence items at the first line's indentation, each as the
    lines of its content (the text after '- ' re-indented two columns in)."""
    items: list[list[Line]] = []
    if not lines:
        return items
    base = lines[0].indent
    for ln in lines:
        if ln.indent == base:
            if not (ln.text == "-" or ln.text.startswith("- ")):
                raise Unsupported(f"line {ln.no}: expected a '- ' item")
            body = ln.text[1:].strip()
            items.append([Line(ln.no, base + 2, body)] if body else [])
        elif ln.indent > base and items:
            items[-1].append(ln)
        else:
            raise Unsupported(f"line {ln.no}: bad sequence indentation")
    return items


def split_top(text: str, sep: str = ",") -> list[str]:
    parts, depth, quote, cur = [], 0, None, ""
    for ch in text:
        if quote:
            quote = None if ch == quote else quote
        elif ch in "'\"":
            quote = ch
        elif ch in "[{(":
            depth += 1
        elif ch in "]})":
            depth -= 1
        if ch == sep and depth == 0 and not quote:
            parts.append(cur)
            cur = ""
        else:
            cur += ch
    if depth or quote:
        raise Unsupported(f"unbalanced flow value: {text}")
    parts.append(cur)
    return [p.strip() for p in parts]


def flow_list(value: str) -> list[str]:
    if not (value.startswith("[") and value.endswith("]")):
        raise Unsupported(f"expected a one-line flow list: {value}")
    inner = value[1:-1].strip()
    if not inner:
        return []
    items = split_top(inner)
    for item in items:
        if not item or item[0] in "[{":
            raise Unsupported(f"nested or empty flow item: {value}")
    return [unquote(item) for item in items]


def matrix_value(node_value: str, children: list[Line]):
    """A matrix value: a scalar string or a list of strings."""
    if children:
        raise Unsupported(f"nested matrix value near line {children[0].no}")
    if node_value.startswith("["):
        return tuple(flow_list(node_value))
    if node_value.startswith("{"):
        raise Unsupported(f"mapping matrix value: {node_value}")
    return unquote(node_value)


def matrix_entry(item: list[Line]) -> dict:
    if len(item) == 1 and item[0].text.startswith("{"):
        text = item[0].text
        if not text.endswith("}"):
            raise Unsupported(f"line {item[0].no}: multi-line flow mapping")
        entry = {}
        for part in split_top(text[1:-1]):
            m = KEY_RE.match(part)
            if not m:
                raise Unsupported(f"line {item[0].no}: bad flow entry '{part}'")
            entry[unquote(m.group(1))] = matrix_value((m.group(2) or "").strip(), [])
        return entry
    return {k: matrix_value(n.value, n.children) for k, n in mapping(item).items()}


def norm(value) -> object:
    return value if isinstance(value, tuple) else str(value)


def expand(axes: dict, include: list[dict], exclude: list[dict]) -> list[dict]:
    """GitHub's matrix expansion: product of the axes, minus every leg an
    exclude entry matches, then each include entry merged into every original
    leg whose original axis values it does not change (added keys may be
    overwritten), or appended as a new leg when it fits none."""
    names = list(axes)
    legs = [dict(zip(names, combo)) for combo in
            itertools.product(*(axes[n] for n in names))] if names else []
    legs = [leg for leg in legs
            if not any(all(norm(leg.get(k)) == norm(v) for k, v in ex.items())
                       for ex in exclude)]
    originals = list(legs)
    for entry in include:
        hit = False
        for leg in originals:
            if all(norm(leg[k]) == norm(v) for k, v in entry.items() if k in axes):
                leg.update(entry)
                hit = True
        if not hit:
            legs.append(dict(entry))
    return legs


@dataclass
class Job:
    workflow: str
    name: str
    line: int
    keys: dict[str, Node]
    text: str
    legs: list = field(default_factory=list)   # [(leg dict, labels)]
    uses: str | None = None
    display: str = ""


@dataclass
class Workflow:
    name: str
    text: str
    header: str
    triggers: set
    jobs: dict[str, Job]


def triggers_of(top: dict[str, Node]) -> set:
    node = top.get("on")
    if node is None:
        raise Unsupported("no 'on:' key")
    if node.value:
        if node.value.startswith("["):
            return set(flow_list(node.value))
        if node.value.startswith("{"):
            raise Unsupported("flow-mapping 'on:'")
        return {unquote(node.value)}
    return set(mapping(node.children))


def parse(name: str, text: str) -> Workflow:
    lines = lines_of(text)
    top = mapping(lines)
    if "jobs" not in top or top["jobs"].value:
        raise Unsupported("no block 'jobs:' mapping")
    raw = text.splitlines()
    header = "\n".join(raw[:top["jobs"].line - 1]) + "\n"
    jobs = {}
    job_nodes = mapping(top["jobs"].children)
    starts = sorted(n.line for n in job_nodes.values())
    for job_name, node in job_nodes.items():
        later = [s for s in starts if s > node.line]
        end = later[0] - 1 if later else len(raw)
        block = "\n".join(raw[node.line - 1:end]) + "\n"
        keys = mapping(node.children) if node.children else {}
        display = unquote(keys["name"].value) if "name" in keys else ""
        jobs[job_name] = Job(name, job_name, node.line, keys, block,
                             display=display)
    return Workflow(name, text, header, triggers_of(top), jobs)


MATRIX_RE = re.compile(r"^\$\{\{\s*matrix\.([A-Za-z0-9_-]+)\s*\}\}$")
FROMJSON_RE = re.compile(
    r"^\$\{\{\s*fromJSON\(\s*matrix\.([A-Za-z0-9_-]+)\s*\)\s*\}\}$")
FALLBACK_RE = re.compile(
    r"^\$\{\{\s*matrix\.([A-Za-z0-9_-]+)\s*\|\|\s*matrix\.([A-Za-z0-9_-]+)"
    r"\s*\}\}$")


def matrix_legs(job: Job) -> list[dict]:
    strategy = job.keys.get("strategy")
    if strategy is None:
        return [{}]
    if strategy.value:
        raise Unsupported(f"{job.workflow}:{job.name}: strategy is not a block mapping")
    node = mapping(strategy.children).get("matrix")
    if node is None:
        return [{}]
    if node.value:
        raise Unsupported(f"{job.workflow}:{job.name}: the whole matrix is an expression "
                          f"({node.value})")
    axes, include, exclude = {}, [], []
    for key, sub in mapping(node.children).items():
        if key in ("include", "exclude"):
            if sub.value:
                raise Unsupported(f"{job.workflow}:{job.name}: {key} is not a block sequence")
            entries = [matrix_entry(item) for item in sequence(sub.children)]
            (include if key == "include" else exclude).extend(entries)
            continue
        if sub.value.startswith("${{"):
            raise Unsupported(f"{job.workflow}:{job.name}: matrix axis {key} is an expression")
        if sub.value:
            values = flow_list(sub.value)
        else:
            values = []
            for item in sequence(sub.children):
                if len(item) != 1:
                    raise Unsupported(f"{job.workflow}:{job.name}: nested axis value in {key}")
                values.append(unquote(item[0].text))
        axes[key] = values
    return expand(axes, include, exclude)


def leg_name(leg: dict) -> str:
    return ", ".join(f"{k}={v}" for k, v in leg.items()) or "(no matrix)"


def as_labels(value, where: str):
    if isinstance(value, tuple):
        return value
    if value.startswith("${{"):
        raise Unsupported(f"{where}: matrix value is an expression ({value})")
    return value


def resolve(job: Job) -> None:
    """Fill job.legs or job.uses; raise Unsupported for anything else."""
    where = f"{job.workflow}:{job.name}"
    runs_on, uses = job.keys.get("runs-on"), job.keys.get("uses")
    if runs_on and uses:
        raise Unsupported(f"{where}: both runs-on and uses")
    if uses:
        target = unquote(uses.value)
        m = re.fullmatch(r"\./\.github/workflows/([A-Za-z0-9_.-]+\.ya?ml)", target)
        if not m:
            raise Unsupported(f"{where}: remote or cross-repo uses '{target}'")
        job.uses = m.group(1)
        return
    if runs_on is None:
        raise Unsupported(f"{where}: no runs-on")
    value = runs_on.value
    if not value:
        first = runs_on.children[0].text if runs_on.children else ""
        kind = ("a block sequence" if first == "-" or first.startswith("- ")
                else "a mapping (group/labels)")
        raise Unsupported(f"{where}: runs-on is {kind}")
    for leg in matrix_legs(job):
        here = f"{where} [{leg_name(leg)}]"
        if value.startswith("["):
            labels = tuple(flow_list(value))
        elif "${{" not in value:
            labels = unquote(value)
        elif m := MATRIX_RE.match(value):
            if m.group(1) not in leg:
                raise Unsupported(f"{here}: matrix.{m.group(1)} is missing")
            labels = as_labels(leg[m.group(1)], here)
        elif m := FALLBACK_RE.match(value):
            key = next((k for k in m.groups() if leg.get(k) not in (None, "")),
                       None)
            if key is None:
                raise Unsupported(f"{here}: matrix.{m.group(1)} and "
                                  f"matrix.{m.group(2)} are both missing")
            labels = as_labels(leg[key], here)
        elif m := FROMJSON_RE.match(value):
            raw = leg.get(m.group(1))
            if not isinstance(raw, str):
                raise Unsupported(f"{here}: matrix.{m.group(1)} is not a JSON string")
            try:
                parsed = json.loads(raw)
            except json.JSONDecodeError as error:
                raise Unsupported(f"{here}: matrix.{m.group(1)} is not JSON") from error
            if isinstance(parsed, str):
                labels = parsed
            elif isinstance(parsed, list) and all(isinstance(x, str) for x in parsed):
                labels = tuple(parsed)
            else:
                raise Unsupported(f"{here}: matrix.{m.group(1)} is not a label list")
        else:
            raise Unsupported(f"{where}: unsupported runs-on expression '{value}'")
        job.legs.append((leg, labels))


def show(labels) -> str:
    return "[" + ", ".join(labels) + "]" if isinstance(labels, tuple) else labels


def is_hosted(labels) -> bool:
    return isinstance(labels, str) and labels in HOSTED


def needs_of(job: Job) -> list[str]:
    node = job.keys.get("needs")
    if node is None:
        return []
    if node.value.startswith("["):
        return flow_list(node.value)
    if node.value:
        return [unquote(node.value)]
    return [unquote(item[0].text) for item in sequence(node.children) if item]


def closure(roots, flows: dict[str, Workflow]) -> tuple[set, set]:
    """Workflows reachable from roots through local `uses:`, and the names
    among them that are not in flows."""
    seen, missing, todo = set(), set(), list(roots)
    while todo:
        name = todo.pop()
        if name in seen or name in missing:
            continue
        if name not in flows:
            missing.add(name)
            continue
        seen.add(name)
        todo.extend(job.uses for job in flows[name].jobs.values() if job.uses)
    return seen, missing


def fork_reachable(flows: dict[str, Workflow]) -> list[Workflow]:
    """Workflows a fork can trigger, and every workflow they call through
    local `uses:` (a called workflow runs in its caller's event)."""
    roots = [name for name, flow in flows.items()
             if flow.triggers & FORK_TRIGGERS]
    return [flows[name] for name in sorted(closure(roots, flows)[0])]


def top_level(expr: str, op: str) -> list[str]:
    """Split expr on op outside parentheses and quotes."""
    parts, depth, quote, cur, i = [], 0, None, "", 0
    while i < len(expr):
        ch = expr[i]
        if quote:
            quote = None if ch == quote else quote
        elif ch in "'\"":
            quote = ch
        elif ch == "(":
            depth += 1
        elif ch == ")":
            depth -= 1
        if not quote and depth == 0 and expr.startswith(op, i):
            parts.append(cur)
            cur, i = "", i + len(op)
            continue
        cur += ch
        i += 1
    parts.append(cur)
    return [p.strip() for p in parts]


def single_line_expr(node: Node | None) -> str | None:
    """The bare expression of a single-line `if:`, else None."""
    if node is None or node.children or node.value in (
            "|", ">", "|-", ">-", "|+", ">+"):
        return None
    expr = node.value.strip()
    if expr.startswith("${{") and expr.endswith("}}"):
        expr = expr[3:-2].strip()
    return expr


def fork_guard_problem(job: Job) -> str | None:
    """None when the job-level if: carries the guard; else the reason."""
    node = job.keys.get("if")
    if node is None:
        return "has no job-level if:"
    expr = single_line_expr(node)
    if expr is None:
        return "has a multi-line if:"
    if len(top_level(expr, "||")) > 1:
        return "has || at the top level of its if:"
    if FORK_GUARD not in top_level(expr, "&&"):
        return f"lacks the top-level '&& {FORK_GUARD}' term"
    return None


# A collector's job-level if: is always() or !cancelled() followed only by
# comparisons of a needed job's outputs, the shape of the real collectors.
GATE_TERM_RE = re.compile(r"needs\.[A-Za-z0-9_-]+\.outputs\.[A-Za-z0-9_-]+"
                          r" == '[^']*'")


def steps_of(job: Job) -> list[dict[str, Node]]:
    node = job.keys.get("steps")
    if node is None or node.value:
        return []
    return [mapping(item) for item in sequence(node.children)]


ECHO_RE = re.compile(r'echo "(?:(?!\$\()[^"`;&|])*"')


def fails_unless_success(run: Node, var: str) -> bool:
    """True when the step's run: exits non-zero unless $var is `success`:
    either exactly `test "$var" = success`, or an `if [ "$var" != success ];
    then` block whose other lines, before `exit 1`, are each `echo "TEXT"`
    with no `"`, backtick, `$(`, `;`, `&` or `|` in TEXT."""
    ref = r'"\$(?:' + var + r"|\{" + var + r'\})"'
    if run.value not in ("|", "|-"):
        return re.fullmatch(r"test " + ref + r" = success", run.value) is not None
    body = [ln.text for ln in run.children]
    return (len(body) >= 3 and
            re.fullmatch(r"if \[ " + ref + r" != success \]; then", body[0])
            is not None and body[-2:] == ["exit 1", "fi"] and
            all(ECHO_RE.fullmatch(line) for line in body[1:-2]))


def gate_terms(job: Job) -> list[str]:
    """The top-level `&&` terms of job's single-line if:, minus the fork
    guard, sorted; [] without one."""
    expr = single_line_expr(job.keys.get("if"))
    if not expr:
        return []
    return sorted(t for t in top_level(expr, "&&") if t != FORK_GUARD)


def collector_problem(collector: Job, needed: Job, header: str) -> str | None:
    """None when `collector` has the shape of a fail-closed collector of
    `needed`; else why not.  `header` is the workflow text before `jobs:`.

    The collector must request hosted labels; set no continue-on-error, in the
    job or in any step; leave the shell at its default (no `defaults:` in the
    job or the workflow); have a single-line job if: that is always() or
    !cancelled() followed only by `&& needs.J.outputs.K == '...'` terms, the
    same terms as the if: of `needed` without its fork guard; and have a step
    with no keys besides name, id, env and run, whose env maps a variable to
    `${{ needs.<needed>.result }}` and whose run: is one of the shapes
    fails_unless_success accepts."""
    name = collector.name
    if not collector.legs or not all(is_hosted(l) for _, l in collector.legs):
        return f"{name} does not request a hosted label"
    if "continue-on-error" in collector.keys:
        return f"{name} sets continue-on-error"
    if "defaults" in collector.keys or re.search(r"(?m)^defaults:", header):
        return f"{name} or its workflow sets defaults:"
    expr = single_line_expr(collector.keys.get("if"))
    if expr is None:
        return f"{name} has no single-line job if:"
    terms = top_level(expr, "&&")
    if (len(top_level(expr, "||")) > 1 or
            terms[0] not in ("always()", "!cancelled()") or
            not all(GATE_TERM_RE.fullmatch(t) for t in terms[1:])):
        return (f"{name}'s if: is not always() or !cancelled() followed by "
                f"needs output comparisons")
    if sorted(terms[1:]) != gate_terms(needed):
        return (f"{name}'s if: terms after {terms[0]} differ from those of "
                f"{needed.name} without its fork guard")
    try:
        steps = steps_of(collector)
    except Unsupported as error:
        return f"{name}'s steps are unreadable ({error})"
    if any("continue-on-error" in step for step in steps):
        return f"{name} has a step with continue-on-error"
    result = re.compile(r"\$\{\{\s*needs\." + re.escape(needed.name) +
                        r"\.result\s*\}\}")
    for step in steps:
        env, run = step.get("env"), step.get("run")
        if env is None or run is None or set(step) - {"name", "id", "env", "run"}:
            continue
        try:
            variables = [k for k, n in mapping(env.children).items()
                         if result.fullmatch(n.value)]
        except Unsupported:
            continue
        if any(fails_unless_success(run, var) for var in variables):
            return None
    return (f"{name} has no plain step that fails unless "
            f"needs.{needed.name}.result is success")


def load_tree() -> dict[str, str]:
    return {p.name: p.read_text(encoding="utf-8")
            for p in sorted(WORKFLOWS.glob("*.y*ml"))}


def check(texts: dict[str, str]) -> list[str]:
    """R6 problems with the workflows given as {file name: text}."""
    found: list[str] = []
    flows: dict[str, Workflow] = {}
    for name, text in sorted(texts.items()):
        try:
            flows[name] = parse(name, text)
        except Unsupported as error:
            if any(name == wf for wf, _ in SELF_CI_JOBS):
                found.append(f"R6: {name}: {error}")
    resolved = []
    for flow in flows.values():
        for job in flow.jobs.values():
            try:
                resolve(job)
                resolved.append(job)
            except Unsupported as error:
                if (flow.name, job.name) in SELF_CI_JOBS:
                    found.append(f"R6: {error}")
    for (wf, name), want in sorted(SELF_CI_JOBS.items()):
        job = flows[wf].jobs.get(name) if wf in flows else None
        if not job or job not in resolved or not job.legs or any(
                labels != want for _, labels in job.legs):
            found.append(f"R6: {wf}:{name}: listed in SELF_CI_JOBS but does "
                         f"not request {show(want)} in every leg")

    for flow in fork_reachable(flows):
        for job in flow.jobs.values():
            if job not in resolved or not any(
                    labels in SELF_CI for _, labels in job.legs):
                continue
            here = f"{flow.name}:{job.name}"
            reason = fork_guard_problem(job)
            if reason:
                found.append(f"R6: {here}: self-hosted CI job {reason}")
            reasons = []
            for other in flow.jobs.values():
                if job.name in needs_of(other) and other in resolved:
                    reasons.append(collector_problem(other, job, flow.header))
            if None not in reasons:
                found.append(f"R6: {here}: no fail-closed hosted collector "
                             f"({'; '.join(reasons) or 'no job needs it'})")
    return found


# --- Fixtures ---------------------------------------------------------------

def wf(on: str, jobs: str, header: str = "permissions:\n  contents: read\n") -> str:
    return f"name: fixture\non:\n{on}{header}jobs:\n{jobs}"


PR = "  pull_request:\n"
PUSH = "  push:\n"

GUARDED = (
    "  shards:\n"
    "    if: ${{ needs.scope.outputs.go == 'true' && "
    "github.event.pull_request.head.repo.full_name == github.repository }}\n"
    "    needs: [scope]\n"
    "    runs-on: [self-hosted, X64, ubuntu-26.04-ci]\n"
    "    steps:\n      - run: true\n")
COLLECTOR = (
    "  collect:\n"
    "    needs: [scope, shards]\n"
    "    if: ${{ always() && needs.scope.outputs.go == 'true' }}\n"
    "    runs-on: ubuntu-26.04\n"
    "    steps:\n"
    "      - name: Require the shards\n"
    "        env:\n          SHARDS: ${{ needs.shards.result }}\n"
    "        run: test \"$SHARDS\" = success\n")
# The clang collector uses the other accepted shape, an if/exit block.
CLANG_COLLECTOR = (
    "  collect:\n"
    "    needs: [build-linux-clang-shards, scope]\n"
    "    if: ${{ !cancelled() && needs.scope.outputs.go == 'true' }}\n"
    "    runs-on: ubuntu-26.04\n"
    "    steps:\n"
    "      - name: Require every shard\n"
    "        env:\n"
    "          SHARDS_RESULT: ${{ needs.build-linux-clang-shards.result }}\n"
    "        run: |\n"
    "          if [ \"$SHARDS_RESULT\" != success ]; then\n"
    "            echo \"::error::shards concluded $SHARDS_RESULT\"\n"
    "            exit 1\n"
    "          fi\n")
SCOPE = "  scope:\n    runs-on: ubuntu-26.04\n    steps:\n      - run: true\n"
LANE = "  tsan-gcc-build:\n    runs-on: ubuntu-26.04\n    steps:\n      - run: true\n"
SANITIZER = GUARDED.replace("  shards:", "  sanitizer-gcc-shards:")


def valid_tree() -> dict[str, str]:
    """A small tree that satisfies R6."""
    return {
        "ci-pr.yml": wf(PR,
            SCOPE + GUARDED.replace("  shards:", "  build-linux-clang-shards:")
            + CLANG_COLLECTOR
            + SANITIZER
            + COLLECTOR.replace("  collect:", "  collect-san:")
                       .replace("shards", "sanitizer-gcc-shards")
            + LANE),
        "ci-main.yml": wf(PUSH, LANE),
    }


def mutate(tree: dict[str, str], name: str, old: str, new: str) -> dict[str, str]:
    text = tree[name]
    if text.count(old) != 1:
        raise AssertionError(f"fixture anchor {old!r} occurs {text.count(old)} "
                             f"times in {name}")
    out = dict(tree)
    out[name] = text.replace(old, new)
    return out


SHARDS_IF = ("    if: ${{ needs.scope.outputs.go == 'true' && "
             "github.event.pull_request.head.repo.full_name == github.repository }}\n")
SAN_RUNS_ON = ("  sanitizer-gcc-shards:\n" + SHARDS_IF + "    needs: [scope]\n"
               "    runs-on: [self-hosted, X64, ubuntu-26.04-ci]\n")
SAN_COLLECT_IF = ("  collect-san:\n    needs: [scope, sanitizer-gcc-shards]\n"
                  "    if: ${{ always() && needs.scope.outputs.go == 'true' }}\n")
SAN_STEP = ("      - name: Require the sanitizer-gcc-shards\n"
            "        env:\n          SHARDS: ${{ needs.sanitizer-gcc-shards.result }}\n"
            "        run: test \"$SHARDS\" = success\n")
NO_COLLECTOR = "R6: ci-pr.yml:sanitizer-gcc-shards: no fail-closed hosted collector"
CLANG_NO_COLLECTOR = ("R6: ci-pr.yml:build-linux-clang-shards: no fail-closed "
                      "hosted collector (collect has no plain step")
CLANG_ECHO = '            echo "::error::shards concluded $SHARDS_RESULT"\n'

LISTED = ("R6: ci-pr.yml:sanitizer-gcc-shards: listed in SELF_CI_JOBS but does "
          "not request [self-hosted, X64, ubuntu-26.04-ci] in every leg")

# (description, file, old, new, expected message fragment)
REJECTIONS = (
    ("no fork guard", "ci-pr.yml",
     "  sanitizer-gcc-shards:\n" + SHARDS_IF,
     "  sanitizer-gcc-shards:\n"
     "    if: ${{ needs.scope.outputs.go == 'true' }}\n",
     "R6: ci-pr.yml:sanitizer-gcc-shards: self-hosted CI job lacks the "
     "top-level"),
    ("no if at all", "ci-pr.yml",
     "  sanitizer-gcc-shards:\n" + SHARDS_IF, "  sanitizer-gcc-shards:\n",
     "R6: ci-pr.yml:sanitizer-gcc-shards: self-hosted CI job has no job-level if:"),
    ("guard under ||", "ci-pr.yml",
     "  sanitizer-gcc-shards:\n" + SHARDS_IF,
     "  sanitizer-gcc-shards:\n"
     "    if: ${{ needs.scope.outputs.go == 'true' || "
     "github.event.pull_request.head.repo.full_name == github.repository }}\n",
     "R6: ci-pr.yml:sanitizer-gcc-shards: self-hosted CI job has || at the top"),
    ("guard in parentheses", "ci-pr.yml",
     "  sanitizer-gcc-shards:\n" + SHARDS_IF,
     "  sanitizer-gcc-shards:\n"
     "    if: ${{ needs.scope.outputs.go == 'true' && (github.actor == 'x' "
     "|| github.event.pull_request.head.repo.full_name == github.repository) }}\n",
     "R6: ci-pr.yml:sanitizer-gcc-shards: self-hosted CI job lacks the "
     "top-level"),
    ("guard compares something else", "ci-pr.yml",
     "  sanitizer-gcc-shards:\n" + SHARDS_IF,
     "  sanitizer-gcc-shards:\n"
     "    if: ${{ needs.scope.outputs.go == 'true' && "
     "github.event.pull_request.head.repo.full_name != github.repository }}\n",
     "R6: ci-pr.yml:sanitizer-gcc-shards: self-hosted CI job lacks the "
     "top-level"),
    ("multi-line if", "ci-pr.yml",
     "  sanitizer-gcc-shards:\n" + SHARDS_IF,
     "  sanitizer-gcc-shards:\n    if: >-\n"
     "      needs.scope.outputs.go == 'true' &&\n"
     "      github.event.pull_request.head.repo.full_name == github.repository\n",
     "R6: ci-pr.yml:sanitizer-gcc-shards: self-hosted CI job has a multi-line if:"),
    ("no job needs the shards", "ci-pr.yml", SAN_COLLECT_IF,
     SAN_COLLECT_IF.replace(", sanitizer-gcc-shards]", "]"),
     NO_COLLECTOR + " (no job needs it)"),
    ("collector self-hosted", "ci-pr.yml",
     SAN_COLLECT_IF + "    runs-on: ubuntu-26.04\n",
     SAN_COLLECT_IF + "    runs-on: [self-hosted, X64, ubuntu-26.04-ci]\n",
     NO_COLLECTOR + " (collect-san does not request a hosted label"),
    ("collector without always()", "ci-pr.yml", SAN_COLLECT_IF,
     SAN_COLLECT_IF.replace("always() && ", ""),
     NO_COLLECTOR + " (collect-san's if: is not always()"),
    ("collector if: always() && false", "ci-pr.yml", SAN_COLLECT_IF,
     SAN_COLLECT_IF.replace("always() && ", "always() && false && "),
     NO_COLLECTOR + " (collect-san's if: is not always()"),
    ("collector if: with ||", "ci-pr.yml", SAN_COLLECT_IF,
     SAN_COLLECT_IF.replace("== 'true' }}", "== 'true' || true }}"),
     NO_COLLECTOR + " (collect-san's if: is not always()"),
    ("collector without a job if:", "ci-pr.yml", SAN_COLLECT_IF,
     "  collect-san:\n    needs: [scope, sanitizer-gcc-shards]\n",
     NO_COLLECTOR + " (collect-san has no single-line job if:"),
    ("collector job continue-on-error", "ci-pr.yml", SAN_COLLECT_IF,
     SAN_COLLECT_IF + "    continue-on-error: true\n",
     NO_COLLECTOR + " (collect-san sets continue-on-error"),
    ("collector step continue-on-error", "ci-pr.yml", SAN_STEP,
     SAN_STEP + "        continue-on-error: true\n",
     NO_COLLECTOR + " (collect-san has a step with continue-on-error"),
    ("collector compares in a step if: and echoes", "ci-pr.yml", SAN_STEP,
     "      - if: needs.sanitizer-gcc-shards.result == 'success'\n"
     "        run: echo ok\n",
     NO_COLLECTOR + " (collect-san has no plain step"),
    ("collector echoes the result", "ci-pr.yml", SAN_STEP,
     SAN_STEP.replace('test "$SHARDS" = success', 'echo "$SHARDS was success"'),
     NO_COLLECTOR + " (collect-san has no plain step"),
    ("collector comparison || true", "ci-pr.yml", SAN_STEP,
     SAN_STEP.replace("= success\n", "= success || true\n"),
     NO_COLLECTOR + " (collect-san has no plain step"),
    ("collector comparing step has its own if:", "ci-pr.yml", SAN_STEP,
     SAN_STEP.replace("        env:\n", "        if: false\n        env:\n"),
     NO_COLLECTOR + " (collect-san has no plain step"),
    ("collector reads another job's result", "ci-pr.yml", SAN_STEP,
     SAN_STEP.replace("needs.sanitizer-gcc-shards.result", "needs.scope.result"),
     NO_COLLECTOR + " (collect-san has no plain step"),
    ("clang collector block without exit", "ci-pr.yml",
     "            exit 1\n          fi\n", "            true\n          fi\n",
     "R6: ci-pr.yml:build-linux-clang-shards: no fail-closed hosted collector "
     "(collect has no plain step"),
    ("clang collector block compares with =", "ci-pr.yml",
     '"$SHARDS_RESULT" != success', '"$SHARDS_RESULT" = success',
     "R6: ci-pr.yml:build-linux-clang-shards: no fail-closed hosted collector "
     "(collect has no plain step"),
    ("comparing step sets shell:", "ci-pr.yml", SAN_STEP,
     SAN_STEP + "        shell: python\n",
     NO_COLLECTOR + " (collect-san has no plain step"),
    ("collector job defaults:", "ci-pr.yml", SAN_COLLECT_IF,
     SAN_COLLECT_IF + "    defaults:\n      run:\n        shell: python\n",
     NO_COLLECTOR + " (collect-san or its workflow sets defaults:"),
    ("workflow defaults:", "ci-pr.yml", "jobs:\n",
     "defaults:\n  run:\n    shell: python\njobs:\n",
     NO_COLLECTOR + " (collect-san or its workflow sets defaults:"),
    ("collector gates on a different output value", "ci-pr.yml", SAN_COLLECT_IF,
     SAN_COLLECT_IF.replace("== 'true' }}", "== 'never' }}"),
     NO_COLLECTOR + " (collect-san's if: terms after always() differ from "
     "those of sanitizer-gcc-shards"),
    ("echo line then ; exit 0", "ci-pr.yml", CLANG_ECHO,
     CLANG_ECHO[:-1] + "; exit 0\n", CLANG_NO_COLLECTOR),
    ("echo line then && exit 0", "ci-pr.yml", CLANG_ECHO,
     CLANG_ECHO[:-1] + " && exit 0\n", CLANG_NO_COLLECTOR),
    ("command substitution inside the echo", "ci-pr.yml", CLANG_ECHO,
     CLANG_ECHO.replace("$SHARDS_RESULT", "$(exit 0)"), CLANG_NO_COLLECTOR),
    ("unreadable collector steps", "ci-pr.yml", SAN_STEP,
     SAN_STEP + "      just words\n",
     NO_COLLECTOR + " (collect-san's steps are unreadable"),
    ("listed job left hosted", "ci-pr.yml", SAN_RUNS_ON,
     SAN_RUNS_ON.replace("[self-hosted, X64, ubuntu-26.04-ci]", "ubuntu-26.04"),
     LISTED),
    ("listed Linux job on Windows-ci", "ci-pr.yml", SAN_RUNS_ON,
     SAN_RUNS_ON.replace("ubuntu-26.04-ci", "Windows-ci"), LISTED),
    ("listed job renamed", "ci-pr.yml", "  sanitizer-gcc-shards:\n",
     "  sanitizer-gcc-shard:\n", LISTED),
    ("listed job unresolvable", "ci-pr.yml", SAN_RUNS_ON,
     SAN_RUNS_ON.replace("    runs-on: [self-hosted, X64, ubuntu-26.04-ci]\n",
                         "    runs-on:\n      - self-hosted\n"),
     "R6: ci-pr.yml:sanitizer-gcc-shards: runs-on is a block sequence"),
)


class ForkGuard(unittest.TestCase):
    def test_real_tree(self) -> None:
        self.assertEqual(check(load_tree()), [])

    def test_valid_fixture_passes(self) -> None:
        self.assertEqual(check(valid_tree()), [])

    def test_each_rejection(self) -> None:
        for desc, name, old, new, message in REJECTIONS:
            with self.subTest(desc):
                found = check(mutate(valid_tree(), name, old, new))
                self.assertTrue(any(message in p for p in found),
                                f"{desc}: expected {message!r} in {found}")

    def test_fork_triggers_need_the_guard(self) -> None:
        # R6 applies to workflows a fork can trigger, and only to them.
        tree = mutate(valid_tree(), "ci-main.yml",
                      "  tsan-gcc-build:\n    runs-on: ubuntu-26.04\n",
                      "  tsan-gcc-build:\n"
                      "    runs-on: [self-hosted, X64, ubuntu-26.04-ci]\n")
        self.assertEqual(check(tree), [])
        for trigger in sorted(FORK_TRIGGERS):
            with self.subTest(trigger):
                fork = mutate(tree, "ci-main.yml", "on:\n  push:\n",
                              f"on:\n  {trigger}:\n")
                self.assertIn("R6: ci-main.yml:tsan-gcc-build: self-hosted CI "
                              "job has no job-level if:", check(fork))
        self.assertLessEqual({"pull_request_review",
                              "pull_request_review_comment"}, FORK_TRIGGERS)

    def test_called_workflows_need_the_guard(self) -> None:
        # A workflow that a fork-triggered workflow calls runs in the same
        # event, so R6 applies to it too.
        called = wf("  workflow_call:\n",
                    "  sh:\n    runs-on: [self-hosted, X64, ubuntu-26.04-ci]\n"
                    "    steps:\n      - run: true\n")
        tree = dict(valid_tree(), **{"called.yml": called})
        self.assertEqual(check(tree), [])
        tree["ci-pr.yml"] += "  call:\n    uses: ./.github/workflows/called.yml\n"
        self.assertIn("R6: called.yml:sh: self-hosted CI job has no job-level "
                      "if:", check(tree))


if __name__ == "__main__":
    sys.exit(unittest.main())
