#!/usr/bin/env python3
"""Keep every workflow job in the runner pool assigned to it (#2510).

The organization's self-hosted runners have carried the labels
`ubuntu-latest`, `ubuntu-26.04` and `windows-latest` as well, so a job that
requests one of them could land in either pool.  Issue #2510 splits the
labels: until those labels are removed from the self-hosted runners, a job
requesting `ubuntu-26.04` can still resolve to them; afterwards it resolves to
GitHub-hosted runners only.  This test pins the request side of that split,
which is all a workflow controls:

- R1  every job resolves: a `runs-on:` scalar, a flow list, `${{ matrix.K }}`,
      `${{ fromJSON(matrix.K) }}`, `${{ matrix.A || matrix.B }}`, or a local
      `uses: ./.github/workflows/X.yml`.  Matrix legs are expanded the way
      GitHub expands them (product, exclude, include).  Any other form is
      rejected, so a request this test cannot read never passes unread.
- R2  a scalar request is one of HOSTED; a list request is one of SELF_CI or
      PERF, compared element by element, case and order included.
- R3  `ubuntu-latest` is never requested; `windows-latest` only as a bare
      scalar; no request mixes a CI label with a perf label; a SELF_CI set is
      requested only by the jobs in SELF_CI_JOBS, each in every leg and each
      with exactly the set listed for it.
- R4  release-tag.yml, every workflow it calls (transitively) and every
      workflow in HOSTED_ONLY_WORKFLOWS exist and request HOSTED labels only.
- R5  a job that holds a write permission, directly or through the workflow,
      requests HOSTED labels only, and so does every workflow it calls.
- R6  in a workflow that a fork can trigger (FORK_TRIGGERS), or that such a
      workflow calls through local `uses:`, no job requests a PERF set, and
      every SELF_CI job carries the same-repository fork guard as a top-level
      `&&` term of a single-line job `if:` and is needed by a fail-closed
      collector (see collector_problem).  The guard makes a fork pull request
      that runs the workflow unmodified skip the job.  A fork runs its own copy
      of the workflow, so this guard does not stop an edited copy; that takes a
      repository or runner-group setting, such as requiring approval before
      outside contributors' workflows run.
- R7  each TSan lane (build job plus shard jobs) requests one label set.
- R8  a job whose name interpolates a matrix key does not use that key to
      select a SELF_CI or PERF request.
- R9  every problem the checker can report carries a kind, and the fixtures
      below reach every kind; one valid fixture passes; the real tree resolves
      at least MIN_RESOLVED_LEGS legs.

PENDING_2509 is the only exception to R3-R5: three release-tag jobs that #2509
moves may still request `ubuntu-latest`, and the entry fails once it is stale
or its job is gone.

Workflows are read structurally from their text; no YAML package is needed
on the platforms that run the abi suite.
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
PERF = frozenset({("self-hosted", "Linux", "X64", "perf"),
                  ("self-hosted", "Linux", "X64", "wirelog-perf"),
                  ("self-hosted", "Windows", "X64", "wirelog-perf")})
CI_LABELS = frozenset({"ubuntu-26.04-ci", "Windows-ci"})
PERF_LABELS = frozenset({"perf", "wirelog-perf"})

RELEASE_ROOT = "release-tag.yml"
HOSTED_ONLY_WORKFLOWS = frozenset({
    "fuzz-evidence.yml", "fuzz-evidence-hosted.yml", "fuzz-evidence-shard.yml",
    "perf-hosted-calibration.yml", "perf-suite-required.yml", "release-tag.yml",
    "cla-required.yml", "cache-prune.yml"})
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
LANES = (("ci-pr.yml", ("tsan-gcc-build", "tsan-gcc-shards")),
         ("ci-pr.yml", ("tsan-clang-build", "tsan-clang-shards")),
         ("ci-main.yml", ("tsan-gcc-build", "tsan-gcc-shards")),
         ("ci-main.yml", ("tsan-clang-build", "tsan-clang-shards")))
# TODO(#2509): these three release jobs move to ubuntu-26.04 in #2509.  Until
# it merges they may still request ubuntu-latest; once they request anything
# else, or are gone, the entry fails until it is removed.
PENDING_2509 = frozenset({("release-tag.yml", "release-perf"),
                          ("release-tag.yml", "downstream"),
                          ("release-tag.yml", "release-artifacts")})
PENDING_2509_LABEL = "ubuntu-latest"
# Resolved runs-on legs in the tree when this test was written, so a parser
# that stops matching jobs falls below it.  It equals that count: a change
# that removes jobs or legs must lower it in the same commit.
MIN_RESOLVED_LEGS = 135


# --- Shared with scripts/ci/test-release-hosted-runners.py ------------------
# TODO(#2509): copied verbatim from test-release-hosted-runners.py, which
# #2509 adds.  Once it is on main, move WRITE_RE, code_lines and grants_write
# into a shared module (for example scripts/ci/workflow_text.py) and import
# them from both tests.
WRITE_RE = re.compile(
    r"(?:^|[{,\s])[A-Za-z-]+:\s*['\"]?write['\"]?\s*(?:[,}]|$)"
    r"|\bwrite-all\b")


def code_lines(block: str) -> list[str]:
    lines = []
    for line in block.splitlines():
        if line.lstrip().startswith("#"):
            continue
        lines.append(re.sub(r"\s+#.*$", "", line))
    return lines


def grants_write(lines: list[str]) -> bool:
    return any(WRITE_RE.search(line) for line in lines)
# ---------------------------------------------------------------------------


# --- Reader -------------------------------------------------------------------

class Unsupported(Exception):
    """A construct this reader does not understand; always a failure."""

    def __init__(self, kind: str, message: str) -> None:
        super().__init__(message)
        self.kind = kind


class Problem(str):
    """A reported problem; `kind` names the check that produced it."""

    def __new__(cls, kind: str, text: str) -> "Problem":
        obj = super().__new__(cls, text)
        obj.kind = kind
        return obj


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
            raise Unsupported("r1.tab", f"line {no}: tab indentation")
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
            raise Unsupported("r1.key",
                              f"line {ln.no}: expected a key at column {base}")
        key, value = unquote(m.group(1)), (m.group(2) or "").strip()
        j = i + 1
        while j < len(lines) and (
                lines[j].indent > base or
                (not value and lines[j].indent == base and
                 (lines[j].text == "-" or lines[j].text.startswith("- ")))):
            j += 1
        if key in out:
            raise Unsupported("r1.dup", f"line {ln.no}: duplicate key '{key}'")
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
                raise Unsupported("r1.seq-item",
                                  f"line {ln.no}: expected a '- ' item")
            body = ln.text[1:].strip()
            items.append([Line(ln.no, base + 2, body)] if body else [])
        elif ln.indent > base and items:
            items[-1].append(ln)
        else:
            raise Unsupported("r1.seq-indent",
                              f"line {ln.no}: bad sequence indentation")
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
        raise Unsupported("r1.unbalanced", f"unbalanced flow value: {text}")
    parts.append(cur)
    return [p.strip() for p in parts]


def flow_list(value: str) -> list[str]:
    if not (value.startswith("[") and value.endswith("]")):
        raise Unsupported("r1.flow-list",
                          f"expected a one-line flow list: {value}")
    inner = value[1:-1].strip()
    if not inner:
        return []
    items = split_top(inner)
    for item in items:
        if not item or item[0] in "[{":
            raise Unsupported("r1.flow-nested",
                              f"nested or empty flow item: {value}")
    return [unquote(item) for item in items]


def matrix_value(node_value: str, children: list[Line]):
    """A matrix value: a scalar string or a list of strings."""
    if children:
        raise Unsupported("r1.matrix-nested",
                          f"nested matrix value near line {children[0].no}")
    if node_value.startswith("["):
        return tuple(flow_list(node_value))
    if node_value.startswith("{"):
        raise Unsupported("r1.matrix-mapping",
                          f"mapping matrix value: {node_value}")
    return unquote(node_value)


def matrix_entry(item: list[Line]) -> dict:
    if len(item) == 1 and item[0].text.startswith("{"):
        text = item[0].text
        if not text.endswith("}"):
            raise Unsupported("r1.flow-map-multiline",
                              f"line {item[0].no}: multi-line flow mapping")
        entry = {}
        for part in split_top(text[1:-1]):
            m = KEY_RE.match(part)
            if not m:
                raise Unsupported("r1.flow-map-entry",
                                  f"line {item[0].no}: bad flow entry '{part}'")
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
        raise Unsupported("r1.no-on", "no 'on:' key")
    if node.value:
        if node.value.startswith("["):
            return set(flow_list(node.value))
        if node.value.startswith("{"):
            raise Unsupported("r1.on-flow-map", "flow-mapping 'on:'")
        return {unquote(node.value)}
    return set(mapping(node.children))


def parse(name: str, text: str) -> Workflow:
    lines = lines_of(text)
    top = mapping(lines)
    if "jobs" not in top or top["jobs"].value:
        raise Unsupported("r1.no-jobs", "no block 'jobs:' mapping")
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
    where = f"{job.workflow}:{job.name}"
    strategy = job.keys.get("strategy")
    if strategy is None:
        return [{}]
    if strategy.value:
        raise Unsupported("r1.strategy-shape",
                          f"{where}: strategy is not a block mapping")
    node = mapping(strategy.children).get("matrix")
    if node is None:
        return [{}]
    if node.value:
        raise Unsupported("r1.matrix-expr", f"{where}: the whole matrix is an "
                          f"expression ({node.value})")
    axes, include, exclude = {}, [], []
    for key, sub in mapping(node.children).items():
        if key in ("include", "exclude"):
            if sub.value:
                raise Unsupported("r1.include-shape",
                                  f"{where}: {key} is not a block sequence")
            entries = [matrix_entry(item) for item in sequence(sub.children)]
            (include if key == "include" else exclude).extend(entries)
            continue
        if sub.value.startswith("${{"):
            raise Unsupported("r1.axis-expr",
                              f"{where}: matrix axis {key} is an expression")
        if sub.value:
            values = flow_list(sub.value)
        else:
            values = []
            for item in sequence(sub.children):
                if len(item) != 1:
                    raise Unsupported("r1.axis-nested",
                                      f"{where}: nested axis value in {key}")
                values.append(unquote(item[0].text))
        axes[key] = values
    return expand(axes, include, exclude)


def leg_name(leg: dict) -> str:
    return ", ".join(f"{k}={v}" for k, v in leg.items()) or "(no matrix)"


def as_labels(value, where: str):
    if isinstance(value, tuple):
        return value
    if value.startswith("${{"):
        raise Unsupported("r1.matrix-value-expr",
                          f"{where}: matrix value is an expression ({value})")
    return value


def resolve(job: Job) -> None:
    """Fill job.legs or job.uses; raise Unsupported for anything else."""
    where = f"{job.workflow}:{job.name}"
    runs_on, uses = job.keys.get("runs-on"), job.keys.get("uses")
    if runs_on and uses:
        raise Unsupported("r1.both", f"{where}: both runs-on and uses")
    if uses:
        target = unquote(uses.value)
        m = re.fullmatch(r"\./\.github/workflows/([A-Za-z0-9_.-]+\.ya?ml)", target)
        if not m:
            raise Unsupported("r1.remote-uses",
                              f"{where}: remote or cross-repo uses '{target}'")
        job.uses = m.group(1)
        return
    if runs_on is None:
        raise Unsupported("r1.no-runs-on", f"{where}: no runs-on")
    value = runs_on.value
    if not value:
        first = runs_on.children[0].text if runs_on.children else ""
        if first == "-" or first.startswith("- "):
            raise Unsupported("r1.runs-on-seq",
                              f"{where}: runs-on is a block sequence")
        raise Unsupported("r1.runs-on-map",
                          f"{where}: runs-on is a mapping (group/labels)")
    for leg in matrix_legs(job):
        here = f"{where} [{leg_name(leg)}]"
        if value.startswith("["):
            labels = tuple(flow_list(value))
        elif "${{" not in value:
            labels = unquote(value)
        elif m := MATRIX_RE.match(value):
            if m.group(1) not in leg:
                raise Unsupported("r1.matrix-key-missing",
                                  f"{here}: matrix.{m.group(1)} is missing")
            labels = as_labels(leg[m.group(1)], here)
        elif m := FALLBACK_RE.match(value):
            key = next((k for k in m.groups() if leg.get(k) not in (None, "")),
                       None)
            if key is None:
                raise Unsupported("r1.fallback-missing",
                                  f"{here}: matrix.{m.group(1)} and "
                                  f"matrix.{m.group(2)} are both missing")
            labels = as_labels(leg[key], here)
        elif m := FROMJSON_RE.match(value):
            raw = leg.get(m.group(1))
            if not isinstance(raw, str):
                raise Unsupported("r1.fromjson-not-string",
                                  f"{here}: matrix.{m.group(1)} is not a "
                                  f"JSON string")
            try:
                parsed = json.loads(raw)
            except json.JSONDecodeError as error:
                raise Unsupported("r1.fromjson-not-json",
                                  f"{here}: matrix.{m.group(1)} is not "
                                  f"JSON") from error
            if isinstance(parsed, str):
                labels = parsed
            elif isinstance(parsed, list) and all(isinstance(x, str) for x in parsed):
                labels = tuple(parsed)
            else:
                raise Unsupported("r1.fromjson-not-labels",
                                  f"{here}: matrix.{m.group(1)} is not a "
                                  f"label list")
        else:
            raise Unsupported("r1.expr",
                              f"{where}: unsupported runs-on expression '{value}'")
        job.legs.append((leg, labels))


def runs_on_keys(job: Job) -> set:
    node = job.keys.get("runs-on")
    return set(re.findall(r"matrix\.([A-Za-z0-9_-]+)", node.value)) if node else set()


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


def fork_guard_problem(job: Job) -> tuple[str, str] | None:
    """None when the job-level if: carries the guard; else (kind, reason)."""
    node = job.keys.get("if")
    if node is None:
        return "r6.no-if", "has no job-level if:"
    expr = single_line_expr(node)
    if expr is None:
        return "r6.multiline-if", "has a multi-line if:"
    if len(top_level(expr, "||")) > 1:
        return "r6.or", "has || at the top level of its if:"
    if FORK_GUARD not in top_level(expr, "&&"):
        return "r6.no-guard", f"lacks the top-level '&& {FORK_GUARD}' term"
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


# --- Rules --------------------------------------------------------------------

def check(texts: dict[str, str]) -> tuple[list[Problem], int]:
    """Problems with the workflows given as {file name: text}, and the number
    of runs-on legs resolved."""
    found: list[Problem] = []

    def report(kind: str, text: str) -> None:
        found.append(Problem(kind, text))

    flows: dict[str, Workflow] = {}
    for name, text in sorted(texts.items()):
        try:
            flows[name] = parse(name, text)
        except Unsupported as error:
            report(error.kind, f"R1: {name}: {error}")
    jobs = [job for flow in flows.values() for job in flow.jobs.values()]
    resolved = []
    for job in jobs:
        try:
            resolve(job)
            resolved.append(job)
        except Unsupported as error:
            report(error.kind, f"R1: {error}")
    legs = sum(len(job.legs) for job in resolved)

    def pending(workflow: str, job: str, labels) -> bool:
        return (workflow, job) in PENDING_2509 and labels == PENDING_2509_LABEL

    # R2 and R3, per leg.
    for job in resolved:
        key = (job.workflow, job.name)
        for leg, labels in job.legs:
            here = f"{job.workflow}:{job.name} [{leg_name(leg)}]"
            if pending(job.workflow, job.name, labels):
                continue
            if isinstance(labels, str):
                if labels == "ubuntu-latest":
                    report("r3.latest-scalar", f"R3: {here}: requests ubuntu-latest")
                elif labels not in HOSTED:
                    report("r2.scalar",
                           f"R2: {here}: '{labels}' is not a hosted label")
                continue
            if "ubuntu-latest" in labels:
                report("r3.latest-list", f"R3: {here}: requests ubuntu-latest "
                       f"inside a list {show(labels)}")
            if "windows-latest" in labels:
                report("r3.windows-list", f"R3: {here}: windows-latest inside "
                       f"a list {show(labels)}")
            if set(labels) & CI_LABELS and set(labels) & PERF_LABELS:
                report("r3.mix", f"R3: {here}: mixes CI and perf labels "
                       f"{show(labels)}")
            if set(labels) & HOSTED:
                report("r2.hosted-in-list", f"R2: {here}: hosted label inside "
                       f"a list {show(labels)}")
            if labels not in SELF_CI and labels not in PERF:
                report("r2.not-exact", f"R2: {here}: {show(labels)} is not an "
                       f"exact self-hosted CI or perf label set")
            if labels in SELF_CI and key not in SELF_CI_JOBS:
                report("r3.unlisted", f"R3: {here}: requests self-hosted CI "
                       f"but is not in SELF_CI_JOBS")
    for key, want in sorted(SELF_CI_JOBS.items()):
        job = flows[key[0]].jobs.get(key[1]) if key[0] in flows else None
        where = f"{key[0]}:{key[1]}"
        if job is None:
            report("r3.listed-missing", f"R3: {where}: listed in SELF_CI_JOBS "
                   f"but missing")
        elif job not in resolved:
            report("r3.listed-unresolved", f"R3: {where}: listed in "
                   f"SELF_CI_JOBS but its runs-on does not resolve")
        elif not job.legs or any(labels != want for _, labels in job.legs):
            report("r3.listed-wrong", f"R3: {where}: listed in SELF_CI_JOBS "
                   f"but does not request {show(want)} in every leg")
    for key in sorted(PENDING_2509):
        job = flows[key[0]].jobs.get(key[1]) if key[0] in flows else None
        where = f"{key[0]}:{key[1]}"
        if job is None:
            report("r3.pending-missing", f"R3: {where}: PENDING_2509 names a "
                   f"job that does not exist; remove the entry")
        elif job in resolved and not any(
                labels == PENDING_2509_LABEL for _, labels in job.legs):
            report("r3.pending-stale", f"R3: {where}: stale PENDING_2509 "
                   f"entry; remove it now that the job moved")

    # R4 and R5: hosted-only closures.
    def require_hosted(names, missing_kind, bad_kind, rule, why):
        reached, missing = closure(names, flows)
        for name in sorted(missing):
            report(missing_kind, f"{rule}: {name}: workflow not found ({why})")
        for name in sorted(reached):
            for job in flows[name].jobs.values():
                if job not in resolved:
                    continue
                for leg, labels in job.legs:
                    if not pending(name, job.name, labels) and not is_hosted(labels):
                        report(bad_kind, f"{rule}: {name}:{job.name} "
                               f"[{leg_name(leg)}]: {why} but requests "
                               f"{show(labels)}")

    require_hosted([RELEASE_ROOT, *sorted(HOSTED_ONLY_WORKFLOWS)],
                   "r4.missing", "r4.not-hosted", "R4",
                   "hosted-only (release closure or HOSTED_ONLY_WORKFLOWS)")
    for flow in flows.values():
        header_writes = grants_write(code_lines(flow.header))
        for job in flow.jobs.values():
            if not (header_writes or grants_write(code_lines(job.text))):
                continue
            why = "holds a write permission"
            if job.uses:
                require_hosted([job.uses], "r5.missing", "r5.callee-not-hosted",
                               "R5", f"called by {flow.name}:{job.name}, "
                               f"which {why}")
            elif job in resolved:
                for leg, labels in job.legs:
                    if not pending(flow.name, job.name, labels) and \
                            not is_hosted(labels):
                        report("r5.not-hosted", f"R5: {flow.name}:{job.name} "
                               f"[{leg_name(leg)}]: {why} but requests "
                               f"{show(labels)}")

    # R6: workflows a fork can trigger, and every workflow they call.
    for flow in fork_reachable(flows):
        for job in flow.jobs.values():
            if job not in resolved:
                continue
            here = f"{flow.name}:{job.name}"
            if any(labels in PERF for _, labels in job.legs):
                report("r6.perf-fork", f"R6: {here}: requests a perf runner "
                       f"in a workflow a fork can trigger or reach")
            if not any(labels in SELF_CI for _, labels in job.legs):
                continue
            guard = fork_guard_problem(job)
            if guard:
                report(guard[0], f"R6: {here}: self-hosted CI job {guard[1]}")
            reasons = []
            for other in flow.jobs.values():
                if job.name in needs_of(other) and other in resolved:
                    reasons.append(collector_problem(other, job, flow.header))
            if None not in reasons:
                report("r6.no-collector", f"R6: {here}: no fail-closed hosted "
                       f"collector ({'; '.join(reasons) or 'no job needs it'})")

    # R7: one label set per TSan lane.
    for wf, lane in LANES:
        sets = set()
        for name in lane:
            job = flows[wf].jobs.get(name) if wf in flows else None
            if not job or job not in resolved:
                report("r7.missing", f"R7: {wf}:{name}: lane job missing or "
                       f"unresolved")
                continue
            sets |= {labels for _, labels in job.legs}
        if len(sets) > 1:
            report("r7.split", f"R7: {wf}: lane {'/'.join(lane)} is split "
                   f"across {sorted(show(s) for s in sets)}")

    # R8: names must not carry the key that selects a self-hosted request.
    for job in resolved:
        named = set(re.findall(r"matrix\.([A-Za-z0-9_-]+)", job.display))
        shared = named & runs_on_keys(job)
        if shared and any(labels in SELF_CI or labels in PERF
                          for _, labels in job.legs):
            report("r8.name", f"R8: {job.workflow}:{job.name}: name "
                   f"interpolates matrix.{sorted(shared)[0]}, which selects "
                   f"a self-hosted request")
    return found, legs


def reported_kinds() -> set:
    """Every problem kind the code above this function can report."""
    source = Path(__file__).read_text(encoding="utf-8")
    code = source[:source.index("\ndef reported_kinds(")]
    return set(re.findall(r'"(r[0-9]\.[a-z0-9-]+)"', code))


# --- Fixtures -----------------------------------------------------------------

def wf(on: str, jobs: str, header: str = "permissions:\n  contents: read\n") -> str:
    return f"name: fixture\non:\n{on}{header}jobs:\n{jobs}"


PR = "  pull_request:\n"
PUSH = "  push:\n"
SIMPLE = "    runs-on: ubuntu-26.04\n    steps:\n      - run: true\n"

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
SCOPE = "  scope:\n" + SIMPLE
LANE = ("  tsan-gcc-build:\n" + SIMPLE + "  tsan-gcc-shards:\n" + SIMPLE +
        "  tsan-clang-build:\n" + SIMPLE + "  tsan-clang-shards:\n" + SIMPLE)
SANITIZER = GUARDED.replace("  shards:", "  sanitizer-gcc-shards:")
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


def valid_tree() -> dict[str, str]:
    """A small tree that satisfies every rule."""
    ci_pr = wf(PR,
               SCOPE + GUARDED.replace("  shards:", "  build-linux-clang-shards:")
               + CLANG_COLLECTOR
               + SANITIZER
               + COLLECTOR.replace("  collect:", "  collect-san:")
                          .replace("shards", "sanitizer-gcc-shards")
               + LANE)
    tree = {
        "ci-pr.yml": ci_pr,
        "ci-main.yml": wf(PUSH, LANE),
        "release-tag.yml": wf(PUSH,
            "  a:\n" + SIMPLE +
            "  release-perf:\n    runs-on: ubuntu-latest\n    steps:\n      - run: true\n"
            "  downstream:\n    runs-on: ubuntu-latest\n    steps:\n      - run: true\n"
            "  release-artifacts:\n    runs-on: ubuntu-latest\n"
            "    permissions:\n      contents: write\n    steps:\n      - run: true\n"
            "  call:\n    uses: ./.github/workflows/tier1.yml\n"),
        "tier1.yml": wf("  workflow_call:\n",
            "  tsan-linux:\n    runs-on: ${{ matrix.os }}\n    strategy:\n"
            "      matrix:\n"
            "        lane: [x64-gcc, x64-clang, arm64-gcc]\n"
            "        shard: [1, 2, 3, 4, 5, 6, 7, 8, 9, 10]\n"
            "        include:\n"
            "          - {lane: x64-gcc, os: ubuntu-26.04, cc: gcc}\n"
            "          - {lane: x64-clang, os: ubuntu-26.04, cc: clang}\n"
            "          - {lane: arm64-gcc, os: ubuntu-24.04-arm, cc: gcc}\n"
            "    steps:\n      - run: true\n"),
        "perf.yml": wf("  schedule:\n",
            "  perf:\n    name: Perf / ${{ matrix.os }}\n"
            "    runs-on: ${{ fromJSON(matrix.runner) }}\n"
            "    strategy:\n      matrix:\n        include:\n"
            "          - os: linux\n"
            "            runner: '[\"self-hosted\", \"Linux\", \"X64\", \"perf\"]'\n"
            "          - os: windows\n"
            "            runner: '[\"self-hosted\", \"Windows\", \"X64\", \"wirelog-perf\"]'\n"
            "    steps:\n      - run: true\n"
            "  build:\n    runs-on: ${{ matrix.os_runs_on || matrix.os }}\n"
            "    strategy:\n      matrix:\n        include:\n"
            "          - os: windows-latest\n          - os: macos-latest\n"
            "    steps:\n      - run: true\n"),
    }
    for name in sorted(HOSTED_ONLY_WORKFLOWS - set(tree)):
        tree[name] = wf("  workflow_dispatch:\n", "  only:\n" + SIMPLE)
    return tree


def mutate(tree: dict[str, str], name: str, old: str, new: str) -> dict[str, str]:
    text = tree[name]
    if text.count(old) != 1:
        raise AssertionError(f"fixture anchor {old!r} occurs {text.count(old)} "
                             f"times in {name}")
    out = dict(tree)
    out[name] = text.replace(old, new)
    return out


def drop(tree: dict[str, str], name: str) -> dict[str, str]:
    out = dict(tree)
    del out[name]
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
CI_MAIN_BUILD = "  tsan-gcc-build:\n    runs-on: ubuntu-26.04\n"
CI_MAIN_SELF = "  tsan-gcc-build:\n    runs-on: [self-hosted, X64, ubuntu-26.04-ci]\n"
TIER1_ARM = "          - {lane: arm64-gcc, os: ubuntu-24.04-arm, cc: gcc}\n"
PERF_WIN = '            runner: \'["self-hosted", "Windows", "X64", "wirelog-perf"]\'\n'
NO_COLLECTOR = "R6: ci-pr.yml:sanitizer-gcc-shards: no fail-closed hosted collector"
CLANG_NO_COLLECTOR = ("R6: ci-pr.yml:build-linux-clang-shards: no fail-closed "
                      "hosted collector (collect has no plain step")
CLANG_ECHO = '            echo "::error::shards concluded $SHARDS_RESULT"\n'
CALL = "  call-{0}:\n    uses: ./.github/workflows/{0}\n"

# (description, mutation, kind, expected message fragment).  A mutation is
# (file, old, new) applied with mutate(), or a callable from tree to tree.
REJECTIONS = (
    # R1: reader
    ("tab indentation", ("ci-main.yml", CI_MAIN_BUILD,
                         "  tsan-gcc-build:\n\t  runs-on: ubuntu-26.04\n"),
     "r1.tab", "R1: ci-main.yml: line 8: tab indentation"),
    ("text where a key belongs", ("ci-main.yml", CI_MAIN_BUILD,
                                  CI_MAIN_BUILD + "    just words\n"),
     "r1.key", "R1: ci-main.yml: line 9: expected a key at column 4"),
    ("duplicate key", ("ci-main.yml", CI_MAIN_BUILD,
                       CI_MAIN_BUILD + "    runs-on: ubuntu-26.04-arm\n"),
     "r1.dup", "R1: ci-main.yml: line 9: duplicate key 'runs-on'"),
    ("non-item in a sequence", ("tier1.yml", TIER1_ARM,
                                TIER1_ARM + "          cc: gcc\n"),
     "r1.seq-item", "expected a '- ' item"),
    ("bad sequence indentation", ("tier1.yml", TIER1_ARM,
                                  TIER1_ARM + "         cc: gcc\n"),
     "r1.seq-indent", "bad sequence indentation"),
    ("unbalanced flow value", ("ci-pr.yml", SAN_RUNS_ON,
                               SAN_RUNS_ON.replace("X64,", '"X64,')),
     "r1.unbalanced", "unbalanced flow value"),
    ("unclosed flow list", ("ci-pr.yml", SAN_RUNS_ON,
                            SAN_RUNS_ON.replace("ubuntu-26.04-ci]", "ubuntu-26.04-ci")),
     "r1.flow-list", "expected a one-line flow list"),
    ("nested flow list", ("ci-pr.yml", SAN_RUNS_ON,
                          SAN_RUNS_ON.replace("X64,", "[X64],")),
     "r1.flow-nested", "nested or empty flow item"),
    ("nested matrix value", ("perf.yml", "          - os: macos-latest\n",
                             "          - os: macos-latest\n"
                             "            extra:\n              k: v\n"),
     "r1.matrix-nested", "nested matrix value"),
    ("mapping matrix value", ("perf.yml", "          - os: macos-latest\n",
                              "          - os: {name: macos-latest}\n"),
     "r1.matrix-mapping", "mapping matrix value"),
    ("unclosed flow mapping", ("tier1.yml", TIER1_ARM, TIER1_ARM[:-2] + "\n"),
     "r1.flow-map-multiline", "multi-line flow mapping"),
    ("flow mapping entry without a colon", ("tier1.yml", TIER1_ARM,
                                            TIER1_ARM.replace("cc: gcc", "cc gcc")),
     "r1.flow-map-entry", "bad flow entry 'cc gcc'"),
    ("no on:", ("ci-main.yml", "on:\n  push:\n", ""),
     "r1.no-on", "R1: ci-main.yml: no 'on:' key"),
    ("flow-mapping on:", ("ci-main.yml", "on:\n  push:\n", "on: {push: {}}\n"),
     "r1.on-flow-map", "R1: ci-main.yml: flow-mapping 'on:'"),
    ("no jobs:", ("ci-main.yml", "jobs:\n", "jobz:\n"),
     "r1.no-jobs", "R1: ci-main.yml: no block 'jobs:' mapping"),
    ("scalar strategy", ("tier1.yml", "    strategy:\n      matrix:\n",
                         "    strategy: ${{ inputs.s }}\n    strategy2:\n      matrix:\n"),
     "r1.strategy-shape", "R1: tier1.yml:tsan-linux: strategy is not a block mapping"),
    ("whole-matrix fromJSON", ("perf.yml",
     "    strategy:\n      matrix:\n        include:\n          - os: linux\n",
     "    strategy:\n      matrix: ${{ fromJSON(inputs.m) }}\n"
     "      x:\n        include:\n          - os: linux\n"),
     "r1.matrix-expr", "R1: perf.yml:perf: the whole matrix is an expression"),
    ("include as an expression", ("tier1.yml", "        include:\n",
                                  "        include: ${{ fromJSON(inputs.i) }}\n"
                                  "        include2:\n"),
     "r1.include-shape", "R1: tier1.yml:tsan-linux: include is not a block sequence"),
    ("axis as an expression", ("tier1.yml",
                               "        shard: [1, 2, 3, 4, 5, 6, 7, 8, 9, 10]\n",
                               "        shard: ${{ fromJSON(inputs.shards) }}\n"),
     "r1.axis-expr", "R1: tier1.yml:tsan-linux: matrix axis shard is an expression"),
    ("nested block axis value", ("tier1.yml",
                                 "        shard: [1, 2, 3, 4, 5, 6, 7, 8, 9, 10]\n",
                                 "        shard:\n          - 1\n            x: y\n"),
     "r1.axis-nested", "R1: tier1.yml:tsan-linux: nested axis value in shard"),
    ("expression in a matrix value", ("tier1.yml", "os: ubuntu-24.04-arm,",
                                      "os: ${{ inputs.os }},"),
     "r1.matrix-value-expr", "matrix value is an expression"),
    ("runs-on and uses", ("release-tag.yml",
                          "  call:\n    uses: ./.github/workflows/tier1.yml\n",
                          "  call:\n    runs-on: ubuntu-26.04\n"
                          "    uses: ./.github/workflows/tier1.yml\n"),
     "r1.both", "R1: release-tag.yml:call: both runs-on and uses"),
    ("remote uses", ("release-tag.yml", "uses: ./.github/workflows/tier1.yml",
                     "uses: other/repo/.github/workflows/tier1.yml@v1"),
     "r1.remote-uses", "R1: release-tag.yml:call: remote or cross-repo uses"),
    ("no runs-on", ("ci-main.yml", CI_MAIN_BUILD, "  tsan-gcc-build:\n"),
     "r1.no-runs-on", "R1: ci-main.yml:tsan-gcc-build: no runs-on"),
    ("block-sequence runs-on", ("ci-main.yml", CI_MAIN_BUILD,
                                "  tsan-gcc-build:\n    runs-on:\n      - ubuntu-26.04\n"),
     "r1.runs-on-seq", "R1: ci-main.yml:tsan-gcc-build: runs-on is a block sequence"),
    ("runs-on mapping", ("ci-main.yml", CI_MAIN_BUILD,
                         "  tsan-gcc-build:\n    runs-on:\n      group: big\n"
                         "      labels: [x]\n"),
     "r1.runs-on-map", "R1: ci-main.yml:tsan-gcc-build: runs-on is a mapping"),
    ("missing plain matrix key", ("tier1.yml", TIER1_ARM,
                                  "          - {lane: arm64-gcc, cc: gcc}\n"),
     "r1.matrix-key-missing", "R1: tier1.yml:tsan-linux [lane=arm64-gcc, "
     "shard=1, cc=gcc]: matrix.os is missing"),
    ("missing fallback keys", ("perf.yml",
                               "    runs-on: ${{ matrix.os_runs_on || matrix.os }}\n",
                               "    runs-on: ${{ matrix.os_runs_on || matrix.image }}\n"),
     "r1.fallback-missing", "matrix.os_runs_on and matrix.image are both missing"),
    ("fromJSON of a list value", ("perf.yml", PERF_WIN,
                                  "            runner: [self-hosted, Windows]\n"),
     "r1.fromjson-not-string", "matrix.runner is not a JSON string"),
    ("fromJSON of invalid JSON", ("perf.yml", PERF_WIN,
                                  "            runner: '[not json'\n"),
     "r1.fromjson-not-json", "matrix.runner is not JSON"),
    ("fromJSON of a number", ("perf.yml", PERF_WIN, "            runner: '42'\n"),
     "r1.fromjson-not-labels", "matrix.runner is not a label list"),
    ("other expression", ("ci-main.yml", CI_MAIN_BUILD,
                          "  tsan-gcc-build:\n    runs-on: ${{ inputs.runner }}\n"),
     "r1.expr", "R1: ci-main.yml:tsan-gcc-build: unsupported runs-on expression"),
    # R2
    ("unknown scalar", ("ci-main.yml", CI_MAIN_BUILD,
                        "  tsan-gcc-build:\n    runs-on: ubuntu-26.04-ci\n"),
     "r2.scalar", "R2: ci-main.yml:tsan-gcc-build [(no matrix)]: "
     "'ubuntu-26.04-ci' is not a hosted label"),
    ("hosted label inside a list", ("ci-main.yml", CI_MAIN_BUILD,
                                    "  tsan-gcc-build:\n    runs-on: [ubuntu-26.04]\n"),
     "r2.hosted-in-list", "R2: ci-main.yml:tsan-gcc-build [(no matrix)]: "
     "hosted label inside a list"),
    ("lower-case x64", ("ci-pr.yml", SAN_RUNS_ON, SAN_RUNS_ON.replace("X64", "x64")),
     "r2.not-exact", "[self-hosted, x64, ubuntu-26.04-ci] is not an exact"),
    ("lower-case windows-ci", ("ci-pr.yml", SAN_RUNS_ON,
                               SAN_RUNS_ON.replace("ubuntu-26.04-ci", "windows-ci")),
     "r2.not-exact", "[self-hosted, X64, windows-ci] is not an exact"),
    ("capitalised CI label", ("ci-pr.yml", SAN_RUNS_ON,
                              SAN_RUNS_ON.replace("ubuntu-26.04-ci", "Ubuntu-26.04-ci")),
     "r2.not-exact", "[self-hosted, X64, Ubuntu-26.04-ci] is not an exact"),
    ("suffixed CI label", ("ci-pr.yml", SAN_RUNS_ON,
                           SAN_RUNS_ON.replace("ubuntu-26.04-ci", "ubuntu-26.04-ci-2")),
     "r2.not-exact", "[self-hosted, X64, ubuntu-26.04-ci-2] is not an exact"),
    # R3
    ("ubuntu-latest scalar", ("ci-main.yml", CI_MAIN_BUILD,
                              "  tsan-gcc-build:\n    runs-on: ubuntu-latest\n"),
     "r3.latest-scalar", "R3: ci-main.yml:tsan-gcc-build [(no matrix)]: "
     "requests ubuntu-latest"),
    ("ubuntu-latest through a matrix", ("tier1.yml", "os: ubuntu-26.04, cc: clang",
                                        "os: ubuntu-latest, cc: clang"),
     "r3.latest-scalar", "R3: tier1.yml:tsan-linux [lane=x64-clang, shard=1, "
     "os=ubuntu-latest, cc=clang]: requests ubuntu-latest"),
    ("ubuntu-latest inside a list", ("ci-main.yml", CI_MAIN_BUILD,
                                     "  tsan-gcc-build:\n"
                                     "    runs-on: [self-hosted, ubuntu-latest]\n"),
     "r3.latest-list", "requests ubuntu-latest inside a list"),
    ("windows-latest inside a list", ("perf.yml", '"X64", "wirelog-perf"]',
                                      '"X64", "windows-latest", "wirelog-perf"]'),
     "r3.windows-list", "R3: perf.yml:perf [os=windows, runner="),
    ("CI and perf labels mixed", ("perf.yml", '"X64", "wirelog-perf"]',
                                  '"X64", "Windows-ci", "wirelog-perf"]'),
     "r3.mix", "mixes CI and perf labels"),
    ("unlisted self-hosted CI job", ("ci-main.yml", CI_MAIN_BUILD, CI_MAIN_SELF),
     "r3.unlisted", "R3: ci-main.yml:tsan-gcc-build [(no matrix)]: requests "
     "self-hosted CI but is not in SELF_CI_JOBS"),
    ("listed job renamed", ("ci-pr.yml", "  sanitizer-gcc-shards:\n",
                            "  sanitizer-gcc-shard:\n"),
     "r3.listed-missing", "R3: ci-pr.yml:sanitizer-gcc-shards: listed in "
     "SELF_CI_JOBS but missing"),
    ("listed job unresolvable", ("ci-pr.yml", SAN_RUNS_ON,
                                 SAN_RUNS_ON.replace(
                                     "    runs-on: [self-hosted, X64, ubuntu-26.04-ci]\n",
                                     "    runs-on:\n      - self-hosted\n")),
     "r3.listed-unresolved", "R3: ci-pr.yml:sanitizer-gcc-shards: listed in "
     "SELF_CI_JOBS but its runs-on does not resolve"),
    ("listed job left hosted", ("ci-pr.yml", SAN_RUNS_ON,
                                SAN_RUNS_ON.replace(
                                    "[self-hosted, X64, ubuntu-26.04-ci]",
                                    "ubuntu-26.04")),
     "r3.listed-wrong", "R3: ci-pr.yml:sanitizer-gcc-shards: listed in "
     "SELF_CI_JOBS but does not request [self-hosted, X64, ubuntu-26.04-ci]"),
    ("listed Linux job on Windows-ci", ("ci-pr.yml", SAN_RUNS_ON,
                                        SAN_RUNS_ON.replace("ubuntu-26.04-ci",
                                                            "Windows-ci")),
     "r3.listed-wrong", "R3: ci-pr.yml:sanitizer-gcc-shards: listed in "
     "SELF_CI_JOBS but does not request [self-hosted, X64, ubuntu-26.04-ci]"),
    ("stale PENDING_2509 entry", ("release-tag.yml",
                                  "  downstream:\n    runs-on: ubuntu-latest\n",
                                  "  downstream:\n    runs-on: ubuntu-26.04\n"),
     "r3.pending-stale", "R3: release-tag.yml:downstream: stale PENDING_2509 entry"),
    ("PENDING_2509 job renamed", ("release-tag.yml", "  downstream:\n",
                                  "  downstream-matrix:\n"),
     "r3.pending-missing", "R3: release-tag.yml:downstream: PENDING_2509 names "
     "a job that does not exist"),
    # R4
    ("pending job on another label", ("release-tag.yml",
                                      "  downstream:\n    runs-on: ubuntu-latest\n",
                                      "  downstream:\n"
                                      "    runs-on: [self-hosted, X64, ubuntu-26.04-ci]\n"),
     "r4.not-hosted", "R4: release-tag.yml:downstream [(no matrix)]: hosted-only"),
    ("release job self-hosted", ("release-tag.yml", "  a:\n    runs-on: ubuntu-26.04\n",
                                 "  a:\n    runs-on: [self-hosted, Linux, X64, perf]\n"),
     "r4.not-hosted", "R4: release-tag.yml:a [(no matrix)]: hosted-only"),
    ("called workflow self-hosted", ("tier1.yml", "os: ubuntu-24.04-arm,",
                                     "os: [self-hosted, Linux, X64, perf],"),
     "r4.not-hosted", "R4: tier1.yml:tsan-linux [lane=arm64-gcc, shard=1, "
     "os=('self-hosted', 'Linux', 'X64', 'perf'), cc=gcc]: hosted-only"),
    ("hosted-only workflow missing", lambda t: drop(t, "cache-prune.yml"),
     "r4.missing", "R4: cache-prune.yml: workflow not found"),
    ("release callee missing", ("release-tag.yml",
                                "uses: ./.github/workflows/tier1.yml",
                                "uses: ./.github/workflows/tier2.yml"),
     "r4.missing", "R4: tier2.yml: workflow not found"),
    # R5
    ("job-level write on a perf runner", ("perf.yml",
                                          "  perf:\n    name: Perf / ${{ matrix.os }}\n",
                                          "  perf:\n    name: Perf / ${{ matrix.os }}\n"
                                          "    permissions:\n      issues: write\n"),
     "r5.not-hosted", "R5: perf.yml:perf [os=linux, runner="),
    ("workflow-level write on a perf runner", ("perf.yml",
                                               "permissions:\n  contents: read\njobs:",
                                               "permissions: write-all\njobs:"),
     "r5.not-hosted", "R5: perf.yml:perf [os=linux, runner="),
    ("write in a flow mapping", ("perf.yml", "permissions:\n  contents: read\njobs:",
                                 "permissions: { actions: read, contents: write }\njobs:"),
     "r5.not-hosted", "holds a write permission"),
    ("write-holding caller of a self-hosted workflow", ("ci-main.yml", CI_MAIN_BUILD,
     CI_MAIN_BUILD + "    steps:\n      - run: true\n"
     "  call-perf:\n    permissions:\n      contents: write\n"
     "    uses: ./.github/workflows/perf.yml\n"),
     "r5.callee-not-hosted", "R5: perf.yml:perf [os=linux, runner="),
    ("write-holding caller of a missing workflow", ("ci-main.yml", CI_MAIN_BUILD,
     CI_MAIN_BUILD + "    steps:\n      - run: true\n"
     "  call-gone:\n    permissions:\n      contents: write\n"
     "    uses: ./.github/workflows/gone.yml\n"),
     "r5.missing", "R5: gone.yml: workflow not found (called by "
     "ci-main.yml:call-gone"),
    # R6: perf runners and the fork guard
    ("perf runner in a pull-request workflow", ("perf.yml", "  schedule:\n",
                                               "  pull_request:\n"),
     "r6.perf-fork", "R6: perf.yml:perf: requests a perf runner in a workflow "
     "a fork can trigger or reach"),
    ("perf runner in a workflow a pull-request workflow calls",
     lambda t: dict(t, **{"ci-pr.yml": t["ci-pr.yml"] + CALL.format("perf.yml")}),
     "r6.perf-fork", "R6: perf.yml:perf: requests a perf runner in a workflow "
     "a fork can trigger or reach"),
    ("unguarded self-hosted CI job in a called workflow",
     lambda t: dict(t, **{"ci-pr.yml": t["ci-pr.yml"] + CALL.format("called.yml"),
                          "called.yml": wf("  workflow_call:\n", "  sh:\n" +
                                           SIMPLE.replace("ubuntu-26.04",
                                                          "[self-hosted, X64, "
                                                          "ubuntu-26.04-ci]"))}),
     "r6.no-if", "R6: called.yml:sh: self-hosted CI job has no job-level if:"),
    ("no fork guard", ("ci-pr.yml", "  sanitizer-gcc-shards:\n" + SHARDS_IF,
                       "  sanitizer-gcc-shards:\n"
                       "    if: ${{ needs.scope.outputs.go == 'true' }}\n"),
     "r6.no-guard", "R6: ci-pr.yml:sanitizer-gcc-shards: self-hosted CI job "
     "lacks the top-level"),
    ("no if at all", ("ci-pr.yml", "  sanitizer-gcc-shards:\n" + SHARDS_IF,
                      "  sanitizer-gcc-shards:\n"),
     "r6.no-if", "R6: ci-pr.yml:sanitizer-gcc-shards: self-hosted CI job has no "
     "job-level if:"),
    ("guard under ||", ("ci-pr.yml", "  sanitizer-gcc-shards:\n" + SHARDS_IF,
                        "  sanitizer-gcc-shards:\n"
                        "    if: ${{ needs.scope.outputs.go == 'true' || "
                        "github.event.pull_request.head.repo.full_name == "
                        "github.repository }}\n"),
     "r6.or", "R6: ci-pr.yml:sanitizer-gcc-shards: self-hosted CI job has || at "
     "the top"),
    ("guard in parentheses", ("ci-pr.yml", "  sanitizer-gcc-shards:\n" + SHARDS_IF,
                              "  sanitizer-gcc-shards:\n"
                              "    if: ${{ needs.scope.outputs.go == 'true' && "
                              "(github.actor == 'x' || "
                              "github.event.pull_request.head.repo.full_name == "
                              "github.repository) }}\n"),
     "r6.no-guard", "R6: ci-pr.yml:sanitizer-gcc-shards: self-hosted CI job "
     "lacks the top-level"),
    ("guard compares something else", ("ci-pr.yml",
                                       "  sanitizer-gcc-shards:\n" + SHARDS_IF,
                                       "  sanitizer-gcc-shards:\n" +
                                       SHARDS_IF.replace("full_name ==", "full_name !=")),
     "r6.no-guard", "R6: ci-pr.yml:sanitizer-gcc-shards: self-hosted CI job "
     "lacks the top-level"),
    ("multi-line if", ("ci-pr.yml", "  sanitizer-gcc-shards:\n" + SHARDS_IF,
                       "  sanitizer-gcc-shards:\n    if: >-\n"
                       "      needs.scope.outputs.go == 'true' &&\n"
                       "      github.event.pull_request.head.repo.full_name == "
                       "github.repository\n"),
     "r6.multiline-if", "R6: ci-pr.yml:sanitizer-gcc-shards: self-hosted CI job "
     "has a multi-line if:"),
    ("unguarded job under pull_request_review", lambda t: mutate(
        mutate(t, "ci-main.yml", CI_MAIN_BUILD, CI_MAIN_SELF),
        "ci-main.yml", "on:\n  push:\n", "on:\n  pull_request_review:\n"),
     "r6.no-if", "R6: ci-main.yml:tsan-gcc-build: self-hosted CI job has no "
     "job-level if:"),
    ("unguarded job under pull_request_review_comment", lambda t: mutate(
        mutate(t, "ci-main.yml", CI_MAIN_BUILD, CI_MAIN_SELF),
        "ci-main.yml", "on:\n  push:\n", "on:\n  pull_request_review_comment:\n"),
     "r6.no-if", "R6: ci-main.yml:tsan-gcc-build: self-hosted CI job has no "
     "job-level if:"),
    # R6: the collector must fail closed
    ("no job needs the shards", ("ci-pr.yml", SAN_COLLECT_IF,
                                 SAN_COLLECT_IF.replace(", sanitizer-gcc-shards]", "]")),
     "r6.no-collector", NO_COLLECTOR + " (no job needs it)"),
    ("collector self-hosted", ("ci-pr.yml", SAN_COLLECT_IF + "    runs-on: ubuntu-26.04\n",
                               SAN_COLLECT_IF +
                               "    runs-on: [self-hosted, X64, ubuntu-26.04-ci]\n"),
     "r6.no-collector", NO_COLLECTOR + " (collect-san does not request a hosted"),
    ("collector without always()", ("ci-pr.yml", SAN_COLLECT_IF,
                                    SAN_COLLECT_IF.replace("always() && ", "")),
     "r6.no-collector", NO_COLLECTOR + " (collect-san's if: is not always()"),
    ("collector if: always() && false", ("ci-pr.yml", SAN_COLLECT_IF,
                                         SAN_COLLECT_IF.replace("always() && ",
                                                                "always() && false && ")),
     "r6.no-collector", NO_COLLECTOR + " (collect-san's if: is not always()"),
    ("collector if: with ||", ("ci-pr.yml", SAN_COLLECT_IF,
                               SAN_COLLECT_IF.replace("== 'true' }}",
                                                      "== 'true' || true }}")),
     "r6.no-collector", NO_COLLECTOR + " (collect-san's if: is not always()"),
    ("collector without a job if:", ("ci-pr.yml", SAN_COLLECT_IF,
                                     "  collect-san:\n"
                                     "    needs: [scope, sanitizer-gcc-shards]\n"),
     "r6.no-collector", NO_COLLECTOR + " (collect-san has no single-line job if:"),
    ("collector job continue-on-error", ("ci-pr.yml", SAN_COLLECT_IF,
                                         SAN_COLLECT_IF + "    continue-on-error: true\n"),
     "r6.no-collector", NO_COLLECTOR + " (collect-san sets continue-on-error"),
    ("collector step continue-on-error", ("ci-pr.yml", SAN_STEP,
                                          SAN_STEP + "        continue-on-error: true\n"),
     "r6.no-collector", NO_COLLECTOR + " (collect-san has a step with "
     "continue-on-error"),
    ("collector compares in a step if: and echoes", ("ci-pr.yml", SAN_STEP,
     "      - if: needs.sanitizer-gcc-shards.result == 'success'\n"
     "        run: echo ok\n"),
     "r6.no-collector", NO_COLLECTOR + " (collect-san has no plain step"),
    ("collector echoes the result", ("ci-pr.yml", SAN_STEP,
                                     SAN_STEP.replace('test "$SHARDS" = success',
                                                      'echo "$SHARDS was success"')),
     "r6.no-collector", NO_COLLECTOR + " (collect-san has no plain step"),
    ("collector comparison || true", ("ci-pr.yml", SAN_STEP,
                                      SAN_STEP.replace('= success\n',
                                                       '= success || true\n')),
     "r6.no-collector", NO_COLLECTOR + " (collect-san has no plain step"),
    ("collector comparing step has its own if:", ("ci-pr.yml", SAN_STEP,
                                                  SAN_STEP.replace(
                                                      "        env:\n",
                                                      "        if: false\n        env:\n")),
     "r6.no-collector", NO_COLLECTOR + " (collect-san has no plain step"),
    ("collector reads another job's result", ("ci-pr.yml", SAN_STEP,
                                              SAN_STEP.replace(
                                                  "needs.sanitizer-gcc-shards.result",
                                                  "needs.scope.result")),
     "r6.no-collector", NO_COLLECTOR + " (collect-san has no plain step"),
    ("clang collector block without exit", ("ci-pr.yml",
                                            "            exit 1\n          fi\n",
                                            "            true\n          fi\n"),
     "r6.no-collector", "R6: ci-pr.yml:build-linux-clang-shards: no fail-closed "
     "hosted collector (collect has no plain step"),
    ("clang collector block compares with =", ("ci-pr.yml",
                                               '"$SHARDS_RESULT" != success',
                                               '"$SHARDS_RESULT" = success'),
     "r6.no-collector", "R6: ci-pr.yml:build-linux-clang-shards: no fail-closed "
     "hosted collector (collect has no plain step"),
    ("comparing step sets shell:", ("ci-pr.yml", SAN_STEP,
                                    SAN_STEP + "        shell: python\n"),
     "r6.no-collector", NO_COLLECTOR + " (collect-san has no plain step"),
    ("collector job defaults:", ("ci-pr.yml", SAN_COLLECT_IF,
                                 SAN_COLLECT_IF + "    defaults:\n      run:\n"
                                 "        shell: python\n"),
     "r6.no-collector", NO_COLLECTOR + " (collect-san or its workflow sets defaults:"),
    ("workflow defaults:", ("ci-pr.yml", "jobs:\n",
                            "defaults:\n  run:\n    shell: python\njobs:\n"),
     "r6.no-collector", NO_COLLECTOR + " (collect-san or its workflow sets defaults:"),
    ("collector gates on a different output value", ("ci-pr.yml", SAN_COLLECT_IF,
                                                     SAN_COLLECT_IF.replace(
                                                         "== 'true' }}",
                                                         "== 'never' }}")),
     "r6.no-collector", NO_COLLECTOR + " (collect-san's if: terms after always() "
     "differ from those of sanitizer-gcc-shards"),
    ("echo line then ; exit 0", ("ci-pr.yml", CLANG_ECHO,
                                 CLANG_ECHO[:-1] + "; exit 0\n"),
     "r6.no-collector", CLANG_NO_COLLECTOR),
    ("echo line then && exit 0", ("ci-pr.yml", CLANG_ECHO,
                                  CLANG_ECHO[:-1] + " && exit 0\n"),
     "r6.no-collector", CLANG_NO_COLLECTOR),
    ("command substitution inside the echo", ("ci-pr.yml", CLANG_ECHO,
                                              CLANG_ECHO.replace("$SHARDS_RESULT",
                                                                 "$(exit 0)")),
     "r6.no-collector", CLANG_NO_COLLECTOR),
    ("unreadable collector steps", ("ci-pr.yml", SAN_STEP,
                                    SAN_STEP + "      just words\n"),
     "r6.no-collector", NO_COLLECTOR + " (collect-san's steps are unreadable"),
    # R7 and R8
    ("TSan lane split", ("ci-main.yml", "  tsan-clang-shards:\n    runs-on: ubuntu-26.04\n",
                         "  tsan-clang-shards:\n    runs-on: ubuntu-26.04-arm\n"),
     "r7.split", "R7: ci-main.yml: lane tsan-clang-build/tsan-clang-shards is split"),
    ("TSan lane job missing", ("ci-main.yml", "  tsan-gcc-shards:\n",
                               "  tsan-gcc-shard:\n"),
     "r7.missing", "R7: ci-main.yml:tsan-gcc-shards: lane job missing"),
    ("name carries the self-hosted selector", ("perf.yml",
     "  perf:\n    name: Perf / ${{ matrix.os }}\n",
     "  perf:\n    name: Perf / ${{ matrix.runner }}\n"),
     "r8.name", "R8: perf.yml:perf: name interpolates matrix.runner"),
)


def apply(mutation, tree: dict[str, str]) -> dict[str, str]:
    return mutation(tree) if callable(mutation) else mutate(tree, *mutation)


class RunnerPoolPartition(unittest.TestCase):
    def test_real_tree(self) -> None:
        tree = load_tree()
        found, legs = check(tree)
        self.assertEqual(found, [])
        self.assertGreaterEqual(legs, MIN_RESOLVED_LEGS)

    def test_valid_fixture_passes(self) -> None:
        found, legs = check(valid_tree())
        self.assertEqual(found, [])
        # ci-pr 9, ci-main 4, release-tag 4 (the call is not a leg),
        # tier1 30, perf 4, one per stand-in hosted-only workflow.
        stand_ins = len(HOSTED_ONLY_WORKFLOWS - {"release-tag.yml"})
        self.assertEqual(legs, 9 + 4 + 4 + 30 + 4 + stand_ins)

    def test_each_rejection(self) -> None:
        for desc, mutation, kind, message in REJECTIONS:
            with self.subTest(desc):
                found, _ = check(apply(mutation, valid_tree()))
                self.assertTrue(any(p.kind == kind and message in p for p in found),
                                f"{desc}: expected {kind} {message!r} in "
                                f"{[(p.kind, str(p)) for p in found]}")

    def test_every_kind_has_a_rejection_fixture(self) -> None:
        kinds = reported_kinds()
        self.assertGreater(len(kinds), 50)
        self.assertEqual(sorted(kinds - {k for _, _, k, _ in REJECTIONS}), [])
        self.assertEqual(sorted({k for _, _, k, _ in REJECTIONS} - kinds), [])

    def test_tier1_shape_expands_to_thirty_legs(self) -> None:
        job = parse("tier1.yml", valid_tree()["tier1.yml"]).jobs["tsan-linux"]
        resolve(job)
        self.assertEqual(len(job.legs), 30)
        self.assertEqual(sorted({l for _, l in job.legs}),
                         ["ubuntu-24.04-arm", "ubuntu-26.04"])
        self.assertEqual(sum(1 for leg, _ in job.legs
                             if leg["lane"] == "arm64-gcc"), 10)

    def test_exclude_drops_the_matching_legs(self) -> None:
        text = valid_tree()["tier1.yml"].replace(
            "        include:\n",
            "        exclude:\n          - lane: arm64-gcc\n            shard: 3\n"
            "          - {lane: x64-gcc}\n        include:\n", 1)
        job = parse("tier1.yml", text).jobs["tsan-linux"]
        resolve(job)
        self.assertEqual(len(job.legs), 20)
        self.assertFalse(any(leg["lane"] == "x64-gcc" and "shard" in leg
                             for leg, _ in job.legs))
        self.assertNotIn(("arm64-gcc", "3"),
                         {(leg["lane"], leg.get("shard")) for leg, _ in job.legs})
        # The x64-gcc include no longer matches an original leg, so GitHub
        # appends it as a leg of its own.
        self.assertEqual(sum(1 for leg, _ in job.legs if "shard" not in leg), 1)

    def test_include_keeps_original_axis_values(self) -> None:
        legs = expand({"os": ["a", "b"]},
                      [{"color": "green"}, {"os": "a", "color": "pink"},
                       {"os": "c"}, {"os": "c", "color": "blue"}], [])
        self.assertEqual(legs, [{"os": "a", "color": "pink"},
                                {"os": "b", "color": "green"},
                                {"os": "c"}, {"os": "c", "color": "blue"}])

    def test_comments_do_not_supply_labels(self) -> None:
        tree = mutate(valid_tree(), "ci-main.yml", CI_MAIN_BUILD,
                      "  tsan-gcc-build:\n    # runs-on: ubuntu-26.04\n")
        found, _ = check(tree)
        self.assertIn("R1: ci-main.yml:tsan-gcc-build: no runs-on", found)


if __name__ == "__main__":
    sys.exit(unittest.main())
