"""Bind successful JOIN histories to the checked revision and the native fixtures."""

import hashlib
import json
import os
import runpy
import subprocess
import sys
import tempfile
from pathlib import Path

HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[1]
PROVIDERS = runpy.run_path(str(HERE / "check-k3-providers.py"))


def digest(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def revision(build):
    def git(*args):
        return subprocess.check_output(
            ["git", *args], cwd=ROOT, encoding="utf-8"
        ).strip()

    if git("status", "--porcelain", "--untracked-files=all"):
        raise ValueError("route evidence requires a clean checkout")
    info = build / "meson-info"
    paths = json.loads((info / "meson-info.json").read_text(encoding="utf-8"))[
        "directories"
    ]
    if (
        Path(paths["source"]).resolve() != ROOT
        or Path(paths["build"]).resolve() != build
    ):
        raise ValueError("foreign build tree")
    provider = PROVIDERS["provider"](build)
    if provider[:2] != ("linux", "clang") or provider[2] not in (
        "thread_c11.c",
        "thread_posix.c",
    ):
        raise ValueError("unsupported history provider")
    compiler = json.loads((info / "intro-compilers.json").read_text(encoding="utf-8"))[
        "host"
    ]["c"]
    return {
        "commit": git("rev-parse", "HEAD"),
        "tree": git("rev-parse", "HEAD^{tree}"),
        "provider": provider,
        "compiler": compiler["version"],
        "commands": digest(build / "compile_commands.json"),
        "archive": digest(build / "libwirelog.a"),
    }


def separate(trace):
    """Extract by position. Never match an occurrence just by the API name."""
    lines = trace.splitlines()
    if len(lines) != 220:
        raise ValueError("incomplete span evidence")
    blocks = [lines[i : i + 10] for i in range(0, 220, 10)]
    return blocks, "".join(line + "\n" for block in blocks for line in block[1:])


def endpoint(fields, serial):
    site, issuer, key, generation, occurrence = fields
    identity = list(map(int, (key, generation, occurrence)))
    if site in ("entry", "return"):
        if issuer != "-" or any(identity):
            raise ValueError("invented endpoint")
    elif issuer == "-" or min(identity) <= 0 or identity[-1] > serial:
        raise ValueError("unknown span owner")
    return {
        "site": site,
        "issuer": issuer,
        "key": identity[0],
        "generation": identity[1],
        "serial": identity[2],
    }


def join(block, actor):
    span, upper, call, payer, _live, bound, _mix1, _mix2, book, floor = (
        line.split() for line in block
    )
    tag, api, *data = span
    alias = {"create": "create_with_options", "close": "try_destroy"}
    if (
        tag != "SPAN"
        or api != "wl_session_" + alias.get(actor["api"], actor["api"])
        or api != call[1]
        or int(call[3]) != actor["turns"]
        or len(data) != 18
    ):
        raise ValueError("mispaired public call")
    peak, position, same, changed, outer, *wide = map(int, data[:8])
    labels = [
        "SPAN",
        "UPPER",
        "CALL",
        "PAYER",
        "LIVE",
        "BOUND",
        "MIX",
        "MIX",
        "BOOK",
        "EXPANDED",
    ]
    if any(line.split()[:2] != [label, api] for line, label in zip(block, labels)):
        raise ValueError("wrong route record")
    serial = int(book[2])
    if serial != int(_live[2]) or serial < int(payer[2]):
        raise ValueError("stale occurrence serial")
    start = endpoint(data[8:13], serial)
    end = endpoint(data[13:], serial)
    spans, work, padding, maximum, unresolved, owners, gross = map(int, upper[2:])
    counts = [same, changed, outer]
    peak_class = 2 if position in (1, spans) else int(start["serial"] != end["serial"])
    if peak_class == 0 and any(
        start[k] != end[k] for k in ("issuer", "key", "generation")
    ):
        raise ValueError("occurrence identity changed")
    if (
        not 1 <= position <= spans
        or peak != maximum
        or not counts[peak_class]
        or (peak > 256 and not wide[peak_class])
        or (peak <= 256 and unresolved)
        or sum(counts) != spans
        or outer != min(spans, 2)
        or sum(wide) != unresolved
        or any(not 0 <= n <= c for n, c in zip(wide, counts))
        or (start["site"] == "entry") != (position == 1)
        or (end["site"] == "return") != (position == spans)
        or start["site"] == "return"
        or end["site"] == "entry"
    ):
        raise ValueError("inconsistent linked span")
    payments = {}
    for name, i in zip(("original", "bank", "private"), (3, 8, 13)):
        closed, empty, stores, paid, reported = map(int, book[i : i + 5])
        if (
            paid != reported
            or not 0 <= empty <= closed
            or not 0 <= closed - empty <= stores <= paid
            or (closed == empty) != (stores == 0)
            or bool(stores) != bool(paid)
        ):
            raise ValueError("unreconciled positive work")
        payments[name] = {
            "closed": closed,
            "empty": empty,
            "stores": stores,
            "paid": paid,
        }
    return dict(
        **actor,
        result=int(call[2]),
        payments=payments,
        births=int(payer[2]),
        unary_ack=int(bound[13]) == 7,
        delta=int(bound[14]),
        floor_peak=int(floor[7]),
        lower_excess=int(floor[5]),
        serial=serial,
        spans=spans,
        work=work,
        replay=padding,
        peak=peak,
        unresolved=unresolved,
        gross_intervals=owners,
        gross_peak=gross,
        peak_span={"position": position, "start": start, "end": end},
        classes=dict(zip(("same", "changed", "outer"), zip(counts, wide))),
        raw=block,
    )


def prepared_windows(build, env):
    paths = []
    for route in ("default", "recursive", "observed", "snapshot"):
        cmd = [
            build / "tests/test_evaluation_join_prepared_auto",
            "--prepared-init-" + route,
        ]
        if route == "recursive":
            cmd.append("paths")
        text = subprocess.check_output(cmd, env=env, encoding="utf-8")
        paths.extend(PROVIDERS["check_paths"](route, text))
    return paths


def write(path, build, stamp, histories, rotations, binaries, env):
    """Emit evidence only after the success, corruption and fault checks ran."""
    if path.is_relative_to(ROOT):
        raise ValueError("keep SHA-bound evidence outside the checkout")
    checks = {}
    for name in ("issuers", "call-bounds"):
        checks[name] = subprocess.check_output(
            [sys.executable, HERE / f"check-k3-{name}.py", build], encoding="utf-8"
        ).strip()
    actors = PROVIDERS["actor_histories"](build, env, [])
    routes = [
        join(block, actor)
        for block, actor in zip(histories, actors["routes"], strict=True)
    ]
    windows = prepared_windows(build, env)
    if (
        len(routes) != 44
        or sum(r["unary_ack"] for r in routes) != 6
        or len(windows) != 132
        or revision(build) != stamp
    ):
        raise ValueError("incomplete or stale route evidence")
    for offset in (0, 22):
        prior = 0
        for row in routes[offset : offset + 22]:
            prior += row["births"]
            if prior != row["serial"]:
                raise ValueError("nonconsecutive occurrence history")
    unresolved = sum(r["unresolved"] for r in routes)
    report = dict(
        schema=1,
        **stamp,
        quantum=256,
        qualified=False,
        checks=checks,
        executables={p.name: digest(p) for p in binaries},
        actor_fixtures=actors["fixtures"],
        routes=routes,
        rotations=rotations,
        retained_windows=windows,
        unresolved=unresolved,
        outstanding=[
            *(["scalar upper above quantum"] if unresolved else []),
            "authorized ownership",
            "whole-path carry",
            "opaque boundaries",
            "native Windows execution and ABI attribution",
        ],
    )
    with tempfile.TemporaryDirectory(dir=path.parent) as tmp:
        out = Path(tmp) / "routes.json"
        out.write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")
        os.replace(out, path)


def verify_windows(directory, revision, tree):
    """Recompute the Windows evidence using the linked production map and dump."""
    for provider in ("thread_c11", "thread_msvc"):
        root = directory / provider
        data = json.loads((root / "manifest.json").read_text(encoding="utf-8"))
        if (
            data.get("revision") != revision
            or data.get("tree") != tree
            or data["provider"] != ["windows", "msvc", provider + ".c"]
            or data.get("qualified") is not False
        ):
            raise ValueError("stale Windows evidence")
        symbols = (root / "wirelog.map").read_bytes()
        with (root / "disasm.txt").open("rb") as code:
            if PROVIDERS["linked_addresses"](symbols, code) != data["addresses"]:
                raise ValueError("changed Windows addresses")
        with (root / "disasm.txt").open("rb") as code:
            transfers = PROVIDERS["linked_actors"](symbols, code, provider + ".c")
        replay = data["native_actor_replay"]
        if transfers != data["actor_transfers"] or len(replay["records"]) != 2:
            raise ValueError("changed Windows transfers")
        rows = []
        for batch, (output, trace) in enumerate(replay["records"]):
            rows.extend(PROVIDERS["actor_rows"](output, trace, bool(batch), transfers))
        if rows != replay["routes"]:
            raise ValueError("changed actor execution counts")
        windows = data["retained_windows"]
        checked = []
        for route in ("default", "recursive", "observed", "snapshot"):
            text = "\n".join(
                " ".join(["K3PATH", w["case"], str(w["turn"]), *w["payments"]])
                for w in windows
                if w["route"] == route
            )
            checked.extend(PROVIDERS["check_paths"](route, text))
        if windows != checked:
            raise ValueError("changed Windows carry")
        print(
            provider,
            data["compiler"],
            len(rows),
            "routes,",
            len(windows),
            "windows,",
            sum(r["reads_bytes"] for r in rows),
            "read bytes,",
            sum(r["writes_bytes"] for r in rows),
            "write bytes",
        )


if __name__ == "__main__":
    import argparse

    parser = argparse.ArgumentParser(
        description="Check a downloaded k3-msvc artifact against HEAD"
    )
    parser.add_argument("directory", type=Path)
    parser.add_argument(
        "tested_revision", help="the locally fetched Actions checkout commit"
    )
    args = parser.parse_args()

    def resolve(ref):
        return subprocess.check_output(
            ["git", "rev-parse", "--verify", "--end-of-options", ref],
            cwd=ROOT,
            encoding="utf-8",
        ).strip()

    tested = resolve(args.tested_revision + "^{commit}")
    if resolve(tested + "^{tree}") != resolve("HEAD^{tree}") or (
        tested != resolve("HEAD") and resolve(tested + "^2") != resolve("HEAD")
    ):
        raise ValueError("Windows run is not for this implementation")
    verify_windows(args.directory, tested, resolve("HEAD^{tree}"))
