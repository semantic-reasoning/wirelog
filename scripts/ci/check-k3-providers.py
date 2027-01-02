"""Run and verify the public JOIN regressions on each actual mutex/atomic provider."""

import argparse
import hashlib
import json
import os
import re
import runpy
import shutil
import subprocess
import tempfile
from pathlib import Path

check_paths = runpy.run_path(str(Path(__file__).with_name("check-k3-receipts.py")))["check_paths"]

SELECTORS = [
    "root", "root-sticky", "root-sticky-cancel", "root-sticky-ended",
    "root-sticky-successor", "root-recovery", "root-recovery-work", "root-recovery-loan",
    "original-pin-step", "original-pin-snapshot",
    "native-race-cancel-step", "native-race-cancel-snapshot",
    "native-race-tail-step", "native-race-tail-snapshot",
    "native-race-step", "native-race-snapshot", "native-initial-step", "native-initial-snapshot",
    "native-initial-alloc-step", "native-initial-mutex-snapshot",
    "live-alloc-step-advance", "live-mutex-snapshot-ack",
    "root-ack-stop-early", "root-ack-stop-out", "root-ack-stop-max", "root-ack-stop-in", "root-ack-stop-roll",
    "root-ack-stop-refusal",
    "root-ack-stop-refusal-in",
    "root-ack-stop-refusal-late",
    "root-ack-stop-refusal-tls",
    "root-ack-stop-refusal-entry",
    "request-copy-step", "request-copy-snapshot", "request-rebegin-step", "request-rebegin-snapshot",
    "live-alloc-reserve-step-status", "live-alloc-reserve-snapshot-status",
    "live-ids-reserve-step-status", "live-ids-reserve-snapshot-status",
    "live-ids-reserve-tail-cancel-step-status", "live-ids-reserve-tail-work-snapshot-status",
    "fusion-root-1-step", "fusion-root-2-snapshot", "fusion-root-4-step", "fusion-root-4-snapshot",
    "fusion-root-4-raw", "fusion-root-4-parallel", "fusion-root-4-flat",
    "fusion-root-5-step", "fusion-root-6-snapshot", "live-ids-fusion4-reserve-step-status",
    "live-ids-fusion4-reserve-snapshot-status", "fusion-root-4-flat-step",
    "fusion-root-4-flat-ids-ack-step", "fusion-root-4-flat-ids-native-status-snapshot",
    "fusion-root-1-ids-status-step", "fusion-root-1-ids-native-ack-snapshot",
    "fusion-root-1-ids-max-proof-status-step", "fusion-root-1-ids-max-proof-native-ack-snapshot",
    "fusion-root-4-flat-ids-max-proof-ack-step", "fusion-root-4-flat-ids-max-proof-native-status-snapshot",
] + [
    f"{boundary}-{route}"
    for boundary in ("parked-limit-half", "parked-limit-high", "parked-limit-max",
                     "live-ids-parked", "live-alloc-parked", "live-alloc-parked-ack", "live-ids-reserve-depleted",
                     "live-ids-reserve-depleted-repeat", "live-ids-reserve-depleted-short", "live-ids-reserve-depleted-exact")
    for route in ("step", "snapshot")
] + [
    f"live-{fault}-{route}-{action}"
    for fault in ("ids", "stop", "ids-roll", "stop-roll")
    for route in ("step", "snapshot")
    for action in ("advance", "status", "ack")
]
# Keep the recursive payment windows in their original order, independent
# of parallel test completion and of which Meson log holds each group.
RECURSIVE = "evaluation_join_prepared_init_recursive"
SCALAR = "evaluation_join_scalar_recovery"
RECURSIVE_GROUPS = {
    "paths": {"K3PATH"},
    "payments": {"ACK", "CLAIM", "PAID"},
    "stages": set(),
    "refusals": {"MAIN"},
}
SCALAR_GROUPS = ("birth", "fresh", "unary", "preframe")
GROUPS = {
    **{f"{RECURSIVE}_{part}": ("recursive", part) for part in RECURSIVE_GROUPS},
    **{f"{SCALAR}_{part}": ("scalar", part) for part in SCALAR_GROUPS},
}

TESTS = [f"evaluation_materialized_selectors_{mode}" for mode in SELECTORS] + [
    "evaluation_source_bank", "evaluation_source_finance", "session_source_unstarted",
    "recursive_extrema_types", "recursive_extrema_types_float",
    "recursive_extrema_types_symbol", "recursive_extrema_types_mixed",
    "recursive_extrema_retry", "recursive_extrema_retry_work",
    "recursive_extrema_batch",
    "recursive_extrema_created_owner", "recursive_extrema_signed_retry",
    "recursive_extrema_memory_retry", "recursive_extrema_retire_work",
    "generated_reduce_domains", "generated_reduce_domains_int32",
    "generated_reduce_domains_uint32", "generated_reduce_domains_uint64",
    "generated_reduce_domains_bool", "generated_reduce_domains_float",
    "generated_reduce_domains_symbol", "recursive_extrema_observation",
    "recursive_extrema_singleton_retry",
    "recursive_extrema_cap_retry", "recursive_extrema_strict_retry",
    "evaluation_join_inline_streamed_observed_kind2_strict0",
    "evaluation_join_inline_streamed_snapshot_kind2_strict1",
    "evaluation_join_inline_prepared_plain_kind0",
    "evaluation_join_inline_prepared_plain_kind1",
    "evaluation_join_inline_prepared_snapshot_kind0",
    "evaluation_join_inline_prepared_snapshot_kind1",
    "session_frontier_parent_plain", "session_frontier_parent_join_finance",
    "session_frontier_parent_snapshot_finance",
    "evaluation_source_fresh_birth_exhaustion",
    "evaluation_prepared_lifecycle",
    "evaluation_join_prepared_init_default",
    "evaluation_join_prepared_init_observed",
    "evaluation_join_prepared_init_snapshot",
    "evaluation_join_prepared_parent_parked",
    "evaluation_join_acceptance_running-growth", "evaluation_join_hosts_funding",
    "evaluation_join_probes_recursive-prefilter",
    "evaluation_join_probes_recursive-prefilter-flat",
    "evaluation_join_probes_funded-probe",
    "evaluation_join_probes_funding",
    "evaluation_join_cache_scalar_plain", "evaluation_join_cache_scalar_observed",
    "evaluation_join_cache_scalar_snapshot",
    "evaluation_materialized_body_observed_batch-finance-exhaust-create-recovery-body",
    "evaluation_materialized_body_observed_batch-finance-exhaust-create-recovery-spare",
    "evaluation_materialized_body_observed_batch-finance-exhaust-create-failure-spare",
    "evaluation_materialized_body_observed_batch-finance-exhaust-create",
    "evaluation_materialized_body_observed_batch-finance-exhaust-create-native-first",
    "evaluation_materialized_body_observed_batch-finance-exhaust-create-native-second",
] + [
    f"{name}_{shard}" for name in ("recursive_extrema_retry", "recursive_extrema_retry_work")
    for shard in range(1, 3)
] + [
    f"recursive_extrema_retire_work_{shard}" for shard in range(1, 12)
] + [
    f"evaluation_join_cache_scalar_{route}_finance-birth"
    for route in ("plain", "observed", "snapshot")
] + [
    f"evaluation_join_permanent_{route}_{site}"
    for route in ("cold", "plain", "observed", "snapshot")
    for site in (
        "first", "status", "ack", "native-first", "native-status", "native-ack",
        "proof-cancel-native-first", "proof-cancel-native-status", "proof-cancel-native-ack",
    )
] + [
    f"evaluation_join_parent_stop_{route}_{site}"
    for route in ("cold", "plain", "observed", "snapshot")
    for site in (
        "first", "status", "ack", "roll-first", "roll-status", "roll-ack",
        "birth-first", "birth-status", "birth-ack",
        "birth-work-first", "birth-work-status", "birth-work-ack",
        "ended-first", "ended-status", "ended-ack",
        "out-first", "out-status", "out-terminal", "out-ack", "out-roll-ack", "out-work-ack",
        "out-roll-status", "out-work-status", "out-roll-terminal", "out-work-terminal",
    )
] + [
    f"evaluation_join_parent_index_{site}"
    for site in ("begin", "entry", "op", "join", "extent", "work-op", "roll-join")
] + [
    f"evaluation_recursive_join_finance_{width}_{site}"
    for width in ("one", "two")
    for site in ("alloc", "status", "ack", "native-status", "native-ack")
] + [
    f"evaluation_recursive_join_parent_{width}_{site}"
    for width in ("one", "two")
    for site in (
        "first", "roll-first", "status", "roll-status", "late-status", "ack",
        "roll-ack", "late-ack", "inner-roll-status", "ended-first", "ended-status",
        "late-ended-status", "ended-ack", "late-ended-ack", "inner-ended-status",
        "out-first", "out-status", "out-terminal", "out-ack", "out-roll-ack", "out-roll-terminal",
    )
] + [
    "evaluation_join_prepared_auto_domains",
    "evaluation_materialized_body_configured_source_cancel",
    "evaluation_materialized_body_configured_source_work",
    "evaluation_materialized_body_inline_middle_plain_strict",
    *GROUPS,
    "evaluation_recursive_scalar_named_fusion",
]


def provider(builddir):
    info = builddir / "meson-info"

    def read(kind):
        return json.loads((info / f"intro-{kind}.json").read_text(encoding="utf-8"))

    compiler = read("compilers")["host"]["c"]["id"]
    system = read("machines")["host"]["system"]
    targets = read("targets")

    def compiled_sources(name):
        library = next(target for target in targets if target["name"] == name)
        return {Path(source).name for group in library["target_sources"]
                if group.get("language") == "c" for source in group["sources"]}

    sources = compiled_sources("testlib_prod")
    mutex_sources = {"thread_c11.c", "thread_posix.c", "thread_msvc.c"}
    threads = sources & mutex_sources
    if len(threads) != 1 or "evaluation_control.c" not in sources:
        raise SystemExit(f"{builddir}: ambiguous test library providers {sorted(threads)}")
    # Prepared and recursive fixtures extract the same mutex object. Their
    # private archive recompiles the control implementation with memory hooks.
    hooked = compiled_sources("testlib_prod_memory_hooks")
    if "evaluation_control.c" not in hooked or hooked & mutex_sources:
        raise SystemExit(f"{builddir}: unexpected memory-hook providers {sorted(hooked)}")
    return system, compiler, threads.pop()


def batch_history(name, stdout):
    route, kind = name.removeprefix("evaluation_join_inline_prepared_").split("_kind")
    # Three healthy stages in each of nine histories. Left insertion
    # adds one batch per history. Eight stopped calls reach admission,
    # four reach CLEAR and two publish privately before stopping.
    healthy = 9 * (3 + int(kind))
    expected = (f"AUTO {route} kind{kind} begin {healthy + 8} paid {healthy + 4} "
                f"commit {healthy + 2} denied 2")
    if [row for row in stdout.splitlines() if row.startswith("AUTO ")] != [expected]:
        raise SystemExit(f"{name}: missing or inconsistent production batch history")
    return expected


def prepared_profile(actual, stdout, sessions=None):
    """Reconcile physical layout with the two independently paid BEGIN histories."""
    lines = [line for line in stdout.splitlines() if line.startswith("prepared ")]
    if len(lines) != 3:
        raise SystemExit(f"{actual}: missing or duplicate prepared lifecycle evidence")
    layout = re.fullmatch(
        r"prepared owner (\d+) B \((\d+) steps\), work (\d+) B \((\d+) steps\), owner thread id (\d+) B",
        lines[0])
    if not layout:
        raise SystemExit(f"{actual}: malformed prepared layout")
    owner, steps, work, work_steps, actor = map(int, layout.groups())
    if not 0 < work <= owner or not actor or steps != (owner + 63) // 64 or work_steps != (work + 63) // 64:
        raise SystemExit(f"{actual}: inconsistent prepared layout")
    system, _, threads = actual
    if system == "windows":
        # Native Windows stores a DWORD even though the thread handle is larger.
        # The hosted x64 MSVC C11 build passes the complete thrd_t by value.
        expected = 16 if threads == "thread_c11.c" else 4
        if actor != expected:
            raise SystemExit(f"{actual}: unexpected prepared actor size {actor}")
    # CAPTURE, ADMIT, one action per clear, three RESTOREs and PUBLISH.
    # This is support consumed over distinct attempts, never a packet upper.
    turns = steps + 6
    for route, line in zip(("unary", "JOIN"), lines[1:]):
        if line != f"prepared {route} turns {turns} support {turns * 256} original 256":
            raise SystemExit(f"{actual}: inconsistent prepared {route} receipts")
    # The calibrated prefix is local to each host shape. Only the change
    # on the final COMMIT is a primitive tariff, independent of the ABI.
    batch = [line for line in stdout.splitlines() if line.startswith("BATCH ")]
    if len(batch) != 6:
        raise SystemExit(f"{actual}: missing or duplicate batch COMMIT evidence")
    prefixes = []
    for index, line in enumerate(batch):
        paid, mode = divmod(index, 3)
        match = re.fullmatch(
            rf"BATCH {mode} delta {int(mode == 0)} stops 19 before (\d+) after (\d+)", line)
        if not match:
            raise SystemExit(f"{actual}: inconsistent batch BEGIN history")
        before, after = map(int, match.groups())
        if not before or after != before + paid or (paid and before != prefixes[mode]):
            raise SystemExit(f"{actual}: inconsistent batch COMMIT debit")
        if not paid:
            prefixes.append(before)
    # A failed admission still samples its support once. Each successful
    # pair observes all six groups on both the paid turn and its replay.
    registrations = [line for line in stdout.splitlines() if line.startswith("REGISTER ")]
    expected = []
    for stage in range(7):
        for mode, before in enumerate(prefixes):
            expected.append(
                f"REGISTER {mode} stop {stage or 1} samples {12 if stage else 1} "
                f"before {before} after {before + int(stage != 0)}")
    if registrations != expected:
        raise SystemExit(f"{actual}: inconsistent batch registration histories")
    summary = f"{lines[0]}, unary and JOIN each {turns} supports ({turns * 256} total), Original 256"
    summary += ", batch BEGIN 114 stops, COMMIT 0/1 on three shapes, 39 stopped registration grants"
    if sessions is not None:
        for route in ("default", "recursive", "observed", "snapshot"):
            name = "evaluation_join_prepared_init_" + route
            summary += ", " + session_profile(route, steps, sessions.get(name, ""))
            check_paths(route, sessions.get(name, ""))
        summary += ", 132 retained payment windows"
    return summary


def session_profile(route, steps, stdout):
    """Reconcile each history with the same binary layout as the component fixture."""
    rows = {}
    paid_rows = {}
    for line in stdout.splitlines():
        if line.startswith("PAID "):
            match = re.fullmatch(
                rf"PAID {route} (ok|abort) cut ([1-9]) settled ([0-9]+) debit ([0-9]+) "
                r"samples ([0-9]+) stops ([0-9]+) cancelled ([0-9]+) lost ([0-9]+)", line)
            if not match:
                raise SystemExit(f"{route}: malformed PAID history")
            case, cut, *metrics = match.groups()
            key = case, int(cut)
            if key in paid_rows:
                raise SystemExit(f"{route}: duplicate PAID history")
            paid_rows[key] = tuple(map(int, metrics))
            continue
        if not line.startswith("MAIN "):
            continue
        match = re.fullmatch(
            rf"MAIN {route} (short|open) (ok|abort) constructions ([0-9]+) "
            r"offers ([0-9]+) settled ([0-9]+) debit ([0-9]+) retained ([0-9]+) "
            r"deferred ([0-9]+) admit ([0-9]+) clear ([0-9]+) cancel ([0-9]+) launch ([0-9]+) "
            r"issued ([0-9]+) bank ([0-9]+) finished ([0-9]+) empty ([0-9]+) "
            r"paid ([0-9]+) reported ([0-9]+)",
            line)
        if not match:
            raise SystemExit(f"{route}: malformed MAIN history")
        mode, outcome, *values = match.groups()
        if (mode, outcome) in rows:
            raise SystemExit(f"{route}: duplicate MAIN history")
        (count, offers, settled, debit, retained, deferred, admit, clear, cancel, launch,
         issued, bank, finished, empty, paid, reported) = map(int, values)
        # The window also includes creation, retry, successors and CLOSE.
        # MAIN offers are non-BANK generations. Every retained offer cost zero.
        if (issued != finished or bank == 0 or issued <= bank + offers
                or empty < retained or issued - empty <= settled
                or paid != reported or paid <= debit or max(issued, paid) >= 2**64):
            raise SystemExit(f"{route}: inconsistent issuer receipts for {mode} {outcome}")
        if outcome == "ok":
            if count < 2:
                raise SystemExit(f"{route}: missing repeated construction")
            actions = count * (steps + 6)
            phases = (count, count * steps, 0, 0)
        else:
            # CAPTURE, ADMIT, all but the last CLEAR, full CANCEL and launch consume.
            if count != 1:
                raise SystemExit(f"{route}: unexpected cancelled construction")
            actions = 2 * steps + 2
            phases = (1, steps - 1, steps, 1)
        if ((admit, clear, cancel, launch) != phases or settled != actions
                or debit != 256 * actions or retained != 3 * actions
                or offers != retained + actions or deferred != 2 * actions):
            raise SystemExit(f"{route}: inconsistent MAIN history for {mode} {outcome}")
        rows[mode, outcome] = debit, issued, bank, empty, paid
    if len(rows) != 4 or any(rows["short", case] != rows["open", case] for case in ("ok", "abort")):
        raise SystemExit(f"{route}: missing or divergent MAIN histories")
    ok, abort = rows["open", "ok"], rows["open", "abort"]
    # Each completed construction has two additional paid CLAIM turns.
    # Lost launch and FINISH claims happen outside these MAIN debits.
    constructions = ok[0] // (256 * (steps + 6))
    turns = constructions * (steps + 8)
    claim = (f"CLAIM {route} launch 2 finish 2 completed {constructions} "
             f"lost {6 * constructions} settled {turns} debit {256 * turns} "
             f"retained {turns} deferred {2 * turns}")
    if [line for line in stdout.splitlines() if line.startswith("CLAIM ")] != [claim]:
        raise SystemExit(f"{route}: missing or inconsistent CLAIM history")
    # Each paid turn has two stale ACKs followed by one discharge. The
    # first turn, each publication and the cancelled launch also reject
    # 23 live samples and one final observation. A refused MAIN has no ACK.
    acks = [line for line in stdout.splitlines() if line.startswith("ACK ")]
    if len(acks) != turns + 8:
        raise SystemExit(f"{route}: missing or duplicate ACK histories")
    cursor = 0
    for case, count in (("ok", turns), ("retry", 4), ("close", 4)):
        generation = 0
        for ordinal in range(1, count + 1):
            terminal = ordinal % (steps + 8) == 0 if case == "ok" else ordinal == 4
            kind = ("P" if case == "ok" else "L") if terminal else "A"
            generation += 3 + (24 if ordinal == 1 or terminal else 0)
            expected = f"ACK {route} {case} {ordinal} {kind} generation {generation}"
            if acks[cursor] != expected:
                raise SystemExit(f"{route}: inconsistent ACK history for {case} turn {ordinal}")
            cursor += 1
    # Reconstruct the distribution from independent MAIN histories.
    # ADMIT loses two claims before succeeding. Only the final acquired
    # CANCEL releases the reference. The ninth ordinal must miss every turn.
    for case, debit in (("ok", ok[0]), ("abort", abort[0])):
        actions = debit // 256
        admits = actions // (steps + 6) if case == "ok" else 1
        releases = int(case == "abort")
        counts = {5: actions - admits - releases, 6: releases, 8: admits}
        samples = sum(n * size for size, n in counts.items())
        for cut in range(1, 10):
            stops = sum(n * max(0, size - cut + 1) for size, n in counts.items())
            cancelled = sum(n for size, n in counts.items() if size >= cut)
            expected = actions, debit, samples, stops, cancelled, 2 * admits
            if paid_rows.get((case, cut)) != expected:
                raise SystemExit(f"{route}: missing or inconsistent PAID history for {case} cut {cut}")
    return (f"{route} MAIN ok/abort {ok[0]}/{abort[0]} per mode, {turns} contended turns, {cursor} ACKs, 18 paid histories"
            f" (issued/bank/empty/paid {ok[1:]}/{abort[1:]})")


def grouped_history(name, stdout):
    """Bind even a group with no receipt rows to its actual CLI selection."""
    family, part = GROUPS[name]
    lines = stdout.splitlines()
    if not lines or lines[-1] != f"GROUP {family} {part}":
        raise SystemExit(f"{name}: missing or incorrect group marker")
    expected = RECURSIVE_GROUPS[part] if family == "recursive" else set()
    if {line.partition(" ")[0] for line in lines[:-1]} != expected:
        raise SystemExit(f"{name}: unexpected evidence in group")
    return "\n".join(lines[:-1])


def check(builddir, expected, extra_logs=(), msvc_env=None):
    actual = provider(builddir)
    if actual not in expected:
        raise SystemExit(f"{builddir}: compiled {actual}, expected one of {sorted(expected)}")
    logs_dir = builddir / "meson-logs"
    log_paths = [logs_dir / "testlog.json"]
    seen_logs = {os.path.normcase(log_paths[0].name)}
    for logbase in extra_logs:
        if not logbase or "/" in logbase or "\\" in logbase or ".." in logbase:
            raise SystemExit(f"{builddir}: invalid extra log name {logbase!r}")
        path = logs_dir / f"{logbase}.json"
        norm_name = os.path.normcase(path.name)
        if norm_name in seen_logs:
            raise SystemExit(f"{builddir}: duplicate test log {path.name}")
        seen_logs.add(norm_name)
        if not path.is_file():
            raise SystemExit(f"{builddir}: missing test log {path}")
        log_paths.append(path)
    lifecycle = ""
    sessions = {}
    batches = []
    results = {}
    for path in log_paths:
        if not path.is_file():
            raise SystemExit(f"{builddir}: missing test log {path}")
        with path.open(encoding="utf-8") as log:
            for line in log:
                result = json.loads(line)
                name = result["name"].rsplit(":", 1)[-1]
                if name in TESTS:
                    if name in results:
                        raise SystemExit(f"{builddir}: duplicate result for {name}")
                    results[name] = result["result"]
                    if name == "evaluation_prepared_lifecycle":
                        lifecycle = result.get("stdout") or ""
                    elif name.startswith("evaluation_join_inline_prepared_"):
                        batches.append(batch_history(name, result.get("stdout") or ""))
                    elif name in GROUPS and result["result"] == "OK":
                        sessions[name] = grouped_history(name, result.get("stdout") or "")
                    elif name.startswith("evaluation_join_prepared_init_"):
                        sessions[name] = result.get("stdout") or ""
    failures = {name: results.get(name, "MISSING") for name in TESTS if results.get(name) != "OK"}
    if failures:
        raise SystemExit(f"{builddir}: {failures}")
    sessions[RECURSIVE] = "\n".join(sessions[f"{RECURSIVE}_{part}"] for part in RECURSIVE_GROUPS)
    message = f"JOIN {actual}: {len(results)} tests passed ({os.getenv('GITHUB_SHA', 'local')})"
    message += f" - {prepared_profile(actual, lifecycle, sessions)}"
    message += " - " + ", ".join(sorted(batches))
    if actual[1] == "msvc" and msvc_env and msvc_env.get("WL_K3_ABI_DIR"):
        windows = [item for route in ("default", "recursive", "observed", "snapshot")
                   for item in check_paths(route, sessions["evaluation_join_prepared_init_" + route])]
        capture_msvc(builddir, actual, msvc_env, Path(msvc_env["WL_K3_ABI_DIR"]), message, windows)
    print(message, flush=True)
    if os.getenv("GITHUB_STEP_SUMMARY"):
        with open(os.environ["GITHUB_STEP_SUMMARY"], "a", encoding="utf-8") as summary:
            print(f"- {message}", file=summary)
    return actual


def msvc_image(builddir, actual):
    """Identify the installed DLL, independently of the instrumented test archives."""
    info = builddir / "meson-info"
    targets = json.loads((info / "intro-targets.json").read_text(encoding="utf-8"))
    images = [t for t in targets if t["name"] == "wirelog" and t["type"] == "shared library"]
    if len(images) != 1:
        raise SystemExit(f"{builddir}: expected one production wirelog DLL")
    image = images[0]
    dlls = [Path(f) for f in image["filename"] if f.lower().endswith(".dll")]
    sources = {Path(f).name for group in image["target_sources"]
               if group.get("language") == "c" for f in group["sources"]}
    mutexes = sources & {"thread_c11.c", "thread_posix.c", "thread_msvc.c"}
    if len(dlls) != 1 or mutexes != {actual[2]}:
        raise SystemExit(f"{builddir}: production DLL/provider mismatch for {actual}")
    return dlls[0]


def link_msvc(builddir, actual, env):
    """Give each parallel DLL link its own map, only for this target build."""
    if actual[:2] != ("windows", "msvc"):
        raise SystemExit(f"{builddir}: expected MSVC, got {actual}")
    dll = msvc_image(builddir, actual)
    if not dll.resolve().is_relative_to(builddir.resolve()):
        raise SystemExit(f"{builddir}: unexpected production DLL path {dll}")
    # Ninja cannot see a change to LINK. Force a fresh production link if
    # this build tree was already compiled without a map.
    dll.unlink(missing_ok=True)
    subprocess.run(["meson", "compile", "-C", str(builddir), "wirelog:shared_library"],
                   check=True, env=dict(env, LINK="/MAP"))


def msvc_map(builddir, dll):
    name = dll.with_suffix(".map").name
    candidates = {(parent / name).resolve() for parent in (builddir, dll.parent)}
    maps = [p for p in candidates if p.is_file()]
    if len(maps) != 1:
        raise SystemExit(f"{builddir}: expected exactly one {name}, found {maps}")
    return maps[0]


def msvc_records(commands, dll, mutex):
    """Only production compile records, including both session translation units."""
    required = {"columnar/eval_stack.c", "columnar/eval_serial.c", "columnar/eval_plan.c",
                "columnar/session.c", "session.c", "evaluation_control.c", mutex}
    records = {}
    for row in commands:
        output = Path(row["output"])
        if output.parent.name != dll.name + ".p":
            continue
        source = Path(row["file"]).as_posix()
        for name in required:
            if not source.endswith("/wirelog/" + name):
                continue
            if name in records or "WL_SESSION_TEST_HOOKS" in row["command"]:
                raise SystemExit(f"{dll}: ambiguous or instrumented production record for {name}")
            records[name] = row["command"]
    if records.keys() != required:
        raise SystemExit(f"{dll}: missing production records {sorted(required - records.keys())}")
    return records


def linked_addresses(symbols, code):
    """Match public and static map entries against executable addresses after LTCG."""
    families = (b"wl_columnar_eval_stack_", b"wl_columnar_eval_serial_", b"wl_evaluation_control_")
    entries = re.findall(rb"(?m)^\s*[0-9A-Fa-f]+:[0-9A-Fa-f]+\s+(\S+)\s+([0-9A-Fa-f]+)\s", symbols)
    named = {name: int(addr, 16) for name, addr in entries if name.startswith(families)}
    wanted = set(named.values())
    present = set()
    instruction = re.compile(rb"\s*([0-9A-Fa-f]+):")
    for line in code:
        match = instruction.match(line)
        if match and (address := int(match[1], 16)) in wanted:
            present.add(address)
    resolved = {name.decode("ascii"): hex(addr) for name, addr in named.items() if addr in present}
    for family in families:
        if not any(name.startswith(family.decode("ascii")) for name in resolved):
            raise SystemExit(f"No linked code for {family!r} in the production map")
    return resolved


def actor_transfer(block, current, equal, register):
    """Check one x64 current-thread result through storage or both equality arguments."""
    def stack_offset(operand):
        match = re.fullmatch(r"\[rsp\+([0-9A-F]+)h\]", operand or "")
        if not match or int(match[1], 16) % 16:
            raise SystemExit("Unaligned actor slot")
        return int(match[1], 16)

    owner = r"\[(?:rbx|rdi|rsi|r1[2-5])\+[0-9A-F]+h\]"
    pos = block.index(current)
    if not equal:
        # DWORD returned in EAX, never a pointer-sized handle.
        op = "mov" if register else "cmp"
        if pos + 1 == len(block) or not re.fullmatch(op + " dword ptr " + owner + ",eax", block[pos + 1]):
            raise SystemExit("Missing DWORD actor endpoint")
        return 4, 4

    if not pos or not re.fullmatch(r"lea rcx,\[r(?:sp|bp)[^]]*\]", block[pos - 1]):
        raise SystemExit("Missing thrd_current result slot")
    slot = stack_offset(block[pos - 1].split(",")[1])
    # Follow the optimized caller's two XMM transfers. Reject an unknown
    # instruction in the window instead of assuming the registers survived.
    values, arguments, stores = {}, {}, {}
    for line in block[pos + 1:]:
        if line == equal and not register:
            break
        if line == "xor ebp,ebp":
            continue
        if match := re.fullmatch(r"lea (r[cd]x),(\[r(?:sp|bp)[^]]*\])", line):
            if register or match[1] in arguments:
                raise SystemExit("Extra actor argument")
            arguments[match[1]] = match[2]
        elif match := re.fullmatch(r"movups (xmm\d+),xmmword ptr (\[[^]]+\])", line):
            if match[1] in values or len(values) >= (1 if register else 2):
                raise SystemExit("Extra actor load")
            values[match[1]] = match[2]
        elif match := re.fullmatch(r"movdqu xmmword ptr (\[[^]]+\]),(xmm\d+)", line):
            if match[1] in stores or len(stores) >= (1 if register else 2):
                raise SystemExit("Extra actor store")
            stores[match[1]] = values.get(match[2])
            if register:
                if stores[match[1]] != "[rax]" or not re.fullmatch(owner, match[1]):
                    raise SystemExit("Wrong registration copy")
                return 16, 16
        else:
            raise SystemExit(f"Unverified thrd_t transfer at {line}")
    else:
        raise SystemExit("Incomplete thrd_t transfer")
    left, right = arguments.get("rcx"), arguments.get("rdx")
    if (len({stack_offset(left), stack_offset(right), slot}) != 3
            or stores.get(right) != "[rax]" or not re.fullmatch(owner, stores.get(left) or "")):
        raise SystemExit("Missing distinct thrd_equal arguments")
    return 32, 32


def linked_actors(symbols, code, threads):
    """Bind the prepared owner checks to their actual production functions after LTCG."""
    c11 = threads == "thread_c11.c"
    sites = {"stack_prepared_init_register": 1, "stack_prepared_init_prove": 2,
             "stack_prepared_thread": 1, "stack_unary_thread_valid": 1,
             "plan_numeric_owner_valid_funded": 1, "serial_framed_owner_valid_observed": 1}
    wanted = {"wl_columnar_eval_" + name: count for name, count in sites.items()}
    functions, imports = {}, {}
    entries = re.findall(rb"(?m)^ +\w+:\w+\s+(\S+)\s+([0-9A-Fa-f]+) +(f )?", symbols)
    for raw, addr, function in entries:
        name = raw.decode("ascii", "replace")
        address = int(addr, 16)
        if function:
            functions.setdefault(address, set()).add(name)
        if name in ("thrd_current", "thrd_equal", "__imp_thrd_current",
                    "__imp_thrd_equal", "__imp_GetCurrentThreadId"):
            if name in imports:
                raise SystemExit(f"Ambiguous actor symbol {name}")
            imports[name] = address
    required = ({"thrd_current", "thrd_equal", "__imp_thrd_current", "__imp_thrd_equal"}
                if c11 else {"__imp_GetCurrentThreadId"})
    if not required <= imports.keys():
        raise SystemExit("Incomplete actor imports")
    current = (f'call {imports["thrd_current"]:016X}' if c11 else
               f'call qword ptr [{imports["__imp_GetCurrentThreadId"]:016X}h]')
    equal = f'call {imports["thrd_equal"]:016X}' if c11 else None
    thunks = {imports[n]: f'jmp qword ptr [{imports["__imp_" + n]:016X}h]'
              for n in ("thrd_current", "thrd_equal")} if c11 else {}
    active = set()
    blocks = {name: [] for name in wanted}
    for raw in code:
        match = re.match(rb"^\s*([0-9A-Fa-f]{16}): (?:[0-9A-Fa-f]{2} +)+(.+)", raw)
        if not match:
            continue
        address = int(match[1], 16)
        if address in functions:
            active = functions[address].intersection(wanted)
        if active or address in thunks:
            line = " ".join(match[2].decode("ascii").split())
            if address in thunks and thunks.pop(address) != line:
                raise SystemExit("Wrong thread import thunk")
            for name in active:
                blocks[name].append((address, line))
    if thunks:
        raise SystemExit("Missing thread import thunk")
    result = []
    for name, count in wanted.items():
        register = name.endswith("_register")
        lines = [line for _, line in blocks[name]]
        if lines.count(current) != count or (c11 and lines.count(equal) != (0 if register else count)):
            raise SystemExit(f"{name}: missing or extra linked actor operation")
        for idx, (address, line) in enumerate(blocks[name]):
            if line != current:
                continue
            reads, writes = actor_transfer(lines[max(0, idx - 1):idx + 12], current, equal, register)
            result.append({"caller": name, "call": hex(address), "reads": reads, "writes": writes})
    return result


# In source order. The two initializer proof comparisons have the same
# transfer width, so code layout after LTCG cannot swap different prices.
ACTOR_SITES = ("register", "initializer", "join_filter", "prepared", "unary",
               "numeric", "framed")


def actor_rows(output, trace, batch, transfers):
    """Pair native test-archive operations with linked image operand widths."""
    if transfers and (len(transfers) != 7 or any(
            transfers[1][key] != transfers[2][key] for key in ("reads", "writes"))):
        raise ValueError("inconsistent linked actor widths")
    public = iter(output.splitlines())
    samples = iter(trace.splitlines())
    rows = []
    for driver in ("step", "snapshot"):
        actions = [("create", None, 0)]
        for phase, mask in (("initial", 3), ("remove", 2), ("restore", 3)):
            actions.extend(((driver, phase, mask), ("step", "repeat", 0),
                            ("snapshot", "readback", mask)))
        actions.append(("close", None, 0))
        for api, phase, mask in actions:
            index = len(rows) + 1
            turns = 1
            if phase:
                name, retry, seen = next(public, "").split()
                turns = int(retry)
                if name != api or turns < 1 or int(seen) != (mask if api == "snapshot" else 0):
                    raise ValueError("actor fixture output changed")
            fields = next(samples, "").split()
            if fields[:3] != ["ACTOR", str(index), api] or len(fields) != 10:
                raise ValueError(f"missing actor operation row {index}")
            hits = list(map(int, fields[3:]))
            if any(not 0 <= n < 2**64 for n in hits):
                raise ValueError("invalid actor count")
            if phase in ("initial", "remove", "restore"):
                if (hits[0] != (1 if batch else 2) or not all(hits[:2] + hits[3:])
                        or hits[2] != (0 if batch else hits[1])):
                    raise ValueError(f"missing prepared owner check at {index}")
            elif any(hits):
                raise ValueError("owner check outside evaluation")
            row = dict(history="batch" if batch else "ordinary", index=index,
                       driver=driver, api=api, phase=phase or api, turns=turns,
                       observed_mask=mask if api == "snapshot" else 0,
                       hits=dict(zip(ACTOR_SITES, hits)))
            if transfers:
                for key in ("reads", "writes"):
                    row[key + "_bytes"] = sum(n * site[key] for n, site in zip(hits, transfers))
            rows.append(row)
    if next(samples, None) is not None or next(public, None) is not None:
        raise ValueError("extra actor fixture row")
    return rows


ACTOR_TESTS = ("evaluation_k3_calls", "evaluation_k3_actors",
               "evaluation_k3_batch", "evaluation_k3_batch_actors")


def meson_actor_records(builddir, binaries):
    """Use the runs with Meson's runtime DLL paths. Never export its environment."""
    results = {}
    with (builddir / "meson-logs" / "testlog.json").open(encoding="utf-8") as log:
        for line in log:
            row = json.loads(line)
            name = row["name"].rsplit(":", 1)[-1]
            if name not in ACTOR_TESTS:
                continue
            batch, traced = divmod(ACTOR_TESTS.index(name), 2)
            command = row.get("command") or []
            if (name in results or row.get("result") != "OK" or row.get("returncode") != 0
                    or not command or Path(command[0]).resolve() != binaries[traced].resolve()
                    or command[1:] != (["--batch"] if batch else [])):
                raise ValueError(f"{builddir}: invalid actor test {name}")
            results[name] = (row.get("stdout") or "", row.get("stderr") or "")
    if set(results) != set(ACTOR_TESTS):
        raise ValueError(f"{builddir}: missing actor tests")
    return [results[name] for name in ACTOR_TESTS]


def actor_histories(builddir, env, transfers, *, from_log=False):
    """Pair the plain and traced executions from the same build."""
    suffix = ".exe" if os.name == "nt" else ""
    binaries = [builddir / "tests" / ("test_evaluation_k3_" + name + suffix)
                for name in ("calls", "actors")]
    samples = []
    if from_log:
        samples = meson_actor_records(builddir, binaries)
    else:
        for batch in (False, True):
            config = dict(env, WIRELOG_JOIN_BATCH_STRICT="", WIRELOG_JOIN_BATCH_BYTES="64" if batch else "")
            for exe in binaries:
                run = subprocess.run([exe] + (["--batch"] if batch else []),
                                     check=True, env=config, capture_output=True, encoding="utf-8")
                samples.append((run.stdout, run.stderr))
    rows = []
    records = []
    for batch, offset in ((False, 0), (True, 2)):
        (plain, errors), (traced, trace) = samples[offset:offset + 2]
        if plain != traced or errors:
            raise ValueError("actor counters changed public results")
        records.append([plain, trace])
        rows.extend(actor_rows(plain, trace, batch, transfers))
    return {"fixtures": {exe.name: hashlib.sha256(exe.read_bytes()).hexdigest() for exe in binaries},
            "routes": rows, "records": records}


def capture_msvc(builddir, actual, env, directory, profile, windows=None):
    """Preserve linked code, including LTCG inlining and actual actor call sites."""
    revision = subprocess.check_output(["git", "rev-parse", "HEAD"], encoding="utf-8").strip()
    if revision != env["GITHUB_SHA"]:
        raise SystemExit(f"{builddir}: expected checkout {env['GITHUB_SHA']}, found {revision}")
    dll = msvc_image(builddir, actual)
    commands = json.loads((builddir / "compile_commands.json").read_text(encoding="utf-8"))
    records = msvc_records(commands, dll, actual[2])
    link_map = msvc_map(builddir, dll)
    symbols = link_map.read_bytes()
    # A /GL object contains compiler intermediate data. Only disassemble the
    # linked image. Keep the map for static and folded addresses as well.
    dest = directory / Path(actual[2]).stem
    dest.mkdir(parents=True)
    shutil.copyfile(link_map, dest / "wirelog.map")
    for option in ("disasm", "imports"):
        with (dest / f"{option}.txt").open("wb") as output:
            subprocess.run(["dumpbin.exe", "/nologo", "/" + option, str(dll)],
                           stdout=output, env=env, check=True)
    with (dest / "disasm.txt").open("rb") as code:
        addresses = linked_addresses(symbols, code)
    compiler = json.loads((builddir / "meson-info/intro-compilers.json").read_text(
        encoding="utf-8"))["host"]["c"]
    with (dest / "disasm.txt").open("rb") as code:
        transfers = linked_actors(symbols, code, actual[2])
    tree = subprocess.check_output(["git", "rev-parse", "HEAD^{tree}"], encoding="utf-8").strip()
    if not windows or len(windows) != 132:
        raise SystemExit("Missing prepared payment histories")
    manifest = {"tree": tree, "retained_windows": windows, "qualified": False,
                "native_actor_replay": actor_histories(builddir, env, transfers, from_log=True),
                "actor_transfers": transfers, "addresses": addresses, "revision": revision, "provider": actual,
                "compiler": compiler["version"], "profile": profile,
                "commands": records, "CL": env.get("CL", ""), "image": dll.name,
                "sha256": hashlib.sha256(dll.read_bytes()).hexdigest()}
    (dest / "manifest.json").write_text(json.dumps(manifest, indent=2) + "\n", encoding="utf-8")
    print(f"Linked K3 {actual} {revision} {dll.name} sha256 {manifest['sha256']}", flush=True)


def run_focused(builddir, expected, options, env):
    subprocess.run(["meson", "setup", str(builddir), "-Dtests=true", "-Dexamples=false",
                    "-DmbedTLS=disabled", "-Db_lto=false", *options], check=True, env=env)
    if provider(builddir) != expected:
        raise SystemExit(f"{builddir}: compiled {provider(builddir)}, expected {expected}")
    capture = expected[1] == "msvc" and env.get("WL_K3_ABI_DIR")
    if capture:
        link_msvc(builddir, expected, env)
    extra = ACTOR_TESTS if capture else []
    subprocess.run(["meson", "test", "-C", str(builddir), "--print-errorlogs", *TESTS, *extra],
                   check=True, env=env)
    check(builddir, {expected}, msvc_env=env)


def msvc_c11_environment():
    env = dict(os.environ, CL="/std:c11")
    hosted = os.environ.get("GITHUB_ACTIONS") == "true"
    root = os.environ.get("VCToolsInstallDir")
    if not root:
        if hosted:
            raise SystemExit("Missing VCToolsInstallDir from the activated x64 MSVC environment")
        return env

    # The full CI build can put an older side-by-side compiler on PATH.
    # Select the compiler and linker matching the headers and libraries from vcvars64.
    host = os.environ.get("VSCMD_ARG_HOST_ARCH")
    target = os.environ.get("VSCMD_ARG_TGT_ARCH")
    if not hosted and not (host and target):
        return env
    # The hosted job invokes vcvars64. A manual activation can target another ABI.
    bindir = Path(root) / "bin" / ("Host" + (host or "x64")) / (target or "x64")
    env["PATH"] = os.pathsep.join([str(bindir), env["PATH"]])
    env.update(CC="cl", CXX="cl")
    for tool in ("cl.exe", "link.exe"):
        expected = bindir / tool
        resolved = shutil.which(tool, path=env["PATH"])
        if not resolved or not expected.is_file() or not expected.samefile(resolved):
            raise SystemExit(f"Expected the activated MSVC tool {expected}, found {resolved}")
        print(f"MSVC C11 {tool}: {resolved}", flush=True)
    return env


MINGW_FALLBACK_DIRS = (
    Path(r"C:\msys64\ucrt64\bin"),
    Path(r"C:\msys64\mingw64\bin"),
    Path(r"C:\ProgramData\mingw64\mingw64\bin"),
    Path(r"C:\mingw64\bin"),
)


def find_mingw_gcc(path_env=None, fallback_dirs=MINGW_FALLBACK_DIRS):
    """Locate gcc on PATH or in standard Windows MinGW installation directories."""
    gcc = shutil.which("gcc", path=path_env)
    if gcc:
        return gcc
    for directory in fallback_dirs:
        for name in ("gcc.exe", "gcc"):
            candidate = Path(directory) / name
            if candidate.is_file():
                return str(candidate)
    return None


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("system", choices=("linux", "windows"))
    parser.add_argument("builddir", type=Path)
    parser.add_argument("--extra-log", action="append", default=[],
                        help="additional Meson logbase under meson-logs/ to read alongside testlog.json")
    parser.add_argument("--link-map", action="store_true",
                        help="only link the production MSVC DLL with a per-image map")
    args = parser.parse_args()
    if args.link_map:
        if args.system != "windows":
            parser.error("--link-map requires windows")
        link_msvc(args.builddir, provider(args.builddir), os.environ)
        return
    if args.system == "linux":
        check(args.builddir, {("linux", cc, threads) for cc in ("gcc", "clang")
                              for threads in ("thread_c11.c", "thread_posix.c")},
              extra_logs=args.extra_log)
        return

    c11 = ("windows", "msvc", "thread_c11.c")
    win32 = ("windows", "msvc", "thread_msvc.c")
    current = check(args.builddir, {c11, win32}, extra_logs=args.extra_log, msvc_env=os.environ)
    # Use the opposite mutex provider once. /std:c11 enables MSVC's C11
    # headers when the unqualified default build selected Win32 instead.
    if current == c11:
        run_focused(Path("builddir-k3-cl-win32"), win32, ["-Dthreads=posix"], os.environ)
    else:
        env = msvc_c11_environment()
        options = ["-Dthreads=native", "-Dc_std=c11"]
        builddir = Path("builddir-k3-cl-c11")
        if builddir.exists():
            # Meson keeps the compiler and feature probes from its first setup.
            with tempfile.TemporaryDirectory(prefix=builddir.name + "-", dir=".") as fresh:
                run_focused(Path(fresh), c11, options, env)
        else:
            run_focused(builddir, c11, options, env)

    gcc = find_mingw_gcc()
    if not gcc:
        raise SystemExit("Missing native Windows MinGW GCC")
    triple = subprocess.check_output([gcc, "-dumpmachine"], encoding="utf-8").strip()
    if not triple.startswith("x86_64-") or "mingw32" not in triple:
        raise SystemExit(f"{gcc}: expected native x64 MinGW GCC, got {triple}")
    gcc_dir = str(Path(gcc).parent)
    path_entries = os.environ.get("PATH", "").split(os.pathsep) if os.environ.get("PATH") else []
    updated_path = os.pathsep.join([gcc_dir, *path_entries]) if (not path_entries or path_entries[0] != gcc_dir) else os.environ["PATH"]
    env = dict(os.environ, PATH=updated_path, CC="gcc", CXX="g++")
    run_focused(Path("builddir-k3-gcc-win32"), ("windows", "gcc", "thread_msvc.c"),
                ["-Dthreads=posix"], env)


if __name__ == "__main__":
    main()
