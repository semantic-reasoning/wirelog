"""Exercise the compiler search path used by the Windows C11 JOIN provider."""

import json
import os
import runpy
import shutil
import tempfile
import unittest
from pathlib import Path
from unittest.mock import Mock, patch

k3 = runpy.run_path(str(Path(__file__).with_name("check-k3-providers.py")))
environment = k3["msvc_c11_environment"]
check_k3 = k3["check"]
find_mingw_gcc = k3["find_mingw_gcc"]
K3_TESTS = k3["TESTS"]


class LinkedActorTests(unittest.TestCase):
    def test_map_matches_versioned_image_only(self):
        link_map = k3["msvc_map"]
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp).resolve()
            sub = root / "bin"
            sub.mkdir()
            dll = sub / "wirelog-1.dll"
            for other in ("libxxhash.map", "nanoarrow.map", "wirelog.map", "k3-wirelog.map"):
                (root / other).touch()
            with self.assertRaises(SystemExit):
                link_map(root, dll)
            expected = root / "wirelog-1.map"
            expected.touch()
            self.assertEqual(link_map(root, dll), expected)
            self.assertEqual(link_map(sub / "..", root / dll.name), expected)
            local = dll.with_suffix(".map")
            local.touch()
            with self.assertRaises(SystemExit):
                link_map(root, dll)
            expected.unlink()
            self.assertEqual(link_map(root, dll), local)

    def test_map_per_image_only_during_link(self):
        build = k3["link_msvc"]
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            dll = root / "wirelog-1.dll"
            env = {"LINK": "/DEBUG", "CL": "/std:c11"}
            for mutex in ("thread_c11.c", "thread_msvc.c"):
                dll.touch()
                actual = ("windows", "msvc", mutex)
                with patch.dict(build.__globals__, msvc_image=lambda *_: dll), \
                        patch("subprocess.run") as run:
                    build(root, actual, env)
                    self.assertFalse(dll.exists())
                    run.assert_called_once_with(
                        ["meson", "compile", "-C", str(root), "wirelog:shared_library"],
                        check=True, env={"LINK": "/MAP", "CL": "/std:c11"})
                    self.assertEqual(env["LINK"], "/DEBUG")
            with (
                patch.dict(build.__globals__, msvc_image=lambda *_: root.parent / dll.name),
                self.assertRaises(SystemExit),
            ):
                build(root, actual, env)

    def test_map_for_default_and_alternate_msvc_only(self):
        main, focused = k3["main"], k3["run_focused"]
        link = Mock()
        primary = ("windows", "msvc", "thread_msvc.c")
        alternate = ("windows", "msvc", "thread_c11.c")
        mingw = ("windows", "gcc", "thread_msvc.c")
        with patch.dict(main.__globals__, provider=lambda _: primary, link_msvc=link), \
                patch("sys.argv", ["check-k3-providers.py", "windows", "builddir", "--link-map"]):
            main()
            link.assert_called_once_with(Path("builddir"), primary, os.environ)
        for actual in (alternate, mingw):
            link.reset_mock()
            env = {"WL_K3_ABI_DIR": "out"}
            with patch.dict(focused.__globals__, provider=lambda _, expected=actual: expected,
                            link_msvc=link, check=Mock()), patch("subprocess.run") as run:
                focused(Path("extra"), actual, [], env)
                if actual == alternate:
                    link.assert_called_once_with(Path("extra"), alternate, env)
                else:
                    link.assert_not_called()
                self.assertEqual([c.args[0][1] for c in run.call_args_list], ["setup", "test"])
                args = run.call_args_list[-1].args[0]
                for name in k3["ACTOR_TESTS"]:
                    self.assertEqual(args.count(name), int(actual == alternate))
                self.assertNotIn("LINK", env)

    def test_production_commands(self):
        dll = Path("wirelog-1.dll")
        sources = ["columnar/eval_stack.c", "columnar/eval_plan.c", "columnar/eval_serial.c",
                   "columnar/session.c", "session.c", "evaluation_control.c", "thread_msvc.c"]
        rows = [{"output": f"{dll}.p/{name.replace('/', '_')}.obj",
                 "file": "../wirelog/" + name, "command": "cl /GL " + name} for name in sources]
        hook = dict(rows[0], output="tests/testlib_prod.lib.p/eval_stack.obj",
                    command="cl /DWL_SESSION_TEST_HOOKS")
        records = k3["msvc_records"]
        self.assertEqual(set(records([hook, *rows], dll, sources[-1])), set(sources))
        for bad in (rows[1:], rows + rows[:1], [dict(rows[0], command=hook["command"]), *rows[1:]]):
            with self.assertRaises(SystemExit):
                records(bad, dll, sources[-1])
        with self.assertRaises(SystemExit):
            records(rows, dll, "thread_c11.c")

    def test_production_provider(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            info = root / "meson-info"
            info.mkdir()
            dll = root / "wirelog-1.dll"
            target = {"name": "wirelog", "type": "shared library", "filename": [str(dll)],
                      "target_sources": [{"language": "c", "sources": ["thread_c11.c"]}]}
            path = info / "intro-targets.json"
            path.write_text(json.dumps([target]), encoding="utf-8")
            actual = ("windows", "msvc", "thread_c11.c")
            image = k3["msvc_image"]
            self.assertEqual(image(root, actual), dll)
            with self.assertRaises(SystemExit):
                image(root, ("windows", "msvc", "thread_msvc.c"))
            path.write_text(json.dumps([target, target]), encoding="utf-8")
            with self.assertRaises(SystemExit):
                image(root, actual)

    def test_checkout_mismatch(self):
        with (
            patch("subprocess.check_output", return_value="a" * 40),
            self.assertRaisesRegex(SystemExit, "expected checkout"),
        ):
            k3["capture_msvc"](Path("unused"), ("windows", "msvc", "thread_msvc.c"),
                               {"GITHUB_SHA": "b" * 40}, Path("unused"), "unused")

    def test_linked_actor_transfers(self):
        verify = k3["actor_transfer"]
        current, equal = "call 10", "call 20"
        load = "movups xmm0,xmmword ptr [rax]"
        front = ["lea rcx,[rsp+40h]", current]
        compare = [*front, "movups xmm1,xmmword ptr [rbx+18h]",
                   "lea rdx,[rsp+20h]", "lea rcx,[rsp+30h]", load,
                   "movdqu xmmword ptr [rsp+30h],xmm1",
                   "movdqu xmmword ptr [rsp+20h],xmm0", equal]
        store = [*front, load, "movdqu xmmword ptr [rbx+18h],xmm0"]
        self.assertEqual(verify(compare, current, equal, False), (32, 32))
        self.assertEqual(verify(store, current, equal, True), (16, 16))
        for original, replacement in (("rcx,[rsp+40h]", "rdx,[rsp+40h]"),
                                      ("rsp+30h", "rsp+28h"), ("rsp+30h", "rsp+20h"),
                                      ("rbx+18h", "rsp+60h"), ("rsp+40h", "rsp+38h"),
                                      ("xmmword", "qword"),
                                      ("[rax]", "[rbx]"), ("],xmm1", "],xmm0"),
                                      ("call 20", "call 30")):
            with self.assertRaises(SystemExit):
                verify([op.replace(original, replacement) for op in compare], current, equal, False)
        for extra in (load, "movups xmm2,xmmword ptr [rax]", store[-1]):
            with self.assertRaises(SystemExit):
                verify([*compare[:-1], extra, equal], current, equal, False)
        with self.assertRaises(SystemExit):
            verify([*front, load, load, store[-1]], current, equal, True)
        with self.assertRaises(SystemExit):
            verify([*front, "xor ebx,ebx", load, store[-1]], current, equal, True)
        for op in ("mov", "cmp"):
            word = f"{op} dword ptr [rbx+18h],eax"
            self.assertEqual(verify([current, word], current, None, op == "mov"), (4, 4))
            with self.assertRaises(SystemExit):
                verify([current, word.replace("dword", "qword")], current, None, op == "mov")
        with self.assertRaises(SystemExit):
            verify(store[:-1], current, equal, True)

    def test_reject_stale_or_promoted_actor_manifest(self):
        verify = runpy.run_path(str(Path(__file__).with_name("k3_routes.py")))["verify_windows"]
        with tempfile.TemporaryDirectory() as tmp:
            dest = Path(tmp) / "thread_c11"
            dest.mkdir()
            manifest = {"revision": "merge", "tree": "implementation", "qualified": False,
                        "provider": ["windows", "msvc", "thread_c11.c"]}
            for change in ({"revision": "old"}, {"tree": "different"}, {"qualified": True},
                           {"provider": ["windows", "msvc", "thread_msvc.c"]}):
                (dest / "manifest.json").write_text(json.dumps({**manifest, **change}),
                                                    encoding="utf-8")
                with self.assertRaisesRegex(ValueError, "stale Windows evidence"):
                    verify(Path(tmp), "merge", "implementation")

    @staticmethod
    def actor_transcript(batch):
        public, trace = [], []
        for driver in ("step", "snapshot"):
            trace.append(f"ACTOR {len(trace) + 1} create 0 0 0 0 0 0 0")
            for mask in (3, 2, 3):
                for phase, api in enumerate((driver, "step", "snapshot")):
                    public.append(f"{api} 1 {mask if api == 'snapshot' else 0}")
                    hits = ("1 3 0 1 2 3 4" if batch else "2 3 3 1 2 3 4")
                    trace.append(f"ACTOR {len(trace) + 1} {api} " +
                                 ("0 0 0 0 0 0 0" if phase else hits))
            trace.append(f"ACTOR {len(trace) + 1} close 0 0 0 0 0 0 0")
        return "\n".join(public), trace

    def test_meson_actor_records(self):
        with tempfile.TemporaryDirectory() as tmp, patch("subprocess.run") as launch:
            root = Path(tmp)
            (root / "tests").mkdir()
            (root / "meson-logs").mkdir()
            records = []
            for index, name in enumerate(k3["ACTOR_TESTS"]):
                batch, traced = divmod(index, 2)
                output, trace = self.actor_transcript(batch)
                binary = "test_evaluation_k3_" + ("actors" if traced else "calls")
                exe = root / "tests" / (binary + (".exe" if os.name == "nt" else ""))
                exe.write_bytes(binary.encode())
                row = {"name": "unit - wirelog:" + name, "result": "OK", "returncode": 0,
                       "stdout": output, "env": {"private": "never-export"},
                       "command": [str(exe)] + (["--batch"] if batch else [])}
                if traced:
                    row["stderr"] = "\n".join(trace)
                records.append(row)

            def replay(rows):
                log = root / "meson-logs" / "testlog.json"
                log.write_text("\n".join(map(json.dumps, rows)), encoding="utf-8")
                return k3["actor_histories"](root, {}, [], from_log=True)

            actual = replay(list(reversed(records)))
            self.assertEqual(len(actual["routes"]), 44)
            self.assertNotIn("never-export", json.dumps(actual))
            plain, actor, batch, instrumented = records
            for bad in (records[:-1], records + [plain],
                        [dict(plain, result="FAIL"), *records[1:]],
                        [dict(plain, returncode=1), *records[1:]],
                        [dict(plain, command=actor["command"]), *records[1:]],
                        [dict(plain, command=[str(root / "other.exe")]), *records[1:]],
                        [plain, actor, dict(batch, command=plain["command"]), instrumented],
                        [dict(plain, stderr="unexpected"), *records[1:]],
                        [dict(plain, stdout="changed"), *records[1:]],
                        [*records[:-1], dict(instrumented, stderr=actor["stderr"])]):
                with self.assertRaises(ValueError):
                    replay(bad)
            launch.assert_not_called()

    def test_actor_histories(self):
        for batch in (False, True):
            output, trace = self.actor_transcript(batch)
            sample = "\n".join(trace)
            for sizes, expected in [([4] * 7, 56 if batch else 72),
                                    ([16] + [32] * 6, 432 if batch else 544)]:
                sites = [{"reads": n, "writes": n} for n in sizes]
                rows = k3["actor_rows"](output, sample, batch, sites)
                self.assertEqual(len(rows), 22)
                self.assertEqual(rows[1]["reads_bytes"], expected)
                self.assertEqual(rows[12]["writes_bytes"], expected)
                self.assertEqual(rows[2]["reads_bytes"], 0)
                for bad in (trace[:-1], trace + trace[:1],
                            [trace[0], trace[2], trace[1], *trace[3:]],
                            [trace[0], "ACTOR 2 step 0 0 0 0 0 0 0", *trace[2:]]):
                    with self.assertRaises(ValueError):
                        k3["actor_rows"](output, "\n".join(bad), batch, sites)
                with self.assertRaises(ValueError):
                    k3["actor_rows"](output, sample, batch, sites[:-1])

    def test_linked_calls(self):
        symbols = (b" 0001:00000000  wl_columnar_eval_stack_foo  0000000180001000 f x.obj\n"
                   b" 0001:00000100  wl_columnar_eval_serial_bar  0000000180001100 f y.obj\n"
                   b" 0001:00000200  wl_evaluation_control_end  0000000180001200 f z.obj\n")
        code = [b"  0000000180001000: C3 ret", b"  0000000180001100: E8 00 00 00 00 call 0",
                b"  0000000180001200: C3 ret"]
        linked = k3["linked_addresses"]
        self.assertEqual(len(linked(symbols, code)), 3)
        for stale, missing in [(symbols, code[1:]), (symbols.split(b"\n", 1)[1], code),
                               (symbols, []), (b"", code)]:
            with self.assertRaises(SystemExit):
                linked(stale, missing)


class MsvcC11ToolsetTests(unittest.TestCase):
    def test_activated_tools_override_older_toolset_only_in_child(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp) / "Visual Studio" / "Active Tools"
            active = root / "bin" / "Hostx64" / "x64"
            old = Path(tmp) / "Old Tools"
            for directory in (old, active):
                directory.mkdir(parents=True)
                for name in ("cl.exe", "link.exe"):
                    tool = directory / name
                    tool.touch()
                    tool.chmod(0o755)
            redist = str(Path(tmp) / "Active CRT")
            original_path = os.pathsep.join([str(old), redist])
            root_name = "vcToolsInstallDIR" if os.name == "nt" else "VCToolsInstallDir"
            original = {"PATH": original_path, "CL": "/W3", "GITHUB_ACTIONS": "true",
                            "VSCMD_ARG_HOST_ARCH": "x64", "VSCMD_ARG_TGT_ARCH": "x64",
                            "LIB": "active libraries", "INCLUDE": "active headers",
                            "LIBPATH": "active metadata", "VCTOOLSREDISTDIR": redist}
            original[root_name] = str(root) + os.sep
            with patch.dict(os.environ, original):
                child = environment()
                for name in ("cl.exe", "link.exe"):
                    self.assertTrue((active / name).samefile(shutil.which(name, path=child["PATH"])))
                self.assertEqual((child["CC"], child["CXX"], child["CL"]), ("cl", "cl", "/std:c11"))
                self.assertEqual(child["PATH"].split(os.pathsep), [str(active), str(old), redist])
                for name in ("LIB", "INCLUDE", "LIBPATH", "VCTOOLSREDISTDIR"):
                    self.assertEqual(child[name], original[name])
                self.assertEqual(os.environ["PATH"], original_path)
                self.assertEqual(os.environ["CL"], "/W3")
                for name in ("cl.exe", "link.exe"):
                    with self.subTest(name=name):
                        (active / name).unlink()
                        with self.assertRaisesRegex(SystemExit, name):
                            environment()
                        (active / name).touch()
                        (active / name).chmod(0o755)

    def test_manual_cross_toolset_keeps_activated_target_architecture(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            for target in ("x86", "x64"):
                tools = root / "bin" / "Hostx64" / target
                tools.mkdir(parents=True)
                for name in ("cl.exe", "link.exe"):
                    (tools / name).touch()
                    (tools / name).chmod(0o755)
            wrong = str(root / "bin" / "Hostx64" / "x64")
            original = {"PATH": wrong, "VCToolsInstallDir": str(root), "LIB": "x86 libraries",
                            "VSCMD_ARG_HOST_ARCH": "x64", "VSCMD_ARG_TGT_ARCH": "x86"}
            with patch.dict(os.environ, original, clear=True):
                child = environment()
                expected = root / "bin" / "Hostx64" / "x86"
                for name in ("cl.exe", "link.exe"):
                    self.assertTrue((expected / name).samefile(shutil.which(name, path=child["PATH"])))
                self.assertEqual(child["LIB"], original["LIB"])
                del os.environ["VSCMD_ARG_TGT_ARCH"]
                self.assertEqual(environment()["PATH"], wrong)

    def test_no_activated_root_preserves_manual_shell(self):
        with patch.dict(os.environ, {"PATH": "manual", "CC": "cl", "CXX": "cl"}, clear=True):
            self.assertEqual(environment(), dict(os.environ, CL="/std:c11"))
            os.environ["GITHUB_ACTIONS"] = "true"
            with self.assertRaisesRegex(SystemExit, "VCToolsInstallDir"):
                environment()


BATCH = """BATCH 0 delta 1 stops 19 before 12 after 12
BATCH 1 delta 0 stops 19 before 20 after 20
BATCH 2 delta 0 stops 19 before 30 after 30
BATCH 0 delta 1 stops 19 before 12 after 13
BATCH 1 delta 0 stops 19 before 20 after 21
BATCH 2 delta 0 stops 19 before 30 after 31
"""


REGISTRATION = """REGISTER 0 stop 1 samples 1 before 12 after 12
REGISTER 1 stop 1 samples 1 before 20 after 20
REGISTER 2 stop 1 samples 1 before 30 after 30
""" + "".join(
    f"REGISTER 0 stop {cut} samples 12 before 12 after 13\n"
    f"REGISTER 1 stop {cut} samples 12 before 20 after 21\n"
    f"REGISTER 2 stop {cut} samples 12 before 30 after 31\n"
    for cut in (1, 2, 3, 4, 5, 6)
)


class CheckExtraLogTests(unittest.TestCase):
    def make_builddir(self, root):
        builddir = Path(root) / "builddir"
        info = builddir / "meson-info"
        logs = builddir / "meson-logs"
        info.mkdir(parents=True)
        logs.mkdir(parents=True)
        (info / "intro-compilers.json").write_text(
            json.dumps({"host": {"c": {"id": "gcc"}}}), encoding="utf-8")
        (info / "intro-machines.json").write_text(
            json.dumps({"host": {"system": "linux"}}), encoding="utf-8")
        (info / "intro-targets.json").write_text(json.dumps([
            {"name": "testlib_prod", "target_sources": [
                {"language": "c", "sources": ["thread_posix.c", "evaluation_control.c"]}]},
            {"name": "testlib_prod_memory_hooks", "target_sources": [
                {"language": "c", "sources": ["evaluation_control.c"]}]},
        ]), encoding="utf-8")
        return builddir

    linux = ("prepared owner 392 B (7 steps), work 256 B (4 steps), owner thread id 8 B\n"
             "prepared unary turns 13 support 3328 original 256\n"
             "prepared JOIN turns 13 support 3328 original 256\n") + BATCH + REGISTRATION

    @staticmethod
    def histories(route, steps=7):
        if steps == 7:
            ok = "2 offers 104 settled 26 debit 6656 retained 78 deferred 52 admit 2 clear 14 cancel 0 launch 0"
            abort = "1 offers 64 settled 16 debit 4096 retained 48 deferred 32 admit 1 clear 6 cancel 7 launch 1"
        else:
            ok = "2 offers 96 settled 24 debit 6144 retained 72 deferred 48 admit 2 clear 12 cancel 0 launch 0"
            abort = "1 offers 56 settled 14 debit 3584 retained 42 deferred 28 admit 1 clear 5 cancel 6 launch 1"
        main = "".join(f"MAIN {route} {mode} {case} constructions {row}"
                       " issued 200 bank 50 finished 200 empty 90 paid 9000 reported 9000\r\n"
                       for mode in ("open", "short") for case, row in (("abort", abort), ("ok", ok)))

        paid = []
        for case, turns in (("ok", [8] * 2 + [5] * (2 * steps + 10)),
                            ("abort", [8, 6] + [5] * (2 * steps))):
            for cut in range(1, 10):
                hits = [n for n in turns if n >= cut]
                stops = sum(n + 1 - cut for n in hits)
                paid.append(f"PAID {route} {case} cut {cut} settled {len(turns)} "
                            f"debit {256 * len(turns)} samples {sum(turns)} stops {stops} "
                            f"cancelled {len(hits)} lost {2 * turns.count(8)}\r\n")
        turns = 30 if steps == 7 else 28
        claim = (f"CLAIM {route} launch 2 finish 2 completed 2 lost 12 settled {turns} "
                 f"debit {256 * turns} retained {turns} deferred {2 * turns}\r\n")
        # Independent fixture for two healthy publications and two
        # cancelled dispositions. Generations restart in each session.
        acks = []
        for case in ("ok", "retry", "close"):
            if case == "ok":
                phases = ("A" * (14 if steps == 7 else 13) + "P") * 2
            else:
                phases = "AAAL"
            end = 0
            for i, phase in enumerate(phases, 1):
                end += 27 if i == 1 or phase != "A" else 3
                acks.append(f"ACK {route} {case} {i} {phase} generation {end}\r\n")
        return main + claim + "".join(acks + paid)

    def test_ack_receipts(self):
        rows = self.histories("default")
        first = "ACK default ok 1 A generation 27"
        second = "ACK default ok 2 A generation 30"
        for old, new in ((first, ""), (first, first + "\r\n" + first),
                         (first, second), (first, first.replace("default", "snapshot")),
                         ("generation 27", "generation 26"),
                         ("ok 15 P", "ok 15 A"), ("ok 30 P", "ok 30 L"),
                         ("retry 4 L", "retry 4 P"), ("close 4 L", "retry 4 L"),
                         ("close 4 L generation 60", "close 4 L generation 59"),
                         ("retry 1 A generation 27", "retry 1 A generation 189"),
                         (first + "\r\n" + second, second + "\r\n" + first)):
            self.assertIn(old, rows)
            with self.subTest(old=old, new=new), self.assertRaises(SystemExit):
                k3["session_profile"]("default", 7, rows.replace(old, new, 1))

    def test_claim_receipts(self):
        rows = self.histories("default")
        claim = next(line for line in rows.splitlines() if line.startswith("CLAIM "))
        for bad in ("", claim + "\n" + claim, claim.replace("default", "recursive"),
                    claim.replace("launch 2", "launch 1"), claim.replace("finish 2", "finish 1"),
                    claim.replace("completed 2", "completed 3"), claim.replace("lost 12", "lost 9"),
                    claim.replace("settled 30", "settled 29"), claim.replace("7680", "7424"),
                    claim.replace("retained 30", "retained 29"), claim.replace("deferred 60", "deferred 58")):
            with self.subTest(bad=bad), self.assertRaises(SystemExit):
                k3["session_profile"]("default", 7, rows.replace(claim, bad))

    def test_paid_receipts(self):
        rows = self.histories("default")
        for before, after in (("cut 9", "cut 8"), ("cut 9", "cut 0"),
                              ("lost 4", "lost 3"), ("samples 136", "samples 135"),
                              ("stops 0", "stops 1"), ("cancelled 26", "cancelled 25"),
                              ("PAID default", "PAID observed"), ("PAID ", "OMITTED ")):
            self.assertIn(before, rows)
            with self.subTest(before=before), self.assertRaises(SystemExit):
                k3["session_profile"]("default", 7, rows.replace(before, after, 1))

    def test_session_receipts(self):
        profile = k3["session_profile"]
        rows = self.histories("default")
        self.assertIn("6656/4096", profile("default", 7, rows))
        self.assertIn("6144/3584", profile("default", 6, self.histories("default", 6)))
        for bad in ("", rows + rows, rows.split("\n", 1)[1], self.histories("default", 6),
                    rows.replace("default", "observed"), rows.replace("6656", "6655"),
                    rows.replace("launch 1", "launch 0"), rows.replace("deferred 52", "deferred 51"),
                    rows.replace("retained 48", "retained 47"), rows.replace("offers 64", "offers 63"),
                    rows.replace("issued 200", "issued 201"), rows.replace("bank 50", "bank 0"),
                    rows.replace("bank 50", "bank 49", 1), rows.replace("bank 50", "bank 96"), rows.replace("empty 90", "empty 77"),
                    rows.replace("empty 90", "empty 174"), rows.replace("paid 9000", "paid 8999"),
                    rows.replace("9000", "6656"), rows.replace("clear 14", "clear 13"), rows.replace("short", "open")):
            with self.subTest(bad=bad), self.assertRaises(SystemExit):
                profile("default", 7, bad)

    @staticmethod
    def payment_windows(route):
        # Independent fixture. Each block names one lifetime. The two
        # interleaved HOST charges share a payer with the automatic fee.
        generic = "" if route == "snapshot" else " G10"
        request = "B248 B88 B104 A105 A100 A140"
        gateway = request + " C120 C56 C56 C176 C40"
        advance = gateway + " C112 N384 C112"
        paid = advance + " N384 N128"
        tail = " D157 D80 E72 E176" + generic
        turns = [("max1", 1, request + " U224"),
                 ("max1", 2, (generic.replace("G", "H") + " " + paid + tail).strip()),
                 ("max2", 1, paid + " U224 V157 W80 X72" + generic + " Y176"),
                 ("max3", 1, paid + " D157 D80 U224 V72" + generic + " W176"),
                 ("max4", 1, paid + tail),
                 ("reserve", 1, paid + " U224 V157 W80 X72" + generic + " Y176")]
        for i in range(1, 26):
            if i % 2 == 0:
                path = gateway + " C96 N384 N384"
            elif i == 25:
                path = paid
            else:
                path = advance + (" N384" if i in (19, 23) else "")
            turns.append(("retry", i, path + tail))
        turns += [("short", 1, paid + " D256 D256 D4 U224 V157 W80 X72" + generic + " Y176"),
                  ("late", 1, paid + " D157 U224 V80 W72" + generic + " X176")]
        lines = []
        for i, (case, turn, path) in enumerate(turns, 1):
            row = ["K3PATH", case, str(turn)]
            for block in path.split():
                letter, work = block[0], block[1:]
                lifetime = 100 * i + ord(letter)
                if letter in "BGH":
                    role, owner, generation = "B", 1, 1
                elif letter in "ACDE":
                    start = 2**64 - int(case[3]) if case.startswith("max") and turn == 1 else 1
                    if case == "reserve":
                        start = 2**64 - 2
                    role, owner, generation = "S", 10 * i, start + "ACDE".index(letter)
                elif letter == "N":
                    role, owner, generation = "N", 10 * i + 1, 1
                else:
                    role, owner, generation = "R", 10 * i + 2, 1 + "UVWXY".index(letter)
                    if case == "reserve":
                        if letter in "UV":
                            generation = 2**64 - 2 + "UV".index(letter)
                        else:
                            owner += 1
                            generation = 1 + "WXY".index(letter)
                row.append(f"{role}{work}.{owner}.{generation}.{lifetime}")
            lines.append(" ".join(row))
        return "\r\n".join(lines) + "\r\n"

    def test_physical_census_rejects_drift(self):
        audit = runpy.run_path(str(Path(__file__).with_name("check-k3-issuers.py")))
        check = audit["check_sites"]
        stores = []
        for event, names in (("issue", audit["ISSUE"]), ("finish", audit["FINISH"])):
            for name in names.split():
                target = {"extrema_reserve_begin": "fresh", "finish_observe_parent": "grant"}
                stores.append((name, "store", event, target.get(name, "control")))
        stores.extend([("charge_locked", "store", "pay", "control", "work"),
                       ("source_observation_open_from", "store", "pay", "control", "10"),
                       ("source_standby_attach_owned", "store", "pay", "lane->control", "10")])
        production = stores + [(f, "zero", kind, *args) for f, _, kind, *args in stores if kind == "issue"]
        hooks = [(f, "hook", kind, *args) for f, _, kind, *args in stores]
        instrumented = [h for h in hooks if h[2] == "finish"] + production
        instrumented += [h for h in hooks if h[2] != "finish"]
        check(production, instrumented)
        for bad in (instrumented[1:], instrumented + [hooks[0]],
                    instrumented[1:] + instrumented[:1],
                    instrumented[:-1] + [(*instrumented[-1][:3], "control", "10")]):
            with self.assertRaises(SystemExit):
                check(production, bad)
        with self.assertRaises(SystemExit):
            check(production + [("new", "store", "issue", "control")], instrumented)

    def test_window_carry(self):
        envelope = runpy.run_path(str(Path(__file__).with_name("check-k3-receipts.py")))["envelope"]
        self.assertEqual(envelope([]), (0, 0))
        self.assertEqual(envelope([(248, 248), (88, 95)]), (241, -7))
        self.assertEqual(envelope([(224, 256), (157, 224)] * 8), (157, -792))
        # A final cheap payment must not hide an earlier one-short floor.
        with self.assertRaisesRegex(SystemExit, "prefix overflow"):
            envelope([(248, 247), (1, 256)])
        # A negative net shift cannot hide a high base after a reset.
        with self.assertRaisesRegex(SystemExit, "prefix overflow"):
            envelope([(1, 256), (256, 0)])

    def test_retained_session_payments(self):
        check = k3["check_paths"]
        rows = self.payment_windows("default")
        windows = check("default", rows)
        self.assertEqual(len(windows), 33)
        self.assertEqual(windows[0]["incoming"], 256)
        self.assertEqual(windows[1]["incoming"], windows[0]["outgoing"])
        self.assertEqual(windows[1]["outgoing"], 186)
        self.assertEqual(len(check("snapshot", self.payment_windows("snapshot"))), 33)
        for source, replacement in (
                ("R80.63.1.", "R80.62.1."), ("R80.63.1.", "R80.63.2."),
                ("R157.62.18446744073709551615.", "R157.63.18446744073709551615."),
                ("S140.", "S141."), ("N384.", "S384."),
                ("R224.12.1.", "R224.12.2."), ("R224.12.", "R224.10."),
                ("B10.1.1.271", "B10.1.1.166"),
                ("B88.1.1.166 B104.1.1.166", "B104.1.1.166 B88.1.1.166"),
                ("K3PATH retry 2 ", "K3PATH retry 1 "), ("S256.", "S255.")):
            with self.subTest(source=source):
                self.assertIn(source, rows)
                with self.assertRaises(SystemExit):
                    check("default", rows.replace(source, replacement, 1))
        for bad in ("", rows + rows, rows.split("\n", 1)[1], rows.rstrip()[:-12],
                    self.payment_windows("snapshot")):
            with self.assertRaises(SystemExit):
                check("default", bad)
        # The first 224 reaches exactly 256. Without the post-payment
        # floor, the next STEP10 violates the bound at that very store.
        advance = check.__globals__["advance"]
        residual = advance(frozenset([204]), 224, 172)
        self.assertEqual(residual, {256})
        with self.assertRaises(SystemExit):
            advance(residual, 10, 0)
        self.assertEqual(advance(residual, 10, 10), {256})

    def write_log(self, path, names):
        with path.open("w", encoding="utf-8") as log:
            for name in names:
                stdout = self.linux if name == "evaluation_prepared_lifecycle" else ""
                if name.startswith("evaluation_join_inline_prepared_"):
                    route, kind = name.split("_")[-2:]
                    counts = "44 paid 40 commit 38" if kind == "kind1" else "35 paid 31 commit 29"
                    stdout = f"AUTO {route} {kind} begin {counts} denied 2"
                if name in k3["GROUPS"]:
                    family, part = k3["GROUPS"][name]
                    tags = {"paths": ("K3PATH",), "payments": ("CLAIM", "ACK", "PAID"),
                            "refusals": ("MAIN",)}.get(part, ())
                    rows = self.histories("recursive") + self.payment_windows("recursive")
                    stdout = "".join(line + "\n" for line in rows.splitlines()
                                     if line.partition(" ")[0] in tags)
                    stdout += f"GROUP {family} {part}\n"
                elif name.startswith("evaluation_join_prepared_init_"):
                    route = name.rsplit("_", 1)[-1]
                    stdout = self.histories(route) + self.payment_windows(route)
                print(json.dumps({"name": f"wirelog:{name}", "result": "OK", "stdout": stdout}), file=log)

    def test_batch_history(self):
        history = k3["batch_history"]
        name = "evaluation_join_inline_prepared_plain_kind0"
        line = "AUTO plain kind0 begin 35 paid 31 commit 29 denied 2"
        self.assertEqual(history(name, line + "\r\n"), line)
        for bad in ("", line + "\n" + line, line.replace("plain", "snapshot"),
                    line.replace("kind0", "kind1"), line.replace("35", "34"),
                    line.replace("31", "30"), line.replace("29", "30"),
                    line.replace("denied 2", "denied 1")):
            with self.assertRaises(SystemExit):
                history(name, bad)

    def test_prepared_profiles(self):
        profile = k3["prepared_profile"]
        c11 = ("windows", "msvc", "thread_c11.c")
        win32 = ("windows", "msvc", "thread_msvc.c")
        wide = ("prepared owner 416 B (7 steps), work 272 B (5 steps), owner thread id 16 B\n"
                "prepared unary turns 13 support 3328 original 256\n"
                "prepared JOIN turns 13 support 3328 original 256\n") + BATCH + REGISTRATION
        narrow = ("prepared owner 368 B (6 steps), work 240 B (4 steps), owner thread id 4 B\n"
                  "prepared unary turns 12 support 3072 original 256\n"
                  "prepared JOIN turns 12 support 3072 original 256\n") + BATCH + REGISTRATION
        self.assertIn("3328 total", profile(c11, wide))
        self.assertIn("3072 total", profile(win32, narrow.replace("\n", "\r\n")))
        for bad in ("", narrow, wide + wide, wide + BATCH, wide.replace(BATCH, ""),
                    wide + REGISTRATION, wide.replace(REGISTRATION, ""),
                    wide.replace("stop 6 samples 12", "stop 6 samples 11"),
                    wide.replace("samples 1 before 12 after 12", "samples 1 before 12 after 13"),
                    wide.replace("samples 12 before 20 after 21", "samples 12 before 20 after 22"),
                    wide.replace("stops 19", "stops 9"), wide.replace("delta 1", "delta 0"),
                    wide.replace("after 13", "after 12"), wide.replace("after 30", "after 31"),
                    wide.replace("before 20 after 21", "before 25 after 26"), wide.replace("5 steps", "4 steps"),
                    wide.replace("7 steps", "6 steps"), wide.replace("JOIN", "unary"),
                    wide.replace("3328", "3327", 1), wide.replace("original 256", "original 0")):
            with self.subTest(bad=bad), self.assertRaises(SystemExit):
                profile(c11, bad)

    def test_split_logs_aggregate_cleanly(self):
        with tempfile.TemporaryDirectory() as tmp:
            builddir = self.make_builddir(tmp)
            split = len(K3_TESTS) // 2
            self.write_log(builddir / "meson-logs" / "testlog.json", K3_TESTS[:split])
            self.write_log(builddir / "meson-logs" / "tsan-exempt.json", K3_TESTS[split:])
            with patch.dict(os.environ, {}, clear=True):
                actual = check_k3(builddir, {("linux", "gcc", "thread_posix.c")},
                                  extra_logs=("tsan-exempt",))
            self.assertEqual(actual, ("linux", "gcc", "thread_posix.c"))

    def test_join_groups_are_required(self):
        with tempfile.TemporaryDirectory() as tmp:
            builddir = self.make_builddir(tmp)
            path = builddir / "meson-logs" / "testlog.json"
            self.write_log(path, reversed(K3_TESTS))
            rows = [json.loads(line) for line in path.read_text(encoding="utf-8").splitlines()]
            expected = ("linux", "gcc", "thread_posix.c")
            with patch.dict(os.environ, {}, clear=True):
                self.assertEqual(check_k3(builddir, {expected}), expected)
            for name in k3["GROUPS"]:
                row = next(r for r in rows if r["name"] == f"wirelog:{name}")
                rest = [r for r in rows if r is not row]
                for mode, damaged in (
                    ("missing", []), ("duplicate", [row, row]),
                    ("failed", [dict(row, result="TIMEOUT")]),
                    ("wrong group", [dict(row, stdout="GROUP scalar wrong")]),
                    ("wrong evidence", [dict(row, stdout="BAD row\n" + row["stdout"])]),
                ):
                    with self.subTest(name=name, mode=mode), self.assertRaisesRegex(SystemExit, name):
                        path.write_text("".join(json.dumps(r) + "\n" for r in rest + damaged),
                                        encoding="utf-8")
                        check_k3(builddir, {expected})

    def test_missing_extra_log_fails_closed(self):
        with tempfile.TemporaryDirectory() as tmp:
            builddir = self.make_builddir(tmp)
            self.write_log(builddir / "meson-logs" / "testlog.json", K3_TESTS)
            with (
                patch.dict(os.environ, {}, clear=True),
                self.assertRaisesRegex(SystemExit, "missing test log"),
            ):
                check_k3(builddir, {("linux", "gcc", "thread_posix.c")},
                         extra_logs=("tsan-exempt",))

    def test_duplicate_test_across_logs_fails_closed(self):
        with tempfile.TemporaryDirectory() as tmp:
            builddir = self.make_builddir(tmp)
            self.write_log(builddir / "meson-logs" / "testlog.json", K3_TESTS)
            self.write_log(builddir / "meson-logs" / "tsan-exempt.json", [K3_TESTS[0]])
            with (
                patch.dict(os.environ, {}, clear=True),
                self.assertRaisesRegex(SystemExit, "duplicate result"),
            ):
                check_k3(builddir, {("linux", "gcc", "thread_posix.c")},
                         extra_logs=("tsan-exempt",))

    def test_duplicate_extra_log_names_fail_closed(self):
        with tempfile.TemporaryDirectory() as tmp:
            builddir = self.make_builddir(tmp)
            self.write_log(builddir / "meson-logs" / "testlog.json", K3_TESTS)
            self.write_log(builddir / "meson-logs" / "tsan-exempt.json", [])
            with patch.dict(os.environ, {}, clear=True):
                for extra in (("testlog",), ("tsan-exempt", "tsan-exempt")):
                    with (
                        self.subTest(extra=extra),
                        self.assertRaisesRegex(SystemExit, "duplicate test log"),
                    ):
                        check_k3(builddir, {("linux", "gcc", "thread_posix.c")},
                                 extra_logs=extra)

    def test_invalid_extra_log_paths_fail_closed(self):
        with tempfile.TemporaryDirectory() as tmp:
            builddir = self.make_builddir(tmp)
            self.write_log(builddir / "meson-logs" / "testlog.json", K3_TESTS)
            with patch.dict(os.environ, {}, clear=True):
                for bad in ("", "../testlog", "sub/tsan-exempt", "sub\\tsan-exempt", ".."):
                    with (
                        self.subTest(bad=bad),
                        self.assertRaisesRegex(SystemExit, "invalid extra log name"),
                    ):
                        check_k3(builddir, {("linux", "gcc", "thread_posix.c")},
                                 extra_logs=(bad,))

    def test_find_mingw_gcc_prefers_path_then_fallbacks_then_none(self):
        with tempfile.TemporaryDirectory() as tmp:
            path_dir = Path(tmp) / "on-path"
            fallback_dir = Path(tmp) / "fallback"
            for directory in (path_dir, fallback_dir):
                directory.mkdir(parents=True)
                exe = directory / ("gcc.exe" if os.name == "nt" else "gcc")
                exe.touch()
                exe.chmod(0o755)
            path_gcc = find_mingw_gcc(path_env=str(path_dir), fallback_dirs=(fallback_dir,))
            self.assertEqual(Path(path_gcc).parent, path_dir)
            fallback_gcc = find_mingw_gcc(path_env="", fallback_dirs=(fallback_dir,))
            self.assertEqual(Path(fallback_gcc).parent, fallback_dir)
            self.assertIsNone(find_mingw_gcc(path_env="", fallback_dirs=(Path(tmp) / "missing",)))


if __name__ == "__main__":
    unittest.main()
