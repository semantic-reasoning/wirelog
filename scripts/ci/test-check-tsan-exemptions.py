#!/usr/bin/env python3
"""Selftest for scripts/ci/check-tsan-exemptions.py (#2473).

The checker is what lets the PR TSan lanes skip a Meson suite: it must fail
whenever a skipped test could have created a thread, whenever the probe could
not have seen one, and whenever a TSan lane skipped a registration other than
the one the plain build probed.  prove checks the probe records and writes
the proof; match checks each lane against it.  Each case below is one of
those ways.  The
strace stand-in is a Python script run through sys.executable, never a
shebang, and fixtures are .txt/.json files, so the test runs on every leg.
"""

from pathlib import Path
import json
import os
import signal
import subprocess
import sys
import tempfile
import unittest


SCRIPT = Path(__file__).resolve().parent / "check-tsan-exemptions.py"
SUITE = "tsan-pr-exempt"
CONTROL = "wirelog:threaded_control"
SHA, RUN_ID, ATTEMPT = "0123abcd", "4747", "2"

THREAD_CLONE3 = ("100 clone3({flags=CLONE_VM|CLONE_FS|CLONE_FILES|CLONE_SIGHAND|"
                 "CLONE_THREAD|CLONE_SYSVSEM|CLONE_SETTLS, child_tid=0x1, "
                 "exit_signal=0, stack=0x2, stack_size=0x7fff80, tls=0x3} => "
                 "{parent_tid=[101]}, 88) = 101")
THREAD_CLONE = ("100 clone(child_stack=0x7f, flags=CLONE_VM|CLONE_FS|CLONE_FILES|"
                "CLONE_SIGHAND|CLONE_THREAD|CLONE_SYSVSEM|CLONE_SETTLS, "
                "parent_tid=[101], tls=0x7f, child_tidptr=0x7f) = 101")
FORK = ("100 clone(child_stack=NULL, flags=CLONE_CHILD_CLEARTID|CLONE_CHILD_SETTID|"
        "SIGCHLD, child_tidptr=0x7f) = 102")
EXITED = "100 +++ exited with 0 +++"

STUB_STRACE = r'''
import subprocess
import sys
args = sys.argv[1:]
out = args[args.index("-o") + 1]
command = args[args.index("--") + 1:]
proc = subprocess.run(command)
with open(out, "w", encoding="utf-8") as handle:
    handle.write("100 +++ exited with %d +++\n" % proc.returncode)
sys.exit(proc.returncode)
'''


def temp_directory():
    parent = (Path.home() / ".tmp").resolve()
    parent.mkdir(parents=True, exist_ok=True)
    return tempfile.TemporaryDirectory(prefix="ci-tsan-exempt-", dir=parent)


def registration(build, name, args, suites=("unit",)):
    return {"name": name, "cmd": [f"{build}/tests/test_x", *args],
            "env": {"LD_LIBRARY_PATH": f"{build}/subprojects/x"},
            "workdir": None, "protocol": "exitcode", "timeout": 30,
            "suite": [f"wirelog:{s}" for s in suites]}


def normalised(name, args):
    return {"name": f"wirelog:{name}", "exe": "test_x", "args": list(args),
            "env": {"LD_LIBRARY_PATH": "@BUILD@/subprojects/x"},
            "workdir": None, "protocol": "exitcode"}


def run_cli(*args, env=None):
    return subprocess.run([sys.executable, str(SCRIPT), *map(str, args)],
                          capture_output=True, text=True, encoding="utf-8",
                          env=env)


class Fixture:
    """A plain build with two exempt tests and one threaded control."""

    def __init__(self, root):
        self.root = Path(root)
        self.build = str(self.root / "build")
        self.probe = self.root / "probe"
        self.probe.mkdir()
        self.tests = [
            registration(self.build, "cuts_0", ["cuts", "0"], ("unit", SUITE)),
            registration(self.build, "cuts_1", ["cuts", "1"], ("unit", "tsan", SUITE)),
            registration(self.build, "threaded_control", ["control"]),
            registration(self.build, "other", ["other"]),
        ]
        self.traces = {"cuts_0": [FORK, EXITED], "cuts_1": [EXITED],
                       "threaded_control": [THREAD_CLONE3, EXITED]}
        self.rcs = {}
        self.tsan = {"gcc": [normalised("cuts_0", ["cuts", "0"]),
                             normalised("cuts_1", ["cuts", "1"])],
                     "clang": [normalised("cuts_0", ["cuts", "0"]),
                               normalised("cuts_1", ["cuts", "1"])]}
        self.no_suite = [SUITE]
        # Further probe records: (registration name, trace lines).
        self.extra = []
        self.manifest = {}
        self.proof = self.root / "proof" / "proof.json"

    def write(self):
        (self.root / "introspect.json").write_text(json.dumps(self.tests),
                                                   encoding="utf-8")
        for index, test in enumerate(self.tests):
            if test["name"] not in self.traces:
                continue
            trace = self.probe / f"r{index}.trace.txt"
            trace.write_text("".join(line + "\n" for line in self.traces[test["name"]]),
                             encoding="utf-8")
            record = {"argv": test["cmd"], "returncode": self.rcs.get(test["name"], 0),
                      "trace": trace.name}
            (self.probe / f"r{index}.json").write_text(json.dumps(record),
                                                       encoding="utf-8")
        for index, (name, lines) in enumerate(self.extra):
            test = next(t for t in self.tests if t["name"] == name)
            trace = self.probe / f"x{index}.trace.txt"
            trace.write_text("".join(line + "\n" for line in lines), encoding="utf-8")
            (self.probe / f"x{index}.json").write_text(json.dumps(
                {"argv": test["cmd"], "returncode": 0, "trace": trace.name}),
                encoding="utf-8")
        dirs = []
        for compiler, rows in self.tsan.items():
            out = self.root / "evidence" / f"tsan-{compiler}-shard-1"
            out.mkdir(parents=True, exist_ok=True)
            manifest = {"compiler": compiler, "no_suite": self.no_suite,
                        "sha": SHA, "run_id": RUN_ID, "run_attempt": "1"}
            manifest.update(self.manifest.get(compiler, {}))
            (out / "manifest.json").write_text(json.dumps(manifest), encoding="utf-8")
            (out / "excluded-registrations.json").write_text(json.dumps(rows),
                                                             encoding="utf-8")
            dirs.append(out)
        return dirs

    def prove(self, sha=SHA, run_id=RUN_ID, attempt=ATTEMPT):
        self.dirs = self.write()
        return run_cli("prove", "--introspect", self.root / "introspect.json",
                       "--builddir", self.build, "--probe", self.probe,
                       "--suite", SUITE, "--control", CONTROL, "--out", self.proof,
                       "--sha", sha, "--run-id", run_id, "--run-attempt", attempt)

    def match(self, lanes=True, sha=SHA, run_id=RUN_ID, attempt=ATTEMPT):
        args = ["match", "--proof", self.proof, "--sha", sha, "--run-id", run_id,
                "--run-attempt", attempt]
        for d in (self.dirs if lanes else []):
            args += ["--evidence", d]
        return run_cli(*args)

    def verify(self, lanes=True):
        """prove, then match: the result of the first that fails."""
        proc = self.prove()
        proc.stage = "prove"
        if proc.returncode != 0:
            return proc
        proc = self.match(lanes)
        proc.stage = "match"
        return proc


class VerifyBase(unittest.TestCase):
    def setUp(self):
        self._tmp = temp_directory()
        self.fixture = Fixture(self._tmp.name)

    def tearDown(self):
        self._tmp.cleanup()

    def assert_rejected(self, message, stage="prove"):
        proc = self.fixture.verify()
        self.assertEqual(proc.returncode, 1, proc.stdout + proc.stderr)
        self.assertIn(message, proc.stderr)
        self.assertEqual(proc.stage, stage, proc.stderr)
        if stage == "prove":
            self.assertFalse(self.fixture.proof.exists(),
                             "a rejected prove must leave no proof file")


class VerifyTests(VerifyBase):
    def test_thread_free_exemptions_pass(self):
        proc = self.fixture.prove()
        self.assertEqual(proc.returncode, 0, proc.stderr)
        self.assertIn("2 tests in suite tsan-pr-exempt created no thread", proc.stdout)
        proc = self.fixture.match()
        self.assertEqual(proc.returncode, 0, proc.stderr)
        self.assertIn("TSan lanes (gcc, clang) excluded exactly the 2 tests", proc.stdout)

    def test_clone3_thread_is_rejected(self):
        self.fixture.traces["cuts_1"] = [THREAD_CLONE3, EXITED]
        self.assert_rejected("wirelog:cuts_1 created a thread")

    def test_clone_thread_is_rejected(self):
        self.fixture.traces["cuts_0"] = [THREAD_CLONE, EXITED]
        self.assert_rejected("wirelog:cuts_0 created a thread")

    def test_thread_in_a_child_process_is_rejected(self):
        child = THREAD_CLONE3.replace("100 ", "102 ", 1)
        self.fixture.traces["cuts_0"] = [FORK, child, "102 +++ exited with 0 +++", EXITED]
        self.assert_rejected("wirelog:cuts_0 created a thread")

    def test_control_without_a_thread_means_the_probe_is_blind(self):
        self.fixture.traces["threaded_control"] = [EXITED]
        self.assert_rejected("control wirelog:threaded_control created no thread")

    def test_unreadable_source_directory_is_rejected(self):
        info = Path(self.fixture.build) / "meson-info"
        info.mkdir(parents=True)
        for content in ("{}", '{"directories": null}', "not json"):
            with self.subTest(content=content):
                (info / "meson-info.json").write_text(content, encoding="utf-8")
                self.assert_rejected("cannot read the source directory")

    def test_missing_control_is_rejected(self):
        del self.fixture.traces["threaded_control"]
        self.assert_rejected("control wirelog:threaded_control was not probed")

    def test_exempt_control_is_rejected(self):
        self.fixture.tests[2]["suite"].append(f"wirelog:{SUITE}")
        self.assert_rejected("control wirelog:threaded_control is in suite")

    def test_trace_without_exit_record_is_rejected(self):
        self.fixture.traces["cuts_1"] = []
        self.assert_rejected("wirelog:cuts_1: trace has no exit record")

    def test_unprobed_exemption_is_rejected(self):
        del self.fixture.traces["cuts_0"]
        self.assert_rejected("wirelog:cuts_0 was not probed")

    def test_failing_exemption_is_rejected(self):
        self.fixture.rcs["cuts_0"] = 77
        self.assert_rejected("wirelog:cuts_0 exited 77")

    def test_shared_command_line_is_rejected(self):
        self.fixture.tests[1]["cmd"] = list(self.fixture.tests[0]["cmd"])
        self.assert_rejected("share a command line")

    def test_empty_suite_is_rejected(self):
        for test in self.fixture.tests:
            test["suite"] = [s for s in test["suite"] if not s.endswith(SUITE)]
        self.fixture.tsan = {"gcc": [], "clang": []}
        self.assert_rejected("no test is in suite")

    def test_tsan_registration_with_other_arguments_is_rejected(self):
        self.fixture.tsan["clang"][1] = normalised("cuts_1", ["cuts", "1", "extra"])
        self.assert_rejected("clang TSan excluded registrations differ", stage="match")

    def test_tsan_lane_excluding_another_test_is_rejected(self):
        self.fixture.tsan["gcc"].append(normalised("other", ["other"]))
        self.assert_rejected("gcc TSan excluded registrations differ", stage="match")

    def test_tsan_lane_without_the_suite_is_rejected(self):
        self.fixture.no_suite = []
        self.assert_rejected("did not exclude suite tsan-pr-exempt", stage="match")


class RecordTests(VerifyBase):
    def test_no_tsan_lane_evidence_is_rejected(self):
        proc = self.fixture.verify(lanes=False)
        self.assertEqual(proc.returncode, 1)
        self.assertEqual(proc.stage, "match")
        self.assertIn("no TSan lane evidence given", proc.stderr)

    def test_exemption_probed_twice_is_rejected(self):
        # A second run that did create a thread must not hide behind the first.
        self.fixture.extra.append(("cuts_1", [THREAD_CLONE3, EXITED]))
        self.assert_rejected("wirelog:cuts_1 was probed 2 times")

    def test_control_probed_twice_is_rejected(self):
        self.fixture.extra.append(("threaded_control", [EXITED]))
        self.assert_rejected("control wirelog:threaded_control was not probed exactly once")


def load_modules():
    import importlib.util
    modules = []
    for name in ("check-tsan-exemptions.py", "check-test-shards.py"):
        spec = importlib.util.spec_from_file_location(
            name.replace("-", "_")[:-3], SCRIPT.parent / name)
        module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(module)
        modules.append(module)
    return modules


class ProofTests(VerifyBase):
    """The proof file is the only thing the lanes see of the probe."""

    def proven(self):
        proc = self.fixture.prove()
        self.assertEqual(proc.returncode, 0, proc.stderr)
        return json.loads(self.fixture.proof.read_text(encoding="utf-8"))

    def rewrite(self, **changes):
        proof = self.proven()
        proof.update(changes)
        self.fixture.proof.write_text(json.dumps(proof), encoding="utf-8")

    def assert_match_rejected(self, message, **kwargs):
        proc = self.fixture.match(**kwargs)
        self.assertEqual(proc.returncode, 1, proc.stdout + proc.stderr)
        self.assertIn(message, proc.stderr)

    def test_proof_records_the_suite_registrations(self):
        proof = self.proven()
        self.assertEqual(proof["format"], "wirelog-tsan-exemption-proof/1")
        self.assertEqual((proof["result"], proof["suite"], proof["control"]),
                         ("proven", SUITE, CONTROL))
        self.assertEqual((proof["sha"], proof["run_id"], proof["run_attempt"]),
                         (SHA, RUN_ID, ATTEMPT))
        self.assertEqual(proof["tests"], 2)
        self.assertEqual(proof["registrations"], [normalised("cuts_0", ["cuts", "0"]),
                                                  normalised("cuts_1", ["cuts", "1"])])

    def test_prove_removes_a_stale_proof(self):
        self.proven()
        self.fixture.traces["cuts_1"] = [THREAD_CLONE3, EXITED]
        proc = self.fixture.prove()
        self.assertEqual(proc.returncode, 1)
        self.assertFalse(self.fixture.proof.exists())

    def test_missing_proof_is_rejected(self):
        self.fixture.dirs = self.fixture.write()
        self.assert_match_rejected("no exemption proof")

    def test_unreadable_proof_is_rejected(self):
        self.proven()
        self.fixture.proof.write_text("{", encoding="utf-8")
        self.assert_match_rejected("no exemption proof")

    def test_wrong_format_is_rejected(self):
        self.rewrite(format="wirelog-tsan-exemption-proof/0")
        self.assert_match_rejected("exemption proof is not")

    def test_unproven_result_is_rejected(self):
        self.rewrite(result="failed")
        self.assert_match_rejected("does not record a proven result")

    def test_proof_without_registrations_is_rejected(self):
        for changes in ({"registrations": []}, {"registrations": [], "tests": 0},
                        {"tests": 3}, {"suite": ""}):
            with self.subTest(**changes):
                self.rewrite(**changes)
                self.assert_match_rejected("records no suite or registrations")

    def test_proof_from_another_commit_or_run_is_rejected(self):
        self.proven()
        for kwargs in ({"sha": "feed"}, {"run_id": "1"}):
            with self.subTest(**kwargs):
                self.assert_match_rejected(
                    "exemption proof belongs to another commit or workflow run", **kwargs)

    def test_proof_from_a_later_attempt_is_rejected(self):
        self.proven()
        self.assert_match_rejected("invalid run attempt", attempt="1")
        proc = self.fixture.match(attempt="3")
        self.assertEqual(proc.returncode, 0, proc.stderr)

    def test_lane_evidence_from_another_commit_is_rejected(self):
        self.fixture.manifest["gcc"] = {"sha": "feed"}
        self.proven()
        self.assert_match_rejected("gcc TSan evidence belongs to another commit")

    def test_lane_evidence_from_another_run_is_rejected(self):
        self.fixture.manifest["clang"] = {"run_id": "1"}
        self.proven()
        self.assert_match_rejected("clang TSan evidence belongs to another commit")

    def test_lane_excluding_fewer_tests_is_rejected(self):
        del self.fixture.tsan["gcc"][0]
        self.proven()
        self.assert_match_rejected("gcc TSan excluded registrations differ")

    def test_lane_without_a_manifest_is_rejected(self):
        self.proven()
        (self.fixture.dirs[1] / "manifest.json").unlink()
        self.assert_match_rejected("cannot read TSan manifest")

    def test_proof_with_an_invalid_attempt_is_rejected(self):
        for attempt in ("0", "x", ""):
            with self.subTest(attempt=attempt):
                self.rewrite(run_attempt=attempt)
                self.assert_match_rejected("invalid run attempt")

    def test_the_same_lane_twice_is_rejected(self):
        self.proven()
        self.fixture.dirs = [self.fixture.dirs[0], self.fixture.dirs[0]]
        self.assert_match_rejected("gcc TSan evidence given twice")

    def test_proof_sorts_registrations_by_name(self):
        self.fixture.tests[0], self.fixture.tests[1] = self.fixture.tests[1], self.fixture.tests[0]
        names = [r["name"] for r in self.proven()["registrations"]]
        self.assertEqual(names, ["wirelog:cuts_0", "wirelog:cuts_1"])

    def test_lane_rows_are_compared_in_name_order(self):
        self.fixture.tsan["gcc"].reverse()
        self.proven()
        proc = self.fixture.match()
        self.assertEqual(proc.returncode, 0, proc.stderr)


class NormalFormTests(unittest.TestCase):
    def normal_forms(self, build, source, entry):
        (build / "meson-info").mkdir(parents=True, exist_ok=True)
        (build / "meson-info" / "meson-info.json").write_text(json.dumps(
            {"directories": {"source": str(source)}}), encoding="utf-8")
        ours, theirs = load_modules()
        return (ours.normalise(entry, ours.build_roots(str(build))),
                theirs.normalise_registration(entry, theirs.build_roots(str(build))))

    def test_build_inside_the_checkout(self):
        # CI's layout: the build directory is nested in the checkout, so the
        # longer build root must be replaced before the source root.
        with temp_directory() as tmp:
            source = Path(tmp).resolve() / "src"
            build = source / "builddir"
            entry = registration(str(build), "cuts_0", ["cuts"], ("unit", SUITE))
            entry["env"] = {"LD_LIBRARY_PATH": f"{build}/subprojects/y:{build}/subprojects/x"}
            ours, theirs = self.normal_forms(build, source, entry)
            self.assertEqual(ours, theirs)
            self.assertEqual(ours["env"], {"LD_LIBRARY_PATH":
                                           "@BUILD@/subprojects/x:@BUILD@/subprojects/y"})

    def test_both_checkers_normalise_alike(self):
        modules = load_modules()
        with temp_directory() as tmp:
            build = Path(tmp) / "build"
            (build / "meson-info").mkdir(parents=True)
            source = Path(tmp) / "src"
            (build / "meson-info" / "meson-info.json").write_text(json.dumps(
                {"directories": {"source": str(source)}}), encoding="utf-8")
            entry = registration(str(build.resolve()), "cuts_0",
                                 ["--data", f"{source.resolve()}/data.csv"], ("unit", SUITE))
            entry["workdir"] = f"{source.resolve()}/tests"
            ours = modules[0].normalise(entry, modules[0].build_roots(str(build)))
            theirs = modules[1].normalise_registration(entry, modules[1].build_roots(str(build)))
            self.assertEqual(ours, theirs)
            self.assertEqual(ours["args"], ["--data", "@SOURCE@/data.csv"])
            self.assertEqual(ours["workdir"], "@SOURCE@/tests")
            self.assertEqual(ours["env"], {"LD_LIBRARY_PATH": "@BUILD@/subprojects/x"})


class WrapTests(unittest.TestCase):
    def test_wrap_records_argv_status_and_trace(self):
        with temp_directory() as tmp:
            tmp = Path(tmp)
            stub = tmp / "strace_stub.py"
            stub.write_text(STUB_STRACE, encoding="utf-8")
            probe = tmp / "probe"
            env = dict(os.environ, WL_TSAN_EXEMPT_PROBE_DIR=str(probe))
            command = [sys.executable, "-c", "import sys; sys.exit(3)"]
            proc = run_cli("wrap", "--strace", sys.executable, "--strace", stub,
                           "--", *command, env=env)
            self.assertEqual(proc.returncode, 3, proc.stderr)
            records = list(probe.glob("*.json"))
            self.assertEqual(len(records), 1)
            record = json.loads(records[0].read_text(encoding="utf-8"))
            self.assertEqual(record["argv"], command)
            self.assertEqual(record["returncode"], 3)
            trace = probe / record["trace"]
            self.assertEqual(trace.read_text(encoding="utf-8"), "100 +++ exited with 3 +++\n")

    @unittest.skipUnless(hasattr(signal, "SIGKILL"), "POSIX signals")
    def test_wrap_dies_of_the_signal_that_killed_the_test(self):
        # SIGPIPE is ignored by Python unless the wrapper resets it; SIGKILL
        # cannot be reset at all.
        for name in ("SIGTERM", "SIGPIPE", "SIGKILL"):
            with self.subTest(signal=name), temp_directory() as tmp:
                tmp = Path(tmp)
                stub = tmp / "strace_stub.py"
                stub.write_text(STUB_STRACE.replace(
                    "sys.exit(proc.returncode)",
                    "import os, signal\nsignal.signal(signal.SIGPIPE, signal.SIG_DFL)\n"
                    f"os.kill(os.getpid(), signal.{name})"), encoding="utf-8")
                env = dict(os.environ, WL_TSAN_EXEMPT_PROBE_DIR=str(tmp / "probe"))
                proc = run_cli("wrap", "--strace", sys.executable, "--strace", stub,
                               "--", sys.executable, "-c", "pass", env=env)
                self.assertEqual(proc.returncode, -getattr(signal, name), proc.stderr)

    def test_wrap_without_probe_directory_fails(self):
        env = {k: v for k, v in os.environ.items() if k != "WL_TSAN_EXEMPT_PROBE_DIR"}
        proc = run_cli("wrap", "--", sys.executable, "-c", "pass", env=env)
        self.assertNotEqual(proc.returncode, 0)
        self.assertIn("WL_TSAN_EXEMPT_PROBE_DIR", proc.stderr)


if __name__ == "__main__":
    unittest.main()
