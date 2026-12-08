#!/usr/bin/env python3
"""Selftest for scripts/ci/check-test-shards.py (#2397).

The checker is the only evidence that a sharded `meson test --slice K/N`
lane ran every registered test exactly once, so each rejection below is a
way a shard could silently drop or duplicate suite work.  The checker takes
every CI-provided value (commit SHA, run attempt, step-summary path) as an
explicit argument and reads no GitHub environment variable, so this test --
which itself runs inside CI jobs -- cannot write into a real job summary or
depend on the hosting run.  The Meson stand-in is a Python script invoked
through sys.executable, never a shebang, so the test runs on the MSVC leg.
"""

from pathlib import Path
import importlib.util
import json
import subprocess
import sys
import tempfile
import unittest


SCRIPT = Path(__file__).resolve().parent / "check-test-shards.py"
SPEC = importlib.util.spec_from_file_location("check_test_shards", SCRIPT)
shards = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(shards)

SHA = "0123456789abcdef0123456789abcdef01234567"
FULL = ["unit - wirelog:alpha", "abi - wirelog:beta", "wirelog:gamma",
        "unit+tsan - wirelog:delta", "tidy - wirelog:epsilon",
        "abi - wirelog:zeta", "unit - wirelog:eta"]

STUB_MESON = r'''
import json
import sys
args = sys.argv[1:]
full = [line for line in open(sys.argv[1], encoding="utf-8").read().splitlines()]
args = args[1:]
if "--version" in args:
    print("1.10.1")
    sys.exit(0)


def suites(line):
    return line.split(" - ")[0].split("+") if " - " in line else []


import os
here = os.path.dirname(sys.argv[1])


def flag(name):
    path = os.path.join(here, name)
    return open(path, encoding="utf-8").read() if os.path.exists(path) else None


if args[:2] == ["introspect", "--tests"]:
    build = args[2]
    rows = [{
        "name": line.split(":")[-1], "suite": ["wirelog:" + s for s in suites(line)],
        "cmd": [build + "/tests/test_" + line.split(":")[-1], "a b"]
        + ([flag("source-arg")] if flag("source-arg") else []),
        "env": {"LD_LIBRARY_PATH": build + "/subprojects/y:" + build + "/subprojects/x"},
        "workdir": None,
        "protocol": "exitcode", "timeout": 30} for line in full]
    duplicate = flag("duplicate-introspect")
    rows += [dict(r) for r in rows if r["name"] == duplicate]
    print(json.dumps(rows))
    sys.exit(0)
assert args[:1] == ["test"] and "--list" in args, args
names = full
for i, arg in enumerate(args):
    if arg == "--no-suite":
        names = [n for n in names if args[i + 1] not in suites(n)]
        over = flag("overexclude")
        names = [n for n in names if not n.endswith(":" + str(over))]
        if flag("reorder"):
            names = names[::-1]
if "--slice" in args:
    k, n = map(int, args[args.index("--slice") + 1].split("/"))
    names = names[k - 1::n]
for name in names:
    print(name)
'''


def temp_directory():
    # CI fixtures follow the perf helpers' HOME temp policy on every platform.
    parent = (Path.home() / ".tmp").resolve()
    parent.mkdir(parents=True, exist_ok=True)
    return tempfile.TemporaryDirectory(prefix="ci-test-shards-", dir=parent)


def write_lines(path, lines):
    path.write_text("".join(line + "\n" for line in lines), encoding="utf-8",
                    newline="")


def result_row(name, start, result="OK", duration=2.0):
    return {"name": name, "result": result, "starttime": start,
            "duration": duration, "returncode": 0, "command": ["x"],
            "env": {"SECRET": "must-not-be-copied"}, "stdo": "noise"}


class Fixture:
    """Build an N-shard evidence tree as the workflow would leave it."""

    def __init__(self, root, count=3, full=FULL):
        self.root = Path(root)
        self.count = count
        self.full = list(full)

    def shard_dir(self, k):
        return self.root / "evidence" / f"linux-clang-shard-{k}"

    def build(self, mutate=None):
        for k in range(1, self.count + 1):
            out = self.shard_dir(k)
            out.mkdir(parents=True)
            assigned = self.full[k - 1::self.count]
            write_lines(out / "full.txt", self.full)
            write_lines(out / "slice.txt", assigned)
            manifest = {"shard": k, "count": self.count, "sha": SHA,
                        "run_attempt": "1", "meson_version": "1.10.1",
                        "full_tests": len(self.full),
                        "slice_tests": len(assigned)}
            (out / "manifest.json").write_text(json.dumps(manifest),
                                               encoding="utf-8")
            rows = [shards.trim(result_row(n, 1000.0 + 3 * i))
                    for i, n in enumerate(assigned)]
            write_lines(out / "results.jsonl", [json.dumps(r) for r in rows])
        if mutate:
            mutate(self)
        return self.root / "evidence"


def run_cli(*args):
    return subprocess.run([sys.executable, str(SCRIPT), *map(str, args)],
                          capture_output=True, text=True, encoding="utf-8",
                          env=clean_env())


def clean_env():
    import os
    env = dict(os.environ)
    for key in ("GITHUB_STEP_SUMMARY", "GITHUB_SHA", "GITHUB_RUN_ATTEMPT"):
        env.pop(key, None)
    return env


class AggregateTests(unittest.TestCase):
    def setUp(self):
        self._tmp = temp_directory()
        self.tmp = Path(self._tmp.name)
        self.fixture = Fixture(self.tmp)

    def tearDown(self):
        self._tmp.cleanup()

    def aggregate(self, evidence, count=3, sha=SHA, summary=None):
        args = ["aggregate", "--count", count, "--sha", sha]
        if summary is not None:
            args += ["--summary", summary]
        return run_cli(*args, evidence)

    def assert_rejected(self, mutate, message, count=3):
        evidence = self.fixture.build(mutate)
        proc = self.aggregate(evidence, count=count)
        self.assertEqual(proc.returncode, 1, proc.stdout + proc.stderr)
        self.assertIn(message, proc.stderr)

    def test_complete_partition_passes_and_reports(self):
        evidence = self.fixture.build()
        summary = self.tmp / "summary.md"
        summary.write_text("previous\n", encoding="utf-8")
        proc = self.aggregate(evidence, summary=summary)
        self.assertEqual(proc.returncode, 0, proc.stdout + proc.stderr)
        self.assertIn("Linux Clang shards: 7 tests in 3 shards", proc.stdout)
        self.assertIn("| 1 | 3 | 3 |", proc.stdout)
        self.assertIn("| 3 | 2 | 2 |", proc.stdout)
        text = summary.read_text(encoding="utf-8")
        self.assertTrue(text.startswith("previous\n"), "summary must be appended")
        self.assertIn("| 1 | 3 | 3 |", text)

    def test_no_summary_written_without_argument(self):
        evidence = self.fixture.build()
        proc = self.aggregate(evidence)
        self.assertEqual(proc.returncode, 0, proc.stderr)
        self.assertEqual(sorted(p.name for p in self.tmp.iterdir()), ["evidence"])

    def test_test_missing_from_every_shard(self):
        def drop(f):
            sd = f.shard_dir(2)
            write_lines(sd / "slice.txt", f.full[1::3][:-1])
        self.assert_rejected(drop, "slice")

    def test_missing_execution_is_rejected(self):
        def drop(f):
            sd = f.shard_dir(1)
            rows = (sd / "results.jsonl").read_text(encoding="utf-8").splitlines()
            write_lines(sd / "results.jsonl", rows[:-1])
        self.assert_rejected(drop, "not executed")

    def test_duplicate_execution_is_rejected(self):
        def dup(f):
            sd = f.shard_dir(1)
            rows = (sd / "results.jsonl").read_text(encoding="utf-8").splitlines()
            write_lines(sd / "results.jsonl", rows + rows[:1])
        self.assert_rejected(dup, "more than once")

    def test_extra_execution_is_rejected(self):
        def extra(f):
            sd = f.shard_dir(3)
            rows = (sd / "results.jsonl").read_text(encoding="utf-8").splitlines()
            rows.append(json.dumps(shards.trim(result_row(f.full[0], 5.0))))
            write_lines(sd / "results.jsonl", rows)
        self.assert_rejected(extra, "not assigned")

    def test_test_assigned_to_two_shards(self):
        def overlap(f):
            sd = f.shard_dir(2)
            write_lines(sd / "slice.txt", f.full[1::3] + [f.full[0]])
        self.assert_rejected(overlap, "slice")

    def test_shards_disagree_on_full_list(self):
        def disagree(f):
            write_lines(f.shard_dir(3) / "full.txt", f.full[:-1])
        self.assert_rejected(disagree, "full test list differs")

    def test_duplicate_full_names(self):
        self.fixture.full = FULL + [FULL[0]]
        self.assert_rejected(None, "duplicate")

    def test_empty_full_list(self):
        self.fixture.full = []
        self.fixture.count = 3
        self.assert_rejected(None, "empty")

    def test_missing_shard_directory(self):
        import shutil
        self.assert_rejected(lambda f: shutil.rmtree(f.shard_dir(2)),
                             "expected shards 1..3")

    def test_extra_shard_directory(self):
        self.assert_rejected(None, "expected shards 1..2", count=2)

    def test_folder_suffix_must_match_manifest(self):
        def swap(f):
            a, b, t = f.shard_dir(1), f.shard_dir(2), f.root / "evidence" / "tmp"
            a.rename(t)
            b.rename(a)
            t.rename(b)
        self.assert_rejected(swap, "folder")

    def test_count_mismatch(self):
        def recount(f):
            path = f.shard_dir(1) / "manifest.json"
            data = json.loads(path.read_text(encoding="utf-8"))
            data["count"] = 4
            path.write_text(json.dumps(data), encoding="utf-8")
        self.assert_rejected(recount, "count")

    def test_sha_mismatch(self):
        def resha(f):
            path = f.shard_dir(3) / "manifest.json"
            data = json.loads(path.read_text(encoding="utf-8"))
            data["sha"] = "f" * 40
            path.write_text(json.dumps(data), encoding="utf-8")
        self.assert_rejected(resha, "sha")

    def test_failed_result_is_rejected(self):
        def fail(f):
            sd = f.shard_dir(2)
            rows = [json.loads(r) for r in
                    (sd / "results.jsonl").read_text(encoding="utf-8").splitlines()]
            rows[0]["result"] = "TIMEOUT"
            write_lines(sd / "results.jsonl", [json.dumps(r) for r in rows])
        self.assert_rejected(fail, "TIMEOUT")

    def test_missing_results_is_rejected(self):
        self.assert_rejected(lambda f: (f.shard_dir(1) / "results.jsonl").unlink(),
                             "results.jsonl")

    def test_corrupt_results_is_rejected(self):
        def corrupt(f):
            (f.shard_dir(1) / "results.jsonl").write_text("{not json\n",
                                                          encoding="utf-8")
        self.assert_rejected(corrupt, "results.jsonl")


class PlanVerifyTests(unittest.TestCase):
    def setUp(self):
        self._tmp = temp_directory()
        self.tmp = Path(self._tmp.name)
        self.setUp_files()

    def setUp_files(self):
        self.listing = self.tmp / "listing.txt"
        write_lines(self.listing, FULL)
        self.stub = self.tmp / "meson_stub.py"
        self.stub.write_text(STUB_MESON, encoding="utf-8")

    def tearDown(self):
        self._tmp.cleanup()

    def meson(self):
        return ["--meson", sys.executable, "--meson", self.stub,
                "--meson", self.listing]

    def plan(self, k, count=3, out=None, *, provenance=(), attempt="2"):
        out = out or self.tmp / f"shard-{k}"
        return run_cli("plan", "--builddir", self.tmp, "--shard", k,
                       "--count", count, "--sha", SHA, "--run-attempt", attempt, *provenance,
                       "--out", out, *self.meson()), out

    def write_testlog(self, names, extra=None):
        path = self.tmp / "testlog.json"
        rows = [result_row(n, 10.0 + i) for i, n in enumerate(names)]
        write_lines(path, [json.dumps(r) for r in rows] + (extra or []))
        return path

    def test_plan_records_slice_and_manifest(self):
        proc, out = self.plan(2)
        self.assertEqual(proc.returncode, 0, proc.stderr)
        self.assertEqual((out / "slice.txt").read_text(encoding="utf-8").splitlines(),
                         FULL[1::3])
        self.assertEqual((out / "full.txt").read_text(encoding="utf-8").splitlines(),
                         FULL)
        manifest = json.loads((out / "manifest.json").read_text(encoding="utf-8"))
        self.assertEqual(manifest["shard"], 2)
        self.assertEqual(manifest["count"], 3)
        self.assertEqual(manifest["sha"], SHA)
        self.assertEqual(manifest["run_attempt"], "2")
        self.assertEqual(manifest["meson_version"], "1.10.1")
        self.assertIn("shard 2/3: 2 of 7 tests", proc.stdout)

    def test_plan_rejects_bad_shard_index(self):
        for k, n in ((0, 3), (4, 3), (1, 0)):
            with self.subTest(k=k, n=n):
                proc, _ = self.plan(k, count=n, out=self.tmp / f"bad-{k}-{n}")
                self.assertNotEqual(proc.returncode, 0)

    def test_plan_rejects_more_shards_than_tests(self):
        proc, _ = self.plan(1, count=len(FULL) + 1)
        self.assertEqual(proc.returncode, 1)
        self.assertIn("exceeds", proc.stderr)

    def test_verify_accepts_exact_execution_and_trims_log(self):
        _, out = self.plan(1)
        log = self.write_testlog(FULL[0::3])
        proc = run_cli("verify", "--evidence", out, "--testlog", log)
        self.assertEqual(proc.returncode, 0, proc.stderr)
        rows = [json.loads(r) for r in
                (out / "results.jsonl").read_text(encoding="utf-8").splitlines()]
        self.assertEqual([r["name"] for r in rows], FULL[0::3])
        self.assertEqual(set(rows[0]), set(shards.KEPT_FIELDS))
        self.assertNotIn("must-not-be-copied",
                         (out / "results.jsonl").read_text(encoding="utf-8"))

    def test_verify_rejects_partial_log_but_keeps_evidence(self):
        _, out = self.plan(1)
        log = self.write_testlog(FULL[0::3][:-1])
        proc = run_cli("verify", "--evidence", out, "--testlog", log)
        self.assertEqual(proc.returncode, 1)
        self.assertIn("not executed", proc.stderr)
        self.assertEqual(len((out / "results.jsonl").read_text(
            encoding="utf-8").splitlines()), 2)

    def test_verify_rejects_missing_log(self):
        _, out = self.plan(1)
        proc = run_cli("verify", "--evidence", out, "--testlog",
                       self.tmp / "absent.json")
        self.assertEqual(proc.returncode, 1)
        self.assertIn("testlog", proc.stderr)

    def test_verify_rejects_corrupt_log(self):
        _, out = self.plan(1)
        log = self.write_testlog(FULL[0::3], extra=["{truncated"])
        proc = run_cli("verify", "--evidence", out, "--testlog", log)
        self.assertEqual(proc.returncode, 1)
        self.assertIn("line 4", proc.stderr)

    def test_tsan_rerun_and_compiler_provenance(self):
        compiler_info = self.tmp / "meson-info" / "intro-compilers.json"
        compiler_info.parent.mkdir()
        compiler_info.write_text(json.dumps({"host": {"c": {"id": "gcc"}}}), encoding="utf-8")
        flags = ["--compiler", "gcc", "--run-id", "812"]
        wrong, _ = self.plan(1, provenance=["--compiler", "clang", "--run-id", "812"])
        self.assertEqual(wrong.returncode, 1)
        self.assertIn("configured compiler", wrong.stderr)
        evidence = self.tmp / "artifacts"
        for k in (1, 2):
            out = evidence / f"tsan-gcc-shard-{k}"
            plan, _ = self.plan(k, 2, out, provenance=flags, attempt=str(k))
            self.assertEqual(plan.returncode, 0, plan.stderr)
            names = FULL[k - 1::2]
            statuses = ["OK"] * len(names)
            if k == 1:
                statuses[:2] = ["SKIP", "EXPECTEDFAIL"]
            log = self.tmp / "testlog.json"
            write_lines(log, [json.dumps(result_row(n, i, result=r)) for i, (n, r)
                              in enumerate(zip(names, statuses))])
            verify = run_cli("verify", "--evidence", out, "--testlog", log)
            self.assertEqual(verify.returncode, 0, verify.stderr)

        aggregate = ["aggregate", "--count", "2", "--sha", SHA, *flags, "--run-attempt", "2", evidence]
        result = run_cli(*aggregate)
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn("5 OK, 1 SKIP, 1 EXPECTEDFAIL", result.stdout)
        path = evidence / "tsan-gcc-shard-1" / "manifest.json"
        original = json.loads(path.read_text(encoding="utf-8"))
        for key, value in (("compiler", "clang"), ("run_id", "811"), ("run_attempt", "3"),
                           ("sha", "old"), ("count", 3)):
            with self.subTest(field=key):
                path.write_text(json.dumps(dict(original, **{key: value})), encoding="utf-8")
                self.assertEqual(run_cli(*aggregate).returncode, 1)
        path.write_text(json.dumps(original), encoding="utf-8")
        results = path.with_name("results.jsonl")
        rows = [json.loads(line) for line in results.read_text(encoding="utf-8").splitlines()]
        for failed in ("FAIL", "TIMEOUT", "INTERRUPT"):
            rows[0]["result"] = failed
            write_lines(results, [json.dumps(row) for row in rows])
            self.assertEqual(run_cli(*aggregate).returncode, 1)

    def test_no_suite_plans_the_remaining_tests_and_records_the_exclusion(self):
        proc, out = self.plan(1, count=2, provenance=["--no-suite", "tsan"])
        self.assertEqual(proc.returncode, 0, proc.stderr)
        kept = [n for n in FULL if "tsan" not in n.split(" - ")[0].split("+")]
        self.assertEqual((out / "full.txt").read_text(encoding="utf-8").splitlines(), kept)
        self.assertEqual((out / "slice.txt").read_text(encoding="utf-8").splitlines(), kept[0::2])
        self.assertEqual((out / "registered.txt").read_text(encoding="utf-8").splitlines(), FULL)
        self.assertEqual((out / "excluded.txt").read_text(encoding="utf-8").splitlines(),
                         ["unit+tsan - wirelog:delta"])
        registrations = json.loads((out / "excluded-registrations.json").read_text(encoding="utf-8"))
        self.assertEqual(registrations, [{
            "name": "wirelog:delta", "exe": "test_delta", "args": ["a b"],
            "env": {"LD_LIBRARY_PATH": "@BUILD@/subprojects/x:@BUILD@/subprojects/y"},
            "workdir": None, "protocol": "exitcode"}])
        manifest = json.loads((out / "manifest.json").read_text(encoding="utf-8"))
        self.assertEqual((manifest["no_suite"], manifest["registered_tests"],
                          manifest["excluded_tests"], manifest["full_tests"]), (["tsan"], 7, 1, 6))
        self.assertIn("1 of 7 registered tests excluded by --no-suite tsan", proc.stdout)

    def test_no_suite_that_selects_nothing_is_rejected(self):
        proc, _ = self.plan(1, provenance=["--no-suite", "absent"])
        self.assertEqual(proc.returncode, 1)
        self.assertIn("excludes no test", proc.stderr)

    def excluded_evidence(self, mutate=None):
        evidence = self.tmp / "excluded-evidence"
        for k in (1, 2):
            out = evidence / f"linux-clang-shard-{k}"
            proc, _ = self.plan(k, 2, out, provenance=["--no-suite", "tsan"])
            self.assertEqual(proc.returncode, 0, proc.stderr)
            kept = (out / "slice.txt").read_text(encoding="utf-8").splitlines()
            log = self.write_testlog(kept)
            proc = run_cli("verify", "--evidence", out, "--testlog", log)
            self.assertEqual(proc.returncode, 0, proc.stderr)
        if mutate:
            mutate(evidence)
        return run_cli("aggregate", "--count", 2, "--sha", SHA, evidence)

    def test_aggregate_reports_and_checks_the_exclusion(self):
        proc = self.excluded_evidence()
        self.assertEqual(proc.returncode, 0, proc.stderr)
        self.assertIn("6 tests in 2 shards", proc.stdout)
        self.assertIn("1 registered test excluded by --no-suite tsan", proc.stdout)

        def edit(name, change):
            def mutate(evidence):
                path = evidence / "linux-clang-shard-2" / name
                if name.endswith(".json"):
                    path.write_text(json.dumps(change(json.loads(path.read_text(encoding="utf-8")))),
                                    encoding="utf-8")
                else:
                    write_lines(path, change(path.read_text(encoding="utf-8").splitlines()))
            return mutate

        cases = {
            "excluded list differs": edit("excluded.txt", lambda lines: lines + ["wirelog:zeta"]),
            "registered list differs": edit("registered.txt", lambda lines: lines[:-1]),
            "manifest no_suite differs": edit("manifest.json", lambda m: dict(m, no_suite=[])),
            "registrations differ": edit("excluded-registrations.json",
                                         lambda r: [dict(r[0], args=["other"])]),
        }
        for message, mutate in cases.items():
            with self.subTest(message=message):
                self._tmp.cleanup()
                self._tmp = temp_directory()
                self.tmp = Path(self._tmp.name)
                self.setUp_files()
                proc = self.excluded_evidence(mutate)
                self.assertEqual(proc.returncode, 1, proc.stdout)
                self.assertIn(message, proc.stderr)

    def every_shard(self, change):
        def mutate(evidence):
            for k in (1, 2):
                out = evidence / f"linux-clang-shard-{k}"
                for name, lines in change(out).items():
                    write_lines(out / name, lines)
        return mutate

    def read(self, out, name):
        return (out / name).read_text(encoding="utf-8").splitlines()

    def test_aggregate_rejects_an_exclusion_outside_the_suite(self):
        # Registered and excluded both gain a test without the suite: the
        # totals still match and nothing is scheduled twice; only the suite
        # check can tell.
        extra = "unit - wirelog:omega"
        proc = self.excluded_evidence(self.every_shard(lambda out: {
            "registered.txt": self.read(out, "registered.txt") + [extra],
            "excluded.txt": self.read(out, "excluded.txt") + [extra]}))
        self.assertEqual(proc.returncode, 1)
        self.assertIn("excluded tests outside --no-suite tsan", proc.stderr)

    def test_aggregate_rejects_a_registration_that_vanished(self):
        proc = self.excluded_evidence(self.every_shard(lambda out: {
            "excluded.txt": []}))
        self.assertEqual(proc.returncode, 1)
        self.assertIn("not the scheduled list plus the excluded tests", proc.stderr)

    def test_aggregate_rejects_a_test_both_scheduled_and_excluded(self):
        # The registered list carries it twice so the sorted totals agree;
        # only disjointness can tell.
        twice = "unit - wirelog:alpha"
        proc = self.excluded_evidence(self.every_shard(lambda out: {
            "registered.txt": self.read(out, "registered.txt") + [twice],
            "excluded.txt": self.read(out, "excluded.txt") + [twice]}))
        self.assertEqual(proc.returncode, 1)
        self.assertIn("tests both scheduled and excluded", proc.stderr)

    def test_plan_rejects_an_excluded_test_without_one_registration(self):
        (self.tmp / "duplicate-introspect").write_text("delta", encoding="utf-8")
        proc, _ = self.plan(1, count=2, provenance=["--no-suite", "tsan"])
        self.assertEqual(proc.returncode, 1)
        self.assertIn("has 2 registrations", proc.stderr)

    def test_plan_rejects_meson_reordering_the_scheduled_tests(self):
        (self.tmp / "reorder").write_text("1", encoding="utf-8")
        proc, _ = self.plan(1, count=2, provenance=["--no-suite", "tsan"])
        self.assertEqual(proc.returncode, 1)
        self.assertIn("reordered the remaining ones", proc.stderr)

    def test_plan_names_the_source_when_it_prefixes_the_build(self):
        # The checkout is a string prefix of the build directory (a sibling
        # "<src>-build"); the longer root must be replaced first.
        source = str(self.tmp.resolve())[:-3]
        info = self.tmp / "meson-info"
        info.mkdir()
        (info / "meson-info.json").write_text(json.dumps(
            {"directories": {"source": source}}), encoding="utf-8")
        (self.tmp / "source-arg").write_text(source + "/data.csv", encoding="utf-8")
        proc, out = self.plan(1, count=2, provenance=["--no-suite", "tsan"])
        self.assertEqual(proc.returncode, 0, proc.stderr)
        row = json.loads((out / "excluded-registrations.json").read_text(encoding="utf-8"))[0]
        self.assertEqual(row["args"], ["a b", "@SOURCE@/data.csv"])
        self.assertEqual(row["env"], {"LD_LIBRARY_PATH": "@BUILD@/subprojects/x:@BUILD@/subprojects/y"})

    def test_plan_rejects_an_unreadable_source_directory(self):
        info = self.tmp / "meson-info"
        info.mkdir()
        for content in ("{}", '{"directories": null}', "not json"):
            with self.subTest(content=content):
                (info / "meson-info.json").write_text(content, encoding="utf-8")
                proc, _ = self.plan(1, count=2, provenance=["--no-suite", "tsan"])
                self.assertEqual(proc.returncode, 1)
                self.assertIn("cannot read the source directory", proc.stderr)

    def test_plan_rejects_meson_excluding_outside_the_suite(self):
        (self.tmp / "overexclude").write_text("alpha", encoding="utf-8")
        proc, _ = self.plan(1, count=2, provenance=["--no-suite", "tsan"])
        self.assertEqual(proc.returncode, 1)
        self.assertIn("excluded a test outside the named suites", proc.stderr)

    def test_plan_rejects_duplicate_registered_lines_and_canonical_names(self):
        write_lines(self.listing, FULL + [FULL[0]])
        proc, _ = self.plan(1, count=2)
        self.assertEqual(proc.returncode, 1)
        self.assertIn("duplicate lines in registered test list", proc.stderr)

        write_lines(self.listing, FULL + ["tsan - wirelog:alpha"])
        proc, _ = self.plan(1, count=2)
        self.assertEqual(proc.returncode, 1)
        self.assertIn("duplicate canonical test names in registered test list", proc.stderr)

    def test_aggregate_rejects_duplicate_canonical_name_in_registered(self):
        # unit - wirelog:alpha is in full; add tsan - wirelog:alpha to registered & excluded.
        dup_canon = "tsan - wirelog:alpha"
        proc = self.excluded_evidence(self.every_shard(lambda out: {
            "registered.txt": self.read(out, "registered.txt") + [dup_canon],
            "excluded.txt": self.read(out, "excluded.txt") + [dup_canon]}))
        self.assertEqual(proc.returncode, 1)
        self.assertIn("duplicate canonical test names in registered test list", proc.stderr)

    def test_aggregate_rejects_manifest_count_mismatches(self):
        for field in ("full_tests", "slice_tests", "registered_tests", "excluded_tests"):
            with self.subTest(field=field):
                self._tmp.cleanup()
                self._tmp = temp_directory()
                self.tmp = Path(self._tmp.name)
                self.setUp_files()

                def mutate(evidence, key=field):
                    path = evidence / "linux-clang-shard-1" / "manifest.json"
                    data = json.loads(path.read_text(encoding="utf-8"))
                    data[key] = 999
                    path.write_text(json.dumps(data), encoding="utf-8")

                proc = self.excluded_evidence(mutate)
                self.assertEqual(proc.returncode, 1, proc.stdout)
                self.assertIn(f"manifest {field}", proc.stderr)

    def test_end_to_end_partition(self):
        evidence = self.tmp / "evidence"
        for k in (1, 2, 3):
            out = evidence / f"linux-clang-shard-{k}"
            proc, _ = self.plan(k, out=out)
            self.assertEqual(proc.returncode, 0, proc.stderr)
            log = self.write_testlog(FULL[k - 1::3])
            proc = run_cli("verify", "--evidence", out, "--testlog", log)
            self.assertEqual(proc.returncode, 0, proc.stderr)
        proc = run_cli("aggregate", "--count", 3, "--sha", SHA, evidence)
        self.assertEqual(proc.returncode, 0, proc.stderr)


if __name__ == "__main__":
    unittest.main()
