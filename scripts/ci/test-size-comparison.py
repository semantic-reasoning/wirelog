#!/usr/bin/env python3
"""Offline end-to-end exact-merge size policy using real synthetic Meson libraries."""
import json
import importlib.util
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile

if (os.environ.get("TMPDIR", "").startswith(("/tmp/", "/dev/shm/")) or
        os.environ.get("TMPDIR") in ("/tmp", "/dev/shm", None, "")):
    os.environ["TMPDIR"] = str(Path.home()/".tmp")
Path(os.environ["TMPDIR"]).mkdir(parents=True, exist_ok=True)

root=Path(sys.argv[1]).resolve()
orchestrator=root/"scripts/ci/run-size-comparison.sh"
if sys.platform != "linux":
    print("test-size-comparison: SKIP requires Linux ELF and GNU size tooling")
    raise SystemExit(77)

fixture_env=os.environ.copy()
for key in tuple(fixture_env):
    if key.startswith("GIT_"):
        fixture_env.pop(key)
fixture_env.update({
    "GIT_CONFIG_NOSYSTEM":"1", "GIT_CONFIG_GLOBAL":os.devnull,
    "GIT_CONFIG_COUNT":"2", "GIT_CONFIG_KEY_0":"core.hooksPath",
    "GIT_CONFIG_VALUE_0":os.devnull, "GIT_CONFIG_KEY_1":"commit.gpgsign",
    "GIT_CONFIG_VALUE_1":"false", "GIT_AUTHOR_NAME":"Wirelog fixture",
    "GIT_AUTHOR_EMAIL":"fixture@example.invalid", "GIT_COMMITTER_NAME":"Wirelog fixture",
    "GIT_COMMITTER_EMAIL":"fixture@example.invalid",
})

def run(args, cwd=None, check=True, **kwargs):
    kwargs.setdefault("env", fixture_env)
    return subprocess.run(args,cwd=cwd,text=True,capture_output=True,check=check,**kwargs, encoding="utf-8")

with tempfile.TemporaryDirectory(prefix="wirelog-size-merge-fixture-") as temp_name:
    temp=Path(temp_name); repo=temp/"synthetic repo"; repo.mkdir()
    run(["git","init","-q","--initial-branch=main"],cwd=repo)
    run(["git","config","user.name","Wirelog fixture"],cwd=repo)
    run(["git","config","user.email","fixture@example.invalid"],cwd=repo)
    (repo/"meson_options.txt").write_text("option('tests', type: 'boolean', value: true)\noption('mbedTLS', type: 'combo', choices: ['disabled', 'enabled', 'auto'], value: 'disabled')\n", encoding="utf-8")
    (repo/"meson.build").write_text("""project('wirelog', 'c', version: '0.70.0')
shared_library('wirelog', 'wirelog.c', install: false,
  version: meson.project_version(), soversion: '1',
  c_args: ['-DFIXTURE_RELEASE="0.70.0"'])
""", encoding="utf-8")
    def write_source(nops):
        (repo/"wirelog.c").write_text(f'void fixture(void) {{ __asm__ volatile(".rept {nops}\\n nop\\n .endr"); }}\n', encoding="utf-8")
    write_source(10000)
    (repo/"tests").mkdir(); (repo/"tests/baseline_size.txt").write_text("100\n", encoding="utf-8")
    (repo/"tests/baseline_size.provenance.json").write_text(json.dumps({"schema_version":1,"status":"legacy-unverified","baseline_bytes":100}), encoding="utf-8")
    run(["git","add","."],cwd=repo); run(["git","commit","-qm","base"],cwd=repo)
    base=run(["git","rev-parse","HEAD"],cwd=repo).stdout.strip()

    def commit_branch(name, edit, from_base=base):
        run(["git","checkout","-q","-b",name,from_base],cwd=repo)
        edit()
        run(["git","add","."],cwd=repo); run(["git","commit","-qm",name],cwd=repo)
        return run(["git","rev-parse","HEAD"],cwd=repo).stdout.strip()
    def merge_commit(pr_head, merge_base=base):
        tree=run(["git","rev-parse",f"{pr_head}^{{tree}}"],cwd=repo).stdout.strip()
        return run(["git","commit-tree",tree,"-p",merge_base,"-p",pr_head,"-m","synthetic PR merge"],cwd=repo).stdout.strip()
    def checkout_merge(merge):
        run(["git","update-ref","refs/heads/main",merge],cwd=repo)
        run(["git","checkout","-q","-f","main"],cwd=repo)

    head_build=temp/"head build"

    # Unsupported outputs and lookalikes cannot confer private-path identity.
    spec=importlib.util.spec_from_file_location("size_profile",root/"scripts/ci/size-profile.py")
    profile_module=importlib.util.module_from_spec(spec); spec.loader.exec_module(profile_module)
    own=head_build/"libwirelog.so.0.72.0.p"
    private=profile_module.production_private_include({"filename":[str(head_build/"libwirelog.so.0.72.0")]},head_build)
    alias=str(head_build/"<PRODUCTION_PRIVATE>")
    operands=["-I"+str(own),"-I",str(own),"-I"+str(own)+"/headers",
              "-I"+str(own)+"-extra","-isystem"+str(own),
              "-DPRIVATE="+str(own),"-Wl,-soname,"+str(own),str(own)]
    expected=["-I"+alias,"-I",alias,*operands[3:]]
    assert profile_module.compile_private_includes(operands,private)==expected
    assert profile_module.compile_private_includes(operands,None)==operands
    for target in ({}, {"filename":[]}, {"filename":[str(head_build/"a"),str(head_build/"b")]},
                   {"filename":[str(temp/"outside"/"libwirelog.so")]},
                   {"filename":[str(head_build/".."/"outside.so")]},
                   {"filename":["relative.so"]}, {"filename":[str(head_build)]}):
        assert profile_module.production_private_include(target,head_build) is None, target

    pr_doc=commit_branch("pr-doc",lambda: (repo/"README.md").write_text("docs only\n", encoding="utf-8"))
    merge_doc=merge_commit(pr_doc); checkout_merge(merge_doc)
    report=temp/"size report.json"
    run(["meson","setup",str(head_build),str(repo),"-Dtests=true","-DmbedTLS=disabled"])

    verifier_stub=temp/"verifier stub"; verifier_stub.mkdir()
    python_stub=verifier_stub/"python3"
    python_stub.write_text(
        '#!/bin/sh\ncase "$1" in\n'
        '  */verify-size-baseline.py) exit "$FIXTURE_VERIFY_EXIT" ;;\n'
        'esac\nexec "$FIXTURE_REAL_PYTHON" "$@"\n', encoding="utf-8")
    python_stub.chmod(0o755)

    def compare(base_sha, pr_sha, merge_sha, expected=0, verifier_result=None,
                head_args=()):
        # Each tested merge gets a fresh configured head, as in CI. Otherwise
        # Meson may resolve the old versioned target before Ninja regenerates.
        run(["meson","setup","--wipe",str(head_build),str(repo),
             "-Dtests=true","-DmbedTLS=disabled",*head_args])
        if report.exists(): report.unlink()
        env={**fixture_env,"GITHUB_REPOSITORY":"fixture/wirelog"}
        if verifier_result is not None:
            env.update({"PATH":str(verifier_stub)+os.pathsep+env.get("PATH", ""),
                        "FIXTURE_VERIFY_EXIT":str(verifier_result),
                        "FIXTURE_REAL_PYTHON":sys.executable})
        result=run([str(orchestrator),str(head_build),base_sha,merge_sha,str(report),pr_sha],
                   cwd=repo,check=False,env=env)
        if result.returncode!=expected:
            raise AssertionError(f"comparison returned {result.returncode}, expected {expected}:\n{result.stdout}\n{result.stderr}")
        return result

    compare(base,pr_doc,merge_doc,0)
    doc_report=json.loads(report.read_text(encoding="utf-8"))
    assert doc_report["inherited_overage"] is True
    assert doc_report["base_bytes"]==doc_report["head_bytes"]
    assert doc_report["base_sha"]==base and doc_report["head_sha"]==merge_doc

    # A release changes the generated target-private include spelling, while
    # the compiler recipe, public SONAME and measured code remain identical.
    def release_edit(extra=None):
        recipe=(repo/"meson.build").read_text(encoding="utf-8")
        recipe=recipe.replace("version: '0.70.0'", "version: '0.72.0'", 1)
        if extra:
            recipe=extra(recipe)
        (repo/"meson.build").write_text(recipe, encoding="utf-8")

    pr_version=commit_branch("pr-version",release_edit)
    merge_version=merge_commit(pr_version); checkout_merge(merge_version)
    compare(base,pr_version,merge_version,0)
    version_report=json.loads(report.read_text(encoding="utf-8"))
    assert version_report["base_bytes"]==version_report["head_bytes"]
    assert version_report["base_profile"]==version_report["head_profile"]
    targets=json.loads(run(["meson","introspect","--targets",str(head_build)]).stdout)
    target=next(t for t in targets if t["name"]=="wirelog")
    private_include="-I"+str(head_build/"libwirelog.so.0.72.0.p")
    assert any(private_include in item.get("parameters",[]) for item in target["target_sources"] if "compiler" in item), "versioned Meson include must really be observed"

    # Each deliberate drift remains visible even while the release version
    # changes. The similarly named user path must not be aliased as private.
    changes={
        "define": lambda r: r.replace('FIXTURE_RELEASE="0.70.0"', 'FIXTURE_RELEASE="0.72.0"'),
        "optimization": lambda r: r.replace("version: '0.72.0')", "version: '0.72.0', default_options: ['optimization=s'])"),
        "user-include": lambda r: r.replace("c_args: [", "c_args: ['-I' + meson.project_source_root() / 'api-0.72.0', "),
        "private-lookalike": lambda r: r.replace("c_args: [", "c_args: ['-I' + meson.current_build_dir() / 'libwirelog.so.0.72.0.p-extra', "),
        "soname": lambda r: r.replace("soversion: '1'", "soversion: '2'"),
        "link": lambda r: r.replace("install: false,", "install: false, link_args: ['-Wl,--no-as-needed'],"),
    }
    for name,change in changes.items():
        pr_changed=commit_branch("pr-version-"+name,lambda change=change: release_edit(change))
        merge_changed=merge_commit(pr_changed); checkout_merge(merge_changed)
        result=compare(base,pr_changed,merge_changed,2)
        assert "production profile mismatch" in result.stderr
        assert not report.exists(), "profile drift must fail before policy output"
        if name in ("define","user-include","private-lookalike","soname"):
            profile_file=temp/(name+".profile.json")
            run([sys.executable,root/"scripts/ci/size-profile.py","capture","--build-dir",head_build,"--source-dir",repo,"--source-sha",merge_changed,"--output",profile_file])
            captured=json.loads(profile_file.read_text(encoding="utf-8"))
            parameters=[p for field in ("effective_compile_arguments","effective_link_arguments")
                        for item in captured[field] for p in item["parameters"]]
            wanted={"define":'FIXTURE_RELEASE="0.72.0"',"user-include":"api-0.72.0","private-lookalike":"libwirelog.so.0.72.0.p-extra","soname":"libwirelog.so.2"}[name]
            assert any(wanted in value for value in parameters), (name,parameters)

    # Issue #2370: a measurement-only option that a base predates is read as
    # off, so introducing it at its default keeps the profiles equal, while a
    # head that actually enables it still fails closed.
    def add_meter_option():
        with (repo/"meson_options.txt").open("a",encoding="utf-8") as options:
            options.write("option('wirelog_observation_meter', type: 'boolean', value: false)\n")
    pr_meter=commit_branch("pr-meter-option",add_meter_option)
    merge_meter=merge_commit(pr_meter); checkout_merge(merge_meter)
    compare(base,pr_meter,merge_meter,0)
    meter_report=json.loads(report.read_text(encoding="utf-8"))
    assert meter_report["base_profile"]==meter_report["head_profile"]
    result=compare(base,pr_meter,merge_meter,2,head_args=("-Dwirelog_observation_meter=true",))
    assert "production profile mismatch: options" in result.stderr
    assert not report.exists(), "an enabled meter must fail before policy output"
    # --wipe keeps command-line options; later base trees lack this one.
    shutil.rmtree(head_build)
    run(["meson","setup",str(head_build),str(repo),"-Dtests=true","-DmbedTLS=disabled"])

    pr_growth=commit_branch("pr-growth",lambda: write_source(10100))
    merge_growth=merge_commit(pr_growth); checkout_merge(merge_growth)
    compare(base,pr_growth,merge_growth,0)
    growth_report=json.loads(report.read_text(encoding="utf-8"))
    assert growth_report["status"]=="over-budget" and growth_report["head_bytes"]>growth_report["base_bytes"]
    assert growth_report["allowed_head_bytes"]==growth_report["base_bytes"]
    assert growth_report["base_sha"]==base and growth_report["head_sha"]==merge_growth
    assert growth_report["mode"]=="advisory"

    run(["git","checkout","-q","-b","enforced-base",base],cwd=repo)
    (repo/"tests/size_policy_mode.txt").write_text("enforced\n",encoding="utf-8")
    run(["git","add","."],cwd=repo); run(["git","commit","-qm","enforced policy"],cwd=repo)
    enforced_base=run(["git","rev-parse","HEAD"],cwd=repo).stdout.strip()
    enforced_growth=commit_branch("pr-enforced-growth",lambda: write_source(10100),enforced_base)
    enforced_merge=merge_commit(enforced_growth,enforced_base); checkout_merge(enforced_merge)
    compare(enforced_base,enforced_growth,enforced_merge,1)
    enforced_report=json.loads(report.read_text(encoding="utf-8"))
    assert enforced_report["mode"]=="enforced" and enforced_report["status"]=="over-budget"

    def candidate_downgrades_policy():
        (repo/"tests/size_policy_mode.txt").write_text("advisory\n",encoding="utf-8")
        write_source(10100)
    downgrade_head=commit_branch("pr-policy-downgrade",candidate_downgrades_policy,enforced_base)
    downgrade_merge=merge_commit(downgrade_head,enforced_base); checkout_merge(downgrade_merge)
    compare(enforced_base,downgrade_head,downgrade_merge,1)
    downgrade_report=json.loads(report.read_text(encoding="utf-8"))
    assert downgrade_report["mode"]=="enforced" and downgrade_report["status"]=="over-budget"

    run(["git","checkout","-q","-b","invalid-mode-base",base],cwd=repo)
    (repo/"tests/size_policy_mode.txt").write_text("invalid\n",encoding="utf-8")
    run(["git","add","."],cwd=repo); run(["git","commit","-qm","invalid policy mode"],cwd=repo)
    invalid_base=run(["git","rev-parse","HEAD"],cwd=repo).stdout.strip()
    invalid_head=commit_branch("pr-invalid-mode",lambda: write_source(10100),invalid_base)
    invalid_merge=merge_commit(invalid_head,invalid_base); checkout_merge(invalid_merge)
    invalid=compare(invalid_base,invalid_head,invalid_merge,2)
    assert "base-owned size policy mode is invalid" in invalid.stderr
    assert not report.exists(), "invalid event-base mode must fail before policy output"

    def inflate_candidate_baseline():
        (repo/"tests/baseline_size.txt").write_text("999999999\n", encoding="utf-8")
    pr_inflate=commit_branch("pr-inflate",inflate_candidate_baseline)
    merge_inflate=merge_commit(pr_inflate); checkout_merge(merge_inflate)
    inflated=compare(base,pr_inflate,merge_inflate,2)
    assert "numeric baseline update" in inflated.stderr
    assert not report.exists(), "candidate baseline inflation must fail before policy output"
    rejected=compare(base,pr_inflate,merge_inflate,2,verifier_result=1)
    assert "numeric baseline update" in rejected.stderr
    assert not report.exists(), "rejected verification must fail before policy output"
    compare(base,pr_inflate,merge_inflate,0,verifier_result=0)
    authorized_report=json.loads(report.read_text(encoding="utf-8"))
    assert authorized_report["baseline_bytes"]==999999999
    assert authorized_report["status"]=="pass" and authorized_report["inherited_overage"] is False

    # Only a true two-parent merge with exact event base + PR head is accepted.
    run(["git","checkout","-q","pr-doc"],cwd=repo)
    result=compare(base,pr_doc,pr_doc,2)
    assert "exact two-parent" in result.stderr
    checkout_merge(merge_inflate)
    result=compare(base,pr_doc,merge_inflate,2)
    assert "second parent differs" in result.stderr
    result=compare(pr_doc,pr_inflate,merge_inflate,2)
    assert "first parent differs" in result.stderr

print("test-size-comparison: exact merge, advisory and enforced growth, inherited debt, and baseline authorization passed")
