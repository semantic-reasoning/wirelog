"""Exercise the compiler search path used by the Windows C11 JOIN provider."""

import os
from pathlib import Path
import runpy
import shutil
import tempfile
import unittest
from unittest.mock import patch


environment = runpy.run_path(str(Path(__file__).with_name("check-k3-providers.py")))[
    "msvc_c11_environment"]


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
            original = dict(PATH=original_path, CL="/W3", GITHUB_ACTIONS="true",
                            VSCMD_ARG_HOST_ARCH="x64", VSCMD_ARG_TGT_ARCH="x64",
                            LIB="active libraries", INCLUDE="active headers",
                            LIBPATH="active metadata", VCTOOLSREDISTDIR=redist)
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
            original = dict(PATH=wrong, VCToolsInstallDir=str(root), LIB="x86 libraries",
                            VSCMD_ARG_HOST_ARCH="x64", VSCMD_ARG_TGT_ARCH="x86")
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


if __name__ == "__main__":
    unittest.main()
