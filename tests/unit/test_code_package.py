"""Tests for code_package module."""

import subprocess
import sys
import tempfile
import unittest
import zipfile
from pathlib import Path
from unittest.mock import patch

from dag_converter import code_package as cp
from dag_converter.code_package import PackagingError


class TempRootTestCase(unittest.TestCase):
    """A temporary folder with a dags/ folder."""

    def setUp(self):
        self.temp_dir = tempfile.TemporaryDirectory()
        self.tmp = Path(self.temp_dir.name).resolve()
        self.dags = self.tmp / "dags"
        self.dags.mkdir(parents=True)

    def tearDown(self):
        self.temp_dir.cleanup()

    def write(self, rel, content="", base=None, mode=None):
        path = (base or self.dags) / rel
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(content)
        if mode:
            path.chmod(mode)
        return path


class TestDagFolder(TempRootTestCase):
    """code_package_env builds the Dag folder at a temporary root instead of /usr/local/airflow/dags."""

    def setUp(self):
        super().setUp()
        self.root = self.tmp / "service_dags"
        patcher = patch.object(cp, "init_airflow_db")
        patcher.start()
        self.addCleanup(patcher.stop)

    def build(self, input_path, requirements=None, includes=(), excludes=(), output=None):
        with cp.code_package_env(
            input_path, requirements, list(includes), list(excludes), output or self.tmp / "out", self.root
        ) as path:
            self.assertEqual(sys.path[0], str(self.root))
            files = sorted(p.relative_to(self.root).as_posix() for p in self.root.rglob("*") if p.is_file())
            return path, files

    def test_file_input_copies_only_the_file(self):
        for rel in ["my_dag.py", "helper.py", "common/utils.py"]:
            self.write(rel)
        path, files = self.build(self.dags / "my_dag.py", excludes=["*.py"])
        self.assertEqual((path, files), (self.root / "my_dag.py", ["my_dag.py"]))
        self.assertNotIn(str(self.root), sys.path)

    def test_folder_input_copies_the_folder_minus_excludes_and_output(self):
        for rel in [
            "my_dag.py", "helper.py", "scripts/run.sh", "data/x.csv", "data/keep.txt", "tests/test_a.py",
            "sub/tests/b.py", "a/b/c.txt", "pkg/__pycache__/x.pyc", ".git/config", "out/old.zip",
        ]:  # fmt: skip
            self.write(rel)
        # The output folder is found by inode, as it is mounted apart in the container
        output = self.tmp / "output_link"
        output.symlink_to(self.dags / "out")
        path, files = self.build(self.dags, excludes=["tests/", "*.csv", "a/b"], output=output)
        self.assertEqual((path, files), (self.root, ["data/keep.txt", "helper.py", "my_dag.py", "scripts/run.sh"]))

    def test_includes_land_at_dest(self):
        self.write("my_dag.py")
        src = self.tmp / "inc"
        for rel in ["bin/tool", "lib/x.py", "lib/__pycache__/x.pyc", "lib/y.pyc", "lib/.git/config"]:
            self.write(rel, base=src)
        single = self.write("one.sh", base=self.tmp, mode=0o755)
        _, files = self.build(self.dags / "my_dag.py", includes=[f"{src}:tools/inc", f"{single}:bin/one.sh"])
        expected = ["bin/one.sh", "my_dag.py", "tools/inc/bin/tool", "tools/inc/lib/.git/config", "tools/inc/lib/x.py"]
        self.assertEqual(files, expected)
        self.assertEqual((self.root / "bin/one.sh").stat().st_mode & 0o777, 0o755)

    def test_requirements_without_their_bin(self):
        self.write("my_dag.py")

        def pip(command, **kwargs):
            target = Path(command[command.index("--target") + 1])
            # pip installs into the Dag folder while it is still empty
            self.assertEqual((target, list(target.iterdir())), (self.root, []))
            for name in ("humanize/__init__.py", "bin/humanize"):
                self.write(name, base=target)
            return subprocess.CompletedProcess(command, 0, "", "")

        req = self.write("requirements.txt", "humanize\n", base=self.tmp)
        with patch.object(cp.subprocess, "run", side_effect=pip):
            _, files = self.build(self.dags, requirements=req)
        self.assertEqual(files, ["humanize/__init__.py", "my_dag.py"])

    def test_clashes(self):
        self.write("my_dag.py")
        self.write("common/utils.py")
        self.write("__pycache__/x.pyc")

        def install(requirements, target):
            self.write("humanize/__init__.py", base=target)

        for name, spec, clash in [
            ("dag", "common:common/x", "common (from the Dag folder and --include)"),
            ("package", "lib:humanize", "humanize (from --requirements and --include)"),
            ("dag-package", None, "humanize (from --requirements and the Dag folder)"),
        ]:
            self.root = self.tmp / f"root-{name}"
            includes = []
            if spec:
                src, dest = spec.split(":")
                self.write("x", base=self.tmp / src)
                includes = [f"{self.tmp / src}:{dest}"]
            else:
                self.write("humanize/x.py")
            with (
                self.subTest(name),
                patch.object(cp, "install_requirements", side_effect=install),
                self.assertRaises(PackagingError) as ctx,
            ):
                self.build(self.dags, Path("req.txt"), includes)
            self.assertIn(clash, str(ctx.exception))
        # Two --include destinations may share a folder
        self.root = self.tmp / "root-ok"
        (self.dags / "humanize/x.py").unlink()
        self.write("a", base=self.tmp / "i1")
        self.write("b", base=self.tmp / "i2")
        _, files = self.build(self.dags, includes=[f"{self.tmp / 'i1'}:tools/x", f"{self.tmp / 'i2'}:tools/y"])
        self.assertIn("tools/x/a", files)

    def test_root_must_be_empty(self):
        self.write("my_dag.py")
        self.write("old.py", base=self.root)
        with self.assertRaisesRegex(PackagingError, "is not empty"):
            self.build(self.dags)

    def test_virtualenv_folder_warns(self):
        self.write("venv/pyvenv.cfg")
        with patch.object(cp, "print_warning") as warn:
            cp.dag_folder_files(self.dags, [], self.tmp / "out")
        self.assertIn("is a virtualenv", warn.call_args[0][0])


class TestInstallRequirements(TempRootTestCase):
    def test_requirements_are_installed_with_dependencies(self):
        req = self.write("requirements.txt", "humanize==4.12.3\nboto3\n", base=self.tmp)
        target = self.tmp / "work" / "packages"

        def pip(command, **kwargs):
            for name in ("humanize/__init__.py", "boto3/__init__.py", "bin/humanize"):
                self.write(name, base=target)
            return subprocess.CompletedProcess(command, 0, "", "")

        with patch.object(cp.subprocess, "run", side_effect=pip) as run:
            cp.install_requirements(req, target)
        # Packages the service also has are bundled too; the scripts in bin/ are not
        self.assertEqual(sorted(p.name for p in target.iterdir()), ["boto3", "humanize"])
        command = run.call_args.args[0]
        self.assertEqual(command[1:8], ["-m", "pip", "install", "-r", "requirements.txt", "--target", str(target)])
        self.assertEqual(run.call_args.kwargs["cwd"], self.tmp)

    def test_install_failure(self):
        req = self.write("requirements.txt", "nope\n", base=self.tmp)
        failed = subprocess.CompletedProcess([], 1, "", "ERROR: No matching distribution found for nope")
        with patch.object(cp.subprocess, "run", return_value=failed), self.assertRaises(PackagingError) as ctx:
            cp.install_requirements(req, self.tmp / "t")
        self.assertIn("No matching distribution found for nope", str(ctx.exception))


class TestOutputs(TempRootTestCase):
    def test_build_zip_keeps_modes_without_bytecode(self):
        self.write("scripts/run.sh", mode=0o755)
        self.write("common/__pycache__/x.cpython-312.pyc")
        self.write("common/x.py")
        build = self.tmp / "d.zip"
        cp.build_zip(build, self.dags)
        zf = zipfile.ZipFile(build)
        self.assertEqual(sorted(zf.namelist()), ["common/x.py", "scripts/run.sh"])
        self.assertEqual(zf.getinfo("scripts/run.sh").external_attr >> 16 & 0o777, 0o755)

    def test_large_zip_warns(self):
        with patch.object(cp, "MAX_CODE_SIZE_BYTES", 1), patch.object(cp, "print_warning") as warn:
            self.write("a", "12")
            cp.build_zip(self.tmp / "d.zip", self.dags)
        self.assertIn("is over the", warn.call_args[0][0])
        self.assertTrue((self.tmp / "d.zip").exists())
