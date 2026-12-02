"""Tests for code_package module."""

import os
import sys
import tempfile
import unittest
import zipfile
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

from dag_converter import code_package
from dag_converter.code_package import (
    PackagingError,
    build_zip,
    find_dag_root,
    packages_to_bundle,
    rewrite_paths,
    source_files,
)


class TempDirTestCase(unittest.TestCase):
    def setUp(self):
        self.temp_dir = tempfile.TemporaryDirectory()
        self.tmp = Path(self.temp_dir.name).resolve()
        self.root = self.tmp / "dags"
        self.root.mkdir()

    def tearDown(self):
        self.temp_dir.cleanup()

    def write(self, rel, content="", base=None):
        path = (base or self.root) / rel
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(content)
        return path


class TestDagRoot(TempDirTestCase):
    def setUp(self):
        super().setUp()
        self.write("sub/x.py")
        self.cwd = os.getcwd()

    def tearDown(self):
        os.chdir(self.cwd)
        super().tearDown()

    def test_dags_folder_in_cwd_is_the_root(self):
        os.chdir(self.tmp)
        self.assertEqual(find_dag_root(self.root / "sub" / "x.py"), self.root)
        self.assertEqual(find_dag_root(self.root / "sub"), self.root)

    def test_otherwise_the_input_folder(self):
        os.chdir(self.root)
        self.assertEqual(find_dag_root(self.root / "sub" / "x.py"), self.root / "sub")
        self.assertEqual(find_dag_root(self.root / "sub"), self.root / "sub")

    def test_dag_root_on_import_path(self):
        with code_package.dag_root_on_import_path(self.root):
            self.assertIn(str(self.root), sys.path)
        self.assertNotIn(str(self.root), sys.path)


class TestSourceFiles(TempDirTestCase):
    def test_only_caches_vcs_and_ide_files_are_excluded(self):
        kept = ["my_dag.py", "common/utils.py", "native/_speedups.so", ".env", "env/lib/x.py", ".Python"]
        for rel in kept:
            self.write(rel)
        for rel in [".git/config", "common/__pycache__/x.pyc", "a.pyc", ".idea/x", ".pytest_cache/x", "out/old.zip"]:
            self.write(rel)
        files = source_files(self.root, self.root / "out")
        self.assertEqual(sorted(files), sorted(kept))
        self.assertEqual(files["my_dag.py"], self.root / "my_dag.py")

    def test_virtualenv_is_packaged_with_a_warning(self):
        self.write("venv/pyvenv.cfg", "home = /usr/bin")
        self.write("venv/lib/x.py")
        with patch.object(code_package, "print_warning") as warn:
            files = source_files(self.root, self.tmp / "out")
        self.assertIn("venv/lib/x.py", files)
        self.assertIn("is a virtualenv", warn.call_args[0][0])

    def test_symlinked_folders_are_followed_once(self):
        shared = self.tmp / "shared"
        shared.mkdir()
        (shared / "lib.py").write_text("")
        (shared / "loop").symlink_to(shared)
        (self.root / "shared").symlink_to(shared)
        self.assertEqual(sorted(source_files(self.root, self.tmp / "out")), ["shared/lib.py"])


class TestPaths(TempDirTestCase):
    def test_rewrite_paths(self):
        root, home, runtime, inside = (
            self.root,
            self.tmp / "home",
            self.tmp / "tools" / "dbt_runtime",
            self.root / "dbt",
        )
        runtime.mkdir(parents=True)
        mappings = code_package.path_mappings(root, [(runtime, "dbt_runtime"), (inside, "vendor/dbt")], home)
        for value, expected in [
            (str(root), "/usr/local/airflow/dags"),
            (f"bash {root}/scripts/run.sh --x 1", "bash /usr/local/airflow/dags/scripts/run.sh --x 1"),
            (f"'{root}/q.sql'", "'/usr/local/airflow/dags/q.sql'"),
            (f"{root}2/other", f"{root}2/other"),
            (1, 1),
            (f"{runtime}/bin/dbt", "/usr/local/airflow/dags/dbt_runtime/bin/dbt"),
            # the longest local path wins
            (f"{inside}/project", "/usr/local/airflow/dags/vendor/dbt/project"),
            (f"{home}/logs", "/usr/local/airflow/logs"),
        ]:
            with self.subTest(value):
                self.assertEqual(rewrite_paths({"k": [value]}, mappings), {"k": [expected]})

    def test_rewrite_through_a_symlinked_root(self):
        (self.tmp / "link").symlink_to(self.root)
        mappings = code_package.path_mappings(self.tmp / "link", [], self.tmp / "home")
        self.assertEqual(rewrite_paths(f"{self.root}/x", mappings), "/usr/local/airflow/dags/x")


class TestInclude(TempDirTestCase):
    def test_parse_include(self):
        runtime = self.tmp / "dbt_runtime"
        runtime.mkdir()
        self.assertEqual(code_package.parse_include(str(runtime)), (runtime, "dbt_runtime"))
        self.assertEqual(code_package.parse_include(f"{runtime}:tools/dbt/"), (runtime, "tools/dbt"))
        for bad in [f"{runtime}:../x", f"{runtime}:/", str(self.tmp / "missing")]:
            with self.assertRaises(PackagingError):
                code_package.parse_include(bad)

    def test_include_files_are_copied_as_they_are(self):
        runtime = self.tmp / "dbt_runtime"
        for rel in ["bin/dbt", "lib/dbt/__init__.py", "lib/x.so", "lib/dbt/__pycache__/a.pyc", "lib/.env"]:
            self.write(rel, base=runtime)
        files = code_package.include_files(runtime, "tools/dbt")
        self.assertEqual(
            sorted(files),
            ["tools/dbt/bin/dbt", "tools/dbt/lib/.env", "tools/dbt/lib/dbt/__init__.py", "tools/dbt/lib/x.so"],
        )
        single = self.write("one.sh")
        self.assertEqual(code_package.include_files(single, "bin/one.sh"), {"bin/one.sh": single})

    def test_include_must_not_clash(self):
        runtime = self.tmp / "dbt_runtime"
        runtime.mkdir()
        (runtime / "x").write_text("")
        dag_files = {"common/utils.py": self.write("common/utils.py")}
        packages = {"humanize/__init__.py": self.write("humanize/__init__.py")}
        entries = code_package.code_entries(dag_files, packages, [(runtime, "dbt_runtime")])
        self.assertEqual(sorted(entries), ["common/utils.py", "dbt_runtime/x", "humanize/__init__.py"])
        for dest, source in [("common", "the Dag folder"), ("humanize/sub", "--requirements")]:
            with self.assertRaises(PackagingError) as ctx:
                code_package.code_entries(dag_files, packages, [(runtime, dest)])
            self.assertIn(source, str(ctx.exception))
            self.assertIn(f"--include {runtime}:<folder>", str(ctx.exception))


class TestCheckPaths(TempDirTestCase):
    ENTRIES = {"my_dag.py": Path("x"), "dbt/project/dbt_project.yml": Path("x")}

    def check(self, value):
        # The temporary folder stands for a project folder, which is not a system folder
        with (
            patch.object(code_package.Path, "home", return_value=self.tmp / "home"),
            patch.object(code_package, "SYSTEM_PATHS", ("/bin", "/usr")),
            patch.object(code_package, "print_warning") as warn,
        ):
            code_package.check_paths({"d": {"tasks": {"t": {"f": value}}}}, self.ENTRIES)
        return [c.args[0] for c in warn.call_args_list]

    def test_paths_that_are_fine(self):
        for value in [
            "/usr/local/airflow",
            "/usr/local/airflow/dags/",
            "/usr/local/airflow/dags/dbt/project",
            "python /usr/local/airflow/dags/my_dag.py, done",
            "ls /usr/local/airflow/dags/dbt/*.yml",
            "/usr/local/airflowx/y",
            "/bin/bash -c 'echo hi'",
            "s3://bucket/key",
            str(self.tmp / "missing"),
        ]:
            with self.subTest(value):
                self.assertEqual(self.check(value), [])

    def test_local_paths_warn(self):
        for path in [self.tmp / "home" / "venv" / "bin" / "dbt", self.write("tools/dbt", base=self.tmp)]:
            with self.subTest(path):
                self.assertEqual(
                    self.check(f"{path} run"),
                    [f"Task t, field f: {path} is not in the code package; add it with --include"],
                )

    def test_paths_not_in_the_code_package(self):
        for path, problem in [
            ("/usr/local/airflow/python3-virtualenv/dbt-env/bin/dbt", "is outside /usr/local/airflow/dags"),
            ("/usr/local/airflow/dags/dbt/proj", "is not in the code package"),
        ]:
            with self.subTest(path), self.assertRaises(PackagingError) as ctx:
                self.check(f"{path} run")
            self.assertIn(f"Task t, field f: {path} {problem}", str(ctx.exception))
            self.assertIn("--include", str(ctx.exception))


def uv_result(stdout="", returncode=0, stderr=""):
    return SimpleNamespace(stdout=stdout, returncode=returncode, stderr=stderr)


class TestPackages(TempDirTestCase):
    def setUp(self):
        super().setUp()
        uv = patch.object(code_package.managed_env, "_find_uv", return_value="/bin/uv")
        uv.start()
        self.addCleanup(uv.stop)

    def test_compile_parses_pins(self):
        out = "# comment\nhumanize==4.12.3\nPyYAML[extra]==6.0\n    # via x\nzope.interface==7.0\n-e ./local\n"
        with patch.object(code_package.subprocess, "run", return_value=uv_result(out)) as run:
            pins = code_package._compile(self.write("req/requirements.txt"))
        self.assertEqual(pins, {"humanize": "4.12.3", "pyyaml": "6.0", "zope-interface": "7.0"})
        command = " ".join(run.call_args[0][0])
        self.assertIn("pip compile requirements.txt", command)
        self.assertIn("--python-platform x86_64-manylinux_2_34 --python-version 3.12", command)
        self.assertIn("--only-binary :all:", command)
        self.assertEqual(run.call_args.kwargs["cwd"], self.root / "req")

    def test_packages_the_service_provides_are_left_out(self):
        provided = {"apache-airflow": "3.0.6", "boto3": "1.43.1", "duckdb": "2.0.0", "packaging": "25.0"}
        wanted = {"humanize": "4.12.3", "boto3": "1.43.1", "packaging": "24.0", "duckdb": "1.3.0", "x": "1"}
        files = {}

        def compile_(requirements, overrides=None, constraints=None):
            if overrides is None:
                return provided
            files.update(overrides=overrides.read_text(), constraints=constraints.read_text())
            return wanted

        with patch.object(code_package, "_compile", side_effect=compile_):
            bundle = packages_to_bundle(self.write("requirements.txt"))
        # duckdb may be replaced by the customer; other service packages always use the service's version
        self.assertEqual(bundle, {"humanize": "4.12.3", "duckdb": "1.3.0", "x": "1"})
        # Core packages are replaced, the rest of what the service provides (except duckdb) constrains the resolution
        self.assertEqual(files["overrides"], "apache-airflow==3.0.6\nboto3==1.43.1\n")
        self.assertEqual(files["constraints"], "packaging==25.0\n")

    def test_resolution_failure_suggests_include_for_tools(self):
        def compile_(requirements, overrides=None, constraints=None):
            if overrides is None:
                return {"sqlparse": "0.6.1"}
            raise PackagingError("uv pip compile failed:\nNo solution found")

        with (
            patch.object(code_package, "_compile", side_effect=compile_),
            self.assertRaises(PackagingError) as ctx,
        ):
            packages_to_bundle(self.write("requirements.txt", "dbt-redshift\n"))
        self.assertIn("No solution found", str(ctx.exception))
        self.assertIn("--include", str(ctx.exception))

    def test_install_command(self):
        with (
            patch.dict(os.environ, {"UV_COMPILE_BYTECODE": "1"}),
            patch.object(code_package.subprocess, "run", return_value=uv_result()) as run,
            patch.object(code_package, "print_progress"),
        ):
            code_package.install_packages({"humanize": "4.12.3"}, Path("/t"))
        command = " ".join(run.call_args[0][0])
        self.assertTrue(command.startswith("/bin/uv pip install --target /t --no-deps --no-compile-bytecode"))
        self.assertIn("humanize==4.12.3", command)
        self.assertNotIn("UV_COMPILE_BYTECODE", run.call_args.kwargs["env"])

    def test_uv_failure(self):
        with (
            patch.object(code_package.subprocess, "run", return_value=uv_result(returncode=1, stderr="no wheel")),
            self.assertRaises(PackagingError) as ctx,
        ):
            code_package._compile(self.write("requirements.txt"))
        self.assertIn("no wheel", str(ctx.exception))


class TestZip(TempDirTestCase):
    def setUp(self):
        super().setUp()
        self.zip_path = self.tmp / "d.zip"
        info = patch.object(code_package, "print_info")
        info.start()
        self.addCleanup(info.stop)

    def test_packages_at_the_root_and_dag_files_win(self):
        packages = self.tmp / "packages"
        for rel in ["humanize/__init__.py", "humanize-4.12.3.dist-info/METADATA", "bin/tool", ".lock", "common.py"]:
            self.write(rel, "package", base=packages)
        files = {"my_dag.py": self.write("my_dag.py"), "common.py": self.write("common.py", "dag folder")}
        build_zip(self.zip_path, code_package.code_entries(files, code_package.package_files(packages), []))
        with zipfile.ZipFile(self.zip_path) as zf:
            self.assertEqual(zf.read("common.py"), b"dag folder")
            names = sorted(zf.namelist())
        self.assertEqual(
            names, ["common.py", "humanize-4.12.3.dist-info/METADATA", "humanize/__init__.py", "my_dag.py"]
        )

    def test_file_modes_are_kept(self):
        script = self.write("run.sh", "echo hi")
        script.chmod(0o755)
        build_zip(self.zip_path, {"run.sh": script})
        mode = zipfile.ZipFile(self.zip_path).getinfo("run.sh").external_attr >> 16
        self.assertEqual(mode & 0o777, 0o755)

    def test_size_limit_warns_but_writes_zip(self):
        with (
            patch.object(code_package, "MAX_CODE_SIZE_BYTES", 3),
            patch.object(code_package, "print_warning") as warn,
        ):
            build_zip(self.zip_path, {"run.sh": self.write("run.sh", "echo hi")})
        self.assertTrue(self.zip_path.exists())
        self.assertIn("limit of MWAA Serverless", warn.call_args[0][0])
