import os
import shutil
import sys
import tempfile
import unittest
import zipfile
from pathlib import Path
from unittest.mock import Mock, patch

import yaml

from dag_converter.conversion_manager import ConversionManager


class TestConversionManager(unittest.TestCase):
    """Test cases for ConversionManager class"""

    def setUp(self):
        print("path", sys.path)
        """Set up test fixtures before each test method."""
        self.temp_dir = Path(tempfile.mkdtemp())
        self.temp_output_dir = Path(tempfile.mkdtemp())

        # Reference to sample files in the samples folder
        samples_dir = Path(__file__).parent.parent / "samples"

        # Copy sample files to temp directory for testing
        self.sample_dag_file = self.temp_dir / "sample_dag.py"
        python_operator_sample = samples_dir / "python_operator_test.py"
        shutil.copy2(python_operator_sample, self.sample_dag_file)

        # Copy multiple DAGs sample file for batch testing
        self.sample_dag2_file = self.temp_dir / "bash_dag.py"
        multiple_dags_sample = samples_dir / "multiple_dags_test.py"
        shutil.copy2(multiple_dags_sample, self.sample_dag2_file)

    def tearDown(self):
        """Clean up test fixtures after each test method."""
        shutil.rmtree(self.temp_dir)
        shutil.rmtree(self.temp_output_dir)

    @patch("dag_converter.conversion_manager.get_dag_object")
    @patch("dag_converter.conversion_manager.get_converted_format")
    @patch("dag_converter.conversion_manager.get_cleanup_dag")
    @patch("dag_converter.conversion_manager.build_yaml")
    @patch("dag_converter.conversion_manager.ArgumentValidator")
    @patch("dag_converter.conversion_manager.TaskFlowAnalyzer")
    def test_single_file_conversion_success(
        self,
        mock_taskflow,
        mock_validator_class,
        mock_build_yaml,
        mock_cleanup,
        mock_convert,
        mock_get_dag,
    ):
        """Test successful conversion of a single Python DAG file to YAML"""

        # Setup mocks
        mock_dag = Mock()
        mock_dag.dag_id = "sample_dag"
        mock_dag.tasks = []
        mock_get_dag.return_value = [mock_dag]

        mock_validator = Mock()
        mock_validator_class.return_value = mock_validator

        mock_convert.return_value = {"sample_dag": {"dag_id": "sample_dag"}}
        mock_cleanup.return_value = {"sample_dag": {"dag_id": "sample_dag"}}
        mock_build_yaml.return_value = "dag_id: sample_dag\n"

        # Create ConversionManager instance
        manager = ConversionManager(s3_bucket=None)

        # Test single file conversion
        manager.start_conversion_process(
            dag_file_path=self.sample_dag_file, output_dir=self.temp_output_dir, user_validate=False
        )

        # Verify the conversion process was called
        mock_get_dag.assert_called_once()
        mock_convert.assert_called_once()
        mock_cleanup.assert_called_once()
        mock_build_yaml.assert_called_once()

        # Verify output file was created
        output_file = self.temp_output_dir / "sample_dag.yaml"
        self.assertTrue(output_file.exists())

        # Verify file content
        with open(output_file) as f:
            content = f.read()
            self.assertEqual(content, mock_build_yaml.return_value)

    @patch("dag_converter.conversion_manager.get_dag_object")
    @patch("dag_converter.conversion_manager.get_converted_format")
    @patch("dag_converter.conversion_manager.get_cleanup_dag")
    @patch("dag_converter.conversion_manager.build_yaml")
    @patch("dag_converter.conversion_manager.ArgumentValidator")
    @patch("dag_converter.conversion_manager.TaskFlowAnalyzer")
    def test_batch_conversion_success(
        self,
        mock_taskflow,
        mock_validator_class,
        mock_build_yaml,
        mock_cleanup,
        mock_convert,
        mock_get_dag,
    ):
        """Test successful batch conversion of multiple Python DAG files to YAML"""

        # Setup mocks for first DAG
        mock_dag1 = Mock()
        mock_dag1.dag_id = "sample_dag"
        mock_dag1.tasks = []

        # Setup mocks for second DAG
        mock_dag2 = Mock()
        mock_dag2.dag_id = "bash_dag"
        mock_dag2.tasks = []

        # Mock get_dag_object to return different DAGs for different files
        def mock_get_dag_side_effect(file_path):
            if "sample_dag.py" in str(file_path):
                return [mock_dag1]
            elif "bash_dag.py" in str(file_path):
                return [mock_dag2]
            return []

        mock_get_dag.side_effect = mock_get_dag_side_effect

        mock_validator = Mock()
        mock_validator_class.return_value = mock_validator

        # Mock conversion results
        def mock_convert_side_effect(*args):
            dag_obj = args[1]  # Second argument is dag_object
            if dag_obj.dag_id == "sample_dag":
                return {"sample_dag": {"dag_id": "sample_dag"}}
            elif dag_obj.dag_id == "bash_dag":
                return {"bash_dag": {"dag_id": "bash_dag"}}
            return {}

        mock_convert.side_effect = mock_convert_side_effect
        mock_cleanup.side_effect = lambda x: x  # Return input unchanged

        def mock_build_yaml_side_effect(dag_dict):
            dag_id = list(dag_dict.keys())[0]
            return f"dag_id: {dag_id}\n"

        mock_build_yaml.side_effect = mock_build_yaml_side_effect

        # Create ConversionManager instance
        manager = ConversionManager(s3_bucket=None)

        # Test batch conversion (directory input)
        manager.start_conversion_process(
            dag_file_path=self.temp_dir, output_dir=self.temp_output_dir, user_validate=False
        )

        # Verify both files were processed
        self.assertEqual(mock_get_dag.call_count, 2)
        self.assertEqual(mock_convert.call_count, 2)

        # Verify output files were created
        output_file1 = self.temp_output_dir / "sample_dag.yaml"
        output_file2 = self.temp_output_dir / "bash_dag.yaml"

        self.assertTrue(output_file1.exists())
        self.assertTrue(output_file2.exists())

        # Verify file contents
        with open(output_file1) as f:
            content1 = f.read()
            self.assertEqual(content1, "dag_id: sample_dag\n")

        with open(output_file2) as f:
            content2 = f.read()
            self.assertEqual(content2, "dag_id: bash_dag\n")

    def test_file_not_found_error(self):
        """Test that FileNotFoundError is raised when input file doesn't exist"""

        manager = ConversionManager(s3_bucket=None)

        with self.assertRaises(FileNotFoundError):
            manager.start_conversion_process(
                dag_file_path=Path("/nonexistent/file.py"), output_dir=self.temp_output_dir
            )

    def test_invalid_output_directory_error(self):
        """Test that ValueError is raised when output path is a file instead of directory"""

        # Create a file instead of directory for output
        output_file = self.temp_dir / "output.txt"
        with open(output_file, "w") as f:
            f.write("test")

        manager = ConversionManager(s3_bucket=None)

        with self.assertRaises(ValueError):
            manager.start_conversion_process(dag_file_path=self.sample_dag_file, output_dir=output_file)

    @patch("dag_converter.conversion_manager.boto3")
    @patch("dag_converter.conversion_manager.get_dag_object")
    @patch("dag_converter.conversion_manager.get_converted_format")
    @patch("dag_converter.conversion_manager.get_cleanup_dag")
    @patch("dag_converter.conversion_manager.build_yaml")
    @patch("dag_converter.conversion_manager.ArgumentValidator")
    @patch("dag_converter.conversion_manager.TaskFlowAnalyzer")
    def test_s3_upload_success(
        self,
        mock_taskflow,
        mock_validator_class,
        mock_build_yaml,
        mock_cleanup,
        mock_convert,
        mock_get_dag,
        mock_boto3,
    ):
        """Test successful S3 upload functionality"""

        # Setup mocks
        mock_s3_client = Mock()
        mock_boto3.client.return_value = mock_s3_client
        mock_s3_client.head_object.return_value = {"VersionId": "v1"}

        mock_dag = Mock()
        mock_dag.dag_id = "sample_dag"
        mock_dag.tasks = []
        mock_get_dag.return_value = [mock_dag]

        mock_validator = Mock()
        mock_validator_class.return_value = mock_validator

        mock_convert.return_value = {"sample_dag": {"dag_id": "sample_dag"}}
        mock_cleanup.return_value = {"sample_dag": {"dag_id": "sample_dag"}}
        mock_build_yaml.return_value = "dag_id: sample_dag\n"

        # Create ConversionManager instance with S3 bucket
        manager = ConversionManager(s3_bucket="test-bucket")

        # Test conversion with S3 upload
        with (
            patch("dag_converter.conversion_manager.print_success") as success,
            patch("dag_converter.conversion_manager.print_info") as info,
        ):
            manager.start_conversion_process(
                dag_file_path=self.sample_dag_file, output_dir=self.temp_output_dir, user_validate=False
            )
        # A workflow is updated with the uploaded versions
        self.assertIn("s3://test-bucket/sample_dag.zip (VersionId v1)", success.call_args[0][0])
        self.assertIn(f"directory for output: {self.temp_output_dir}", info.call_args[0][0])

        # The YAML and its code package are uploaded
        uploads = [c.args for c in mock_s3_client.upload_file.call_args_list]
        self.assertEqual(
            uploads,
            [
                (self.temp_output_dir / "sample_dag.yaml", "test-bucket", "sample_dag.yaml"),
                (self.temp_output_dir / "sample_dag.zip", "test-bucket", "sample_dag.zip"),
            ],
        )

    @patch("dag_converter.conversion_manager.get_dag_object")
    @patch("dag_converter.conversion_manager.get_converted_format")
    @patch("dag_converter.conversion_manager.get_cleanup_dag")
    @patch("dag_converter.conversion_manager.build_yaml")
    @patch("dag_converter.conversion_manager.ArgumentValidator")
    @patch("dag_converter.conversion_manager.TaskFlowAnalyzer")
    def test_multiple_dags_in_single_file(
        self,
        mock_taskflow,
        mock_validator_class,
        mock_build_yaml,
        mock_cleanup,
        mock_convert,
        mock_get_dag,
    ):
        """Test conversion of multiple DAGs in a single Python file"""

        # Setup mocks for multiple DAGs in one file
        mock_dag1 = Mock()
        mock_dag1.dag_id = "dag_1"
        mock_dag1.tasks = []

        mock_dag2 = Mock()
        mock_dag2.dag_id = "dag_2"
        mock_dag2.tasks = []

        mock_get_dag.return_value = [mock_dag1, mock_dag2]

        mock_validator = Mock()
        mock_validator_class.return_value = mock_validator

        # Mock conversion results for each DAG
        def mock_convert_side_effect(*args):
            dag_obj = args[1]  # Second argument is dag_object
            return {dag_obj.dag_id: {"dag_id": dag_obj.dag_id}}

        mock_convert.side_effect = mock_convert_side_effect
        mock_cleanup.side_effect = lambda x: x  # Return input unchanged

        def mock_build_yaml_side_effect(dag_dict):
            dag_id = list(dag_dict.keys())[0]
            return f"dag_id: {dag_id}\n"

        mock_build_yaml.side_effect = mock_build_yaml_side_effect

        # Create ConversionManager instance
        manager = ConversionManager(s3_bucket=None)

        # Test conversion
        manager.start_conversion_process(
            dag_file_path=self.sample_dag_file, output_dir=self.temp_output_dir, user_validate=False
        )

        self.assertEqual(mock_convert.call_count, 2)
        self.assertEqual(mock_build_yaml.call_count, 2)

        # Verify output files were created for both DAGs
        output_file1 = self.temp_output_dir / "dag_1.yaml"
        output_file2 = self.temp_output_dir / "dag_2.yaml"

        self.assertTrue(output_file1.exists())
        self.assertTrue(output_file2.exists())

        # Verify file contents
        with open(output_file1) as f:
            content1 = f.read()
            self.assertEqual(content1, "dag_id: dag_1\n")

        with open(output_file2) as f:
            content2 = f.read()
            self.assertEqual(content2, "dag_id: dag_2\n")


DAG_HEADER = (
    "from datetime import datetime\n"
    "from pathlib import Path\n"
    "from airflow import DAG\n"
    "from airflow.providers.standard.operators.bash import BashOperator\n"
    "from airflow.providers.standard.operators.python import PythonOperator\n"
)


class TestConversionManagerCodePackage(unittest.TestCase):
    """Real conversions that write code packages"""

    def setUp(self):
        self.temp_dir = tempfile.TemporaryDirectory()
        self.project = Path(self.temp_dir.name).resolve()
        self.root = self.project / "dags"
        (self.root / "helpers_cp").mkdir(parents=True)
        (self.root / "helpers_cp" / "__init__.py").write_text("")
        (self.root / "helpers_cp" / "mod.py").write_text("def func():\n    return 1\n")
        (self.root / "scripts").mkdir()
        (self.root / "scripts" / "run.sh").write_text("echo hi\n")
        (self.root / "code_cp.py").write_text(
            DAG_HEADER + "from helpers_cp.mod import func\n"
            "with DAG('code_cp', start_date=datetime(2024, 1, 1), schedule=None) as dag:\n"
            "    PythonOperator(task_id='t', python_callable=func)\n"
            "    BashOperator(task_id='b', bash_command=f'bash {Path(__file__).parent}/scripts/run.sh ')\n"
        )
        self.output = self.project / "out"
        self.old_cwd = os.getcwd()
        os.chdir(self.project)  # so ./dags is the Dag folder

    def tearDown(self):
        os.chdir(self.old_cwd)
        for name in [n for n in sys.modules if n.startswith("helpers_cp")]:
            del sys.modules[name]
        self.temp_dir.cleanup()

    def test_dag_folder_is_packaged_and_paths_rewritten(self):
        ConversionManager(s3_bucket=None).start_conversion_process(
            dag_file_path=Path("dags/code_cp.py"), output_dir=self.output, user_validate=True
        )
        names = sorted(zipfile.ZipFile(self.output / "code_cp.zip").namelist())
        self.assertEqual(names, ["code_cp.py", "helpers_cp/__init__.py", "helpers_cp/mod.py", "scripts/run.sh"])
        yaml_text = (self.output / "code_cp.yaml").read_text()
        self.assertIn("python_callable: helpers_cp.mod.func", yaml_text)
        self.assertIn("bash_command: 'bash /usr/local/airflow/dags/scripts/run.sh '", yaml_text)

    def convert(self, dag_id, task, prelude="", validate=True, **manager_kwargs):
        """Write a Dag with one task, convert it and return its YAML."""
        (self.root / f"{dag_id}.py").write_text(
            DAG_HEADER
            + prelude
            + f"with DAG('{dag_id}', start_date=datetime(2024, 1, 1), schedule=None) as dag:\n    {task}\n"
        )
        ConversionManager(**{"s3_bucket": None, **manager_kwargs}).start_conversion_process(
            dag_file_path=self.root / f"{dag_id}.py", output_dir=self.output, user_validate=validate
        )
        return (self.output / f"{dag_id}.yaml").read_text()

    def test_callable_arguments(self):
        yaml_text = self.convert(
            "sql_cp",
            "SQLExecuteQueryOperator(task_id='q', conn_id='db', sql='select 1', on_failure_callback=func)",
            "from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator\n"
            "from helpers_cp.mod import func\n",
        )
        task = yaml.safe_load(yaml_text)["sql_cp"]["tasks"]["q"]
        self.assertNotIn("handler", task)  # the operator's default
        self.assertEqual(task["on_failure_callback"], "helpers_cp.mod.func")

    def test_include_outside_the_dag_folder(self):
        runtime = self.project / "tools" / "dbt_runtime"
        (runtime / "bin").mkdir(parents=True)
        (runtime / "bin" / "dbt").write_text("#!/bin/sh\n")
        (runtime / "bin" / "dbt").chmod(0o755)
        yaml_text = self.convert(
            "dbt_cp",
            f"BashOperator(task_id='b', bash_command='{runtime}/bin/dbt run')",
            validate=False,
            includes=[f"{runtime}:dbt_runtime"],
        )
        self.assertIn("bash_command: /usr/local/airflow/dags/dbt_runtime/bin/dbt run", yaml_text)
        info = zipfile.ZipFile(self.output / "dbt_cp.zip").getinfo("dbt_runtime/bin/dbt")
        self.assertEqual((info.external_attr >> 16) & 0o777, 0o755)

    def test_requirements_are_installed_once_and_bundled(self):
        requirements = self.project / "requirements.txt"
        requirements.write_text("humanize\n")
        (self.root / "second_cp.py").write_text(
            DAG_HEADER + "with DAG('second_cp', start_date=datetime(2024, 1, 1), schedule=None) as dag:\n"
            "    BashOperator(task_id='b', bash_command='echo hi')\n"
        )

        def install(packages, target):
            (target / "humanize").mkdir(parents=True)
            (target / "humanize" / "__init__.py").write_text("")

        with (
            patch("dag_converter.code_package.packages_to_bundle", return_value={"humanize": "4.12.3"}) as resolve,
            patch("dag_converter.code_package.install_packages", side_effect=install) as installer,
        ):
            ConversionManager(s3_bucket=None, requirements=requirements).start_conversion_process(
                dag_file_path=self.root, output_dir=self.output, user_validate=False
            )
        resolve.assert_called_once_with(requirements)
        installer.assert_called_once()
        for dag_id in ("code_cp", "second_cp"):
            self.assertIn("humanize/__init__.py", zipfile.ZipFile(self.output / f"{dag_id}.zip").namelist())

    def test_parse_time_environment(self):
        (self.root / "data").mkdir()
        (self.root / "data" / "x.csv").write_text("a,b\n")
        csv = "/usr/local/airflow/dags/data/x.csv"
        cases = [
            (
                "import os\ndata = Path(os.environ['AIRFLOW_HOME']) / 'dags' / 'data' / 'x.csv'\n"
                "assert data.exists()\n",
                "f'cat {data} {data.resolve()} '",
                f"bash_command: 'cat {csv} {csv} '",
            ),
            (
                "from airflow.models import Variable\nVariable.set('k', 'value_from_variable')\n",
                "f'echo {Variable.get(\"k\")}'",
                "bash_command: echo value_from_variable",
            ),
            (
                "from airflow.configuration import conf\n",
                'f\'ls {conf.get("core", "dags_folder")}/scripts\'',
                "bash_command: ls /usr/local/airflow/dags/scripts",
            ),
        ]
        for index, (prelude, command, expected) in enumerate(cases):
            with self.subTest(expected):
                yaml_text = self.convert(
                    f"env{index}_cp", f"BashOperator(task_id='b', bash_command={command})", prelude
                )
                self.assertIn(expected, yaml_text)
                for local in ("dag-converter-airflow-", tempfile.gettempdir(), str(self.project), str(Path.home())):
                    self.assertNotIn(local, yaml_text)

    DBT_PRELUDE = "import os\ndbt = Path(os.environ['AIRFLOW_HOME']) / 'python3-virtualenv/dbt-env/bin/dbt'\n"
    DBT_TASK = "BashOperator(task_id='dbt_run', bash_command=f'{dbt} run')"

    def test_files_outside_the_dag_folder_need_include(self):
        dbt = self.project / "python3-virtualenv" / "dbt-env" / "bin" / "dbt"
        dbt.parent.mkdir(parents=True)
        dbt.write_text("#!/bin/sh\n")
        service = "/usr/local/airflow/dags/python3-virtualenv/dbt-env/bin/dbt"
        # The project folder, which holds ./dags, is the Airflow home while parsing
        for includes, command, packaged in [
            ([], f"{dbt} run", False),
            (["python3-virtualenv/dbt-env:python3-virtualenv/dbt-env"], f"{service} run", True),
        ]:
            with (
                self.subTest(includes),
                patch("dag_converter.code_package.SYSTEM_PATHS", ("/usr",)),
                patch("dag_converter.code_package.print_warning") as warn,
            ):
                yaml_text = self.convert("dbt_cp", self.DBT_TASK, self.DBT_PRELUDE, includes=includes)
                self.assertIn(f"bash_command: {command}", yaml_text)
                names = zipfile.ZipFile(self.output / "dbt_cp.zip").namelist()
                self.assertEqual("python3-virtualenv/dbt-env/bin/dbt" in names, packaged)
                self.assertEqual(warn.called, not packaged)

    @patch("dag_converter.conversion_manager.boto3")
    def test_paths_not_in_the_code_package_fail_before_upload(self, mock_boto3):
        from dag_converter.code_package import PackagingError

        # The project folder has no dbt, so nothing can be packaged for it
        with self.assertRaises(PackagingError) as ctx:
            self.convert("no_dbt_cp", self.DBT_TASK, self.DBT_PRELUDE, s3_bucket="test-bucket")
        self.assertIn(
            "Task dbt_run, field bash_command: /usr/local/airflow/python3-virtualenv/dbt-env/bin/dbt is outside",
            str(ctx.exception),
        )
        self.assertFalse((self.output / "no_dbt_cp.yaml").exists())
        mock_boto3.client.return_value.upload_file.assert_not_called()


if __name__ == "__main__":
    unittest.main()
