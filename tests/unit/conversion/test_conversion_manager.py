import json
import shutil
import sys
import tempfile
import unittest
import zipfile
from pathlib import Path
from unittest.mock import Mock, patch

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
        manager.start_conversion_process(
            dag_file_path=self.sample_dag_file, output_dir=self.temp_output_dir, user_validate=False
        )

        # Verify S3 upload was called
        mock_s3_client.upload_file.assert_called_once()

        # Verify the upload call arguments
        call_args = mock_s3_client.upload_file.call_args[0]
        self.assertTrue(str(call_args[0]).endswith("sample_dag.yaml"))  # source file
        self.assertEqual(call_args[1], "test-bucket")  # bucket name
        self.assertEqual(call_args[2], "sample_dag.yaml")  # destination key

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
    "HERE = Path(__file__).parent\n"
)


@patch("dag_converter.code_package.init_airflow_db")
class TestConversionManagerCodePackage(unittest.TestCase):
    """Real conversions in code package mode, in a temporary folder"""

    def setUp(self):
        self.temp_dir = tempfile.TemporaryDirectory()
        self.root = Path(self.temp_dir.name).resolve() / "airflow"
        self.dags = self.root / "dags"
        self.output = self.root.parent / "out"
        # Stands for /usr/local/airflow/dags, where the Dags are converted from
        self.package_root = self.root.parent / "service_dags"
        self.write("helpers_cp/__init__.py")
        self.write("helpers_cp/mod.py", "def func():\n    return 1\n")
        self.write("helpers_cp/other.py", "VALUE = 1\n")
        self.write("scripts/run.sh", "echo hi\n")
        self.write("unused.txt")

    def tearDown(self):
        for name in [n for n in sys.modules if n.startswith("helpers_cp")]:
            del sys.modules[name]
        self.temp_dir.cleanup()

    def write(self, rel, content=""):
        path = self.dags / rel
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(content)

    def write_dag(self, dag_id, task, prelude=""):
        self.write(
            f"{dag_id}.py",
            DAG_HEADER
            + prelude
            + f"with DAG('{dag_id}', start_date=datetime(2024, 1, 1), schedule=None) as dag:\n    {task}\n",
        )

    def convert(self, path, validate=False, debug=False, **kwargs):
        ConversionManager(
            s3_bucket=None,
            code_package=True,
            manifest=self.output / "manifest.json",
            package_root=self.package_root,
            **kwargs,
        ).start_conversion_process(dag_file_path=path, output_dir=self.output, user_validate=validate, debug=debug)

    def names(self, dag_id):
        return sorted(zipfile.ZipFile(self.output / f"{dag_id}.zip").namelist())

    def test_every_dag_gets_the_dag_folder(self, _):
        self.write_dag(
            "a_cp",
            "PythonOperator(task_id='t', python_callable=func)\n"
            "    BashOperator(task_id='b', bash_command=f'bash {HERE}/scripts/run.sh ')",
            "from helpers_cp.mod import func\n",
        )
        self.write_dag("b_cp", "BashOperator(task_id='b', bash_command='echo')", "import helpers_cp.other\n")
        # A helper module next to the Dags is skipped, not a failed conversion
        self.write("plain_helper.py", "def helper():\n    return 1\n")
        self.convert(self.dags, validate=True, excludes=["*.txt"])
        expected = [
            "a_cp.py", "b_cp.py", "helpers_cp/__init__.py", "helpers_cp/mod.py", "helpers_cp/other.py",
            "plain_helper.py", "scripts/run.sh",
        ]  # fmt: skip
        self.assertEqual((self.names("a_cp"), self.names("b_cp")), (expected, expected))
        yaml_text = (self.output / "a_cp.yaml").read_text()
        self.assertIn("python_callable: helpers_cp.mod.func", yaml_text)
        # The Dags' paths are those of the built Dag folder
        self.assertIn(f"bash {self.package_root}/scripts/run.sh", yaml_text)
        manifest = json.loads((self.output / "manifest.json").read_text())
        self.assertEqual(sorted(manifest["dag_ids"]), ["a_cp", "b_cp"])

    def test_file_input_comes_alone(self, _):
        self.write_dag(
            "alone_cp", "PythonOperator(task_id='t', python_callable=func)", "from helpers_cp.mod import func\n"
        )
        with self.assertRaisesRegex(Exception, "DagBag import errors(.|\n)*No module named 'helpers_cp'"):
            self.convert(self.dags / "alone_cp.py")
        self.assertEqual([p.name for p in self.package_root.iterdir() if p.name != "__pycache__"], ["alone_cp.py"])

    def test_debug_output_goes_to_the_output_folder(self, _):
        self.write_dag("debug_cp", "BashOperator(task_id='b', bash_command='echo')")
        self.convert(self.dags, debug=True)
        self.assertTrue((self.output / ".initial_task_attributes").exists())

    def test_requirements_and_includes(self, init_db):
        include = self.root.parent / "inc"
        include.mkdir()
        (include / "x.txt").write_text("")
        # Bundled packages are importable while parsing, as on the service
        prelude = f"import sys, humanize\nassert sys.path[0] == {str(self.package_root)!r}\n"
        self.write_dag("inc_cp", "BashOperator(task_id='b', bash_command='echo')", prelude)

        def install(requirements, target):
            (target / "humanize").mkdir()
            (target / "humanize" / "__init__.py").write_text("")

        self.addCleanup(lambda: sys.modules.pop("humanize", None))
        with patch("dag_converter.code_package.install_requirements", side_effect=install) as bundled:
            self.convert(self.dags / "inc_cp.py", requirements=Path("req.txt"), includes=[f"{include}:extra"])
        bundled.assert_called_once()
        init_db.assert_called_once()
        self.assertLessEqual({"extra/x.txt", "humanize/__init__.py", "inc_cp.py"}, set(self.names("inc_cp")))
        self.assertNotIn(str(self.package_root), sys.path)

    @patch("dag_converter.conversion_manager.boto3")
    @patch("dag_converter.conversion_manager.cp")
    def test_host_mode_is_unchanged(self, mock_cp, mock_boto3, _):
        self.write_dag("host_cp", "BashOperator(task_id='b', bash_command='echo')")
        ConversionManager(s3_bucket="bucket").start_conversion_process(self.dags / "host_cp.py", self.output)
        self.assertEqual(mock_cp.mock_calls, [])
        mock_boto3.client.return_value.upload_file.assert_called_once()
        self.assertEqual(sorted(p.name for p in self.output.iterdir()), ["host_cp.yaml"])


if __name__ == "__main__":
    unittest.main()
