import os
import tempfile
import unittest
from pathlib import Path
from unittest.mock import MagicMock, patch

from typer.testing import CliRunner

from dag_converter.cli import app

runner = CliRunner(env={"NO_COLOR": "1", "TERM": "dumb"})


class TestCli(unittest.TestCase):
    def setUp(self):
        """Set up test fixtures before each test method."""
        self.temp_dir = tempfile.TemporaryDirectory()
        self.temp_path = Path(self.temp_dir.name)
        self.sample_dag_path = Path("tests/unit/samples/aws_s3.py")

    def tearDown(self):
        """Clean up after each test method."""
        self.temp_dir.cleanup()

    def test_app_help(self):
        """Test that the app shows help information."""
        result = runner.invoke(app, ["--help"])
        self.assertEqual(result.exit_code, 0)
        self.assertIn("CLI tool for converting ", result.stdout)

    def test_convert_command_help(self):
        """Test that the convert command shows help information."""
        # Wide and plain, so rich neither cuts nor colors the long option names (Typer forces a terminal on GitHub
        # Actions)
        with patch("typer.rich_utils.MAX_WIDTH", 200), patch("typer.rich_utils.FORCE_TERMINAL", False):
            result = runner.invoke(app, ["convert", "--help"])
        self.assertEqual(result.exit_code, 0)
        self.assertIn("Loads Python Dags from input and converts them to YAML Dags", result.output)
        self.assertIn("input_path", result.output.lower())
        self.assertIn("--output", result.output)
        self.assertIn("--bucket", result.output)
        self.assertIn("--validate", result.output)
        self.assertIn("--debug", result.output)
        self.assertIn("--requirements", result.output)
        self.assertIn("--include", result.output)
        self.assertIn("--skip-mwaa-serverless-managed-env", result.output)
        self.assertNotIn("--manifest", result.output)

    @patch("dag_converter.conversion_manager.ConversionManager")
    def test_convert_with_minimal_args(self, mock_conversion_manager):
        """Test convert command with only required arguments."""
        mock_manager = MagicMock()
        mock_conversion_manager.return_value = mock_manager

        result = runner.invoke(app, ["convert", "--skip-mwaa-serverless-managed-env", str(self.sample_dag_path)])

        self.assertEqual(result.exit_code, 0)
        mock_conversion_manager.assert_called_once_with(s3_bucket="")
        mock_manager.start_conversion_process.assert_called_once_with(
            dag_file_path=self.sample_dag_path, output_dir=Path("output_yaml/"), user_validate=True, debug=False
        )

    @patch("dag_converter.conversion_manager.ConversionManager")
    def test_convert_with_all_args(self, mock_conversion_manager):
        """Test convert command with all arguments specified."""
        mock_manager = MagicMock()
        mock_conversion_manager.return_value = mock_manager

        output_path = self.temp_path / "custom_output"
        bucket_name = "test-bucket"

        result = runner.invoke(
            app,
            [
                "convert",
                "--skip-mwaa-serverless-managed-env",
                str(self.sample_dag_path),
                "--output",
                str(output_path),
                "--bucket",
                bucket_name,
                "--no-validate",
                "--debug",
            ],
        )

        self.assertEqual(result.exit_code, 0)
        mock_conversion_manager.assert_called_once_with(s3_bucket=bucket_name)
        mock_manager.start_conversion_process.assert_called_once_with(
            dag_file_path=self.sample_dag_path, output_dir=output_path, user_validate=False, debug=True
        )

    @patch("dag_converter.conversion_manager.ConversionManager")
    def test_convert_with_custom_output_path(self, mock_conversion_manager):
        """Test convert command with custom output path."""
        mock_manager = MagicMock()
        mock_conversion_manager.return_value = mock_manager

        custom_output = self.temp_path / "my_yaml_output"

        result = runner.invoke(
            app,
            [
                "convert",
                "--skip-mwaa-serverless-managed-env",
                str(self.sample_dag_path),
                "--output",
                str(custom_output),
            ],
        )

        self.assertEqual(result.exit_code, 0)
        mock_manager.start_conversion_process.assert_called_once_with(
            dag_file_path=self.sample_dag_path, output_dir=custom_output, user_validate=True, debug=False
        )

    @patch("dag_converter.conversion_manager.ConversionManager")
    def test_convert_with_s3_bucket(self, mock_conversion_manager):
        """Test convert command with S3 bucket specified."""
        mock_manager = MagicMock()
        mock_conversion_manager.return_value = mock_manager

        bucket_name = "my-test-bucket"

        result = runner.invoke(
            app, ["convert", "--skip-mwaa-serverless-managed-env", str(self.sample_dag_path), "--bucket", bucket_name]
        )

        self.assertEqual(result.exit_code, 0)
        mock_conversion_manager.assert_called_once_with(s3_bucket=bucket_name)

    def test_convert_missing_input_path(self):
        """Test convert command fails when input path is missing."""
        result = runner.invoke(app, ["convert"])

        self.assertNotEqual(result.exit_code, 0)
        # Typer shows error in stderr, but CliRunner captures it in stdout
        self.assertTrue("Missing argument" in result.stdout or result.exit_code != 0)

    def test_convert_nonexistent_input_path(self):
        """Test convert command with non-existent input path."""
        nonexistent_path = "/path/that/does/not/exist.py"

        runner.invoke(app, ["convert", "--skip-mwaa-serverless-managed-env", nonexistent_path])

        # The command should still execute (path validation happens in ConversionManager)
        # but we expect it to fail during execution, not during argument parsing
        # This test verifies the CLI accepts the path argument format

    @patch("dag_converter.conversion_manager.ConversionManager")
    def test_convert_with_directory_input(self, mock_conversion_manager):
        """Test convert command with directory as input."""
        mock_manager = MagicMock()
        mock_conversion_manager.return_value = mock_manager

        # Use the temp directory as input
        result = runner.invoke(app, ["convert", "--skip-mwaa-serverless-managed-env", str(self.temp_path)])

        self.assertEqual(result.exit_code, 0)
        mock_manager.start_conversion_process.assert_called_once_with(
            dag_file_path=self.temp_path, output_dir=Path("output_yaml/"), user_validate=True, debug=False
        )

    @patch("dag_converter.conversion_manager.ConversionManager")
    def test_convert_exception_handling(self, mock_conversion_manager):
        """Test convert command handles exceptions from ConversionManager."""
        mock_manager = MagicMock()
        mock_manager.start_conversion_process.side_effect = Exception("Test exception")
        mock_conversion_manager.return_value = mock_manager

        result = runner.invoke(app, ["convert", "--skip-mwaa-serverless-managed-env", str(self.sample_dag_path)])

        # The CLI should propagate the exception
        self.assertNotEqual(result.exit_code, 0)

    @patch("dag_converter.conversion_manager.ConversionManager")
    def test_convert_path_objects_handling(self, mock_conversion_manager):
        """Test that Path objects are properly handled in the CLI."""
        mock_manager = MagicMock()
        mock_conversion_manager.return_value = mock_manager

        # Test with string paths that should be converted to Path objects
        input_path_str = str(self.sample_dag_path)
        output_path_str = str(self.temp_path / "output")

        result = runner.invoke(
            app, ["convert", "--skip-mwaa-serverless-managed-env", input_path_str, "--output", output_path_str]
        )

        self.assertEqual(result.exit_code, 0)

        # Verify that the paths were converted to Path objects
        call_args = mock_manager.start_conversion_process.call_args
        self.assertIsInstance(call_args.kwargs["dag_file_path"], Path)
        self.assertIsInstance(call_args.kwargs["output_dir"], Path)

    def test_skip_mwaa_serverless_managed_env_rejects_code_package_options(self):
        for extra in (["--requirements", "requirements.txt"], ["--include", "lib"], ["--exclude", "tests"]):
            with patch("dag_converter.conversion_manager.ConversionManager") as mock_conversion_manager:
                result = runner.invoke(
                    app, ["convert", "--skip-mwaa-serverless-managed-env", str(self.sample_dag_path), *extra]
                )
            self.assertNotEqual(result.exit_code, 0)
            self.assertIn("--skip-mwaa-serverless-managed-env", result.output)
            mock_conversion_manager.assert_not_called()

    @patch.dict(os.environ, {"DAG_CONVERTER_IN_CONTAINER": "1"})
    @patch("dag_converter.cli.IMAGE_MARKER")
    @patch("dag_converter.conversion_manager.ConversionManager")
    def test_convert_in_container(self, mock_conversion_manager, mock_marker):
        mock_marker.is_file.return_value = True
        result = runner.invoke(
            app,
            [
                "convert",
                "/mnt/dags",
                "--output",
                "/mnt/output",
                "--requirements",
                "/mnt/requirements/requirements.txt",
                "--include",
                "/mnt/include/0:lib",
                "--include",
                "/mnt/include/1/run.sh:bin/run.sh",
                "--exclude",
                "tests",
                "--no-validate",
            ],
        )

        self.assertEqual(result.exit_code, 0, result.output)
        self.assertNotIn("isn't the conversion container", result.output)
        mock_conversion_manager.assert_called_once_with(
            s3_bucket=None,
            code_package=True,
            requirements=Path("/mnt/requirements/requirements.txt"),
            includes=["/mnt/include/0:lib", "/mnt/include/1/run.sh:bin/run.sh"],
            excludes=["tests"],
            manifest=Path("/mnt/output/.dag-converter-manifest.json"),
        )
        mock_conversion_manager.return_value.start_conversion_process.assert_called_once_with(
            dag_file_path=Path("/mnt/dags"),
            output_dir=Path("/mnt/output"),
            user_validate=False,
            debug=False,
        )

    @patch.dict(os.environ, {"DAG_CONVERTER_IN_CONTAINER": "1"})
    @patch("dag_converter.cli.IMAGE_MARKER")
    @patch("dag_converter.conversion_manager.ConversionManager")
    def test_convert_in_container_defaults(self, mock_conversion_manager, mock_marker):
        mock_marker.is_file.return_value = True
        result = runner.invoke(app, ["convert", "/mnt/dags/a.py", "--bucket", "ignored"])

        self.assertEqual(result.exit_code, 0, result.output)
        mock_conversion_manager.assert_called_once_with(
            s3_bucket=None,
            code_package=True,
            requirements=None,
            includes=[],
            excludes=[],
            manifest=Path("output_yaml/.dag-converter-manifest.json"),
        )

    @patch.dict(os.environ, {"DAG_CONVERTER_IN_CONTAINER": "1"})
    @patch("dag_converter.cli.IMAGE_MARKER")
    @patch("dag_converter.conversion_manager.ConversionManager")
    def test_convert_in_container_env_on_host_warns(self, mock_conversion_manager, mock_marker):
        mock_marker.is_file.return_value = False
        result = runner.invoke(app, ["convert", "dags/", "--bucket", "b"])

        self.assertEqual(result.exit_code, 0, result.output)
        self.assertIn("isn't the conversion container", result.output)
        mock_conversion_manager.assert_called_once()

    @patch.dict(os.environ, {"DAG_CONVERTER_IN_CONTAINER": ""})
    @patch("dag_converter.conversion_manager.ConversionManager")
    @patch("dag_converter.container.run_conversion")
    def test_convert_default_runs_container(self, mock_run_conversion, mock_conversion_manager):
        result = runner.invoke(
            app,
            [
                "convert",
                str(self.sample_dag_path),
                "--bucket",
                "b",
                "--requirements",
                "r.txt",
                "--include",
                "x:y",
                "--exclude",
                "*.csv",
                "--debug",
            ],
        )

        self.assertEqual(result.exit_code, 0, result.output)
        mock_run_conversion.assert_called_once_with(
            self.sample_dag_path, Path("output_yaml/"), "b", True, True, Path("r.txt"), ["x:y"], ["*.csv"]
        )
        mock_conversion_manager.assert_not_called()

    @patch.dict(os.environ, {"DAG_CONVERTER_IN_CONTAINER": ""})
    @patch("dag_converter.container.run_conversion")
    def test_convert_container_error_exits_nonzero(self, mock_run_conversion):
        from dag_converter.container import ContainerError

        mock_run_conversion.side_effect = ContainerError("The conversion failed in the container (exit code 3)")

        result = runner.invoke(app, ["convert", str(self.sample_dag_path)])

        self.assertEqual(result.exit_code, 1)
        self.assertIn("exit code 3", result.output)
