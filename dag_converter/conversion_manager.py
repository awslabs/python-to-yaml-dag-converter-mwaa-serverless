import json
import shutil
from pathlib import Path

import boto3
from airflow.utils.file import might_contain_dag

from dag_converter import code_package as cp
from dag_converter.cleanup import get_cleanup_dag
from dag_converter.console_config import print_error, print_info, print_progress, print_success
from dag_converter.conversion.converter import get_converted_format
from dag_converter.dagbag import get_dag_object
from dag_converter.schema_parser import ArgumentValidator
from dag_converter.taskflow_parser import TaskFlowAnalyzer
from dag_converter.yaml_format import build_yaml
from dag_converter.yaml_validator import validate_yaml_with_dagbag

YAML_EXTENSION = ".yaml"
VALIDATOR_SCHEMA_FILE = "validator_schema.yaml"
TASK_ATTRIBUTES_FILE = ".initial_task_attributes"
TEMPORARY_DAG_ID = "temp-id"


class ConversionManager:
    def __init__(
        self,
        s3_bucket: str | None,
        code_package: bool = False,
        requirements: Path | None = None,
        includes: list[str] | None = None,
        excludes: list[str] | None = None,
        manifest: Path | None = None,
        package_root: Path = Path(cp.SERVICE_DAGS),
    ):
        """With ``code_package`` (inside the conversion container), build the Dag folder at ``package_root``, convert
        the Dags from there, and also write a code package per Dag and the manifest listing them."""
        self.s3_bucket = s3_bucket
        self.code_package = code_package
        self.requirements = requirements
        self.includes = includes or []
        self.excludes = excludes or []
        self.manifest = manifest
        self.package_root = package_root
        if s3_bucket:
            self.s3_client = boto3.client("s3")

    def start_conversion_process(self, dag_file_path: Path, output_dir: Path, user_validate=False, debug=False) -> None:
        if not self.code_package:
            self._convert(dag_file_path, output_dir, user_validate, debug)
            return
        self._dag_ids: list[str] = []
        self._first_zip: Path | None = None
        with cp.code_package_env(
            dag_file_path, self.requirements, self.includes, self.excludes, output_dir, self.package_root
        ) as dag_path:
            self._convert(dag_path, output_dir, user_validate, debug)
        if self.manifest:
            self.manifest.write_text(json.dumps({"dag_ids": self._dag_ids}))

    def _convert(self, dag_file_path: Path, output_dir: Path, user_validate: bool, debug: bool) -> None:
        if not dag_file_path.exists():
            raise FileNotFoundError("Dag file not found")
        if output_dir.exists() and not output_dir.is_dir():
            raise ValueError("Expected directory for output path")
        output_dir.mkdir(parents=True, exist_ok=True)

        if dag_file_path.is_file():
            self.start_file_conversion_process(
                dag_file_path=dag_file_path, output_dir=output_dir, user_validate=user_validate
            )
            return

        total_errors = 0
        file_count = 0
        for child in dag_file_path.glob("*.py"):
            # Helper modules next to the Dags are packaged, not converted
            if self.code_package and child.is_file() and not might_contain_dag(str(child), safe_mode=True):
                print_info(f"Skipping {child.name}: no Dag in it")
                continue
            if child.is_file():
                file_count += 1
                try:
                    self.start_file_conversion_process(
                        dag_file_path=child.absolute(), output_dir=output_dir, user_validate=user_validate, debug=debug
                    )
                except Exception as e:
                    total_errors += 1
                    print_error(f"Failed to convert {child.name}. Error: {e}")

        if total_errors > 0:
            print_error(f"Failed to convert {total_errors} out of {file_count} files from {dag_file_path}")
            raise Exception("Conversion failed for { total_errors} out of {file_count} files from {dag_file_path ")
        else:
            print_success(f"Successfully converted {file_count} files from {dag_file_path}")

    def start_file_conversion_process(
        self, dag_file_path: Path, output_dir: Path, user_validate=False, debug=False
    ) -> list[str]:
        schema_file_path = Path(__file__).absolute().parent / VALIDATOR_SCHEMA_FILE
        validator = ArgumentValidator(schema_file_path)

        dag_object_list = get_dag_object(dag_file_path)

        result_output_files: list[Path] = []
        result_output_yaml = []

        # Supports multiple Dags in a single file
        for dag_object in dag_object_list:
            # Output each Dag in a different file
            output_path = output_dir / f"{dag_object.dag_id}{YAML_EXTENSION}"
            result_output_files.append(output_path)

            # Output task attributes to intermediate file for debugging DagBag attributes
            if debug:
                # The converter's own folder is read-only in the conversion container
                attributes_dir = output_dir if self.code_package else Path(__file__).parent
                with open(attributes_dir / TASK_ATTRIBUTES_FILE, "w+") as f:
                    for attr_name, attr_value in vars(dag_object).items():
                        f.write(f"{attr_name}: {attr_value}\n")
                    f.write("\n")
                    for task in dag_object.tasks:
                        f.write(f"Task: {task.task_id}\n")
                        for attr_name, attr_value in vars(task).items():
                            f.write(f"  {attr_name}: {attr_value}\n")
                        for attr_name in dir(task):
                            try:
                                attr_value = getattr(task, attr_name)
                                f.write(f"  {attr_name}: {attr_value}\n")
                            except Exception as e:
                                f.write(f"  {attr_name}: <Error accessing attribute: {e}>\n")
                        f.write("\n")

            taskflow_parser = TaskFlowAnalyzer(dag_file_path)
            dag_formatted = get_converted_format(taskflow_parser, dag_object, dag_file_path, validator)
            dag_cleaned = get_cleanup_dag(dag_formatted)
            dag_yaml = build_yaml(dag_cleaned)

            # Validation with Dag Factory
            is_valid = True
            if user_validate:
                print_progress("Validating YAML...")

                # Temporarily rename DAG to avoid conflicts in DagBag
                old_dag_id = next(iter(dag_cleaned.keys()))
                renamed_dict = {TEMPORARY_DAG_ID: dag_cleaned[old_dag_id]}

                is_valid, message = validate_yaml_with_dagbag(dag_object, build_yaml(renamed_dict), dag_file_path)
                if not is_valid:
                    print_error(f"YAML validation failed: {message}")
                    with open(output_path, "w") as f:
                        f.write(str(dag_yaml))
                    print_info(f"YAML written to {output_path} despite validation failure")
                    raise Exception(f"Validation failed: {message}")
                else:
                    print_success("YAML validation successful, no errors found")

            if is_valid:
                # Output Yaml upon success
                if output_path:
                    with open(output_path, "w") as f:
                        f.write(str(dag_yaml))
                    print_success(f"YAML written to {output_path}")
                if self.code_package:
                    zip_path = output_dir / f"{dag_object.dag_id}.zip"
                    # Every Dag of the folder gets the same code package
                    if self._first_zip:
                        shutil.copyfile(self._first_zip, zip_path)
                        print_info(f"Code package {zip_path}: a copy of {self._first_zip.name}")
                    else:
                        cp.build_zip(zip_path, self.package_root)
                        self._first_zip = zip_path
                    self._dag_ids.append(dag_object.dag_id)

                if self.s3_bucket:
                    self.upload_to_s3(output_path.name, output_path)

            print_info("\n\n----------------------------------------------------------------------------------\n\n")
            result_output_yaml.append(dag_yaml)

            # In the container the output folder is a mount; the host prints the real one
            print_info(
                f"{len(dag_object_list)} Dag Object(s) found."
                + ("" if self.code_package else f" Please check the following directory for output: {output_dir}")
            )

        return result_output_yaml

    def upload_to_s3(self, dag_file_name: str, output_path: Path):
        """
        Upload the DAG YAML content to the specified S3 bucket.

        Args:
            output_path (Path): File containing the YAML
            dag_file_name (str): S3 file name
        """
        try:
            print_progress(f"Attempting to upload DAG YAML to s3://{self.s3_bucket}/{dag_file_name}")
            self.s3_client.upload_file(output_path, self.s3_bucket, dag_file_name)

            print_success(f"Successfully uploaded DAG YAML to s3://{self.s3_bucket}/{dag_file_name}")
            return f"s3://{self.s3_bucket}/{dag_file_name}"

        except Exception as e:
            print_error(f"Failed to upload DAG YAML to S3: {e}")
            raise e
