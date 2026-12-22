import os
from pathlib import Path
from typing import Annotated

import typer

app = typer.Typer()
app.command()

IN_CONTAINER_ENV = "DAG_CONVERTER_IN_CONTAINER"
# Only the conversion image has this file (see container/Dockerfile)
IMAGE_MARKER = Path("/opt/dag-converter/service-constraints.txt")


@app.callback()
def callback():
    """
    CLI tool for converting Python airflow Dags to YAML Dags for DagFactory
    """


@app.command()
def convert(
    input_path: Annotated[Path, typer.Argument(help="Path containing Python Dag(s) to convert")],
    output: Annotated[Path, typer.Option(help="Path to output converted YAML Dag(s) to")] = Path("output_yaml/"),
    bucket: Annotated[str, typer.Option(help="S3 bucket to upload converted Dags to. Uses local AWS credentials")] = "",
    validate: Annotated[bool, typer.Option(help="Validate the output YAML using DagFactory")] = True,
    debug: Annotated[
        bool, typer.Option(help="Enable logging DagBag objects to .initial_task_attributes before and after conversion")
    ] = False,  # noqa 501
    requirements: Annotated[
        Path | None, typer.Option(help="requirements.txt of the packages the Dags need, added to the code package")
    ] = None,
    include: Annotated[
        list[str] | None,
        typer.Option(
            metavar="SRC[:DEST]",
            help="File or folder to add to the code package at DEST (destination) (default: its name). A Dag file "
            "is packaged alone, so include the files it uses. Can be repeated",
        ),
    ] = None,
    exclude: Annotated[
        list[str] | None,
        typer.Option(
            metavar="PATTERN",
            help="When converting a Dag folder, leave its files out of the code package: a glob matched against their "
            "path in the folder or any part of it, e.g. tests or '*.csv'. Can be repeated",
        ),
    ] = None,
    skip_managed_env: Annotated[
        bool,
        typer.Option(
            "--skip-mwaa-serverless-managed-env",
            help="Convert in the current Python environment instead of a container that matches MWAA Serverless, "
            "without a code package",
        ),
    ] = False,
):
    """
    Loads Python Dags from input and converts them to YAML Dags.
    """
    if skip_managed_env and (requirements or include or exclude):
        raise typer.BadParameter(
            "--requirements, --include and --exclude can't be used with --skip-mwaa-serverless-managed-env"
        )
    if skip_managed_env or os.environ.get(IN_CONTAINER_ENV) == "1":
        from dag_converter.container.run_command import MANIFEST_NAME
        from dag_converter.conversion_manager import ConversionManager

        if skip_managed_env:
            conversion_manager = ConversionManager(s3_bucket=bucket)
        else:
            if not IMAGE_MARKER.is_file():
                from dag_converter.console_config import print_warning

                print_warning(
                    f"{IN_CONTAINER_ENV} is set, but this isn't the conversion container: converting with this "
                    "machine's Python and packages, and --bucket is ignored. Unset it to convert in the container"
                )
            conversion_manager = ConversionManager(
                s3_bucket=None,
                code_package=True,
                requirements=requirements,
                includes=include or [],
                excludes=exclude or [],
                manifest=output / MANIFEST_NAME,
            )
        conversion_manager.start_conversion_process(
            dag_file_path=input_path, output_dir=output, user_validate=validate, debug=debug
        )
        return

    from dag_converter.console_config import print_error
    from dag_converter.container import ContainerError, run_conversion

    try:
        run_conversion(input_path, output, bucket, validate, debug, requirements, include or [], exclude or [])
    except ContainerError as e:
        print_error(str(e))
        raise typer.Exit(1) from e


if __name__ == "__main__":
    app()
