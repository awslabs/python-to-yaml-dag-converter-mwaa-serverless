"""Run the conversion in a container that matches the MWAA Serverless runtime.

``run_conversion`` checks the paths, gets the image (``image.py``), builds the ``run`` command
(``run_command.py``), runs it, reads the manifest the conversion writes, and uploads the results with --bucket
(``upload_outputs``). The Docker, Podman and Finch runtimes are in ``runtimes/``; the image is built from ``Dockerfile``
here.
"""

import json
import os
import subprocess
from pathlib import Path

from dag_converter.console_config import print_info
from dag_converter.container.image import PACKAGE_DIR, ensure_image, image_tag
from dag_converter.container.run_command import MANIFEST_NAME, build_run_command, parse_include
from dag_converter.container.runtimes import ContainerError, find_runtime

__all__ = [
    "MANIFEST_NAME",
    "PACKAGE_DIR",
    "ContainerError",
    "build_run_command",
    "ensure_image",
    "image_tag",
    "parse_include",
    "run_conversion",
    "upload_outputs",
]


def upload_outputs(bucket: str, output: Path, dag_ids: list[str]) -> None:
    """Upload each Dag's YAML and code package from the host, with the caller's AWS credentials."""
    from dag_converter.conversion_manager import ConversionManager

    manager = ConversionManager(s3_bucket=bucket)
    for dag_id in dag_ids:
        for name in (f"{dag_id}.yaml", f"{dag_id}.zip"):
            try:
                manager.upload_to_s3(name, output / name)
            except Exception as e:
                raise ContainerError(f"Failed to upload {name} to S3: {e}") from e


def sudo_user() -> tuple[int, int] | None:
    """The user who ran us with sudo (Finch on Linux needs root), so the files we write can be given back."""
    uid, gid = os.environ.get("SUDO_UID"), os.environ.get("SUDO_GID")
    if uid and gid and hasattr(os, "geteuid") and os.geteuid() == 0:
        return int(uid), int(gid)
    return None


def root_owned(folder: Path) -> set[Path]:
    return {path for path in [folder, *folder.rglob("*")] if path.lstat().st_uid == 0} if folder.exists() else set()


def run_conversion(
    input_path: Path,
    output: Path,
    bucket: str,
    validate: bool,
    debug: bool,
    requirements: Path | None,
    includes: list[str],
    excludes: list[str],
) -> None:
    runtime = find_runtime()

    input_path = input_path.resolve()
    if not input_path.exists():
        raise ContainerError(f"{input_path} does not exist")
    if requirements:
        requirements = requirements.resolve()
        if not requirements.is_file():
            raise ContainerError(f"--requirements {requirements} is not a file")
    if output.exists() and not output.is_dir():
        raise ContainerError(f"--output {output} is not a folder")
    user = sudo_user()
    before = root_owned(output.resolve()) if user else set()
    output.mkdir(parents=True, exist_ok=True)
    output = output.resolve()

    tag = image_tag()
    # Checks the paths before a long first build
    command = build_run_command(runtime, tag, input_path, output, requirements, includes, validate, debug, excludes)
    ensure_image(runtime, tag)

    manifest = output / MANIFEST_NAME
    manifest.unlink(missing_ok=True)
    print_info(f"Converting in {tag} with {runtime.name}")
    result = subprocess.run(command)
    if user:
        for path in root_owned(output) - before:
            os.chown(path, *user, follow_symlinks=False)
    try:
        if result.returncode != 0:
            raise ContainerError(f"The conversion failed in the container (exit code {result.returncode})")
        dag_ids = json.loads(manifest.read_text())["dag_ids"]
    except (OSError, ValueError, KeyError) as e:
        raise ContainerError(f"The conversion container wrote no valid {MANIFEST_NAME}: {e}") from e
    finally:
        manifest.unlink(missing_ok=True)
    print_info(f"{len(dag_ids)} Dag(s) converted. Please check the following directory for output: {output}")
    if bucket:
        upload_outputs(bucket, output, dag_ids)
