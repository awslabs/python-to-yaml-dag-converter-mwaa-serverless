"""The conversion image: tagged by the converter's files, built from container/Dockerfile when missing."""

import hashlib
import shutil
import tempfile
from pathlib import Path

from dag_converter import __version__
from dag_converter.code_package import folder_files
from dag_converter.console_config import print_info, print_progress
from dag_converter.container.runtimes import ContainerError, ContainerRuntime

PLATFORM = "linux/amd64"
IMAGE_NAME = "localhost/dag-converter"
PACKAGE_DIR = Path(__file__).resolve().parents[1]

IGNORED_NAMES = ("__pycache__", "*.pyc", ".initial_task_attributes")


def cache_dir(*parts: str) -> Path:
    path = Path.home().joinpath(".cache", "dag-converter", *parts)
    path.mkdir(parents=True, exist_ok=True)
    return path


def image_tag() -> str:
    """The tag changes with the converter's files (the Dockerfile and service requirements are among them)."""
    digest = hashlib.sha256()
    for name, path in sorted(folder_files(PACKAGE_DIR, "", IGNORED_NAMES).items()):
        digest.update(name.encode() + b"\0")
        digest.update(path.read_bytes() + b"\0")
    return f"{IMAGE_NAME}:{__version__}-{digest.hexdigest()[:12]}"


def ensure_image(runtime: ContainerRuntime, tag: str) -> None:
    """Build the image unless it exists."""
    if runtime.has_image(tag):
        return
    runtime.check_running()

    print_progress("Building the conversion image (first run only)...")
    with tempfile.TemporaryDirectory(dir=cache_dir()) as context:
        shutil.copytree(PACKAGE_DIR, Path(context, "dag_converter"), ignore=shutil.ignore_patterns(*IGNORED_NAMES))
        dockerfile = f"{context}/dag_converter/container/Dockerfile"
        code = runtime.build(PLATFORM, tag, dockerfile, context)
    if code != 0:
        raise ContainerError(f"Building the conversion image failed (exit code {code})")
    remove_old_images(runtime, tag)


def remove_old_images(runtime: ContainerRuntime, tag: str) -> None:
    """Remove the images of earlier converter versions, ~600 MB each; one still in use is left."""
    for old in runtime.images(IMAGE_NAME):
        if old != tag and runtime.remove_image(old):
            print_info(f"Removed the old conversion image {old}")
