"""Build the code package (zip) MWAA Serverless extracts to /usr/local/airflow/dags, on the import path before
site-packages. Runs inside the conversion container, where the inputs are mounted read-only under /mnt: it builds the
service's Dag folder at /usr/local/airflow/dags (container-local, discarded on exit) from the Dag file or folder, the
--include sources and the packages from the requirements file with their dependencies, then zips that folder.
"""

import contextlib
import logging
import os
import shutil
import subprocess
import sys
import zipfile
from collections.abc import Iterator
from fnmatch import fnmatch
from pathlib import Path, PurePosixPath
from typing import Any

from dag_converter.console_config import print_info, print_progress, print_warning

SERVICE_DAGS = "/usr/local/airflow/dags"
MAX_CODE_SIZE_BYTES = 250 * 1024 * 1024

EXCLUDED = (
    *("__pycache__", "*.pyc", ".git", ".gitignore", ".hg", ".svn", ".DS_Store", ".idea", ".vscode"),
    *(".pytest_cache", ".mypy_cache", ".ruff_cache", ".dmypy.json", ".pyre", ".tox", ".nox", ".coverage", "htmlcov"),
    *(".uv-cache", ".aws-sam", ".chalice"),
)
# --include sources are copied as they are
INCLUDE_EXCLUDED = ("__pycache__", "*.pyc")


class PackagingError(Exception):
    pass


def init_airflow_db() -> None:
    """Create the metadata database some Dags use while parsing (e.g. Variables), quietly."""
    from airflow.utils import db

    previous = logging.root.manager.disable
    logging.disable(logging.WARNING)
    try:
        db.initdb()
    finally:
        logging.disable(previous)


@contextlib.contextmanager
def code_package_env(
    input_path: Path,
    requirements: Path | None,
    includes: list[str],
    excludes: list[str],
    output: Path,
    root: Path = Path(SERVICE_DAGS),
) -> Iterator[Path]:
    """Build the Dag folder at ``root`` as the service extracts the code package, put it on the import path, and
    yield where the input is in it. A Dag file comes alone; a Dag folder comes whole, minus the excluded files."""
    if root.exists() and any(root.iterdir()):
        raise PackagingError(f"{root} is not empty")
    dag_files = (
        {input_path.name: input_path} if input_path.is_file() else dag_folder_files(input_path, excludes, output)
    )
    # The host checked the specs and passes them as SRC:DEST
    include_files = {}
    for spec in includes:
        src, _, dest = spec.rpartition(":")
        include_files.update(folder_files(Path(src), dest, INCLUDE_EXCLUDED))
    init_airflow_db()
    root.mkdir(parents=True, exist_ok=True)
    # First, while the folder is empty: pip skips the packages whose folder already exists in its target
    if requirements:
        install_requirements(requirements, root)
    owners = {path.name: "--requirements" for path in root.iterdir()}
    for owner, files in (("the Dag folder", dag_files), ("--include", include_files)):
        clashes = sorted(_top_level(files) & set(owners))
        if clashes:
            raise PackagingError(
                "Paths clash in the code package: "
                + ", ".join(f"{top} (from {owners[top]} and {owner})" for top in clashes)
            )
        owners.update(dict.fromkeys(_top_level(files), owner))
        for name, file in files.items():
            (root / name).parent.mkdir(parents=True, exist_ok=True)
            shutil.copy2(file, root / name)
    saved = list(sys.path)
    sys.path.insert(0, str(root))
    try:
        yield root / input_path.name if input_path.is_file() else root
    finally:
        sys.path[:] = saved


def install_requirements(requirements: Path, target: Path) -> None:
    """Install the requirements and their dependencies into ``target``, without the scripts in bin/. The container
    is the service's platform, so pip picks the wheels the service needs."""
    print_progress(f"Installing {requirements.name}...")
    command = [sys.executable, "-m", "pip", "install", "-r", requirements.name, "--target", str(target)]
    command += ["--no-compile", "--quiet", "--disable-pip-version-check"]
    result = subprocess.run(command, cwd=requirements.absolute().parent, capture_output=True, text=True)
    if result.returncode != 0:
        raise PackagingError(f"Installing {requirements.name} failed:\n{result.stderr.strip()}")
    shutil.rmtree(target / "bin", ignore_errors=True)


def _top_level(entries: dict[str, Path]) -> set[str]:
    return {name.split("/")[0] for name in entries}


def _excluded(parts: Any, patterns: tuple[str, ...]) -> bool:
    return any(fnmatch(part, pattern) for part in parts for pattern in patterns)


def folder_files(path: Path, arc: str, excluded: tuple[str, ...], skip: Path | None = None) -> dict[str, Path]:
    """Files of a file or folder by zip path under ``arc``, following symlinks, without the folder ``skip``."""
    if path.is_file():
        return {arc: path}
    skipped = os.stat(skip) if skip and skip.is_dir() else None
    files, seen = {}, set()
    for dirpath, dirnames, filenames in os.walk(path, followlinks=True):
        # The same folder can be mounted twice in the container, so the folder to skip is found by its inode
        if os.path.realpath(dirpath) in seen or (skipped and os.path.samestat(os.stat(dirpath), skipped)):
            dirnames[:] = []  # a symlink loop, or the folder to skip
            continue
        seen.add(os.path.realpath(dirpath))
        dirnames[:] = sorted(d for d in dirnames if not _excluded([d], excluded))
        for name in sorted(filenames):
            file = Path(dirpath, name)
            if not _excluded([name], excluded) and file.is_file():
                files[PurePosixPath(arc, file.relative_to(path).as_posix()).as_posix()] = file
    return files


def dag_folder_files(dags: Path, excludes: list[str], output: Path) -> dict[str, Path]:
    """The Dag folder's files by path in it, minus EXCLUDED, the --exclude patterns and the output folder. A pattern
    matches a file's path in the Dag folder or any part of it."""
    patterns = [pattern.strip("/") for pattern in excludes]
    files = {
        name: file
        for name, file in folder_files(dags, "", EXCLUDED, skip=output).items()
        if not any(fnmatch(name, p) or fnmatch(name, f"{p}/*") for p in patterns)
        and not _excluded(name.split("/"), tuple(patterns))
    }
    for name in files:
        if PurePosixPath(name).name == "pyvenv.cfg":
            print_warning(
                f"{PurePosixPath(name).parent} is a virtualenv built for this machine, not for MWAA Serverless; it is "
                "packaged as it is. Use --requirements, or --include a folder built for the service, instead"
            )
    return files


def build_zip(zip_path: Path, root: Path) -> None:
    """Zip the Dag folder, minus bytecode; file modes are kept, so scripts stay executable."""
    entries = folder_files(root, "", INCLUDE_EXCLUDED)
    size = sum(file.stat().st_size for file in entries.values())
    if size > MAX_CODE_SIZE_BYTES:
        print_warning(f"{zip_path.name} is over the {MAX_CODE_SIZE_BYTES // 2**20} MB limit of MWAA Serverless")
    with zipfile.ZipFile(zip_path, "w", zipfile.ZIP_DEFLATED) as zf:
        for arcname, file in sorted(entries.items()):
            zf.write(file, arcname)
    print_info(f"Code package {zip_path}: {len(entries)} files, {size / 2**20:.1f} MB uncompressed")
