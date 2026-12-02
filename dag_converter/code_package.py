"""Build the code zip MWAA Serverless extracts to /usr/local/airflow/dags (on the import path), the way
aws-lambda-builders' python_uv workflow builds a Lambda zip: the Dag folder without caches and VCS files, the packages
from the requirements file installed with uv for the service platform, and the folders added with --include. Packages
the service provides are left out, because the service's versions take precedence over the zip's.
"""

import contextlib
import os
import re
import shutil
import subprocess
import sys
import tempfile
import zipfile
from collections.abc import Iterator
from pathlib import Path, PurePosixPath
from typing import Any

from packaging.utils import canonicalize_name

from dag_converter import managed_env
from dag_converter.console_config import print_info, print_progress, print_warning

SERVICE_AIRFLOW_HOME = "/usr/local/airflow"
SERVICE_DAGS_DIR = f"{SERVICE_AIRFLOW_HOME}/dags"
MAX_CODE_SIZE_BYTES = 250 * 1024 * 1024

PYTHON_PLATFORM = "x86_64-manylinux_2_34"

SERVICE_PACKAGES = {
    "apache-airflow": "3.0.6",
    "apache-airflow-providers-amazon": "9.38.0",
    "apache-airflow-providers-duckdb": "0.2.1",
    "duckdb": "2.0.0",
    "boto3": "1.43.1",
    "botocore": "1.43.1",
    "dag-factory": "1.0.0",
    "pyyaml": None,
    "lz4": "4.4.4",
}

OVERRIDABLE_PACKAGES = {"duckdb"}

EXCLUDED = shutil.ignore_patterns(
    *("__pycache__", "*.pyc", ".git", ".gitignore", ".hg", ".svn", ".DS_Store", ".idea", ".vscode"),
    *(".pytest_cache", ".mypy_cache", ".ruff_cache", ".dmypy.json", ".pyre", ".tox", ".nox", ".coverage", "htmlcov"),
    *(".uv-cache", ".aws-sam", ".chalice"),
)


class PackagingError(Exception):
    pass


def find_dag_root(input_path: Path) -> Path:
    """``./dags`` if it contains the input, otherwise the input's folder (a file's parent)."""
    path = Path(input_path).absolute()
    cwd_dags = (Path.cwd() / "dags").resolve()
    for candidate in (path, *path.parents):
        if candidate.resolve() == cwd_dags:
            return candidate
    return path if path.is_dir() else path.parent


@contextlib.contextmanager
def dag_root_on_import_path(dag_root: Path) -> Iterator[None]:
    """Mirror the service, where the Dag folder is on the import path."""
    root = str(dag_root)
    added = root not in sys.path
    if added:
        sys.path.append(root)
    try:
        yield
    finally:
        if added:
            sys.path.remove(root)


def source_files(dag_root: Path, output_dir: Path) -> dict[str, Path]:
    """Files of the Dag folder by zip path, without excluded names and the output folder."""
    # Symlinked folders are followed, as in aws-lambda-builders; seen folders are skipped to avoid loops
    seen = {Path(output_dir).resolve()}
    files = {}
    for dirpath, dirnames, filenames in os.walk(dag_root, followlinks=True):
        current = Path(dirpath)
        seen.add(current.resolve())
        excluded = EXCLUDED(dirpath, dirnames + filenames)
        dirnames[:] = sorted(d for d in dirnames if d not in excluded and (current / d).resolve() not in seen)
        if "pyvenv.cfg" in filenames:
            print_warning(
                f"{current} is a virtualenv built for this machine, not for MWAA Serverless; it is packaged as it is. "
                "Use --requirements, or --include a folder built for the service, instead"
            )
        for name in sorted(filenames):
            if name not in excluded and (current / name).is_file():
                files[(current / name).relative_to(dag_root).as_posix()] = current / name
    return files


def parse_include(spec: str) -> tuple[Path, str]:
    """``SRC[:DEST]`` as (source path, zip path); DEST defaults to SRC's name."""
    src, sep, dest = spec.rpartition(":")
    if not sep or not src or not Path(src).expanduser().exists():
        src, dest = spec, ""
    path = Path(src).expanduser()
    if not path.exists():
        raise PackagingError(f"--include {spec}: {path} does not exist")
    dest = PurePosixPath(dest or path.absolute().name).as_posix().strip("/")
    if not dest or dest == "." or ".." in PurePosixPath(dest).parts:
        raise PackagingError(f"--include {spec}: {dest!r} is not a path inside the code package")
    return path, dest


def include_files(src: Path, dest: str) -> dict[str, Path]:
    """Files of an --include source by zip path, as they are except Python caches."""
    if src.is_file():
        return {dest: src}
    return {
        f"{dest}/{name}": file
        for name, file in _tree(src).items()
        if not name.endswith(".pyc") and "__pycache__" not in name.split("/")
    }


def package_files(packages_dir: Path) -> dict[str, Path]:
    """Files of the installed packages by zip path, without uv's scripts and lock file."""
    return {name: file for name, file in _tree(packages_dir).items() if not name.startswith("bin/") and name != ".lock"}


def _tree(root: Path) -> dict[str, Path]:
    return {file.relative_to(root).as_posix(): file for file in sorted(root.rglob("*")) if file.is_file()}


def code_entries(
    dag_files: dict[str, Path], packages: dict[str, Path], includes: list[tuple[Path, str]]
) -> dict[str, Path]:
    """Packages at the zip root, then the Dag folder's files (which win on name clashes, as in aws-lambda-builders),
    then the --include folders, which must not clash with either."""
    entries = {**packages, **dag_files}
    taken = {name.split("/")[0]: "the Dag folder" for name in dag_files}
    taken.update({name.split("/")[0]: "--requirements" for name in packages})
    for src, dest in includes:
        top = dest.split("/")[0]
        if top in taken:
            raise PackagingError(
                f"{src}: {dest} clashes with {top} from {taken[top]} in the code package; "
                f"choose another place with --include {src}:<folder>"
            )
        entries.update(include_files(src, dest))
    return entries


def _uv(args: list[str], cwd: Path | None = None) -> str:
    env = managed_env.installer_env(managed_env.cache_root())
    # uv rejects --no-compile-bytecode when this is set
    env.pop("UV_COMPILE_BYTECODE", None)
    target = ["--python-platform", PYTHON_PLATFORM, "--python-version", managed_env.TARGET_PYTHON]
    target += ["--only-binary", ":all:", "--quiet"]
    result = subprocess.run([managed_env._find_uv(), *args, *target], cwd=cwd, env=env, capture_output=True, text=True)
    if result.returncode != 0:
        raise PackagingError(f"uv {args[0]} {args[1]} failed:\n{result.stderr.strip()}")
    return result.stdout


def _compile(requirements: Path, overrides: Path | None = None, constraints: Path | None = None) -> dict[str, str]:
    """{name: version} of the requirements and their dependencies, resolved for the service platform."""
    args = ["pip", "compile", requirements.name, "--no-header", "--no-annotate"]
    args += ["--overrides", str(overrides)] if overrides else []
    args += ["--constraints", str(constraints)] if constraints else []
    out = _uv(args, cwd=requirements.parent)
    pins = (re.match(r"^([A-Za-z0-9._-]+)(?:\[[^\]]*\])?==(\S+)", line) for line in out.splitlines())
    return {canonicalize_name(m[1]): m[2] for m in pins if m}


def packages_to_bundle(requirements: Path) -> dict[str, str]:
    """Packages from the requirements file, with their dependencies, that the service does not provide."""
    with tempfile.TemporaryDirectory() as tmp:
        service = Path(tmp, "service.txt")
        service.write_text(_pins(SERVICE_PACKAGES))
        provided = _compile(service)
        core = set(managed_env.SERVICE_OVERRIDES)
        overrides = Path(tmp, "overrides.txt")
        overrides.write_text(_pins({n: v for n, v in provided.items() if n in core}))
        constraints = Path(tmp, "constraints.txt")
        constraints.write_text(_pins({n: v for n, v in provided.items() if n not in core | OVERRIDABLE_PACKAGES}))
        try:
            wanted = _compile(requirements.absolute(), overrides, constraints)
        except PackagingError as e:
            raise PackagingError(f"{e}\n\nFor tools such as dbt, build them separately and use --include") from e
    return {
        name: version
        for name, version in wanted.items()
        if name not in provided or (name in OVERRIDABLE_PACKAGES and version != provided[name])
    }


def _pins(packages: dict[str, str | None]) -> str:
    return "".join(f"{name}=={version}\n" if version else f"{name}\n" for name, version in packages.items())


def install_packages(packages: dict[str, str], target: Path) -> None:
    """Install the packages (without their dependencies, which are listed already) into ``target``."""
    print_progress(f"Installing {len(packages)} packages for linux x86_64 / Python {managed_env.TARGET_PYTHON}...")
    pins = [f"{name}=={version}" for name, version in sorted(packages.items())]
    _uv(["pip", "install", "--target", str(target), "--no-deps", "--no-compile-bytecode", *pins])


def build_zip(zip_path: Path, entries: dict[str, Path]) -> None:
    """Write the zip; file modes are kept, so scripts stay executable."""
    size = sum(file.stat().st_size for file in entries.values())
    if size > MAX_CODE_SIZE_BYTES:
        print_warning(
            f"{zip_path.name} is over the {managed_env.format_size(MAX_CODE_SIZE_BYTES)} limit of MWAA Serverless"
        )
    with zipfile.ZipFile(zip_path, "w", zipfile.ZIP_DEFLATED) as zf:
        for arcname, file in entries.items():
            zf.write(file, arcname)
    print_info(f"Code package {zip_path}: {len(entries)} files, {managed_env.format_size(size)} uncompressed")


def path_mappings(dag_root: Path, includes: list[tuple[Path, str]], airflow_home: Path) -> list[tuple[str, str]]:
    """(local path, service path) for the Dag folder, each --include and the parse-time Airflow home, longest local
    path first."""
    pairs = [
        (dag_root, SERVICE_DAGS_DIR),
        *((src, f"{SERVICE_DAGS_DIR}/{dest}") for src, dest in includes),
        (airflow_home, SERVICE_AIRFLOW_HOME),
    ]
    mappings = {local: service for path, service in pairs for local in (os.path.abspath(path), os.path.realpath(path))}
    return sorted(mappings.items(), key=lambda item: -len(item[0]))


def rewrite_paths(obj: Any, mappings: list[tuple[str, str]]) -> Any:
    """Replace each local path in every string with its path on the service."""
    if not mappings:
        return obj
    pattern = re.compile("|".join(rf"{re.escape(local)}(?=/|$|\s|['\"])" for local, _ in mappings))
    services = dict(mappings)

    def rewrite(value: Any) -> Any:
        if isinstance(value, dict):
            return {key: rewrite(item) for key, item in value.items()}
        if isinstance(value, list):
            return [rewrite(item) for item in value]
        return pattern.sub(lambda m: services[m[0]], value) if isinstance(value, str) else value

    return rewrite(obj)


# Folders the service image has too
SYSTEM_PATHS = ("/bin", "/sbin", "/usr", "/lib", "/lib64", "/etc", "/dev", "/proc", "/sys", "/run", "/tmp", "/var")
# An absolute path in a string, but not the path of a URL (s3://bucket/key)
ABSOLUTE_PATH = re.compile(r"(?<![\w.:/~-])/[^\s'\"`,;:()\[\]{}<>|]+")


def check_paths(obj: Any, entries: dict[str, Path]) -> None:
    """Check the paths left in the YAML after rewriting: a path under /usr/local/airflow must be in the code package
    (extracted to /usr/local/airflow/dags), else raise; a local path (under the home folder or existing here, outside
    the system folders) won't exist on the service, so warn."""
    homes = {home for home in (Path.home(), Path.home().resolve()) if home != Path("/")}
    packaged = {"/".join(parts[:i]) for parts in (n.split("/") for n in entries) for i in range(1, len(parts) + 1)}
    errors = []
    for where, path in _absolute_paths(obj):
        local = Path(path)
        if path in (SERVICE_AIRFLOW_HOME, SERVICE_DAGS_DIR):
            continue
        if local.is_relative_to(SERVICE_DAGS_DIR):
            # Globs are checked up to the first wildcard
            if re.split(r"/[^/]*[*?]", path.removeprefix(f"{SERVICE_DAGS_DIR}/"))[0] not in packaged:
                errors.append(f"{_where(where)}: {path} is not in the code package")
        elif local.is_relative_to(SERVICE_AIRFLOW_HOME):
            errors.append(f"{_where(where)}: {path} is outside {SERVICE_DAGS_DIR}")
        elif any(map(local.is_relative_to, homes)) or (
            not any(map(local.is_relative_to, SYSTEM_PATHS)) and local.exists()
        ):
            print_warning(f"{_where(where)}: {path} is not in the code package; add it with --include")
    if errors:
        raise PackagingError(
            "Paths in the YAML will not exist on MWAA Serverless:\n"
            + "\n".join(f"  - {error}" for error in errors)
            + "\nFiles the YAML uses must exist when converting; add those outside the Dag folder with --include"
        )


def _absolute_paths(obj: Any) -> Iterator[tuple[str, str]]:
    """(location, normalized path) of every absolute path in the YAML's strings."""
    for where, value in _strings(obj):
        for match in ABSOLUTE_PATH.findall(value):
            yield where, os.path.normpath(match.rstrip("."))


def _strings(obj: Any, path: str = "") -> Iterator[tuple[str, str]]:
    """(location, value) of every string in the YAML."""
    if isinstance(obj, dict):
        for key, value in obj.items():
            yield from _strings(value, f"{path}.{key}" if path else str(key))
    elif isinstance(obj, list):
        for index, value in enumerate(obj):
            yield from _strings(value, f"{path}[{index}]")
    elif isinstance(obj, str):
        yield path, obj


def _where(path: str) -> str:
    _, _, rest = path.partition(".tasks.")
    return f"Task {rest.split('.')[0]}, field {rest.partition('.')[2]}" if rest else path
