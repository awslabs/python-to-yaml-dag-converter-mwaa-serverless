"""The container ``run`` command: what is mounted where, and the arguments for the conversion inside."""

from pathlib import Path, PurePosixPath

from dag_converter.container.image import PLATFORM, cache_dir
from dag_converter.container.runtimes import ContainerError, ContainerRuntime

DAGS_MOUNT = "/mnt/dags"
OUTPUT_MOUNT = "/mnt/output"
PIP_CACHE_MOUNT = "/mnt/pip-cache"
REQUIREMENTS_MOUNT = "/mnt/requirements"
INCLUDE_MOUNT = "/mnt/include"
MANIFEST_NAME = ".dag-converter-manifest.json"


def parse_include(spec: str) -> tuple[Path, str]:
    """``SRC[:DEST]`` as (source path, destination in the code package); DEST defaults to SRC's name."""
    src, sep, dest = spec.rpartition(":")
    if not sep or not src or not Path(src).expanduser().exists():
        src, dest = spec, ""
    path = Path(src).expanduser()
    if not path.exists():
        raise ContainerError(f"--include {spec}: {path} does not exist")
    path = path.resolve()
    dest = PurePosixPath(dest or path.name).as_posix().strip("/")
    if dest in ("", ".") or ".." in PurePosixPath(dest).parts:
        raise ContainerError(f"--include {spec}: {dest!r} is not a path inside the code package")
    return path, dest


def build_run_command(
    runtime: ContainerRuntime,
    tag: str,
    input_path: Path,
    output: Path,
    requirements: Path | None,
    includes: list[str],
    validate: bool,
    debug: bool,
    excludes: list[str],
) -> list[str]:
    """The ``run`` command; ``input_path``, ``output`` and ``requirements`` must exist and be resolved."""
    # Read-only inputs, from which the conversion builds the service's Dag folder in the container
    dag_root = input_path if input_path.is_dir() else input_path.parent
    mounts = [(dag_root, DAGS_MOUNT, True), (output, OUTPUT_MOUNT, False)]
    args = ["convert", (PurePosixPath(DAGS_MOUNT) / input_path.relative_to(dag_root)).as_posix()]
    args += ["--output", OUTPUT_MOUNT]
    args += ["--validate" if validate else "--no-validate"] + (["--debug"] if debug else [])

    env = []
    if requirements:
        mounts.append((requirements.parent, REQUIREMENTS_MOUNT, True))
        mounts.append((cache_dir("pip"), PIP_CACHE_MOUNT, False))
        env = ["-e", f"PIP_CACHE_DIR={PIP_CACHE_MOUNT}"]
        args += ["--requirements", f"{REQUIREMENTS_MOUNT}/{requirements.name}"]

    for i, spec in enumerate(includes):
        src, dest = parse_include(spec)
        target = f"{INCLUDE_MOUNT}/{i}"
        mounts.append((src if src.is_dir() else src.parent, target, True))
        args += ["--include", f"{target if src.is_dir() else f'{target}/{src.name}'}:{dest}"]

    for pattern in excludes:
        args += ["--exclude", pattern]

    flags = [flag for host, target, read_only in mounts for flag in runtime.mount_flags(host, target, read_only)]
    return [runtime.path, "run", "--rm", "--platform", PLATFORM, *runtime.user_flags(), *flags, *env, tag, *args]
