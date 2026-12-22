import json
import os
import shutil
import subprocess
import sys
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

import pytest

from dag_converter import container
from dag_converter.container import runtimes

TAG = "localhost/dag-converter:test"


@pytest.fixture
def project(tmp_path, monkeypatch):
    """A project with a dags/ folder as the current folder, under a fake home folder."""
    home = tmp_path / "home"
    root = home / "project"
    (root / "dags").mkdir(parents=True)
    (root / "dags" / "my_dag.py").write_text("")
    monkeypatch.setenv("HOME", str(home))
    monkeypatch.chdir(root)
    monkeypatch.delenv(runtimes.RUNTIME_ENV, raising=False)
    return root.resolve()


def run_command(runtime, input_path, output, requirements=None, includes=(), validate=True, debug=False, excludes=()):
    return container.build_run_command(
        make_runtime(runtime),
        TAG,
        input_path,
        output,
        requirements,
        list(includes),
        validate,
        debug,
        list(excludes),
    )


def make_runtime(path):
    name = os.path.basename(path)
    return next(cls for cls in runtimes.RUNTIMES if cls.name == name)(path)


def user_flags(runtime):
    return ["--userns=keep-id"] if runtime == "podman" else ["--user", f"{os.getuid()}:{os.getgid()}"]


# Run command


@pytest.mark.parametrize("runtime", ["docker", "finch"])
def test_run_command_docker_and_finch(project, runtime):
    output = project / "output_yaml"
    command = run_command(f"/usr/bin/{runtime}", project / "dags", output)
    assert command == [
        f"/usr/bin/{runtime}", "run", "--rm", "--platform", "linux/amd64", *user_flags(runtime),
        "-v", f"{project / 'dags'}:/mnt/dags:ro",
        "-v", f"{output}:/mnt/output",
        TAG,
        "convert", "/mnt/dags",
        "--output", "/mnt/output", "--validate",
    ]  # fmt: skip


def test_run_command_podman(project):
    output = project / "output_yaml"
    command = run_command("/usr/bin/podman", project / "dags" / "my_dag.py", output, validate=False, debug=True)
    assert command == [
        "/usr/bin/podman", "run", "--rm", "--platform", "linux/amd64", "--userns=keep-id",
        "-v", f"{project / 'dags'}:/mnt/dags:ro,Z",
        "-v", f"{output}:/mnt/output:Z",
        TAG,
        "convert", "/mnt/dags/my_dag.py",
        "--output", "/mnt/output",
        "--no-validate", "--debug",
    ]  # fmt: skip


def test_run_command_output_inside_dag_folder(project):
    output = project / "dags" / "out"
    command = run_command("docker", project / "dags", output)
    assert f"{output}:/mnt/output" in command
    assert command[command.index("--output") + 1] == "/mnt/output"


def test_run_command_requirements_and_includes(project, tmp_path):
    reqs = project / "reqs" / "requirements.txt"
    reqs.parent.mkdir()
    reqs.write_text("requests\n")
    lib = tmp_path / "libs" / "dbt_runtime"
    lib.mkdir(parents=True)
    script = tmp_path / "libs" / "run.sh"
    script.write_text("")
    output = project / "output_yaml"
    command = run_command(
        "docker", project / "dags", output, requirements=reqs, includes=[str(lib), f"{script}:bin/run.sh"]
    )
    mounts = command[command.index("-v") : command.index(TAG)]
    assert mounts[4:] == [
        "-v", f"{reqs.parent}:/mnt/requirements:ro",
        "-v", f"{Path.home() / '.cache/dag-converter/pip'}:/mnt/pip-cache",
        "-v", f"{lib.resolve()}:/mnt/include/0:ro",
        "-v", f"{script.parent.resolve()}:/mnt/include/1:ro",
        "-e", "PIP_CACHE_DIR=/mnt/pip-cache",
    ]  # fmt: skip
    assert (Path.home() / ".cache/dag-converter/pip").is_dir()
    args = command[command.index("convert") :]
    assert args[args.index("--requirements") + 1] == "/mnt/requirements/requirements.txt"
    assert [args[i + 1] for i, a in enumerate(args) if a == "--include"] == [
        "/mnt/include/0:dbt_runtime",
        "/mnt/include/1/run.sh:bin/run.sh",
    ]


def test_run_command_passes_excludes(project):
    command = run_command("docker", project / "dags", project / "out", excludes=["tests", "*.csv"])
    assert command[-4:] == ["--exclude", "tests", "--exclude", "*.csv"]


def test_parse_include(project):
    lib = project / "lib"
    lib.mkdir()
    for spec, dest in [(str(lib), "lib"), (f"{lib}:", "lib"), (f"{lib}:tools/inc/", "tools/inc")]:
        assert container.parse_include(spec) == (lib, dest)


@pytest.mark.parametrize(
    ("spec", "message"),
    [
        ("nope:x", "does not exist"),
        ("{lib}:../x", "not a path inside the code package"),
        ("{lib}:/", "not a path inside the code package"),
    ],
)
def test_run_command_include_rejected(project, spec, message):
    (project / "lib").mkdir()
    with pytest.raises(container.ContainerError, match=message):
        run_command("docker", project / "dags", project / "out", includes=[spec.format(lib=project / "lib")])


def test_run_command_rejects_colon(project, tmp_path):
    lib = tmp_path / "home" / "a:b"
    lib.mkdir()
    with pytest.raises(container.ContainerError, match="can't be mounted"):
        run_command("docker", project / "dags", project / "out", includes=[f"{lib}:lib"])


def test_finch_rejects_unshared_paths(project, tmp_path, monkeypatch):
    monkeypatch.setattr(sys, "platform", "darwin")
    outside = tmp_path / "outside"
    outside.mkdir()
    with pytest.raises(container.ContainerError, match="With Finch.*additional_directories"):
        run_command("finch", project / "dags", outside)
    # Docker doesn't need the check, nor Finch on Linux, which runs without a virtual machine
    run_command("docker", project / "dags", outside)
    monkeypatch.setattr(sys, "platform", "linux")
    run_command("finch", project / "dags", outside)


def test_finch_allows_additional_directories(project, tmp_path, monkeypatch):
    monkeypatch.setattr(sys, "platform", "darwin")
    outside = tmp_path / "outside"
    outside.mkdir()
    link = tmp_path / "link"
    link.symlink_to(outside)
    finch_dir = Path(os.environ["HOME"]) / ".finch"
    finch_dir.mkdir()
    (finch_dir / "finch.yaml").write_text(f"cpus: 2\nadditional_directories:\n  - path: {link}\n")
    run_command("finch", project / "dags", outside.resolve())


# run_conversion


@pytest.fixture
def docker(monkeypatch):
    monkeypatch.setattr(shutil, "which", lambda name: "/usr/bin/docker" if name == "docker" else None)
    monkeypatch.setattr(container, "image_tag", lambda: TAG)
    ensure = MagicMock()
    monkeypatch.setattr(container, "ensure_image", ensure)
    return ensure


def fake_container(exit_code=0, dag_ids=()):
    def run(cmd):
        output = Path(cmd[cmd.index("-v", cmd.index("-v") + 1) + 1].split(":")[0])
        if exit_code == 0:
            for dag_id in dag_ids:
                (output / f"{dag_id}.yaml").write_text("yaml")
                (output / f"{dag_id}.zip").write_bytes(b"zip")
            (output / container.MANIFEST_NAME).write_text(json.dumps({"dag_ids": list(dag_ids)}))
        return subprocess.CompletedProcess(cmd, exit_code)

    return run


DAG_IDS = ["a", "b"]


def test_run_conversion_uploads(project, docker):
    s3 = MagicMock()
    with (
        patch("subprocess.run", side_effect=fake_container(dag_ids=DAG_IDS)) as run,
        patch("boto3.client", return_value=s3) as client,
    ):
        container.run_conversion(Path("dags"), Path("out"), "my-bucket", True, False, None, [], [])
    (runtime, tag), _ = docker.call_args
    assert (type(runtime), runtime.path, tag) == (runtimes.DockerRuntime, "/usr/bin/docker", TAG)
    assert run.call_args.args[0][:2] == ["/usr/bin/docker", "run"]
    client.assert_called_once_with("s3")
    output = project / "out"
    assert [c.args for c in s3.upload_file.call_args_list] == [
        (output / name, "my-bucket", name) for name in ("a.yaml", "a.zip", "b.yaml", "b.zip")
    ]
    assert not (output / container.MANIFEST_NAME).exists()


def test_run_conversion_without_bucket(project, docker, capsys):
    with patch("subprocess.run", side_effect=fake_container(dag_ids=DAG_IDS)), patch("boto3.client") as client:
        container.run_conversion(Path("dags"), Path("out"), "", True, False, None, [], [])
    client.assert_not_called()
    # The host's output folder, not the container's mount
    assert str(project / "out") in capsys.readouterr().out.replace("\n", "")
    assert (project / "out" / "a.zip").exists()
    assert not (project / "out" / container.MANIFEST_NAME).exists()


def test_run_conversion_failure_skips_upload(project, docker):
    with (
        patch("subprocess.run", side_effect=fake_container(exit_code=3, dag_ids=DAG_IDS)),
        patch("boto3.client") as client,
        pytest.raises(container.ContainerError, match="exit code 3"),
    ):
        container.run_conversion(Path("dags"), Path("out"), "my-bucket", True, False, None, [], [])
    client.assert_not_called()


def test_run_conversion_missing_manifest(project, docker):
    with (
        patch("subprocess.run", return_value=subprocess.CompletedProcess([], 0)),
        patch("boto3.client") as client,
        pytest.raises(container.ContainerError, match="manifest"),
    ):
        container.run_conversion(Path("dags"), Path("out"), "my-bucket", True, False, None, [], [])
    client.assert_not_called()


@pytest.mark.parametrize(("euid", "sudo", "chowned"), [(0, True, True), (0, False, False), (1000, True, False)])
def test_run_conversion_gives_files_to_sudo_user(project, docker, monkeypatch, euid, sudo, chowned):
    (project / "out").mkdir()
    (project / "out" / "old.txt").write_text("")
    monkeypatch.setattr(os, "geteuid", lambda: euid, raising=False)
    if sudo:
        monkeypatch.setenv("SUDO_UID", "1000")
        monkeypatch.setenv("SUDO_GID", "1001")
    else:
        monkeypatch.delenv("SUDO_UID", raising=False)
    monkeypatch.setattr(Path, "lstat", lambda self: SimpleNamespace(st_uid=0))
    calls = []
    monkeypatch.setattr(os, "chown", lambda path, uid, gid, **kw: calls.append((Path(path).name, uid, gid)))
    with patch("subprocess.run", side_effect=fake_container(dag_ids=["a"])):
        container.run_conversion(Path("dags"), Path("out"), "", True, False, None, [], [])
    # Only what this run wrote, not old.txt or the existing output folder
    expected = [("a.yaml", 1000, 1001), ("a.zip", 1000, 1001), (container.MANIFEST_NAME, 1000, 1001)]
    assert sorted(calls) == (sorted(expected) if chowned else [])


def test_run_conversion_checks_paths_before_building(project, docker):
    with pytest.raises(container.ContainerError, match="does not exist"):
        container.run_conversion(Path("missing"), Path("out"), "", True, False, None, [], [])
    with pytest.raises(container.ContainerError, match="--requirements"):
        container.run_conversion(Path("dags"), Path("out"), "", True, False, Path("nope.txt"), [], [])
    docker.assert_not_called()
