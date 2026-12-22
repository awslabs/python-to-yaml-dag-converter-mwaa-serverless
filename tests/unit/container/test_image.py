import os
import subprocess
import sys
from pathlib import Path
from unittest.mock import patch

import pytest

from dag_converter import __version__
from dag_converter.container import image, runtimes

TAG = "localhost/dag-converter:test"


def make_runtime(path):
    name = os.path.basename(path)
    return next(cls for cls in runtimes.RUNTIMES if cls.name == name)(path)


@pytest.fixture
def package(tmp_path, monkeypatch):
    """A fake dag_converter package with the container files."""
    pkg = tmp_path / "dag_converter"
    (pkg / "container").mkdir(parents=True)
    (pkg / "container" / "Dockerfile").write_text("FROM scratch\n")
    (pkg / "container" / "service-requirements.txt").write_text("apache-airflow==3.0.6\n")
    (pkg / "container" / "service-constraints.txt").write_text("boto3==1.43.1\n")
    (pkg / "cli.py").write_text("print('hi')\n")
    monkeypatch.setattr(image, "PACKAGE_DIR", pkg)
    return pkg


def test_image_tag_changes_with_package_files(package):
    tag = image.image_tag()
    name, _, version = tag.partition(":")
    assert name == "localhost/dag-converter"
    assert version.startswith(f"{__version__}-")
    assert len(version.rsplit("-", 1)[1]) == 12
    assert image.image_tag() == tag

    (package / "__pycache__").mkdir()
    (package / "__pycache__" / "cli.cpython-312.pyc").write_bytes(b"x")
    assert image.image_tag() == tag

    for path in (
        package / "cli.py",
        package / "container" / "Dockerfile",
        package / "container" / "service-requirements.txt",
    ):
        path.write_text(path.read_text() + "# changed\n")
        changed = image.image_tag()
        assert changed != tag
        tag = changed


def test_ensure_image_reuses(package, tmp_path, monkeypatch):
    monkeypatch.setenv("HOME", str(tmp_path / "home"))
    with patch("subprocess.run", return_value=subprocess.CompletedProcess([], 0)) as run:
        image.ensure_image(make_runtime("docker"), TAG)
    run.assert_called_once_with(
        ["docker", "image", "inspect", TAG], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL
    )


def test_ensure_image_builds(package, tmp_path, monkeypatch):
    home = tmp_path / "home"
    monkeypatch.setenv("HOME", str(home))
    (package / "__pycache__").mkdir()
    (package / "__pycache__" / "cli.cpython-312.pyc").write_bytes(b"x")
    seen = {}

    old_image = "localhost/dag-converter:0.1.4-abc"

    def fake_run(cmd, **kwargs):
        if cmd[1] in ("image", "info"):
            return subprocess.CompletedProcess(cmd, 1 if cmd[1] == "image" else 0)
        if cmd[1] == "images":
            return subprocess.CompletedProcess(cmd, 0, f"{old_image}\n{TAG}\n", "")
        if cmd[1] == "build":
            seen["build"] = cmd
            context = Path(cmd[-1])
            seen["files"] = sorted(p.relative_to(context).as_posix() for p in context.rglob("*") if p.is_file())
        return subprocess.CompletedProcess(cmd, 0)

    with patch("subprocess.run", side_effect=fake_run) as run:
        image.ensure_image(make_runtime("finch"), TAG)
    images = [c.args[0] for c in run.call_args_list if c.args[0][1] == "images"]
    # Finch lists only :latest for a bare repository argument
    assert images == [
        ["finch", "images", "--format", "{{.Repository}}:{{.Tag}}", "--filter", "reference=localhost/dag-converter"]
    ]
    # The image of the earlier version is removed, the new one kept
    assert [c.args[0] for c in run.call_args_list if c.args[0][1] == "rmi"] == [["finch", "rmi", old_image]]
    command = seen["build"]
    context = Path(command[-1])
    # Under the home folder, which Finch shares with its virtual machine
    assert context.parent == home / ".cache" / "dag-converter"
    assert command == [
        "finch", "build", "--platform", "linux/amd64", "-t", TAG,
        "-f", f"{context}/dag_converter/container/Dockerfile", str(context),
    ]  # fmt: skip
    assert seen["files"] == [
        "dag_converter/cli.py",
        "dag_converter/container/Dockerfile",
        "dag_converter/container/service-constraints.txt",
        "dag_converter/container/service-requirements.txt",
    ]
    assert not context.exists()


def test_ensure_image_build_failure(package, tmp_path, monkeypatch):
    monkeypatch.setenv("HOME", str(tmp_path / "home"))
    codes = {"image": 1, "info": 0, "build": 2}
    with (
        patch("subprocess.run", side_effect=lambda cmd, **kw: subprocess.CompletedProcess(cmd, codes[cmd[1]])),
        pytest.raises(runtimes.ContainerError, match="exit code 2"),
    ):
        image.ensure_image(make_runtime("docker"), TAG)


@pytest.mark.parametrize(
    ("runtime", "platform", "hint"),
    [
        ("finch", "darwin", "finch vm start"),
        ("finch", "linux", "with sudo"),
        ("/usr/bin/docker", "linux", "start Docker"),
    ],
)
def test_ensure_image_runtime_not_running(package, monkeypatch, runtime, platform, hint):
    monkeypatch.setattr(sys, "platform", platform)
    with (
        patch("subprocess.run", return_value=subprocess.CompletedProcess([], 1)) as run,
        pytest.raises(runtimes.ContainerError, match=f"not running.*{hint}"),
    ):
        image.ensure_image(make_runtime(runtime), TAG)
    assert [c.args[0][1] for c in run.call_args_list] == ["image", "info"]
