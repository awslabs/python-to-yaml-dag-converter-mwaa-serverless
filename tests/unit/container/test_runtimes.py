from unittest.mock import patch

import pytest

from dag_converter.container import runtimes


@pytest.mark.parametrize(
    ("on_path", "expected"),
    [({"finch", "podman", "docker"}, "finch"), ({"podman", "docker"}, "podman"), ({"docker"}, "docker")],
)
def test_find_runtime_order(monkeypatch, on_path, expected):
    monkeypatch.delenv(runtimes.RUNTIME_ENV, raising=False)
    with patch("shutil.which", side_effect=lambda name: f"/bin/{name}" if name in on_path else None):
        runtime = runtimes.find_runtime()
    assert (runtime.path, runtime.name) == (f"/bin/{expected}", expected)


def test_find_runtime_override(monkeypatch):
    monkeypatch.setenv(runtimes.RUNTIME_ENV, "podman")
    with patch("shutil.which", side_effect=lambda name: f"/bin/{name}") as which:
        assert isinstance(runtimes.find_runtime(), runtimes.PodmanRuntime)
    which.assert_called_once_with("podman")


@pytest.mark.parametrize(
    ("path", "cls"),
    [
        ("/usr/bin/docker", runtimes.DockerRuntime),
        ("/usr/local/bin/finch", runtimes.FinchRuntime),
        ("/usr/bin/podman", runtimes.PodmanRuntime),
        ("/usr/bin/nerdctl", runtimes.DockerRuntime),  # other Docker-compatible CLIs run like Docker
    ],
)
def test_find_runtime_override_path(monkeypatch, path, cls):
    monkeypatch.setenv(runtimes.RUNTIME_ENV, path)
    with patch("shutil.which", side_effect=lambda name: name):
        runtime = runtimes.find_runtime()
    assert (type(runtime), runtime.path) == (cls, path)


@pytest.mark.parametrize(
    ("override", "message"),
    [("nerdctl", "nerdctl"), ("", "Install Docker, Finch or Podman, or use --skip-mwaa-serverless-managed-env")],
)
def test_find_runtime_missing(monkeypatch, override, message):
    monkeypatch.setenv(runtimes.RUNTIME_ENV, override)
    with patch("shutil.which", return_value=None), pytest.raises(runtimes.ContainerError, match=message):
        runtimes.find_runtime()
