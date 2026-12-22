"""The container runtimes the conversion can use: Docker, Podman and Finch. They share the Docker CLI, so each one only
overrides what it does differently."""

import os
import shutil
from pathlib import Path

from dag_converter.container.runtimes.container_error import ContainerError
from dag_converter.container.runtimes.container_runtime import ContainerRuntime
from dag_converter.container.runtimes.docker_runtime import DockerRuntime
from dag_converter.container.runtimes.finch_runtime import FinchRuntime
from dag_converter.container.runtimes.podman_runtime import PodmanRuntime

__all__ = [
    "RUNTIMES",
    "RUNTIME_ENV",
    "ContainerError",
    "ContainerRuntime",
    "DockerRuntime",
    "FinchRuntime",
    "PodmanRuntime",
    "find_runtime",
]

RUNTIME_ENV = "DAG_CONVERTER_CONTAINER_RUNTIME"

RUNTIMES: tuple[type[ContainerRuntime], ...] = (FinchRuntime, PodmanRuntime, DockerRuntime)


def find_runtime() -> ContainerRuntime:
    """$DAG_CONVERTER_CONTAINER_RUNTIME, else the first of finch, podman and docker on PATH."""
    if override := os.environ.get(RUNTIME_ENV):
        if path := shutil.which(override):
            name = Path(path).name.lower()
            return next((cls for cls in RUNTIMES if cls.name in name), DockerRuntime)(path)
        raise ContainerError(f"{RUNTIME_ENV}={override} was not found on PATH")
    for cls in RUNTIMES:
        if path := shutil.which(cls.name):
            return cls(path)
    raise ContainerError(
        "No container runtime found. Install Docker, Finch or Podman, or use --skip-mwaa-serverless-managed-env"
    )
