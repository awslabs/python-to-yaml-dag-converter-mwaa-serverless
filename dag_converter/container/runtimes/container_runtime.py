import subprocess
from abc import ABC, abstractmethod
from pathlib import Path

from dag_converter.container.runtimes.container_error import ContainerError


class ContainerRuntime(ABC):
    name: str
    start_hint: str

    def __init__(self, path: str):
        self.path = path

    def _quiet(self, *args: str) -> bool:
        return subprocess.run([self.path, *args], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL).returncode == 0

    def has_image(self, tag: str) -> bool:
        return self._quiet("image", "inspect", tag)

    def check_running(self) -> None:
        if not self._quiet("info"):
            name = Path(self.path).name
            raise ContainerError(
                f"{name} is installed but not running ('{name} info' failed); {self.start_hint}, then try again"
            )

    def build(self, platform: str, tag: str, dockerfile: str, context: str) -> int:
        command = [self.path, "build", "--platform", platform, "-t", tag, "-f", dockerfile, context]
        return subprocess.run(command).returncode

    def images(self, repository: str) -> list[str]:
        """The ``repository:tag`` of every local image of ``repository``."""
        result = subprocess.run(
            # Finch lists only the :latest tag for a bare repository argument, so filter by reference instead
            [self.path, "images", "--format", "{{.Repository}}:{{.Tag}}", "--filter", f"reference={repository}"],
            capture_output=True,
            text=True,
        )
        if result.returncode:
            return []
        return [line for line in result.stdout.split() if line.startswith(f"{repository}:")]

    def remove_image(self, ref: str) -> bool:
        return self._quiet("rmi", ref)

    @abstractmethod
    def user_flags(self) -> list[str]:
        """Flags that run the container as the caller, so the files it writes are theirs."""

    def check_mount(self, host: Path) -> None:
        if ":" in str(host):
            raise ContainerError(f"Paths that contain ':' can't be mounted: {host}")

    def mount_options(self, read_only: bool) -> list[str]:
        return ["ro"] if read_only else []

    def mount_flags(self, host: Path, target: str, read_only: bool) -> list[str]:
        self.check_mount(host)
        options = ",".join(self.mount_options(read_only))
        return ["-v", f"{host}:{target}" + (f":{options}" if options else "")]
