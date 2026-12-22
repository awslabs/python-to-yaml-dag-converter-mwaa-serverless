import functools
import sys
from pathlib import Path

import yaml

from dag_converter.container.runtimes.container_error import ContainerError
from dag_converter.container.runtimes.docker_runtime import DockerRuntime


class FinchRuntime(DockerRuntime):
    name = "finch"

    @property
    def start_hint(self) -> str:
        if sys.platform == "linux":
            return "run it with sudo, with Finch's containerd and BuildKit services started"
        return "finch vm start"

    @functools.cached_property
    def shared_dirs(self) -> list[Path]:
        """The folders Finch shares with its VM: the home folder and additional_directories in ~/.finch/finch.yaml."""
        dirs = [Path.home().resolve()]
        config = Path.home() / ".finch" / "finch.yaml"
        if config.is_file():
            for entry in (yaml.safe_load(config.read_text()) or {}).get("additional_directories") or []:
                if isinstance(entry, dict) and entry.get("path"):
                    dirs.append(Path(str(entry["path"])).expanduser().resolve())
        return dirs

    def check_mount(self, host: Path) -> None:
        super().check_mount(host)
        # On Linux Finch runs natively; elsewhere its virtual machine sees only the shared folders
        if sys.platform != "linux" and not any(host.is_relative_to(d) for d in self.shared_dirs):
            raise ContainerError(
                "With Finch, every path must be in your home folder or under additional_directories in "
                f"~/.finch/finch.yaml, the only folders Finch shares with its virtual machine: {host}"
            )
