import os

from dag_converter.container.runtimes.container_runtime import ContainerRuntime


class DockerRuntime(ContainerRuntime):
    name = "docker"
    start_hint = "start Docker"

    def user_flags(self) -> list[str]:
        return ["--user", f"{os.getuid()}:{os.getgid()}"] if hasattr(os, "getuid") else []
