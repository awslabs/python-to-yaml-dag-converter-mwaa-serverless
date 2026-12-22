from dag_converter.container.runtimes.container_runtime import ContainerRuntime


class PodmanRuntime(ContainerRuntime):
    name = "podman"
    start_hint = "podman machine start"

    def user_flags(self) -> list[str]:
        return ["--userns=keep-id"]

    def mount_options(self, read_only: bool) -> list[str]:
        return [*super().mount_options(read_only), "Z"]
