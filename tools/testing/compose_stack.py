"""The repo's Compose projects, brought up for one test suite.

Each project (infra/, parsing/, orchestration/) is its own Compose project,
joined to the others only through external networks -- so a suite runs plain
`docker compose -p <project>` per project, in dependency order, and tears
them down in reverse. Compose can't express that order itself: there is no
`depends_on` across projects.

Every suite gets its own project names, its own network names (the
INFRA_NETWORK_PREFIX / PARSING_API_NETWORK the compose files read) and free
host ports, so suites never collide with each other or with a dev stack
that's already up.

Readiness is polled here, not taken from `docker compose up --wait`, which
treats a one-shot init container that exited 0 as a failure.

GitHub-hosted CI runners have no GPU: DOCLING_COMPOSE_CPU_OVERLAY layers
parsing/docker-compose.cpu.yml on the parsing project (see that file).
"""

import os
import socket
import subprocess
import time
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[2]

INFRA_FILES = ["infra/docker-compose.yml"]
ORCHESTRATION_FILES = ["orchestration/docker-compose.yml"]


def parsing_files(*overlays: str) -> list[str]:
    """parsing/docker-compose.yml, the CPU overlay when the environment asks
    for it, then `overlays`. The base file must come first: Compose resolves
    relative paths (./aws-minio-config) against it."""
    files = ["parsing/docker-compose.yml"]
    if os.environ.get("DOCLING_COMPOSE_CPU_OVERLAY"):
        files.append("parsing/docker-compose.cpu.yml")
    return files + list(overlays)


def free_port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def _inspect(container: str, template: str) -> str:
    return subprocess.run(
        ["docker", "inspect", "--format", template, container],
        capture_output=True,
        text=True,
    ).stdout.strip()


def wait_healthy(container: str, *, timeout: float) -> None:
    deadline = time.monotonic() + timeout
    status = "unknown"
    while time.monotonic() < deadline:
        status = _inspect(container, "{{.State.Health.Status}}")
        if status == "healthy":
            return
        time.sleep(3)
    raise TimeoutError(f"{container} not healthy after {timeout}s (last: {status})")


def wait_completed(container: str, *, timeout: float) -> None:
    """Waits for a one-shot container to exit, and fails unless it exited 0."""
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        state = _inspect(container, "{{.State.Status}} {{.State.ExitCode}}")
        if state.startswith("exited"):
            code = state.split()[1]
            if code != "0":
                logs = subprocess.run(
                    ["docker", "logs", "--tail", "20", container],
                    capture_output=True,
                    text=True,
                )
                raise RuntimeError(
                    f"{container} exited {code}:\n{logs.stdout}{logs.stderr}"
                )
            return
        time.sleep(2)
    raise TimeoutError(f"{container} still running after {timeout}s")


def host_port(container: str, port: int) -> int:
    """The host port Docker published `port` of `container` on."""
    mapped = subprocess.run(
        ["docker", "port", container, str(port)],
        capture_output=True,
        text=True,
        check=True,
    ).stdout.split()[0]
    return int(mapped.rsplit(":", 1)[1])


class Stack:
    """One suite's projects. Use as a context manager: whatever was brought
    up is torn down on exit, volumes included, in reverse order."""

    def __init__(self, suite: str):
        self.suite = suite
        self.env = {
            "INFRA_NETWORK_PREFIX": f"{suite}-infra",
            "PARSING_API_NETWORK": f"{suite}-parsing-api",
            "MINIO_HOST_PORT": str(free_port()),
            "MINIO_CONSOLE_HOST_PORT": str(free_port()),
        }
        self._started: list[tuple[str, list[str]]] = []

    def project(self, key: str) -> str:
        return f"{self.suite}-{key}"

    def container(self, key: str, service: str) -> str:
        return f"{self.project(key)}-{service}-1"

    @property
    def minio_url(self) -> str:
        return f"http://localhost:{self.env['MINIO_HOST_PORT']}"

    def compose(self, key: str, files: list[str], *args: str, env=None) -> None:
        cmd = ["docker", "compose", "-p", self.project(key)]
        for f in files:
            cmd += ["-f", f]
        subprocess.run(
            cmd + list(args),
            cwd=REPO_ROOT,
            env={**os.environ, **self.env, **(env or {})},
            check=True,
        )

    def up(
        self,
        key: str,
        files: list[str],
        services: list[str] = (),
        *,
        healthy: list[str] = (),
        completed: list[str] = (),
        timeout: float = 600,
    ) -> None:
        """`up -d` the project (only `services`, if given), then wait for the
        `healthy` services to report healthy and the `completed` one-shots to
        exit 0."""
        self._started.append((key, files))
        self.compose(key, files, "up", "-d", *services)
        for service in completed:
            wait_completed(self.container(key, service), timeout=timeout)
        for service in healthy:
            wait_healthy(self.container(key, service), timeout=timeout)

    def up_infra(self) -> None:
        self.up("infra", INFRA_FILES, healthy=["minio"], completed=["minio-init"])

    def down(self) -> None:
        # Reverse order: a project's external networks belong to the ones
        # started before it, and Docker won't remove a network that still
        # has endpoints. Keep going past a failure, so one stuck project
        # doesn't leak the rest.
        errors = []
        while self._started:
            key, files = self._started.pop()
            try:
                self.compose(key, files, "down", "--volumes", "--remove-orphans")
            except subprocess.CalledProcessError as exc:
                errors.append(exc)
        if errors:
            raise errors[0]

    def __enter__(self) -> "Stack":
        return self

    def __exit__(self, *exc) -> None:
        self.down()
