"""Full-stack e2e layer: the real docker-compose.yml, hit through nginx --
the only entrypoint a real client would ever use. Mirrors Artemis's
compose-driven e2e pattern (see docling-serve-ray-facade-design in project
memory for the research this follows).

infra/ and parsing/ come up as deployed, as two Compose projects, through
tools/testing/compose_stack.py: this suite's own project and network names,
and free host ports for nginx and MinIO. Otherwise parsing/docker-compose.yml
runs unmodified, except in CI: GitHub-hosted runners have no GPU, so
DOCLING_COMPOSE_CPU_OVERLAY layers parsing/docker-compose.cpu.yml on top --
same patch, same version, CPU-only image and no GPU device reservation. See
that file's own header comment for the full reasoning.
"""

import time

import httpx
import pytest

from tools.testing.compose_stack import Stack, free_port, parsing_files


def _wait_for_http(url: str, *, timeout: float) -> None:
    deadline = time.monotonic() + timeout
    last_error: Exception | None = None
    while time.monotonic() < deadline:
        try:
            response = httpx.get(url, timeout=5.0)
            if response.status_code < 500:
                return
        except httpx.HTTPError as exc:
            last_error = exc
        time.sleep(3)
    raise TimeoutError(f"{url} did not become ready within {timeout}s") from last_error


@pytest.fixture(scope="session")
def stack():
    with Stack("parsing-e2e") as stack:
        stack.env["NGINX_HOST_PORT"] = str(free_port())
        stack.up_infra()
        stack.up("parsing", parsing_files(), healthy=["docling-serve", "facade"])
        yield stack


@pytest.fixture(scope="session")
def stack_url(stack):
    base_url = f"http://localhost:{stack.env['NGINX_HOST_PORT']}"
    _wait_for_http(f"{base_url}/health", timeout=180)
    return base_url


@pytest.fixture(scope="session")
def minio_url(stack):
    return stack.minio_url


@pytest.fixture(scope="session")
def client(stack_url):
    with httpx.Client(base_url=stack_url, timeout=180.0) as c:
        yield c
