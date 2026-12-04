"""Facade -> docling-serve integration layer.

Follows Artemis's container-based integration convention (see
docling-serve-ray-facade-design in project memory for the research this
mirrors): the app under test runs as a real container against its real
direct dependencies, hit over real HTTP -- not app code called in-process
against a fixture backend. nginx is deliberately excluded here (that's the
e2e layer, see parsing/tests/e2e/); this layer exists to prove the facade's own
claim-check logic against a genuinely running docling-serve, without the
routing question e2e also covers.

Two Compose projects, as deployed: infra/ (MinIO) and parsing/, brought up
by tools/testing/compose_stack.py under this suite's own project and network
names. parsing/tests/integration/docker-compose.override.yml publishes the
facade, docling-serve and Redis on free host ports.
"""

import time

import boto3
import httpx
import pytest
import redis as redis_sync

from tools.testing.compose_stack import Stack, host_port, parsing_files

_SERVICES = [
    "s3-init",
    "redis",
    "ray-head",
    "ray-worker",
    "docling-serve",
    "facade",
]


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
def facade_stack():
    with Stack("parsing-it") as stack:
        stack.up_infra()
        stack.up(
            "parsing",
            parsing_files("parsing/tests/integration/docker-compose.override.yml"),
            _SERVICES,
            healthy=["docling-serve", "facade"],
        )

        def url(service: str, port: int) -> str:
            return f"localhost:{host_port(stack.container('parsing', service), port)}"

        facade_url = f"http://{url('facade', 8000)}"
        docling_url = f"http://{url('docling-serve', 5001)}"
        _wait_for_http(f"{facade_url}/healthz", timeout=120)
        _wait_for_http(f"{docling_url}/health", timeout=120)
        yield {
            "facade_url": facade_url,
            "docling_url": docling_url,
            "minio_url": stack.minio_url,
            "redis_url": f"redis://{url('redis', 6379)}/1",
        }


@pytest.fixture(scope="session")
def facade_client(facade_stack):
    with httpx.Client(base_url=facade_stack["facade_url"], timeout=180.0) as client:
        yield client


@pytest.fixture(scope="session")
def docling_client(facade_stack):
    with httpx.Client(base_url=facade_stack["docling_url"], timeout=180.0) as client:
        yield client


@pytest.fixture(scope="session")
def s3_client(facade_stack):
    # The parsing project's MinIO user -- the same key as the facade
    # container's FACADE_S3_* env in docker-compose.yml. This connects as an
    # independent client, not through the facade, so it can observe cleanup
    # from the outside.
    return boto3.client(
        "s3",
        endpoint_url=facade_stack["minio_url"],
        aws_access_key_id="parsing",
        aws_secret_access_key="parsing-dev-secret",
    )


@pytest.fixture(scope="session")
def redis_client(facade_stack):
    client = redis_sync.Redis.from_url(facade_stack["redis_url"], decode_responses=True)
    try:
        yield client
    finally:
        client.close()
