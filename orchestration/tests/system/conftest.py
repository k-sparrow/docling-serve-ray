"""Three real Compose projects, wired the way they're deployed: infra/
(MinIO), parsing's conversion backend (Redis, Ray, docling-serve -- no
facade/nginx, the orchestration path doesn't use them) and orchestration's
Temporal stack, whose worker and callback relay join parsing's `parsing-api`
network and infra's network for orchestration.

Brought up by tools/testing/compose_stack.py, in that order, under this
suite's own project and network names and free host ports.

GitHub-hosted CI runners have no GPU: DOCLING_COMPOSE_CPU_OVERLAY layers
parsing/docker-compose.cpu.yml on parsing, as for parsing/tests/integration.
orchestration/tests/system/docker-compose.override.yml (an overlay on
parsing) publishes docling-serve and Redis on ephemeral host ports, for the
tests that drive docling directly or make it lose a task.
"""

import asyncio
import subprocess
import time
from contextlib import contextmanager

import boto3
import pytest
import pytest_asyncio
from temporalio.api.workflowservice.v1 import DescribeNamespaceRequest
from temporalio.client import Client

from tools.testing.compose_stack import (
    ORCHESTRATION_FILES,
    Stack,
    free_port,
    parsing_files,
    wait_healthy,
)

_BACKEND_SERVICES = [
    "redis",
    "ray-head",
    "ray-worker",
    "docling-serve",
]


@pytest.fixture(scope="session")
def stacks():
    temporal_port = free_port()
    with Stack("orch-it") as stack:
        stack.env["TEMPORAL_HOST_PORT"] = str(temporal_port)
        stack.env["TEMPORAL_UI_HOST_PORT"] = str(free_port())
        stack.up_infra()
        stack.up(
            "parsing",
            parsing_files("orchestration/tests/system/docker-compose.override.yml"),
            _BACKEND_SERVICES,
            healthy=["docling-serve"],
        )
        # orchestration joins parsing's network, so it comes after -- same
        # order as a real deployment.
        stack.up(
            "orchestration",
            ORCHESTRATION_FILES,
            healthy=["temporal", "callback-relay"],
            completed=["s3-init"],
            timeout=180,
        )
        yield {
            "stack": stack,
            "temporal_address": f"localhost:{temporal_port}",
            "temporal_container": stack.container("orchestration", "temporal"),
            "worker_container": stack.container("orchestration", "worker"),
            "relay_container": stack.container("orchestration", "callback-relay"),
            "docling_container": stack.container("parsing", "docling-serve"),
            "redis_container": stack.container("parsing", "redis"),
        }


@pytest.fixture
def relay_down(stacks):
    """The callback relay stopped for the test's duration -- every docling
    callback in that window is lost -- then restarted and healthy again
    before the next test."""

    @contextmanager
    def down():
        relay = stacks["relay_container"]
        subprocess.run(["docker", "stop", relay], check=True)
        try:
            yield
        finally:
            subprocess.run(["docker", "start", relay], check=True)
            wait_healthy(relay, timeout=60)

    return down


@pytest.fixture
def wrong_relay_token(stacks):
    """The callback relay recreated with a token other than the worker's for
    the test's duration -- so it turns docling's callbacks away -- then
    recreated with the right one. Yields a function returning the relay's
    logs."""

    @contextmanager
    def wrong():
        relay = stacks["relay_container"]

        def recreate(token_env: dict) -> None:
            stacks["stack"].compose(
                "orchestration",
                ORCHESTRATION_FILES,
                "up",
                "-d",
                "--no-deps",
                "--force-recreate",
                "callback-relay",
                env=token_env,
            )
            wait_healthy(relay, timeout=60)

        recreate({"CALLBACK_TOKEN": "not-the-workers-token"})
        try:
            yield lambda: subprocess.run(
                ["docker", "logs", relay], capture_output=True, text=True
            ).stdout
        finally:
            recreate({})

    return wrong


@pytest.fixture
def redis_cli(stacks):
    """Runs redis-cli in docling's Redis, returning its output."""

    def run(*args: str) -> str:
        return subprocess.run(
            ["docker", "exec", stacks["redis_container"], "redis-cli", *args],
            capture_output=True,
            text=True,
            check=True,
        ).stdout.strip()

    return run


@pytest.fixture
def docling_url(stacks):
    """docling-serve's base URL on the host. A function: the published port
    is ephemeral, and changes when the container restarts."""

    def url() -> str:
        mapped = subprocess.run(
            ["docker", "port", stacks["docling_container"], "5001"],
            capture_output=True,
            text=True,
            check=True,
        ).stdout.split()[0]
        return f"http://localhost:{mapped.rsplit(':', 1)[1]}"

    return url


@pytest.fixture
def docling_loses(stacks, redis_cli):
    """Makes docling-serve forget a task, the way it would losing Redis's
    data across a crash. Both must go: docling-serve also keeps its tasks in
    memory, and answers status polls from there while it runs."""

    def lose(task_id: str) -> None:
        docling = stacks["docling_container"]
        subprocess.run(["docker", "kill", docling], check=True)
        keys = redis_cli("--scan", "--pattern", f"*{task_id}*").split()
        assert keys, f"no Redis records for task {task_id}"
        redis_cli("DEL", *keys)
        subprocess.run(["docker", "start", docling], check=True)
        wait_healthy(docling, timeout=300)

    return lose


@pytest.fixture
def restart_temporal(stacks):
    def restart() -> None:
        temporal = stacks["temporal_container"]
        subprocess.run(["docker", "restart", temporal], check=True)
        wait_healthy(temporal, timeout=120)

    return restart


@pytest_asyncio.fixture
async def temporal_client(stacks) -> Client:
    # The namespace one-shot runs after the server reports healthy -- retry
    # until it exists rather than racing it.
    deadline = time.monotonic() + 120
    while True:
        try:
            client = await Client.connect(stacks["temporal_address"])
            await client.workflow_service.describe_namespace(
                DescribeNamespaceRequest(namespace="default")
            )
            return client
        except Exception:
            if time.monotonic() > deadline:
                raise
            await asyncio.sleep(3)


@pytest.fixture(scope="session")
def s3(stacks):
    # The orchestration project's MinIO user -- the same key as the worker's
    # ORCH_S3_* env in orchestration/docker-compose.yml.
    return boto3.client(
        "s3",
        endpoint_url=stacks["stack"].minio_url,
        aws_access_key_id="orchestration",
        aws_secret_access_key="orchestration-dev-secret",
    )
