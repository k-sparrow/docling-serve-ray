"""Runs the docpipe operator tests inside the docpipe image.

test_s3_chunks_reader.py and test_flow_e2e.py import docling-pipelines, which
exists only in the image, and they test the operator the image ships
(DOCPIPE_CUSTOM_OPERATORS, /opt/docpipe-operators), not a copy of the source.
The image has neither pytest nor pip, so this copies them into a throwaway
container, installs pinned pytest and moto there (from PyPI, so it needs the
network) and runs them. The image must be loaded first:

    bazel run //ingestion/docpipe/src/image:tarball
"""

import io
import tarfile
from pathlib import Path

import docker
import pytest

pytestmark = pytest.mark.integration

IMAGE = "docling-serve-ray-docpipe:bazel"
TESTS = ["test_s3_chunks_reader.py", "test_flow_e2e.py"]
# pytest as in requirements_lock.txt; moto is used only by these in-image tests.
PACKAGES = ["pytest==9.1.1", "moto==5.2.6"]

SCRIPT = f"""
set -e
python -m ensurepip >/dev/null
python -m pip install --quiet --disable-pip-version-check {" ".join(PACKAGES)}
cd /tests
python -m pytest -p no:cacheprovider -q -rfE .
"""


def _tests_archive() -> bytes:
    here = Path(__file__).parent
    buf = io.BytesIO()
    with tarfile.open(fileobj=buf, mode="w") as tar:
        for name in TESTS:
            data = (here / name).read_bytes()
            info = tarfile.TarInfo(f"tests/{name}")
            info.size = len(data)
            info.mode = 0o644
            tar.addfile(info, io.BytesIO(data))
    return buf.getvalue()


def test_operator_tests_pass_inside_the_image():
    client = docker.from_env()
    container = client.containers.create(
        IMAGE,
        entrypoint=["sh", "-c"],
        command=[SCRIPT],
        # Root, to install into the image's venv; the container is thrown away.
        user="0",
        environment={
            # The image's own PYTHONPATH plus the operators, which
            # test_s3_chunks_reader.py imports as a top-level module.
            "PYTHONPATH": "/opt/docpipe-operators:/opt/app-root/src",
        },
    )
    try:
        container.put_archive("/", _tests_archive())
        container.start()
        status = container.wait(timeout=600)["StatusCode"]
        logs = container.logs().decode(errors="replace")
    finally:
        container.remove(force=True)
    assert status == 0, logs[-8000:]
