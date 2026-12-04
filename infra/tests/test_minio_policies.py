"""infra's MinIO users can do what infra/README.md says, and nothing more.

Brings up infra alone (tools/testing/compose_stack.py) and acts as each
project's user, the way that project's s3-init and services do.
"""

import uuid

import boto3
import pytest
from botocore.exceptions import ClientError

from tools.testing.compose_stack import Stack

# The dev defaults infra/docker-compose.yml and each project's compose file
# share.
SECRETS = {
    "parsing": "parsing-dev-secret",
    "orchestration": "orchestration-dev-secret",
    "ingestion": "ingestion-dev-secret",
}


@pytest.fixture(scope="module")
def s3():
    with Stack("infra-it") as stack:
        stack.up_infra()

        def client(user: str):
            return boto3.client(
                "s3",
                endpoint_url=stack.minio_url,
                aws_access_key_id=user,
                aws_secret_access_key=SECRETS[user],
                region_name="us-east-1",
            )

        # What the projects' s3-init one-shots create.
        for user, buckets in {
            "parsing": ["parsing-input", "parsing-output"],
            "orchestration": ["orchestration-input", "orchestration-output"],
        }.items():
            for bucket in buckets:
                client(user).create_bucket(Bucket=bucket)
        yield client


def denied(call, **kwargs) -> bool:
    try:
        call(**kwargs)
    except ClientError as exc:
        return exc.response["Error"]["Code"] == "AccessDenied"
    return False


def test_each_project_creates_only_its_own_buckets(s3):
    suffix = uuid.uuid4().hex[:8]
    for user in SECRETS:
        s3(user).create_bucket(Bucket=f"{user}-scratch-{suffix}")
        for other in SECRETS.keys() - {user}:
            assert denied(s3(user).create_bucket, Bucket=f"{other}-x-{suffix}")
        assert denied(s3(user).create_bucket, Bucket=f"shared-{suffix}")


def test_owners_read_and_write_their_buckets(s3):
    for user, bucket in [
        ("parsing", "parsing-output"),
        ("orchestration", "orchestration-output"),
    ]:
        s3(user).put_object(Bucket=bucket, Key="probe/a", Body=b"x")
        assert s3(user).get_object(Bucket=bucket, Key="probe/a")["Body"].read() == b"x"
        s3(user).delete_object(Bucket=bucket, Key="probe/a")


def test_projects_cannot_touch_each_others_buckets(s3):
    s3("orchestration").put_object(
        Bucket="orchestration-input", Key="doc.pdf", Body=b"x"
    )
    s3("parsing").put_object(Bucket="parsing-input", Key="doc.pdf", Body=b"x")
    assert denied(s3("parsing").get_object, Bucket="orchestration-input", Key="doc.pdf")
    assert denied(s3("parsing").list_objects_v2, Bucket="orchestration-input")
    assert denied(
        s3("parsing").put_object, Bucket="orchestration-output", Key="k", Body=b"x"
    )
    assert denied(s3("orchestration").get_object, Bucket="parsing-input", Key="doc.pdf")
    assert denied(
        s3("orchestration").put_object, Bucket="parsing-output", Key="k", Body=b"x"
    )


def test_ingestion_reads_only_orchestrations_temporal_outputs(s3):
    orchestration, ingestion = s3("orchestration"), s3("ingestion")
    orchestration.put_object(
        Bucket="orchestration-output", Key="temporal/a.chunks.jsonl", Body=b"{}"
    )
    orchestration.put_object(Bucket="orchestration-output", Key="other/b", Body=b"x")

    body = ingestion.get_object(
        Bucket="orchestration-output", Key="temporal/a.chunks.jsonl"
    )
    assert body["Body"].read() == b"{}"
    listed = ingestion.list_objects_v2(
        Bucket="orchestration-output", Prefix="temporal/"
    )
    assert [o["Key"] for o in listed["Contents"]] == ["temporal/a.chunks.jsonl"]

    assert denied(ingestion.list_objects_v2, Bucket="orchestration-output")
    assert denied(ingestion.get_object, Bucket="orchestration-output", Key="other/b")
    assert denied(
        ingestion.put_object,
        Bucket="orchestration-output",
        Key="temporal/z",
        Body=b"x",
    )
    assert denied(ingestion.list_objects_v2, Bucket="orchestration-input")
    assert denied(ingestion.get_object, Bucket="parsing-output", Key="anything")
