"""CLI: dispatch documents already stored in S3 to the workflows.

    bazel run //orchestration:start -- convert --prefix incoming/ [--wait]
    bazel run //orchestration:start -- chunk --prefix incoming/ \\
        [--chunking-options '{"chunker": "hybrid", "max_tokens": 512}'] [--wait]

Both start one workflow per object under the prefix. `chunk` chunks each
object's existing conversion (its DoclingDocument JSON) and skips objects
that haven't been converted yet. Re-running either while workflows are still
in flight is safe: each workflow id is derived from the object's coordinates
(and, for chunk, the chunking options), so Temporal rejects the duplicate
instead of running it twice (reported as "already running"). Once a workflow
has finished, starting it again redoes that step.
"""

import argparse
import asyncio
import json
import sys
from collections.abc import Awaitable, Callable

import boto3
from temporalio.client import Client, WorkflowFailureError, WorkflowHandle
from temporalio.exceptions import WorkflowAlreadyStartedError

from orchestration.activities import format_of
from orchestration.config import Settings, get_settings
from orchestration.dispatch import start_chunking, start_conversion
from orchestration.docling_client import convert_output_prefix
from orchestration.models import (
    DEFAULT_CHUNKING_OPTIONS,
    DEFAULT_TO_FORMATS,
    REQUIRED_FORMAT,
    ChunkInput,
    ChunkResult,
    ConvertInput,
    ConvertResult,
    workflow_id_for_chunk,
    workflow_id_for_convert,
)


def _s3(settings: Settings):
    return boto3.client(
        "s3",
        endpoint_url=settings.s3_endpoint_url,
        aws_access_key_id=settings.s3_access_key,
        aws_secret_access_key=settings.s3_secret_key,
    )


def _list_objects(s3, bucket: str, prefix: str) -> list[str]:
    keys: list[str] = []
    for page in s3.get_paginator("list_objects_v2").paginate(
        Bucket=bucket, Prefix=prefix
    ):
        keys.extend(
            obj["Key"]
            for obj in page.get("Contents", [])
            if not obj["Key"].endswith("/")
        )
    return keys


def converted_json_key(s3, settings: Settings, bucket: str, key: str) -> str | None:
    """The DoclingDocument JSON a conversion of s3://bucket/key left in the
    output bucket. None when the object hasn't been converted; ValueError
    when there's more than one (nothing to choose between them by)."""
    prefix = convert_output_prefix(settings, bucket, key)
    found = [
        k
        for k in _list_objects(s3, settings.output_bucket, prefix)
        if format_of(k) == REQUIRED_FORMAT
    ]
    if len(found) > 1:
        raise ValueError(f"several conversions under {prefix}: {found}")
    return found[0] if found else None


async def _dispatch(
    client: Client,
    items: list[tuple[str, str, Callable[[], Awaitable[WorkflowHandle]]]],
    result_type: type,
) -> dict[str, WorkflowHandle]:
    """Starts each (label, workflow_id, start) item, reporting started vs
    already running; returns a handle per label either way."""
    handles: dict[str, WorkflowHandle] = {}
    started = 0
    for label, workflow_id, start in items:
        try:
            handles[label] = await start()
            started += 1
            print(f"started          {workflow_id}")
        except WorkflowAlreadyStartedError:
            handles[label] = client.get_workflow_handle(
                workflow_id, result_type=result_type
            )
            print(f"already running  {workflow_id}")
    print(f"\n{started} started, {len(handles) - started} already running.")
    return handles


async def _wait(
    handles: dict[str, WorkflowHandle], describe: Callable[[object], str]
) -> int:
    print("\nwaiting for results...")
    failed = 0
    for label, handle in handles.items():
        try:
            result = await handle.result()
        except WorkflowFailureError as err:
            failed += 1
            print(f"FAILED  {label}: {err.cause}")
            continue
        print(f"ok      {label} -> {describe(result)}")
    return 1 if failed else 0


async def _convert(args: argparse.Namespace) -> int:
    settings = get_settings()
    keys = _list_objects(_s3(settings), args.bucket, args.prefix)
    if not keys:
        print(f"no objects under s3://{args.bucket}/{args.prefix}", file=sys.stderr)
        return 1

    client = await Client.connect(
        settings.temporal_address, namespace=settings.temporal_namespace
    )
    to_formats = [f.strip() for f in args.to_formats.split(",") if f.strip()]
    items = []
    for key in keys:
        inp = ConvertInput(bucket=args.bucket, key=key, to_formats=to_formats)
        items.append(
            (
                f"s3://{args.bucket}/{key}",
                workflow_id_for_convert(args.bucket, key),
                lambda inp=inp: start_conversion(client, inp),
            )
        )
    handles = await _dispatch(client, items, ConvertResult)
    if not args.wait:
        print("Follow them in the Temporal UI.")
        return 0

    def describe(result: ConvertResult) -> str:
        formats = ", ".join(
            f"{fmt}={len(k)}" for fmt, k in sorted(result.outputs.items())
        )
        return (
            f"s3://{result.output_bucket}/ [{formats}] task={result.task_id} "
            f"submissions={result.submissions} safety_polls={result.safety_polls}"
        )

    return await _wait(handles, describe)


async def _chunk(args: argparse.Namespace) -> int:
    try:
        chunking_options = json.loads(args.chunking_options)
    except json.JSONDecodeError as err:
        print(f"--chunking-options is not valid JSON: {err}", file=sys.stderr)
        return 2
    if not isinstance(chunking_options, dict):
        print("--chunking-options must be a JSON object", file=sys.stderr)
        return 2

    settings = get_settings()
    s3 = _s3(settings)
    keys = _list_objects(s3, args.bucket, args.prefix)
    if not keys:
        print(f"no objects under s3://{args.bucket}/{args.prefix}", file=sys.stderr)
        return 1

    client = await Client.connect(
        settings.temporal_address, namespace=settings.temporal_namespace
    )
    items = []
    skipped = 0
    for key in keys:
        try:
            json_key = converted_json_key(s3, settings, args.bucket, key)
        except ValueError as err:
            skipped += 1
            print(f"skipped          s3://{args.bucket}/{key}: {err}")
            continue
        if json_key is None:
            skipped += 1
            print(f"not converted    s3://{args.bucket}/{key} (run convert first)")
            continue
        inp = ChunkInput(
            bucket=args.bucket,
            key=key,
            json_key=json_key,
            chunking_options=chunking_options,
        )
        items.append(
            (
                f"s3://{args.bucket}/{key}",
                workflow_id_for_chunk(args.bucket, key, chunking_options),
                lambda inp=inp: start_chunking(client, inp),
            )
        )
    handles = await _dispatch(client, items, ChunkResult)
    if skipped:
        print(f"{skipped} skipped.")
    if not args.wait:
        print("Follow them in the Temporal UI.")
        return 1 if skipped else 0

    def describe(result: ChunkResult) -> str:
        return (
            f"s3://{result.output_bucket}/{result.chunks_key} "
            f"task={result.task_id} submissions={result.submissions} "
            f"safety_polls={result.safety_polls}"
        )

    failed = await _wait(handles, describe)
    return 1 if failed or skipped else 0


def main() -> None:
    parser = argparse.ArgumentParser(prog="start", description=__doc__.split("\n\n")[0])
    sub = parser.add_subparsers(dest="command", required=True)

    convert = sub.add_parser("convert", help="convert every object under a prefix")
    convert.add_argument("--bucket", default="orchestration-input")
    convert.add_argument("--prefix", required=True)
    convert.add_argument(
        "--to-formats",
        default=",".join(DEFAULT_TO_FORMATS),
        help="comma-separated; json is always added (chunking consumes it)",
    )
    convert.add_argument(
        "--wait", action="store_true", help="block until every workflow finishes"
    )
    convert.set_defaults(handler=_convert)

    chunk = sub.add_parser(
        "chunk", help="chunk the existing conversion of every object under a prefix"
    )
    chunk.add_argument("--bucket", default="orchestration-input")
    chunk.add_argument("--prefix", required=True)
    chunk.add_argument(
        "--chunking-options",
        default=json.dumps(DEFAULT_CHUNKING_OPTIONS),
        help="docling-serve chunking_options as a JSON object, e.g. "
        '\'{"chunker": "hybrid", "max_tokens": 512}\'',
    )
    chunk.add_argument(
        "--wait", action="store_true", help="block until every workflow finishes"
    )
    chunk.set_defaults(handler=_chunk)

    args = parser.parse_args()
    sys.exit(asyncio.run(args.handler(args)))


if __name__ == "__main__":
    main()
