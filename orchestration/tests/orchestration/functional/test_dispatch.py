"""dispatch: one conversion per document, and one chunking per document and
configuration, at a time -- in Temporal's time-skipping test server."""

import uuid

import pytest
from temporalio.exceptions import WorkflowAlreadyStartedError

from orchestration.dispatch import start_chunking, start_conversion
from orchestration.models import ChunkInput, ConvertInput, chunking_id
from fakes import FakeDocling

BUCKET = "docling-input"


async def test_a_document_in_flight_is_not_dispatched_twice(workflow_env, real_workers):
    key = f"dup-{uuid.uuid4()}.pdf"
    inp = ConvertInput(bucket=BUCKET, key=key)
    docling = FakeDocling()
    main, submit = real_workers(docling, BUCKET, [key])

    async with main, submit:
        first = await start_conversion(workflow_env.client, inp)
        assert first.id == f"convert:{BUCKET}/{key}"

        # Still in flight: sleeping until a callback, or the safety poll the
        # test server only reaches once a result is awaited.
        with pytest.raises(WorkflowAlreadyStartedError):
            await start_conversion(workflow_env.client, inp)

        await first.result()
        # Closed: dispatching the document again re-converts it.
        again = await start_conversion(workflow_env.client, inp)
        await again.result()

    assert again.id == first.id
    assert again.result_run_id != first.result_run_id
    assert docling.submits == 2


async def test_chunking_is_deduplicated_per_configuration(workflow_env, real_workers):
    key = f"dup-{uuid.uuid4()}.pdf"
    small = {"chunker": "hybrid", "max_tokens": 128}
    large = {"chunker": "hybrid", "max_tokens": 1024}
    json_key = f"temporal/{BUCKET}/{key}/convert/h/{key}.json"
    chunk_files = tuple(
        f"temporal/{BUCKET}/{key}/chunk/{chunking_id(o)}/h/{key}.chunks.jsonl"
        for o in (small, large)
    )
    docling = FakeDocling()
    main, submit = real_workers(docling, BUCKET, [key], extra_keys=chunk_files)

    def inp(options: dict) -> ChunkInput:
        return ChunkInput(
            bucket=BUCKET, key=key, json_key=json_key, chunking_options=options
        )

    async with main, submit:
        first = await start_chunking(workflow_env.client, inp(small))
        assert first.id == f"chunk:{BUCKET}/{key}:{chunking_id(small)}"
        with pytest.raises(WorkflowAlreadyStartedError):
            await start_chunking(
                workflow_env.client, inp(dict(reversed(small.items())))
            )
        # Another configuration of the same document runs alongside.
        other = await start_chunking(workflow_env.client, inp(large))
        results = [await first.result(), await other.result()]

    assert other.id != first.id
    assert [r.chunks_key for r in results] == list(chunk_files)
    assert docling.submits == 2
