"""Starting a workflow -- the one place a workflow's identity is decided."""

from temporalio.client import Client, WorkflowHandle

from orchestration.models import (
    TASK_QUEUE,
    ChunkInput,
    ChunkResult,
    ConvertInput,
    ConvertResult,
    workflow_id_for_chunk,
    workflow_id_for_convert,
)
from orchestration.workflows import ChunkDocumentWorkflow, ConvertDocumentWorkflow


async def start_conversion(
    client: Client, inp: ConvertInput
) -> WorkflowHandle[ConvertDocumentWorkflow, ConvertResult]:
    """Starts ConvertDocumentWorkflow for one document. Its id is the
    document's coordinates, so while a conversion of it is in flight
    Temporal rejects another start (WorkflowAlreadyStartedError) instead of
    converting it twice; once that run has closed, starting again
    re-converts."""
    return await client.start_workflow(
        ConvertDocumentWorkflow.run,
        inp,
        id=workflow_id_for_convert(inp.bucket, inp.key),
        task_queue=TASK_QUEUE,
    )


async def start_chunking(
    client: Client, inp: ChunkInput
) -> WorkflowHandle[ChunkDocumentWorkflow, ChunkResult]:
    """Starts ChunkDocumentWorkflow for one document and chunking
    configuration. Same duplicate rule as start_conversion, per
    configuration: the same options in flight are rejected, different ones
    run side by side."""
    return await client.start_workflow(
        ChunkDocumentWorkflow.run,
        inp,
        id=workflow_id_for_chunk(inp.bucket, inp.key, inp.chunking_options),
        task_queue=TASK_QUEUE,
    )
