"""S3ChunksReaderOperator against moto S3 and the real docling-pipelines classes."""

from __future__ import annotations

import json

import boto3
import pyarrow as pa
import pytest
from moto import mock_aws

from docpipe.core.constants.constants import Metrics
from docpipe.core.orchestration.operator_loader.validator import OperatorValidator
from docpipe.core.operators.functional.embeddings.embeddings_operator import (
    EmbeddingsOperator,
)

from s3_chunks_reader import S3ChunksReaderOperator, parse_chunks_lines, ChunksFileError

BUCKET = "orchestration-output"


def record(i: int, **overrides) -> dict:
    # The shape docling-serve v1.36.0 writes to {stem}.chunks.jsonl.
    rec = {
        "filename": "report.json",
        "chunk_index": i,
        "text": f"Intro\nchunk {i} body",
        "raw_text": f"chunk {i} body",
        "num_tokens": 5,
        "headings": ["Intro"],
        "captions": None,
        "doc_items": [f"#/texts/{i}"],
        "page_numbers": [1, 2] if i else [1],
        "metadata": {
            "origin": {
                "filename": "report.pdf",
                "binary_hash": 123456789,
                "mimetype": "application/pdf",
            }
        },
    }
    rec.update(overrides)
    return rec


def jsonl(records) -> bytes:
    return "\n".join(json.dumps(r) for r in records).encode() + b"\n"


@pytest.fixture
def s3():
    with mock_aws():
        client = boto3.client("s3", region_name="us-east-1")
        client.create_bucket(Bucket=BUCKET)
        yield client


def operator(**config) -> S3ChunksReaderOperator:
    return S3ChunksReaderOperator({"bucket": BUCKET, "region": "us-east-1", **config})


def run(op):
    tables, metadata = op.transform(None)
    assert len(tables) == 1
    return tables[0], metadata


def test_reads_one_file_into_one_row(s3):
    # Written out of order: the operator sorts by chunk_index.
    s3.put_object(
        Bucket=BUCKET, Key="a/report.chunks.jsonl", Body=jsonl([record(1), record(0)])
    )

    table, metadata = run(
        operator(keys=[{"key": "a/report.chunks.jsonl", "doc_id": "doc-1"}])
    )

    (row,) = table.to_pylist()
    assert row["id"] == "doc-1"
    assert row["name"] == "report.pdf"  # from docling's origin, not the key
    assert row["path"] == f"s3://{BUCKET}/a/report.chunks.jsonl"
    assert row["document_format"] == "chunks.jsonl"
    assert len(row["doc_id_hash"]) == 64
    assert [c["chunk_sequence_number"] for c in row["chunked_content"]] == [0, 1]
    first = row["chunked_content"][0]
    assert first["chunk"] == "Intro\nchunk 0 body"  # contextualized text by default
    assert first["headings"] == ["Intro"]
    assert (
        first["captions"] == []
    )  # null in the file -> empty list, one schema for all rows
    assert first["page_numbers"] == [1]
    assert "raw_text" not in first
    assert json.loads(row["metadata"])["origin"]["binary_hash"] == 123456789
    assert metadata[Metrics.External.PROCESSED_DOCS] == 1
    assert metadata["total_chunks"] == 2
    assert metadata[Metrics.Internal.ALL_DOC_IDS] == ["doc-1"]


def test_doc_id_is_stable_across_rechunks(s3):
    # Two chunkings of one document live under different hash dirs; with the
    # same doc_id they map to the same vector-DB identity.
    for key in ("a/chunk/h1/x.chunks.jsonl", "a/chunk/h2/x.chunks.jsonl"):
        s3.put_object(Bucket=BUCKET, Key=key, Body=jsonl([record(0)]))
    a, _ = run(operator(keys=[{"key": "a/chunk/h1/x.chunks.jsonl", "doc_id": "a"}]))
    b, _ = run(operator(keys=[{"key": "a/chunk/h2/x.chunks.jsonl", "doc_id": "a"}]))
    assert a["id"].to_pylist() == b["id"].to_pylist()
    assert a["doc_id_hash"].to_pylist() == b["doc_id_hash"].to_pylist()


def test_raw_text_mode(s3):
    s3.put_object(Bucket=BUCKET, Key="k.chunks.jsonl", Body=jsonl([record(0)]))
    table, _ = run(
        operator(keys=["k.chunks.jsonl"], text_field="raw_text", include_raw_text=True)
    )
    chunk = table.to_pylist()[0]["chunked_content"][0]
    assert chunk["chunk"] == "chunk 0 body"
    assert chunk["raw_text"] == "chunk 0 body"


def test_prefix_lists_only_chunks_files(s3):
    s3.put_object(Bucket=BUCKET, Key="p/one.chunks.jsonl", Body=jsonl([record(0)]))
    s3.put_object(Bucket=BUCKET, Key="p/two.chunks.jsonl", Body=jsonl([record(0)]))
    s3.put_object(Bucket=BUCKET, Key="p/one.json", Body=b"{}")
    s3.put_object(
        Bucket=BUCKET, Key="other/three.chunks.jsonl", Body=jsonl([record(0)])
    )

    table, _ = run(operator(prefix="p/"))
    assert sorted(table["path"].to_pylist()) == [
        f"s3://{BUCKET}/p/one.chunks.jsonl",
        f"s3://{BUCKET}/p/two.chunks.jsonl",
    ]


def test_bad_files_fail_alone(s3):
    s3.put_object(Bucket=BUCKET, Key="good.chunks.jsonl", Body=jsonl([record(0)]))
    s3.put_object(Bucket=BUCKET, Key="garbage.chunks.jsonl", Body=b"{not json\n")
    s3.put_object(Bucket=BUCKET, Key="empty.chunks.jsonl", Body=b"\n")

    table, metadata = run(
        operator(
            keys=[
                "good.chunks.jsonl",
                "garbage.chunks.jsonl",
                "empty.chunks.jsonl",
                "missing.chunks.jsonl",
            ]
        )
    )

    assert table.num_rows == 1
    assert metadata[Metrics.External.TOTAL_DOCS] == 4
    assert metadata[Metrics.External.PROCESSED_DOCS] == 1
    assert metadata[Metrics.External.FAILED_DOCS_COUNT] == 3
    reasons = {
        d["name"].rsplit("/", 1)[-1]: d["reason"]
        for d in metadata[Metrics.External.FAILED_DOCS]
    }
    assert "not valid JSON" in reasons["garbage.chunks.jsonl"]
    assert reasons["empty.chunks.jsonl"] == "no chunks in file"
    assert "NoSuchKey" in reasons["missing.chunks.jsonl"]
    assert metadata[Metrics.External.NODE_STATUS] != "COMPLETED"


def test_nothing_read_still_returns_the_schema(s3):
    table, metadata = run(operator(keys=["missing.chunks.jsonl"]))
    assert table.num_rows == 0
    assert "chunked_content" in table.column_names
    assert metadata[Metrics.External.FAILED_DOCS_COUNT] == 1


@pytest.mark.parametrize(
    "records, message",
    [
        ([record(0, text="  ")], "'text' is missing or empty"),
        ([record(0), record(0)], "duplicate chunk_index"),
        ([record(0, chunk_index="0")], "is not an integer"),
        ([[1, 2]], "expected a JSON object"),
    ],
)
def test_rejects_malformed_records(records, message):
    with pytest.raises(ChunksFileError, match=message):
        parse_chunks_lines(
            iter(jsonl(records).splitlines()), text_field="text", include_raw_text=False
        )


def test_validate():
    errors, warnings = [], []
    S3ChunksReaderOperator({}).validate(errors, warnings, [])
    assert any("'bucket' is required" in e for e in errors)
    # No keys/prefix in the flow is legal (they come per run), and must not
    # warn: docling-pipelines' flow validator fails a flow on any warning.
    assert warnings == []

    with pytest.raises(ValueError, match="no 'keys' and no 'prefix'"):
        operator().transform(None)

    errors, warnings = [], []
    operator(keys=["k"], text_field="markdown").validate(errors, warnings, [])
    assert any("'text_field'" in e for e in errors)


def test_passes_the_custom_operator_loader_checks():
    from docpipe.core.orchestration.operator_loader.ports.operator_source import (
        OperatorInfo,
    )

    info = OperatorInfo(
        name="S3ChunksReaderOperator",
        short_name="s3_chunks_reader",
        module_path="s3_chunks_reader",
        category="Ingest",
        source_location="test",
    )
    result = OperatorValidator.validate_operator_class(
        cls=S3ChunksReaderOperator, operator_info=info
    )
    assert result.valid, result.errors


def test_stock_embeddings_operator_reads_our_chunked_content(s3):
    s3.put_object(
        Bucket=BUCKET, Key="k.chunks.jsonl", Body=jsonl([record(0), record(1)])
    )
    table, _ = run(operator(keys=["k.chunks.jsonl"]))

    # _parse_chunked_content is the embeddings operator's own reader; build
    # the instance without its provider setup since only parsing is under test.
    embeddings = object.__new__(EmbeddingsOperator)
    embeddings.common_log_arguments = {}
    texts = embeddings._parse_chunked_content(table, 0, "report.pdf")
    assert texts == ["Intro\nchunk 0 body", "Intro\nchunk 1 body"]


def test_empty_list_columns_keep_their_types(s3):
    # Every chunk without captions must not collapse the column to list<null>.
    s3.put_object(
        Bucket=BUCKET, Key="k.chunks.jsonl", Body=jsonl([record(0, headings=None)])
    )
    table, _ = run(operator(keys=["k.chunks.jsonl"]))
    chunk_type = table.schema.field("chunked_content").type.value_type
    assert chunk_type.field("captions").type == pa.list_(pa.string())
    assert chunk_type.field("headings").type == pa.list_(pa.string())
