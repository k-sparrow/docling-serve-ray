"""A real docling-pipelines flow: s3_chunks_reader -> embeddings -> vectordb.

Proves, against the installed docling-pipelines rather than our reading of it:
- DOCPIPE_CUSTOM_OPERATORS discovery registers the operator as a node type
  and the flow validator accepts it as the flow's Ingest root;
- per-run keys reach the node through a global-config entry keyed by the node
  name (where a job run's ``configuration`` lands), over a flow with no keys;
- the stock embeddings operator embeds the ``chunk`` text we emit, through
  LiteLLM to an OpenAI-compatible /v1/embeddings (what TEI and vLLM serve);
- the stock vectordb operator (Milvus Lite) stores one record per chunk, and
  re-indexing the same doc_id from a different chunks file (a re-chunk under
  a new hash directory) replaces the old chunks instead of adding to them.
"""

from __future__ import annotations

import json
import os
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

import boto3
import pytest
from moto import mock_aws

BUCKET = "orchestration-output"
DIM = 8
COLLECTION = "docling_chunks"
# The operators the image ships (its DOCPIPE_CUSTOM_OPERATORS); these tests run
# inside the image, through test_operators_in_image.
OPERATORS_DIR = Path(os.environ["DOCPIPE_CUSTOM_OPERATORS"])


class _Embeddings(BaseHTTPRequestHandler):
    inputs: list[str] = []

    def do_POST(self):  # noqa: N802
        body = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
        texts = body["input"] if isinstance(body["input"], list) else [body["input"]]
        type(self).inputs.extend(texts)
        data = [
            {
                "object": "embedding",
                "index": i,
                "embedding": [float(len(t) % 7 + 1), *[0.5] * (DIM - 1)],
            }
            for i, t in enumerate(texts)
        ]
        payload = json.dumps(
            {
                "object": "list",
                "data": data,
                "model": body["model"],
                "usage": {"prompt_tokens": 1, "total_tokens": 1},
            }
        ).encode()
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(payload)))
        self.end_headers()
        self.wfile.write(payload)

    def log_message(self, *args):
        pass


@pytest.fixture
def embeddings_server():
    _Embeddings.inputs = []
    server = ThreadingHTTPServer(("127.0.0.1", 0), _Embeddings)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    yield f"http://127.0.0.1:{server.server_port}/v1"
    server.shutdown()


def _records(n: int, version: str) -> bytes:
    lines = [
        {
            "chunk_index": i,
            "text": f"Intro\n{version} chunk {i} of the report",
            "headings": ["Intro"],
            "page_numbers": [i + 1],
            "metadata": {"origin": {"filename": "report.pdf", "binary_hash": 42}},
        }
        for i in range(n)
    ]
    return "\n".join(json.dumps(r) for r in lines).encode()


def _flow(*, key: str, doc_id: str, api_base: str, milvus_uri: str) -> dict:
    return {
        "flow_name": "index docling chunks",
        "global_config": {
            "storage": "in-memory",
            "execute_type": "local",
            "force_ingest": True,
            # What a job run's configuration contributes: node name -> override.
            "read_chunks": {"keys": [{"key": key, "doc_id": doc_id}]},
        },
        "flow": [
            {
                "name": "read_chunks",
                "type": "s3_chunks_reader",
                "config": {
                    "bucket": BUCKET,
                    "region": "us-east-1",
                },  # no keys in the flow itself
            },
            {
                "name": "embed",
                "type": "embeddings",
                "config": {
                    "provider": "litellm",
                    "embeddings_column": "embeddings",
                    "provider_config": {
                        "model_id": "openai/bge-small",
                        "api_base": api_base,
                        "api_key": "unused",
                    },
                },
                "depends_on": ["read_chunks"],
            },
            {
                "name": "index",
                "type": "vectordb",
                "config": {
                    "provider": "milvus",
                    "doc_id_column": "doc_id_hash",
                    "add_sparse_vector": False,
                    "provider_config": {
                        "collection_name": COLLECTION,
                        "auth_type": "lite",
                        "uri": milvus_uri,
                        "index_type": "FLAT",
                        "metric_type": "COSINE",
                    },
                    # Defaults plus the docling per-chunk fields, which are
                    # dropped unless mapped. Not chunk_sequence_number: the
                    # Milvus adapter's type table lacks "int64" (docpipe's own
                    # TYPE_INT64), leaves the field out of the collection
                    # schema, then fails the whole insert on it. OpenSearch
                    # maps int64 -> long and is fine.
                    "feature_mappings": [
                        {"feature_name": "doc_id_hash", "mapped_column_name": "pk"},
                        {"feature_name": "id", "mapped_column_name": "document_id"},
                        {"feature_name": "name", "mapped_column_name": "document_name"},
                        {"feature_name": "content", "mapped_column_name": "text"},
                        {
                            "feature_name": "embeddings",
                            "mapped_column_name": "vector_embeddings",
                        },
                        {"feature_name": "headings", "mapped_column_name": "headings"},
                        {
                            "feature_name": "page_numbers",
                            "mapped_column_name": "page_numbers",
                        },
                    ],
                },
                "depends_on": ["embed"],
            },
        ],
    }


def _stored(milvus_uri: str) -> list[dict]:
    from pymilvus import MilvusClient

    client = MilvusClient(uri=milvus_uri)
    try:
        client.load_collection(COLLECTION)
        return client.query(COLLECTION, filter="", limit=100, output_fields=["*"])
    finally:
        client.close()


def test_flow_indexes_per_run_keys_and_replaces_rechunked_docs(
    monkeypatch, tmp_path, embeddings_server
):
    monkeypatch.setenv("DOCPIPE_ENABLE_CUSTOM_OPERATORS", "true")
    monkeypatch.setenv("DOCPIPE_CUSTOM_OPERATORS", str(OPERATORS_DIR))
    monkeypatch.chdir(tmp_path)
    milvus_uri = str(tmp_path / "milvus.db")

    from docpipe.lib.docpipe_flow_manager import DocpipeFlowManager

    def run(key: str):
        flow = _flow(
            key=key, doc_id="doc-a", api_base=embeddings_server, milvus_uri=milvus_uri
        )
        DocpipeFlowManager(
            flow_def=flow, enable_custom_operators=True, enable_execution_reporter=False
        ).execute()

    with mock_aws():
        s3 = boto3.client("s3", region_name="us-east-1")
        s3.create_bucket(Bucket=BUCKET)
        s3.put_object(
            Bucket=BUCKET, Key="doc-a/chunk/h1/a.chunks.jsonl", Body=_records(3, "v1")
        )
        s3.put_object(
            Bucket=BUCKET, Key="doc-a/chunk/h2/a.chunks.jsonl", Body=_records(2, "v2")
        )
        s3.put_object(
            Bucket=BUCKET, Key="doc-b/chunk/h1/b.chunks.jsonl", Body=_records(5, "b")
        )  # not asked for

        run("doc-a/chunk/h1/a.chunks.jsonl")
        assert sorted(_Embeddings.inputs) == [
            f"Intro\nv1 chunk {i} of the report" for i in range(3)
        ]
        first = _stored(milvus_uri)
        print(
            "FIRST RUN RECORD:",
            {
                k: v
                for k, v in first[0].items()
                if "embedding" not in k and k != "vector"
            },
        )
        assert sorted(r["text"] for r in first) == [
            f"Intro\nv1 chunk {i} of the report" for i in range(3)
        ]
        by_page = {r["page_numbers"][0]: r for r in first}
        assert sorted(by_page) == [1, 2, 3]
        assert by_page[2]["text"] == "Intro\nv1 chunk 1 of the report"
        assert by_page[2]["headings"] == ["Intro"]
        assert {r["document_id"] for r in first} == {"doc-a"}

        # Re-chunked with other options: new hash dir, fewer chunks, same doc.
        run("doc-a/chunk/h2/a.chunks.jsonl")
        second = _stored(milvus_uri)
        assert sorted(r["text"] for r in second) == [
            f"Intro\nv2 chunk {i} of the report" for i in range(2)
        ]
