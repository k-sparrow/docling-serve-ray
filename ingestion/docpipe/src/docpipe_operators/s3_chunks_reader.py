# SPDX-License-Identifier: MIT
"""docling-pipelines source operator: docling ``.chunks.jsonl`` files from S3.

Parsing and chunking run as Temporal workflows against docling-serve; this
operator lets docling-pipelines do only the indexing. It replaces the
``ingest_source -> extract -> chunker`` front of a flow, emitting rows in the
shape the stock ``embeddings`` and ``vectordb`` operators already consume:

    s3_chunks_reader -> embeddings -> vectordb

One output row per ``.chunks.jsonl`` file (one source document):

    id               document identity; drives the vector DB's chunk PKs and
                     its per-document stale-chunk cleanup, so it must stay the
                     same across re-chunks of the same document
    doc_id_hash      the vectordb operator's required document key
    name, path, source_id, document_format, modified_time, metadata
    chunked_content  list<struct>, one per docling chunk; ``chunk`` is the
                     text the embeddings operator embeds. vectordb copies the
                     other struct fields onto every stored chunk record.

Which files to read comes from the node config, or from a per-run override
keyed by the node's name, id, or this operator's short name (the
orchestrator merges ``params[<that key>]`` over the node config):

    keys    ["a/b.chunks.jsonl", {"key": "...", "doc_id": "...", "name": "..."}]
    prefix  every ``*.chunks.jsonl`` under it (used when ``keys`` is empty)

Pass ``doc_id`` from Temporal: our chunk keys embed a chunking-options hash,
so a key-derived id would change on every re-chunk and strand the old vectors.

Not handled (see the incremental-filter design): diffing against what is
already indexed. Every run re-embeds every chunk of every file it reads.
"""

from __future__ import annotations

import hashlib
import json
from collections.abc import Iterator
from dataclasses import dataclass
from typing import Any

import boto3
import pyarrow as pa
from botocore.config import Config as BotoConfig

from docpipe.core.constants.constants import (
    AttributeDataTypes,
    DocpipeConstants,
    Metrics,
)
from docpipe.core.constants.operator_constants import OperatorConstants
from docpipe.core.operators.abstract_operator import AbstractOperator, OperatorCategory
from docpipe.core.operators.operator_utils import OperatorUtils
from docpipe.utils.infrastructure.logging import get_logger

logger = get_logger()

CHUNKS_SUFFIX = ".chunks.jsonl"
DOCUMENT_FORMAT = "chunks.jsonl"
TEXT_FIELDS = ("text", "raw_text")
SECRET_KEYS = ("access_key", "secret_key")

_C = OperatorConstants.Columns

_CHUNK_FIELDS = [
    pa.field(_C.CHUNK, pa.string()),
    pa.field(_C.CHUNK_SEQUENCE_NUMBER, pa.int64()),
    pa.field(OperatorConstants.Processing.START_INDEX, pa.int64()),
    pa.field("headings", pa.list_(pa.string())),
    pa.field("captions", pa.list_(pa.string())),
    pa.field("page_numbers", pa.list_(pa.int64())),
]
CHUNK_STRUCT = pa.struct(_CHUNK_FIELDS)
CHUNK_STRUCT_WITH_RAW = pa.struct([*_CHUNK_FIELDS, pa.field(_C.RAW_TEXT, pa.string())])


def output_schema(include_raw_text: bool) -> pa.Schema:
    chunk = CHUNK_STRUCT_WITH_RAW if include_raw_text else CHUNK_STRUCT
    return pa.schema(
        [
            (_C.ID, pa.string()),
            (_C.DOC_ID_HASH_DEFAULT, pa.string()),
            (_C.NAME, pa.string()),
            (_C.PATH, pa.string()),
            (_C.SOURCE_ID, pa.string()),
            ("document_format", pa.string()),
            ("modified_time", pa.int64()),
            ("metadata", pa.string()),
            (_C.CHUNKED_CONTENT, pa.list_(chunk)),
        ]
    )


@dataclass(frozen=True)
class ChunksFile:
    key: str
    doc_id: str | None = None
    name: str | None = None


class ChunksFileError(Exception):
    """A file that cannot be indexed; the row is dropped, the run continues."""


def _reveal(value: Any) -> Any:
    # A vault:// reference arrives as a SecretValue; plain values pass through.
    reveal = getattr(value, "reveal", None)
    return reveal() if callable(reveal) else value


def _str_list(value: Any) -> list[str]:
    return [str(v) for v in value] if isinstance(value, list) else []


def _int_list(value: Any) -> list[int]:
    return [int(v) for v in value] if isinstance(value, list) else []


def parse_chunk_record(
    record: Any, *, line_no: int, text_field: str, include_raw_text: bool
) -> dict[str, Any]:
    """One docling chunk record -> one ``chunked_content`` struct."""
    if not isinstance(record, dict):
        raise ChunksFileError(
            f"line {line_no}: expected a JSON object, got {type(record).__name__}"
        )
    text = record.get(text_field)
    if not isinstance(text, str) or not text.strip():
        raise ChunksFileError(f"line {line_no}: '{text_field}' is missing or empty")
    index = record.get("chunk_index", line_no - 1)
    if not isinstance(index, int) or isinstance(index, bool):
        raise ChunksFileError(
            f"line {line_no}: chunk_index {index!r} is not an integer"
        )
    chunk = {
        _C.CHUNK: text,
        _C.CHUNK_SEQUENCE_NUMBER: index,
        OperatorConstants.Processing.START_INDEX: 0,
        "headings": _str_list(record.get("headings")),
        "captions": _str_list(record.get("captions")),
        "page_numbers": _int_list(record.get("page_numbers")),
    }
    if include_raw_text:
        raw = record.get("raw_text")
        chunk[_C.RAW_TEXT] = raw if isinstance(raw, str) else None
    return chunk


def parse_chunks_lines(
    lines: Iterator[bytes], *, text_field: str, include_raw_text: bool
) -> tuple[list[dict[str, Any]], dict[str, Any]]:
    """Parse a whole ``.chunks.jsonl`` body.

    Returns the chunks in ``chunk_index`` order and the docling ``origin`` of
    the first record (all records of one file share it).
    """
    chunks: list[dict[str, Any]] = []
    origin: dict[str, Any] = {}
    for line_no, raw in enumerate(lines, start=1):
        if not raw.strip():
            continue
        try:
            record = json.loads(raw)
        except json.JSONDecodeError as exc:
            raise ChunksFileError(
                f"line {line_no}: not valid JSON ({exc.msg})"
            ) from exc
        chunks.append(
            parse_chunk_record(
                record,
                line_no=line_no,
                text_field=text_field,
                include_raw_text=include_raw_text,
            )
        )
        if not origin:
            meta = record.get("metadata")
            if isinstance(meta, dict) and isinstance(meta.get("origin"), dict):
                origin = meta["origin"]
    if not chunks:
        raise ChunksFileError("no chunks in file")
    chunks.sort(key=lambda c: c[_C.CHUNK_SEQUENCE_NUMBER])
    indices = [c[_C.CHUNK_SEQUENCE_NUMBER] for c in chunks]
    if len(set(indices)) != len(indices):
        raise ChunksFileError("duplicate chunk_index values")
    return chunks, origin


def _parse_files(value: Any) -> list[ChunksFile]:
    if not value:
        return []
    if not isinstance(value, list):
        raise ValueError("'keys' must be a list")
    files: list[ChunksFile] = []
    for item in value:
        if isinstance(item, str) and item:
            files.append(ChunksFile(key=item))
        elif (
            isinstance(item, dict) and isinstance(item.get("key"), str) and item["key"]
        ):
            files.append(
                ChunksFile(
                    key=item["key"], doc_id=item.get("doc_id"), name=item.get("name")
                )
            )
        else:
            raise ValueError(f"invalid 'keys' entry: {item!r}")
    return files


class S3ChunksReaderOperator(AbstractOperator):
    """Read docling ``.chunks.jsonl`` files from S3 into ``chunked_content`` rows."""

    short_name: str = "s3_chunks_reader"
    category: OperatorCategory = OperatorCategory.Ingest
    owner: str | None = DocpipeConstants.OWNER_CUSTOM

    def __init__(self, config: dict[str, Any]) -> None:
        super().__init__(config)
        self.bucket: str = config.get("bucket", "")
        self.prefix: str = config.get("prefix", "")
        self.files_config: Any = config.get("keys", [])
        self.endpoint_url: str | None = config.get("endpoint_url") or None
        self.region: str | None = config.get("region") or None
        self.access_key: Any = config.get("access_key")
        self.secret_key: Any = config.get("secret_key")
        self.text_field: str = config.get("text_field", "text")
        self.include_raw_text: bool = bool(config.get("include_raw_text", False))
        self.max_files: int = int(config.get("max_files", 0) or 0)
        self._client: Any = None

    # -- docpipe contract -------------------------------------------------

    def validate(
        self, errors: list[str], warnings: list[str], available_features: list[str]
    ) -> None:
        if not self.bucket:
            errors.append(f"{self.short_name}: 'bucket' is required")
        if self.text_field not in TEXT_FIELDS:
            errors.append(
                f"{self.short_name}: 'text_field' must be one of {TEXT_FIELDS}"
            )
        try:
            _parse_files(self.files_config)
        except ValueError as exc:
            errors.append(f"{self.short_name}: {exc}")
        # No keys and no prefix is legal here: keys normally arrive per job run.
        # Don't warn about it -- docling-pipelines' flow validator rejects a
        # flow on warnings as well as errors. transform() raises instead.

    def transform(
        self, table: pa.Table | None = None
    ) -> tuple[list[pa.Table], dict[str, Any]]:
        metadata: dict[str, Any] = self.create_base_metadata(total_docs_count=0)
        metadata[Metrics.Internal.ALL_DOC_IDS] = []

        files = self._files_to_read()
        rows: list[dict[str, Any]] = []
        for chunks_file in files:
            row = self._read_one(chunks_file, metadata)
            if row is not None:
                rows.append(row)
                metadata[Metrics.Internal.ALL_DOC_IDS].append(row[_C.ID])

        metadata[Metrics.External.TOTAL_DOCS] = len(files)
        metadata[Metrics.External.PROCESSED_DOCS] = len(rows)
        metadata["total_chunks"] = sum(len(r[_C.CHUNKED_CONTENT]) for r in rows)
        metadata[Metrics.External.NODE_STATUS] = (
            OperatorUtils.determine_execution_status(
                processed_count=len(rows),
                failed_count=metadata[Metrics.External.FAILED_DOCS_COUNT],
                skipped_count=metadata[Metrics.External.SKIPPED_DOCS_COUNT],
            )
        )
        schema = output_schema(self.include_raw_text)
        return [pa.Table.from_pylist(rows, schema=schema)], metadata

    @staticmethod
    def get_required_features() -> list[str]:
        return []

    @staticmethod
    def get_metadata() -> dict[str, Any]:
        cfg, misc = OperatorConstants.Config, OperatorConstants.Misc

        def attr(
            name: str,
            desc: str,
            typ: str,
            *,
            required: bool = False,
            default: Any = None,
        ) -> dict[str, Any]:
            out = {
                _C.NAME: name,
                cfg.DESCRIPTION: desc,
                cfg.REQUIRED: required,
                misc.TYPE: typ,
            }
            if default is not None:
                out[cfg.DEFAULT] = default
            return out

        def feature(
            name: str, desc: str, typ: str, *, vector_db: bool
        ) -> dict[str, Any]:
            return {
                _C.NAME: name,
                cfg.DESCRIPTION: desc,
                cfg.AVAILABLE_FOR_FILTER: True,
                cfg.AVAILABLE_FOR_VECTOR_DB: vector_db,
                misc.TYPE: typ,
            }

        types = OperatorConstants.Types
        return {
            "secret_fields": list(SECRET_KEYS),
            misc.CATEGORY: S3ChunksReaderOperator.category.value,
            misc.LABEL: "S3 Docling Chunks Reader",
            cfg.DESCRIPTION: "Read docling .chunks.jsonl files from S3 as pre-chunked documents.",
            misc.IS_OPERATOR_AVAILABLE: True,
            cfg.FEATURES: {
                _C.ID: feature(
                    "Document ID",
                    "Stable document identity",
                    types.TYPE_STRING,
                    vector_db=True,
                ),
                _C.NAME: feature(
                    "Document Name",
                    "Source document name",
                    types.TYPE_STRING,
                    vector_db=True,
                ),
                _C.PATH: feature(
                    "Source Path",
                    "s3:// URI of the chunks file",
                    types.TYPE_STRING,
                    vector_db=False,
                ),
                "metadata": feature(
                    "Document Metadata",
                    "JSON: bucket, key, etag, docling origin",
                    types.TYPE_STRING,
                    vector_db=False,
                ),
                _C.CHUNKED_CONTENT: feature(
                    "Chunked Content",
                    "One struct per docling chunk",
                    types.TYPE_JSON,
                    vector_db=False,
                ),
                # Per-chunk fields: vectordb copies them from each chunked_content
                # struct onto the chunk's record. Declared here so a flow's
                # vectordb feature_mappings may name them. Milvus stores only
                # mapped features; OpenSearch maps every declared one.
                #
                # The list fields are json, which Milvus stores as JSON. In
                # OpenSearch json becomes an `object` field, which rejects a
                # list of strings or ints, so an OpenSearch flow re-types them
                # in its schema template (ingestion/docpipe/src/flows/).
                _C.CHUNK_SEQUENCE_NUMBER: feature(
                    "Chunk Index",
                    "docling chunk_index",
                    types.TYPE_INT64,
                    vector_db=True,
                ),
                "headings": feature(
                    "Headings",
                    "Section headings over the chunk",
                    types.TYPE_JSON,
                    vector_db=True,
                ),
                "captions": feature(
                    "Captions",
                    "Captions of tables/figures in the chunk",
                    types.TYPE_JSON,
                    vector_db=True,
                ),
                "page_numbers": feature(
                    "Page Numbers",
                    "Pages the chunk spans",
                    types.TYPE_JSON,
                    vector_db=True,
                ),
                _C.DOC_ID_HASH_DEFAULT: {
                    **feature(
                        "Hash ID",
                        "Hash of the document identity",
                        types.TYPE_STRING,
                        vector_db=True,
                    ),
                    misc.IS_PRIMARY: True,
                    misc.TAGS: [misc.MANDATORY, misc.PRIMARY],
                },
            },
            cfg.ATTRIBUTES: {
                "bucket": attr(
                    "Bucket",
                    "S3 bucket holding the chunks files",
                    AttributeDataTypes.STRING,
                    required=True,
                ),
                "keys": attr(
                    "Keys",
                    "Chunks file keys, or {key, doc_id, name} objects; usually set per run",
                    AttributeDataTypes.LIST,
                ),
                "prefix": attr(
                    "Prefix",
                    "Read every *.chunks.jsonl under this prefix",
                    AttributeDataTypes.STRING,
                ),
                "endpoint_url": attr(
                    "Endpoint URL",
                    "S3-compatible endpoint (e.g. RustFS, MinIO)",
                    AttributeDataTypes.STRING,
                ),
                "region": attr("Region", "S3 region", AttributeDataTypes.STRING),
                "access_key": attr(
                    "Access Key",
                    "Omit to use the AWS default chain",
                    AttributeDataTypes.STRING,
                ),
                "secret_key": attr(
                    "Secret Key",
                    "Omit to use the AWS default chain",
                    AttributeDataTypes.STRING,
                ),
                "text_field": attr(
                    "Text Field",
                    "'text' (heading-contextualized, what docling embeds) or 'raw_text'",
                    AttributeDataTypes.STRING,
                    default="text",
                ),
                "include_raw_text": attr(
                    "Include Raw Text",
                    "Also store raw_text on each chunk",
                    AttributeDataTypes.BOOLEAN,
                    default=False,
                ),
                "max_files": attr(
                    "Max Files",
                    "Stop after this many files (0 = no limit)",
                    AttributeDataTypes.INTEGER,
                    default=0,
                ),
            },
        }

    # -- internals --------------------------------------------------------

    def _s3(self) -> Any:
        if self._client is None:
            kwargs: dict[str, Any] = {
                # Self-hosted S3 stores need path-style; AWS accepts it.
                "config": BotoConfig(
                    s3={"addressing_style": "path"}, retries={"mode": "standard"}
                ),
            }
            if self.endpoint_url:
                kwargs["endpoint_url"] = self.endpoint_url
            if self.region:
                kwargs["region_name"] = self.region
            if self.access_key and self.secret_key:
                kwargs["aws_access_key_id"] = _reveal(self.access_key)
                kwargs["aws_secret_access_key"] = _reveal(self.secret_key)
            self._client = boto3.client("s3", **kwargs)
        return self._client

    def _files_to_read(self) -> list[ChunksFile]:
        if not self.bucket:
            raise ValueError(f"{self.short_name}: 'bucket' is required")
        if self.text_field not in TEXT_FIELDS:
            raise ValueError(
                f"{self.short_name}: 'text_field' must be one of {TEXT_FIELDS}"
            )
        files = _parse_files(self.files_config)
        if not files:
            if not self.prefix:
                raise ValueError(
                    f"{self.short_name}: no 'keys' and no 'prefix' to read"
                )
            files = [ChunksFile(key=k) for k in self._list_prefix()]
        if self.max_files > 0:
            files = files[: self.max_files]
        return files

    def _list_prefix(self) -> Iterator[str]:
        paginator = self._s3().get_paginator("list_objects_v2")
        for page in paginator.paginate(Bucket=self.bucket, Prefix=self.prefix):
            for obj in page.get("Contents", []):
                if obj["Key"].endswith(CHUNKS_SUFFIX):
                    yield obj["Key"]

    def _read_one(
        self, chunks_file: ChunksFile, metadata: dict[str, Any]
    ) -> dict[str, Any] | None:
        uri = f"s3://{self.bucket}/{chunks_file.key}"
        doc_id = (
            chunks_file.doc_id
            or hashlib.md5(uri.encode(), usedforsecurity=False).hexdigest()
        )
        try:
            obj = self._s3().get_object(Bucket=self.bucket, Key=chunks_file.key)
            chunks, origin = parse_chunks_lines(
                obj["Body"].iter_lines(),
                text_field=self.text_field,
                include_raw_text=self.include_raw_text,
            )
        except Exception as exc:  # one bad file must not fail the run
            logger.error(
                "Failed to read %s: %s", uri, exc, extra=self.common_log_arguments
            )
            self.record_failed_document(
                metadata=metadata, doc_id=doc_id, doc_name=uri, reason=str(exc)
            )
            return None

        name = (
            chunks_file.name
            or origin.get("filename")
            or chunks_file.key.rsplit("/", 1)[-1]
        )
        return {
            _C.ID: doc_id,
            _C.DOC_ID_HASH_DEFAULT: hashlib.sha256(doc_id.encode()).hexdigest(),
            _C.NAME: name,
            _C.PATH: uri,
            _C.SOURCE_ID: uri,
            "document_format": DOCUMENT_FORMAT,
            "modified_time": int(obj["LastModified"].timestamp()),
            "metadata": json.dumps(
                {
                    "bucket": self.bucket,
                    "key": chunks_file.key,
                    "etag": obj.get("ETag", "").strip('"'),
                    "origin": origin,
                }
            ),
            _C.CHUNKED_CONTENT: chunks,
        }
