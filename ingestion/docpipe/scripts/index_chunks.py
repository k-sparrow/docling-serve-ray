#!/usr/bin/env python3
"""Index docling .chunks.jsonl files from S3 through the indexing stack.

Drives docling-pipelines' REST API (ingestion/docpipe/docker-compose.yml) the way a
Temporal activity would: upload the flow once, then one job run per batch of
files, passing the files as a per-run override of the `read_chunks` node, and
poll the run to a terminal status. Prints the run's per-node stats and the
OpenSearch index's document count afterwards.

    ingestion/docpipe/scripts/index_chunks.py --key temporal/.../usc04.chunks.jsonl --doc-id usc04
    ingestion/docpipe/scripts/index_chunks.py --prefix temporal/orchestration-input/
    ingestion/docpipe/scripts/index_chunks.py --flow-id <id> --key ...     # reuse an uploaded flow

Standard library only; no venv needed.
"""

from __future__ import annotations

import argparse
import json
import sys
import time
import urllib.error
import urllib.request
from pathlib import Path

FLOW = (
    Path(__file__).resolve().parents[1] / "src" / "flows" / "index_docling_chunks.json"
)
TERMINAL = {
    "Canceled",
    "Failed",
    "Completed",
    "CompletedWithErrors",
    "CompletedWithWarnings",
    "Skipped",
    "Aborted",
}


def call(
    method: str, url: str, body: object | None = None, *, ok: tuple[int, ...] = ()
) -> dict:
    """JSON request; exits on an HTTP error unless its status is in `ok`."""
    data = None if body is None else json.dumps(body).encode()
    req = urllib.request.Request(url, data=data, method=method)
    req.add_header("Content-Type", "application/json")
    try:
        with urllib.request.urlopen(req, timeout=60) as resp:
            return json.loads(resp.read() or b"{}")
    except urllib.error.HTTPError as exc:
        text = exc.read().decode(errors="replace")
        if exc.code in ok:
            return {"_status": exc.code, **json.loads(text or "{}")}
        sys.exit(f"{method} {url} -> {exc.code}: {text}")


def ensure_flow(api: str, flow: dict) -> str:
    """Upload the flow, or update the server's flow of the same name to it.

    Flow names are unique in docling-pipelines, so a second upload is a 409;
    the existing flow (and its id) is kept, with its definition replaced when
    it differs from ours.
    """
    created = call("POST", f"{api}/api/v1/flows", flow, ok=(409,))
    if "flow_id" in created:
        return created["flow_id"]
    offset = 0
    while True:
        page = call("GET", f"{api}/api/v1/flows?offset={offset}&limit=100")
        for existing in page["flows"]:
            if existing["flow_name"] == flow["flow_name"]:
                ours = [
                    {k: n.get(k) for k in ("type", "name", "config")}
                    for n in flow["flow"]
                ]
                theirs = [
                    {k: n.get(k) for k in ("type", "name", "config")}
                    for n in existing["flow"]
                ]
                if ours != theirs:
                    call("PUT", f"{api}/api/v1/flows/{existing['flow_id']}", flow)
                    print(f"updated flow '{flow['flow_name']}' on the server")
                return existing["flow_id"]
        offset += len(page["flows"])
        if not page["flows"] or offset >= page["total_count"]:
            sys.exit(
                f"409 for flow '{flow['flow_name']}', but no flow of that name is listed"
            )


def main() -> None:
    p = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    p.add_argument(
        "--api", default="http://localhost:8090", help="docpipe-api base URL"
    )
    p.add_argument("--opensearch", default="http://localhost:9200")
    p.add_argument("--flow", type=Path, default=FLOW, help="flow JSON to upload")
    p.add_argument("--flow-id", help="an already uploaded flow; skips the upload")
    p.add_argument(
        "--key",
        action="append",
        default=[],
        help="a .chunks.jsonl key in the flow's bucket (repeatable)",
    )
    p.add_argument(
        "--doc-id",
        action="append",
        default=[],
        help="stable document id for the matching --key",
    )
    p.add_argument(
        "--prefix", help="index every .chunks.jsonl under this prefix instead of --key"
    )
    p.add_argument(
        "--timeout", type=float, default=1800, help="seconds to wait for the run"
    )
    p.add_argument(
        "--work-pool",
        type=int,
        metavar="BATCH_SIZE",
        help="run the flow's embed and index nodes on docpipe-worker, BATCH_SIZE documents per Prefect flow run "
        "(uploads a '-workpool' copy of the flow)",
    )
    args = p.parse_args()

    if bool(args.key) == bool(args.prefix):
        p.error("give --key (one or more) or --prefix")
    if args.doc_id and len(args.doc_id) != len(args.key):
        p.error("--doc-id must be given once per --key, or not at all")

    flow = json.loads(args.flow.read_text())
    if args.work_pool:
        # The ingest node (read_chunks) still runs in the API; micro-batching
        # splits its rows and the work-pool strategy hands each batch's
        # remaining nodes to the pool as a Prefect flow run. Local batch
        # storage works because the API and the worker share /data.
        flow["flow_name"] += "-workpool"
        flow["global_config"].update(
            {
                "enable_micro_batching": True,
                "micro_batch_size": args.work_pool,
                "prefect": {
                    "batch_execution": {
                        "strategy": "work-pool-process",
                        "work_pool_name": "docpipe-pool",
                        "batch_storage": {"type": "local", "path": "/data/batches"},
                    }
                },
            }
        )
    flow_id = args.flow_id or ensure_flow(args.api, flow)
    print(f"flow_id={flow_id}")

    if args.prefix:
        override: dict = {"prefix": args.prefix}
    else:
        override = {
            "keys": [
                {"key": k, **({"doc_id": args.doc_id[i]} if args.doc_id else {})}
                for i, k in enumerate(args.key)
            ]
        }
    run = call(
        "POST",
        f"{args.api}/api/v1/job_runs",
        {
            "entity": {
                "job": {"asset_ref": flow_id},
                "job_run": {"configuration": {"read_chunks": override}},
            }
        },
    )
    run_id = run["job_run_id"]
    print(f"job_run_id={run_id} status={run.get('status')}")

    started = time.monotonic()
    while True:
        status = call("GET", f"{args.api}/api/v1/job_runs/{run_id}")
        state = status.get("status") or status.get("job_stats", {}).get("status")
        if state in TERMINAL:
            break
        if time.monotonic() - started > args.timeout:
            sys.exit(f"timed out after {args.timeout:.0f}s in status {state}")
        time.sleep(2)
    elapsed = time.monotonic() - started
    print(f"status={state} after {elapsed:.1f}s")
    print(
        json.dumps(
            {k: status.get(k) for k in ("job_stats", "node_metadata")},
            indent=2,
            default=str,
        )
    )

    # A run whose vectordb node failed every chunk still ends "Completed"
    # (v2.1.0), so the node metadata is the real verdict. In a micro-batched
    # run the job-level node stats hold only the last batch's counts, so sum
    # the per-batch ones (batch_node_stats: node id -> batch id -> stats).
    def chunk_counts(meta: dict) -> tuple[int, int] | None:
        if "chunks_failed_to_index" not in meta:
            return None
        return meta.get("chunks_indexed_successfully") or 0, meta[
            "chunks_failed_to_index"
        ] or 0

    job_stats = status.get("job_stats") or {}
    batch_stats = job_stats.get("batch_node_stats") or {}
    failed_chunks = 0
    for node_id, node in job_stats.get("node_stats", {}).items():
        per_batch = [
            c
            for b in (batch_stats.get(node_id) or {}).values()
            if (
                c := chunk_counts(
                    (b.get("node_metadata") or {}).get("node_metadata", {})
                )
            )
        ]
        counts = (
            tuple(map(sum, zip(*per_batch)))
            if per_batch
            else chunk_counts(
                (node.get("node_metadata") or {}).get("node_metadata", {})
            )
        )
        print(
            f"node {node['name']}: {node['node_status']} in {node['time_taken']}s, failed_docs={node['failed_docs']}"
            + (f", chunks indexed={counts[0]} failed={counts[1]}" if counts else "")
            + (f" (over {len(per_batch)} batches)" if per_batch else "")
        )
        failed_chunks += counts[1] if counts else 0

    index = next(n for n in flow["flow"] if n["type"] == "vectordb")["config"][
        "provider_config"
    ]["index_name"]
    try:
        count = call("GET", f"{args.opensearch}/{index}/_count")["count"]
        print(f"opensearch {index}: {count} documents")
    except SystemExit as exc:
        print(f"opensearch count unavailable: {exc}")
    sys.exit(
        0
        if state in {"Completed", "CompletedWithWarnings"} and not failed_chunks
        else 1
    )


if __name__ == "__main__":
    main()
