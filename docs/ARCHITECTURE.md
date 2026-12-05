# Architecture

## Motivation

This project is a self-hosted, GPU-accelerated deployment of
[docling-serve](https://github.com/docling-project/docling-serve) behind
[Ray Serve](https://docs.ray.io/en/latest/serve/index.html), built around two
real problems found in docling-serve v1.29.0 / docling-jobkit 3.2.0's Ray
orchestrator while operating it. Neither is a configuration mistake on this
repo's side — both are traced to root cause in upstream code, as below.

### Bug 1 — every S3-source batch conversion fails under Ray

`SourceChunkConvertRequest.chunk` is typed `DocumentChunk[Any, Any]` — a
dynamically-parameterized Pydantic generic with no stable, importable
qualname. Ray has to serialize that value across the Serve-replica process
boundary (coordinator → converter actor) for every S3-source fan-out call,
and deserialization fails instantly:

```
ray.exceptions.RaySystemError: System error: 'type'
KeyError: 'type'  (inside pickle.loads on the receiving replica)
```

The task reports `task_status: success` at the top level, but every document
fails (`num_succeeded: 0`) and nothing reaches the target bucket — before the
converter ever runs. This isn't specific to `Any`; it reproduces with any
subscripted Pydantic generic crossing that boundary, so it would silently
resurface for any future connector (Azure Blob, GCS, ...) typed the same way.

**Fix**: re-type the field as the bare `DocumentChunk` — same runtime
validation (the class already has `arbitrary_types_allowed=True`), just
without the coercion into an unpicklable dynamic class. Verified end-to-end
against a live MinIO + Ray cluster: 5/5 documents failed before the patch, 5/5
succeeded after. This repo originally layered that one-line change onto the
official base image itself; it has since landed upstream as
[docling-jobkit#263](https://github.com/docling-project/docling-jobkit/pull/263)
(jobkit v3.8.1, first shipped in docling-serve v1.36.0), so the overlay was
dropped when the base moved to v1.36.0. The patched image's structure test
still asserts the base carries the fix, so a future base bump can't silently
regress it.

### Bug 2 — multipart uploads durably persist full document bytes (and connector credentials) into Redis

The orchestrator's task-admission path base64-encodes the *entire* uploaded
document into the `Task` object it constructs, then `RPUSH`es it onto a Redis
list backed by `--appendonly yes` (AOF). This is the fate of **every**
multipart upload (`/v1/convert/file`, `/v1/convert/file/async`) and every
inline source request — the sync endpoint isn't exempt either, it goes
through the identical `enqueue()` path before blocking on the poll. Separately,
the serialization helper used for this persistence does not redact
`SecretStr`/`SecretBytes` fields — it actively restores their plaintext value
first, so any connector source carrying credentials (S3 access/secret keys)
gets written to that same AOF-persisted log in cleartext.

Measured on a real 50MB PDF: **~63.6MB written to Redis's AOF** through the
raw `/v1/convert/file` endpoint. AOF only shrinks on a Redis-triggered
rewrite (`BGREWRITEAOF`) — not when the task completes or is dequeued — so
Redis's disk footprint tracks *total historical document volume*, not queue
depth.

The one route that avoids this is `/v1/convert/source/batch` used with a
genuine connector source (e.g. an S3 reference) — connector sources are
validated as lightweight config and never hit the base64-embedding branch.
That's not a config flag docling-serve exposes on the endpoints clients
actually want to use, though; it's a structural side effect of a different,
less-obvious endpoint. There's no proposed upstream fix yet (it's a real
architectural change, not a one-liner), so this repo works around it at the
client boundary instead: **the facade**.

### The facade: a claim-check shim, not a permanent architecture

The facade is a small FastAPI service that intercepts exactly the two unsafe
routes (`/v1/convert/file`, `/v1/convert/file/async`) and the result endpoint
needed to serve them, and re-implements them on top of the *safe* path:
upload to S3 itself, submit via `/v1/convert/source/batch`, reconstruct
docling-serve's native response shape from the S3 output afterward. Same
measured 50MB PDF: **~7.7KB written to Redis's AOF** through the facade —
just a `TaskRecord` reference, no document bytes. Everything else (including
the already-safe `/v1/convert/source/batch`) passes straight through
untouched. If/when docling-serve fixes Bug 2 upstream, the facade's job here
shrinks to nothing and it can be removed without touching any other part of
the stack — it's deliberately scoped as a workaround for a specific gap, not
a general-purpose proxy layer.

## Architecture

```mermaid
flowchart TB
    client["Client"]

    subgraph edge[Public entrypoint]
        nginx["nginx :5001"]
    end

    subgraph app[Application tier]
        facade["facade FastAPI :8000"]
        docling["docling-serve :5001<br/>ray engine"]
    end

    subgraph cluster[Ray cluster]
        rayhead["ray-head"]
        rayworker["ray-worker<br/>converter actor GPU"]
    end

    subgraph storage[Storage]
        redis[("Redis<br/>task queue, AOF")]
        s3[("S3: RustFS (infra project)<br/>parsing-*, orchestration-* buckets")]
    end

    subgraph orch[Durable orchestration: orchestration, separate compose]
        starter["starter CLI"]
        temporal["Temporal server :7233<br/>+ UI :8080"]
        pg[("Postgres<br/>workflow state")]
        worker["orchestration worker<br/>1 replica"]
        relay["callback relay (Go)<br/>:8080, internal only"]
    end

    starter -- "start Convert / ChunkDocumentWorkflow<br/>per S3 object" --> temporal
    temporal --- pg
    worker -- "poll task queues" --> temporal
    worker -- "convert/source/batch (serial, with callback),<br/>safety status/poll, result" --> docling
    worker -- "list outputs" --> s3
    rayworker -- "task_completed callback" --> relay
    relay -- "signal workflow" --> temporal

    client --> nginx
    nginx -- "the two upload routes<br/>plus the result route" --> facade
    nginx -- "everything else, incl.<br/>convert source batch" --> docling

    facade -- "upload input /<br/>fetch output /<br/>cleanup" --> s3
    facade -- "convert/source/batch<br/>status/poll, result" --> docling

    docling -- "ray:// client" --> rayhead
    rayhead --> rayworker
    docling -- "enqueue task" --> redis
    rayworker -- "fetch source /<br/>write output" --> s3
```

### Components

- **nginx** — the one public entrypoint (port `5001`). Routes exactly three
  paths to the facade (`/v1/convert/file`, `/v1/convert/file/async`,
  `/v1/result/*`); everything else goes straight to `docling-serve`
  unmodified, including `/v1/convert/source/batch`, which is already
  S3-native and byte-free. Config: `parsing/src/nginx/nginx.conf`.
- **facade** — see [Motivation](#motivation) above. FastAPI app
  (`parsing/src/facade/{main,service,dependencies,utils,schemas}.py`). Streams
  uploads to S3 via `aioboto3`'s async multipart `upload_fileobj` instead of
  buffering them in memory, so peak RAM per upload is bounded by the client's
  part size, not file size. Deletes its S3 objects and its own Redis record
  once a result has been delivered — that storage is single-use.
- **docling-serve** — runs with `DOCLING_SERVE_ENG_KIND=ray`, connecting to
  the Ray cluster over `ray://ray-head:10001`. Owns its own task queue in
  Redis (a different concern than the facade's small `TaskRecord` keys) and
  its own converter dispatch logic.
- **Ray head / ray-worker** — a single-node head + worker pair. The worker
  runs the GPU converter actor, pinned to exactly one warm replica (a 10GB
  VRAM budget), with PDF page-slice fan-out enabled so a single large
  document can still parallelize within that one replica's concurrency limit.
- **Redis** — `--appendonly yes` (AOF), private to the parsing project:
  docling-serve's task queue (DB 0) and the facade's own lightweight
  `TaskRecord`s (DB 1, key prefix `facade:task:*`, `SET ... EX <ttl>`, not
  `RPUSH`). Its clients are docling-serve and the Ray actors on ray-worker,
  never ray-head.
- **S3 (RustFS)** — the one shared service, run by the `infra/` project
  as `s3:9000` (RustFS 1.0.7, Apache-2.0; it replaced MinIO, which is
  archived upstream). One user per project, each owning its `<project>-*`
  buckets: the facade uses `parsing-input`/`parsing-output`, the Temporal
  path `orchestration-input`/`orchestration-output`, and ingestion may only
  read `orchestration-output/temporal/`. Real deployments would point
  `FACADE_S3_*` / `ORCH_S3_*` at any S3-compatible endpoint. See
  [infra/README.md](../infra/README.md) for the full contract.
- **Temporal orchestration** (`orchestration/`, its own
  `docker-compose.yml`) — a second, independent entrypoint into the same
  backend, for documents *already in S3*. It talks to raw docling-serve
  directly, not through nginx/the facade: its inputs are S3 coordinates,
  which `/v1/convert/source/batch` already handles without any document
  bytes in Redis, so the claim-check step has nothing to do. Temporal server
  (backed by the project's own Postgres) + UI + one worker process + the
  callback relay; the worker and the relay join parsing's `parsing-api`
  network, and the worker also infra's network for orchestration. See
  [the Temporal path](#request-flow-the-temporal-path).
- **Callback relay** (`orchestration/src/callback_relay/`, Go) — receives docling-serve's
  task-completion callbacks on `/v1/callbacks/{workflow id}` and turns each
  into a `task_completed` signal for that workflow. Stateless: the URL names
  the workflow and the payload names the task, so it keeps no lookup table and
  can run several replicas. Checks a shared token on every callback. Built
  with rules_go/gazelle and rules_oci onto `distroless/static` (a pure-Go
  static binary, no shell).

## Request flow: the claim-check path

Tracing `POST /v1/convert/file/async` through to `GET /v1/result/{task_id}`
— the two routes the facade actually reworks (`parsing/src/facade/service.py`):

```mermaid
flowchart TD
    A["Client: POST convert/file/async<br/>multipart upload"] --> B["nginx routes to facade"]
    B --> C["facade streams file(s) to S3<br/>input bucket via aioboto3<br/>chunked, bounded memory"]
    C --> D["facade POSTs convert/source/batch<br/>to docling-serve<br/>S3 source + S3 target refs"]
    D --> E["docling-serve enqueues task in Redis<br/>connector source: lightweight, no bytes"]
    E --> F["Ray head dispatches to<br/>ray-worker converter actor"]
    F --> G["worker fetches PDF from S3,<br/>converts, writes result to<br/>S3 output bucket"]
    C --> H["facade records its own TaskRecord<br/>in Redis: request_id, filenames, TTL"]
    D --> I["facade returns task_id to client"]

    J["Client: GET result/task_id"] --> K["nginx routes to facade"]
    K --> L{"facade holds a<br/>TaskRecord for<br/>this task_id?"}
    L -- "no: foreign or native task" --> M["passthrough:<br/>docling-serve's own<br/>result response"]
    L -- "yes" --> N["GET docling-serve result<br/>status only"]
    N --> O{"num_succeeded > 0?"}
    O -- "no" --> M
    O -- "yes" --> P["fetch artifacts from<br/>S3 output bucket by stem"]
    P --> Q{"zip requested or<br/>multiple files?"}
    Q -- "yes" --> R["build zip archive<br/>+ partial-failure header"]
    Q -- "no" --> S["reconstruct native<br/>ConvertDocumentResponse"]
    R --> T["response sent to client"]
    S --> T
    T --> U["background task, after response:<br/>delete S3 objects +<br/>Redis TaskRecord"]
```

Two details worth calling out:

- **Cleanup runs strictly after the response is sent.** It's a FastAPI
  `BackgroundTasks` entry, not inline — delivery is never delayed or put at
  risk by the cleanup step, and cleanup is best-effort (logs and swallows
  failures rather than raising, since there's no request left to surface an
  error to by the time it runs).
- **The synchronous `/v1/convert/file` endpoint is the same flow plus a
  poll.** `service.submit_file_upload` is identical; `main.convert_file_sync`
  just adds `wait_for_completion` (mirroring docling-serve's own
  `_wait_task_complete`) before falling into the same result-reconstruction
  path as the async+poll case.

## Request flow: the Temporal path

One `ConvertDocumentWorkflow` per S3 object, started by the CLI
(`bazel run //orchestration:start -- convert --prefix incoming/`):

```mermaid
sequenceDiagram
    participant CLI as starter CLI
    participant T as Temporal
    participant WS as worker: docling-submit queue (1 slot)
    participant WM as worker: docling queue
    participant D as docling-serve + Ray
    participant R as callback relay
    participant S3 as S3 (RustFS)

    CLI->>T: start workflow id convert:{bucket}/{key}
    Note over CLI,T: already running? rejected, not converted twice
    T->>WS: submit_conversion
    WS->>D: POST convert/source/batch (S3 source, S3 target,<br/>callback /v1/callbacks/{workflow id})
    alt queue full
        D-->>WS: 429
        Note over T,WS: retried with backoff, slot freed between attempts
    end
    D-->>WS: task_id
    Note over T: workflow sleeps on a durable timer (~5 min ±20%),<br/>no worker slot held
    alt callback delivered (the common case)
        D->>R: POST task_completed {task_id, task_status}
        R->>T: SignalWorkflow(task_completed)
        Note over T: timer cancelled, workflow wakes within seconds
    else no signal before the timer fires (callback late or lost)
        T->>WM: check_task(task_id): one status poll
        WM->>D: GET status/poll
        Note over T,WM: still in progress: poll counted, back to sleep,<br/>up to max_safety_polls (600, ~50h)
    end
    Note over T,R: no worker running when the signal lands?<br/>it waits in history, acted on after restart
    alt 404 on a safety poll (docling lost the task)
        WM-->>T: TaskLost, workflow resubmits (max 4 submissions)
    end
    T->>WM: fetch_outcome
    WM->>D: GET result (per-document counts)
    T->>WM: collect_outputs
    WM->>S3: list temporal/{bucket}/{key}/convert/ recursively
    WM-->>T: {json, md, ...} keys
```

Properties worth knowing:

- **Serial admission.** Submits run on their own task queue, served with
  `max_concurrent_activities=1`, so docling-serve sees one admission at a
  time. Its per-tenant queue counter isn't updated atomically, so concurrent
  submits overshoot `MAX_QUEUED_TASKS`; serial submits keep it exact
  (measured: a 20-document burst peaked at exactly 8 queued + 2 active, with
  every 429 absorbed as a retried submit). **Run exactly one worker
  replica**: the limit is per process.
- **Sleep until called back, poll as a safety net.** Waiting is a durable
  timer, not a running activity: a document that spends hours queued and
  converting holds no worker slot. docling-serve's callback reaches the relay,
  which signals the workflow; jobkit sends it from a background thread with 3
  attempts over about 3 s and stores nothing, so the workflow polls once each
  time its jittered timer runs out without a signal. A poll that finds the
  task in progress counts against `max_safety_polls`; one docling-serve can't
  answer (3 quick attempts) counts too, and the workflow sleeps again, still
  wakeable by a callback.
- **Resume, don't resubmit.** The timer and any signal live in the
  workflow's history on the server, so a worker restart resumes the wait on
  the same docling task. Verified by SIGKILLing the worker right after
  submit, letting docling call back while no worker runs, and restarting it
  (`orchestration/tests/system/`).
- **At-least-once submits.** docling-serve has no idempotency key: a crash
  between the POST landing and the activity completing means one duplicate
  conversion into the same per-document prefix (costs GPU time, corrupts
  nothing). TaskLost resubmits likewise leave the original conversion running
  on Ray until it finishes.
- **`success` isn't the verdict.** docling reports `task_status=success`
  even when every document in the task failed -- a PDF it can't read comes
  back as a successful task with `num_failed=1` -- so the workflow checks
  the result's per-document counts and that a `json` output exists. A
  *task* fails outright when docling can't run it at all (its S3 source is
  gone, say), reported by docling's dispatcher rather than the Ray
  deployment; the workflow fails with docling's message from that callback.
- **Always emits DoclingDocument JSON**, whatever formats are requested —
  it's what `ChunkDocumentWorkflow` re-ingests (`from_formats=["json_docling"]`)
  without re-running the conversion pipeline.
- **No secrets in workflow history.** S3 credentials, endpoints and the
  callback token come from the worker's `ORCH_*` env; workflow inputs are
  only bucket, key, conversion options and the safety-poll knobs. The token
  does reach docling-serve's Redis task records (it's sent with each
  submit), which is why the relay is never published to the host.
- **Activity timeouts are worker config too** (`ORCH_*_START_TO_CLOSE_SECONDS`),
  read when each activity is scheduled. Temporal doesn't compare activity
  timeouts on replay, so a worker restarted with new values also applies them
  to workflows already in flight; a replay test pins that.

### Chunking: `ChunkDocumentWorkflow`

Chunking is a second docling task over the conversion's DoclingDocument
JSON, run through the same lifecycle as a conversion (the workflows share it:
serial submit, callback or safety poll, TaskLost resubmits, the per-document
verdict):

```bash
bazel run //orchestration:start -- chunk --prefix incoming/ \
    --chunking-options '{"chunker": "hybrid", "max_tokens": 512}' --wait
```

- **Same endpoint, different options.** It submits to
  `/v1/convert/source/batch` with the converted `.json` as an S3 source and
  `options = {from_formats: ["json_docling"], to_formats: ["chunks"],
  chunking_options: ...}`. docling loads the JSON with its JSON backend (no
  layout, OCR or table models: 2 s against a 20 s conversion of the same
  39-page PDF) and writes `{stem}.chunks.jsonl` -- one JSON object per chunk,
  with `text` (contextualized with its headings), `raw_text` (with
  `include_raw_text`), `chunk_index`, `headings`, `page_numbers`, `doc_items`
  and the original file's `binary_hash` -- to the S3 target. The
  `/v1/chunk/*` endpoints are no use here: they take no S3 source and ignore
  an S3 target.
- **One chunking per document and configuration.** The workflow id is
  `chunk:{bucket}/{key}:{id}`, with `id` a hash of the chunking options (key
  order doesn't matter), and the output lands under
  `temporal/{bucket}/{key}/chunk/{id}/`. Two configurations of one document
  run side by side; the same one in flight is rejected, and re-run once it's
  closed overwrites its previous chunks (jobkit's hash directory comes from
  the source key, not its content).
- **Exactly one chunks file is the verdict.** A task that chunked nothing
  fails `ChunkingFailed`; a prefix holding zero or several `.chunks.jsonl`
  fails `MissingOutputs` rather than hand stale chunks downstream.
- **`max_tokens` is approximate.** docling's HybridChunker overshoots it a
  little (`max_tokens=256` gave chunks of up to 266 tokens), so whatever
  embeds the chunks needs headroom or truncation.
- **The chunker's tokenizer runs on the Ray worker**, which downloads it from
  Hugging Face on first use unless it's cached there.

## Testing

```bash
bazel test //...                    # no compose stacks
bazel test //:test.docker           # every project's Docker suite: //infra, //parsing, //orchestration:test.docker
```

- **`bazel test //...`** — container structure tests (build each OCI image
  and check its filesystem and config in Docker, `container_structure_test`'s
  default driver), the Python and Go unit suites,
  `//tools/format:format_test` (formatting check, see below),
  `//:gazelle_test` (Go BUILD files match the sources) and the static compose
  checks (patched image only, network topology). Runs on every change,
  locally and in CI.
- **`bazel test //:test.docker`** — the union of each project's
  `//<project>:test.docker`: the patch-import check (proves the Ray
  pickling fix is actually the code that gets *imported* at runtime, not
  just present in the tarball — a real, distinct failure mode from a plain
  structure test), the S3 permission matrix (`infra/tests`), and the
  integration, e2e and Temporal system layers (real `docker compose`
  projects brought up in dependency order by
  `tools/testing/compose_stack.py`, each suite under its own project names,
  networks and free host ports; a real Docker socket). Tagged `manual` in
  Bazel — excluded from a plain `//...` sweep, named explicitly here or via
  CI. GitHub-hosted runners have no GPU, so CI runs this suite against a
  CPU-only image variant instead (`DOCLING_COMPOSE_CPU_OVERLAY=1`, see
  `parsing/docker-compose.cpu.yml`); locally, against real GPU hardware, it
  uses the unmodified stack. CI runs each project's suite only when that
  project, a project its suite brings up, or a root file changed.
- **`//ingestion/docpipe:test.docker`** — the docling-pipelines image's
  structure test (read from the image tarball with the tar driver), its
  loader test and the operator tests (both run the image). By hand only: the
  image takes minutes to build. CI runs the structure test alone, on changes
  to `ingestion/`.
- **Visibility**: each project's packages are visible only inside that
  project. What crosses a project boundary is exported by name: images'
  loads and pushes to the root aggregates, and compose files to the suites
  and checks that read them. A new dependency between projects is an edit
  to a `visibility` list.
- **Layout**: every project keeps its code under `src/` and its tests under
  `tests/`, grouped by the component they test, which mirrors `src/`:
  `parsing/tests/facade/` tests `parsing/src/facade/`. Within a component,
  `functional/` holds real test code and `structural/` the
  `container_structure_test` configs for its image. Suites that span a
  project's components sit beside them: `parsing/tests/{integration,e2e,compose}/`,
  `orchestration/tests/system/`, `infra/tests/{integration,compose}/`. Go
  unit tests are the one exception: Go requires them next to the package
  they test (`orchestration/src/callback_relay/`).
- **Patched image guard**: `//parsing/tests/compose:patched_image_test` reads
  every compose file and fails if ray-head, ray-worker or docling-serve runs anything but a
  `docling-serve-ray-patched` tag, or if any service names an upstream
  `docling-project` image. Static, so it runs in `bazel test //...`.
- **Topology guard**: `//infra/tests/compose:topology_test` reads every
  project's compose file and fails unless each shared network has exactly the members
  [infra/README.md](../infra/README.md#networks) lists, databases stay on
  their own project's network, and no service can resolve one name from two
  projects. Also static.
- **Integration vs. e2e**: `parsing/tests/integration/` proves the facade's
  claim-check logic against a genuinely running `docling-serve`, with nginx
  deliberately excluded — that's `parsing/tests/e2e/`'s job, which additionally
  proves the routing itself (hitting everything through nginx, the only path
  a real client would use).
- **Orchestration**: its tests live under `orchestration/tests/`,
  with the worker image's structure test in `structural/`. `functional/`
  covers activity failure classification (mocked docling-serve), request bodies checked
  against docling-serve's own request models (`docling-slim`, test-only), and
  both workflows' logic in Temporal's time-skipping test server — pinned by sha256
  in `MODULE.bazel`, never downloaded at test time. The worker process's own
  setup (`worker.build_workers`) runs there too, with the real activities
  against a fake docling-serve: submits stay serial across a burst of
  workflows, stopping the worker lets an in-flight submit finish, and a
  document in flight can't be dispatched twice. Callbacks are sent as the
  relay's raw JSON, pinning the signal contract from the Python side;
  `orchestration/src/callback_relay/relay` pins it from the Go side. `orchestration/tests/system/` runs
  both real stacks (backend + Temporal + relay): each way a workflow is woken
  (the callback, the safety poll with the relay down, a callback landing
  while no worker runs); each way docling reports trouble (an unreadable
  document, a failed task, a lost task, an expired result); a Temporal
  server restart and a relay with the wrong token; and docling-serve's own
  429 for a full queue, the patched image's reason to exist.
- **Formatting and linting** — ruff (Python), buildifier (Starlark), yamlfmt
  (YAML), gofumpt (Go), and a ruff lint aspect, mirroring Artemis's own
  convention. Go has no separate lint step: nogo runs `go vet` inside every
  Go compile, so a finding fails the build.

  ```bash
  bazel run //:format                                   # auto-fix in place
  bazel test //tools/format:format_test                  # check only
  bazel build --aspects=//tools/lint:linters.bzl%ruff \
      --output_groups=rules_lint_human \
      --@aspect_rules_lint//lint:fail_on_violation //...  # ruff lint, repo-wide
  ```

## Deployment

- **Bazel/rules_oci** — reproducible builds for all five custom images
  (patched `docling-serve`, `facade`, `nginx`, the orchestration worker, the
  callback relay), each pinned to its upstream base by digest in
  `MODULE.bazel`. `bazel run //:load.all` builds and loads all five into the
  local Docker daemon in one command. The relay follows rules_oci's Go guide:
  a gazelle-generated `go_binary` (Go toolchain and modules from the root
  `go.mod`, fetched hermetically) in a `tar` layer on `distroless/static`,
  built through a linux/amd64 platform transition. The facade and the
  orchestration worker follow rules_oci's Python guide, as Artemis does: an
  `aspect_rules_py` `py_binary`, split by `py_image_layer` into interpreter,
  site-packages and app layers (a code change re-uploads under 1 MB), on
  plain `ubuntu:24.04`. The only Python in each image is rules_python's
  hermetic interpreter from the runfiles. Each runs as the non-root `ubuntu`
  user, who owns the runfiles because the launcher creates the binary's venv
  there on every start. Not distroless: the launcher is a bash script.
- **docling-pipelines image** (proof of concept, not in `load.all`/`push.all`;
  CI checks only its structure) — `//ingestion/docpipe/src/image:image` builds docling-pipelines' own Dockerfile
  with rules_buildx and layers our custom operators on it with rules_oci. See
  [ingestion/docpipe/README.md](../ingestion/docpipe/README.md) for the build tree
  and what each target does.
- **Projects and bring-up order** — four Compose projects joined only by
  external networks: `infra` (S3) first, then `parsing`, then
  `orchestration`; `ingestion` needs only `infra`. A project started before
  the one owning its networks fails at once (`network ... not found`).
  `bazel run //:stack -- up|down|ps|logs [project...]` (`tools/stack/stack.py`)
  runs that order, waiting for each project to be ready before the next. See
  [infra/README.md](../infra/README.md).
- **Temporal stack** — `docker compose -f orchestration/docker-compose.yml up -d`,
  after infra and parsing (the worker and the relay join their networks). Official
  `temporalio/{server,admin-tools,ui}` + `postgres` images pinned by digest;
  schema setup and namespace creation are idempotent one-shots. Host ports
  bind to localhost and are overridable (`TEMPORAL_HOST_PORT`,
  `TEMPORAL_UI_HOST_PORT`) for machines already running another Temporal.
  Its Postgres is private to the project.
- **Indexing stack** (proof of concept) — `docker compose -f ingestion/docpipe/docker-compose.yml up -d`,
  after infra: docling-pipelines' API and a Prefect process-pool worker (the
  image above), Prefect server, TEI, a single-node OpenSearch and the
  project's own Postgres, where a one-shot `pg-init` creates the `prefect` and
  `docpipe` roles and databases (no superuser, CONNECT revoked from PUBLIC).
  See
  [ingestion/docpipe/README.md](../ingestion/docpipe/README.md#running-it).
- **`Containerfile` fallback** — the patched docling-serve also has a plain
  `docker build`-able `parsing/src/patches/docling_serve/Containerfile` next to its
  `BUILD.bazel`, for anyone iterating without Bazel set up. The facade, the
  orchestration worker and the callback relay are built by Bazel only.
- **`docker compose -f parsing/docker-compose.yml up`** — brings up the parsing stack against the locally
  loaded/built images, after infra: Redis, ray-head/ray-worker,
  `docling-serve`, `facade`, `nginx`. Only `nginx` (`5001`) publishes a host
  port; S3's (`9000`/`9001`, localhost only, for direct S3-source-batch
  uploads bypassing the facade — see `parsing/scripts/send_pdf.py`) is
  infra's. Everything else is reachable only over the Compose networks.
- **CI/CD** (`.github/workflows/`):
  - `ci.yml` — on every PR and push to `main`: `lint` (the ruff aspect
    above) runs first and gates `test` (`bazel test //...`) and one Docker
    job per project (`docker-infra`, `docker-parsing`,
    `docker-orchestration`, CPU-only, plus `image-ingestion`, the
    docling-pipelines image's structure test), which run in parallel. A
    Docker job runs only when `tools/ci/changed_projects.sh` finds its
    project, a project its suite brings up, or a root file in the change; on
    a push to `main` all of them run. On push to `main`, once all pass, also
    pushes the five production images to GHCR as `:latest`
    (`ghcr.io/k-sparrow/docling-serve-ray-{patched,facade,nginx,orchestration,callback-relay}`). The
    CI-only CPU-patched image variant is never pushed — it's test
    infrastructure, not a deployable artifact.
  - `nightly-docker-tests.yml` — every Docker job's tests regardless of what
    changed, on an every-other-day cron plus manual dispatch, as an
    environment-drift canary independent of code changes.
- **Requirements** — Docker Compose, an NVIDIA GPU with drivers + the NVIDIA
  Container Toolkit for the real stack; Bazel (via `bazelisk`) for the
  reproducible builds (required for the facade, the orchestration worker and
  the relay, optional for the patched docling-serve image with its
  `Containerfile` fallback); Python 3 with
  `httpx`, `tenacity` and `boto3` to run `parsing/scripts/send_pdf.py`.
