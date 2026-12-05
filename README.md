# docling-serve-ray

A GPU-accelerated [docling-serve](https://github.com/docling-project/docling-serve) deployment backed by [Ray Serve](https://docs.ray.io/en/latest/serve/index.html), with S3-source batch conversion, a claim-check facade fixing a real architectural gap in the multipart upload path, and a reproducible Bazel/rules_oci image build for the whole stack.

## Architecture

`nginx` is the one public entrypoint (port 5001). It routes most traffic straight through to `docling-serve` unmodified — including `/v1/convert/source/batch`, which is already S3-native and byte-free through Redis. Three routes get intercepted by a small FastAPI facade instead:

- `POST /v1/convert/file` and `/v1/convert/file/async` — docling-serve's own multipart handler embeds the *entire uploaded file* as base64 bytes into the `Task` object it durably persists (`RPUSH`) into Redis's AOF log, with no size cap. The facade uploads the file to S3 itself and resubmits via `/v1/convert/source/batch` instead — measured on a real 50MB PDF: ~63.6MB written to Redis's AOF through the raw endpoint, versus ~7.7KB through the facade.
- `GET /v1/result/{task_id}` — for tasks the facade originated, reconstructs docling-serve's native inline response shape from the S3 output (including a per-document status manifest for partially-failed batches, something docling-serve's own zip response can't express). Everything else falls through to a plain passthrough of docling-serve's own response.

The facade also deletes its S3 objects and Redis record once a result has been delivered — that storage is single-use, not meant to persist past the one delivery.

See [`docs/ARCHITECTURE.md`](docs/ARCHITECTURE.md) for the full design write-up — the two upstream bugs that motivate this repo, a component diagram, and a step-by-step flowchart of the claim-check request path.

## What's here

The repo holds four projects, each its own Compose project with its own `docker-compose.yml`, BUILD files and tests, plus shared Bazel tooling:

| Directory | What it is |
|---|---|
| [`infra/`](infra/) | What the projects share: an S3 store (RustFS), one S3 user per project, and one network per project to reach it. See its [connection contract](infra/README.md) |
| [`parsing/`](parsing/) | Document parsing: the patched docling-serve on Ray, the claim-check facade and nginx, with their own Redis |
| [`orchestration/`](orchestration/) | Temporal workflows that drive parsing, the Go callback relay, and Temporal's own Postgres |
| [`ingestion/docpipe/`](ingestion/docpipe/) | docling-pipelines indexing the chunks into OpenSearch, with its own Postgres (proof of concept) |
| [`tools/`](tools/) | format, lint, platforms and test helpers shared by all of them |

Each project reaches another only through a shared network: infra's network for that project (S3), and parsing's `parsing-api`, which orchestration joins to call docling-serve and receive its callbacks. Databases stay on their own project's network. Bring the stacks up in dependency order, infra first; a project started too early fails with `network ... declared as external, but could not be found`.

- **`parsing/docker-compose.yml`** — the parsing stack: Redis, a Ray head/worker pair, `docling-serve` (`ray` engine, GPU passthrough, PDF page-slice fan-out tuned for a single-GPU VRAM budget), the `facade`, and `nginx` in front of both.
- **`parsing/src/facade/`** — the claim-check facade (FastAPI: `main.py`/`service.py`/`dependencies.py`/`utils.py`/`schemas.py`). Streams uploads to S3 via `aioboto3` instead of buffering them in memory, so peak RAM per upload is bounded by the client's part size, not file size.
- **`parsing/src/nginx/`** — `nginx.conf` baked into an image via Bazel, routing the three facade-owned paths there and everything else to `docling-serve` directly.
- **`parsing/src/patches/docling_serve/app.py`** — the patched `docling-serve` image (base: official `docling-serve-cu128:v1.36.0`). Registers the missing `QueueLimitExceededError` → 429 exception handler; stock docling-serve lets a full queue surface as an unhandled 500 ([docling-serve#581](https://github.com/docling-project/docling-serve/issues/581), fix [#583](https://github.com/docling-project/docling-serve/pull/583) unmerged).
- **Upstreamed:** this repo previously also patched a `docling-jobkit` bug — `SourceChunkConvertRequest.chunk` typed as the dynamically-parameterized generic `DocumentChunk[Any, Any]`, which Ray's cross-process Serve-replica (de)serialization cannot reconstruct (`ray.exceptions.RaySystemError: System error: 'type'`), breaking *every* S3-source batch conversion under the Ray engine. Fixed upstream in [docling-jobkit#263](https://github.com/docling-project/docling-jobkit/pull/263) (jobkit v3.8.1, first shipped in docling-serve v1.36.0), so the overlay is gone; the image's structure test still asserts the base carries the fix. A second, related finding — Redis durably persisting document bytes and connector credentials in plaintext — is still unfixed upstream; see [Bug 2](docs/ARCHITECTURE.md#bug-2--multipart-uploads-durably-persist-full-document-bytes-and-connector-credentials-into-redis).
- **`MODULE.bazel`** plus each component's own `BUILD.bazel` — reproducible Bazel/rules_oci builds for all five images, pinned to their upstream bases by digest. The patched docling-serve also has a `Containerfile` as a plain-`docker build` fallback; the facade, the orchestration worker and the callback relay are built by Bazel only.
- **`orchestration/`** — durable conversion and chunking with Temporal: one `ConvertDocumentWorkflow` per document already in S3, and a `ChunkDocumentWorkflow` that chunks a finished conversion without re-running it, submitted serially to docling-serve, sleeping until docling calls back, surviving worker/server restarts without re-converting. Its own `docker-compose.yml` (Temporal + Postgres + UI + worker + callback relay). See [Durable conversion with Temporal](#durable-conversion-with-temporal).
- **`orchestration/src/callback_relay/`** — a small Go service that receives docling-serve's task-completion callbacks and signals the workflow waiting on each task. Built with rules_go/gazelle and rules_oci onto `distroless/static`, following rules_oci's Go guide.
- **`parsing/scripts/send_pdf.py`** — exercises the S3-source batch path end-to-end: uploads every PDF in a local directory to S3 (`parsing-input`, as the parsing project's S3 user), submits a `/v1/convert/source/batch` job through nginx, polls until it terminates, and lists the converted output objects.

## Quickstart

```bash
# Build and load parsing's images, then start infra (S3) and parsing, each once
# the one before is ready
bazel run //:stack -- up --load parsing
bazel run //:stack -- logs parsing -f
```

`//:stack` runs the projects in dependency order (infra, then parsing, then orchestration; ingestion needs only infra): `up` starts the projects named and what they depend on, `down` stops the ones named (`--all` adds their dependencies, `-v` their volumes), and `ps` and `logs` show them. `bazel run //:load.all` builds and loads all five images without starting anything.

Then drop some PDFs in `/tmp/docling-pdfs` and run:

```bash
python parsing/scripts/send_pdf.py
```

Or hit the facade's own multipart endpoint directly (through nginx, at `http://localhost:5001`) — `POST /v1/convert/file/async` with a `files` field, same contract as native docling-serve, no client-side changes needed.

Pre-built images are also published to GHCR on every merge to `main`: `ghcr.io/k-sparrow/docling-serve-ray-{patched,facade,nginx,orchestration,callback-relay}:latest`.

**Upgrading from the single-stack layout:** the Compose projects are now `infra`, `parsing`, `orchestration` and `ingestion` (they were `docling-serve-ray`, `docling-temporal` and `docling-indexing`), so they start on fresh volumes, the buckets are now per project (`parsing-*`, `orchestration-*`; they were `docling-input`/`docling-output`), and the S3 store is now RustFS at `s3:9000` (it was MinIO at `minio:9000`; objects are not migrated). The old volumes are left untouched; remove them once nothing in them is needed (`docker volume ls`). To skip re-downloading TEI's 1.7 GB model, seed the new volume from the old one before the first `up` of ingestion:

```bash
docker run --rm -v docling-indexing_tei-models:/old:ro -v ingestion_tei-models:/new \
  redis:7-alpine sh -c 'cp -a /old/. /new/'
```

## Durable conversion with Temporal

For documents already in S3: one workflow per object, which survives worker and Temporal restarts without re-converting, absorbs docling's 429 backpressure as retries, and rejects a duplicate dispatch while a document is still in flight.

While docling converts, the workflow sleeps and holds no worker slot. Each submit registers a callback with docling-serve; when the task finishes, the callback relay turns it into a `task_completed` signal that wakes the workflow within seconds. Callback delivery is best-effort (docling tries 3 times over about 3 s), so a safety net stays on: each time a sleep of about 5 minutes (jittered ±20%) passes without a signal, the workflow checks the task's status once. A task still in progress counts one poll and the workflow sleeps again, up to `max_safety_polls` (600, about 50 h). Both knobs are per-run fields of `ConvertInput`.

```bash
# infra, parsing, then orchestration: the Temporal worker and relay join
# parsing's and infra's networks.
bazel run //:stack -- up --load orchestration

# Dispatch every object under a prefix of orchestration-input (json is always
# produced, alongside --to-formats).
bazel run //orchestration:start -- convert --prefix incoming/ --wait
```

Inputs go into `orchestration-input` (upload them with the orchestration project's S3 user, see [infra/README.md](infra/README.md)); outputs land under `orchestration-output/temporal/{bucket}/{key}/convert/`.

Chunk the converted documents (it chunks each object's existing DoclingDocument JSON, skipping objects not converted yet):

```bash
bazel run //orchestration:start -- chunk --prefix incoming/ \
    --chunking-options '{"chunker": "hybrid", "max_tokens": 512}' --wait
```

Chunking is the same batch endpoint fed the converted JSON (`from_formats=["json_docling"]`, `to_formats=["chunks"]`), so it skips layout and OCR entirely. Each document gets one `.chunks.jsonl` under `orchestration-output/temporal/{bucket}/{key}/chunk/{id}/`, where `id` is a hash of the chunking options: different configurations sit side by side, and re-running one overwrites it. See [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md#chunking-chunkdocumentworkflow). The Temporal UI is at `http://localhost:8080`. If another local Temporal already holds `7233`/`8080`, set `TEMPORAL_HOST_PORT` / `TEMPORAL_UI_HOST_PORT` on the compose command and point the starter at it with `ORCH_TEMPORAL_ADDRESS=localhost:<port>`. Run **one** worker replica: submits are serialized per worker process. The relay is stateless and can run several. Set `CALLBACK_TOKEN` on the compose command outside local development: the worker and the relay share it, and docling-serve keeps it in its Redis task records, which is why the relay is never published to the host. Each activity's start-to-close timeout (one attempt) is a worker setting: `ORCH_SUBMIT_CONVERSION_START_TO_CLOSE_SECONDS` (default 120), `ORCH_SUBMIT_CHUNKING_START_TO_CLOSE_SECONDS` (120), `ORCH_CHECK_TASK_START_TO_CLOSE_SECONDS` (120), `ORCH_FETCH_OUTCOME_START_TO_CLOSE_SECONDS` (120) and `ORCH_COLLECT_OUTPUTS_START_TO_CLOSE_SECONDS` (300). Set them in the shell or in `orchestration/.env` (gitignored); a worker restart applies them to in-flight workflows too. See [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md#request-flow-the-temporal-path) for the failure semantics.

The relay's Go toolchain and dependencies come from the root `go.mod`, fetched by Bazel; a Go installed on the host is never used. After changing Go imports or `go.mod`:

```bash
bazel run @rules_go//go -- mod tidy   # go.mod/go.sum, plus `bazel mod tidy` for MODULE.bazel's use_repo
bazel run //:gazelle                  # regenerate the go_* BUILD rules
```

## Indexing with docling-pipelines (proof of concept)

A third stack indexes the `.chunks.jsonl` files the chunk workflow writes: [docling-pipelines](https://github.com/docling-project/docling-pipelines) v2.1.0 with our `s3_chunks_reader` operator, embedding through its LiteLLM client against any OpenAI-compatible `/v1/embeddings` (here TEI serving `Alibaba-NLP/gte-large-en-v1.5` on the GPU) into OpenSearch. Prefect 3.8.4 records the runs and can farm a flow's batches out to a process work pool. Its databases are in the project's own Postgres, and it reads the chunks with an S3 user that may only read `orchestration-output/temporal/`.

```bash
# infra (S3, the only project this one needs), then ingestion; --load builds the
# docling-pipelines image with our operators first
bazel run //:stack -- up --load ingestion

ingestion/docpipe/scripts/index_chunks.py --key temporal/<bucket>/<key>/chunk/<id>/<stem>.chunks.jsonl --doc-id <stable id>
ingestion/docpipe/scripts/index_chunks.py --prefix temporal/ --work-pool 10        # batches of 10 documents on docpipe-worker
```

The script uploads [ingestion/docpipe/src/flows/index_docling_chunks.json](ingestion/docpipe/src/flows/index_docling_chunks.json) once, starts one job run with the files as a per-run override, and judges the run by its per-node chunk counts, since docling-pipelines reports `Completed` even when every chunk failed to index. API on `http://localhost:8090/api/v1/docs`, Prefect UI on `http://localhost:4200`, OpenSearch on `localhost:9200`, TEI on `localhost:11435`; all bound to localhost. The first `up` downloads the 1.7 GB model. See [ingestion/docpipe/README.md](ingestion/docpipe/README.md#running-it) for what each service does and the upstream gaps found on the way.

## Testing

```bash
bazel test //...                      # structure tests, Python and Go unit suites, format, gazelle and compose checks
bazel test //:test.docker             # every project's Docker suite below; needs a real Docker daemon and a GPU
bazel test //parsing:test.docker      # patch-import check, integration and e2e suites
bazel test //orchestration:test.docker  # Temporal system suite (brings up infra and parsing too)
bazel test //infra:test.docker        # S3 permission matrix
bazel test //ingestion/docpipe:test.docker  # docling-pipelines image: structure, loader and operator tests (by hand only)
```

CI runs lint and `bazel test //...` on every change, and each project's Docker suite only when that project, a project its suite brings up, or a root file changed ([tools/ci/changed_projects.sh](tools/ci/changed_projects.sh)); a push to `main` and the every-other-day nightly run all of them. Of ingestion's suite, CI runs only the image's structure test, which reads the image tarball without starting a container.

The Docker suites bring the projects up through [`tools/testing/compose_stack.py`](tools/testing/compose_stack.py): plain `docker compose -p` per project, in dependency order, each suite under its own project names, network names and free host ports, so a suite never collides with another or with a dev stack that's already up.

The Docker-dependent suite is tagged `manual` on purpose (mirrors Artemis's own "never run per-PR, nightly or pre-deploy" principle) — it's excluded from `bazel test //...` and only runs when named explicitly, or on a nightly CI schedule. Since GitHub-hosted CI runners have no GPU, CI runs it against a CPU-only variant instead (`DOCLING_COMPOSE_CPU_OVERLAY=1`, see `parsing/docker-compose.cpu.yml`) — locally, against real GPU hardware, it uses the real stack unmodified.

Every project keeps its code under `src/` and its tests under `tests/`, grouped by the component they test (`parsing/tests/facade/` tests `parsing/src/facade/`) and split into `functional/` (real test code) and `structural/` (`container_structure_test` configs). Suites spanning a project's components sit beside them: `parsing/tests/{integration,e2e,compose}`, `orchestration/tests/system`, `infra/tests/{integration,compose}`. Go unit tests stay next to their package, as Go requires. Two static checks run in `bazel test //...` without Docker: `//parsing/tests/compose:patched_image_test`, that every compose file runs the patched docling-serve image and never an upstream one, and `//infra/tests/compose:topology_test`, that every service sits on exactly the shared networks the contract lists.

### Formatting and linting

Mirrors Artemis's own `tools/format/` and `tools/lint/` convention (ruff for Python, buildifier for Starlark, yamlfmt for YAML) — minus flake8, which needs a newer `rules_python` than this repo's pin allows; ruff alone covers the same ground. Go adds gofumpt to the same format targets, and nogo, which runs `go vet` inside every Go compile, so a finding fails the build itself with no separate lint step.

```bash
bazel run //:format                                # auto-fix formatting in place
bazel test //tools/format:format_test               # check only (also part of bazel test //...)
bazel build --aspects=//tools/lint:linters.bzl%ruff --output_groups=rules_lint_human \
    --@aspect_rules_lint//lint:fail_on_violation //...   # ruff lint, repo-wide
```

Every `docker-compose.yml` is excluded from yamlfmt via `.gitattributes` (`rules-lint-ignored`) — they hand-wrap a couple of long commands across multiple lines for readability, which YAML's folded-scalar syntax treats as equivalent to one line but a formatter would happily collapse.

## CI/CD

- **`.github/workflows/ci.yml`** — on every PR and push to `main`: `lint` (the ruff aspect above) runs first and gates `test` (`bazel test //...`) and `test-docker` (the Docker-dependent suite, CPU-only), which then run in parallel with each other. On push to `main`, once all three pass, also pushes the five production images to GHCR.
- **`.github/workflows/nightly-docker-tests.yml`** — the Docker-dependent suite again, on an every-other-day cron plus manual dispatch, as an environment-drift canary independent of code changes.

## Requirements

- Docker Compose, an NVIDIA GPU with drivers + the NVIDIA Container Toolkit, for the real stack.
- Bazel (via `bazelisk`), for the reproducible image builds. Required for the facade, the orchestration worker and the callback relay; optional for the patched docling-serve image, which has a `Containerfile` fallback.
- Python 3 with `httpx`, `tenacity` and `boto3` (all pinned in `requirements_lock.txt`), to run `parsing/scripts/send_pdf.py`.

## License

[MIT](LICENSE)
