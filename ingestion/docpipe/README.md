# Building the docling-pipelines image

`//ingestion/docpipe/src/image:image` is [docling-pipelines](https://github.com/docling-project/docling-pipelines)
v2.1.0 with our custom operators baked in. Right now that means one operator,
`s3_chunks_reader`, which reads docling-serve's `.chunks.jsonl` output from S3
into docling-pipelines' `chunked_content` rows.

docling-pipelines publishes no image: there's nothing on GHCR or Quay, and every
compose file in its repository uses `build:` on its own Dockerfile. So this
build does the same, inside Bazel:

1. [rules_buildx](https://github.com/aspect-build/rules_buildx) runs their
   `docker/Dockerfile`, at a pinned release, with BuildX. The output is an OCI
   image layout.
2. A plain rules_oci `oci_image` adds our operators as one more layer on top,
   plus the env vars that make docling-pipelines load them.

Status: a proof of concept. The image isn't part of `//:load.all`,
`//:push.all` or CI.

## Commands

```sh
bazel build //ingestion/docpipe/src/image:image                        # OCI layout (cold: ~2.5 min, Docker + network)
bazel run   //ingestion/docpipe/src/image:tarball                      # docker load as docling-serve-ray-docpipe:{bazel,latest}
bazel test  //ingestion/docpipe/tests/image/structural:structure_test  # files + config, read from the tarball (no container); what CI runs
bazel test  //ingestion/docpipe:test.docker                            # + the loader test and operator tests, run in the image (after :tarball)
bazel build //ingestion/docpipe/src/docpipe_operators:operators.pkg    # just the operators layer: no Docker
```

Every target in `//ingestion/docpipe/src/image` and the structure test are `manual`. They need
the host's Docker daemon and the network, and a cold build takes minutes. A plain
`bazel build //...` or `bazel test //...` skips them. The operators layer needs
neither, so it isn't `manual`.

## The build tree

```
//ingestion/docpipe/tests/image/structural:structure_test        container_structure_test   (manual; docker driver: runs the image)
│   └── structure_test.yaml                           files · metadata · "factory loads s3_chunks_reader" command
│
//ingestion/docpipe/src/image:tarball                            oci_load        → bazel run: docker load as docling-serve-ray-docpipe:{bazel,latest}
├── tarball_write_tags                            _write_file     (repo_tags)
└── //ingestion/docpipe/src/image:image  ◄── also the structure test's image
    │                                             oci_image       → OCI layout = base + operators layer + env
    ├── image_write_env                           _write_file     DOCPIPE_CUSTOM_OPERATORS=OPERATORS_DIR, DOCPIPE_ENABLE_CUSTOM_OPERATORS=true
    │
    ├── base: //ingestion/docpipe/src/image:docling_pipelines_base
    │         buildx_build  (rules_buildx 0.4.0)    → OCI layout dir
    │         │   one sandboxed action (requires-docker, requires-network):
    │         │   create temp builder in its own BUILDX_CONFIG → buildx build → remove builder
    │         │   RUN npm ci / uv pip install execute inside that BuildKit container
    │         │
    │         ├── toolchain: @rules_buildx++buildx+buildx_linux-amd64//:buildx_toolchain
    │         │              └── buildx 0.28.0 binary            sha256-pinned in rules_buildx versions.bzl
    │         ├── dockerfile: @docling_pipelines//:docker/Dockerfile           exports_files
    │         ├── buildx_flags: --build-arg COMPUTE_BACKEND=cpu
    │         ├── srcs (main context):
    │         │   └── //ingestion/docpipe/src/image:docling_pipelines_context    buildx_context_local → dir, repo-relative paths
    │         │       └── @docling_pipelines//:docker_context    filegroup (frontend/*, pyproject.toml, uv.lock, src/docpipe/**)
    │         │           └── @docling_pipelines                 http_archive  v2.1.0 tarball, sha256-pinned
    │         └── build_context (FROM_IMAGES: FROM ref → layout)
    │             ├── "registry.access.redhat.com/ubi10/nodejs-22"
    │             │     └── :ubi10_nodejs_22_context          buildx_context_oci_layout
    │             │         └── @ubi10_nodejs_22               oci.pull, digest-pinned
    │             ├── "registry.access.redhat.com/ubi9/python-312"
    │             │     └── :ubi9_python_312_context          buildx_context_oci_layout
    │             │         └── @ubi9_python_312               oci.pull, digest-pinned
    │             └── "registry.access.redhat.com/ubi9/python-312-minimal"
    │                   └── :ubi9_python_312_minimal_context  buildx_context_oci_layout
    │                       └── @ubi9_python_312_minimal       oci.pull, digest-pinned
    │
    └── tars: //ingestion/docpipe/src/docpipe_operators:operators.pkg   tar   (NOT manual; no Docker)
              │                                    → /opt/docpipe-operators/s3_chunks_reader.py
              ├── :operators.mtree                  mtree_mutate (package_dir = OPERATORS_DIR, strip_prefix)
              │   └── :operators.spec               mtree_spec
              ├── s3_chunks_reader.py               source (the OPERATORS list)
              └── defs.bzl                          OPERATORS_DIR = "/opt/docpipe-operators"  (also read by :image's env)
```

Only `docling_pipelines_base` depends on Docker and the network. Every other node
is an ordinary Bazel action or a pinned download.

## Each entry

### What you build and run

**`//ingestion/docpipe/tests/image/structural:structure_test`** (`container_structure_test`).
It starts the composed image with the Docker driver, which inspects the merged
container filesystem rather than the raw layer tars. It runs six checks from
[structure_test.yaml](../../ingestion/docpipe/tests/image/structural/structure_test.yaml):
- **Files:** the operator file exists with readable permissions, and so do the
  base image's docling-pipelines source and venv.
- **Metadata:** both env vars are set, and our layer left the base's user,
  workdir, port, `CMD`, `PYTHONPATH` and venv unchanged.
- **Commands:**
  - docling-pipelines' own operator factory, run as the image's user, must
    resolve `s3_chunks_reader` as a custom Ingest operator with clean
    validation.
  - boto3, botocore and pyarrow import from the base venv.

The load check matters most. A broken operator import still passes every file
check. That was confirmed by re-introducing a real bug: only the command test
failed.

**`//ingestion/docpipe/src/image:tarball`** (`oci_load`). `bazel run` streams the image into
`docker load` with the two `repo_tags`. To write the `.tar` without loading it,
run `bazel build //ingestion/docpipe/src/image:tarball --output_groups=+tarball`.
`tarball_write_tags` is the tag file it generates.

**`//ingestion/docpipe/src/image:image`** (`oci_image`). It takes the BuildX output as its
`base` and adds one layer and two env vars. `image_write_env` is the env file it
generates:
- **`DOCPIPE_CUSTOM_OPERATORS=/opt/docpipe-operators`**: docling-pipelines
  imports every module in that directory as a trusted (deployer-installed)
  operator. Setting this variable is what turns our operators on.
- **`DOCPIPE_ENABLE_CUSTOM_OPERATORS=true`**: does nothing in v2.1.0. The
  factory reads it only when called with `enable_custom_operators=None`, and
  every caller passes `True`, so `false` doesn't turn operators off either. It's
  set for newer releases, and the structure test pins its value.

### The base: `//ingestion/docpipe/src/image:docling_pipelines_base`

**`buildx_build`** runs `docker buildx build` on their Dockerfile, with
`--output=type=oci`, and declares the resulting OCI layout directory as its
output. It's a single action, run in Bazel's sandbox with the `requires-docker`
and `requires-network` execution requirements. See
[Inside the BuildX action](#inside-the-buildx-action) below.

**The buildx toolchain** comes from rules_buildx itself: buildx 0.28.0, pinned
by sha256 in rules_buildx's `versions.bzl`. A buildx installed on the host is
never used. The host's Docker daemon is.

**`dockerfile`**: `@docling_pipelines//:docker/Dockerfile`, their Dockerfile,
unmodified, from the pinned release.

**`buildx_flags = ["--build-arg", "COMPUTE_BACKEND=cpu"]`** selects their
Dockerfile's CPU path: CPU-only torch and torchvision, no CUDA. rules_buildx
always adds `--build-arg SOURCE_DATE_EPOCH=0` too.

**`srcs`: the main build context.**
- **`:docling_pipelines_context`** (`buildx_context_local`) stages its sources
  into one directory, at their paths relative to the root of their repository.
  So `frontend/package.json` and `src/docpipe/...` land where the Dockerfile's
  `COPY` lines expect them. rules_buildx copies a directory in `srcs` into the
  context with its layout intact.
- **`@docling_pipelines//:docker_context`** (filegroup, declared in
  `MODULE.bazel`'s `http_archive` `build_file_content`) holds only what the
  Dockerfile copies: `frontend/package*.json`, `frontend/src/**`,
  `frontend/public/**`, `frontend/index.html`, `vite.config.ts`,
  `tsconfig.json`, `pyproject.toml`, `uv.lock` and `src/docpipe/**`. That keeps
  tests, docs and examples out of the context, and out of the action's cache
  key.
- **`@docling_pipelines`** (`http_archive`): the GitHub tarball for tag v2.1.0,
  checked against its sha256.

**`build_context`: the `FROM` overrides.**
- **`FROM_IMAGES`** in [ingestion/docpipe/BUILD.bazel](../../ingestion/docpipe/BUILD.bazel)
  maps each image reference in their Dockerfile's `FROM` lines to a pinned
  image. The keys become `--build-context=<ref>=oci-layout://<dir>` flags.
  BuildKit then resolves any `FROM <ref>` from that local layout and never
  contacts the registry.
- **`buildx_context_oci_layout`** (one per image, generated from the dict)
  prepares each pulled layout for BuildX. Inside rules_buildx it copies the
  layout (blobs as symlinks) and adds the `index.json.lock` file and `ingest/`
  directory BuildX insists on writing
  ([docker/buildx#2753](https://github.com/docker/buildx/issues/2753)).
- **`@ubi10_nodejs_22`, `@ubi9_python_312`, `@ubi9_python_312_minimal`**
  (`oci.pull` in `MODULE.bazel`): Red Hat's UBI images, pinned by index digest
  to `linux/amd64`. In the build log each `FROM` shows as
  `[context registry.access.redhat.com/…] OCI load from client`, at the pinned
  amd64 digest.

### The operators layer: `//ingestion/docpipe/src/docpipe_operators:operators.pkg`

**`tar`** (aspect_bazel_lib) produces an uncompressed layer tar containing
`/opt/docpipe-operators/s3_chunks_reader.py`. It's visible only to
`//ingestion/docpipe`.

**`:operators.mtree`** (`mtree_mutate`) and **`:operators.spec`**
(`mtree_spec`): the spec lists the files, and the mutate step moves them under
`package_dir = OPERATORS_DIR` and strips the package path. The repo's other
image layers are built the same way.

**`s3_chunks_reader.py`**: the operator, listed in the package's `OPERATORS`
list. To add an operator, add its module to that list.

**`defs.bzl`**: `OPERATORS_DIR = "/opt/docpipe-operators"`. Both the layer's
install path and the image's `DOCPIPE_CUSTOM_OPERATORS` read it, so the two
can't drift apart.

## Inside the BuildX action

Bazel never sees `npm` or `uv`. It runs one action, and that action does the
following:

1. **Stage the inputs.** It copies the Dockerfile, the main context and the
   three OCI layouts into a temporary directory.
2. **Create a temporary builder.** It runs
   `buildx create --driver docker-container --bootstrap` under a private
   `BUILDX_CONFIG`. That starts a `moby/buildkit` container on the host's Docker
   daemon. The host's own buildx builders, and which one is the default, are
   left alone.
3. **BuildKit runs the Dockerfile** like any `docker build`. For each stage it
   unpacks the `FROM` image from our pinned layouts and runs each `RUN` in a
   container from that stage's filesystem:
   - `frontend-builder` (UBI 10 Node.js 22): `npm ci`, `npm run build`.
   - `backend-builder` (UBI 9 Python 3.12): `pip install uv`, then
     `uv pip install --require-hashes` from their lock, then CPU torch and
     torchvision.
   - final stage (UBI 9 Python 3.12 minimal):
     `microdnf install mesa-libGL openldap libgomp`, `useradd docpipe`, then
     `COPY --from` of the venv and the built UI.

   The downloads happen in BuildKit's containers, on the buildkit container's
   network. That's outside Bazel's sandbox, which couldn't block them anyway.
4. **Export** the final stage as an OCI layout into Bazel's declared output
   directory.
5. **Remove the builder** (`buildx rm`) and its state.

The builder is fresh on every run, so there's no BuildKit layer cache between
builds. Any rerun redoes npm and the Python installs: about 2.5 minutes cold on
a developer machine. `buildx_build` takes a `builder_name` to reuse a persistent
builder if that ever matters.

A multi-stage build ships only its final stage. The `npm ci` and `uv pip install`
layers stay in their builder stages and are thrown away. The final image gets
the built `dist/` (about 2 MB) and the venv (about 900 MB), copied out of them.

## What the final image contains

Nine layers, about 3.4 GB loaded into Docker:

| Layer | From |
|---|---|
| ~41 MB | UBI 9 minimal (Red Hat squashes its base into one layer) |
| ~25 MB | the UBI 9 Python 3.12 minimal additions (also squashed) |
| ~67 MB | `RUN microdnf install …` + `useradd -m -u 1000 docpipe` |
| ~900 MB | `COPY --from=backend-builder /opt/docpipe-venv/` |
| ~1 MB | `COPY src/docpipe/` |
| ~2 MB | `COPY --from=frontend-builder /frontend/dist` |
| tiny | `RUN mkdir -p … && chown -R docpipe:root …` |
| tiny | `WORKDIR /opt/app-root/src` |
| tiny | ours: `operators.pkg` |

`docker inspect` or the config's `history` shows each layer's instruction. To
see a layer's contents, list its tar: `tar -tvf bazel-bin/ingestion/docpipe/image/blobs/sha256/<digest>`
(the digests are in the manifest).

## What is pinned, and what isn't

| Input | Pinned by |
|---|---|
| docling-pipelines source | sha256 of the v2.1.0 tarball (`http_archive`) |
| the three `FROM` images | index digest (`oci.pull`) |
| buildx | sha256 (rules_buildx toolchain) |
| npm dependencies | their `package-lock.json` (versions + integrity hashes) |
| Python dependencies | their `uv.lock`, installed with `--require-hashes` |
| CPU torch / torchvision | **version only**: that step runs `--no-hashes` against the PyTorch CPU index |
| `pip install uv` | **not pinned**: the latest uv on PyPI at build time |
| `microdnf install …` | **not pinned**: whatever Red Hat's repos ship at build time |

Bazel caches the action's output by its inputs. The unpinned downloads aren't
inputs Bazel can see, so a rebuild on another machine or another day can produce
a different image digest from identical inputs. Pinning them is an upstream
change to their Dockerfile.

## Caching

- **No change:** `bazel build //ingestion/docpipe/src/image:image` is a cache hit, under 0.1 s.
- **Operator change:** only the `tar` and `oci_image` steps rerun, in a couple
  of seconds. The BuildX output is still cached.
- **Change to the Dockerfile, their source, a `FROM` digest, `buildx_flags` or
  rules_buildx:** the BuildX action reruns cold.
- **Action env:** rules_buildx passes `--action_env` variables through
  (`use_default_shell_env`), so changing those also reruns it. That's where
  `DOCKER_CONFIG` or credential-helper variables go if a private registry is
  ever involved.

## Running it

[ingestion/docpipe/docker-compose.yml](../../ingestion/docpipe/docker-compose.yml) runs
the image as an indexing service for the chunk workflow's output (README:
"Indexing with docling-pipelines"):

```
.chunks.jsonl in S3 ─► s3_chunks_reader ─► embeddings (LiteLLM ─► TEI /v1/embeddings) ─► vectordb (OpenSearch)
```

| Service | What it is |
|---|---|
| `postgres` | This project's own Postgres, private to it (default network only). |
| `pg-init` | One-shot. Creates the `prefect` and `docpipe` roles (no superuser, createdb or createrole) and their databases, each owned by its role, with CONNECT revoked from PUBLIC. Idempotent. |
| `prefect-server` | `prefecthq/prefect:3.8.4-python3.12`, the version docling-pipelines pins. Its database is `prefect`. |
| `docpipe-api` | This image. REST API on host port 8090 (8080 is the Temporal UI's). Runs flows in-process by default. |
| `docpipe-worker` | This image, running a Prefect **process** work pool, `docpipe-pool`: no `docker.sock`, no root. Shares `/data` with the API. |
| `tei` | `text-embeddings-inference:86-1.10` (Ampere build), `gte-large-en-v1.5`, mean pooling, 1024 dims. Shares the GPU with `ray-worker`: about 1.2 GB of VRAM at idle. |
| `opensearch` | 3.8.0, single node, security plugin off, internal to the host. |

The UI's backend (BFF, a separate Node image) is left out. The REST API works
without it.

**Config.** docling-pipelines' config file is inline in the compose file.
- Job stats and incremental metadata go to Postgres, so the API and the worker
  see the same runs. The connection comes from `DOCPIPE_POSTGRES_*`.
- Run reports and flow snapshots have no Postgres backend in v2.1.0, so they
  stay on `/data`.
- S3 credentials reach the operator through boto3's environment chain, so
  flows carry none.

**The flow.** [flows/index_docling_chunks.json](../../ingestion/docpipe/src/flows/index_docling_chunks.json)
holds no file list. `ingestion/docpipe/scripts/index_chunks.py` passes the files per job run as
`configuration.read_chunks.keys` (or `.prefix`). With a stable `doc_id`, a
re-run or re-chunk replaces that document's chunks instead of adding to them.
`--work-pool N` uploads a `-workpool` copy that micro-batches N documents per
batch. The ingest node then still runs in the API, and each batch's
embed and index nodes run as a Prefect flow run on `docpipe-worker`.

**Measured 2026-11-29** (RTX 3090 Ti, warm):
- **usc04** (163 chunks): 4–10 s end to end in-process.
- **usc04 + a 213-chunk sample, as 2 work-pool batches:** 16–32 s. Most of that
  is Prefect deployment and flow-run overhead.

These are smoke numbers, not a benchmark.

### Upstream gaps it works around (v2.1.0)

- **Status doesn't reflect indexing failures.** A run whose vectordb node failed
  every chunk ends `Completed`. Only the node metadata
  (`chunks_failed_to_index`) shows it, and the log says
  `Chunk indexing failed: unknown ... Unknown error`. The script checks the
  counts.
- **Batched runs report only the last batch.** In a micro-batched run, the
  job-level node stats show the last batch's chunk counts (the `LAST`
  aggregation). The script sums `batch_node_stats` instead.
- **json features become OpenSearch `object` fields.** OpenSearch rejects a list
  of strings or ints in an `object` field. The OpenSearch adapter maps every
  feature an upstream operator offers, mapped or not, so `s3_chunks_reader`'s
  `headings`, `captions` and `page_numbers` failed every chunk. The flow's
  schema template ([flows/opensearch_docling_chunks.v1.json](../../ingestion/docpipe/src/flows/opensearch_docling_chunks.v1.json),
  mounted at `schema_template_path`) re-types them as `text`/`long`. The operator
  keeps declaring them json, which Milvus stores as JSON.
- **The Postgres incremental store ignores its schema.** It creates its table in
  the configured schema but queries it unqualified. Any schema other than
  `public` fails every forced or incremental run with
  `relation "inc_update_metadata" does not exist`. Hence `schema: public`.
  Separately, job stats ignore a configured schema and always use `docpipe_oss`.
- **Flow names are unique** (POST is a 409 the second time). The script updates
  the existing flow with PUT when its definition differs.
- **Compose doesn't recreate a container when inline `configs:` content
  changes.** After editing the config, run `up -d --force-recreate docpipe-api docpipe-worker`.

## Upgrading docling-pipelines

1. **Bump the source.** In `MODULE.bazel`, update the `docling_pipelines`
   `http_archive`: `urls`, `strip_prefix` and `sha256`. Get the hash with
   `curl -sL <url> | sha256sum`.
2. **Diff the new `docker/Dockerfile`** against the old one:
   - **`FROM` lines:** each image reference must still match a key in
     `FROM_IMAGES` **exactly**. If a `FROM` gains a tag (say `:9.6`) or switches
     base, the override stops matching. BuildKit then quietly pulls from the
     registry, and nothing fails.
   - **`COPY` sources:** each must still be covered by the `docker_context`
     glob. If one isn't, the build fails at that `COPY`.
   - **New `ARG`s:** pass any we need through `buildx_flags`.
3. **Re-pin the bases if wanted.** Get each image's index digest with
   `docker buildx imagetools inspect registry.access.redhat.com/<image>:latest`
   and update `oci.pull`.
4. **Rebuild and test:** `bazel build //ingestion/docpipe/src/image:image`, then
   `bazel test //ingestion/docpipe/tests/image/structural:structure_test` and
   `//ingestion/docpipe/tests/image/structural:loader_test`.
5. **Re-check the operator against the new release.** It uses docling-pipelines
   internals (`AbstractOperator`, metrics keys, `chunked_content`'s shape).
   After `bazel run //ingestion/docpipe/src/image:tarball`, run
   `bazel test //ingestion/docpipe:test.docker`: its operator tests run inside
   the image, against the operator it ships, with pinned pytest and moto
   installed into a throwaway container.

## Gotchas

- **The `FROM` match is exact text** (see step 2 above). A mismatch fails
  silently.
- **rules_buildx 0.4.0, not 0.3.0.** 0.3.0 expands a directory in `srcs` into
  its files and copies each to the context root by basename. That flattens
  `frontend/` and `src/docpipe/`.
- **Docker is required** for every `//ingestion/docpipe` target except the operators
  layer, and for the structure test. Without a reachable daemon, the action
  fails.
- **The image has no `docling-pipelines` CLI and no pip.** The Dockerfile puts
  their source on `PYTHONPATH` instead of installing the package. Check things
  inside it with `python -c` and docpipe's own modules, as the structure test
  does.
- **`DOCPIPE_ENABLE_CUSTOM_OPERATORS` does nothing in v2.1.0** (see `:image`
  above). Don't rely on it to turn custom operators off.
