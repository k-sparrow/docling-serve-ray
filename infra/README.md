# infra: what the projects share

`infra/` runs the one service the projects genuinely share, an S3 store ([RustFS](https://github.com/rustfs/rustfs), Apache-2.0): parsing and orchestration write documents and results to it, and ingestion reads orchestration's chunks from it. Everything else stateful is private to the project that uses it: parsing's Redis, orchestration's Postgres (Temporal) and ingestion's Postgres (Prefect, docpipe). None of them holds data another project reads, so none of them is here.

This file is the contract between infra and the projects that use it. A project reaches the S3 store only through the endpoint, user and buckets below, never through another project's services.

## Bring-up order

```bash
docker compose -f infra/docker-compose.yml up -d
docker compose -f parsing/docker-compose.yml up -d
docker compose -f orchestration/docker-compose.yml up -d        # after parsing: joins parsing-api
docker compose -f ingestion/docpipe/docker-compose.yml up -d    # needs only infra
```

Shut down in reverse. Compose has no `depends_on` across projects; instead, a project started before the one that owns its networks fails at once with `network ... declared as external, but could not be found`. `bazel run //:stack -- up orchestration` (or `ingestion`) runs this order for you, waiting for each project to be ready before the next, and `down --all` reverses it.

## S3

| | |
|---|---|
| Endpoint, from a container | `s3:9000` (`http://s3:9000`), on the project's infra network; path-style addressing |
| Endpoint, from the host | `http://localhost:${S3_HOST_PORT:-9000}`, console on `${S3_CONSOLE_HOST_PORT:-9001}`, both bound to `127.0.0.1` |
| Root user | `${S3_ROOT_USER:-s3admin}`; used only by infra's `s3-iam` |
| Server | RustFS 1.0.7, single node; its image also carries `rc`, the CLI the one-shots use |

The host ports are for host-side tools only (the test suites, the orchestration starter, the console). Containers never use them.

RustFS replaced MinIO, whose server, Kubernetes operator and `mc` CLI are archived upstream and no longer get fixes. The contract names the role (`s3`, `S3_*`), not the product, so the next swap doesn't rename it again.

### Users and buckets

`s3-iam` creates one user per project; the access key is the project's name. Each project owns the buckets named `<project>-*`: its user can do anything on them, creating them included, and nothing else, except the grants listed. Each project creates its own buckets in its own `s3-init` one-shot, with its own key.

| Project (access key) | Secret (dev default) | Owns | Also allowed |
|---|---|---|---|
| `parsing` | `${PARSING_S3_SECRET_KEY:-parsing-dev-secret}` | `parsing-input`, `parsing-output` | — |
| `orchestration` | `${ORCHESTRATION_S3_SECRET_KEY:-orchestration-dev-secret}` | `orchestration-input`, `orchestration-output` | — |
| `ingestion` | `${INGESTION_S3_SECRET_KEY:-ingestion-dev-secret}` | none yet (`ingestion-*`) | read `orchestration-output/temporal/*`; list it only under that prefix |

- docling-serve holds no S3 keys. Its Ray workers use the key each request carries, so a conversion submitted by orchestration reads and writes orchestration's buckets, and one submitted by the facade reads and writes parsing's.
- Set each secret in the environment of both `infra` and the project that uses it; outside local development, override all of them and the root user.
- The policies are plain AWS IAM JSON (in [docker-compose.yml](docker-compose.yml)), so they carry over to any S3 store that takes IAM policies.
- Enforced by `//infra/tests/integration:test_s3_policies` (Docker).

## Networks

| Network | Owner | Members |
|---|---|---|
| `${INFRA_NETWORK_PREFIX:-infra}-parsing` | infra | `s3` + parsing's `ray-worker`, `facade`, `s3-init` |
| `${INFRA_NETWORK_PREFIX:-infra}-orchestration` | infra | `s3` + orchestration's `worker`, `s3-init` |
| `${INFRA_NETWORK_PREFIX:-infra}-ingestion` | infra | `s3` + ingestion's `docpipe-api`, `docpipe-worker` |
| `${PARSING_API_NETWORK:-parsing-api}` | parsing | `docling-serve`, `ray-worker` + orchestration's `worker`, `callback-relay` |

- All four are `internal`: no route out. Each project's own default network carries its internet traffic and published ports.
- A project joins only its own infra network, so it can't resolve another project's services; `s3`, on all three, only accepts connections.
- `parsing-api` is parsing's API, not infra: orchestration's worker calls `docling-serve:5001` on it, and parsing's `ray-worker` (which runs the conversions) calls orchestration's `callback-relay:8080` back on it.
- Every database stays on its own project's default network.
- The test suites set `INFRA_NETWORK_PREFIX` and `PARSING_API_NETWORK` per suite, so they never collide with a running dev stack.
- Enforced by `//infra/tests/compose:topology_test` (static, in `bazel test //...`): a new cross-project connection is an edit to its table, on purpose.

## Moving off this compose file

Every project reads its connection settings from its environment (`FACADE_S3_*`, `ORCH_S3_*`, the `AWS_*` docpipe gets, and each database's own variables), so pointing a project at a managed service is a configuration change:

- **S3:** any S3-compatible store with the same buckets and a per-project identity scoped the same way.
- **Databases:** a project's database can move to a server shared with others, with a database and a role per project, without the projects noticing.
- **Kubernetes:** a namespace per project. Kubernetes networking is flat by default, so the network table above becomes a default-deny NetworkPolicy per namespace plus allow rules matching it. Postgres becomes a CloudNativePG cluster per namespace, or a shared managed server. The S3 store becomes a distributed (erasure-coded, multi-pod) RustFS from its Helm chart or operator, or a managed S3, behind a Service named `s3`.
