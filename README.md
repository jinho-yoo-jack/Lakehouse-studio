# Lakehouse Studio

**Build visual data pipelines. Keep distributed execution in Spark.**

[한국어](README.ko.md) · [Architecture](아키텍처.md) · [Contributing](CONTRIBUTING.md) · [Security](SECURITY.md)

[![License: Apache 2.0](https://img.shields.io/badge/license-Apache%202.0-blue.svg)](LICENSE)

Lakehouse Studio is an experimental, local-first visual workflow builder for a lakehouse. A Rust control plane validates and compiles workflows; Apache Spark performs the data processing. Source and sink strategies provide extension points for new connectors without adding connector-specific branches to the compiler or execution loop.

> **Status: experimental / v0.1.** The real Spark sample, HTTP API, form-based editor, persistence, and container runtime have been exercised locally. Full PostgreSQL/MySQL → Iceberg on Ceph RGW → Trino integration and production Kubernetes operation are **not yet verified**. See [verification scope](docs/VERIFICATION.md) before using it with valuable data. The UI is currently Korean-first.

![Workflow editor and generated execution plan](docs/images/workflow-editor.png)

## Why Lakehouse Studio?

- **Visual authoring:** add nodes, configure them with forms, and connect inputs on a canvas or through input selectors. A step-list view is available on narrow screens.
- **A real execution boundary:** Rust manages definitions and execution requests; Spark handles partitioning, joins, aggregation, and storage operations. The web/API process does not collect entire source datasets.
- **Extensible connectors:** separate `SourceDefinition` / `SinkDefinition` planning contracts and `SourceStrategy` / `SinkStrategy` runtime contracts.
- **Explicit execution semantics:** saved revisions, optimistic conflicts, write confirmation, request idempotency, durable execution history, and cooperative cancellation.
- **No simulated success:** previews come from real Spark queries. Saving a connection does not imply connectivity; validation and compilation do not imply execution.

This is an independent implementation inspired by n8n's node-editor interaction model. It does not include n8n source code, assets, or branding and is not affiliated with n8n.

## Capabilities

| Area | Included | Verification boundary |
|---|---|---|
| Sources | Spark-generated range; PostgreSQL/MySQL via Spark JDBC | Real range exercised; JDBC requires your database and server-side drivers |
| Transforms | Structured filter, column selection/aliasing, group aggregation, inner/left join | Compiler tests, real sample filter/aggregation, and real inner/left key-join previews |
| Sinks | Iceberg create, append, merge | Protocol/configuration tests; full catalog/storage integration pending |
| Outputs | Bounded preview; Trino `COUNT(*)` check | Real Spark preview; Trino HTTP protocol tests use labeled local fixtures |
| Persistence | SQLite workflows, connection references, runs/events | Durability, revision conflicts, duplicate requests, restart interruption tested |
| Deployment | Native process, Dockerfile, Compose, Kubernetes manifests | Container build/runtime tested; Kubernetes schema validated, not deployed |

### Architecture at a glance

```mermaid
flowchart LR
    UI[React workflow editor] --> API[Rust API / application service]
    API --> DB[(SQLite repositories)]
    API --> PLAN[Pure DAG validator / compiler]
    PLAN --> DEF[Source / Sink definition registry]
    API --> EXEC[RunExecutor port]
    EXEC --> RUN[Runtime strategy registry]
    RUN --> SPARK[Spark Connect driver / executors]
    RUN --> TRINO[Trino count verification]
    SPARK --> RDB[(PostgreSQL / MySQL)]
    SPARK --> CAT[Iceberg REST catalog]
    SPARK --> S3[(Ceph RGW / S3)]
    TRINO --> CAT
    TRINO --> S3
```

The runtime strategy interfaces are currently Spark relation/command-oriented. Replacing the execution engine requires a separate executor adapter; this is not automatic support for every engine or storage backend. See [the architecture](아키텍처.md) and [strategy contract](docs/STRATEGIES.md).

## Quick start with Docker Compose

### Prerequisites

- Docker with Compose v2, with enough resources for a local Spark process.
- Free local ports `8787`, `15002`, and `14040`.
- The included Spark fixture is `local[2]`, limited to 2 CPUs and 3 GiB. It is a development sample, not a distributed-cluster deployment.

```sh
git clone https://github.com/jinho-yoo-jack/Lakehouse-studio.git
cd Lakehouse-studio
cp .env.example .env
```

Edit `.env` and set `LAKEHOUSE_API_TOKEN` to a private token of **at least 24 characters**. The template intentionally contains no usable credentials. Do not commit `.env` or share real tokens in issues.

```sh
docker compose up --build -d
```

Open **http://127.0.0.1:8787** and enter your token using **API 인증**. The browser keeps it in memory only; refresh requires re-entry. Spark may still be starting when the web application becomes available; inspect `docker compose logs spark` if the sample reports an unavailable endpoint.

### Run the sample

1. Select **Spark 샘플 · 필터와 집계**.
2. Use **검증** to validate the graph or **계획 보기** to inspect the generated plan.
3. Click **실행** to run the saved revision.
4. Open the execution panel. The observed sample result is:

| record_count | id_sum |
|---:|---:|
| 500 | 374750 |

Spark generates IDs `0..999`, keeps `id >= 500`, and computes a count and sum. This is generated sample data, not a successful read from a production database.

![Actual Spark preview in the execution panel](docs/images/execution-result.png)

### Stop without deleting data

```sh
docker compose down
```

Workflow definitions and history remain in the `studio-state` named volume. **Do not add `-v` unless you intend to delete that state.** Native and Compose modes use the same host ports; do not start both at once.

## Native development

The implementation has been built with Rust 1.99, Node.js 26, and Spark 4.2.0. These are tested toolchains, not a claim that every older version is supported.

Install Protobuf tooling first:

- macOS: `brew install protobuf`
- Debian/Ubuntu build environments: `protobuf-compiler`, `libprotobuf-dev`, `pkg-config`, and a C build toolchain. The standard `google/protobuf/*.proto` headers are required, not only the `protoc` executable.

From the repository root:

```sh
# Start only the sample Spark service; do not duplicate an existing listener.
docker compose up -d spark

cd web
npm ci --include=dev
npm run build
cd ..

cargo run --locked -p lakehouse-server
```

The API and built UI are served at **http://127.0.0.1:8787**. Native mode defaults to loopback and does not automatically load `.env`; export needed environment variables explicitly. Local state is stored in `.state/lakehouse.db`.

For frontend hot reload, keep the API running and execute `npm run dev` in `web/`. Vite proxies `/api` to port 8787.

<details>
<summary>Mobile node editor</summary>

<img src="docs/images/mobile-editor.png" width="320" alt="Mobile step-list source configuration with Korean labels">

</details>

## Connect a real lakehouse

The **주문 데이터 → Iceberg** workflow is a configuration example. Before running it:

1. Install JDBC drivers and Iceberg runtime/S3FileIO dependencies compatible with your Spark/Scala version on the **Spark server**. Configure required static Iceberg extensions when that server starts.
2. Prepare an Iceberg REST catalog, warehouse, and namespace. The application does not create a Ceph cluster or automatically create namespaces.
3. Configure Spark, PostgreSQL/MySQL, REST catalog, S3, and Trino connections in the UI. JDBC URLs must not embed credentials or query parameters.
4. Match the catalog name, warehouse, S3 endpoint, region, and path-style settings. Connect Spark and Trino to the same underlying tables/catalog configuration.
5. Save only `LH_SECRET_*` **environment-variable names** in connection secret references. Supply their values to the API process, not to the workflow JSON.
6. Test create/append/merge and row-count checks against disposable tables first. Confirm every write explicitly.

The default Spark image is for the range sample; it does **not** establish a complete JDBC/Iceberg/Ceph installation. See [runner configuration and semantics](crates/runner/README.md) and the [connection/API contract](docs/CONTRACT.md).

## Configuration

| Variable | Default / purpose |
|---|---|
| `LAKEHOUSE_BIND` | `127.0.0.1:8787`; non-loopback requires an API token |
| `LAKEHOUSE_API_TOKEN` | Bearer token; at least 24 characters for non-loopback binding |
| `LAKEHOUSE_DATA_DIR` | `.state`; SQLite directory |
| `LAKEHOUSE_WEB_DIR` | `web/dist`; compiled frontend |
| `LAKEHOUSE_SEED` | `true`; create examples only on first initialization |
| `LAKEHOUSE_SPARK_ENDPOINT` | `sc://127.0.0.1:15002`; used only when seeding |
| `LAKEHOUSE_MAX_PARALLEL` | `2`; range 1..16; excess execution requests are rejected |
| `LH_SECRET_*` | Only explicitly referenced variables are resolved |

Changing the seed endpoint does not overwrite an existing saved connection. Edit it in the UI instead. Compose uses container-specific paths and `sc://spark:15002`; see [compose.yaml](compose.yaml).

## Kubernetes

[deploy/kubernetes.yaml](deploy/kubernetes.yaml) provides a Namespace, PVC, single-replica Deployment, and ClusterIP Service. Before deployment, prepare a registry image, a suitable StorageClass/PVC, and the `lakehouse-studio-secrets` Secret containing the API token and required `LH_SECRET_*` variables.

The deployment uses `Recreate` because the current persistence model is single-instance SQLite. Spark, Ceph, the catalog, and Trino are separate services. The manifest has been schema-validated, **not applied to an operational cluster**. Add your TLS, network-policy, authorization, backup, and recovery controls before considering production use.

## Tests and verification

```sh
cargo fmt --all --check
cargo test --workspace --locked
cargo clippy --workspace --all-targets --locked -- -D warnings

cd web
npm test
npm run build
cd ..
```

With the separately managed sample Spark running on loopback port 15002:

```sh
cargo test -p lakehouse-runner --test spark_smoke \
  -- --ignored --nocapture
```

With the native API, default examples, and Spark running, the API smoke checks real results and failure paths:

```sh
python3 scripts/smoke-api.py --output .local/api-smoke.json
```

Run the API smoke only against the token-free loopback development service. It creates and removes its own failure-test definitions and does not write to RDB/S3. See [verification scope and known gaps](docs/VERIFICATION.md); a successful unit test is not evidence of external-system compatibility.

## Project layout

```text
crates/core/       Pure model, DAG rules, connector definitions, compiler
crates/runner/     Runtime strategies, Spark/Trino transports, secret handling
crates/server/     Axum API, application service, ports, SQLite adapters
web/              React / TypeScript editor, forms, API state, run views
examples/         Sample workflows and credential-reference-only connections
deploy/           Kubernetes manifest
scripts/          Reproducible local API smoke
```

## Safety and current limitations

- Experimental single-user/local-first software: no multi-tenant RBAC, HA, scheduler, CDC collector, arbitrary SQL/shell nodes, or uploaded binary plugins.
- Spark Connect currently uses `sc://host:port` without TLS/bearer negotiation in this adapter. Keep it behind a protected network boundary.
- Request idempotency is **not** end-to-end exactly-once delivery. Ambiguous writes are never automatically retried.
- Cancellation is cooperative between stages. It does not immediately interrupt an in-flight Spark operation or roll back completed writes.
- Restarted unfinished runs become `interrupted` and are not automatically replayed.
- Source/view registration can be lazy; it is not reported as a completed full scan.
- Form-based browser journeys and representative native Chromium node-drag, port-connect, and selected-node keyboard-Delete input were exercised, including saved API readback. This is not full cross-browser or accessibility coverage.

## Troubleshooting

| Symptom | Check |
|---|---|
| Studio exits when started in Docker | Set an API token of at least 24 characters in `.env` |
| API returns 401 | Enter the configured token through **API 인증**; it is not persisted across refresh |
| Spark is unreachable | Wait for initialization, inspect Spark logs, and check the saved endpoint |
| `protoc` / `google/protobuf/any.proto` build error | Install both compiler and standard Protobuf headers |
| Vite is missing | Install development dependencies with `npm ci --include=dev` |
| Iceberg/JDBC class is missing | Install compatible server-side JARs/extensions; the default fixture only covers the sample |
| A write timed out | Check the remote table/commit state before deciding to rerun; do not assume rollback |

## Contributing and support

Bug reports, documentation improvements, connector implementations, and reproducible integration tests are welcome. Read [CONTRIBUTING.md](CONTRIBUTING.md) before changing execution semantics. Report non-sensitive bugs through [GitHub Issues](https://github.com/jinho-yoo-jack/Lakehouse-studio/issues); follow [SECURITY.md](SECURITY.md) for sensitive findings.

## License

[Apache License 2.0](LICENSE), matching the Rust workspace's license declaration. Dependencies and external engines retain their own licenses and trademarks.
