# Verification scope

This document describes checks observed during local development of v0.1 and how to reproduce them. It is not a production-readiness certificate. Raw local logs, absolute machine paths, execution IDs, and agent handoff notes are excluded from version control; selected UI captures are included under [images/](images/).

## Observed local checks

| Check | Command / method | Observed boundary |
|---|---|---|
| Rust formatting | `cargo fmt --all --check` | Workspace formatting |
| Rust tests | `cargo test --workspace --locked` | Compiler, strategy contracts, repositories, application lifecycle, HTTP/security rules; real Spark test is separately ignored by default |
| Rust lint | `cargo clippy --workspace --all-targets --locked -- -D warnings` | Warnings treated as errors |
| Frontend tests | `npm test` in `web/` | Components, forms, state, API, and draft/run behavior |
| Typecheck / web build | `npm run build` in `web/` | TypeScript and production bundle |
| Real Spark | `cargo test -p lakehouse-runner --test spark_smoke -- --ignored --nocapture` | Real range/filter/aggregation/preview and compiler-generated inner/left joins against loopback Spark |
| Real HTTP application | `python3 scripts/smoke-api.py --output .local/api-smoke.json` | Sample output, request idempotency, result readback, graph rejection, write confirmation, unreachable-engine failure |
| Image build | `docker build -t lakehouse-studio:0.1.0 .` | Linux release binary plus built frontend |
| Container runtime | Local non-root/read-only test container; HTTP requests and exact run-ID readback | Static UI/health, token rejection, actual Spark result; not a production deployment |
| Compose | `docker compose config --quiet` | Configuration validation, not a claim that a whole production stack was deployed |
| Kubernetes | `docker run --rm -v "$PWD/deploy:/manifests:ro" ghcr.io/yannh/kubeconform:v0.7.0 -strict -summary /manifests/kubernetes.yaml` | Namespace/PVC/Deployment/Service schema validation; no cluster access |

Use a separately managed Spark fixture at `sc://127.0.0.1:15002`. The API smoke needs the token-free loopback development server and seeded examples. It creates/removes only its own test definitions and performs no RDB/S3 writes.

## Actual sample result

The observed native API, browser, and container runs produced:

| record_count | id_sum |
|---:|---:|
| 500 | 374750 |

The input is Spark-generated IDs `0..999`, filtered to `id >= 500`. These results do not establish production database access or Ceph/Iceberg compatibility.

## Browser observations

The served application was inspected at widths 1440, 768, and 375 pixels. Checks included:

- Creating a workflow through the UI, adding source/preview nodes, connecting inputs through form controls, saving, reloading, and running.
- Viewing generated plans without treating them as execution evidence.
- Displaying real success results and an actual unreachable-Spark error.
- Disabling execution for an unsaved edit and restoring the original value without saving.
- Mobile step-list/form access, 14px Korean labels, and unbroken Korean status text.
- No document-level horizontal overflow or collected application JavaScript errors in the recorded representative states.

Selected captures:

- [Desktop editor and plan](images/workflow-editor.png)
- [Execution result](images/execution-result.png)
- [Mobile source form](images/mobile-editor.png)

The initial fit-to-all view made node labels too small; the initial viewport now keeps scale 1. A mobile status wrap was also corrected. These are representative rendered observations, not full browser/locale/device coverage.

Native CDP mouse input now exercises node movement and source-to-preview port connection, followed by keyboard Delete of a selected node. Saving through the UI and exact API readback confirmed the moved position, removed node, and new edge; the disposable workflow was deleted and its absence read back. The earlier harness timeout was not a pass. Follow-up testing exposed an actual CSS collision: a decorative `source` icon class was measured as a React Flow handle, producing a null handle position and a render crash. Namespaced `node-tone-*` classes and a real Canvas DOM regression fixed it; the successful pointer journey collected no page errors. DOM checks at widths 1440, 768, and 375 found no document-level horizontal overflow. These are bounded Chromium observations, not full browser coverage, WCAG, assistive-technology, Lighthouse, field-performance, or an independent design audit.

## Environment issues and reproducibility

- Some local npm environments omit dev dependencies. Use `npm ci --include=dev` for testing/building.
- Debian images need `libprotobuf-dev` as well as `protobuf-compiler`; otherwise standard files such as `google/protobuf/any.proto` can be missing.
- The current bundler emits a `use no memo` directive warning from `react-compiler-runtime`. The recorded typecheck, build, and browser paths passed; the warning has not been suppressed.
- The Spark facade, core, and proto packages are pinned together to 4.2.0. See the [runner notes](../crates/runner/README.md) for transport and retry decisions.

## Remaining integration boundaries

- Real PostgreSQL/MySQL → Spark → Iceberg REST catalog → Ceph RGW → Trino end-to-end behavior needs disposable infrastructure, compatible JARs/extensions, namespaces, and credentials.
- `local[2]` is not evidence of multi-executor Kubernetes processing, large shuffles, load behavior, or failure recovery.
- Kubernetes schemas do not prove Secret/PVC provisioning, networking, deployment health, or backup recovery.
- Protocol/config generation tests and labeled HTTP fixtures are not actual Trino/catalog/storage integration tests.
- Cancellation is cooperative; ambiguous writes must be inspected remotely before rerunning.

For the design and extension contract, read [the architecture](../아키텍처.md) and [STRATEGIES.md](STRATEGIES.md). Check a particular GitHub Actions run directly before claiming CI success; local checks do not establish remote CI status.
