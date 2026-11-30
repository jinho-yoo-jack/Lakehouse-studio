# Lakehouse Studio

Standalone project; do not modify sibling projects. User authorized building a no-code RDB -> Spark -> Iceberg/Ceph -> Trino workflow service inspired by n8n interaction patterns. Original implementation only; no copied n8n code/assets.

## Ownership and verification
- `crates/core`: workflow model, validation and compilation (Rust).
- `crates/runner`: actual Spark Connect and Trino adapters (Rust).
- `crates/server`: HTTP API, SQLite persistence, run management (Rust).
- `web`: React/TypeScript canvas and forms.
- Read `docs/CONTRACT.md` and `DESIGN.md` before implementation.
- New behavior uses meaningful RED -> GREEN tests. Run cargo fmt, cargo test and frontend build/tests. Edits to existing files use V4A patches.
- Never fabricate execution success, rows, connection state, metrics, or upstream integration evidence. Preview is an actual Spark query, not a local simulation.
- Secrets are environment references prefixed `LH_SECRET_`, never persisted or returned. Mask resolved secrets in errors. No shell execution from a workflow or unrestricted SQL/code nodes.
- Local service defaults to loopback. Do not contact production systems or invoke kubectl against an existing cluster without user authorization.
- No commits or pushes unless explicitly asked. Docker/local test fixtures are allowed; external deployments are not.
