# Contributing to Lakehouse Studio

Lakehouse Studio is experimental. Small, testable changes with explicit behavior and safety boundaries are easier to review than broad rewrites.

## Before you start

- Read [README.md](README.md), the [architecture](아키텍처.md), and the [strategy contract](docs/STRATEGIES.md).
- Search existing [issues](https://github.com/jinho-yoo-jack/Lakehouse-studio/issues) before opening a new one.
- Discuss breaking API/storage changes, a new execution engine, and significant dependencies before implementing them.
- Use disposable local test data. Do not point automated tests at production systems.

## Development setup

Use the native-development instructions in the README. Install frontend dependencies with `npm ci --include=dev`; Protobuf compiler and standard headers are needed for Rust builds. The application defaults to loopback. Never check in `.env`, database files, access tokens, or cloud credentials.

## Design rules

- Keep `core` pure: no network, database, filesystem, or environment-variable access.
- Separate connector planning/validation from runtime I/O. Extend Source/Sink registries rather than adding connector-name branches to orchestration.
- Keep concrete implementation wiring in composition roots. Application services depend on narrow ports.
- Preserve failure, write-confirmation, idempotency, and cancellation semantics. Do not turn unavailable engines into simulated success.
- Label synthetic fixtures and distinguish protocol tests from actual external integration tests.
- Use a failing regression test for changed behavior; retain characterization coverage for refactors.

Adding a connector requires a definition, a runtime strategy, registration with the same stable ID, contract tests, and an appropriate UI form if it is exposed in the editor. Registration alone does not automatically generate a form or establish upstream compatibility.

## Required local checks

Run from the repository root:

```sh
cargo fmt --all --check
cargo test --workspace --locked
cargo clippy --workspace --all-targets --locked -- -D warnings
```

Then from `web/`:

```sh
npm ci --include=dev
npm test
npm run build
```

For execution changes, also run the real Spark smoke against the isolated local fixture. For UI changes, inspect the served app at desktop/tablet/mobile sizes, verify the affected interactions, and include screenshots. State any checks you could not run rather than marking them passed.

## Pull requests

1. Fork the repository and create a focused branch.
2. Keep changes scoped; avoid unrelated refactors or generated build output.
3. Include a regression test or a clear explanation for documentation-only changes.
4. Describe the behavior, commands executed, results, risks, and external integrations not tested.
5. Update architecture or user documentation when the contract changes.

Use concise commit messages such as `feat: add a source strategy`, `fix: reject an invalid join`, or `docs: clarify local setup`. Keep credentials and private operational details out of screenshots and issue reports.

Unless explicitly stated otherwise, contributions are submitted under the project's [Apache-2.0 license](LICENSE). See [SECURITY.md](SECURITY.md) before reporting a sensitive issue publicly.
