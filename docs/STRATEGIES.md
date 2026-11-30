# Source / Sink Strategy contract

This supersedes any concrete `Range`, `JdbcRead`, or `IcebergWrite` operation described in the original implementation contract. Required by the user's architecture correction. Root `아키텍처.md` is the design record.

## Shared serializable operation

- `Operation::Source { strategy: String, view: String, config: serde_json::Value }`
- `Operation::Sink { strategy: String, source_view: String, config: serde_json::Value }`

JSON keys remain camelCase; kind is `source` or `sink`. `config` keeps the same node config shape defined in CONTRACT.md. Initial IDs: `sample_source`, `jdbc_source`, `iceberg_sink`. Existing workflow node kinds remain compatible; only the generated execution-plan representation changes. No persisted plans existed before this correction.

## Compile-time definitions (`crates/core`, core owner)

- Separate object-safe `SourceDefinition` and `SinkDefinition` interfaces expose connector node metadata, config validation, and operation compilation.
- A registry provides lookup by strategy ID, rejects duplicate registration, and returns a clear issue for unknown IDs.
- Built-in range/JDBC and Iceberg definitions own their connector-specific configuration rules. The generic validator/compiler asks the registry; it must not branch on those connector names.
- Keep convenience `validate`, `compile`, `node_types` using the default composition root. Expose injectable-registry equivalents for new implementations and tests.
- Source graph rule: incoming trigger, output relation. Sink graph rule: incoming relation, terminal write. Trino verification can follow any sink where it has explicit verification config; do not bind the generic graph to Iceberg by name.
- Transformation nodes (filter/select/aggregate/join), preview and verification are not ingestion/storage strategies. Their separate graph/compiler responsibilities remain.

## Runtime strategies (`crates/runner`, runner owner)

- Separate object-safe `SourceStrategy` (`read`) and `SinkStrategy` (`write`) interfaces, with `Send + Sync` where shared.
- Runtime registry resolves IDs. Execution orchestration knows only Source/Sink contracts, generic node lifecycle and cancellation. No `if strategy == jdbc_source` / concrete-name switch inside the execution loop.
- Built-in strategies implement range acquisition, JDBC acquisition and Iceberg persistence. Concrete Spark API calls stay in these implementations/adapters.
- Default strategies are wired in a composition root. Expose injected registry execution for extensions/testing while preserving public `execute(...)` convenience signature.
- Keep secret resolution, output redaction and execution telemetry as shared services, not copied into each strategy.
- Validation of a persisted/generated plan happens before external effects. A missing strategy is an error, not a skip/success.
- Registry/schema interface is Rust in-process extensibility at this stage; this is not binary dynamic loading or an arbitrary code upload feature.

## Required contract tests

1. An additional test SourceDefinition + SourceStrategy can be registered and dispatched without editing compiler/executor.
2. An additional sink implementation can be registered independently of a source.
3. Unknown and duplicate strategy IDs fail explicitly.
4. Built-in strategy errors/cancellation propagate consistently; no fabricated success.
5. Public workflow JSON and real range -> filter -> preview behavior are preserved.

## SOLID ownership

Core owns definition interfaces used during validation/compilation; runner owns execution interfaces used during materialization. The two registries use the same stable IDs but deliberately separate pure planning from I/O. Server's composition root wires them. This avoids making pure core depend on Spark SDK, network clients or environment variables.
