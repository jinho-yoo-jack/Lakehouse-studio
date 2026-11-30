# Lakehouse Studio · Web

React + TypeScript + React Flow. `../DESIGN.md` and `../docs/CONTRACT.md` are authoritative.

```sh
npm ci --include=dev
npm run dev       # 127.0.0.1:5173; /api -> 127.0.0.1:8787
npm test
npm run build
```

## UI contract

- Operational graphite/mint workspace, local sans fonts, Korean text ≥14px. No copied n8n source/assets; node-library, port wiring and inspector interaction reference: https://docs.n8n.io/workflows/components/nodes/ and https://docs.n8n.io/workflows/components/connections/.
- Greenfield branch: existing DESIGN.md tokens → semantic CSS primitives → graph/editor → inspector → connections → execution drawer.
- Desktop: navigation rail, workflow/library sidebar, canvas, inspector, bottom plan/run drawer. 768px: collapsible sidebar/inspector. 375px: step list and full-width forms. Keyboard users can connect/disconnect via inspector without dragging.
- Reusable buttons/fields/status badges/dialogs cover hover/focus/disabled/loading/empty/error. Draft and saved revision are separate. No execution/health data is fabricated.
- Main states: initial loading, API offline/retry, empty workflows, dirty draft, persisted revision, validation errors, generated plan (not execution), confirmed write, queued/running/cancel_requested/terminal run, result and error.
- Before-change performance target: CLS <0.1 on a cold 375px mobile / Fast 4G load of `/`; no baseline exists (new app). Fixed workspace slots reserve geometry. This is a budget, not a measured field or lab result.
- Parent owns browser E2E and screenshots at 1440/768/375px. Unit/component tests and production build are frontend-owner checks; screenshots, performance, and real integration are not inferred from those.

## Secrets and execution

Only `LH_SECRET_*` environment variable names belong in connection secret-reference fields. Values stay on the API host. Connections are definitions, not a health claim. Optional API bearer token is in memory only and is cleared on refresh. An unsuccessful request never substitutes a sample response. The Spark range node is explicitly a real Spark-generated source, not an offline simulator.

Run requires the unchanged saved revision, then compilation. A write plan opens a confirmation dialog. Run submission uses an idempotency key retained on ambiguous network errors; explicit retry cannot silently create a duplicate run. Cancellation stays `cancel_requested` until the server reports a terminal state.

## Module responsibilities

- `api.ts`: typed HTTP adapter, `/api` routing, bounded requests, errors and in-memory token. No fallback datasets.
- `hooks/useWorkspace.ts`: workflow/connection CRUD, draft versus saved snapshots, optimistic revision conflicts, validation/compilation invalidation, leave-page warning.
- `hooks/useRuns.ts`: saved-revision guard, compile-before-run, write confirmation, idempotency-key lifetime, actual history/polling and cooperative cancellation.
- `domain.ts`: pure graph edits, cycle prevention, join-port replacement, saved-revision guard and node factory. Server validation remains authoritative.
- `catalog.ts`: builtin icons and safe editable defaults. `Palette.tsx` reads the server `/api/node-types` registry; it does not manufacture available engines.
- `Canvas.tsx`: React Flow adapter, drag/drop, ports, movement/deletion and accessible step-list alternative. Loaded as a separate chunk.
- `Inspector.tsx` / `NodeFields.tsx`: keyboard connection editing, workflow Spark/catalog selection and structured builtin forms; no arbitrary SQL/code editor.
- `ConnectionForm.tsx` / `ConnectionsManager.tsx`: reference-only credentials and connection-definition lifecycle.
- `ExecutionDrawer.tsx` / `RunDetail.tsx`: actual run records, results/errors and generic compiled operation inspection. Source/Sink `strategy` identifiers and config are displayed without a switch over execution operation kinds.
- `App.tsx`: composes feature modules and owns navigation/panel/dialog state only.

## Toolchain notes

The host may inherit `NODE_ENV=production`; install with `--include=dev`. Test/dev scripts explicitly select their environment. React Flow 13 uses `forceColorMode` (not v12 `colorMode`) and changeset-based handlers; prefer its installed types rather than older examples. Native dialogs handle focus/escape; tests mock only network/browser boundaries.