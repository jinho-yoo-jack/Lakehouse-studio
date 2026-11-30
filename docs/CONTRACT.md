# Implementation contract — Lakehouse Studio v0.1

## Scope
Working local-first no-code service, not a screenshot mock. Rust API + SQLite + React canvas. Workflow CRUD, connection definitions, graph validation, deterministic execution-plan preview, real Spark Connect execution, actual bounded preview, optional Iceberg write and Trino row-count verification, persisted run history. No scheduler/CDC, multi-tenancy, secret vault, arbitrary code/SQL node, HA or production cluster deployment in this slice. Missing external engines produce actionable failed/blocked runs, never simulated success. A sample range source produces explicitly labeled Spark-generated data.

## Public JSON
All struct field names camelCase. Enum kinds/status values snake_case. Source of truth is `crates/core/src/model.rs`.
Workflow: `{id,name,description,revision,nodes,edges,settings:{sparkConnectionId,catalogConnectionId?}}`.
Node: `{id,kind,label,position:{x,y},config:{...}}`; edge `{id,source,target,targetHandle?}`. Join edges use targetHandle `left` and `right`. All other data nodes one incoming edge. Manual trigger can fan out to sources. One trigger, at least one terminal, acyclic, all nodes reachable. One Spark connection per workflow.
Connection: `{id,name,kind,endpoint,config:{string:string},secretRefs:{string:string}}`.
Kinds: spark, postgres, mysql, iceberg_rest, s3, trino. Only environment variable NAMES prefixed LH_SECRET_ in secretRefs. Never raw password/token/access-key values in config. Server validates endpoints/config/refs.

## Node configs (exact keys)
- manual_trigger: `{}`.
- sample_source: `{start:0,end:1000,partitions:4}` (start inclusive/end exclusive; bounded signed integers, positive partitions). Source is real Spark range, not a mock.
- jdbc_source: `{connectionId,table,partitionColumn?,lowerBound?,upperBound?,numPartitions?}`; identifier-only table/schema. All partition options together, numPartitions positive and bounded. Spark performs source reads; no data flowing through HTTP API.
- filter: `{column,operator,value}`; operators eq,ne,gt,gte,lt,lte,contains,is_null,is_not_null. value JSON scalar. Structured SQL escaping, no raw SQL.
- select: `{columns:[{source,alias}]}`.
- aggregate: `{groupBy:["column"],aggregations:[{column,function,alias}]}`; functions sum,count,min,max,avg, count may use `*`.
- join: `{joinType:"inner"|"left",on:[{left,right}]}`; exactly one left and one right input, compiler aliases l/r.
- iceberg_sink: `{table:"lake.namespace.table",mode:"append"|"create"|"merge",keys:["id"]}`; merge needs keys. No overwrite/delete mode. Sink requires catalogConnectionId and table catalog matching catalog config catalogName. Generated SQL/dataframe writes only.
- preview: `{limit:20}` bounded 1..100. Terminal real Spark result.
- trino_check: `{connectionId,table:"lake.namespace.table",minRows:1}`; directly follows iceberg_sink. Generates SELECT COUNT(*) only. No arbitrary SQL.

## Connection config
- spark endpoint `sc://host:15002`; config may contain `spark.*` dynamic session settings. Secret config values must be references. Don't assume static extensions can be added by Connect; require Iceberg JAR/extensions on Spark server.
- postgres/mysql endpoint full JDBC URL without credentials; config `{user,driver?}` and secretRefs `{password:"LH_SECRET_PG_PASSWORD"}`. Runtime password required unless explicitly documented passwordless fixture.
- iceberg_rest endpoint `http(s)://host:8181/catalog`; config `{catalogName:"lake",warehouse:"warehouse-name",storageConnectionId:"ceph"}`; optional secretRefs `{token:"LH_SECRET_CATALOG_TOKEN"}`.
- s3 endpoint `http(s)://rgw:port`; config `{region:"us-east-1",pathStyleAccess:"true"}`; secretRefs `{accessKeyId:"LH_SECRET_S3_ACCESS_KEY",secretAccessKey:"LH_SECRET_S3_SECRET_KEY"}`. Rust runner maps to Spark Iceberg S3FileIO config; no assumed STS vending.
- trino endpoint `http(s)://host:8080`; config `{user:"lakehouse",catalog:"lake",schema:"default"}`; optional secretRefs `{password:"LH_SECRET_TRINO_PASSWORD"}`. Basic auth only over HTTPS except explicit loopback test fixtures. Pagination must stay same origin.

## API (parent owns server)
`GET /api/health` -> `{status:"ok",version:"0.1.0"}`
`GET /api/node-types` -> array `{kind,title,description,category}` (UI may supply own metadata too).
`GET /api/workflows` -> Workflow[]; `POST /api/workflows` full Workflow -> saved Workflow 201; `GET /api/workflows/:id`; `PUT /api/workflows/:id` full Workflow with current revision -> incremented Workflow (409 stale); `DELETE /api/workflows/:id` -> 204.
`POST /api/validate` Workflow -> ValidationResult `{valid,errors:[{nodeId?,code,message}],warnings:[...]}`.
`POST /api/compile` Workflow -> ExecutionPlan; invalid -> 422 `{error:"validation_failed",details:[...]}`.
`GET /api/connections` -> Connection[]; `POST /api/connections` -> saved Connection 201; `PUT /api/connections/:id`; `DELETE /api/connections/:id` ->204. No fake health check.
`POST /api/runs` `{workflowId,revision,idempotencyKey,confirmWrites:false}` -> RunRecord 202. Uses saved immutable revision. Idempotency key must be UUID-like/nonempty bounded; repeated key+same revision returns original run; other revision 409. Write plans need confirmWrites=true. Graph invalid 422. Concurrent execution bounded.
`GET /api/runs?workflowId=...` -> RunRecord[] newest first; `GET /api/runs/:id`; `POST /api/runs/:id/cancel` -> RunRecord. Cancellation is cooperative between steps unless actual Spark interrupt is implemented; UI says cancel_requested until observed.
RunRecord: `{id,workflowId,workflowName,revision,status,createdAt,startedAt?,finishedAt?,events:[{at,nodeId,status,message,rows?,output?}],result?:{preview?:{columns:string[],rows:JSON[][]},checks:[{nodeId,rowCount,passed}]},error?}`.
Statuses queued,running,succeeded,failed,cancel_requested,cancelled,interrupted. Node statuses running,succeeded,failed,skipped. Execution history persists across restart; unfinished runs become interrupted, never automatically replay writes.
Errors JSON `{error,message?,details?}`. Requests bound in size. Default localhost, no wildcard CORS. Non-loopback requires an explicit API token. UI may offer a session-only token entry if needed; never log it.

## Compiler contract (core owner)
`validate(workflow:&Workflow, connections:&[Connection]) -> ValidationResult`.
`compile(workflow:&Workflow, connections:&[Connection]) -> Result<ExecutionPlan,Vec<ValidationIssue>>`.
`node_types() -> Vec<NodeTypeInfo>`.
Input identifiers regex `[A-Za-z_][A-Za-z0-9_]*` dot paths permitted only where defined. Internal view names derived safely from node IDs, not arbitrary SQL. Values escaped by compiler; reject unsafe config. Unknown node kinds fail. Deterministic topological order. No filesystem/network in core.

## Runner contract (runner owner)
`pub async fn execute(plan: ExecutionPlan, connections: Vec<Connection>, events: tokio::sync::mpsc::UnboundedSender<ExecutionEvent>, cancel: Arc<AtomicBool>) -> Result<ExecutionOutcome, String>`.
Use published apache-spark-connect 4.2.0 if API/dependency verification succeeds; never fabricate a successful transport. Bridge sync SDK safely off async HTTP worker. All output/error messages must redact resolved secret values. Prefer separate connector traits for tests. Missing server/secret is explicit failure; no auto-retries of writes. Release resources. Result preview bound 100 rows. Event means a stage actually ran; don't show full scans for lazy view definition. S3/Iceberg files are server-side; no large row collects.

## Acceptance and verification
- Drag/add/connect/configure/delete nodes; save/reload; server-side cycle/shape/config rejection.
- CRUD and optimistic revision conflict persist to SQLite.
- Compiler tests: branches, join ports, SQL literal escaping, unsafe identifiers, bad partition settings, missing connections, sink modes, bounded preview.
- Real Spark-generated demo range -> filter -> aggregate/preview executes through server, with observed result.
- Unreachable Spark and missing secret never succeed. Run idempotency, cancellation states, restart interruption covered.
- Frontend unit tests + production build + browser screenshots at desktop/mobile, real API calls, no console errors.
- Deployment manifests are validated/build tested where local tools permit; no production deployment claim.
- Real Ceph/RDB/Lakekeeper/Trino integration needs endpoints/credentials; if unavailable retain documented external-integration gap, not mock pass.

## Review Focus
1. Input escaping and graph edges -> core tests.
2. Secret leakage and cross-origin Trino pagination -> runner tests.
3. Repeat write on retries/restart -> server idempotency/interruption tests.
4. Unsaved draft execution / stale revision -> UI and API tests.
5. Connected UI must not imply external integration success -> browser run/error assertions.
