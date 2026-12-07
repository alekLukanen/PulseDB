# PulseDB Architecture (v1)

This document is the source of truth for PulseDB v1. Issues and PRs must follow it. If an
implementation needs to deviate, update this document in the same PR and explain why.

Origin: the "Ideas" section of ChapterhouseDB's `DEV_NOTES.md`, without the WASM idea. Design
agreed with alekLukanen on 2026-12-05.

---

## 1. Overview

PulseDB is a **streaming-first** database. Users:

1. write Rust functions and run them in their own worker processes;
2. **deploy** those functions into the cluster as named streams;
3. process the streams with SQL into **tables**;
4. send records back **into** deployments with SQL `INSERT`, either one-shot or as long-lived
   streaming inserts.

Example:

```sql
deploy read_from_my_special_api(1000, '1 minute') as special_api_stream;

create table filtered_api_stream as (
  select id, lower(message) as lower_message, created_ts
  from batch(deploy.special_api_stream, 10_000, '5 seconds')
  where created_ts > now() - interval '5 minutes'
);

insert into deploy.notifier select id, lower_message from filtered_api_stream
  where filtered_api_stream.__commit_ts > query_start_ts();

drop deploy special_api_stream;
```

The query engine is deliberately minimal in v1: one source per query, with filter, projection and
limit. See [§13](#13-not-in-v1-later) for what comes later.

---

## 2. Processes

```
           +-------------+    ExecuteSql (gRPC)    +-----------------------------------+
           | pulse_cli / |------------------------>|            PulseDB node           |
           | pulse_client|<------------------------|  sql | catalog | scheduler        |
           +-------------+     Arrow results       |  exchange | storage (Parquet)     |
                                                   +-----------------------------------+
                                                     ^  WorkerSession (control, bidi)
                                                     |  PublishBatches (task -> exchange)
                                                     v  SubscribeInput (inserts -> task)
                                    +----------------+   +----------------+
                                    | pulse_worker A |   | pulse_worker B |  ... user binaries
                                    +----------------+   +----------------+
```

- **PulseDB node** (`src/bin/main.rs`, exactly one in v1). It is the coordinator, catalog,
  scheduler and exchange host, it stores the tables, and it runs **all SQL**. It never runs user
  code.
- **pulse_worker.** A user-built binary that links the `pulse` crate, registers its
  `TaskFunction`s and connects to the node. It runs only user tasks.
- **Clients.** The `pulse_client` library and the `pulse_cli` binary, which runs a `--sql-file`
  or a REPL.

---

## 3. Conventions

- Rust edition 2021, `thiserror` error enums, `tracing`, tokio with `CancellationToken` for
  shutdown, clap with `--config-file`, and JSON config files. These follow the existing PulseDB
  code.
- Patterns borrowed from Javelin: sibling `test_<module>.rs` files registered with
  `#[cfg(test)] mod`, a shared `TestContext` (temp dir removed on drop) in
  `src/pkg/test_utils.rs`, and getter-style config access where useful.
- ChapterhouseDB code (Arrow `compute_value`, filter/projection, Parquet + opendal,
  `read_files`) is **copied and adapted**. PulseDB never depends on ChapterhouseDB as a crate.
- Every change ships with tests. See [§12](#12-testing).

---

## 4. Data model

### 4.1 Functions
A function is identified by `name` and has a **signature**:
- `arg_types: Vec<ArgType>`, where `ArgType` is one of `Int64`, `Float64`, `Utf8`, `Bool`,
  `Timestamp`, `Interval`;
- `output_schema: Option<SchemaRef>`. `None` means the function emits nothing, and the deployment
  cannot be read from;
- `input_schema: Option<SchemaRef>`. `None` means `INSERT` into it is rejected.

All workers registering a name must use an identical signature (see [§6.2](#62-registration)).

### 4.2 Deployments and tasks
- A **deployment** has a unique `name`, a function, and one or more **tasks**. In SQL it is
  referred to as `deploy.<name>`.
- Each task has a UUID `task_id`, its own args (`Vec<ScalarValue>`), a state, and the worker it
  is assigned to, if any.
- All tasks of a deployment publish to the deployment's **one exchange**. They share the
  deployment's lifetime: dropping the deployment stops all of them.
- Task states:

  ```
  Pending --placed--> Running --returns Ok--> Finished
     ^                   |
     |                   +--error/panic--> Failed --backoff elapsed--> Pending
     +---worker lost-----+
  any state --drop deploy--> Stopped (removed)
  ```

  A `Finished` task is not restarted. The deployment stays up until dropped, even when all of its
  tasks have finished.

### 4.3 Tables
- A table has a `name`, an Arrow schema, a `streaming` flag, and an ordered list of
  **commits**.
- A **commit** is one Parquet file plus metadata:
  - `commit_seq: u64`, which increases by 1 per table, starting at 1;
  - `commit_ts: Timestamp`, which never decreases: `max(previous commit_ts, now)`;
  - the file path and row count.
- A commit is visible only after the catalog records it, so a file without a catalog entry is
  never read.
- Every table exposes two **hidden virtual columns**, `__commit_seq` and `__commit_ts`, filled in
  from commit metadata at read time. They are not stored in Parquet and are excluded from
  `select *`, but can be selected and filtered explicitly.
- Tables created by `create table ... as` are **streaming tables** (`streaming = true`). Every
  table in v1 is a streaming table.

### 4.4 Streaming queries
A **streaming query** is a persisted, long-running SQL statement. It has:
- `id`, a short generated id shown in `show queries`;
- the SQL text and its `kind`: `CreateTableAs` or `StreamingInsert`;
- its `sources` (deployments or streaming tables) and `target` (a table or deployment);
- `query_start_ts`, fixed when the query is created and never changed;
- a `cursors` map: for each table source, the last `commit_seq` fully delivered.

### 4.5 Catalog
The catalog holds functions, deployments (with tasks), tables (with commits) and streaming
queries.
- It lives in memory behind a lock and is persisted to `<data_dir>/catalog.json`.
- **Every mutation is written before it is acknowledged:** write `catalog.json.tmp`, fsync, then
  rename over `catalog.json`.
- A leftover `.tmp` file is ignored when loading.
- A missing file means an empty catalog.

Persisted function signatures are what the conflict check uses (see
[§6.2](#62-registration)).

---

## 5. Protocol

One file, `proto/v1/pulse.proto`, compiled by `build.rs` into
`src/pulse_db/rpc/v1/proto/pulse.rs`, which is committed. Transport is tonic gRPC, with a 5 MiB
max message size, matching the existing code. **Record batches and schemas travel as Arrow IPC
bytes** inside protobuf `bytes` fields (`src/pkg/arrow_ipc.rs`). Arrow Flight is not used.

### 5.1 `service PulseWorker` (worker to node)

| RPC | Shape | Purpose |
|---|---|---|
| `WorkerSession` | bidi stream | Control: registration, heartbeats, `StartTask`/`StopTask`, task status |
| `PublishBatches` | client stream | One call per running task: the task's output batches go into the deployment exchange |
| `SubscribeInput` | server stream | One call per running task: inserted batches are delivered to the task |

`WorkerSession` messages:
- worker to node:
  - `Register { name, max_tasks, functions: [ { name, arg_types, input_schema?, output_schema? } ] }`
    (always the first message);
  - `Heartbeat {}`;
  - `TaskStatus { task_id, state: Running|Finished|Failed, error? }`.
- node to worker:
  - `Registered { worker_id }`;
  - `RegisterRejected { reason }` (after which the node closes the stream);
  - `StartTask { task_id, deployment, function, args }`;
  - `StopTask { task_id }`.

Data streams carry `task_id` in their first message (`PublishBatches`) or request
(`SubscribeInput`). The node accepts them only for a task that is currently running on that
worker. A batch whose schema does not match the function's output schema (for `PublishBatches`)
or input schema (for `SubscribeInput`) is rejected.

**Backpressure:** the node awaits the exchange `publish` before reading the next
`PublishBatches` message, so gRPC flow control slows the task's `emit`.

### 5.2 `service PulseClient` (client to node)

`ExecuteSql(ExecuteSqlRequest { sql }) returns (stream ExecuteSqlResponse)`, where each response
is one of:
- `Schema { ipc }`, sent once before a result's batches;
- `Batch { ipc }`;
- `Status { message }`, for example `"deployment special_api_stream created"` or
  `"query q_1a2b registered"`;
- `Error { message }`.

The request may contain several `;`-separated statements. They run in order, and execution stops
at the first error. Cancelling the call cancels the running statement; for a live tail this
unsubscribes it. Persisted streaming queries keep running after the call ends.

The existing `PulseConnect.ConnectWorker` RPC is removed.

---

## 6. Worker runtime

### 6.1 User API

```rust
#[tonic::async_trait]
pub trait TaskFunction: Send + Sync {
    fn name(&self) -> &str;
    fn arg_types(&self) -> Vec<ArgType>;
    fn output_schema(&self) -> Option<SchemaRef>;
    fn input_schema(&self) -> Option<SchemaRef>;
    async fn run(&self, ctx: TaskContext, args: Vec<ScalarValue>, ct: CancellationToken)
        -> Result<(), TaskError>;
}
```

`TaskContext` methods:
- `emit(batch).await`: waits under backpressure, and errors if the schema doesn't match or there
  is no output schema;
- `recv_input().await -> Option<RecordBatch>`: returns `None` when the task is stopping or has no
  input schema;
- `task_id()` and `deployment_name()`.

Users register functions with `Worker::new(config).register(Arc::new(MyFn))`; registering the
same name twice is an error. They then call `worker.run(ct)`.

Tasks should return promptly once `ct` is cancelled. A task that ignores cancellation is aborted
after `task_stop_grace` (worker config).

### 6.2 Registration
- On connect, the worker sends `Register`.
- The node rejects the registration if any function name already has a **different** signature,
  either in the catalog or from another connected worker. It replies with `RegisterRejected`,
  naming the conflicting function.
- To change a function's signature, first drop every deployment that uses the function. When no
  deployment uses it and no connected worker advertises it, the node forgets the signature.

### 6.3 Liveness and reconnection
- Workers send `Heartbeat` every `heartbeat_interval` (default 5s).
- The node marks a worker **lost** after `heartbeat_missed_limit` (default 3) missed intervals,
  or when its stream closes.
- The node is the source of truth. When a worker's session drops, the worker cancels **all** of
  its tasks, then reconnects with exponential backoff (1s doubling, capped at 30s). It re-registers
  as a new worker.

---

## 7. Scheduling (`src/pulse_db/scheduler/`)

- **Placement:** a `Pending` task goes to the eligible worker running the fewest tasks. A worker
  is eligible if it registered the function and is running fewer than `max_tasks` tasks. Ties are
  broken by worker id.
- **No eligible worker:** the task stays `Pending`. Placement is retried whenever a worker
  registers, a task ends, or a backoff expires.
- **Failure:** when a task fails or panics, it becomes `Failed`, then `Pending` again after
  exponential backoff (`restart_backoff_base`, default 1s, doubling, capped at
  `restart_backoff_max`, default 60s). It may be placed on any eligible worker. The backoff resets
  after the task has been `Running` for `restart_backoff_max`.
- **Worker lost:** its `Running` tasks become `Pending` immediately, with no backoff.
- **Drop deployment:** `StopTask` is sent for every task, the exchange and input queues are
  closed, dependent streaming queries are stopped (see [§10.3](#103-lifecycle)), and the
  deployment is removed from the catalog.
- Task states are recorded in the catalog.

---

## 8. Exchange (`src/pulse_db/exchange/`)

- There is one exchange per deployment, behind the `Exchange` trait (`publish`, `subscribe`,
  `close`), so a durable log can replace it later.
- **v1 implementation `InMemoryExchange`:** live-only and **at-most-once**.
  - A subscriber sees only batches published after it subscribed.
  - Data in flight is lost if the node crashes or restarts.
- Each subscriber has a bounded queue (`exchange_subscriber_buffer_batches`, default 16). There
  are two subscriber modes:
  - **Blocking** (persisted streaming queries): `publish` waits until every blocking subscriber
    has room, so the slowest persisted query sets the pace for the deployment.
  - **Lossy** (ad-hoc live tails): when its queue is full, new batches are dropped for that
    subscriber only and counted. Ad-hoc queries can never stall the pipeline.
- With **no subscribers**, published batches are dropped.
- A dropped subscriber unsubscribes immediately. `close()` ends every subscriber stream.
- Ordering: batches from one task arrive in the order emitted. There is no ordering across tasks.

---

## 9. Storage (`src/pulse_db/storage/`)

- Tables are stored as Parquet through opendal's `fs` service rooted at `data_dir`, so S3 can be
  added later. Files are named `tables/<table>/<uuid>.parquet` (the `commit_seq` is assigned only when the catalog records the commit, after the file is written).
- Write path:
  1. write the Parquet file;
  2. record the commit in the catalog, which assigns `commit_seq` and `commit_ts`;
  3. notify commit subscribers (table followers).
- Read path: given a list of commits, read their files in `commit_seq` order, adding hidden
  columns if requested.
- `drop table` deletes the table's directory after removing the table from the catalog.

---

## 10. SQL (`src/pulse_db/sql/`)

### 10.1 Parsing
- A small hand-written parser handles `deploy ... as ...` and `drop deploy ...`, delegating
  argument expressions to sqlparser's expression parser. It also handles `drop query <id>` and
  `show deployments|tasks|tables|queries`.
- Everything else is parsed by `sqlparser` (generic dialect). There, `deploy.x` is a
  schema-qualified name, `batch(...)` and `read_files(...)` are table functions, and
  `deploy(...)` is a scalar function call.
- Identifiers are case-insensitive and normalised to lowercase. Names starting with `__` are
  reserved.

### 10.2 Statements

| Statement | Behaviour |
|---|---|
| `deploy f(args) as name;` | Args must be literals and match `arg_types` in number and type. Interval strings such as `'1 minute'` are converted to `Interval`. Creates a one-task deployment. Errors if `name` exists or no connected worker registered `f`. |
| `select deploy(f(exprs), 'name') from <source> [where] [limit n];` | Evaluates `f`'s args per row and creates **one** deployment with **one task per row**. All rows are type-checked first: any bad row, or zero rows, means nothing is created. Returns the name and task count. |
| `drop deploy name;` | See [§7](#7-scheduling-srcpulse_dbscheduler). Tables created from it are kept. |
| `select ... from deploy.x [where] [limit n];` | **Live tail.** Subscribes to the exchange as a *lossy* subscriber ([§8](#8-exchange-srcpulse_dbexchange)) and streams rows until `limit`, client cancel, or the deployment is dropped. If any batches were dropped because the client was slow, it ends with a `Status` reporting how many. Errors if `f` has no output schema. |
| `select ... from t [where] [limit n];` | **Snapshot read** of the commits that exist when the query starts. |
| `select ... from read_files('path or glob') [as a] ...;` | Reads files on the node: `.parquet`, `.json` (an array of objects) and `.jsonl`/`.ndjson`. Schema is inferred. Relative paths resolve against the node's working directory. |
| `create table t as (select ... from batch(<stream source>, n, 'interval') [where]);` | Streaming query of kind `CreateTableAs`. Errors if `t` exists. Creates a streaming table with the query's output schema. Each window becomes one commit. The source must be a `batch(...)`. |
| `insert into deploy.x [(cols)] values (...), ...;` | **One-shot insert.** See [§10.6](#106-inserts). |
| `insert into deploy.y [(cols)] select ... from <stream source or batch(...)> [where];` | Streaming query of kind `StreamingInsert`. See [§10.6](#106-inserts). |
| `drop table t;` | Stops the query writing `t` and all queries reading `t`, removes `t` from the catalog, and deletes its files. |
| `drop query <id>;` | Stops the query and removes it from the catalog. Its target is kept. |
| `show deployments; show tasks; show tables; show queries;` | Return Arrow results from the catalog and scheduler. |

**Stream source:** `deploy.<name>`, or a streaming table name, in a streaming statement.

**`show` result columns:**
- `deployments`: name, function, task_count, running_count;
- `tasks`: deployment, task_id, state, worker, restarts;
- `tables`: name, streaming, commit_count, row_count;
- `queries`: id, kind, state, target, sql.

### 10.3 Lifecycle
- Every streaming query starts in the background. `ExecuteSql` returns a `Status` as soon as it is
  registered.
- A query is **stopped and removed** when any of these is dropped:
  - a source deployment;
  - a source or target table;
  - the target deployment;
  - the query itself (`drop query`).
- Tables a query wrote to are kept unless the table itself is dropped.
- If the node restarts, the query restarts (see [§11](#11-startup-and-restore)).

### 10.4 Queries and expressions
- One source per query, with optional `where`, a projection (`*`, expressions, aliases) and
  `limit`.
- Supported expressions:
  - column refs (optionally qualified) and literals;
  - `+ - * /`, `= <> < <= > >=`, `and`, `or`, `not`, `is [not] null`;
  - `interval '...'` literals, and timestamp ± interval;
  - `cast(x as T)`, `lower`, `upper`;
  - `now()` and `query_start_ts()`.
- `now()` is evaluated once per unit of work:
  - per window for `batch()`;
  - per incoming batch for raw streams;
  - once per snapshot query.
- `query_start_ts()` is the time the query was created. For streaming queries it is persisted, so
  it stays fixed across restarts.
- These are rejected with clear errors: joins, `group by`, aggregates, `order by`, subqueries,
  multiple sources, and `select` on a function with no output schema.

### 10.5 `batch(source, n, 'interval')`
- A window flushes when **n rows** are buffered or **interval** has elapsed since the window
  opened, whichever comes first.
- Oversized input batches are split so no window exceeds n rows.
- Empty windows are skipped, and the remainder is flushed when the source ends.
- `n` must be > 0 and may contain `_`. The interval must parse.
- Each window is filtered and projected as one unit, then becomes one table commit
  (`CreateTableAs`) or one insert (`StreamingInsert`).

### 10.6 Inserts
- **Schema:** the target function must have an `input_schema`; otherwise the insert is rejected.
  - Columns are matched by name. Omitted nullable columns become null; omitted non-nullable
    columns are an error.
  - Literals are converted to the schema types.
  - A streaming insert's output schema is checked against the target's input schema when the
    statement is created.
- **Routing:** each running task has a bounded input queue (`task_input_buffer_batches`,
  default 16). Batches are split across running tasks **round-robin**.
- **One-shot (`values`):**
  - succeeds once every batch is **queued**, not processed;
  - blocks while queues are full;
  - errors after `insert_timeout` (default 30s);
  - errors **immediately** if no task is running.
- **Streaming insert:**
  - the source is a deployment stream (raw: each batch passed through) or `batch(...)`;
  - it **blocks** while target queues are full, which backpressures the source exchange;
  - it **pauses** without error while the target has no running task;
  - it never times out.
- **Loops:** before a streaming query is registered, the node builds the graph of deployments and
  tables from the catalog's streaming queries, with edges from sources to target. A query that
  would close a loop is rejected, including `x -> x`, with an error naming the loop (e.g.
  `streaming query would create a loop: deploy.y -> deploy.x -> deploy.y`). Every streaming
  query kind (`create table ... as`, streaming insert, later table followers) only contributes
  its source -> target edges; the check runs under the catalog lock when the query is recorded.
  Loops created inside user code (a task that writes to its own source through another client)
  are **not detected** and are the user's responsibility.

### 10.7 Streaming tables as sources (table followers)
When a streaming table is a source of a streaming statement:
- **Default: backfill, then follow.** Existing commits are processed in `commit_seq` order, then
  new commits as they land.
- **Filters:** predicates on hidden columns restrict what is read. For example,
  `where t.__commit_ts > query_start_ts()` means "only rows committed after this query was
  created".
- **Commit pruning:** comparisons of `__commit_seq` or `__commit_ts` with a literal, `now()` or
  `query_start_ts()`, combined with `and`, are applied to the commit list so pruned files are
  never read. Other predicates are evaluated row by row.
- **Cursor:** after a commit is fully delivered, its `commit_seq` is saved as the cursor. After a
  restart the follower resumes after the cursor, which makes table sources **at-least-once**.
- Backpressure from the target naturally slows backfill.
- With no writer the follower idles. It stops when the table or query is dropped.
- A plain `select from t` is always a snapshot and never follows.

### 10.8 Delivery guarantees

| Path | Guarantee |
|---|---|
| Task to exchange to persisted queries | At-most-once, live-only, ordered per task, with backpressure |
| Task to exchange to live tails | Best-effort: batches are dropped while the client is slow; the dropped count is reported |
| Window to table commit | A commit is all-or-nothing, visible after the catalog write |
| Table follower to target | At-least-once across restarts |
| One-shot insert | Acknowledged once queued; lost if the task or node dies before it reads |

---

## 11. Startup and restore

On start the node:
1. loads the catalog;
2. re-creates every deployment's exchange and sets all tasks to `Pending`, so they are placed as
   workers register;
3. restarts every streaming query:
   - queries with deployment sources begin consuming immediately and receive data once the
     source tasks run (the exchange is live-only);
   - table followers resume from their cursors;
   - `query_start_ts` is unchanged.

Tables are readable immediately. Exchange data in flight at shutdown is lost. On graceful shutdown
(ctrl-c), the node stops accepting requests, cancels queries and tasks, and leaves the catalog
consistent.

---

## 12. Testing

- **Unit tests** live in sibling `test_<module>.rs` files using `TestContext`. Time-dependent
  logic (batch windows, heartbeats, backoff) uses tokio's paused time or injected clocks, and
  never fixed sleeps.
- **End-to-end tests** live in `tests/`, built on a shared harness in `tests/common/` that starts:
  - the node in-process on a free port with a temp `data_dir`;
  - in-process workers with test functions (a counter generator, an echo function with an input
    schema, an always-failing function, and a function that never reads its input);
  - a `pulse_client`.

  Waits use a polling `wait_until(condition, timeout)`.
- Baseline for every PR:
  - `cargo build`, `cargo test` and `cargo clippy --all-targets` pass;
  - `cargo fmt --check` is clean, except for the generated `pulse.rs`.

---

## 13. Not in v1 (later)

- **Durable exchange log** (required later): replayable, with offsets and resumable subscribers.
- Multi-node PulseDB.
- Auth and TLS.
- Joins, aggregates, sorts.
- Tasks exposing ports or endpoints (the "web app" case).
- Table schema evolution and compaction.
- Broadcast or partitioned `INSERT` routing.
- Backfill options beyond hidden-column filters.

---

## 14. Configuration

DB node (`--config-file`, JSON):

| Field | Default | Meaning |
|---|---|---|
| `log_level` | — | `DEBUG`, `INFO`, `WARN` or `ERROR` |
| `server_address` | — | e.g. `0.0.0.0:7001` |
| `data_dir` | — | Catalog and table files |
| `heartbeat_interval_ms` | 5000 | Expected worker heartbeat interval |
| `heartbeat_missed_limit` | 3 | Missed heartbeats before a worker is lost |
| `restart_backoff_base_ms` / `restart_backoff_max_ms` | 1000 / 60000 | Task restart backoff |
| `exchange_subscriber_buffer_batches` | 16 | Per-subscriber queue |
| `task_input_buffer_batches` | 16 | Per-task input queue |
| `insert_timeout_ms` | 30000 | One-shot insert timeout |

pulse_worker (JSON):

| Field | Default | Meaning |
|---|---|---|
| `log_level` | — | `DEBUG`, `INFO`, `WARN` or `ERROR` |
| `server_address` | — | e.g. `http://127.0.0.1:7001` |
| `name` | — | Worker name prefix |
| `max_tasks` | 8 | Maximum concurrent tasks |
| `task_stop_grace_ms` | 10000 | How long to wait after cancelling a task before aborting it |

---

## 15. Module layout

```
src/pkg/                        tokio_helpers, arrow_ipc, test_utils
src/pulse_db/db/worker/         node config + boot (wires everything together, restore)
src/pulse_db/catalog/           model + JSON manifest + streaming-query dependency graph
src/pulse_db/scheduler/         worker registry, placement, heartbeats, restarts
src/pulse_db/exchange/          Exchange trait + InMemoryExchange
src/pulse_db/sql/               custom parser, planner, expressions, batch(), sources, inserts
src/pulse_db/storage/           Parquet tables via opendal
src/pulse_db/rpc/v1/            generated proto + PulseWorker / PulseClient services
src/pulse_worker/worker/        worker runtime, session, registry
src/pulse_worker/function/      TaskFunction, TaskContext, ArgType, ScalarValue
src/pulse_client/               gRPC client library
src/bin/main.rs                 node binary
src/bin/pulse_cli.rs            CLI
proto/v1/pulse.proto
tests/                          end-to-end tests + common harness
```
