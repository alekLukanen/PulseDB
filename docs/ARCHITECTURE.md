# PulseDB architecture (v1)

This is the agreed v1 design and the single source of truth for all v1 issues. The idea comes from
the "Ideas" section of [ChapterhouseDB DEV_NOTES.md](https://github.com/alekLukanen/ChapterhouseDB/blob/main/DEV_NOTES.md)
(the WASM idea there is out of scope). Design source: design discussion, 2026-12-05.

## Overview

PulseDB is streaming-first, query-engine-second. Users deploy their own Rust functions as named
streams, run streaming SQL over those streams into tables, and insert records back into deployments
with SQL `INSERT`.

- One PulseDB node: coordinator, catalog, exchange host, table storage and all SQL execution.
- N `pulse_worker` processes that run user code.
- The DB node never runs user code.
- Multi-node DB is later.

## Style

- Keep the existing PulseDB conventions: edition 2021, `thiserror`, `tracing`, tokio +
  `CancellationToken`, clap `--config-file`, JSON configs.
- Borrow patterns from [Javelin](https://github.com/alekLukanen/Javelin) where useful: sibling
  `test_<module>.rs` files behind `#[cfg(test)] mod`, a shared `TestContext` with temp dirs, and
  getter-style config access.
- Code from ChapterhouseDB (Arrow `compute_value`, filter/projection, Parquet + opendal,
  `read_files`) is copied and adapted, never depended on as a crate.

## Processes and protocol

A single `proto/v1/pulse.proto`, served with tonic. Arrow IPC bytes travel inside protobuf `bytes`
fields. No Arrow Flight.

User code:

- Users build their own binary linking the `pulse` crate and implement `TaskFunction`: `name`,
  `arg_types`, `output_schema: Option`, `input_schema: Option`, `async run(ctx, args, ct)`.
- `TaskContext` offers `emit(batch)`, `recv_input()`, `task_id()` and `deployment_name()`.
- Functions are registered on the worker with `Worker::register(...)`.

Worker control:

- Each worker opens one bidirectional `WorkerSession` control stream: registration with function
  signatures and `max_tasks`, heartbeats, `StartTask`/`StopTask`, task status.
- The DB rejects a registration whose signature conflicts with one already known for the same
  function name.
- If a worker's control stream drops, the worker stops all its tasks and reconnects with backoff;
  the DB is the source of truth.

Per-task data streams:

- `PublishBatches` (client-streaming): task output into the exchange.
- `SubscribeInput` (server-streaming): inserted records into the task.

Clients:

- The `PulseClient.ExecuteSql` gRPC service streams Arrow results/status back.
- A `pulse_client` library and a `pulse_cli` binary (file or REPL).

| RPC | Kind | Direction | Purpose |
| --- | --- | --- | --- |
| `WorkerSession` | bidirectional streaming | worker <-> DB | control: registration, heartbeats, `StartTask`/`StopTask`, task status |
| `PublishBatches` | client-streaming | task -> DB | task output into the exchange |
| `SubscribeInput` | server-streaming | DB -> task | inserted records into the task |
| `PulseClient.ExecuteSql` | server-streaming | client <-> DB | run SQL; streams Arrow results/status back |

## Scheduling

- Workers report `max_tasks`.
- Tasks go to the least-loaded worker that registered the function.
- A failed task restarts with exponential backoff on any eligible worker.
- A worker that misses heartbeats (3 x 5s) is lost and its tasks are rescheduled.
- A task with no eligible worker stays `Pending` until one connects.

## Exchange

- One exchange per deployment, behind an `Exchange` trait.
- v1 is in-memory and live-only (at-most-once): subscribers see only batches published after they
  subscribe.
- Each subscriber has a bounded queue. When it is full, backpressure flows to the producing tasks
  through gRPC flow control (the slowest subscriber sets the pace).
- With no subscribers, batches are dropped.

## Storage and catalog

- Tables are Parquet files under `data_dir`, written through opendal `fs`.
- Each commit has a per-table `__commit_seq` (monotonic) and `__commit_ts` (never decreasing:
  `max(prev, now)`). A commit becomes visible only once the catalog records it.
- Hidden virtual columns `__commit_ts` and `__commit_seq` come from catalog commit metadata, are
  excluded from `*`, and can be selected and filtered explicitly. Simple predicates on them prune
  whole commits without reading files.
- The catalog holds functions, deployments and tasks, tables (schema, commits, streaming flag), and
  streaming queries (SQL, `query_start_ts` and cursors). It is a JSON manifest written atomically
  (temp file + rename).
- On startup the catalog is restored: deployments are re-created, and streaming queries restart once
  workers register the needed functions.

## SQL

A small hand-written parser handles `DEPLOY` / `DROP DEPLOY`; `sqlparser` handles everything else.
All SQL runs as tokio tasks on the DB node.

A stream source is `deploy.x` or a streaming table (see [Streaming tables](#streaming-tables)).

Expressions: column refs, literals, `+ - * /`, comparisons, `and`/`or`/`not`, `is [not] null`,
`interval`, `cast`, `lower`/`upper`, `now()` (evaluated once per window), `query_start_ts()` (fixed
at query creation and persisted).

Statements:

- `deploy f(args) as name;` - args are type-checked; interval strings such as `'1 minute'` are
  coerced.
- `drop deploy name;` - stops dependent streaming queries and keeps tables.
- `create table t as (select ... from batch(<stream>, n, 'interval') ...);` - a streaming query. It
  errors if `t` exists and marks `t` as a streaming table. `batch()` flushes at n rows or when the
  interval has elapsed since the window opened; oversized input is split, empty windows are skipped,
  and each window becomes one Parquet commit.
- `select ... from t [where] [limit]` - a snapshot read.
- `select ... from deploy.x [limit]` - a live tail until the limit is reached or the client cancels.
- One-shot `insert into deploy.x [(cols)] values ...` - checked against `input_schema` (rejected if
  none), split round-robin across running tasks, acknowledged once queued, blocks while queues are
  full, and fails after `insert_timeout` or immediately when no task is running.
- Streaming `insert into deploy.y ... select ... from <stream>` (raw or `batch(...)`) - a persisted
  background query. It blocks/backpressures when the target is full, pauses while the target has no
  running tasks, and stops when either side is dropped.
- `drop table t;` - stops the query writing to it and deletes its files.
- `drop query <id>;` - stops a streaming query.
- `show deployments | tasks | tables | queries;`
- `select deploy(f(...), 'name') from read_files(...) ...` - creates one deployment with one task
  per row (`read_files` reads JSON and Parquet).

Streaming queries/inserts that would create a loop in the catalog graph of deployments and tables
are rejected (see [Streaming tables](#streaming-tables)).

## Streaming tables

- A table created by `create table ... as` is marked as a streaming table and can be used as a
  stream source, like `deploy.x`.
- Following a streaming table backfills existing commits in `__commit_seq` order, then follows live
  commits. `where t.__commit_ts > query_start_ts()` restricts it to new rows.
- The follow cursor is saved in the catalog, so it resumes after a restart (at-least-once).
- It idles while the table has no writer and stops when the table is dropped.
- Plain `select from t` remains a snapshot.
- Streaming queries/inserts that would create a loop in the catalog graph of deployments and tables
  are rejected. Loops created inside user task code cannot be detected and are the user's
  responsibility.

## Module layout

This is the target layout; most of these modules do not exist yet.

```
src/pkg/                 shared helpers
src/pulse_db/
  db/worker              DB node and worker handling
  catalog
  scheduler
  exchange
  sql
  storage
  rpc/v1/server
src/pulse_worker/
  worker
  function
src/pulse_client/
src/bin/main.rs
src/bin/pulse_cli.rs
proto/v1/pulse.proto
```

## Testing

- Unit tests live in sibling `test_*.rs` files using `TestContext`.
- End-to-end tests in `tests/` start the DB and workers in-process on random ports.
- Every change ships with tests.

## Later (not v1)

- Durable exchange log (required later).
- Multi-node DB.
- Auth/TLS.
- Joins/aggregates/sorts.
- Tasks exposing ports or endpoints (the "web app" case).
- Table schema evolution and compaction.
- Broadcast/partitioned INSERT routing.
