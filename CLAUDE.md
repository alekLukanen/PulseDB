# PulseDB

Rust (edition 2021) crate `pulse`. It contains a tonic/gRPC "PulseDB" database worker (binary `main`)
and a `pulse_worker` client worker that connects to it over the `PulseWorker.WorkerSession`
bidirectional control stream (registration, heartbeats, `StartTask`/`StopTask`, task status).
Each running task sends its emitted batches over a `PulseWorker.PublishBatches` client stream
(first message carries `task_id` and `worker_id`); the node publishes them into the deployment's
exchange, awaiting each publish before reading the next message (backpressure). Tasks whose
function has an input schema also open a `PulseWorker.SubscribeInput` server stream (request
carries `task_id` and `worker_id`) that feeds `TaskContext::recv_input` from the task's input queue.

The agreed v1 design is in [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md); follow it for v1 work.

## Layout

- `src/lib.rs` - library root
- `src/bin/main.rs` - db worker binary (`main`)
- `src/pulse_db/` - db worker (`db/worker/instance.rs` wires everything together: restores deployments in
  `Worker::new`, streaming queries before serving, and on shutdown stops queries, then the scheduler), the gRPC server (`rpc/v1`, with proto conversions in `convert.rs`) and the
  catalog (`catalog`, persisted to `<data_dir>/catalog.json`; `graph.rs` has the `DependencyGraph` of
  deployments and tables built from streaming queries' source -> target edges, which `create_query`
  uses to reject a query that would close a loop)
- `src/pulse_db/scheduler/` - worker registry (`registry.rs`: connected workers, their functions,
  persisted-signature checks, `StartTask`/`StopTask`, task status) and the task scheduler
  (`task_scheduler.rs`: create/drop/list deployments, placement, restarts with backoff,
  rescheduling on worker loss, task lifecycle events, deployment exchanges, `task_output` for
  validating `PublishBatches` streams, `deployment_input` / `task_input` for input routing;
  `restore` re-creates the catalog's deployments on startup with unfinished tasks `Pending`, and
  when `run` stops it stops running tasks and records them `Pending`)
- `src/pulse_db/input/` - `InputRouter`, one per deployment: a bounded input queue per running task
  (`task_input_buffer_batches`, created on placement, removed when the task stops), round-robin
  `send` that waits for queue space, validates against the function's `input_schema` and reports
  `NoRunningTasks`; `wait_for_tasks` waits for a running task (streaming inserts); `close` on drop deployment
- `src/pulse_db/exchange/` - per-deployment `Exchange` trait, `InMemoryExchange` (bounded
  blocking/lossy subscribers) and the `ExchangeRegistry` keyed by deployment name
- `src/pulse_db/storage/` - `TableStorage`: Parquet tables via opendal's `fs` service rooted at
  `data_dir` (`tables/<table>/<uuid>.parquet`); `commit` writes the file, then records the commit
  in the catalog, then notifies `subscribe` watchers (last `commit_seq`); `read_commits` /
  `read_table` read only catalog-recorded commits in `commit_seq` order (`read_commits_with_hidden`
  also fills in the hidden `__commit_seq`/`__commit_ts` columns, defined in `hidden.rs`; table
  columns cannot use those names); `drop_table` removes the table from the catalog and deletes its directory
- `src/pulse_db/sql/` - statement dispatch for `ExecuteSql`: `parser.rs` (statement splitting and
  the hand-written parser: `show deployments|tasks|tables|queries`, `deploy f(args) as name`,
  `drop deploy name`, `drop table t`, `drop query <id>`, `insert into deploy.<name> [(cols)] values ...`,
  `insert into deploy.<name> [(cols)] select ...` (a streaming insert) and `create table t as (select ...)`, with
  args, values and queries parsed by sqlparser; `select` is parsed by sqlparser, and a `select` whose only item is
  `deploy(f(exprs), 'name')` becomes `SelectDeploy` with the projection replaced by `f`'s args), `insert.rs`
  (builds the one batch of an `insert ... values` against the function's `input_schema`: columns
  by name, omitted nullable columns null, literals converted to the column types; the executor
  sends it through the deployment's `InputRouter` with `insert_timeout_ms`; `InsertMapping` checks a
  streaming insert's output schema against the input schema when it is created and maps each batch onto it), `deploy.rs` (literal arg checking and
  conversion against the function signature, `convert_columns` for the per-row args of `select deploy(...)`
  (all rows converted before one deployment with one task per row is created), and the `DeploymentDropHook` that `drop deploy`
  calls to stop dependent streaming queries; `SqlEngine` uses its `StreamingQueries`) and `executor.rs`
  (`SqlEngine`: runs statements in order, stops at the first error); `expr.rs` evaluates sqlparser
  `Expr`s over a `RecordBatch` with an `EvalContext` (holding `now` and `query_start_ts`), `projection.rs` has the
  filter helpers and `Projection` (output schema with aliases; `*` skips hidden columns), and `planner.rs` plans a
  single-source `select` into a `SelectPipeline` (source, filter, projection, limit) over an
  async `BatchSource` opened through a `SourceResolver` (`SourceRegistry` plugs in providers for
  tables, `deploy.<name>` and table functions), rejecting constructs outside the v1 subset;
  `live_tail.rs` provides the `deploy.<name>` source (a lossy exchange subscription) that
  `SqlEngine` uses for live-tail `select`s, ending with a `Status` if batches were dropped;
  `table_source.rs` provides the table source for snapshot `select`s (the commit list is taken
  when the query starts, pruned by `and`-ed comparisons of the hidden columns with constants
  passed in the planner's `Scan`, and read one commit at a time through `TableStorage`);
  `table_follower.rs` has `TableFollowers`/`TableFollower`, the streaming-table source of
  streaming statements (backfills commits in `commit_seq` order, then follows
  `TableStorage::subscribe` notifications; prunes commits like `table_source.rs`; ends when the
  table is dropped; reports `BatchSource::delivered_through`, which `Windower` and
  `SelectPipeline` pass on for the cursor);
  `batch.rs` has the `batch(source, n, 'interval')` windowing operator (`Windower` over any
  planner `BatchSource`, yielding `Window`s), `BatchArgs` argument checking
  (`parser::parse_sql` accepts `10_000`-style numbers) and the `BatchSources` resolver
  (`WindowSource` yields one batch per window); `streaming.rs` has `StreamingQueries`, which
  runs persisted streaming queries as tokio tasks (`create table ... as`: blocking
  subscription, one commit per window; streaming `insert ... select` from `deploy.<x>`, a
  streaming table or `batch(...)` of either: each batch sent through the target's
  `InputRouter`, waiting for queue space and `paused` while the target has no running task;
  after each delivery a table source's last fully delivered `commit_seq` is saved as the
  query's cursor; runtime state for `show queries`; `shutdown` cancels every query and waits for
  its task) and is the
  `DeploymentDropHook` that stops and removes a dropped deployment's queries; `drop table`
  (`stop_queries_of` the table, then `TableStorage::drop_table`) and `drop query`
  (`drop_query`) stop queries generically by the endpoints recorded in the catalog, waiting
  for their tasks to end; `SqlEngine::restore_queries` re-plans the catalog's streaming queries on
  startup with their saved `query_start_ts`, table followers resuming after the saved cursors
  (`TableFollowers::with_cursors`); `read_files.rs` has the
  `read_files('<path or glob>')` table function (`.parquet`, `.json` arrays, `.jsonl`/`.ndjson`
  by extension; relative paths against the working directory, overridable with
  `SqlEngine::with_read_files_base_dir`; per-file schemas merged, null/int64->float64 widening,
  other type differences are errors; files read one at a time)
- `src/pulse_db/rpc/v1/server/` - `worker.rs` serves `PulseWorker`, `client.rs` serves
  `PulseClient.ExecuteSql` (streams schema/batch Arrow IPC bytes, status and error messages)
- `src/pulse_client/` - async client library (`connect(addr)`, `execute(sql)` returning a result stream)
- `src/bin/pulse_cli.rs` - CLI (`--address`, plus `--sql-file` or a REPL)
- `src/pulse_worker/` - client worker (`worker/session.rs` runs one `WorkerSession`)
- `tests/` - end-to-end tests with an in-process node and workers (harness in `tests/common/`:
  `Harness` starts a node, N workers with the standard test functions in `functions.rs` (`counter`, `echo`, `fail`, `idle`, `never_reads`, `tagged`) and a
  `pulse_client`; `Harness::restart` restarts everything on the same `data_dir`; `wait_until` polls instead of sleeping)
- `src/pkg/` - tokio helpers, Arrow IPC helpers (`arrow_ipc`), shared test utilities (`test_utils`)
- `proto/v1/pulse.proto` - gRPC service definition
- `build.rs` - proto codegen
- `examples/` - `pulse_worker.rs` example client; configs in `examples/config/*.json`

## Prerequisites

Stable Rust toolchain (verified with 1.92; no `rust-toolchain` file) and `protoc` on PATH
(verified with libprotoc 3.21.12; e.g. `apt install protobuf-compiler`), needed by `build.rs`.

## Codegen

`build.rs` uses `tonic-prost-build` to compile `proto/v1/pulse.proto` into
`src/pulse_db/rpc/v1/proto/pulse.rs`, which is committed. Do not hand-edit that file: edit the
`.proto` and rebuild.

## Commands

- `cargo build` - also regenerates the proto code
- `cargo test` - runs unit tests (live in sibling `test_<module>.rs` files) and the end-to-end tests in `tests/`
- `cargo fmt` / `cargo fmt --check` - `--check` currently fails only on the generated `pulse.rs`
  (prost output is not rustfmt-clean; the next build rewrites it). Do not commit formatting changes to it.
- `cargo clippy --all-targets` - builds with a few existing warnings (`len_zero`, `println!("")`), no errors

## Background shells

- Run at most one background shell at a time. Wait for it to finish (or stop it) before starting
  another.
- Never run a command in an unbounded loop (e.g. `while true; do cargo test ...; done`, `until`
  without an attempt limit, `watch`). To check for flakiness, use a fixed count
  (`for i in $(seq 1 10); do ...; done`) and stop on the first failure.

## Running

Start the db worker, then the example client in a second terminal:

```sh
cargo run --bin main -- --config-file examples/config/db_worker_config.json
cargo run --example pulse_worker -- --config-file examples/config/pulse_worker_config.json
```

Run SQL against it with `cargo run --bin pulse_cli -- --address http://127.0.0.1:7001 --sql-file <file>`
(omit `--sql-file` for a REPL; a statement runs once a line ends with `;`).

The db worker listens on `0.0.0.0:7001`; the client connects to `http://127.0.0.1:7001`. Config is JSON
with `log_level` (`DEBUG|INFO|WARN|ERROR`) and `server_address`. The db worker also takes `data_dir`,
`heartbeat_interval_ms` (default 5000), `heartbeat_missed_limit` (default 3),
`exchange_subscriber_buffer_batches` (default 16), `restart_backoff_base_ms` (default 1000),
`restart_backoff_max_ms` (default 60000), `task_input_buffer_batches` (default 16) and
`insert_timeout_ms` (default 30000, one-shot insert timeout); the client takes
`name`, `max_tasks` (default 8) and `task_stop_grace_ms` (default 10000).
Stop either with Ctrl-C. If the session drops, the client stops its tasks and reconnects with
exponential backoff (1s doubling, capped at 30s); a rejected registration ends `Worker::run` with an error.

## Conventions

- Errors use `thiserror` enums.
- Async uses tokio, with a `CancellationToken` for shutdown.
- Logging uses `tracing`.
- CLI uses `clap` derive with a `--config-file` argument (`pulse_cli` takes `--address` instead).
