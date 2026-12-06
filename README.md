# PulseDB

PulseDB is a streaming-first database. You write Rust functions, **deploy** them into the
cluster as named streams, process those streams with SQL into **tables**, and send records back
**into** deployments with `INSERT`.

It's currently a work in progress and doesn't function yet.

The full design is in [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md).

## How it runs

- **PulseDB node** (`main`): a single node that runs the catalog, scheduler and exchanges, stores
  tables as Parquet, and executes all SQL.
- **Workers**: your own binaries. They link the `pulse` crate, implement `TaskFunction` and
  connect to the node, which places deployment tasks on them.
- **Clients**: `pulse_cli` (runs a SQL file or a REPL) or the `pulse_client` library, over gRPC.

## What you can do

```sql
-- deploy a function as a stream, and remove it
deploy read_from_my_special_api(1000, '1 minute') as special_api_stream;
drop deploy special_api_stream;

-- one deployment with a task per row
select deploy(read_from_api(config.url, 1000, '5 minutes'), 'read_from_api')
from read_files('config/api_deployments.json') as config where config.enabled = true limit 100;

-- watch a stream live
select * from deploy.special_api_stream limit 10;

-- continuously load a stream into a table, in windows of 10k rows or 5 seconds
create table filtered as (
  select id, lower(message) as msg, created_ts
  from batch(deploy.special_api_stream, 10_000, '5 seconds')
  where created_ts > now() - interval '5 minutes'
);

-- read a table
select * from filtered where msg = 'hello' limit 100;

-- send records into a deployment: once, or continuously from a stream or a table
insert into deploy.notifier (id, msg) values (1, 'hi');
insert into deploy.notifier select id, msg from deploy.special_api_stream;
insert into deploy.notifier select id, msg from filtered where filtered.__commit_ts > query_start_ts();

-- manage things
show deployments; show tasks; show tables; show queries;
drop query q_1a2b; drop table filtered;
```

## Guarantees

- Deployment streams are live-only and at-most-once. Persisted queries apply backpressure to
  producers. Ad-hoc live tails drop batches when the client is slow.
- Streaming queries that read a table resume from a saved cursor after a restart
  (at-least-once).
- Deployments and streaming queries are restored when the node restarts.

## Quick start

```sh
cargo build
cargo run --bin main -- --config-file examples/config/db_worker_config.json
cargo run --example pulse_worker -- --config-file examples/config/pulse_worker_config.json
cargo run --bin pulse_cli -- --address http://127.0.0.1:7001 --sql-file my_queries.sql
```

Building requires `protoc` on `PATH`.

## Not supported yet

Joins, aggregates and sorts; multiple PulseDB nodes; a durable (replayable) exchange; auth and
TLS.
