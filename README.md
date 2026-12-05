# PulseDB

PulseDB is a streaming-first database. You deploy your own Rust functions as named streams,
process them with SQL into tables, and send records back into deployments with `INSERT`.

Design: [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md)

## How it runs

- One **PulseDB node** owns the catalog, the exchanges, the Parquet tables, and runs SQL.
- **`pulse_worker`** processes are your own binaries. They link the `pulse` crate, implement
  `TaskFunction`, register functions, and run the tasks the DB schedules on them.
- **Clients** (`pulse_cli` or the `pulse_client` library) talk to the DB over gRPC.

## What you can do

```sql
-- deploy a function as a named stream
deploy read_from_api('https://example.com/feed', 1000, '1 minute') as api_stream;
-- deploy many tasks at once, one per row of a file
select deploy(read_from_api(config.url, 1000, '5 minutes'), 'api_fleet') from read_files('config/api_deployments.json') as config where config.enabled = true;
-- live tail of a stream
select * from deploy.api_stream limit 10;
-- streaming table fed by a stream, in batches
create table api_events as (select id, payload, now() as loaded_at from batch(deploy.api_stream, 1000, '30 seconds'));
-- snapshot query of a table
select * from api_events where id > 100 limit 20;
-- send records into a deployment
insert into deploy.enricher values (1, 'hello'), (2, 'world');
-- stream one deployment into another
insert into deploy.enricher select id, payload from deploy.api_stream;
-- follow a streaming table, new rows only
insert into deploy.enricher select id, payload from api_events where __commit_ts > query_start_ts();
-- inspect
show deployments; show tasks; show tables; show queries;
-- clean up
drop query 3; drop table api_events; drop deploy api_stream;
```

Streaming statements (`create table ... as`, streaming `insert`) run in the background as
persisted queries listed by `show queries`. Tables expose hidden `__commit_ts` and
`__commit_seq` columns.

## Guarantees

- Deployment streams are live-only and at-most-once, with backpressure.
- Streaming-table followers resume after a restart and are at-least-once.
- Deployments and streaming queries are restored when the DB restarts.

## Quick start

Requires stable Rust and `protoc` on your `PATH`. Run the DB and the worker in separate terminals.

```sh
cargo build --release
cargo run --release --bin main -- --config-file examples/config/db_worker_config.json
cargo run --release --example pulse_worker -- --config-file examples/config/pulse_worker_config.json
cargo run --release --bin pulse_cli -- --address http://127.0.0.1:7001 --sql-file my_queries.sql
```

`my_queries.sql` is any file of statements like the ones above.

## Not supported yet

- Joins, aggregates and sorts
- A multi-node DB
- A durable exchange
- Authentication
