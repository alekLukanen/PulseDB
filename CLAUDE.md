# PulseDB

Rust (edition 2021) crate `pulse`. It contains a tonic/gRPC "PulseDB" database worker (binary `main`)
and a `pulse_worker` client worker that connects to it via the `ConnectWorker` RPC.

The agreed v1 design is in [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md); follow it for v1 work.

## Layout

- `src/lib.rs` - library root
- `src/bin/main.rs` - db worker binary (`main`)
- `src/pulse_db/` - db worker, the gRPC server (`rpc/v1`) and the catalog (`catalog`, persisted to
  `<data_dir>/catalog.json`)
- `src/pulse_worker/` - client worker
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
- `cargo test` - runs unit tests (live in sibling `test_<module>.rs` files)
- `cargo fmt` / `cargo fmt --check` - `--check` currently fails only on the generated `pulse.rs`
  (prost output is not rustfmt-clean; the next build rewrites it). Do not commit formatting changes to it.
- `cargo clippy --all-targets` - builds with a few existing warnings (`len_zero`, `println!("")`), no errors

## Running

Start the db worker, then the example client in a second terminal:

```sh
cargo run --bin main -- --config-file examples/config/db_worker_config.json
cargo run --example pulse_worker -- --config-file examples/config/pulse_worker_config.json
```

The db worker listens on `0.0.0.0:7001`; the client connects to `http://127.0.0.1:7001`. Config is JSON
with `log_level` (`DEBUG|INFO|WARN|ERROR`) and `server_address`, plus `data_dir` for the db worker
and `name` for the client.
Stop either with Ctrl-C.

## Conventions

- Errors use `thiserror` enums.
- Async uses tokio, with a `CancellationToken` for shutdown.
- Logging uses `tracing`.
- CLI uses `clap` derive with a `--config-file` argument.
