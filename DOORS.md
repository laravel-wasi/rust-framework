# Doors

This is branch `wasi` of [laravel-wasi/rust-framework](https://github.com/laravel-wasi/rust-framework): a release of
[laravel/rust-framework](https://github.com/laravel/rust-framework) plus the changes listed here, and nothing else.
[laravel-wasi](https://github.com/laravel-wasi/laravel-wasi) mounts it as the submodule `framework/` at a pinned
commit, and holds everything else: the platform traits and adapters, the host, the CLI and the CI that tests this
branch on native, `wasm32-wasip2` and `wasm32-unknown-unknown`.

| | |
|---|---|
| Upstream release this branch sits on | `v0.1.5` (`8e5cd9b`) |
| Upstream branch | `0.x` |

## Rules

- A change to an upstream file is a *door*: a feature gate, a call routed through `crate::rt`, or something made
  public. A door holds no logic. Logic goes in a new file here only when an upstream crate must link it, and
  otherwise in laravel-wasi.
- Every change is listed below. A change that isn't listed doesn't belong on this branch.
- A fix that upstream would want is sent upstream, and leaves this list when a release contains it.
- Upstream's own files are never reformatted, renamed or moved.

## Doors in upstream files

| File | Change |
|---|---|
| `Cargo.toml`, `crates/core/Cargo.toml` | `runtime-*` and `database-wasi` features, target-specific Tokio features, the `crates/rt` member |
| `crates/core/src/lib.rs` | Declares `rt` |
| `crates/core/src/{task.rs,task/ticks.rs,hash/mod.rs,container/lazy.rs,clock.rs,str/random.rs,config/broadcasting.rs}` | Spawn, sleep, timeout and clock calls go through `crate::rt` |
| `crates/core/src/tls.rs`, `crates/core/Cargo.toml` | No `rustls` on Workers; `getrandom` reads from JavaScript there; the facade is a native-only dev-dependency |
| `crates/core/src/foundation/cloud.rs` | `let _ = self` instead of `drop(self)` where the stream has no destructor |
| `crates/core/src/{config/env.rs,embed.rs,context/once.rs,errors/panic.rs}` | Six tests ignored on WebAssembly: they need a temporary directory or an unwinding panic |
| `Cargo.toml`, `crates/http/Cargo.toml` | Axum without its default features and `tower-http` without `fs` in the workspace; the HTTP crate adds them back natively and on WASI. `cap-std` and `reqwest` are native-only |
| `crates/http/src/lib.rs` | `storage` is the real module natively and `storage/wasm.rs` on WebAssembly |
| `crates/http/src/http/upload.rs`, `crates/http/src/http/middleware/pipeline.rs` | Two lint expectations that only hold natively are scoped to it |
| `crates/http/Cargo.toml`, `crates/http/src/http/{mod.rs,upload.rs}` | `laravel_client` is linked and re-exported everywhere but Workers, and so is the upload-to-attachment conversion |
| `crates/http/src/{session/store.rs,http/file.rs,http/upload.rs}`, `crates/core/src/rt.rs` | `tokio::fs` calls go through `laravel_core::rt::fs` |
| `crates/http/src/http/{file.rs,request.rs,middleware/proxies.rs}`, `crates/http/src/routing/table.rs` | `ServeFile`, `ServeDir` and `ConnectInfo` are imported from the stand-ins on Workers |
| `crates/http/src/{http/sse.rs,view/reload.rs}` | No keep-alive timer on Workers, where Axum's needs Tokio's |
| `tests/workspace_layout.rs`, `tests/module_layers.rs` | Register `crates/rt` |
| `Cargo.lock` | Regenerated for the above |

## New files

| Path | What it is |
|---|---|
| `crates/rt` | `laravel_rt`, the runtime shim core links on Workers: spawn, timers and clocks over JavaScript there, Tokio elsewhere |
| `crates/core/src/rt.rs` | The one place core picks its runtime: Tokio natively and on WASI, `laravel_rt` on Workers |
| `crates/http/src/storage/wasm.rs` | Stands in for `storage` on WebAssembly until disks are backed by the host's blob stores: it only holds the type the error boundary looks for |
| `crates/rt/src/fs.rs` | `tokio::fs` for Workers over `std::fs`, so every call fails as unsupported |
| `crates/http/src/http/no_files.rs` | `ServeFile` and `ServeDir` for Workers: no file is ever found |
| `crates/http/src/http/connect_info.rs` | Axum's `ConnectInfo`, or a type of the same shape on Workers |
| `crates/core/tests/` | The discovery suite, run natively, under Wasmtime, Spin and workerd |
| `DOORS.md` | This file |

## Fixes to send upstream

| File | Change |
|---|---|
| `crates/search/src/search/sync.rs` | Searchable models are visited by index name, not in `inventory`'s per-target order |
| `crates/queue/src/queue/job.rs` | A duplicate-name error lists the types sorted, not in `inventory`'s per-target order |
| `crates/database/src/db/migrations/refresh.rs`, `tests/refresh_database.rs` | A test database's slot unlocks its lock file when dropped, so a process another test is spawning can't keep the slot taken |

## Moving to a new upstream release

1. `git fetch upstream --tags`, then `git rebase --onto <new tag> <old tag> wasi`.
2. Resolve conflicts in the door files only; drop any fix the release already contains.
3. Update the release in the table above and force-push `wasi`.
4. In laravel-wasi, point the `framework` submodule at the new commit and open a pull request: its CI runs the native
   suite and the three-target checks.
