# Doors

This is branch `wasi` of [laravel-wasi/rust-framework](https://github.com/laravel-wasi/rust-framework): a release of
[laravel/rust-framework](https://github.com/laravel/rust-framework) plus the changes listed here, and nothing else.
[laravel-wasi](https://github.com/laravel-wasi/laravel-wasi) mounts it as the submodule `framework/` at a pinned
commit, and holds everything else: the platform traits and adapters, the host, the CLI and the CI that tests this
branch on native, `wasm32-wasip2` and `wasm32-unknown-unknown`.

| | |
|---|---|
| Upstream release this branch sits on | `v0.7.0` (`8336a86f`) |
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
| `crates/core/src/lib.rs` | Declares `rt`, and counts `database-wasi` as a database driver |
| `crates/core/src/errors/cloud.rs` | On WebAssembly there is no reporter for Laravel Cloud's error monitoring, which needs a thread and a Unix socket |
| `crates/core/src/{task.rs,task/ticks.rs,hash/mod.rs,container/lazy.rs,clock.rs,str/random.rs}` | Spawn, sleep, timeout and clock calls go through `crate::rt` |
| `crates/core/src/tls.rs`, `crates/core/Cargo.toml` | Native uses `aws-lc-rs` + `prefer-post-quantum`, WASI uses `ring` (because `aws-lc-sys` traps with OOB memory access during classical ECDHE in `wasm32-wasip2` release builds), and Workers links no `rustls`; `getrandom` reads from JavaScript on Workers; the facade is a native-only dev-dependency |
| `crates/core/src/foundation/cloud.rs` | `let _ = self` instead of `drop(self)` where the stream has no destructor |
| `crates/core/src/{config/env.rs,embed.rs,context/{finish,once}.rs,errors/panic.rs}` | Seven tests ignored on WebAssembly: they need a temporary directory, an unwinding panic or a thread |
| `Cargo.toml`, `crates/http/Cargo.toml` | Axum without its default features and `tower-http` without `fs` in the workspace; the HTTP crate adds them back natively, and Axum's `tokio` on WASI. `cap-std` and `reqwest` are native-only |
| `crates/http/src/lib.rs` | `storage` is the real module natively and `storage/wasm.rs` on WebAssembly |
| `crates/http/src/http/upload.rs`, `crates/http/src/http/middleware/pipeline.rs` | Two lint expectations that only hold natively are scoped to it |
| `crates/http/Cargo.toml`, `crates/http/src/http/{mod.rs,upload.rs}` | `laravel_client` is linked and re-exported everywhere but Workers, and so is the upload-to-attachment conversion |
| `crates/http/src/{session/store.rs,http/file.rs,http/upload.rs}`, `src/foundation/kernel.rs`, `crates/core/src/rt.rs` | `tokio::fs` calls go through `laravel_core::rt::fs` |
| `crates/http/src/{session/store.rs,view/reload.rs,http/upload.rs}`, `crates/core/src/rt.rs` | The process id and the temporary directory come from `laravel_core::rt`, since asking the standard library panics on WASI |
| `crates/http/src/http/{file.rs,request.rs,middleware/proxies.rs}`, `crates/http/src/routing/table.rs` | `ServeFile` and `ServeDir` are imported from the stand-ins on WebAssembly, `ConnectInfo` on Workers, and `within_body_timeout` routes through `crate::rt::timeout` |
| `crates/http/src/routing/router.rs` | Adds `Router::fallback_on` so integrations such as Topcoat can register a multi-method fallback (e.g. `GET`/`HEAD`/`POST`) without claiming `GET /` or a catch-all wildcard ahead of static files and `/api` fallbacks |
| `crates/http/src/{http/sse.rs,view/reload.rs}` | No keep-alive timer on Workers, where Axum's needs Tokio's |
| `tests/workspace_layout.rs`, `tests/module_layers.rs` | Register `crates/rt`, `crates/wasi` and `vendor/vite` |
| `src/lib.rs`, `Cargo.toml` | Declare `entry`, which holds `laravel::main!`, and link `laravel-wasi-entry`. `storage` is the HTTP crate's WebAssembly module, public there, and `host-blob` turns on its host disks. Axum's `http1` and `tokio`, which `axum::serve` needs, are named for the facade; `tracing-appender` is native-only |
| `crates/http/src/storage.rs` | Declares `storage/keys.rs` for tests, so its tests run natively |
| `crates/http/Cargo.toml` | The `host-blob` feature, which links `wit-bindgen` on WASI for `storage/wasm.rs` |
| `src/foundation/{mod.rs,logging.rs}` | On WebAssembly `tracing_appender` names `appender.rs` |
| `src/foundation/console.rs`, `crates/rt/Cargo.toml` | The runtime `run` blocks on comes from `laravel_rt::runtime`: Tokio's multi-thread one natively, a current-thread one on WASI |
| `crates/schedule/src/{process/driver.rs,process/mod.rs,schedule/commands.rs,schedule/task.rs}`, `crates/core/src/rt.rs` | `tokio::process` is named through `laravel_core::rt::process` |
| `Cargo.toml`, `crates/console/Cargo.toml`, `crates/console/src/console/{mod.rs,output.rs,signals.rs,theme.rs}`, `crates/workflow/src/workflow/commands.rs`, `src/{db,foundation}/commands.rs` | `comfy-table`'s `tty` feature, which pulls in crossterm, is native-only; on WebAssembly the table styling calls resolve to `console/plain.rs` |
| `tests/support/mod.rs`, `tests/{web.rs,views.rs}` | The temporary directory and the process id come from two helpers that don't panic on WASI |
| `tests/{suite_http.rs,authentication.rs,views.rs}` | The storage tests, and three tests that start a second or multi-thread runtime, are native-only |
| `Cargo.toml`, `src/lib.rs`, `tests/{workspace_layout.rs,module_layers.rs}` | Link `laravel-workers-entry` on Workers, where `rustls` is not linked, and register `crates/workers` |
| `src/foundation/{console.rs,mod.rs,commands.rs}` | `run`, `serve` and the `serve` command, which need `axum::serve` and a listener, are native and WASI only |
| `crates/client/Cargo.toml`, `crates/client/src/http/{client.rs,client/*.rs}` | `reqwest` and `rustls` are not linked on Workers, where the client names `transport.rs` as `reqwest` |
| `crates/http/Cargo.toml`, `crates/http/src/http/{mod.rs,upload.rs,connect_info.rs}`, `src/testing/request.rs` | `laravel_client` is linked on Workers too, which undoes the gate above; `connect_info` is public and hidden, for the entry |
| `crates/core/src/rt.rs`, `crates/queue/src/queue/{commands.rs,worker.rs}`, `crates/schedule/src/process/{mod.rs,running.rs}` | `JoinHandle` and `JoinError` are named through `laravel_core::rt` |
| `crates/schedule/src/schedule/{mod.rs,task.rs}`, `crates/notifications/src/mail/attachment.rs` | More `tokio::fs` calls go through `laravel_core::rt::fs` |
| `crates/core/src/rt.rs`, `src/foundation/kernel.rs`, `crates/http/src/{view/mod.rs,http/request_id.rs}`, `crates/cache/src/cache/{repository.rs,lock.rs}` | The clocks that time a request, a render and a cache call come from `laravel_core::rt`: `std`'s panic on Workers |
| `crates/http/src/http/{streamed.rs,middleware/limits.rs}`, `crates/cache/src/{cache/lock.rs,rate_limit.rs}` | A stream's producer, the request timeout and two waits use `laravel_core::rt`'s `spawn` and `sleep`, not Tokio's |
| `crates/client/src/http/client/{sending.rs,stream.rs}` | The HTTP client's clock, timeout and wait between attempts come from `laravel_core::rt` too |
| `crates/core/Cargo.toml` | Jiff's `js` feature on Workers: without it, a log line's timestamp panics |
| `crates/core/src/config/{env.rs,dotenv.rs}` | On Workers the default environment starts empty and has no `.env`: `std::env::vars_os` panics there, and the entry adds the Worker's bindings |
| `crates/core/src/lang/mod.rs` | On Workers, which has no filesystem, there is no `lang` directory to read: the boot goes on with the translations compiled in with `embed!`, where reading it as unsupported would fail every request |
| `crates/http/src/view/{config.rs,finder.rs}` | `ViewConfig::embed` finds the application's own views in files compiled in with `embed!`, as a package's already are, and `ViewConfig::vite_manifest` takes Vite's manifest from compiled-in bytes: a component or a Worker has no `resources` or `public` to read |
| `Cargo.toml`, `crates/{http,events}/Cargo.toml`, `crates/http/src/inertia/mod.rs` | Inertia's `ssr` feature, which links `reqwest`, is off on Workers: pages render in the browser there. `laravel-vite-rust` is the copy in `vendor/vite` |
| `crates/http/src/http/upload.rs` | On WebAssembly an upload is kept in memory, under the upload limit, not written to a temporary file: WASI has a temporary directory only when the host preopens one, and Workers has no filesystem. `UploadedFile::path` names no file there |
| `crates/http/src/http/sse.rs` | On Workers an event stream sends its keep-alive comments on the runtime's timer, where Axum's keep-alive needs a Tokio timer |
| `crates/database/src/db/migrations/schema_dump.rs` | On WebAssembly a schema dump or load is an error: a guest can't start `pg_dump`, `psql` or the other clients |
| `crates/core/src/config/database.rs` | On WebAssembly a connection's pool holds 2 connections by default, with no idle timeout or maximum lifetime: an instance serves one request at a time |
| `tests/model_users.rs`, `tests/database_joining.rs` | On WebAssembly the tests of users in a model use PostgreSQL, and the joining tests ask for no second thread |
| `crates/client/src/http/{client.rs,client/service.rs}` | On WASI the HTTP client resolves host names with `client/resolve.rs` |
| `crates/database/src/db/driver/{postgres.rs,tls.rs}`, `crates/database/Cargo.toml` | On WebAssembly `tokio-postgres` background tasks spawn via `laravel_rt::spawn` and TLS uses `webpki-roots` without `rustls-native-certs`; `tempfile` is native-only |
| `tests/http_client.rs`, `tests/fixtures/postgres_proxy.rs` | A request to `localhost`, and the PostgreSQL test proxy resolves its server's name before it connects |
| `.gitignore` | A vendored crate's own lockfile and build directory |
| `Cargo.lock` | Regenerated for the above |
| `src/foundation/mod.rs`, `src/entry.rs` | `mod bridge` on WebAssembly; its config section is discovered from the framework's own crate; the entry's router has the console bridge mounted on it |
| `crates/database/Cargo.toml`, `crates/database/src/db.rs`, `crates/database/src/db/{connection,pools,query,row,schema,seeders,temporal,transaction}.rs`, `crates/database/src/db/driver/{mod,options}.rs`, `crates/database/src/db/migrations/{missing_database,refresh,schema_dump}.rs`, `src/db/mod.rs`, `tests/{database_queries,database_wasi,suite_database}.rs` | `database-wasi` driver arm (`driver/wasi.rs`) bridging the internal driver layer to `sqlx-wasi` (`SqlTransport` for WASI SQLite and Cloudflare D1) |
| `crates/cache/Cargo.toml`, `crates/cache/src/{cache.rs,rate_limit.rs}`, `src/cache/mod.rs`, `tests/cache.rs` | `KvStore` cache driver and `database-wasi` cache/rate-limit support |
| `crates/queue/Cargo.toml`, `crates/queue/src/queue.rs`, `crates/queue/src/queue/{batch,batch/store,cloud,commands,commands/control,database,driver,payload,redis,sqs,worker}.rs`, `src/queue.rs`, `docs/queues.md`, `tests/{queue_batches,queue_drivers,queue_redis,queue_wasi,queue_worker,suite_queue}.rs` | Wasm database queue, `work_tick` and how each driver takes back a job it has no time for (Redis, SQS and Laravel Cloud in their own `unreserve.rs`, for which an SQS envelope carries attempts), batch callbacks that outlive a worker that stops, push delivery, and `/__laravel/queue/work` bridge |
| `crates/schedule/Cargo.toml`, `crates/schedule/src/schedule/{mod,commands,task}.rs`, `src/schedule.rs` | Wasm scheduler tick, overlap locks, and `/__laravel/schedule/run` bridge |
| `crates/core/src/config/mail.rs`, `crates/notifications/Cargo.toml`, `crates/notifications/src/{mail.rs,mail/{email,transport}.rs}` | SES HTTP (SigV4) mail transport and Resend/log/fake mail support on Wasm |
| `crates/client/src/http/client/{body,error,pending}.rs` | Workers `fetch` transport and WASI file uploads |
| `crates/ai/src/ai/{classification,embeddings,loop_runner,message}.rs` | The AI SDK's clocks, timeouts, stream task and file attachments go through `laravel_core::rt` |
| `crates/ai/src/ai/conversation.rs` | On SQLite and D1, marks a conversation's last answer in one statement, as D1 can't read what its transaction has written |
| `Cargo.toml`, `crates/ai/Cargo.toml` | `database-wasi` reaches the AI SDK, which stores conversations in the database |
| `crates/events/Cargo.toml`, `crates/feature/Cargo.toml`, `crates/workflow/Cargo.toml`, `crates/workflow/src/workflow/{advance,run,store/memory}.rs` | `laravel_rt` timers/clocks in `workflow` and `database-wasi` feature forwarding across events/workflow/feature |

## New files

| Path | What it is |
|---|---|
| `crates/rt` | `laravel_rt`, the runtime shim core links on Workers: spawn, timers and clocks over JavaScript there, Tokio elsewhere |
| `crates/core/src/rt.rs` | The one place core picks its runtime: Tokio natively and on WASI, `laravel_rt` on Workers |
| `crates/http/src/storage/wasm.rs` | `storage` on WebAssembly: the same names, `storage::put` and the other functions on the default disk included, with each disk the laravel-wasi host's disk of that name over `laravel-wasi:blob/store` under the `host-blob` feature on WASI. Without it, and on Workers, opening a disk fails as unsupported |
| `crates/http/src/storage/keys.rs` | A WebAssembly disk's paths normalized to keys, and its listings grouped from keys |
| `crates/http/wit/blob/store.wit` | A copy of the laravel-wasi host's `laravel-wasi:blob/store@0.1.0`, which `host-blob` binds |
| `crates/rt/src/fs.rs` | `tokio::fs` for WebAssembly, straight on `std::fs`: Tokio's needs a thread pool. It works on WASI and fails as unsupported on Workers |
| `crates/rt/src/process.rs` | `tokio::process` for WebAssembly: a command can be built, and fails to start as unsupported |
| `crates/http/src/http/no_files.rs` | `ServeFile` and `ServeDir` for WebAssembly: no file is ever found |
| `crates/http/src/http/connect_info.rs` | Axum's `ConnectInfo`, or a type of the same shape on Workers |
| `crates/wasi` | `laravel-wasi-entry`, the `wasi:http` entry: it serves an Axum router as a component, with the application on a Tokio runtime and wstd only at the edge |
| `src/entry.rs` | `laravel::main!`: `fn main` natively, the `wasi:http` export on WASI, the `fetch` export on Workers |
| `crates/workers` | `laravel-workers-entry`, the Workers entry: it serves an Axum router as a `fetch` handler, and has each request wait for the tasks it spawned |
| `crates/client/src/http/client/resolve.rs` | reqwest's resolver on WASI: it looks a name up on the calling task, where reqwest's default needs a thread from Tokio's blocking pool |
| `crates/client/src/http/client/transport.rs`, `crates/client/src/http/client/transport_wasip1.rs` | Stands in for `reqwest` on Workers and WASI Preview 1 (WCGI) until those targets support outbound HTTP |
| `crates/http/src/inertia/devtools.rs` | Uses `crate::http::connect_info::ConnectInfo` and `crate::rt::Instant` so `inertia` compiles and runs on WASI Preview 1 and Cloudflare Workers |
| `crates/core/src/crypt/{mod,hmac}.rs`, `crates/database/src/db/driver/{mysql,sqlite}.rs`, `crates/http/src/broadcast/mod.rs`, `crates/http/src/cookie/mod.rs`, `crates/http/src/defaults.rs`, `crates/http/src/http/middleware/{mod,input,spoofing}.rs`, `crates/http/src/session/{forgery,middleware,mod}.rs` | Wasm portability (`laravel_rt` timers, `host-crypto` HMAC/AES fast paths, sync middleware fast paths, feature-gated `previous_url` re-export for `laravel-wasi`) |
| `.github/workflows/wasi-ci.yml` | Fork CI workflow testing native, WASI, and Workers builds |
| `vendor/vite` | `laravel-vite-rust` 0.1.2 as published, plus `Vite::embed_manifest` and its test: a build manifest compiled into the binary, used when none is on disk. To send upstream, to `laravel/vite-rust` |
| `src/foundation/appender.rs` | `tracing-appender` for WebAssembly: lines are written as they are logged, and rotating files are refused |
| `crates/console/src/console/plain.rs` | The table styling calls for WebAssembly, where there is no terminal to style for |
| `src/foundation/bridge.rs` | The console bridge: `POST /__laravel/console` runs a command in the guest for a signed request, as laravel-wasi's `docs/contracts.md` specifies |
| `crates/core/tests/` | The discovery suite, run natively, under Wasmtime, Spin and workerd |
| `crates/database/src/db/driver/wasi.rs` | `database-wasi` internal driver adapter (`WasiConn`, `WasiRow`) executing queries, batch-only transactions, and SQLite temporal decoding over `sqlx_wasi::SqlTransport`. An idle connection is pinged only when its transport holds a session, which D1's doesn't |
| `crates/queue/src/queue/batch/store/at_once.rs` | How a batch records an ended job, and how batches are pruned, on Cloudflare D1, which can't hold a transaction open: as statements that all take effect or none do |
| `crates/queue/src/queue/batch/store/due.rs` | The callbacks that a batch's job made due, noted in the batch's own tables until they have run, so they aren't lost when a worker stops first |
| `crates/queue/src/queue/worker/slot.rs` | The slots of `queue:work`, which a job gives up while another worker still calls its batch's callbacks |
| `crates/queue/src/queue/{cloud,redis,sqs}/unreserve.rs` | How a Redis, SQS or Laravel Cloud job goes back to its queue without the attempt that a tick cut short. Their drivers are upstream's, so this can't live in laravel-wasi |
| `crates/sqlx-wasi` | `sqlx-wasi`, the Wasm SQL transport, options, and in-memory SQLite engine bridging `database-wasi` to WASI SQLite and Cloudflare D1 |
| `crates/cache/src/cache/kv.rs` | `KvStore` cache backend for WASI key-value and Cloudflare KV |
| `crates/notifications/src/mail/ses_http.rs` | SigV4-signed AWS SES HTTP mail transport for WASI and Workers |
| `tests/{cache,d7,database,notifications,queue,schedule,storage}_wasi.rs`, `tests/suite_{cache,d7,notifications,queue,schedule,storage}_wasi.rs` | WASI/Wasm integration test suites for Track C & Track D features |
| `DOORS.md` | This file |

## Fixes to send upstream

| File | Change |
|---|---|
| `crates/core/src/foundation/telemetry.rs` | Scopes `clippy::needless_pass_by_value` on `rename` when built without the `opentelemetry` feature |
| `crates/http/src/validation/mod.rs` | Passes two plain defaults to `map_or`, not `map_or_else`, as Rust 1.101's Clippy asks |
| `crates/search/src/search/sync.rs` | Searchable models are visited by index name, not in `inventory`'s per-target order |
| `crates/queue/src/queue/job.rs` | A duplicate-name error lists the types sorted, not in `inventory`'s per-target order |
| `tests/refresh_database.rs` | A test that a slot is free again while other tests start processes |
| `tests/ai.rs` | Two fake API keys are shorter, so that secret scanners don't take them for real ones |
| `crates/schedule/src/process/{mod,driver}.rs`, `tests/processes.rs` | Dropping a started process kills its process group even when its driver task hasn't run yet |
| `crates/database/src/db/driver/options.rs`, `crates/database/src/db/migrations/schema_dump.rs` | Parses PostgreSQL `hostaddr` URL query parameter into `PostgresOptions::hostaddr` for `tokio-postgres`, clears it on host-only overrides, and passes `PGHOSTADDR` to native schema tools; schema tools follow the pool's writer selection, forward `PGSSLCERT`/`PGSSLKEY` (`PGSSLROOTCERT` forwards the configured CA for `verify-ca`/`verify-full` and points to a static nonexistent path under the null device for `prefer`/`require` to suppress libpq's fallback CA check without touching temp storage), and default the database to the username as PostgreSQL does |
| `tests/database.rs` | Gates `observers_wake_only_after_the_connection_returns_to_the_pool` on `not(target_arch = "wasm32")` because it uses Tokio's `multi_thread` flavor |
| `tests/migrations.rs`, `tests/schema_dump.rs`, `tests/seeders.rs` | Uses `crate::support::process_id()` instead of `std::process::id()`, which panics on WASI |

## Moving to a new upstream release

1. `git fetch upstream --tags`, create a staging branch from `wasi`, and run `git merge --no-ff <new tag>`.
2. Resolve conflicts in the door files only; drop any carried fix the release already contains.
3. Update the release in the table above, validate locally across all targets and runtimes, and fast-forward `wasi` (no force-push).
4. In laravel-wasi, point the `framework` submodule at the new commit and open a pull request: its CI runs the native
   suite and the three-target checks.
