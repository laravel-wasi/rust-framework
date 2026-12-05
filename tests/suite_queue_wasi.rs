#![cfg(feature = "database-wasi")]

//! Queue database driver, tick-based worker, push delivery, and `/__laravel/queue/work` bridge
//! integration tests runnable on both native and `wasm32-wasip2`.

mod queue_wasi;
