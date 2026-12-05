//! Cache, KV store, and rate-limiting integration tests runnable on both native and `wasm32-wasip2`.

#[cfg(target_arch = "wasm32")]
#[allow(dead_code)]
mod support;

#[cfg(target_arch = "wasm32")]
mod cache;
#[cfg(feature = "database-wasi")]
mod cache_wasi;
