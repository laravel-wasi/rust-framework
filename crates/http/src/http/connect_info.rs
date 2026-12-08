//! The address a request's connection came from. Axum sets it when it accepts the connection itself; on Cloudflare
//! Workers the host accepts connections and Axum's type isn't built, so the Workers entry sets this one.

#[cfg(not(all(target_arch = "wasm32", not(all(target_os = "wasi", target_env = "p2")))))]
pub use axum::extract::ConnectInfo;

#[cfg(all(target_arch = "wasm32", not(all(target_os = "wasi", target_env = "p2"))))]
#[derive(Clone, Copy, Debug)]
pub struct ConnectInfo<T>(pub T);
