//! The async runtime under the framework: Tokio natively and on WASI, and `laravel_rt` on Cloudflare
//! Workers, where Tokio's runtime, its timers, and the standard clocks all panic.
//!
//! The rest of this crate spawns, sleeps, and reads the clock through here, so native builds keep
//! Tokio's own types in the public API.

use std::time::{Duration, SystemTime};

/// The clock that measures how long work took. `std`'s panics on Workers.
#[cfg(all(target_arch = "wasm32", not(target_os = "wasi")))]
pub use laravel_rt::Instant;
pub use laravel_rt::fs;
pub use laravel_rt::process;
#[cfg(all(target_arch = "wasm32", not(target_os = "wasi")))]
pub use laravel_rt::{JoinError, JoinHandle, sleep, spawn, timeout};
pub use laravel_rt::{process_id, temp_dir};
#[cfg(not(all(target_arch = "wasm32", not(target_os = "wasi"))))]
pub use std::time::Instant;
#[cfg(not(all(target_arch = "wasm32", not(target_os = "wasi"))))]
pub use tokio::{
    runtime::Handle,
    spawn,
    task::{JoinError, JoinHandle},
    time::{sleep, timeout},
};

/// Runs a synchronous closure off the async threads where there are any. WebAssembly has one
/// thread, so there the closure runs on it, and other tasks wait until it returns.
pub fn spawn_blocking<F, T>(function: F) -> JoinHandle<T>
where
    F: FnOnce() -> T + Send + 'static,
    T: Send + 'static,
{
    #[cfg(not(target_arch = "wasm32"))]
    {
        tokio::task::spawn_blocking(function)
    }
    #[cfg(all(target_arch = "wasm32", target_os = "wasi"))]
    {
        tokio::spawn(async move { function() })
    }
    #[cfg(all(target_arch = "wasm32", not(target_os = "wasi")))]
    {
        laravel_rt::spawn_blocking(function)
    }
}

/// The wall-clock time.
pub fn system_time() -> SystemTime {
    laravel_rt::system_time()
}

/// Whether a timer can wait for `duration`, which rules out one that overflows the clock.
pub fn can_wait_for(duration: Duration) -> bool {
    laravel_rt::now().checked_add(duration).is_some()
}

/// The runtime that tasks are spawned on. A Workers isolate has exactly one, and it is always
/// running.
#[cfg(all(target_arch = "wasm32", not(target_os = "wasi")))]
#[derive(Clone, Copy, Debug)]
pub struct Handle;

#[cfg(all(target_arch = "wasm32", not(target_os = "wasi")))]
impl Handle {
    #[allow(
        clippy::unnecessary_wraps,
        reason = "Tokio's `Handle::try_current` fails outside a runtime"
    )]
    pub fn try_current() -> Result<Self, std::convert::Infallible> {
        Ok(Self)
    }

    #[allow(clippy::unused_self, reason = "Tokio's `Handle::spawn` takes the handle")]
    pub fn spawn<F>(&self, future: F) -> JoinHandle<F::Output>
    where
        F: Future + Send + 'static,
        F::Output: Send + 'static,
    {
        spawn(future)
    }
}
