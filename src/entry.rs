//! [`main!`](crate::main), and what it expands to on WASI and Cloudflare Workers.

/// Defines the program's entry for the target it is built for.
///
/// Give it the application's builder:
///
/// ```ignore
/// laravel::main!(app::configure());
/// ```
///
/// Natively this is `fn main`, returning [`ApplicationBuilder::run`](crate::foundation::ApplicationBuilder::run)'s
/// exit code, so the binary runs the application's commands, `serve` among them.
///
/// For `wasm32-wasip2` it exports `wasi:http/incoming-handler`, so the component runs under
/// `wasmtime serve`, Spin and the laravel-wasi host. The application is built and booted on the
/// instance's first request and serves every request after it. A failure to start is written to
/// standard error, and each request is answered with a `500`.
///
/// For `wasm32-unknown-unknown` it exports a Cloudflare Worker's `fetch` handler, from a library
/// built as a `cdylib`. The application is built and booted on the isolate's first request, with
/// the Worker's variables and secrets as its environment.
#[macro_export]
macro_rules! main {
    ($application:expr) => {
        #[cfg(not(target_arch = "wasm32"))]
        fn main() -> ::std::process::ExitCode {
            $crate::foundation::ApplicationBuilder::run($application)
        }

        #[cfg(all(target_arch = "wasm32", target_os = "wasi", target_env = "p2"))]
        $crate::__wasi::export!($crate::__wasi::router($application));

        #[cfg(all(target_arch = "wasm32", target_os = "unknown"))]
        $crate::__workers::export!(
            |variables| $crate::__workers::router($crate::foundation::ApplicationBuilder::with_envs(
                $application,
                variables
            )),
            $crate::__workers::connect
        );
    };
}

#[cfg(target_arch = "wasm32")]
#[doc(hidden)]
pub mod guest {
    #[cfg(all(target_os = "wasi", target_env = "p2"))]
    pub use laravel_wasi_entry::export;
    #[cfg(target_os = "unknown")]
    pub use laravel_workers_entry::export;

    /// The request extension the application reads the client's address from.
    #[cfg(any(target_os = "unknown", all(target_os = "wasi", target_env = "p1")))]
    #[must_use]
    pub fn connect(address: std::net::SocketAddr) -> crate::http::connect_info::ConnectInfo<std::net::SocketAddr> {
        crate::http::connect_info::ConnectInfo(address)
    }

    use crate::error::ErrorInternals as _;
    use crate::foundation::{ApplicationBuilder, LoggingError};

    /// Builds and boots the application as `serve` does, and returns its router.
    ///
    /// # Errors
    ///
    /// Fails when the application can't be built, when its logger can't be installed, when an
    /// auth page is missing, or when it fails to boot.
    pub async fn router(application: ApplicationBuilder) -> Result<axum::Router, String> {
        let application = application.try_create().map_err(|error| error.to_string())?;
        match application.init_logging() {
            // The instance never shuts down in an orderly way, and lines are written as they are logged.
            Ok(logs) => std::mem::forget(logs),
            Err(LoggingError::AlreadyInstalled) => {}
            Err(error) => return Err(error.to_string()),
        }
        application.check_auth_pages().map_err(|error| error.to_string())?;
        application
            .boot()
            .await
            .map_err(|error| format!("{:#}", error.for_boot("the application failed to boot")))?;
        Ok(crate::foundation::bridge::mount(
            &application,
            application.clone().into_router(),
        ))
    }
}
