//! The `wasi:http` entry of laravel-wasi. It turns an Axum router into a component that
//! `wasmtime serve`, Spin and the laravel-wasi host can run.
//!
//! # One executor inside the application
//!
//! The host calls the component once per request, and [wstd](https://docs.rs/wstd) drives that call.
//! Everything the application does runs on a Tokio runtime inside it instead: the router is built
//! there, each request is handled there, and every frame of a response body is produced there, so
//! timers, sockets and tasks behave as they do natively.
//!
//! The two never mix. A wstd future is never awaited on the Tokio runtime, where nothing would wake
//! it, so the request body is read before the runtime is entered. A Tokio future is never left for
//! wstd to poll, where it would find no reactor, so the response body is pulled frame by frame
//! through the runtime.
//!
//! # What the request carries
//!
//! `wasi:http` has no peer address. A host that knows the client's address says so in a header:
//! Spin sends `spin-client-addr`. Name that header in the component's `LARAVEL_CLIENT_ADDR_HEADER`
//! environment variable, and the entry turns it into Axum's `ConnectInfo<SocketAddr>` and removes
//! it, so the application reads the address as it does behind a native listener.
//!
//! Without the variable the request has no `ConnectInfo`. Set it only under a host that always
//! writes the header itself: under any other, such as `wasmtime serve`, a client could send the
//! header and choose its own address.
//!
//! The scheme and authority are the ones the host reports, in the request's URI. `wasi:http` keeps
//! the authority out of the headers, so the entry also puts it in `Host` when that is missing.
//!
//! This crate is empty on every other target.

#![cfg(all(target_arch = "wasm32", target_os = "wasi"))]

use std::convert::Infallible;
use std::fmt::Display;
use std::net::SocketAddr;
use std::pin::Pin;
use std::sync::OnceLock;
use std::task::{Context, Poll};

use axum::Router;
use axum::extract::ConnectInfo;
use bytes::Bytes;
use http::{HeaderName, HeaderValue, Request, Response, StatusCode, header};
use http_body::{Body, Frame};
use http_body_util::BodyExt as _;
use tokio::runtime::Runtime;
use tower::ServiceExt as _;
use wstd::http::server::Responder;

#[doc(hidden)]
pub use wstd as __wstd;

/// Names the header in which the host reports the client's address, as `ip:port`.
const CLIENT_ADDR_HEADER: &str = "LARAVEL_CLIENT_ADDR_HEADER";

static RUNTIME: OnceLock<Runtime> = OnceLock::new();
static ROUTER: OnceLock<Result<Router, String>> = OnceLock::new();
static CLIENT_ADDR: OnceLock<Option<HeaderName>> = OnceLock::new();

/// The instance's Tokio runtime. It lives as long as the instance, so what the application keeps
/// between requests, such as a connection pool, keeps the reactor it was made on.
fn runtime() -> &'static Runtime {
    RUNTIME.get_or_init(|| {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("the current-thread runtime should build")
    })
}

/// Handles one `wasi:http` request with the router `boot` makes.
///
/// `boot` runs on the first request an instance receives, on the Tokio runtime, and the router is
/// kept for the requests that follow. When it fails, the failure is written to standard error and
/// every request is answered with a `500`.
///
/// [`export!`] calls this; call it yourself only to export the handler by hand.
pub fn handle<Boot, Booting, Failure>(
    request: wstd::__internal::wasip2::http::types::IncomingRequest,
    response_out: wstd::__internal::wasip2::http::types::ResponseOutparam,
    boot: Boot,
) where
    Boot: FnOnce() -> Booting,
    Booting: Future<Output = Result<Router, Failure>>,
    Failure: Display,
{
    let responder = Responder::new(response_out);
    wstd::runtime::block_on(async move {
        let request = match wstd::http::request::try_from_incoming(request) {
            Ok(request) => request,
            Err(error) => return responder.fail(error),
        };
        // Read by wstd, before the Tokio runtime is entered.
        let (parts, mut body) = request.into_parts();
        let body = match body.bytes_contents().await {
            Ok(body) => body,
            Err(error) => return responder.fail(error),
        };

        let response = respond(Request::from_parts(parts, body), boot);
        // The host closed the connection; there is no one left to tell.
        let _ = responder.respond(response).await;
    });
}

fn respond<Boot, Booting, Failure>(request: Request<Bytes>, boot: Boot) -> Response<wstd::http::Body>
where
    Boot: FnOnce() -> Booting,
    Booting: Future<Output = Result<Router, Failure>>,
    Failure: Display,
{
    let router = ROUTER.get_or_init(|| {
        runtime().block_on(boot()).map_err(|failure| {
            let failure = failure.to_string();
            eprintln!("the application failed to start: {failure}");
            failure
        })
    });
    let Ok(router) = router else {
        let mut response = Response::new(wstd::http::Body::from("The application failed to start."));
        *response.status_mut() = StatusCode::INTERNAL_SERVER_ERROR;
        response.headers_mut().insert(
            header::CONTENT_TYPE,
            HeaderValue::from_static("text/plain; charset=utf-8"),
        );
        return response;
    };

    let mut request = request.map(axum::body::Body::from);
    // `wasi:http` gives the authority apart from the headers, and hosts leave `Host` out of them.
    if !request.headers().contains_key(header::HOST)
        && let Some(authority) = request.uri().authority()
        && let Ok(host) = HeaderValue::from_str(authority.as_str())
    {
        request.headers_mut().insert(header::HOST, host);
    }
    let client_addr = CLIENT_ADDR.get_or_init(|| {
        let name = std::env::var(CLIENT_ADDR_HEADER).ok()?;
        HeaderName::try_from(name).ok()
    });
    if let Some(client_addr) = client_addr {
        // Spin 4 appends its value after one the client sent, so the host's is the last.
        let address = request
            .headers()
            .get_all(client_addr)
            .iter()
            .next_back()
            .and_then(|address| address.to_str().ok())
            .and_then(|address| address.parse::<SocketAddr>().ok());
        request.headers_mut().remove(client_addr);
        if let Some(address) = address {
            request.extensions_mut().insert(ConnectInfo(address));
        }
    }

    let response = runtime()
        .block_on(router.clone().oneshot(request))
        .unwrap_or_else(|never: Infallible| match never {});
    response.map(|body| wstd::http::Body::from_http_body(OnRuntime(body)))
}

/// A response body whose frames are produced on the Tokio runtime, whoever polls it.
struct OnRuntime(axum::body::Body);

impl Body for OnRuntime {
    type Data = Bytes;
    type Error = wstd::http::Error;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        _context: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Bytes>, Self::Error>>> {
        let frame = runtime().block_on(self.0.frame());
        Poll::Ready(frame.map(|frame| frame.map_err(wstd::http::Error::from)))
    }

    fn is_end_stream(&self) -> bool {
        self.0.is_end_stream()
    }

    fn size_hint(&self) -> http_body::SizeHint {
        self.0.size_hint()
    }
}

/// Exports `wasi:http/incoming-handler` for a router.
///
/// The argument is an expression for a future of `Result<axum::Router, E>`, where `E` is
/// `Display`. It is evaluated on the instance's first request, on the Tokio runtime. See
/// [`handle`].
///
/// A component has no `main` to run, so the macro also defines one for the compiler to find.
#[macro_export]
macro_rules! export {
    ($boot:expr) => {
        struct LaravelWasiHandler;

        impl $crate::__wstd::__internal::wasip2::exports::http::incoming_handler::Guest for LaravelWasiHandler {
            fn handle(
                request: $crate::__wstd::__internal::wasip2::http::types::IncomingRequest,
                response_out: $crate::__wstd::__internal::wasip2::http::types::ResponseOutparam,
            ) {
                $crate::handle(request, response_out, || $boot);
            }
        }

        $crate::__wstd::__internal::wasip2::http::proxy::export!(
            LaravelWasiHandler with_types_in $crate::__wstd::__internal::wasip2
        );

        fn main() {
            unreachable!("a wasi:http component is called through `handle`, not `main`")
        }
    };
}
