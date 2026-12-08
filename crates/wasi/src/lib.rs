//! The `wasi:http` entry of laravel-wasi. It turns an Axum router into a component that
//! `wasmtime serve`, Spin and the laravel-wasi host can run.
//!
//! # Lean `wasi:http` fast path
//!
//! Requests are decoded directly from `wasi:http/types` without going through `wstd`'s async
//! reactor: `scheme` is never read, `authority` is only read when the `Host` header is absent,
//! and `GET`/`HEAD` requests without `Content-Length` or `Transfer-Encoding` never touch the
//! incoming body stream. Responses are driven on a single persistent Tokio `current_thread`
//! runtime; ready single-frame bodies are drained in the same `block_on` call and written via
//! `Fields::from_list` + `blocking_write_and_flush` (skipping `set_status_code` on `200 OK`).
//!
//! # What the request carries
//!
//! `wasi:http` has no peer address. A host that knows the client's address says so in a header:
//! Spin sends `spin-client-addr`. Name that header in the component's `LARAVEL_CLIENT_ADDR_HEADER`
//! environment variable, and the entry turns it into Axum's `ConnectInfo<SocketAddr>` and removes
//! it, so the application reads the address as it does behind a native listener.
//!
//! This crate is empty on every other target.

#![cfg(all(target_arch = "wasm32", target_os = "wasi", target_env = "p2"))]

use std::convert::Infallible;
use std::fmt::Display;
use std::net::SocketAddr;
use std::pin::Pin;
use std::sync::OnceLock;
use std::task::{Context, Poll, Waker};

use axum::Router;
use axum::extract::ConnectInfo;
use bytes::Bytes;
use http::{HeaderMap, HeaderName, HeaderValue, Method, Request, Response, StatusCode, Uri, header};
use http_body::Body as _;
use http_body_util::BodyExt as _;
use tokio::runtime::Runtime;
use tower::ServiceExt as _;
use wstd::__internal::wasip2::clocks::monotonic_clock;
use wstd::__internal::wasip2::http::types::{
    ErrorCode, Fields, IncomingBody, IncomingRequest, Method as WasiMethod, OutgoingBody, OutgoingResponse,
    ResponseOutparam, Scheme,
};
use wstd::__internal::wasip2::io::poll as wasi_poll;
use wstd::__internal::wasip2::io::streams::{InputStream, StreamError};

/// Threshold below which fixed-length WASI request bodies are read eagerly into a single `Bytes`
/// buffer; larger or unknown-length (chunked) bodies stream on demand through `WasiIncomingBody`.
const SMALL_BODY_FAST_PATH_MAX: usize = 64 * 1024;

/// Maximum time `WasiIncomingBody::poll_frame` waits for the next chunk before yielding back to
/// the Tokio timer wheel so route timeouts (`EnforceFuture`) still fire during stalled uploads.
const STREAM_POLL_SLICE_NS: u64 = 10_000_000;

/// On-demand streaming wrapper around a WASI 0.2 `IncomingBody` + `InputStream`.
///
/// Drops `stream` strictly before `body` so WASI resource lifetimes remain valid.
struct WasiIncomingBody {
    stream: Option<InputStream>,
    body: Option<IncomingBody>,
    remaining_hint: Option<u64>,
}

// SAFETY: `wasm32-wasip2` without threads is single-threaded; the WASI handles never cross threads.
unsafe impl Send for WasiIncomingBody {}

impl Drop for WasiIncomingBody {
    fn drop(&mut self) {
        self.stream.take();
        self.body.take();
    }
}

impl http_body::Body for WasiIncomingBody {
    type Data = Bytes;
    type Error = std::io::Error;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<http_body::Frame<Self::Data>, Self::Error>>> {
        let Some(stream) = self.stream.as_ref() else {
            return Poll::Ready(None);
        };
        match stream.read(64 * 1024) {
            Ok(chunk) if !chunk.is_empty() => {
                if let Some(rem) = self.remaining_hint.as_mut() {
                    *rem = rem.saturating_sub(chunk.len() as u64);
                }
                Poll::Ready(Some(Ok(http_body::Frame::data(Bytes::from(chunk)))))
            }
            Ok(_) => {
                // No bytes buffered yet: wait up to `STREAM_POLL_SLICE_NS` for either the stream
                // or the slice timer, then yield `Poll::Pending` so Tokio's timer wheel can fire
                // route deadlines (e.g. `EnforceFuture`) during slow/stalled uploads.
                let stream_ready = stream.subscribe();
                let slice_timer = monotonic_clock::subscribe_duration(STREAM_POLL_SLICE_NS);
                let _ = wasi_poll::poll(&[&stream_ready, &slice_timer]);
                drop(stream_ready);
                drop(slice_timer);
                cx.waker().wake_by_ref();
                Poll::Pending
            }
            Err(StreamError::Closed) => {
                self.stream.take();
                self.body.take();
                self.remaining_hint = Some(0);
                Poll::Ready(None)
            }
            Err(StreamError::LastOperationFailed(err)) => {
                self.stream.take();
                self.body.take();
                Poll::Ready(Some(Err(std::io::Error::other(err.to_debug_string()))))
            }
        }
    }

    fn is_end_stream(&self) -> bool {
        self.stream.is_none()
    }

    fn size_hint(&self) -> http_body::SizeHint {
        let mut hint = http_body::SizeHint::new();
        if let Some(rem) = self.remaining_hint {
            hint.set_exact(rem);
        }
        hint
    }
}

fn stream_incoming_body(request: &IncomingRequest, declared_len: Option<usize>) -> Result<axum::body::Body, ErrorCode> {
    let body = request
        .consume()
        .map_err(|()| ErrorCode::InternalError(Some("incoming body already consumed".into())))?;
    let stream = body
        .stream()
        .map_err(|()| ErrorCode::InternalError(Some("incoming body stream unavailable".into())))?;
    Ok(axum::body::Body::new(WasiIncomingBody {
        stream: Some(stream),
        body: Some(body),
        remaining_hint: declared_len.map(|n| n as u64),
    }))
}

#[doc(hidden)]
pub use wstd as __wstd;

/// Names the header in which the host reports the client's address, as `ip:port`.
const CLIENT_ADDR_HEADER: &str = "LARAVEL_CLIENT_ADDR_HEADER";

/// Maximum chunk accepted by `wasi:io/streams.output-stream#blocking-write-and-flush`.
const WASI_WRITE_CHUNK: usize = 4096;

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

fn convert_method(method: WasiMethod) -> Method {
    match method {
        WasiMethod::Get => Method::GET,
        WasiMethod::Head => Method::HEAD,
        WasiMethod::Post => Method::POST,
        WasiMethod::Put => Method::PUT,
        WasiMethod::Delete => Method::DELETE,
        WasiMethod::Connect => Method::CONNECT,
        WasiMethod::Options => Method::OPTIONS,
        WasiMethod::Trace => Method::TRACE,
        WasiMethod::Patch => Method::PATCH,
        WasiMethod::Other(name) => Method::from_bytes(name.as_bytes()).unwrap_or(Method::GET),
    }
}

fn read_incoming_body(request: &IncomingRequest) -> Result<Bytes, ErrorCode> {
    let body = request
        .consume()
        .map_err(|()| ErrorCode::InternalError(Some("incoming body already consumed".into())))?;
    let stream = body
        .stream()
        .map_err(|()| ErrorCode::InternalError(Some("incoming body stream unavailable".into())))?;

    let mut first: Option<Vec<u8>> = None;
    let mut buf: Vec<u8> = Vec::new();
    loop {
        match stream.blocking_read(64 * 1024) {
            Ok(chunk) if chunk.is_empty() => continue,
            Ok(chunk) => {
                if let Some(prev) = first.take() {
                    buf = prev;
                    buf.extend_from_slice(&chunk);
                } else if buf.is_empty() {
                    first = Some(chunk);
                } else {
                    buf.extend_from_slice(&chunk);
                }
            }
            Err(StreamError::Closed) => break,
            Err(StreamError::LastOperationFailed(_)) => {
                return Err(ErrorCode::HttpRequestBodySize(None));
            }
        }
    }
    drop(stream);
    drop(body);

    Ok(match first {
        Some(single) => Bytes::from(single),
        None if buf.is_empty() => Bytes::new(),
        None => Bytes::from(buf),
    })
}

fn decode_request(incoming: IncomingRequest) -> Result<Request<axum::body::Body>, ErrorCode> {
    let method = convert_method(incoming.method());
    let path = incoming.path_with_query().unwrap_or_else(|| "/".to_owned());

    let entries = incoming.headers().entries();
    let mut headers = HeaderMap::with_capacity(entries.len() + 1);
    for (name, value) in entries {
        if let (Ok(name), Ok(value)) = (HeaderName::from_bytes(name.as_bytes()), HeaderValue::from_bytes(&value)) {
            headers.append(name, value);
        }
    }

    let authority = if !headers.contains_key(header::HOST) {
        let auth = incoming.authority();
        if let Some(ref authority) = auth
            && let Ok(host) = HeaderValue::from_str(authority)
        {
            headers.insert(header::HOST, host);
        }
        auth
    } else {
        None
    };

    // Preserve non-HTTP schemes (e.g. HTTPS) on the request URI so `lazy_origin` and signed URL
    // verification see the real scheme when no trusted forwarded-proto header is present.
    let scheme_str = match incoming.scheme() {
        Some(Scheme::Https) => Some("https".to_owned()),
        Some(Scheme::Other(other)) if !other.eq_ignore_ascii_case("http") => Some(other),
        _ => None,
    };
    let uri = if path == "*" {
        Uri::try_from("*").map_err(|_| ErrorCode::HttpRequestUriInvalid)?
    } else if let Some(scheme) = scheme_str {
        let host = authority
            .as_deref()
            .or_else(|| headers.get(header::HOST).and_then(|v| v.to_str().ok()));
        if let Some(host) = host {
            let full = if path.starts_with('/') {
                format!("{scheme}://{host}{path}")
            } else {
                format!("{scheme}://{host}/{path}")
            };
            Uri::try_from(full).map_err(|_| ErrorCode::HttpRequestUriInvalid)?
        } else {
            Uri::try_from(path.as_str()).map_err(|_| ErrorCode::HttpRequestUriInvalid)?
        }
    } else {
        Uri::try_from(path.as_str()).map_err(|_| ErrorCode::HttpRequestUriInvalid)?
    };

    let declared_len = headers
        .get(header::CONTENT_LENGTH)
        .and_then(|v| v.to_str().ok())
        .and_then(|s| s.parse::<usize>().ok());

    let has_body = (!matches!(method, Method::GET | Method::HEAD) && declared_len != Some(0))
        || declared_len.is_some_and(|n| n > 0)
        || headers.contains_key(header::TRANSFER_ENCODING);
    let body = if !has_body {
        axum::body::Body::empty()
    } else if declared_len.is_some_and(|len| len <= SMALL_BODY_FAST_PATH_MAX) {
        axum::body::Body::from(read_incoming_body(&incoming)?)
    } else {
        stream_incoming_body(&incoming, declared_len)?
    };

    let mut request = Request::new(body);
    *request.method_mut() = method;
    *request.uri_mut() = uri;
    *request.headers_mut() = headers;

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

    drop(incoming);
    Ok(request)
}

fn write_chunked(stream: &wstd::__internal::wasip2::io::streams::OutputStream, bytes: &[u8]) -> bool {
    for chunk in bytes.chunks(WASI_WRITE_CHUNK) {
        if stream.blocking_write_and_flush(chunk).is_err() {
            return false;
        }
    }
    true
}

fn send_error_response(response_out: ResponseOutparam, status: StatusCode, body_text: &'static str) {
    let fields = Fields::from_list(&[("content-type".to_owned(), b"text/plain; charset=utf-8".to_vec())]);
    let Ok(fields) = fields else {
        ResponseOutparam::set(response_out, Err(ErrorCode::InternalError(None)));
        return;
    };
    let response = OutgoingResponse::new(fields);
    if status != StatusCode::OK && response.set_status_code(status.as_u16()).is_err() {
        ResponseOutparam::set(response_out, Err(ErrorCode::InternalError(None)));
        return;
    }
    let Ok(out_body) = response.body() else {
        ResponseOutparam::set(response_out, Err(ErrorCode::InternalError(None)));
        return;
    };
    let Ok(stream) = out_body.write() else {
        ResponseOutparam::set(response_out, Err(ErrorCode::InternalError(None)));
        return;
    };
    ResponseOutparam::set(response_out, Ok(response));
    let ok = write_chunked(&stream, body_text.as_bytes());
    drop(stream);
    if ok {
        let _ = OutgoingBody::finish(out_body, None);
    }
}

enum ResolvedBody {
    Empty,
    Single(Bytes),
    Streaming(Option<Bytes>, axum::body::Body),
    Failed,
}

/// Handles one `wasi:http` request with the router `boot` makes.
///
/// `boot` runs on the first request an instance receives, on the Tokio runtime, and the router is
/// kept for the requests that follow. When it fails, the failure is written to standard error and
/// every request is answered with a `500`.
///
/// [`export!`] calls this; call it yourself only to export the handler by hand.
pub fn handle<Boot, Booting, Failure>(request: IncomingRequest, response_out: ResponseOutparam, boot: Boot)
where
    Boot: FnOnce() -> Booting,
    Booting: Future<Output = Result<Router, Failure>>,
    Failure: Display,
{
    let request = match decode_request(request) {
        Ok(request) => request,
        Err(error) => {
            ResponseOutparam::set(response_out, Err(error));
            return;
        }
    };

    let rt = runtime();
    let router = ROUTER.get_or_init(|| {
        rt.block_on(boot()).map_err(|failure| {
            let failure = failure.to_string();
            eprintln!("the application failed to start: {failure}");
            failure
        })
    });
    let Ok(router) = router else {
        send_error_response(
            response_out,
            StatusCode::INTERNAL_SERVER_ERROR,
            "The application failed to start.",
        );
        return;
    };

    let response: Response<axum::body::Body> = {
        let mut fut = std::pin::pin!(router.clone().oneshot(request));
        let mut cx = Context::from_waker(Waker::noop());
        let first = {
            let _guard = rt.enter();
            fut.as_mut().poll(&mut cx)
        };
        match first {
            Poll::Ready(res) => res,
            Poll::Pending => rt.block_on(fut),
        }
        .unwrap_or_else(|never: Infallible| match never {})
    };
    let (parts, mut body) = response.into_parts();
    let resolved_body = if body.is_end_stream() {
        ResolvedBody::Empty
    } else {
        // Probe synchronously with a noop waker inside the Tokio runtime context so ready responses
        // take the single-frame fast path while lazy streams that register timers don't panic.
        let _guard = rt.enter();
        let mut cx = Context::from_waker(Waker::noop());
        match Pin::new(&mut body).poll_frame(&mut cx) {
            Poll::Ready(None) => ResolvedBody::Empty,
            Poll::Ready(Some(Ok(frame))) => {
                let first = frame.into_data().ok();
                if body.is_end_stream() {
                    match first {
                        Some(bytes) if !bytes.is_empty() => ResolvedBody::Single(bytes),
                        _ => ResolvedBody::Empty,
                    }
                } else {
                    ResolvedBody::Streaming(first, body)
                }
            }
            Poll::Ready(Some(Err(_))) => ResolvedBody::Failed,
            Poll::Pending => ResolvedBody::Streaming(None, body),
        }
    };

    if matches!(resolved_body, ResolvedBody::Failed) {
        ResponseOutparam::set(response_out, Err(ErrorCode::InternalError(None)));
        return;
    }

    let mut fields_list = Vec::with_capacity(parts.headers.len());
    for (name, value) in &parts.headers {
        fields_list.push((name.as_str().to_owned(), value.as_bytes().to_vec()));
    }
    let Ok(fields) = Fields::from_list(&fields_list) else {
        ResponseOutparam::set(response_out, Err(ErrorCode::InternalError(None)));
        return;
    };

    let outgoing = OutgoingResponse::new(fields);
    if parts.status != StatusCode::OK && outgoing.set_status_code(parts.status.as_u16()).is_err() {
        ResponseOutparam::set(response_out, Err(ErrorCode::InternalError(None)));
        return;
    }
    let Ok(out_body) = outgoing.body() else {
        ResponseOutparam::set(response_out, Err(ErrorCode::InternalError(None)));
        return;
    };
    let Ok(stream) = out_body.write() else {
        ResponseOutparam::set(response_out, Err(ErrorCode::InternalError(None)));
        return;
    };
    ResponseOutparam::set(response_out, Ok(outgoing));

    let mut ok = true;
    match resolved_body {
        ResolvedBody::Empty => {}
        ResolvedBody::Single(bytes) => {
            ok = write_chunked(&stream, &bytes);
        }
        ResolvedBody::Streaming(first, mut body) => {
            if let Some(bytes) = first
                && !bytes.is_empty()
            {
                ok = write_chunked(&stream, &bytes);
            }
            while ok {
                match rt.block_on(body.frame()) {
                    Some(Ok(frame)) => {
                        if let Ok(bytes) = frame.into_data()
                            && !bytes.is_empty()
                        {
                            ok = write_chunked(&stream, &bytes);
                        }
                    }
                    Some(Err(_)) => {
                        ok = false;
                        break;
                    }
                    None => break,
                }
            }
        }
        ResolvedBody::Failed => unreachable!(),
    }

    drop(stream);
    if ok {
        let _ = OutgoingBody::finish(out_body, None);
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
