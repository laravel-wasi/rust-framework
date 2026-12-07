//! The Cloudflare Workers entry of laravel-wasi. It turns an Axum router into a Worker's `fetch`
//! handler.
//!
//! # One thread, and futures that aren't `Send`
//!
//! A Worker runs on the isolate's one thread, and JavaScript drives it: each request is a promise,
//! and there is no Tokio runtime. The router's own future is awaited inside that promise, so it
//! needs no `Send`.
//!
//! Axum still asks every handler for a `Send` future, and a future that holds a JavaScript value,
//! such as a call to a binding or to `fetch`, isn't one. Wrap such a future in
//! [`worker::send::SendFuture`], and a value in [`worker::send::SendWrapper`]: both are sound on
//! one thread, and both panic if they are ever touched from another.
//!
//! # Work that outlives the response
//!
//! Workers stops what a request started once its response is done. The entry tells each request to
//! wait until the tasks [spawned](laravel_rt::spawn) while it was handled have finished, so a detached
//! task gets to finish, for as long as Workers lets a request wait: about 30 seconds after the response.
//!
//! # What the request carries
//!
//! Cloudflare writes the client's address in `CF-Connecting-IP` and replaces any value the client
//! sent, so the entry turns it into `ConnectInfo<SocketAddr>` with port `0`. The request and
//! response bodies are streamed when needed, and use direct Web API buffers (`Uint8Array::view` /
//! `arrayBuffer`) for ready single-buffer payloads to avoid per-request `ReadableStream` overhead.
//! The bindings are in the request's extensions as a [`worker::Env`], behind a
//! [`worker::send::SendWrapper`].
//!
//! This crate is empty on every other target.

#![cfg(all(target_arch = "wasm32", target_os = "unknown"))]

use std::convert::Infallible;
use std::fmt::Display;
use std::net::{IpAddr, SocketAddr};
use std::pin::Pin;
use std::sync::Once;
use std::task::{Context, Poll, Waker};

use axum::Router;
use bytes::Bytes;
use http::{HeaderMap, HeaderName, HeaderValue, Method, Request, Response, StatusCode, Uri, header};
use http_body::Body as _;
use tokio::sync::OnceCell;
use tower::ServiceExt as _;
use worker::send::SendWrapper;
use worker::wasm_bindgen::{JsCast as _, JsValue};
use worker::{Env, js_sys, wasm_bindgen_futures, web_sys, worker_sys};

#[doc(hidden)]
pub use worker as __worker;

static PANICS: Once = Once::new();
static ROUTER: OnceCell<Result<Router, String>> = OnceCell::const_new();

mod js_headers_bridge {
    use worker::wasm_bindgen::JsValue;
    use worker::wasm_bindgen::prelude::wasm_bindgen;

    #[wasm_bindgen(
        wasm_bindgen = worker::wasm_bindgen,
        inline_js = "
export function flatten_web_headers(h) {
  let out = '';
  for (const [k, v] of h) out += k + '\\0' + v + '\\0';
  return out;
}
export function build_web_response(status, flat_headers, body) {
  const h = new Headers();
  if (flat_headers.length > 0) {
    const parts = flat_headers.split('\\0');
    for (let i = 0; i + 1 < parts.length; i += 2) {
      const k = parts[i];
      if (k.length === 0) break;
      h.append(k, parts[i + 1]);
    }
  }
  return new Response(body, { status, headers: h });
}
"
    )]
    extern "C" {
        pub(crate) fn flatten_web_headers(h: &worker::web_sys::Headers) -> String;
        #[wasm_bindgen(catch)]
        pub(crate) fn build_web_response(
            status: u16,
            flat_headers: &str,
            body: JsValue,
        ) -> Result<worker::web_sys::Response, JsValue>;
    }
}

/// The bindings that are plain text, which are the Worker's variables and secrets.
#[must_use]
pub fn variables(env: &Env) -> Vec<(String, String)> {
    js_sys::Object::entries(env.unchecked_ref())
        .iter()
        .filter_map(|entry| {
            let entry: js_sys::Array = entry.unchecked_into();
            Some((entry.get(0).as_string()?, entry.get(1).as_string()?))
        })
        .collect()
}

/// Handles one `fetch` event with the router `boot` makes.
///
/// `boot` runs on the first request an isolate receives, and the router is kept for the requests
/// that follow. When it fails, the failure is written to the console and every request is answered
/// with a `500`.
///
/// `connect` turns the client's address into the request extension the application reads it from.
///
/// [`export!`] calls this; call it yourself only to export the handler by hand.
pub async fn handle<Boot, Booting, Failure, Connect, Connected>(
    request: web_sys::Request,
    env: Env,
    context: worker_sys::Context,
    boot: Boot,
    connect: Connect,
) -> web_sys::Response
where
    Boot: FnOnce(Vec<(String, String)>) -> Booting,
    Booting: Future<Output = Result<Router, Failure>>,
    Failure: Display,
    Connect: FnOnce(SocketAddr) -> Connected,
    Connected: Clone + Send + Sync + 'static,
{
    // A panic aborts the isolate's instance, and the console is the only place it can be read.
    PANICS.call_once(|| std::panic::set_hook(Box::new(|panic| worker::console_error!("{panic}"))));
    let tasks = laravel_rt::TaskScope::new();
    let response = tasks.run(respond(request, env, boot, connect)).await;
    // Skip registering a JS waitUntil promise on the common path where no detached task was spawned.
    if !tasks.is_idle() {
        let context = worker::Context::new(context);
        context.wait_until(tasks.idle());
    }
    response
}

async fn decode_request(request: web_sys::Request) -> Result<Request<axum::body::Body>, String> {
    let method_str = request.method();
    let method = Method::from_bytes(method_str.as_bytes()).map_err(|e| e.to_string())?;
    let url = request.url();
    let uri: Uri = url.parse().map_err(|e: http::uri::InvalidUri| e.to_string())?;

    let flat = js_headers_bridge::flatten_web_headers(&request.headers());
    let mut headers = HeaderMap::new();
    let mut parts = flat.split('\0');
    while let (Some(key), Some(val)) = (parts.next(), parts.next()) {
        if key.is_empty() {
            break;
        }
        if let (Ok(name), Ok(value)) = (HeaderName::from_bytes(key.as_bytes()), HeaderValue::from_str(val)) {
            headers.append(name, value);
        }
    }

    const SMALL_BODY_FAST_PATH_MAX: usize = 64 * 1024;
    let content_length = headers
        .get(header::CONTENT_LENGTH)
        .and_then(|v| v.to_str().ok())
        .and_then(|s| s.parse::<usize>().ok());

    let body = if matches!(method, Method::GET | Method::HEAD) || request.body().is_none() || content_length == Some(0)
    {
        axum::body::Body::empty()
    } else if content_length.is_some_and(|len| len <= SMALL_BODY_FAST_PATH_MAX) {
        // Read small fixed-length request bodies via a single `arrayBuffer()` call instead of
        // constructing a JS ReadableStream reader bridge; larger or unknown-length uploads stream
        // directly so middleware like `LimitUploads` can reject them before buffering.
        match request.array_buffer() {
            Ok(promise) => {
                let value = wasm_bindgen_futures::JsFuture::from(promise)
                    .await
                    .map_err(|err| format!("{err:?}"))?;
                let array = js_sys::Uint8Array::new(&value);
                let mut buf = vec![0u8; array.byte_length() as usize];
                array.copy_to(&mut buf);
                axum::body::Body::from(Bytes::from(buf))
            }
            Err(_) => {
                if let Some(stream) = request.body() {
                    axum::body::Body::new(worker::Body::new(stream))
                } else {
                    axum::body::Body::empty()
                }
            }
        }
    } else if let Some(stream) = request.body() {
        axum::body::Body::new(worker::Body::new(stream))
    } else {
        axum::body::Body::empty()
    };

    let mut builder = Request::builder().method(method).uri(uri);
    if let Some(map) = builder.headers_mut() {
        *map = headers;
    }
    builder.body(body).map_err(|e| e.to_string())
}

/// Sync-first Cloudflare Workers `fetch` entrypoint.
///
/// When the router is already initialized and the request needs no async body read, this polls
/// the handler once synchronously and returns a `web_sys::Response` directly as a [`JsValue`]
/// (skipping JS `Promise` allocation and a microtask hop). Cold boot, async bodies, and async
/// handlers transparently fall back to a `Promise<Response>`.
pub fn handle_js<Boot, Booting, Failure, Connect, Connected>(
    request: web_sys::Request,
    env: Env,
    context: worker_sys::Context,
    boot: Boot,
    connect: Connect,
) -> JsValue
where
    Boot: FnOnce(Vec<(String, String)>) -> Booting + 'static,
    Booting: Future<Output = Result<Router, Failure>> + 'static,
    Failure: Display + 'static,
    Connect: FnOnce(SocketAddr) -> Connected + 'static,
    Connected: Clone + Send + Sync + 'static,
{
    PANICS.call_once(|| std::panic::set_hook(Box::new(|panic| worker::console_error!("{panic}"))));
    let can_try_sync = ROUTER.initialized()
        && (request.body().is_none() || {
            let m = request.method();
            m == "GET" || m == "HEAD"
        });
    let mut fut = Box::pin(handle(request, env, context, boot, connect));
    if can_try_sync {
        let mut cx = Context::from_waker(Waker::noop());
        if let Poll::Ready(response) = fut.as_mut().poll(&mut cx) {
            return response.into();
        }
    }
    wasm_bindgen_futures::future_to_promise(async move { Ok(fut.await.into()) }).into()
}

fn build_web_response(
    status: StatusCode,
    headers: &HeaderMap,
    body: Option<&[u8]>,
) -> Result<web_sys::Response, JsValue> {
    let mut flat = String::with_capacity(headers.len() * 32);
    for (name, value) in headers {
        if let Ok(val) = std::str::from_utf8(value.as_bytes()) {
            flat.push_str(name.as_str());
            flat.push('\0');
            flat.push_str(val);
            flat.push('\0');
        }
    }
    // Create the `Uint8Array::view` ONLY after all Wasm allocations (`flat`) have completed so
    // linear memory cannot grow and detach the view before JS `new Response(...)` copies it.
    let body_js = match body {
        Some(bytes) if !bytes.is_empty() => {
            // SAFETY: no Wasm heap allocation occurs between `view` creation and
            // `js_headers_bridge::build_web_response`, which synchronously copies the bytes into
            // V8's Response buffer before returning.
            unsafe { js_sys::Uint8Array::view(bytes) }.into()
        }
        _ => JsValue::NULL,
    };
    js_headers_bridge::build_web_response(status.as_u16(), &flat, body_js)
}

fn encode_response(response: Response<axum::body::Body>, is_head: bool) -> web_sys::Response {
    let (parts, mut body) = response.into_parts();
    let status = parts.status;

    let allows_body =
        !status.is_informational() && status != StatusCode::NO_CONTENT && status != StatusCode::NOT_MODIFIED;

    // Fast path: probe the body synchronously with a noop waker. Almost all Axum/Inertia/JSON/static
    // responses are a single ready `Bytes` buffer and avoid creating a JS `ReadableStream`, and
    // cross the Wasm->JS boundary once via `build_web_response`.
    if is_head || !allows_body || body.is_end_stream() {
        if let Ok(resp) = build_web_response(status, &parts.headers, None) {
            return resp;
        }
    } else {
        let mut cx = Context::from_waker(Waker::noop());
        if let Poll::Ready(first) = Pin::new(&mut body).poll_frame(&mut cx) {
            match first {
                None => {
                    if let Ok(resp) = build_web_response(status, &parts.headers, None) {
                        return resp;
                    }
                }
                Some(Ok(frame)) if body.is_end_stream() => match frame.into_data() {
                    Ok(bytes) => {
                        if let Ok(resp) = build_web_response(status, &parts.headers, Some(&bytes)) {
                            return resp;
                        }
                        let rebuilt = Response::from_parts(parts, axum::body::Body::from(bytes));
                        return worker::response_to_wasm(rebuilt).unwrap_or_else(|error| {
                            worker::console_error!("the response couldn't be sent: {error}");
                            plain(StatusCode::INTERNAL_SERVER_ERROR, "Internal Server Error")
                        });
                    }
                    Err(frame) => {
                        let rebuilt = Response::from_parts(
                            parts,
                            axum::body::Body::new(PrependBody {
                                first: Some(Ok(frame)),
                                rest: body,
                            }),
                        );
                        return worker::response_to_wasm(rebuilt).unwrap_or_else(|error| {
                            worker::console_error!("the response couldn't be sent: {error}");
                            plain(StatusCode::INTERNAL_SERVER_ERROR, "Internal Server Error")
                        });
                    }
                },
                Some(Ok(frame)) => {
                    // Multi-frame body: reassemble into a streaming response via `worker`.
                    let rebuilt = Response::from_parts(
                        parts,
                        axum::body::Body::new(PrependBody {
                            first: Some(Ok(frame)),
                            rest: body,
                        }),
                    );
                    return worker::response_to_wasm(rebuilt).unwrap_or_else(|error| {
                        worker::console_error!("the response couldn't be sent: {error}");
                        plain(StatusCode::INTERNAL_SERVER_ERROR, "Internal Server Error")
                    });
                }
                Some(Err(error)) => {
                    worker::console_error!("the response body failed: {error}");
                    return plain(StatusCode::INTERNAL_SERVER_ERROR, "Internal Server Error");
                }
            }
        }
    }

    let rebuilt = Response::from_parts(parts, body);
    worker::response_to_wasm(rebuilt).unwrap_or_else(|error| {
        worker::console_error!("the response couldn't be sent: {error}");
        plain(StatusCode::INTERNAL_SERVER_ERROR, "Internal Server Error")
    })
}

struct PrependBody {
    first: Option<Result<http_body::Frame<Bytes>, axum::Error>>,
    rest: axum::body::Body,
}

impl http_body::Body for PrependBody {
    type Data = Bytes;
    type Error = axum::Error;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<http_body::Frame<Self::Data>, Self::Error>>> {
        if let Some(first) = self.first.take() {
            return Poll::Ready(Some(first));
        }
        Pin::new(&mut self.rest).poll_frame(cx)
    }

    fn is_end_stream(&self) -> bool {
        self.first.is_none() && self.rest.is_end_stream()
    }
}

async fn respond<Boot, Booting, Failure, Connect, Connected>(
    request: web_sys::Request,
    env: Env,
    boot: Boot,
    connect: Connect,
) -> web_sys::Response
where
    Boot: FnOnce(Vec<(String, String)>) -> Booting,
    Booting: Future<Output = Result<Router, Failure>>,
    Failure: Display,
    Connect: FnOnce(SocketAddr) -> Connected,
    Connected: Clone + Send + Sync + 'static,
{
    let router = ROUTER
        .get_or_init(|| async {
            boot(variables(&env)).await.map_err(|failure| {
                let failure = failure.to_string();
                worker::console_error!("the application failed to start: {failure}");
                failure
            })
        })
        .await;
    let Ok(router) = router else {
        return plain(StatusCode::INTERNAL_SERVER_ERROR, "The application failed to start.");
    };

    let mut request = match decode_request(request).await {
        Ok(request) => request,
        Err(error) => {
            worker::console_error!("the request couldn't be read: {error}");
            return plain(StatusCode::BAD_REQUEST, "Bad Request");
        }
    };
    let is_head = *request.method() == Method::HEAD;
    let address = request
        .headers()
        .get("cf-connecting-ip")
        .and_then(|address| address.to_str().ok())
        .and_then(|address| address.parse::<IpAddr>().ok());
    if let Some(address) = address {
        request.extensions_mut().insert(connect(SocketAddr::new(address, 0)));
    }
    request.extensions_mut().insert(SendWrapper::new(env));

    let response = router
        .clone()
        .oneshot(request)
        .await
        .unwrap_or_else(|never: Infallible| match never {});
    encode_response(response, is_head)
}

fn plain(status: StatusCode, body: &'static str) -> web_sys::Response {
    let mut headers = HeaderMap::new();
    headers.insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("text/plain; charset=utf-8"),
    );
    if let Ok(resp) = build_web_response(status, &headers, Some(body.as_bytes())) {
        return resp;
    }
    let mut response = Response::new(axum::body::Body::from(body));
    *response.status_mut() = status;
    response.headers_mut().insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("text/plain; charset=utf-8"),
    );
    worker::response_to_wasm(response).expect("a plain response should convert")
}

#[doc(hidden)]
#[must_use]
pub fn into_js(response: web_sys::Response) -> JsValue {
    response.into()
}

/// Exports the Worker's `fetch` handler for a router.
///
/// `$boot` is a function from the Worker's [`variables`] to a future of `Result<axum::Router, E>`,
/// where `E` is `Display`, and `$connect` one from a `SocketAddr` to a request extension. See
/// [`handle`].
// rustfmt indents the attribute's arguments further each time it runs.
#[rustfmt::skip]
#[macro_export]
macro_rules! export {
    ($boot:expr, $connect:expr) => {
        mod __laravel_workers_fetch {
            use $crate::__worker::wasm_bindgen::prelude::wasm_bindgen;

            #[allow(unused_imports)]
            use super::*;

            #[wasm_bindgen(
                wasm_bindgen = $crate::__worker::wasm_bindgen,
                wasm_bindgen_futures = $crate::__worker::wasm_bindgen_futures,
                js_sys = $crate::__worker::js_sys
            )]
            pub fn fetch(
                request: $crate::__worker::web_sys::Request,
                env: $crate::__worker::Env,
                context: $crate::__worker::worker_sys::Context,
            ) -> $crate::__worker::wasm_bindgen::JsValue
            {
                $crate::handle_js(request, env, context, $boot, $connect)
            }
        }
    };
}
