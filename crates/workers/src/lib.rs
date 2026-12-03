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
//! response bodies are streamed. The bindings are in the request's extensions as a
//! [`worker::Env`], behind a [`worker::send::SendWrapper`].
//!
//! This crate is empty on every other target.

#![cfg(all(target_arch = "wasm32", target_os = "unknown"))]

use std::convert::Infallible;
use std::fmt::Display;
use std::net::{IpAddr, SocketAddr};
use std::sync::Once;

use axum::Router;
use http::{HeaderValue, Response, StatusCode, header};
use tokio::sync::OnceCell;
use tower::ServiceExt as _;
use worker::send::SendWrapper;
use worker::wasm_bindgen::{JsCast as _, JsValue};
use worker::{Env, js_sys, web_sys, worker_sys};

#[doc(hidden)]
pub use worker as __worker;

static PANICS: Once = Once::new();
static ROUTER: OnceCell<Result<Router, String>> = OnceCell::const_new();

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
    let context = worker::Context::new(context);
    let tasks = laravel_rt::TaskScope::new();
    let response = tasks.run(respond(request, env, boot, connect)).await;
    // A request may wait only for work of its own: for another request's, Workers calls it hung.
    context.wait_until(tasks.idle());
    response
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

    let mut request = match worker::request_from_wasm(request) {
        Ok(request) => request.map(axum::body::Body::new),
        Err(error) => {
            worker::console_error!("the request couldn't be read: {error}");
            return plain(StatusCode::BAD_REQUEST, "Bad Request");
        }
    };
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
    worker::response_to_wasm(response).unwrap_or_else(|error| {
        worker::console_error!("the response couldn't be sent: {error}");
        plain(StatusCode::INTERNAL_SERVER_ERROR, "Internal Server Error")
    })
}

fn plain(status: StatusCode, body: &'static str) -> web_sys::Response {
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
            pub async fn fetch(
                request: $crate::__worker::web_sys::Request,
                env: $crate::__worker::Env,
                context: $crate::__worker::worker_sys::Context,
            ) -> ::std::result::Result<$crate::__worker::wasm_bindgen::JsValue, $crate::__worker::wasm_bindgen::JsValue>
            {
                ::std::panic::AssertUnwindSafe(async move {
                    Ok($crate::into_js(
                        $crate::handle(request, env, context, $boot, $connect).await,
                    ))
                })
                .await
            }
        }
    };
}
