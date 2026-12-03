//! A `wasi:http` component whose only route runs the shared suites and reports them as plain text:
//! `200` when every case passes, `500` otherwise. The same `.wasm` file runs under `wasmtime serve`
//! and Spin.

use wstd::http::body::Body;
use wstd::http::{Error, Request, Response, StatusCode};

#[path = "../../../../core/tests/suite/mod.rs"]
mod discovery;
#[path = "../../suite/mod.rs"]
mod suite;

#[wstd::http_server]
async fn main(_request: Request<Body>) -> Result<Response<Body>, Error> {
    // The application's work runs inside a Tokio runtime of its own, as each request does.
    let (runtime_passed, runtime_report) = laravel_rt::block_on(suite::run());
    let (discovery_passed, discovery_report) = discovery::run();
    let status = if runtime_passed && discovery_passed {
        StatusCode::OK
    } else {
        StatusCode::INTERNAL_SERVER_ERROR
    };

    Ok(Response::builder()
        .status(status)
        .body(format!("{runtime_report}{discovery_report}").into())?)
}
