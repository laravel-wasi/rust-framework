//! Stands in for `tower-http`'s file services on WebAssembly. Those services read through `tokio::fs`, which
//! Workers lacks and which panics on WASI for want of a thread pool. Static files are served by the host, or by
//! the Workers assets binding, before a request reaches the application.

use std::convert::Infallible;
use std::future::{Ready, ready};
use std::path::Path;
use std::task::{Context, Poll};

use axum::body::Body;
use http::{Request, Response, StatusCode};
use tower::Service;

/// A file that is never there.
#[derive(Clone, Copy)]
pub(crate) struct ServeFile;

impl ServeFile {
    pub(crate) fn new(_path: impl AsRef<Path>) -> Self {
        Self
    }
}

impl<B> Service<Request<B>> for ServeFile {
    type Response = Response<Body>;
    type Error = Infallible;
    type Future = Ready<Result<Self::Response, Infallible>>;

    fn poll_ready(&mut self, _cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        Poll::Ready(Ok(()))
    }

    fn call(&mut self, _request: Request<B>) -> Self::Future {
        let mut response = Response::new(Body::empty());
        *response.status_mut() = StatusCode::NOT_FOUND;
        ready(Ok(response))
    }
}

/// A directory with nothing in it, so every request goes to its fallback.
#[derive(Clone, Copy)]
pub(crate) struct ServeDir;

impl ServeDir {
    pub(crate) fn new(_path: impl AsRef<Path>) -> Self {
        Self
    }

    pub(crate) fn call_fallback_on_method_not_allowed(self, _call_fallback: bool) -> Self {
        self
    }

    pub(crate) fn fallback<S>(self, fallback: S) -> S {
        fallback
    }
}
