//! Stub outbound HTTP transport for `wasm32-wasip1` (WCGI).
//!
//! WASI Preview 1 WCGI modules handle incoming HTTP requests over CGI environment variables,
//! `stdin`, and `stdout` without outbound socket primitives. This module mirrors the subset of
//! `reqwest` used by `laravel-rust-client` so applications compile cleanly for `wasm32-wasip1`
//! without pulling in `socket2`, while returning a clear error if outbound HTTP is invoked at
//! runtime.

#![expect(
    clippy::must_use_candidate,
    clippy::return_self_not_must_use,
    reason = "each item mirrors the reqwest item of its name"
)]

use std::fmt;
use std::time::Duration;

use bytes::Bytes;
use http::header::{HeaderMap, HeaderName, HeaderValue};
use http::{Method, StatusCode};
use url::Url;

pub type Result<T> = std::result::Result<T, Error>;

/// Transport error returned on `wasm32-wasip1` when outbound HTTP is unavailable.
#[derive(Debug)]
pub struct Error {
    message: String,
}

impl Error {
    fn new(message: impl Into<String>) -> Self {
        Self {
            message: message.into(),
        }
    }

    pub fn is_timeout(&self) -> bool {
        false
    }

    pub fn without_url(self) -> Self {
        self
    }
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.message)
    }
}

impl std::error::Error for Error {}

/// Stub HTTP client for `wasm32-wasip1`.
#[derive(Clone, Debug, Default)]
pub struct Client;

impl Client {
    pub fn builder() -> ClientBuilder {
        ClientBuilder
    }

    pub fn request(&self, _method: Method, _url: Url) -> RequestBuilder {
        RequestBuilder
    }
}

/// Stub client builder for `wasm32-wasip1`.
#[derive(Debug, Default)]
pub struct ClientBuilder;

impl ClientBuilder {
    pub fn connect_timeout(self, _timeout: Duration) -> Self {
        self
    }

    pub fn default_headers(self, _headers: HeaderMap) -> Self {
        self
    }

    pub fn redirect(self, _policy: redirect::Policy) -> Self {
        self
    }

    pub fn retry(self, _retries: retry::Never) -> Self {
        self
    }

    pub fn build(self) -> Result<Client> {
        Ok(Client)
    }
}

/// Stub request builder for `wasm32-wasip1`.
#[derive(Debug)]
pub struct RequestBuilder;

impl RequestBuilder {
    pub fn headers(self, _headers: HeaderMap) -> Self {
        self
    }

    pub fn header<K, V>(self, _key: K, _value: V) -> Self
    where
        HeaderName: TryFrom<K>,
        HeaderValue: TryFrom<V>,
    {
        self
    }

    pub fn body(self, _body: impl Into<Body>) -> Self {
        self
    }

    pub fn multipart(self, _form: multipart::Form) -> Self {
        self
    }

    pub fn timeout(self, _timeout: Duration) -> Self {
        self
    }

    #[expect(clippy::unused_async, reason = "matches reqwest::RequestBuilder::send signature")]
    pub async fn send(self) -> Result<Response> {
        Err(Error::new(
            "outbound HTTP requests are not supported on wasm32-wasip1 (Wasmer WCGI)",
        ))
    }
}

/// Stub HTTP response for `wasm32-wasip1`.
#[derive(Debug)]
pub struct Response {
    status: StatusCode,
    headers: HeaderMap,
    url: Url,
}

impl Response {
    pub fn status(&self) -> StatusCode {
        self.status
    }

    pub fn headers(&self) -> &HeaderMap {
        &self.headers
    }

    pub fn url(&self) -> &Url {
        &self.url
    }

    #[expect(clippy::unused_async, reason = "matches reqwest::Response::bytes signature")]
    pub async fn bytes(self) -> Result<Bytes> {
        Ok(Bytes::new())
    }

    #[expect(clippy::unused_async, reason = "matches reqwest::Response::chunk signature")]
    pub async fn chunk(&mut self) -> Result<Option<Bytes>> {
        Ok(None)
    }
}

/// Stub request body for `wasm32-wasip1`.
#[derive(Debug, Default)]
pub struct Body(#[expect(dead_code, reason = "kept for From<Bytes> compatibility")] Bytes);

impl Body {
    pub fn wrap_stream<S>(_stream: S) -> Self {
        Self(Bytes::new())
    }
}

impl From<Bytes> for Body {
    fn from(bytes: Bytes) -> Self {
        Self(bytes)
    }
}

impl From<Vec<u8>> for Body {
    fn from(bytes: Vec<u8>) -> Self {
        Self(Bytes::from(bytes))
    }
}

impl From<String> for Body {
    fn from(text: String) -> Self {
        Self(Bytes::from(text))
    }
}

pub mod multipart {
    use super::{Body, Result};

    #[derive(Debug, Default)]
    pub struct Form;

    impl Form {
        pub fn new() -> Self {
            Self
        }

        pub fn text(self, _name: String, _value: String) -> Self {
            self
        }

        pub fn part(self, _name: String, _part: Part) -> Self {
            self
        }
    }

    #[derive(Debug)]
    pub struct Part;

    impl Part {
        pub fn stream_with_length(_body: Body, _length: u64) -> Self {
            Self
        }

        pub fn file_name(self, _name: String) -> Self {
            self
        }

        pub fn mime_str(self, _mime: &str) -> Result<Self> {
            Ok(self)
        }
    }
}

pub mod redirect {
    #[derive(Clone, Debug)]
    pub struct Policy;

    impl Policy {
        pub fn none() -> Self {
            Self
        }
    }
}

pub mod retry {
    #[derive(Clone, Copy, Debug)]
    pub struct Never(());

    pub fn never() -> Never {
        Never(())
    }
}
