//! Stands in for [reqwest](https://docs.rs/reqwest) on Cloudflare Workers, where its native API is
//! missing: the same names, so the client compiles, and every request fails to connect as
//! unsupported until the client sends through `fetch` there.

#![expect(
    clippy::unused_async,
    clippy::must_use_candidate,
    clippy::return_self_not_must_use,
    reason = "each item mirrors the reqwest item of its name, and does nothing with what it is given"
)]

use std::convert::Infallible;
use std::fmt;
use std::time::Duration;

use bytes::Bytes;
use http::{HeaderMap, Method, StatusCode};
use url::Url;

pub type Result<T> = std::result::Result<T, Error>;

/// Says that Workers has no transport yet.
#[derive(Debug)]
pub struct Error(());

impl Error {
    pub fn is_timeout(&self) -> bool {
        false
    }

    pub fn without_url(self) -> Self {
        self
    }
}

impl fmt::Display for Error {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("the HTTP client can't send requests on Cloudflare Workers yet")
    }
}

impl std::error::Error for Error {}

#[derive(Clone, Debug, Default)]
pub struct Client(());

impl Client {
    pub fn builder() -> ClientBuilder {
        ClientBuilder(())
    }

    pub fn request(&self, _method: Method, _url: Url) -> RequestBuilder {
        RequestBuilder(())
    }
}

#[derive(Debug)]
pub struct ClientBuilder(());

impl ClientBuilder {
    pub fn connect_timeout(self, _timeout: Duration) -> Self {
        self
    }

    pub fn redirect(self, _policy: redirect::Policy) -> Self {
        self
    }

    pub fn retry(self, _retries: retry::Never) -> Self {
        self
    }

    pub fn build(self) -> Result<Client> {
        Ok(Client(()))
    }
}

#[derive(Debug)]
pub struct RequestBuilder(());

impl RequestBuilder {
    pub fn headers(self, _headers: HeaderMap) -> Self {
        self
    }

    pub fn header<Name, Value>(self, _name: Name, _value: Value) -> Self {
        self
    }

    pub fn body(self, _body: impl Into<Body>) -> Self {
        self
    }

    pub fn multipart(self, _form: multipart::Form) -> Self {
        self
    }

    pub async fn send(self) -> Result<Response> {
        Err(Error(()))
    }
}

/// Never made: no request gets a response.
#[derive(Debug)]
pub struct Response(Infallible);

impl Response {
    pub fn status(&self) -> StatusCode {
        match self.0 {}
    }

    pub fn headers(&self) -> &HeaderMap {
        match self.0 {}
    }

    pub fn url(&self) -> &Url {
        match self.0 {}
    }

    pub async fn bytes(self) -> Result<Bytes> {
        match self.0 {}
    }

    pub async fn chunk(&mut self) -> Result<Option<Bytes>> {
        match self.0 {}
    }
}

#[derive(Debug)]
pub struct Body(());

impl From<Bytes> for Body {
    fn from(_body: Bytes) -> Self {
        Self(())
    }
}

impl From<tokio::fs::File> for Body {
    fn from(_file: tokio::fs::File) -> Self {
        Self(())
    }
}

pub mod multipart {
    use super::{Body, Result};

    #[derive(Debug, Default)]
    pub struct Form(());

    impl Form {
        pub fn new() -> Self {
            Self(())
        }

        pub fn text(self, _name: String, _value: String) -> Self {
            self
        }

        pub fn part(self, _name: String, _part: Part) -> Self {
            self
        }
    }

    #[derive(Debug)]
    pub struct Part(());

    impl Part {
        pub fn stream_with_length(_body: Body, _length: u64) -> Self {
            Self(())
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
    #[derive(Debug)]
    pub struct Policy(());

    impl Policy {
        pub fn none() -> Self {
            Self(())
        }
    }
}

pub mod retry {
    #[derive(Debug)]
    pub struct Never(());

    pub fn never() -> Never {
        Never(())
    }
}

/// The part of `tokio::fs` the client reads uploads through. Workers has no files to read.
pub mod tokio {
    pub mod fs {
        use std::io;
        use std::path::Path;

        #[derive(Debug)]
        pub struct File(());

        impl File {
            pub async fn open(_path: impl AsRef<Path>) -> io::Result<Self> {
                Err(io::ErrorKind::Unsupported.into())
            }

            pub async fn metadata(&self) -> io::Result<std::fs::Metadata> {
                Err(io::ErrorKind::Unsupported.into())
            }
        }

        pub async fn read(_path: impl AsRef<Path>) -> io::Result<Vec<u8>> {
            Err(io::ErrorKind::Unsupported.into())
        }
    }
}
