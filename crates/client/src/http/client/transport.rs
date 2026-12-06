//! Cloudflare Workers `fetch`-backed transport for `laravel::http::client`.
//!
//! Mirrors the subset of [reqwest](https://docs.rs/reqwest) used by `laravel-rust-client`,
//! dispatching requests through `globalThis.fetch` and streaming responses through
//! `ReadableStreamDefaultReader`.

#![expect(
    clippy::must_use_candidate,
    clippy::return_self_not_must_use,
    reason = "each item mirrors the reqwest item of its name"
)]

use std::fmt;
use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicU64, Ordering};
use std::task::{Context, Poll};
use std::time::Duration;

use bytes::{Bytes, BytesMut};
use http::header::{self, HeaderMap, HeaderName, HeaderValue};
use http::{Method, StatusCode};
use js_sys::{Array, Function, Promise, Reflect, Uint8Array};
use send_wrapper::SendWrapper;
use url::Url;
use wasm_bindgen::{JsCast as _, JsValue};
use wasm_bindgen_futures::JsFuture;
use web_sys::{
    AbortController, Headers, ReadableStreamDefaultReader, RequestInit, RequestRedirect, Response as WebResponse,
};

/// Wraps a `!Send` JS future in `SendWrapper` so it implements `Future + Send` on single-threaded Wasm.
struct SendFuture<F>(SendWrapper<F>);

impl<F> SendFuture<F> {
    fn new(future: F) -> Self {
        Self(SendWrapper::new(future))
    }
}

impl<F: Future> Future for SendFuture<F> {
    type Output = F::Output;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        // SAFETY: `self` is pinned, and `SendWrapper` does not move the inner value.
        unsafe { self.map_unchecked_mut(|this| &mut *this.0) }.poll(cx)
    }
}

pub type Result<T> = std::result::Result<T, Error>;

/// Transport error returned by the Workers `fetch` backend.
#[derive(Debug)]
pub struct Error {
    message: String,
    timeout: bool,
}

impl Error {
    fn new(message: impl Into<String>) -> Self {
        Self {
            message: message.into(),
            timeout: false,
        }
    }

    #[expect(clippy::needless_pass_by_value, reason = "used directly with Result::map_err")]
    fn from_js(value: JsValue) -> Self {
        let message = js_error_message(&value);
        let timeout =
            message.to_ascii_lowercase().contains("timeout") || message.to_ascii_lowercase().contains("aborted");
        Self { message, timeout }
    }

    pub fn is_timeout(&self) -> bool {
        self.timeout
    }

    pub fn without_url(self) -> Self {
        self
    }
}

impl fmt::Display for Error {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(&self.message)
    }
}

impl std::error::Error for Error {}

fn js_error_message(value: &JsValue) -> String {
    if let Some(s) = value.as_string() {
        return s;
    }
    if let Ok(msg) = Reflect::get(value, &JsValue::from_str("message"))
        && let Some(s) = msg.as_string()
    {
        return s;
    }
    format!("{value:?}")
}

#[derive(Clone, Debug, Default)]
pub struct Client {
    follow_redirects: bool,
    default_headers: HeaderMap,
}

impl Client {
    pub fn builder() -> ClientBuilder {
        ClientBuilder {
            follow_redirects: true,
            default_headers: HeaderMap::new(),
        }
    }

    pub fn request(&self, method: Method, url: Url) -> RequestBuilder {
        RequestBuilder {
            client: self.clone(),
            method,
            url,
            headers: HeaderMap::new(),
            body: None,
            error: None,
        }
    }
}

#[derive(Debug)]
pub struct ClientBuilder {
    follow_redirects: bool,
    default_headers: HeaderMap,
}

impl ClientBuilder {
    pub fn connect_timeout(self, _timeout: Duration) -> Self {
        // The Fetch API does not expose a separate TCP-connect phase; request
        // timeouts are enforced by `sending.rs`/`stream.rs` via `crate::rt::timeout`
        // and abort the underlying fetch via `AbortOnDrop`.
        self
    }

    pub fn default_headers(mut self, headers: HeaderMap) -> Self {
        let mut current = None;
        for (key, value) in headers {
            if let Some(key) = key {
                current = Some(key);
            }
            if let Some(ref key) = current {
                self.default_headers.insert(key.clone(), value);
            }
        }
        self
    }

    pub fn redirect(mut self, policy: redirect::Policy) -> Self {
        self.follow_redirects = policy.follow;
        self
    }

    pub fn retry(self, _retries: retry::Never) -> Self {
        self
    }

    pub fn build(self) -> Result<Client> {
        Ok(Client {
            follow_redirects: self.follow_redirects,
            default_headers: self.default_headers,
        })
    }
}

#[derive(Debug)]
pub struct RequestBuilder {
    client: Client,
    method: Method,
    url: Url,
    headers: HeaderMap,
    body: Option<Bytes>,
    error: Option<String>,
}

struct AbortOnDrop(Option<SendWrapper<AbortController>>);

impl AbortOnDrop {
    fn new(controller: Option<AbortController>) -> Self {
        Self(controller.map(SendWrapper::new))
    }

    fn disarm(&mut self) {
        self.0 = None;
    }
}

impl Drop for AbortOnDrop {
    fn drop(&mut self) {
        if let Some(ctrl) = self.0.take() {
            ctrl.abort();
        }
    }
}

const MAX_REDIRECTS: usize = 10;

fn same_origin(a: &Url, b: &Url) -> bool {
    a.scheme() == b.scheme() && a.host_str() == b.host_str() && a.port_or_known_default() == b.port_or_known_default()
}

fn strip_sensitive_headers(headers: &mut HeaderMap) {
    headers.remove(header::AUTHORIZATION);
    headers.remove(header::PROXY_AUTHORIZATION);
    headers.remove(header::COOKIE);
    headers.remove("cookie2");
}

fn clear_body_headers(headers: &mut HeaderMap) {
    headers.remove(header::CONTENT_LENGTH);
    headers.remove(header::CONTENT_TYPE);
    headers.remove(header::CONTENT_ENCODING);
    headers.remove(header::TRANSFER_ENCODING);
}

fn extract_url_basic_auth(url: &mut Url) -> Option<HeaderValue> {
    if url.username().is_empty() && url.password().is_none() {
        return None;
    }
    let user = percent_encoding::percent_decode_str(url.username())
        .decode_utf8_lossy()
        .into_owned();
    let pass = url
        .password()
        .map(|p| percent_encoding::percent_decode_str(p).decode_utf8_lossy().into_owned())
        .unwrap_or_default();
    let _ = url.set_username("");
    let _ = url.set_password(None);

    use base64::Engine as _;
    let encoded = base64::engine::general_purpose::STANDARD.encode(format!("{user}:{pass}"));
    let mut value = HeaderValue::from_str(&format!("Basic {encoded}")).ok()?;
    value.set_sensitive(true);
    Some(value)
}

fn is_redirect_status(status: StatusCode) -> bool {
    matches!(
        status,
        StatusCode::MOVED_PERMANENTLY
            | StatusCode::FOUND
            | StatusCode::SEE_OTHER
            | StatusCode::TEMPORARY_REDIRECT
            | StatusCode::PERMANENT_REDIRECT
    )
}

impl RequestBuilder {
    pub fn headers(mut self, headers: HeaderMap) -> Self {
        let mut current = None;
        for (name, value) in headers {
            if let Some(name) = name {
                current = Some(name);
            }
            if let Some(ref name) = current {
                self.headers.append(name.clone(), value);
            }
        }
        self
    }

    pub fn header<K, V>(mut self, key: K, value: V) -> Self
    where
        HeaderName: TryFrom<K>,
        <HeaderName as TryFrom<K>>::Error: Into<http::Error>,
        HeaderValue: TryFrom<V>,
        <HeaderValue as TryFrom<V>>::Error: Into<http::Error>,
    {
        match (HeaderName::try_from(key), HeaderValue::try_from(value)) {
            (Ok(name), Ok(val)) => {
                self.headers.append(name, val);
            }
            (Err(err), _) => {
                let err: http::Error = err.into();
                self.error.get_or_insert_with(|| format!("invalid header name: {err}"));
            }
            (_, Err(err)) => {
                let err: http::Error = err.into();
                self.error.get_or_insert_with(|| format!("invalid header value: {err}"));
            }
        }
        self
    }

    pub fn body(mut self, body: impl Into<Body>) -> Self {
        self.body = Some(body.into().0);
        self
    }

    pub fn multipart(mut self, form: multipart::Form) -> Self {
        let (content_type, body) = form.encode();
        match HeaderValue::from_str(&content_type) {
            Ok(val) => {
                self.headers.insert(header::CONTENT_TYPE, val);
                self.body = Some(body);
            }
            Err(err) => {
                self.error
                    .get_or_insert_with(|| format!("invalid multipart content-type: {err}"));
            }
        }
        self
    }

    pub async fn send(self) -> Result<Response> {
        if let Some(err) = self.error {
            return Err(Error::new(err));
        }

        let follow_redirects = self.client.follow_redirects;
        let mut method = self.method;
        let mut url = self.url;
        let mut headers = self.headers;
        let mut body = self.body;

        if let Some(auth) = extract_url_basic_auth(&mut url) {
            headers.entry(header::AUTHORIZATION).or_insert(auth);
        }

        for (name, value) in &self.client.default_headers {
            if !headers.contains_key(name) {
                headers.insert(name.clone(), value.clone());
            }
        }

        let send_fut = SendFuture::new(async move {
            let global = js_sys::global();
            let fetch_fn = Reflect::get(&global, &JsValue::from_str("fetch"))
                .map_err(Error::from_js)?
                .dyn_into::<Function>()
                .map_err(|_| Error::new("global `fetch` function is not available"))?;

            let mut redirects = 0usize;

            loop {
                let init = RequestInit::new();
                init.set_method(method.as_str());
                // Always handle redirects manually so cross-origin redirects strip credentials
                // (Authorization, Proxy-Authorization, Cookie) just like reqwest.
                init.set_redirect(RequestRedirect::Manual);

                let js_headers = Headers::new().map_err(Error::from_js)?;
                for (name, value) in &headers {
                    let val_str = std::str::from_utf8(value.as_bytes())
                        .map_err(|err| Error::new(format!("header `{name}` is not valid UTF-8: {err}")))?;
                    js_headers.append(name.as_str(), val_str).map_err(Error::from_js)?;
                }
                init.set_headers(&js_headers);

                if let Some(ref payload) = body
                    && !payload.is_empty()
                {
                    let array = Uint8Array::from(payload.as_ref());
                    init.set_body(&array.into());
                }

                let controller = AbortController::new().ok();
                if let Some(ref ctrl) = controller {
                    let signal = ctrl.signal();
                    init.set_signal(Some(&signal));
                }
                // If the outer timeout in `sending.rs`/`stream.rs` drops this future (or drops
                // the returned Response before completion), AbortOnDrop aborts the JS fetch.
                let abort_guard = AbortOnDrop::new(controller);

                let promise = fetch_fn
                    .call2(&global, &JsValue::from_str(url.as_str()), &init)
                    .map_err(Error::from_js)?
                    .dyn_into::<Promise>()
                    .map_err(|_| Error::new("`fetch` did not return a Promise"))?;

                let js_response = JsFuture::from(promise).await.map_err(Error::from_js)?;
                let web_resp: WebResponse = js_response
                    .dyn_into()
                    .map_err(|_| Error::new("`fetch` resolved to a non-Response value"))?;

                let status = StatusCode::from_u16(web_resp.status())
                    .map_err(|err| Error::new(format!("invalid HTTP status: {err}")))?;
                let resp_headers = extract_headers(&web_resp.headers())?;

                if follow_redirects
                    && is_redirect_status(status)
                    && let Some(location) = resp_headers.get(header::LOCATION)
                    && let Ok(loc_str) = location.to_str()
                {
                    if redirects >= MAX_REDIRECTS {
                        return Err(Error::new(format!("too many redirects (limit {MAX_REDIRECTS})")));
                    }
                    let next_url = url
                        .join(loc_str)
                        .map_err(|err| Error::new(format!("invalid redirect location `{loc_str}`: {err}")))?;
                    if !same_origin(&url, &next_url) {
                        strip_sensitive_headers(&mut headers);
                    }
                    match status {
                        StatusCode::SEE_OTHER => {
                            if method != Method::HEAD {
                                method = Method::GET;
                            }
                            body = None;
                            clear_body_headers(&mut headers);
                        }
                        StatusCode::MOVED_PERMANENTLY | StatusCode::FOUND if method == Method::POST => {
                            method = Method::GET;
                            body = None;
                            clear_body_headers(&mut headers);
                        }
                        _ => {}
                    }
                    // Abort/cancel the intermediate redirect response body before following.
                    drop(abort_guard);
                    url = next_url;
                    redirects += 1;
                    continue;
                }

                let response_url = {
                    let raw = web_resp.url();
                    if raw.is_empty() {
                        url
                    } else {
                        Url::parse(&raw).unwrap_or(url)
                    }
                };

                return Ok(Response(Box::new(ResponseInner {
                    status,
                    headers: resp_headers,
                    url: response_url,
                    inner: SendWrapper::new(web_resp),
                    reader: None,
                    abort_guard,
                })));
            }
        });

        send_fut.await
    }
}

fn extract_headers(js_headers: &Headers) -> Result<HeaderMap> {
    let mut map = HeaderMap::new();
    let Some(iter) = js_sys::try_iter(js_headers).map_err(Error::from_js)? else {
        return Ok(map);
    };
    for entry in iter {
        let pair = entry.map_err(Error::from_js)?;
        let arr = Array::from(&pair);
        let Some(key) = arr.get(0).as_string() else {
            continue;
        };
        let Some(val) = arr.get(1).as_string() else {
            continue;
        };
        if let (Ok(name), Ok(value)) = (
            HeaderName::from_bytes(key.as_bytes()),
            HeaderValue::from_bytes(val.as_bytes()),
        ) {
            map.append(name, value);
        }
    }
    Ok(map)
}

struct ResponseInner {
    status: StatusCode,
    headers: HeaderMap,
    url: Url,
    inner: SendWrapper<WebResponse>,
    reader: Option<SendWrapper<ReadableStreamDefaultReader>>,
    abort_guard: AbortOnDrop,
}

pub struct Response(Box<ResponseInner>);

impl fmt::Debug for Response {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Response")
            .field("status", &self.0.status)
            .field("url", &self.0.url.as_str())
            .finish_non_exhaustive()
    }
}

impl Response {
    pub fn status(&self) -> StatusCode {
        self.0.status
    }

    pub fn headers(&self) -> &HeaderMap {
        &self.0.headers
    }

    pub fn url(&self) -> &Url {
        &self.0.url
    }

    pub async fn bytes(self) -> Result<Bytes> {
        let inner = self.0.inner;
        let mut abort_guard = self.0.abort_guard;
        SendFuture::new(async move {
            let promise = inner.array_buffer().map_err(Error::from_js)?;
            let buf = JsFuture::from(promise).await.map_err(Error::from_js)?;
            let array = Uint8Array::new(&buf);
            abort_guard.disarm();
            Ok(Bytes::from(array.to_vec()))
        })
        .await
    }

    pub async fn chunk(&mut self) -> Result<Option<Bytes>> {
        if self.0.reader.is_none() {
            let Some(body) = self.0.inner.body() else {
                self.0.abort_guard.disarm();
                return Ok(None);
            };
            let reader: ReadableStreamDefaultReader = body
                .get_reader()
                .dyn_into()
                .map_err(|_| Error::new("response body reader is not a ReadableStreamDefaultReader"))?;
            self.0.reader = Some(SendWrapper::new(reader));
        }

        let reader = self.0.reader.as_ref().expect("reader initialized");
        let promise = reader.read();
        let next = SendFuture::new(JsFuture::from(promise)).await.map_err(Error::from_js)?;

        let done = Reflect::get(&next, &JsValue::from_str("done"))
            .map_err(Error::from_js)?
            .as_bool()
            .unwrap_or(true);
        if done {
            self.0.abort_guard.disarm();
            return Ok(None);
        }
        let value = Reflect::get(&next, &JsValue::from_str("value")).map_err(Error::from_js)?;
        if value.is_undefined() || value.is_null() {
            self.0.abort_guard.disarm();
            return Ok(None);
        }
        let array = Uint8Array::new(&value);
        Ok(Some(Bytes::from(array.to_vec())))
    }
}

#[derive(Debug)]
pub struct Body(Bytes);

impl From<Bytes> for Body {
    fn from(body: Bytes) -> Self {
        Self(body)
    }
}

impl From<tokio::fs::File> for Body {
    fn from(_file: tokio::fs::File) -> Self {
        Self(Bytes::new())
    }
}

pub mod multipart {
    use bytes::BufMut as _;

    use super::{AtomicU64, Body, Bytes, BytesMut, Ordering, Result};

    static BOUNDARY_SEQ: AtomicU64 = AtomicU64::new(1);

    #[derive(Debug, Default)]
    pub struct Form {
        fields: Vec<(String, String)>,
        parts: Vec<(String, Part)>,
    }

    impl Form {
        pub fn new() -> Self {
            Self::default()
        }

        pub fn text(mut self, name: String, value: String) -> Self {
            self.fields.push((name, value));
            self
        }

        pub fn part(mut self, name: String, part: Part) -> Self {
            self.parts.push((name, part));
            self
        }

        pub(super) fn encode(self) -> (String, Bytes) {
            let seq = BOUNDARY_SEQ.fetch_add(1, Ordering::Relaxed);
            let rand_bits = (js_sys::Math::random() * (u64::MAX as f64)) as u64;
            let boundary = format!("----LaravelWasiBoundary{seq:016x}{rand_bits:016x}");
            let mut out = BytesMut::new();

            for (name, value) in self.fields {
                out.put_slice(b"--");
                out.put_slice(boundary.as_bytes());
                out.put_slice(b"\r\nContent-Disposition: form-data; name=\"");
                put_escaped_name(&mut out, &name);
                out.put_slice(b"\"\r\n\r\n");
                out.put_slice(value.as_bytes());
                out.put_slice(b"\r\n");
            }

            for (name, part) in self.parts {
                out.put_slice(b"--");
                out.put_slice(boundary.as_bytes());
                out.put_slice(b"\r\nContent-Disposition: form-data; name=\"");
                put_escaped_name(&mut out, &name);
                out.put_slice(b"\"");
                if let Some(ref file_name) = part.file_name {
                    out.put_slice(b"; filename=\"");
                    put_escaped_filename(&mut out, file_name);
                    out.put_slice(b"\"");
                }
                out.put_slice(b"\r\n");
                if let Some(ref mime) = part.mime {
                    out.put_slice(b"Content-Type: ");
                    out.put_slice(mime.as_bytes());
                    out.put_slice(b"\r\n");
                }
                out.put_slice(b"\r\n");
                out.put_slice(&part.bytes);
                out.put_slice(b"\r\n");
            }

            out.put_slice(b"--");
            out.put_slice(boundary.as_bytes());
            out.put_slice(b"--\r\n");

            (format!("multipart/form-data; boundary={boundary}"), out.freeze())
        }
    }

    fn put_escaped_name(out: &mut BytesMut, value: &str) {
        for ch in value.chars() {
            match ch {
                '"' => out.put_slice(b"\\\""),
                '\r' => out.put_slice(b"%0D"),
                '\n' => out.put_slice(b"%0A"),
                other => {
                    let mut buf = [0u8; 4];
                    out.put_slice(other.encode_utf8(&mut buf).as_bytes());
                }
            }
        }
    }

    fn put_escaped_filename(out: &mut BytesMut, value: &str) {
        for ch in value.chars() {
            match ch {
                '\\' => out.put_slice(b"\\\\"),
                '"' => out.put_slice(b"\\\""),
                '\r' => out.put_slice(b"%0D"),
                '\n' => out.put_slice(b"%0A"),
                other => {
                    let mut buf = [0u8; 4];
                    out.put_slice(other.encode_utf8(&mut buf).as_bytes());
                }
            }
        }
    }

    #[derive(Debug)]
    pub struct Part {
        bytes: Bytes,
        file_name: Option<String>,
        mime: Option<String>,
    }

    impl Part {
        pub fn stream_with_length(body: Body, _length: u64) -> Self {
            Self {
                bytes: body.0,
                file_name: None,
                mime: None,
            }
        }

        pub fn file_name(mut self, name: String) -> Self {
            self.file_name = Some(name);
            self
        }

        pub fn mime_str(mut self, mime: &str) -> Result<Self> {
            if mime.is_empty() || mime.bytes().any(|b| b == b'\r' || b == b'\n') {
                return Err(super::Error::new(format!("invalid MIME type `{mime}`")));
            }
            self.mime = Some(mime.to_owned());
            Ok(self)
        }
    }
}

pub mod redirect {
    #[derive(Clone, Copy, Debug)]
    pub struct Policy {
        pub(super) follow: bool,
    }

    impl Policy {
        pub fn none() -> Self {
            Self { follow: false }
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
