//! Method spoofing, which lets HTML forms send `PUT`, `PATCH`, and `DELETE` requests.

use std::pin::Pin;
use std::task::{Context, Poll, Waker};

use bytes::Bytes;
use http::Method;
use http_body::{Body as _, Frame};

use crate::config::config_of;
use crate::error::Result;
use crate::http::request::{BodyKind, within_body_timeout};
use crate::http::{Middleware, Next};
use crate::http::{Request, Response, header};

/// Lets HTML forms send `PUT`, `PATCH`, and `DELETE` requests through a hidden `_method` field,
/// even though a form can only send `GET` and `POST`:
///
/// ```html
/// <form method="POST" action="/posts/1">
///     <input type="hidden" name="_method" value="DELETE">
/// </form>
/// ```
///
/// The field may be in a URL-encoded or `multipart/form-data` body, or in the query string.
/// JavaScript clients may send the `X-HTTP-Method-Override` header instead, and the header wins
/// over the field. The value may be in any letter case. Only a `POST` request changes its method,
/// and only into one of those three methods, so
/// [`PreventRequestForgery`](crate::session::PreventRequestForgery) still checks the request.
///
/// `SpoofMethods` is global middleware, so it runs before routing. In a multipart form, it reads
/// only the fields before the first file and leaves the whole body for the route, so put `_method`
/// before the form's file inputs. It doesn't read `_method` from a URL-encoded body that has no
/// `Content-Length` or is larger than the global [`LimitBody`](super::LimitBody), which defaults to
/// 2 MB. For those requests, send the header, or put `_method` in the query string.
#[derive(Debug, Clone, Copy, Default)]
pub struct SpoofMethods;

impl Middleware for SpoofMethods {
    async fn handle(&self, mut request: Request, next: Next) -> Result<Response> {
        if request.method() == Method::POST
            && let Some(method) = spoofed_in_time(&mut request).await?
        {
            *request.method_mut() = method;
        }

        Ok(next.run(request).await)
    }
}

async fn spoofed_in_time(request: &mut Request) -> Result<Option<Method>> {
    let timeout = *request.shared_config().server.body_timeout;

    within_body_timeout(timeout, spoofed(request)).await
}

async fn spoofed(request: &mut Request) -> Result<Option<Method>> {
    if let Some(method) = request.header("x-http-method-override") {
        return Ok(spoofable(method));
    }

    if let Some(method) = request.peek_field("_method").await? {
        return Ok(spoofable(&method));
    }

    if request.body_kind() == BodyKind::Form && is_within_limit(request) {
        request.load_input().await?;
    }

    let method = request
        .top_level_string("_method")
        .or_else(|| request.query_param("_method"));

    Ok(method.as_deref().and_then(spoofable))
}

fn is_within_limit(request: &Request) -> bool {
    let length = request
        .header(header::CONTENT_LENGTH)
        .and_then(|length| length.parse::<usize>().ok());

    match (request.max_body(), length) {
        (None, _) => true,
        (Some(max), Some(length)) => length <= max,
        (Some(_), None) => false,
    }
}

fn spoofable(method: &str) -> Option<Method> {
    Method::from_bytes(method.to_ascii_uppercase().as_bytes())
        .ok()
        .filter(|method| matches!(*method, Method::PUT | Method::PATCH | Method::DELETE))
}

fn query_spoofed(uri: &http::Uri) -> Option<Method> {
    let query = uri.query()?;
    if !query.contains("_method") && !query.contains('%') {
        return None;
    }
    url::form_urlencoded::parse(query.as_bytes())
        .filter(|(key, _)| key == "_method")
        .last()
        .and_then(|(_, value)| spoofable(&value))
}

struct PrependBody {
    first: Option<std::result::Result<Frame<Bytes>, axum::Error>>,
    rest: axum::body::Body,
}

impl http_body::Body for PrependBody {
    type Data = Bytes;
    type Error = axum::Error;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<std::result::Result<Frame<Self::Data>, Self::Error>>> {
        if let Some(frame) = self.first.take() {
            return Poll::Ready(Some(frame));
        }
        Pin::new(&mut self.rest).poll_frame(cx)
    }

    fn is_end_stream(&self) -> bool {
        self.first.is_none() && self.rest.is_end_stream()
    }

    fn size_hint(&self) -> http_body::SizeHint {
        if matches!(self.first, Some(Err(_))) {
            return http_body::SizeHint::default();
        }
        let mut hint = self.rest.size_hint();
        if let Some(first) = self
            .first
            .as_ref()
            .and_then(|res| res.as_ref().ok())
            .and_then(Frame::data_ref)
        {
            let add = first.len() as u64;
            if let Some(upper) = hint.upper() {
                hint.set_upper(upper.saturating_add(add));
            }
            hint.set_lower(hint.lower().saturating_add(add));
        }
        hint
    }
}

pub(crate) enum SpoofSync {
    Handled(axum::extract::Request),
    Async(axum::extract::Request),
}

impl SpoofMethods {
    /// Fast synchronous path for `ChainService` avoiding `BoxFuture` allocation and full
    /// `serde_json::Map` form parsing on `POST` requests that carry no `_method` field.
    pub(crate) fn try_sync_http(mut request: axum::extract::Request) -> SpoofSync {
        if request.method() != Method::POST {
            return SpoofSync::Handled(request);
        }

        if let Some(value) = request.headers().get("x-http-method-override") {
            if let Ok(s) = value.to_str()
                && let Some(method) = spoofable(s)
            {
                *request.method_mut() = method;
            }
            return SpoofSync::Handled(request);
        }

        match BodyKind::of(request.headers()) {
            BodyKind::Multipart => return SpoofSync::Async(request),
            BodyKind::Form => {
                let max_body = super::limits::max_body(request.extensions(), request.headers());
                let content_length = request
                    .headers()
                    .get(header::CONTENT_LENGTH)
                    .and_then(|v| v.to_str().ok())
                    .and_then(|s| s.parse::<usize>().ok());
                let within_limit = match (max_body, content_length) {
                    (None, _) => true,
                    (Some(max), Some(len)) => len <= max,
                    (Some(_), None) => false,
                };
                if within_limit && !request.body().is_end_stream() {
                    if request.body().size_hint().exact().is_none() {
                        return SpoofSync::Async(request);
                    }
                    let (mut parts, mut body) = request.into_parts();
                    let mut cx = Context::from_waker(Waker::noop());
                    match Pin::new(&mut body).poll_frame(&mut cx) {
                        Poll::Ready(None) => {
                            if let Some(method) = query_spoofed(&parts.uri) {
                                parts.method = method;
                            }
                            return SpoofSync::Handled(axum::extract::Request::from_parts(
                                parts,
                                axum::body::Body::empty(),
                            ));
                        }
                        Poll::Ready(Some(Ok(frame))) if body.is_end_stream() => {
                            let Ok(bytes) = frame.into_data() else {
                                return SpoofSync::Async(axum::extract::Request::from_parts(
                                    parts,
                                    axum::body::Body::empty(),
                                ));
                            };
                            let max_fields = config_of(&parts.extensions).server.max_input_vars;
                            let exceeds_fields = bytes
                                .split(|&b| b == b'&')
                                .filter(|seg| !seg.is_empty())
                                .take(max_fields.saturating_add(1))
                                .count()
                                > max_fields;
                            if max_body.is_some_and(|max| bytes.len() > max)
                                || exceeds_fields
                                || bytes.windows(7).any(|w| w == b"_method")
                                || bytes.contains(&b'%')
                            {
                                return SpoofSync::Async(axum::extract::Request::from_parts(
                                    parts,
                                    axum::body::Body::from(bytes),
                                ));
                            }
                            if let Some(method) = query_spoofed(&parts.uri) {
                                parts.method = method;
                            }
                            return SpoofSync::Handled(axum::extract::Request::from_parts(
                                parts,
                                axum::body::Body::from(bytes),
                            ));
                        }
                        Poll::Ready(Some(Ok(frame))) => {
                            let body = axum::body::Body::new(PrependBody {
                                first: Some(Ok(frame)),
                                rest: body,
                            });
                            return SpoofSync::Async(axum::extract::Request::from_parts(parts, body));
                        }
                        Poll::Ready(Some(Err(err))) => {
                            let body = axum::body::Body::new(PrependBody {
                                first: Some(Err(err)),
                                rest: body,
                            });
                            return SpoofSync::Async(axum::extract::Request::from_parts(parts, body));
                        }
                        Poll::Pending => {
                            return SpoofSync::Async(axum::extract::Request::from_parts(parts, body));
                        }
                    }
                }
            }
            BodyKind::Json | BodyKind::Other => {}
        }

        if let Some(method) = query_spoofed(request.uri()) {
            *request.method_mut() = method;
        }
        SpoofSync::Handled(request)
    }
}

#[cfg(test)]
mod tests {
    use http_body_util::BodyExt as _;

    use super::*;

    fn form_post(uri: &str, body: &'static str) -> axum::extract::Request {
        axum::extract::Request::builder()
            .method(Method::POST)
            .uri(uri)
            .header(header::CONTENT_TYPE, "application/x-www-form-urlencoded")
            .header(header::CONTENT_LENGTH, body.len().to_string())
            .body(axum::body::Body::from(body))
            .unwrap()
    }

    #[tokio::test]
    async fn sync_path_handles_plain_form_post_and_preserves_body() {
        let req = form_post("/api/increment_count", "current=1");
        let SpoofSync::Handled(req) = SpoofMethods::try_sync_http(req) else {
            panic!("plain form POST should take sync path");
        };
        assert_eq!(req.method(), Method::POST);
        let bytes = req.into_body().collect().await.unwrap().to_bytes();
        assert_eq!(&bytes[..], b"current=1");
    }

    #[tokio::test]
    async fn sync_path_falls_back_when_method_or_percent_present() {
        let with_method = form_post("/posts/1", "_method=DELETE&id=1");
        let SpoofSync::Async(req) = SpoofMethods::try_sync_http(with_method) else {
            panic!("_method must fall back to async");
        };
        let bytes = req.into_body().collect().await.unwrap().to_bytes();
        assert_eq!(&bytes[..], b"_method=DELETE&id=1");

        let with_pct = form_post("/posts/1", "%5Fmethod=PATCH");
        let SpoofSync::Async(req) = SpoofMethods::try_sync_http(with_pct) else {
            panic!("percent-encoded body must fall back");
        };
        let bytes = req.into_body().collect().await.unwrap().to_bytes();
        assert_eq!(&bytes[..], b"%5Fmethod=PATCH");
    }

    #[test]
    fn sync_path_spoofs_header_and_query_string() {
        let req = axum::extract::Request::builder()
            .method(Method::POST)
            .uri("/posts/1")
            .header("x-http-method-override", "delete")
            .body(axum::body::Body::empty())
            .unwrap();
        let SpoofSync::Handled(req) = SpoofMethods::try_sync_http(req) else {
            panic!("header override should be sync");
        };
        assert_eq!(req.method(), Method::DELETE);

        let req = form_post("/posts/1?_method=put", "current=1");
        let SpoofSync::Handled(req) = SpoofMethods::try_sync_http(req) else {
            panic!("query override without body _method should be sync");
        };
        assert_eq!(req.method(), Method::PUT);

        let req = axum::extract::Request::builder()
            .method(Method::POST)
            .uri("/api/items?_method=patch")
            .header(header::CONTENT_TYPE, "application/json")
            .body(axum::body::Body::from(r#"{"a":1}"#))
            .unwrap();
        let SpoofSync::Handled(req) = SpoofMethods::try_sync_http(req) else {
            panic!("JSON POST should be sync");
        };
        assert_eq!(req.method(), Method::PATCH);

        let repeated = form_post("/posts/1?_method=put&_method=delete", "current=1");
        let SpoofSync::Handled(req) = SpoofMethods::try_sync_http(repeated) else {
            panic!("repeated query override should be sync");
        };
        assert_eq!(req.method(), Method::DELETE);
    }

    #[test]
    fn prepend_body_size_hint_adds_first_frame_without_panicking() {
        let body = PrependBody {
            first: Some(Ok(Frame::data(Bytes::from_static(b"hello")))),
            rest: axum::body::Body::from(" world"),
        };
        let hint = body.size_hint();
        assert_eq!(hint.lower(), 11);
        assert_eq!(hint.upper(), Some(11));
    }

    #[tokio::test]
    async fn sync_path_falls_back_when_form_exceeds_max_input_vars() {
        let mut config = crate::config::Config::default();
        config.server.max_input_vars = 2;
        let mut req = form_post("/posts", "a=1&b=2&c=3");
        req.extensions_mut().insert(std::sync::Arc::new(config));

        let SpoofSync::Async(req) = SpoofMethods::try_sync_http(req) else {
            panic!("form exceeding SERVER_MAX_INPUT_VARS must fall back to async");
        };
        let bytes = req.into_body().collect().await.unwrap().to_bytes();
        assert_eq!(&bytes[..], b"a=1&b=2&c=3");
    }

    struct OneShotErrorBody {
        failed: bool,
        len: u64,
    }

    impl http_body::Body for OneShotErrorBody {
        type Data = Bytes;
        type Error = std::io::Error;

        fn poll_frame(
            mut self: Pin<&mut Self>,
            _cx: &mut Context<'_>,
        ) -> Poll<Option<std::result::Result<Frame<Self::Data>, Self::Error>>> {
            if !self.failed {
                self.failed = true;
                return Poll::Ready(Some(Err(std::io::Error::other("stream read failed"))));
            }
            Poll::Ready(None)
        }

        fn is_end_stream(&self) -> bool {
            self.failed
        }

        fn size_hint(&self) -> http_body::SizeHint {
            if self.failed {
                http_body::SizeHint::with_exact(0)
            } else {
                http_body::SizeHint::with_exact(self.len)
            }
        }
    }

    #[tokio::test]
    async fn sync_path_replays_first_frame_error_and_rejects_before_handler() {
        use std::sync::Arc;
        use std::sync::atomic::{AtomicBool, Ordering};
        use tower::ServiceExt as _;

        let handler_ran = Arc::new(AtomicBool::new(false));
        let ran = handler_ran.clone();
        let router = crate::http::MiddlewareGroup::new()
            .with(SpoofMethods)
            .apply_to_router(axum::Router::new().route(
                "/echo",
                axum::routing::post(move || {
                    let ran = ran.clone();
                    async move {
                        ran.store(true, Ordering::SeqCst);
                        "ok"
                    }
                }),
            ));

        let req = axum::extract::Request::builder()
            .method(Method::POST)
            .uri("/echo")
            .header(header::CONTENT_TYPE, "application/x-www-form-urlencoded")
            .header(header::CONTENT_LENGTH, "16")
            .body(axum::body::Body::new(OneShotErrorBody { failed: false, len: 16 }))
            .unwrap();

        let response = router.oneshot(req).await.unwrap();
        assert_eq!(response.status(), axum::http::StatusCode::BAD_REQUEST);
        assert!(!handler_ran.load(Ordering::SeqCst));
    }
}
