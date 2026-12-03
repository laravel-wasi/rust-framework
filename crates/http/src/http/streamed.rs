use std::fmt;

use crate::http::{IntoResponse, Response};
use axum::body::{Body, Bytes};
use futures_util::future::BoxFuture;
use futures_util::{FutureExt, Stream, StreamExt, stream};
use http::{HeaderValue, header};
use serde::Serialize;
use tokio::sync::mpsc;
use tracing::Instrument;

use super::response_headers::PendingHeaders;
use crate::context::{Context, Internals};
use crate::error::{Error, Result};
use laravel_core::errors::panic;

/// A response sent chunk by chunk as it's made, such as an AI model's answer as it arrives. It
/// works with the `useStream` hooks in `@laravel/stream-react` and `@laravel/stream-vue`.
///
/// ```no_run
/// use laravel::http::Streamed;
///
/// # async fn next_token() -> Option<String> { None }
/// async fn answer() -> Streamed {
///     Streamed::channel(|sender| async move {
///         while let Some(token) = next_token().await {
///             sender.send(token).await?;
///         }
///
///         Ok(())
///     })
/// }
/// ```
///
/// The response is `text/plain` unless you set a [`content_type`](Streamed::content_type). It
/// tells proxies such as nginx not to buffer it, so each chunk reaches the client as soon as it's
/// sent. The framework's middleware, including the `web` group's, pass the response through
/// without buffering it.
///
/// The stream runs in the request's context, so helpers such as `view()` and `url::route` work
/// inside it, and its logs are tagged with the request. If the stream panics, Laravel reports the
/// panic and ends the response early.
#[must_use = "a streamed response does nothing unless it's returned"]
pub struct Streamed {
    body: Body,
    producer: Option<BoxFuture<'static, ()>>,
    headers: PendingHeaders,
}

impl Streamed {
    super::response_headers::header_methods!(headers);

    /// Send a stream's chunks as they arrive. For a producer that can fail, or that needs to know
    /// when the client disconnects, use [`channel`](Self::channel).
    pub fn new<S>(chunks: S) -> Self
    where
        S: Stream + Send + 'static,
        S::Item: Into<Bytes>,
    {
        let chunks = chunks.map(|chunk| Ok::<_, std::convert::Infallible>(chunk.into()));
        Self::with_body(Body::from_stream(chunks))
    }

    /// Send each chunk a producer sends, as soon as it sends it. The producer runs as its own task
    /// in the request's context, so helpers such as `view()` work inside it. The task starts when
    /// Laravel builds the response from this value.
    ///
    /// [`Sender::send`] fails once the client disconnects, so `?` stops the producer without
    /// reporting anything. When the producer returns any other error, or panics, Laravel
    /// [reports](crate::errors) it and ends the response early, so the client can tell that
    /// the response was cut short.
    pub fn channel<F, Fut>(produce: F) -> Self
    where
        F: FnOnce(Sender) -> Fut,
        Fut: Future<Output = Result<()>> + Send + 'static,
    {
        let (sender, receiver) = mpsc::channel::<std::result::Result<Bytes, StreamFailed>>(16);
        let failures = sender.clone();
        let produced = produce(Sender(sender));

        let producer = async move {
            if produce_failed(produced).await {
                let _ = failures.send(Err(StreamFailed)).await;
            }
        };

        let chunks = stream::unfold(receiver, |mut receiver| async move {
            receiver.recv().await.map(|chunk| (chunk, receiver))
        });
        Self {
            producer: Some(producer.boxed()),
            ..Self::with_body(Body::from_stream(chunks))
        }
    }

    /// Send this content type, such as `text/markdown`, instead of `text/plain; charset=utf-8`. A
    /// content type that isn't a valid header value turns the response into a `500`.
    #[track_caller]
    pub fn content_type(mut self, content_type: impl Into<String>) -> Self {
        self.headers.content_type(&content_type.into());
        self
    }

    fn with_body(body: Body) -> Self {
        Self {
            body,
            producer: None,
            headers: PendingHeaders::default(),
        }
    }
}

impl IntoResponse for Streamed {
    fn into_response(self) -> Response {
        if let Some(producer) = self.producer {
            spawn_producer(producer);
        }

        let mut response = Response::new(self.body);
        let headers = response.headers_mut();
        headers.insert(
            header::CONTENT_TYPE,
            HeaderValue::from_static("text/plain; charset=utf-8"),
        );
        headers.insert("x-accel-buffering", HeaderValue::from_static("no"));
        self.headers.finish(response)
    }
}

impl fmt::Debug for Streamed {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Streamed").finish_non_exhaustive()
    }
}

/// Sends a [`Streamed::channel`] response's chunks.
#[derive(Debug, Clone)]
pub struct Sender(mpsc::Sender<std::result::Result<Bytes, StreamFailed>>);

impl Sender {
    /// Send a chunk. When 16 earlier chunks are still waiting for the client, `send` waits until
    /// one of them is sent.
    ///
    /// # Errors
    ///
    /// Fails with [`ClientGone`], a `499`, once the client disconnects, so `?` stops the producer.
    /// [`Streamed::channel`] doesn't report that error.
    pub async fn send(&self, chunk: impl Into<Bytes>) -> Result<()> {
        self.0
            .send(Ok(chunk.into()))
            .await
            .map_err(|_| Error::new(499, ClientGone))
    }
}

/// The error that [`Sender::send`] returns once the client of a streamed response disconnects.
#[derive(Debug, Clone, Copy, thiserror::Error)]
#[error("the client is no longer receiving the response")]
pub struct ClientGone;

#[derive(Debug, Clone, Copy, thiserror::Error)]
#[error("the response failed part way")]
pub(super) struct StreamFailed;

/// Report an error that a stream produced partway through a response, and end the response.
pub(super) fn failed(error: impl Into<Error>) -> StreamFailed {
    report(error.into());
    StreamFailed
}

/// Report an error from a response that has already begun, when the stream runs in a context.
pub(super) fn report(error: Error) {
    if let Some(context) = Context::current() {
        context.report(error);
    }
}

/// Run a channel response's producer, and report whether it failed. A disconnected client isn't a
/// failure, and any other error or panic is reported.
pub(super) async fn produce_failed(produced: impl Future<Output = Result<()>>) -> bool {
    let error = match panic::catch_unwind(produced).await {
        Ok(Ok(())) => return false,
        Ok(Err(error)) if error.is::<ClientGone>() => return false,
        Ok(Err(error)) => error,
        Err(panicked) => panic::into_error(&*panicked),
    };

    report(error);
    true
}

/// Start a channel response's producer as its own task, in the request's context and span.
pub(super) fn spawn_producer(producer: BoxFuture<'static, ()>) {
    let producer = producer.instrument(tracing::Span::current());
    match Context::current() {
        Some(context) => crate::rt::spawn(context.scope(producer)),
        None => crate::rt::spawn(producer),
    };
}

/// A JSON array sent as its items are made, such as the rows of a large query, so the items never
/// have to be in memory all at once.
///
/// ```no_run
/// use laravel::http::JsonStream;
/// # use laravel::stream::{self, Stream};
/// # #[derive(serde::Serialize)] struct User { name: String }
/// # fn every_user() -> impl Stream<Item = User> + Send + 'static { stream::empty() }
///
/// async fn users() -> JsonStream {
///     // Sends {"users":[{"name":"Taylor"},...]}...
///     JsonStream::new(every_user()).key("users")
/// }
/// ```
///
/// For a stream that can fail, such as a model's [`cursor`](crate::db::Builder::cursor), use
/// [`try_new`](Self::try_new). When the stream fails or an item can't be serialized, Laravel
/// reports the error and ends the response early. The client then sees broken JSON rather than
/// a list that looks complete.
#[must_use = "a JSON stream does nothing unless it's returned"]
pub struct JsonStream {
    items: stream::BoxStream<'static, std::result::Result<Bytes, StreamFailed>>,
    key: Option<String>,
    headers: PendingHeaders,
}

impl JsonStream {
    super::response_headers::header_methods!(headers);

    /// Send the items as a JSON array.
    pub fn new<S>(items: S) -> Self
    where
        S: Stream + Send + 'static,
        S::Item: Serialize,
    {
        Self::try_new(items.map(Ok::<_, Error>))
    }

    /// Send the items of a stream that can fail, such as a model's rows, as a JSON array:
    ///
    /// ```no_run
    /// use laravel::http::JsonStream;
    /// # use laravel::stream::{self, Stream};
    /// # #[derive(serde::Serialize)] struct User { name: String }
    /// # fn cursor() -> impl Stream<Item = laravel::Result<User>> + Send + 'static { stream::empty() }
    ///
    /// async fn users() -> JsonStream {
    ///     // Such as User::query().cursor()...
    ///     JsonStream::try_new(cursor())
    /// }
    /// ```
    ///
    /// When the stream fails, Laravel reports the first error and ends the response early.
    pub fn try_new<S, T, E>(items: S) -> Self
    where
        S: Stream<Item = std::result::Result<T, E>> + Send + 'static,
        T: Serialize,
        E: Into<Error>,
    {
        let items = items
            .enumerate()
            .map(|(index, item)| {
                let item = item.map_err(failed)?;
                let json = serde_json::to_vec(&item).map_err(|error| {
                    failed(crate::error::fail(format!(
                        "a streamed JSON item can't be serialized: {error}"
                    )))
                })?;

                let mut chunk = Vec::with_capacity(json.len() + 1);
                if index > 0 {
                    chunk.push(b',');
                }
                chunk.extend(json);
                Ok(Bytes::from(chunk))
            })
            .boxed();

        Self {
            items,
            key: None,
            headers: PendingHeaders::default(),
        }
    }

    /// Send the array as the value of a key in an object, such as `{"users":[...]}`.
    pub fn key(mut self, key: impl Into<String>) -> Self {
        self.key = Some(key.into());
        self
    }
}

impl IntoResponse for JsonStream {
    fn into_response(self) -> Response {
        let (open, close) = self.key.as_ref().map_or_else(
            || ("[".to_owned(), "]"),
            |key| {
                let key = serde_json::to_string(key).expect("strings are JSON serializable");
                (format!("{{{key}:["), "]}")
            },
        );

        let chunks = stream::once(async move { Ok(Bytes::from(open)) })
            .chain(self.items)
            .chain(stream::once(async move { Ok(Bytes::from_static(close.as_bytes())) }));

        let mut response = Response::new(Body::from_stream(chunks));
        response
            .headers_mut()
            .insert(header::CONTENT_TYPE, HeaderValue::from_static("application/json"));
        self.headers.finish(response)
    }
}

impl fmt::Debug for JsonStream {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("JsonStream")
            .field("key", &self.key)
            .finish_non_exhaustive()
    }
}
