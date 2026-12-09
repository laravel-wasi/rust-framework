use std::io;
use std::net::SocketAddr;
use std::pin::{Pin, pin};
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::Duration;

use axum::body::Body;
use axum::serve::Listener;
use futures_util::FutureExt as _;
use hyper::Request;
use hyper::body::Incoming;
use hyper::server::conn::http1;
use hyper_util::rt::{TokioIo, TokioTimer};
use hyper_util::service::TowerToHyperService;
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{OwnedSemaphorePermit, Semaphore, watch};
use tower::{Service as _, ServiceExt};

/// A listener that accepts a connection only while fewer than its limit are open.
///
/// Connections past the limit wait in the operating system's accept queue, where they cost the
/// process no memory, until an open connection closes.
pub(super) struct LimitedListener {
    listener: TcpListener,
    open: Option<Arc<Semaphore>>,
}

impl LimitedListener {
    /// Accept at most `max` connections at once, or any number when `max` is `0`.
    pub(super) fn new(listener: TcpListener, max: usize) -> Self {
        Self {
            listener,
            open: (max > 0).then(|| Arc::new(Semaphore::new(max.min(Semaphore::MAX_PERMITS)))),
        }
    }
}

impl Listener for LimitedListener {
    type Io = Connection;
    type Addr = SocketAddr;

    async fn accept(&mut self) -> (Connection, SocketAddr) {
        // The semaphore is never closed, so acquiring only waits...
        let permit = match &self.open {
            Some(open) => Arc::clone(open).acquire_owned().await.ok(),
            None => None,
        };
        let (stream, address) = Listener::accept(&mut self.listener).await;
        // Send each response chunk as soon as it's written, rather than wait to fill a packet...
        let _ = stream.set_nodelay(true);

        (
            Connection {
                stream,
                _permit: permit,
            },
            address,
        )
    }

    fn local_addr(&self) -> io::Result<SocketAddr> {
        self.listener.local_addr()
    }
}

/// Serve `router` on `listener` until `shutdown` completes, then wait for the open connections to
/// finish their requests.
///
/// A connection that sends no request head within `idle`, or that sits idle between requests for
/// that long, is closed. Pass `None` to wait forever.
pub(super) async fn serve(
    mut listener: LimitedListener,
    router: axum::Router,
    idle: Option<Duration>,
    shutdown: impl Future<Output = ()> + Send + 'static,
) -> io::Result<()> {
    let mut make = router.into_make_service_with_connect_info::<SocketAddr>();
    // Only HTTP/1: hyper-util's auto builder reads a connection's first bytes with no time limit...
    let mut builder = http1::Builder::new();
    if let Some(idle) = idle {
        // A huge value would overflow hyper's deadline arithmetic and panic every connection...
        const LONGEST: Duration = Duration::from_secs(365 * 24 * 60 * 60);
        builder.timer(TokioTimer::new()).header_read_timeout(idle.min(LONGEST));
    } else {
        builder.header_read_timeout(None);
    }

    let (signal_tx, signal_rx) = watch::channel(());
    tokio::spawn(async move {
        shutdown.await;
        drop(signal_rx);
    });
    let (close_tx, close_rx) = watch::channel(());

    loop {
        let (io, address) = tokio::select! {
            connection = listener.accept() => connection,
            () = signal_tx.closed() => break,
        };

        ServiceExt::<SocketAddr>::ready(&mut make)
            .await
            .unwrap_or_else(|never| match never {});
        let service = make
            .call(address)
            .await
            .unwrap_or_else(|never| match never {})
            .map_request(|request: Request<Incoming>| request.map(Body::new));
        let service = TowerToHyperService::new(service);
        let builder = builder.clone();
        let signal_tx = signal_tx.clone();
        let close_rx = close_rx.clone();

        tokio::spawn(async move {
            let mut connection = pin!(builder.serve_connection(TokioIo::new(io), service).with_upgrades());
            let mut signal_closed = pin!(signal_tx.closed().fuse());

            loop {
                tokio::select! {
                    _ = connection.as_mut() => break,
                    () = &mut signal_closed => connection.as_mut().graceful_shutdown(),
                }
            }

            drop(close_rx);
        });
    }

    drop(close_rx);
    drop(listener);
    close_tx.closed().await;
    Ok(())
}

/// An accepted connection, which frees its place under the limit when hyper drops it, including
/// after an upgrade or a streamed response.
pub(super) struct Connection {
    stream: TcpStream,
    _permit: Option<OwnedSemaphorePermit>,
}

impl AsyncRead for Connection {
    fn poll_read(mut self: Pin<&mut Self>, cx: &mut Context<'_>, buf: &mut ReadBuf<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.stream).poll_read(cx, buf)
    }
}

impl AsyncWrite for Connection {
    fn poll_write(mut self: Pin<&mut Self>, cx: &mut Context<'_>, buf: &[u8]) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.stream).poll_write(cx, buf)
    }

    fn poll_write_vectored(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bufs: &[io::IoSlice<'_>],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.stream).poll_write_vectored(cx, bufs)
    }

    fn is_write_vectored(&self) -> bool {
        self.stream.is_write_vectored()
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.stream).poll_flush(cx)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.stream).poll_shutdown(cx)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn accepted_connections_have_nodelay_set() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let mut listener = LimitedListener::new(listener, 0);

        let _client = TcpStream::connect(address).await.unwrap();
        let (connection, _) = Listener::accept(&mut listener).await;

        assert!(connection.stream.nodelay().unwrap());
    }
}
