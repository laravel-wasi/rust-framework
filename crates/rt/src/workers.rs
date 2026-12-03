//! The Cloudflare Workers backend: JavaScript timers, the JavaScript clock, and the isolate's
//! own task queue. Tokio's runtime and `std::time::Instant` both panic there.

use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::task::{Context, Poll};
use std::time::Duration;

use futures_channel::oneshot;
use futures_util::future::{AbortHandle, Abortable};
use send_wrapper::SendWrapper;
use wasm_bindgen::prelude::*;

#[wasm_bindgen]
extern "C" {
    #[wasm_bindgen(js_name = setTimeout)]
    fn set_timeout(callback: &Closure<dyn FnMut()>, millis: i32) -> JsValue;

    #[wasm_bindgen(js_name = clearTimeout)]
    fn clear_timeout(id: &JsValue);
}

/// Milliseconds since the Unix epoch on the JavaScript clock, which may step backwards.
pub(crate) fn wall_millis() -> u64 {
    // `Date.now()` is a whole, positive number of milliseconds.
    #[allow(clippy::cast_possible_truncation, clippy::cast_sign_loss)]
    {
        js_sys::Date::now() as u64
    }
}

/// [`wall_millis`], never below the highest reading already handed out. Workers only advance the
/// clock across I/O, timers included.
pub(crate) fn now_millis() -> u64 {
    static LATEST: AtomicU64 = AtomicU64::new(0);
    let millis = wall_millis();
    LATEST.fetch_max(millis, Ordering::SeqCst).max(millis)
}

struct Timer {
    id: JsValue,
    fired: oneshot::Receiver<()>,
    _callback: Closure<dyn FnMut()>,
}

impl Drop for Timer {
    fn drop(&mut self) {
        clear_timeout(&self.id);
    }
}

/// A `setTimeout` that completes after its duration, or after `i32::MAX` milliseconds
/// (the longest delay `setTimeout` takes) if that is shorter, and is cleared when dropped.
///
/// The timer is a JavaScript value, so it is not `Send`; `SendWrapper` makes the future `Send`
/// and panics if it is ever touched from another thread, which an isolate does not have.
pub(crate) struct Sleep(SendWrapper<Timer>);

impl Sleep {
    pub(crate) fn new(duration: Duration) -> Self {
        let (fire, fired) = oneshot::channel();
        let callback = Closure::once(move || {
            let _ = fire.send(());
        });
        let millis = i32::try_from(duration.as_millis()).unwrap_or(i32::MAX);
        let id = set_timeout(&callback, millis);
        Self(SendWrapper::new(Timer {
            id,
            fired,
            _callback: callback,
        }))
    }
}

impl Future for Sleep {
    type Output = ();

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        Pin::new(&mut self.0.fired).poll(cx).map(|_| ())
    }
}

/// The joining side of a task on the isolate's queue.
pub(crate) struct Task<T> {
    output: oneshot::Receiver<T>,
    abort: AbortHandle,
    finished: Arc<AtomicBool>,
}

impl<T> Task<T> {
    pub(crate) fn abort(&self) {
        self.abort.abort();
    }

    pub(crate) fn is_finished(&self) -> bool {
        self.finished.load(Ordering::SeqCst)
    }

    /// Resolves to `None` when the task was aborted.
    pub(crate) fn poll(&mut self, cx: &mut Context<'_>) -> Poll<Option<T>> {
        Pin::new(&mut self.output).poll(cx).map(Result::ok)
    }
}

pub(crate) fn spawn<F>(future: F) -> Task<F::Output>
where
    F: Future + 'static,
    F::Output: 'static,
{
    let (send, output) = oneshot::channel();
    let (abort, registration) = AbortHandle::new_pair();
    let finished = Arc::new(AtomicBool::new(false));
    let done = Arc::clone(&finished);
    wasm_bindgen_futures::spawn_local(async move {
        let result = Abortable::new(future, registration).await;
        done.store(true, Ordering::SeqCst);
        if let Ok(value) = result {
            let _ = send.send(value);
        }
    });
    Task {
        output,
        abort,
        finished,
    }
}

/// Returns `Pending` once, after asking to be polled again behind whatever is already queued.
pub(crate) struct YieldNow(pub(crate) bool);

impl Future for YieldNow {
    type Output = ();

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        if self.0 {
            return Poll::Ready(());
        }
        self.0 = true;
        cx.waker().wake_by_ref();
        Poll::Pending
    }
}
