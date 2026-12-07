//! The Cloudflare Workers backend: JavaScript timers, the JavaScript clock, and the isolate's
//! own task queue. Tokio's runtime and `std::time::Instant` both panic there.

use std::cell::RefCell;
use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::task::{Context, Poll, Waker};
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
    let running = Running::start();
    let scope = running.0.clone();
    let task = async move {
        let _running = running;
        let result = Abortable::new(future, registration).await;
        done.store(true, Ordering::SeqCst);
        if let Ok(value) = result {
            let _ = send.send(value);
        }
    };
    // A task spawns its own tasks into the scope it was spawned in.
    wasm_bindgen_futures::spawn_local(Scoped {
        scope,
        future: Box::pin(task),
    });
    Task {
        output,
        abort,
        finished,
    }
}

thread_local! {
    /// The scope of the future being polled, which a task spawned now belongs to.
    static CURRENT: RefCell<Option<Arc<Scope>>> = const { RefCell::new(None) };
}

/// The tasks spawned while one request was handled, and by those tasks in turn.
#[derive(Debug, Default)]
pub(crate) struct Scope {
    running: AtomicUsize,
    idle: Mutex<Vec<Waker>>,
}

impl Scope {
    pub(crate) fn is_idle(&self) -> bool {
        self.running.load(Ordering::Acquire) == 0
    }
}

/// Counts a spawned task as running in its scope until it is dropped, finished or not.
struct Running(Option<Arc<Scope>>);

impl Running {
    fn start() -> Self {
        let scope = CURRENT.with(|current| current.borrow().clone());
        if let Some(scope) = &scope {
            scope.running.fetch_add(1, Ordering::SeqCst);
        }
        Self(scope)
    }
}

impl Drop for Running {
    fn drop(&mut self) {
        let Some(scope) = &self.0 else { return };
        if scope.running.fetch_sub(1, Ordering::SeqCst) == 1 {
            let wakers = std::mem::take(&mut *scope.idle.lock().unwrap_or_else(PoisonError::into_inner));
            for waker in wakers {
                waker.wake();
            }
        }
    }
}

/// Polls a future with a scope as the current one.
pub(crate) struct Scoped<F> {
    scope: Option<Arc<Scope>>,
    future: Pin<Box<F>>,
}

impl<F> Scoped<F> {
    pub(crate) fn new(scope: Arc<Scope>, future: F) -> Self {
        Self {
            scope: Some(scope),
            future: Box::pin(future),
        }
    }
}

impl<F: Future> Future for Scoped<F> {
    type Output = F::Output;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<F::Output> {
        let outer = CURRENT.with(|current| current.replace(self.scope.clone()));
        let polled = self.future.as_mut().poll(cx);
        CURRENT.with(|current| current.replace(outer));
        polled
    }
}

/// Resolves once no task of a scope is running.
pub(crate) struct Idle(pub(crate) Arc<Scope>);

impl Future for Idle {
    type Output = ();

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        let mut idle = self.0.idle.lock().unwrap_or_else(PoisonError::into_inner);
        if self.0.running.load(Ordering::SeqCst) == 0 {
            return Poll::Ready(());
        }
        idle.push(cx.waker().clone());
        Poll::Pending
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
