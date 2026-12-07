//! Runtime shim for `laravel-wasi`.
//!
//! One async runtime surface (`spawn`, `spawn_blocking`, `sleep`, `timeout`, `interval`,
//! `yield_now` and the monotonic `Instant`/`now`) across the three target modes:
//!
//! - **`runtime-native`** (default): Tokio's multi-threaded runtime.
//! - **`runtime-wasi`**: a current-thread Tokio runtime. The WASI entry point runs each request
//!   inside [`block_on`]; calling this crate outside one panics, as Tokio does.
//! - **`runtime-workers`**: the Workers isolate itself. Tasks go on its queue through
//!   `wasm-bindgen-futures`, timers are `setTimeout`, and the clock is JavaScript's `Date`, because
//!   Tokio's runtime and `std::time::Instant` both panic on Cloudflare Workers.
//!
//! # Differences on Cloudflare Workers
//!
//! - The clock has millisecond resolution and only advances across I/O (timers included), so CPU
//!   work alone measures as zero time.
//! - A task still running when the response has been sent is dropped, unless the entry point
//!   hands it to `wait_until`.
//! - A panic aborts the whole request, so a [`JoinError`] never reports one.
//!
//! # Files
//!
//! [`fs`] is `tokio::fs` natively. On WebAssembly it is a module of the same shape whose calls go
//! straight to `std::fs`, since Tokio's would need a thread pool. They work on WASI, in the
//! directories the host preopened, and fail with [`std::io::ErrorKind::Unsupported`] on Workers.
//!
//! # Processes
//!
//! [`process`] is `tokio::process` natively. A WebAssembly guest cannot start a process, so there it
//! is a module of the same shape whose commands fail to start with [`std::io::ErrorKind::Unsupported`].
//!
//! # `Send` on every target
//!
//! [`spawn`] and [`spawn_blocking`] require `Send` on all three targets, so framework code is
//! written once. Cloudflare Workers values backed by JavaScript (D1, KV, R2, `fetch`, JS promises)
//! are not `Send`; a Workers adapter wraps them in `worker::send::SendWrapper` or
//! `worker::send::SendFuture` before they reach this crate. That is sound because a Workers
//! isolate runs on a single thread.
//!
//! # Blocking work on WebAssembly
//!
//! WebAssembly targets have no thread pool. There [`spawn_blocking`] runs the closure inline,
//! before it returns, and hands back a [`JoinHandle`] that is already finished.

use std::fmt;
use std::future::Future;
use std::ops::{Add, AddAssign, Sub, SubAssign};
use std::pin::Pin;
use std::task::{Context, Poll};
use std::time::Duration;

#[cfg(target_arch = "wasm32")]
pub mod fs;
#[cfg(not(target_arch = "wasm32"))]
pub use tokio::fs;
#[cfg(target_arch = "wasm32")]
pub mod process;
#[cfg(not(target_arch = "wasm32"))]
pub use tokio::process;
#[cfg(all(target_arch = "wasm32", not(target_os = "wasi")))]
mod workers;

/// A measurement of a monotonically non-decreasing clock.
///
/// Use [`now`] instead of `std::time::Instant::now()` so code compiles and runs on Cloudflare
/// Workers where `std::time::Instant::now()` panics.
///
/// ```
/// use std::time::Duration;
///
/// let start = laravel_rt::now();
/// assert!(start.elapsed() >= Duration::ZERO);
/// ```
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Instant {
    #[cfg(not(all(target_arch = "wasm32", not(target_os = "wasi"))))]
    inner: std::time::Instant,
    #[cfg(all(target_arch = "wasm32", not(target_os = "wasi")))]
    millis: u64,
}

impl Instant {
    /// Returns an instant corresponding to "now".
    #[must_use]
    pub fn now() -> Self {
        #[cfg(not(all(target_arch = "wasm32", not(target_os = "wasi"))))]
        {
            Self {
                inner: std::time::Instant::now(),
            }
        }
        #[cfg(all(target_arch = "wasm32", not(target_os = "wasi")))]
        {
            Self {
                millis: workers::now_millis(),
            }
        }
    }

    /// Returns the amount of time elapsed since this instant was created.
    #[must_use]
    pub fn elapsed(&self) -> Duration {
        Self::now().duration_since(*self)
    }

    /// Returns the amount of time elapsed from an earlier instant to this one,
    /// or `Duration::ZERO` if `earlier` is later than `self`.
    #[must_use]
    pub fn duration_since(&self, earlier: Self) -> Duration {
        self.checked_duration_since(earlier).unwrap_or(Duration::ZERO)
    }

    /// Returns the amount of time elapsed from an earlier instant to this one,
    /// or `None` if `earlier` is later than `self`.
    #[must_use]
    pub fn checked_duration_since(&self, earlier: Self) -> Option<Duration> {
        #[cfg(not(all(target_arch = "wasm32", not(target_os = "wasi"))))]
        {
            self.inner.checked_duration_since(earlier.inner)
        }
        #[cfg(all(target_arch = "wasm32", not(target_os = "wasi")))]
        {
            self.millis.checked_sub(earlier.millis).map(Duration::from_millis)
        }
    }

    /// Returns `Some(t)` where `t` is the time `self + duration` if it can be represented.
    #[must_use]
    pub fn checked_add(&self, duration: Duration) -> Option<Self> {
        #[cfg(not(all(target_arch = "wasm32", not(target_os = "wasi"))))]
        {
            self.inner.checked_add(duration).map(|inner| Self { inner })
        }
        #[cfg(all(target_arch = "wasm32", not(target_os = "wasi")))]
        {
            let add_ms = u64::try_from(duration.as_millis()).ok()?;
            self.millis.checked_add(add_ms).map(|millis| Self { millis })
        }
    }

    /// Returns `Some(t)` where `t` is the time `self - duration` if it can be represented.
    #[must_use]
    pub fn checked_sub(&self, duration: Duration) -> Option<Self> {
        #[cfg(not(all(target_arch = "wasm32", not(target_os = "wasi"))))]
        {
            self.inner.checked_sub(duration).map(|inner| Self { inner })
        }
        #[cfg(all(target_arch = "wasm32", not(target_os = "wasi")))]
        {
            let sub_ms = u64::try_from(duration.as_millis()).ok()?;
            self.millis.checked_sub(sub_ms).map(|millis| Self { millis })
        }
    }
}

impl Instant {
    /// Returns the amount of time elapsed from an earlier instant to this one, or
    /// `Duration::ZERO` if `earlier` is later than `self`.
    #[must_use]
    pub fn saturating_duration_since(&self, earlier: Self) -> Duration {
        self.duration_since(earlier)
    }
}

impl Add<Duration> for Instant {
    type Output = Self;

    /// # Panics
    ///
    /// Panics if the resulting instant cannot be represented.
    fn add(self, duration: Duration) -> Self {
        self.checked_add(duration)
            .expect("overflow when adding a duration to an instant")
    }
}

impl AddAssign<Duration> for Instant {
    fn add_assign(&mut self, duration: Duration) {
        *self = *self + duration;
    }
}

impl Sub<Duration> for Instant {
    type Output = Self;

    /// # Panics
    ///
    /// Panics if the resulting instant cannot be represented.
    fn sub(self, duration: Duration) -> Self {
        self.checked_sub(duration)
            .expect("overflow when subtracting a duration from an instant")
    }
}

impl SubAssign<Duration> for Instant {
    fn sub_assign(&mut self, duration: Duration) {
        *self = *self - duration;
    }
}

impl Sub for Instant {
    type Output = Duration;

    /// Saturates to `Duration::ZERO` when `earlier` is later than `self`.
    fn sub(self, earlier: Self) -> Duration {
        self.duration_since(earlier)
    }
}

/// Returns the current monotonic [`Instant`].
///
/// ```
/// let t0 = laravel_rt::now();
/// let t1 = laravel_rt::now();
/// assert!(t1 >= t0);
/// ```
#[must_use]
pub fn now() -> Instant {
    Instant::now()
}

/// Error returned when awaiting a [`JoinHandle`] fails.
#[derive(Debug)]
pub struct JoinError {
    cancelled: bool,
    panicked: bool,
    message: String,
}

impl JoinError {
    /// Returns `true` if the task was cancelled before completing.
    #[must_use]
    pub fn is_cancelled(&self) -> bool {
        self.cancelled
    }

    /// Returns `true` if the task terminated due to a panic.
    #[must_use]
    pub fn is_panic(&self) -> bool {
        self.panicked
    }

    /// The panic's payload, to resume unwinding with. Only its message is kept, so that is the payload.
    #[must_use]
    pub fn into_panic(self) -> Box<dyn std::any::Any + Send + 'static> {
        Box::new(self.message)
    }
}

impl fmt::Display for JoinError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.message)
    }
}

impl std::error::Error for JoinError {}

#[cfg(not(all(target_arch = "wasm32", not(target_os = "wasi"))))]
impl From<tokio::task::JoinError> for JoinError {
    fn from(error: tokio::task::JoinError) -> Self {
        Self {
            cancelled: error.is_cancelled(),
            panicked: error.is_panic(),
            message: error.to_string(),
        }
    }
}

/// An owned permission to join on a spawned task.
///
/// Dropping the handle detaches the task; it keeps running.
pub struct JoinHandle<T> {
    inner: Inner<T>,
}

enum Inner<T> {
    #[cfg(not(all(target_arch = "wasm32", not(target_os = "wasi"))))]
    Task(tokio::task::JoinHandle<T>),
    #[cfg(all(target_arch = "wasm32", not(target_os = "wasi")))]
    Task(workers::Task<T>),
    /// The work already ran inline: `spawn_blocking` on WebAssembly.
    #[cfg_attr(not(target_arch = "wasm32"), allow(dead_code))]
    Ready(Option<T>),
}

// The output is only ever moved out of the handle, never pinned in place.
impl<T> Unpin for JoinHandle<T> {}

impl<T> fmt::Debug for JoinHandle<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("JoinHandle").finish_non_exhaustive()
    }
}

impl<T> JoinHandle<T> {
    /// Aborts the task associated with this handle. Work that already ran inline is unaffected.
    pub fn abort(&self) {
        match &self.inner {
            #[cfg(not(all(target_arch = "wasm32", not(target_os = "wasi"))))]
            Inner::Task(task) => task.abort(),
            #[cfg(all(target_arch = "wasm32", not(target_os = "wasi")))]
            Inner::Task(task) => task.abort(),
            Inner::Ready(_) => {}
        }
    }

    /// Checks whether the task associated with this handle has finished.
    #[must_use]
    pub fn is_finished(&self) -> bool {
        match &self.inner {
            #[cfg(not(all(target_arch = "wasm32", not(target_os = "wasi"))))]
            Inner::Task(task) => task.is_finished(),
            #[cfg(all(target_arch = "wasm32", not(target_os = "wasi")))]
            Inner::Task(task) => task.is_finished(),
            Inner::Ready(_) => true,
        }
    }
}

impl<T> Future for JoinHandle<T> {
    type Output = Result<T, JoinError>;

    /// # Panics
    ///
    /// Panics if polled again after it returned `Poll::Ready`.
    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        match &mut self.get_mut().inner {
            #[cfg(not(all(target_arch = "wasm32", not(target_os = "wasi"))))]
            Inner::Task(task) => Pin::new(task).poll(cx).map_err(JoinError::from),
            #[cfg(all(target_arch = "wasm32", not(target_os = "wasi")))]
            Inner::Task(task) => task.poll(cx).map(|output| {
                output.ok_or_else(|| JoinError {
                    cancelled: true,
                    panicked: false,
                    message: "task was cancelled".into(),
                })
            }),
            Inner::Ready(output) => {
                let _ = cx;
                Poll::Ready(Ok(output.take().expect("`JoinHandle` polled after completion")))
            }
        }
    }
}

/// Returns the wall-clock time.
///
/// Use it instead of `std::time::SystemTime::now()`, which panics on Cloudflare Workers. There the
/// time comes from JavaScript's `Date`, has millisecond resolution and only advances across I/O.
///
/// ```
/// assert!(laravel_rt::system_time() > std::time::UNIX_EPOCH);
/// ```
#[must_use]
pub fn system_time() -> std::time::SystemTime {
    #[cfg(not(all(target_arch = "wasm32", not(target_os = "wasi"))))]
    {
        std::time::SystemTime::now()
    }
    #[cfg(all(target_arch = "wasm32", not(target_os = "wasi")))]
    {
        std::time::UNIX_EPOCH + Duration::from_millis(workers::wall_millis())
    }
}

/// Error returned by [`timeout`] when the deadline elapses before the future completes.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Elapsed;

impl fmt::Display for Elapsed {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("deadline has elapsed")
    }
}

impl std::error::Error for Elapsed {}

/// Runs `future` to completion on a new current-thread Tokio runtime, with timers enabled.
///
/// This is the per-request runtime of the WASI target: its entry point calls `block_on` once per
/// request, and everything in this crate then works inside it. Cloudflare Workers has no
/// equivalent, because the isolate already drives the request's future.
///
/// # Panics
///
/// Panics if the runtime cannot be built, or if called from inside another runtime.
///
/// ```
/// let answer = laravel_rt::block_on(async { laravel_rt::spawn(async { 42 }).await.unwrap() });
/// assert_eq!(answer, 42);
/// ```
#[cfg(not(all(target_arch = "wasm32", not(target_os = "wasi"))))]
pub fn block_on<F: Future>(future: F) -> F::Output {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("the current-thread runtime should build")
        .block_on(future)
}

/// The runtime a process runs its work on: Tokio's multi-thread runtime natively, and its
/// current-thread runtime on WASI, where a guest has one thread.
///
/// # Errors
///
/// Fails when Tokio cannot build the runtime.
///
/// ```
/// let runtime = laravel_rt::runtime().unwrap();
/// assert_eq!(runtime.block_on(async { 42 }), 42);
/// ```
#[cfg(not(all(target_arch = "wasm32", not(target_os = "wasi"))))]
pub fn runtime() -> std::io::Result<tokio::runtime::Runtime> {
    #[cfg(not(target_arch = "wasm32"))]
    {
        tokio::runtime::Runtime::new()
    }
    #[cfg(target_arch = "wasm32")]
    {
        tokio::runtime::Builder::new_current_thread().enable_all().build()
    }
}

/// The tasks [spawned](spawn) while one Cloudflare Workers request is handled, and by those tasks
/// in turn.
///
/// Workers stops a request's work when its response is done, unless the request is told to wait,
/// and a request may only wait for work of its own. The Workers entry runs each request in a scope
/// and hands [`idle`](Self::idle) to `waitUntil`, so that detached tasks get to finish, for as long
/// as Workers lets a request wait.
#[cfg(all(target_arch = "wasm32", not(target_os = "wasi")))]
#[derive(Clone, Debug, Default)]
pub struct TaskScope(std::sync::Arc<workers::Scope>);

#[cfg(all(target_arch = "wasm32", not(target_os = "wasi")))]
impl TaskScope {
    /// A scope with no tasks.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Runs `future` so that every task it spawns belongs to this scope.
    pub fn run<F: Future>(&self, future: F) -> impl Future<Output = F::Output> + use<F> {
        workers::Scoped::new(std::sync::Arc::clone(&self.0), future)
    }

    /// Resolves once every task of this scope has finished or been aborted.
    pub fn idle(&self) -> impl Future<Output = ()> + 'static {
        workers::Idle(std::sync::Arc::clone(&self.0))
    }

    /// Returns `true` when no task belonging to this scope is currently running.
    #[must_use]
    pub fn is_idle(&self) -> bool {
        self.0.is_idle()
    }
}

/// Spawns a new asynchronous task, returning a [`JoinHandle`] for it.
///
/// ```
/// # tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap().block_on(async {
/// let handle = laravel_rt::spawn(async { 21 * 2 });
/// assert_eq!(handle.await.unwrap(), 42);
/// # });
/// ```
pub fn spawn<F>(future: F) -> JoinHandle<F::Output>
where
    F: Future + Send + 'static,
    F::Output: Send + 'static,
{
    #[cfg(not(all(target_arch = "wasm32", not(target_os = "wasi"))))]
    {
        JoinHandle {
            inner: Inner::Task(tokio::spawn(future)),
        }
    }
    #[cfg(all(target_arch = "wasm32", not(target_os = "wasi")))]
    {
        JoinHandle {
            inner: Inner::Task(workers::spawn(future)),
        }
    }
}

/// Runs the provided closure on a thread where blocking is acceptable.
///
/// On native targets this delegates to `tokio::task::spawn_blocking`. WebAssembly targets have no
/// thread pool: the closure runs inline before this function returns, and the returned handle is
/// already finished. Keep such work short there, because it blocks the request.
///
/// ```
/// # tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap().block_on(async {
/// let handle = laravel_rt::spawn_blocking(|| 10 + 5);
/// assert_eq!(handle.await.unwrap(), 15);
/// # });
/// ```
pub fn spawn_blocking<F, R>(f: F) -> JoinHandle<R>
where
    F: FnOnce() -> R + Send + 'static,
    R: Send + 'static,
{
    #[cfg(not(target_arch = "wasm32"))]
    {
        JoinHandle {
            inner: Inner::Task(tokio::task::spawn_blocking(f)),
        }
    }
    #[cfg(target_arch = "wasm32")]
    {
        JoinHandle {
            inner: Inner::Ready(Some(f())),
        }
    }
}

/// The instant `duration` from now, or the end of the clock when that overflows it, as
/// `Duration::MAX` does.
#[cfg(all(target_arch = "wasm32", not(target_os = "wasi")))]
fn workers_deadline(duration: Duration) -> Instant {
    now().checked_add(duration).unwrap_or(Instant { millis: u64::MAX })
}

/// Waits until `duration` has elapsed.
///
/// ```
/// # use std::time::Duration;
/// # tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap().block_on(async {
/// let start = laravel_rt::now();
/// laravel_rt::sleep(Duration::from_millis(10)).await;
/// assert!(start.elapsed() >= Duration::from_millis(5));
/// # });
/// ```
pub async fn sleep(duration: Duration) {
    #[cfg(not(all(target_arch = "wasm32", not(target_os = "wasi"))))]
    {
        tokio::time::sleep(duration).await;
    }
    #[cfg(all(target_arch = "wasm32", not(target_os = "wasi")))]
    {
        sleep_until(workers_deadline(duration)).await;
    }
}

/// Waits until `deadline` is reached. Returns immediately if it is already in the past.
///
/// ```
/// # use std::time::Duration;
/// # tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap().block_on(async {
/// let deadline = laravel_rt::now() + Duration::from_millis(10);
/// laravel_rt::sleep_until(deadline).await;
/// assert!(laravel_rt::now() >= deadline);
/// # });
/// ```
pub async fn sleep_until(deadline: Instant) {
    #[cfg(not(all(target_arch = "wasm32", not(target_os = "wasi"))))]
    {
        tokio::time::sleep_until(tokio::time::Instant::from_std(deadline.inner)).await;
    }
    #[cfg(all(target_arch = "wasm32", not(target_os = "wasi")))]
    {
        // One `setTimeout` cannot cover more than `i32::MAX` milliseconds, and may fire a millisecond
        // early, so keep sleeping until the clock agrees.
        loop {
            workers::Sleep::new(deadline.duration_since(now())).await;
            if now() >= deadline {
                break;
            }
        }
    }
}

/// Yields execution back to the runtime so other tasks can make progress.
///
/// ```
/// # tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap().block_on(async {
/// laravel_rt::yield_now().await;
/// # });
/// ```
pub async fn yield_now() {
    #[cfg(not(all(target_arch = "wasm32", not(target_os = "wasi"))))]
    {
        tokio::task::yield_now().await;
    }
    #[cfg(all(target_arch = "wasm32", not(target_os = "wasi")))]
    {
        workers::YieldNow(false).await;
    }
}

/// Requires a `Future` to complete before `deadline` is reached.
///
/// # Errors
///
/// Returns [`Elapsed`] if `deadline` is reached before `future` resolves.
///
/// ```
/// # use std::time::Duration;
/// # tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap().block_on(async {
/// let deadline = laravel_rt::now() + Duration::from_millis(10);
/// let err = laravel_rt::timeout_at(deadline, laravel_rt::sleep(Duration::from_secs(5))).await;
/// assert!(err.is_err());
/// # });
/// ```
pub async fn timeout_at<F>(deadline: Instant, future: F) -> Result<F::Output, Elapsed>
where
    F: Future,
{
    #[cfg(not(all(target_arch = "wasm32", not(target_os = "wasi"))))]
    {
        tokio::time::timeout_at(tokio::time::Instant::from_std(deadline.inner), future)
            .await
            .map_err(|_| Elapsed)
    }
    #[cfg(all(target_arch = "wasm32", not(target_os = "wasi")))]
    {
        let mut future = std::pin::pin!(future);
        let mut timer = std::pin::pin!(sleep_until(deadline));
        std::future::poll_fn(|cx| {
            if let Poll::Ready(output) = future.as_mut().poll(cx) {
                return Poll::Ready(Ok(output));
            }
            timer.as_mut().poll(cx).map(|()| Err(Elapsed))
        })
        .await
    }
}

/// Requires a `Future` to complete before the specified `duration` has elapsed.
///
/// # Errors
///
/// Returns [`Elapsed`] if `duration` elapses before `future` resolves.
///
/// ```
/// # use std::time::Duration;
/// # tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap().block_on(async {
/// let ok = laravel_rt::timeout(Duration::from_millis(50), async { 7 }).await;
/// assert_eq!(ok, Ok(7));
///
/// let err = laravel_rt::timeout(
///     Duration::from_millis(10),
///     laravel_rt::sleep(Duration::from_secs(5)),
/// )
/// .await;
/// assert!(err.is_err());
/// # });
/// ```
pub async fn timeout<F>(duration: Duration, future: F) -> Result<F::Output, Elapsed>
where
    F: Future,
{
    #[cfg(not(all(target_arch = "wasm32", not(target_os = "wasi"))))]
    {
        tokio::time::timeout(duration, future).await.map_err(|_| Elapsed)
    }
    #[cfg(all(target_arch = "wasm32", not(target_os = "wasi")))]
    {
        timeout_at(workers_deadline(duration), future).await
    }
}

/// A periodic timer returned by [`interval`].
#[derive(Debug)]
pub struct Interval {
    period: Duration,
    #[cfg(not(all(target_arch = "wasm32", not(target_os = "wasi"))))]
    inner: tokio::time::Interval,
    #[cfg(all(target_arch = "wasm32", not(target_os = "wasi")))]
    next: Instant,
}

impl Interval {
    /// Completes when the next instant in the interval has been reached, and returns that instant.
    /// The first tick of an [`interval`] completes immediately.
    pub async fn tick(&mut self) -> Instant {
        #[cfg(not(all(target_arch = "wasm32", not(target_os = "wasi"))))]
        {
            Instant {
                inner: self.inner.tick().await.into_std(),
            }
        }
        #[cfg(all(target_arch = "wasm32", not(target_os = "wasi")))]
        {
            let tick = self.next;
            sleep_until(tick).await;
            self.next = tick + self.period;
            tick
        }
    }

    /// Returns the period of this interval.
    #[must_use]
    pub fn period(&self) -> Duration {
        self.period
    }

    /// Resets the interval to complete one period after the current time.
    pub fn reset(&mut self) {
        #[cfg(not(all(target_arch = "wasm32", not(target_os = "wasi"))))]
        {
            self.inner.reset();
        }
        #[cfg(all(target_arch = "wasm32", not(target_os = "wasi")))]
        {
            self.next = now() + self.period;
        }
    }
}

/// Creates a new [`Interval`] that yields with interval of `period`.
///
/// # Panics
///
/// Panics if `period` is zero.
///
/// ```
/// # use std::time::Duration;
/// # tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap().block_on(async {
/// let mut iv = laravel_rt::interval(Duration::from_millis(5));
/// assert_eq!(iv.period(), Duration::from_millis(5));
/// let first = iv.tick().await;
/// let second = iv.tick().await;
/// assert!(second >= first);
/// # });
/// ```
#[must_use]
pub fn interval(period: Duration) -> Interval {
    assert!(!period.is_zero(), "interval period must be non-zero");
    #[cfg(not(all(target_arch = "wasm32", not(target_os = "wasi"))))]
    {
        Interval {
            period,
            inner: tokio::time::interval(period),
        }
    }
    #[cfg(all(target_arch = "wasm32", not(target_os = "wasi")))]
    {
        Interval { period, next: now() }
    }
}

/// Creates a new [`Interval`] whose first tick completes at `start`, then every `period`.
///
/// # Panics
///
/// Panics if `period` is zero.
///
/// ```
/// # use std::time::Duration;
/// # tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap().block_on(async {
/// let start = laravel_rt::now() + Duration::from_millis(5);
/// let mut iv = laravel_rt::interval_at(start, Duration::from_millis(5));
/// assert!(iv.tick().await >= start);
/// # });
/// ```
#[must_use]
pub fn interval_at(start: Instant, period: Duration) -> Interval {
    assert!(!period.is_zero(), "interval period must be non-zero");
    #[cfg(not(all(target_arch = "wasm32", not(target_os = "wasi"))))]
    {
        Interval {
            period,
            inner: tokio::time::interval_at(tokio::time::Instant::from_std(start.inner), period),
        }
    }
    #[cfg(all(target_arch = "wasm32", not(target_os = "wasi")))]
    {
        Interval { period, next: start }
    }
}

/// The process's id, as [`std::process::id`] gives it. A WebAssembly guest has none, and asking
/// panics, so there it is `0`: use it to tell processes apart, not as a secret or a unique name.
#[must_use]
pub fn process_id() -> u32 {
    #[cfg(not(target_arch = "wasm32"))]
    {
        std::process::id()
    }
    #[cfg(target_arch = "wasm32")]
    {
        0
    }
}

/// The directory for temporary files, as [`std::env::temp_dir`] gives it.
///
/// On WebAssembly, where asking the standard library panics, it is the `TMPDIR` variable, or `/tmp`
/// without one. The host has to preopen it for a file to be made there.
#[must_use]
pub fn temp_dir() -> std::path::PathBuf {
    #[cfg(not(target_arch = "wasm32"))]
    {
        std::env::temp_dir()
    }
    #[cfg(target_arch = "wasm32")]
    {
        std::env::var_os("TMPDIR").map_or_else(|| "/tmp".into(), Into::into)
    }
}
