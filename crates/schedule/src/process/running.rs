use std::fmt;
use std::panic::resume_unwind;
use std::pin::Pin;
use std::task::{Context as TaskContext, Poll};

use crate::rt::{JoinError, JoinHandle};
use futures_util::{Stream, StreamExt};
use jiff::ZonedDateTimeArithmetic;
use tokio::sync::mpsc;

use super::driver::Control;
#[cfg(unix)]
use super::driver::Signal;
use super::{Output, ProcessResult};
use crate::Result;

/// A process [started](super::Process::start) in the background.
///
/// A background task reads the output as the process runs, so the process never blocks on a full
/// pipe. Call [`wait`](Self::wait) to wait for the process to finish, or [`stop`](Self::stop) to
/// stop it gracefully. Dropping the handle kills the process and, on Unix, every program it
/// started.
///
/// ```no_run
/// use laravel::process::Process;
/// use laravel::stream::StreamExt;
///
/// # async fn example() -> laravel::Result<()> {
/// let mut import = Process::new(["bash", "import.sh"]).forever().start()?;
/// let mut chunks = import.chunks();
///
/// while let Some(output) = chunks.next().await {
///     print!("{}", output.text());
/// }
///
/// let result = import.wait().await?.ensure_successful()?;
/// # Ok(())
/// # }
/// ```
#[must_use = "dropping a `RunningProcess` kills the process"]
pub struct RunningProcess {
    command: String,
    id: Option<u32>,
    chunks: Option<Chunks>,
    outcome: Outcome,
}

enum Outcome {
    Running(Driver),
    Faked(Result<ProcessResult>),
}

struct Driver {
    task: JoinHandle<Result<ProcessResult>>,
    controls: mpsc::UnboundedSender<Control>,
}

impl Drop for Driver {
    fn drop(&mut self) {
        self.task.abort();
    }
}

impl RunningProcess {
    pub(super) fn started(
        command: String,
        id: Option<u32>,
        task: JoinHandle<Result<ProcessResult>>,
        controls: mpsc::UnboundedSender<Control>,
        chunks: mpsc::UnboundedReceiver<Output>,
    ) -> Self {
        Self {
            command,
            id,
            chunks: Some(Chunks(chunks)),
            outcome: Outcome::Running(Driver { task, controls }),
        }
    }

    pub(super) fn faked(
        command: String,
        result: Result<ProcessResult>,
        chunks: mpsc::UnboundedReceiver<Output>,
    ) -> Self {
        Self {
            command,
            id: None,
            chunks: Some(Chunks(chunks)),
            outcome: Outcome::Faked(result),
        }
    }

    /// The command line that's running.
    pub fn command(&self) -> &str {
        &self.command
    }

    /// The operating system's ID for the process, or `None` for a faked process.
    pub fn id(&self) -> Option<u32> {
        self.id
    }

    /// Whether the process is still running or Laravel is still reading its output.
    pub fn running(&self) -> bool {
        match &self.outcome {
            Outcome::Running(driver) => !driver.task.is_finished(),
            Outcome::Faked(_) => false,
        }
    }

    /// Take a stream of the process's output, one chunk at a time as Laravel reads it.
    ///
    /// The stream holds every chunk since the process started, exactly as the process wrote it,
    /// except chunks that [`wait_until`](Self::wait_until) already read. A chunk may hold part of
    /// a line or several lines. The stream ends when the process closes its output.
    ///
    /// Chunks stay queued in memory until you read them. If you won't read a long-running
    /// process's output, start the process [quietly](super::Process::quietly) and drop its chunks
    /// with `drop(process.chunks())`.
    ///
    /// # Panics
    ///
    /// Panics if an earlier call already took the chunks.
    #[track_caller]
    pub fn chunks(&mut self) -> Chunks {
        let Some(chunks) = self.chunks.take() else {
            panic!("the output of `{}` was already taken", self.command)
        };

        chunks
    }

    /// Wait until a chunk of output satisfies the predicate, such as a server saying it's ready.
    ///
    /// Returns `true` once a chunk matches, or `false` if the output ends first. The predicate
    /// sees each chunk as Laravel read it, and a chunk may hold part of a line or several lines, so
    /// text split across two chunks doesn't match. [`chunks`](Self::chunks) doesn't return the
    /// chunks that this method read.
    ///
    /// ```no_run
    /// # async fn example() -> laravel::Result<()> {
    /// let mut server = laravel::process::Process::new(["node", "server.js"]).forever().start()?;
    ///
    /// if !server.wait_until(|output| output.text().contains("Listening")).await {
    ///     server.wait().await?.ensure_successful()?;
    /// }
    /// # Ok(())
    /// # }
    /// ```
    ///
    /// # Panics
    ///
    /// Panics if [`chunks`](Self::chunks) already took the output.
    pub async fn wait_until(&mut self, mut predicate: impl FnMut(&Output) -> bool) -> bool {
        let Some(chunks) = self.chunks.as_mut() else {
            panic!("the output of `{}` was already taken", self.command)
        };

        while let Some(output) = chunks.next().await {
            if predicate(&output) {
                return true;
            }
        }

        false
    }

    /// Send a signal to the process, such as [`Signal::Terminate`] or [`Signal::User2`].
    ///
    /// The process runs in its own process group, so the signal also reaches the programs it
    /// started. A faked process ignores signals.
    ///
    /// ```no_run
    /// use laravel::console::Signal;
    ///
    /// # async fn example() -> laravel::Result<()> {
    /// let process = laravel::process::Process::new(["bash", "import.sh"]).start()?;
    /// process.signal(Signal::Terminate)?;
    /// # Ok(())
    /// # }
    /// ```
    ///
    /// # Errors
    ///
    /// Returns an error if [`Signal::Unix`] holds a number that isn't a signal, or if the process
    /// has already finished.
    #[cfg(unix)]
    #[track_caller]
    pub fn signal(&self, signal: Signal) -> Result<()> {
        let Outcome::Running(driver) = &self.outcome else {
            return Ok(());
        };

        if !is_signal(signal.number()) {
            return Err(crate::error::fail(format!(
                "can't send signal {} to `{}`: it isn't a signal",
                signal.number(),
                self.command
            )));
        }

        // Avoid `map_err` so the error points to the caller rather than a closure...
        match driver.controls.send(Control::Signal(signal)) {
            Ok(()) => Ok(()),
            Err(_) => Err(crate::error::fail(format!(
                "the process `{}` has already finished",
                self.command
            ))),
        }
    }

    /// Stop the process gracefully, and return its result.
    ///
    /// On Unix, `stop` sends [`Signal::Terminate`] to the process and the programs it started. If
    /// the process is still running after the grace period, such as `10.seconds()` or a
    /// `std::time::Duration`, `stop` kills them. On Windows, `stop` kills the process immediately.
    /// If the process finishes on its own first, `stop` returns its result as usual. Dropping the
    /// future kills the process.
    ///
    /// ```no_run
    /// use laravel::process::Process;
    /// use laravel::time::ToSpan;
    ///
    /// # async fn example() -> laravel::Result<()> {
    /// let server = Process::new(["node", "bootstrap/ssr/app.js"]).forever().start()?;
    /// // ...
    /// let result = server.stop(10.seconds()).await?;
    /// # Ok(())
    /// # }
    /// ```
    ///
    /// # Errors
    ///
    /// Returns an error if the process timed out before it was stopped, or if its output can't be
    /// read.
    ///
    /// # Panics
    ///
    /// Resumes a panic from the [`on_output`](super::Process::on_output) callback.
    #[cfg_attr(not(unix), expect(unused_variables, reason = "Windows has no termination signal"))]
    #[track_caller]
    pub fn stop(self, grace: impl Into<ZonedDateTimeArithmetic>) -> impl Future<Output = Result<ProcessResult>> + Send {
        let grace = crate::clock::exact_duration(grace);
        drop(self.chunks);

        crate::error::returned_here(async move {
            let mut driver = match self.outcome {
                Outcome::Running(driver) => driver,
                Outcome::Faked(result) => return result,
            };

            #[cfg(unix)]
            {
                let _ = driver.controls.send(Control::Signal(Signal::Terminate));
                if let Ok(joined) = tokio::time::timeout(grace, &mut driver.task).await {
                    return result(joined);
                }
            }
            let _ = driver.controls.send(Control::Kill);

            result((&mut driver.task).await)
        })
    }

    /// Wait for the process to finish and return its result.
    ///
    /// Dropping the future, such as when a request is cancelled, kills the process.
    ///
    /// # Errors
    ///
    /// Returns an error if the process times out or its output can't be read.
    ///
    /// # Panics
    ///
    /// Resumes a panic from the [`on_output`](super::Process::on_output) callback.
    #[track_caller]
    pub fn wait(self) -> impl Future<Output = Result<ProcessResult>> + Send {
        drop(self.chunks);

        crate::error::returned_here(async move {
            match self.outcome {
                Outcome::Running(mut driver) => result((&mut driver.task).await),
                Outcome::Faked(result) => result,
            }
        })
    }
}

#[cfg(unix)]
fn is_signal(number: i32) -> bool {
    // SAFETY: both calls only write to the set they're given, which lives on this stack...
    unsafe {
        let mut set = std::mem::zeroed();
        libc::sigemptyset(&mut set);
        libc::sigaddset(&mut set, number) == 0
    }
}

fn result(joined: std::result::Result<Result<ProcessResult>, JoinError>) -> Result<ProcessResult> {
    match joined {
        Ok(result) => result,
        Err(error) if error.is_panic() => resume_unwind(error.into_panic()),
        Err(error) => Err(error.into()),
    }
}

impl fmt::Debug for RunningProcess {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RunningProcess")
            .field("command", &self.command)
            .field("id", &self.id)
            .field("running", &self.running())
            .finish_non_exhaustive()
    }
}

/// A [`Stream`] of a running process's [`Output`], one chunk at a time.
///
/// Read the stream with [`StreamExt`](crate::stream::StreamExt), in a loop or with `select!`.
pub struct Chunks(mpsc::UnboundedReceiver<Output>);

impl Stream for Chunks {
    type Item = Output;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut TaskContext<'_>) -> Poll<Option<Output>> {
        self.0.poll_recv(cx)
    }
}

impl fmt::Debug for Chunks {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Chunks").finish_non_exhaustive()
    }
}
