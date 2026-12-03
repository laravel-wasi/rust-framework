//! The part of `tracing-appender` the logger uses, for WebAssembly. `tracing-appender` writes from a
//! thread of its own and rotates files through symlinks, and a guest has neither. Here a line is
//! written where it is logged, and the `daily` channel can't be opened.

use std::fmt;
use std::io::{self, Write};
use std::sync::{Arc, Mutex, PoisonError};

use tracing_subscriber::fmt::MakeWriter;

/// A writer shared by every clone, which writes each line as it arrives.
#[derive(Clone)]
pub(crate) struct NonBlocking(Arc<Mutex<Box<dyn Write + Send>>>);

impl fmt::Debug for NonBlocking {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("NonBlocking").finish_non_exhaustive()
    }
}

impl Write for NonBlocking {
    fn write(&mut self, buffer: &[u8]) -> io::Result<usize> {
        let mut writer = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        writer.write_all(buffer)?;
        writer.flush()?;
        Ok(buffer.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner).flush()
    }
}

impl<'a> MakeWriter<'a> for NonBlocking {
    type Writer = Self;

    fn make_writer(&'a self) -> Self::Writer {
        self.clone()
    }
}

/// Nothing is buffered, so there is nothing to flush when it drops.
#[derive(Debug)]
pub(crate) struct WorkerGuard(());

pub(crate) fn non_blocking(writer: impl Write + Send + 'static) -> (NonBlocking, WorkerGuard) {
    (NonBlocking(Arc::new(Mutex::new(Box::new(writer)))), WorkerGuard(()))
}

pub(crate) mod non_blocking {
    pub(crate) use super::{NonBlocking, WorkerGuard};
}

pub(crate) mod rolling {
    use std::io;
    use std::path::Path;

    #[derive(Clone, Copy, Debug)]
    pub(crate) struct Rotation;

    impl Rotation {
        pub(crate) const DAILY: Self = Self;
    }

    /// Why log files can't be written: always that WebAssembly doesn't support them yet.
    #[derive(Debug, thiserror::Error)]
    #[error("rotating log files are not supported on WebAssembly")]
    pub struct InitError(());

    #[derive(Debug, Default)]
    pub(crate) struct Builder(());

    impl Builder {
        pub(crate) fn new() -> Self {
            Self(())
        }

        pub(crate) fn rotation(self, _rotation: Rotation) -> Self {
            self
        }

        pub(crate) fn filename_prefix(self, _prefix: &str) -> Self {
            self
        }

        pub(crate) fn filename_suffix(self, _suffix: &str) -> Self {
            self
        }

        pub(crate) fn max_log_files(self, _files: usize) -> Self {
            self
        }

        pub(crate) fn build(self, _directory: impl AsRef<Path>) -> Result<io::Sink, InitError> {
            Err(InitError(()))
        }
    }
}
