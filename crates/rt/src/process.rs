//! The part of `tokio::process` the framework uses, for WebAssembly, where a guest cannot start a
//! process. A command can be built as usual; starting it fails with
//! [`std::io::ErrorKind::Unsupported`], so no [`Child`] ever exists.

#![expect(
    clippy::missing_errors_doc,
    clippy::unused_async,
    reason = "each function has the shape of the Tokio function it names"
)]

use std::convert::Infallible;
use std::ffi::OsStr;
use std::io;
use std::path::Path;
use std::process::{ExitStatus, Stdio};

fn unsupported() -> io::Error {
    io::Error::new(io::ErrorKind::Unsupported, "a WebAssembly guest cannot start a process")
}

/// `tokio::process::Command`. Every setting is accepted and dropped.
#[derive(Debug, Default)]
pub struct Command(());

impl Command {
    /// A command that would run `program`.
    pub fn new(_program: impl AsRef<OsStr>) -> Self {
        Self(())
    }

    /// Adds an argument.
    pub fn arg(&mut self, _arg: impl AsRef<OsStr>) -> &mut Self {
        self
    }

    /// Adds arguments.
    pub fn args<I, S>(&mut self, _args: I) -> &mut Self
    where
        I: IntoIterator<Item = S>,
        S: AsRef<OsStr>,
    {
        self
    }

    /// Sets a variable.
    pub fn env(&mut self, _key: impl AsRef<OsStr>, _value: impl AsRef<OsStr>) -> &mut Self {
        self
    }

    /// Sets variables.
    pub fn envs<I, K, V>(&mut self, _vars: I) -> &mut Self
    where
        I: IntoIterator<Item = (K, V)>,
        K: AsRef<OsStr>,
        V: AsRef<OsStr>,
    {
        self
    }

    /// Removes a variable.
    pub fn env_remove(&mut self, _key: impl AsRef<OsStr>) -> &mut Self {
        self
    }

    /// Clears the variables.
    pub fn env_clear(&mut self) -> &mut Self {
        self
    }

    /// Sets the working directory.
    pub fn current_dir(&mut self, _dir: impl AsRef<Path>) -> &mut Self {
        self
    }

    /// Sets standard input.
    pub fn stdin(&mut self, _cfg: impl Into<Stdio>) -> &mut Self {
        self
    }

    /// Sets standard output.
    pub fn stdout(&mut self, _cfg: impl Into<Stdio>) -> &mut Self {
        self
    }

    /// Sets standard error.
    pub fn stderr(&mut self, _cfg: impl Into<Stdio>) -> &mut Self {
        self
    }

    /// Whether dropping the child kills it.
    pub fn kill_on_drop(&mut self, _kill_on_drop: bool) -> &mut Self {
        self
    }

    /// Always fails: no process can be started.
    pub fn spawn(&mut self) -> io::Result<Child> {
        Err(unsupported())
    }

    /// Always fails: no process can be started.
    pub async fn status(&mut self) -> io::Result<ExitStatus> {
        Err(unsupported())
    }
}

/// A pipe to a child that cannot exist.
pub type Pipe = tokio::io::Empty;

/// `tokio::process::Child`. None can be made.
#[derive(Debug)]
pub struct Child {
    /// The child's standard input.
    pub stdin: Option<Pipe>,
    /// The child's standard output.
    pub stdout: Option<Pipe>,
    /// The child's standard error.
    pub stderr: Option<Pipe>,
    never: Infallible,
}

impl Child {
    /// The process's ID.
    #[must_use]
    pub fn id(&self) -> Option<u32> {
        match self.never {}
    }

    /// Asks the process to stop.
    pub fn start_kill(&mut self) -> io::Result<()> {
        match self.never {}
    }

    /// Waits for the process to exit.
    pub async fn wait(&mut self) -> io::Result<ExitStatus> {
        match self.never {}
    }
}
