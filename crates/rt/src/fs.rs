//! `tokio::fs` for WebAssembly: the same calls, made directly on `std::fs`.
//!
//! Tokio's filesystem module hands each call to a thread pool. WASI has no threads, so there the
//! call panics; Workers has no such module at all. A guest runs one request at a time, so a call
//! that blocks holds up nothing else.
//!
//! On WASI the calls reach the directories the host preopened. A Workers isolate has no
//! filesystem, so there each call fails with [`std::io::ErrorKind::Unsupported`].

#![expect(
    clippy::missing_errors_doc,
    reason = "each function fails as the Tokio function it names does"
)]

use std::io;
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::task::{Context, Poll};

use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};

pub use std::fs::Metadata;

/// See [`tokio::fs::metadata`](https://docs.rs/tokio/latest/tokio/fs/fn.metadata.html).
#[expect(clippy::unused_async, reason = "the signature Tokio has")]
pub async fn metadata(path: impl AsRef<Path>) -> io::Result<Metadata> {
    std::fs::metadata(path)
}

/// See [`tokio::fs::read`](https://docs.rs/tokio/latest/tokio/fs/fn.read.html).
#[expect(clippy::unused_async, reason = "the signature Tokio has")]
pub async fn read(path: impl AsRef<Path>) -> io::Result<Vec<u8>> {
    std::fs::read(path)
}

/// See [`tokio::fs::read_to_string`](https://docs.rs/tokio/latest/tokio/fs/fn.read_to_string.html).
#[expect(clippy::unused_async, reason = "the signature Tokio has")]
pub async fn read_to_string(path: impl AsRef<Path>) -> io::Result<String> {
    std::fs::read_to_string(path)
}

/// See [`tokio::fs::try_exists`](https://docs.rs/tokio/latest/tokio/fs/fn.try_exists.html).
#[expect(clippy::unused_async, reason = "the signature Tokio has")]
pub async fn try_exists(path: impl AsRef<Path>) -> io::Result<bool> {
    path.as_ref().try_exists()
}

/// See [`tokio::fs::create_dir_all`](https://docs.rs/tokio/latest/tokio/fs/fn.create_dir_all.html).
#[expect(clippy::unused_async, reason = "the signature Tokio has")]
pub async fn create_dir_all(path: impl AsRef<Path>) -> io::Result<()> {
    std::fs::create_dir_all(path)
}

/// See [`tokio::fs::write`](https://docs.rs/tokio/latest/tokio/fs/fn.write.html).
#[expect(clippy::unused_async, reason = "the signature Tokio has")]
pub async fn write(path: impl AsRef<Path>, contents: impl AsRef<[u8]>) -> io::Result<()> {
    std::fs::write(path, contents)
}

/// See [`tokio::fs::rename`](https://docs.rs/tokio/latest/tokio/fs/fn.rename.html).
#[expect(clippy::unused_async, reason = "the signature Tokio has")]
pub async fn rename(from: impl AsRef<Path>, to: impl AsRef<Path>) -> io::Result<()> {
    std::fs::rename(from, to)
}

/// See [`tokio::fs::remove_file`](https://docs.rs/tokio/latest/tokio/fs/fn.remove_file.html).
#[expect(clippy::unused_async, reason = "the signature Tokio has")]
pub async fn remove_file(path: impl AsRef<Path>) -> io::Result<()> {
    std::fs::remove_file(path)
}

/// See [`tokio::fs::read_dir`](https://docs.rs/tokio/latest/tokio/fs/fn.read_dir.html).
#[expect(clippy::unused_async, reason = "the signature Tokio has")]
pub async fn read_dir(path: impl AsRef<Path>) -> io::Result<ReadDir> {
    std::fs::read_dir(path).map(ReadDir)
}

/// See [`tokio::fs::ReadDir`](https://docs.rs/tokio/latest/tokio/fs/struct.ReadDir.html).
#[derive(Debug)]
pub struct ReadDir(std::fs::ReadDir);

impl ReadDir {
    /// The next entry, or `None` after the last.
    #[expect(clippy::unused_async, reason = "the signature Tokio has")]
    pub async fn next_entry(&mut self) -> io::Result<Option<DirEntry>> {
        self.0.next().map(|entry| entry.map(DirEntry)).transpose()
    }
}

/// See [`tokio::fs::DirEntry`](https://docs.rs/tokio/latest/tokio/fs/struct.DirEntry.html).
#[derive(Debug)]
pub struct DirEntry(std::fs::DirEntry);

impl DirEntry {
    /// The entry's full path.
    #[must_use]
    pub fn path(&self) -> PathBuf {
        self.0.path()
    }

    /// The entry's name, without its directory.
    #[must_use]
    pub fn file_name(&self) -> std::ffi::OsString {
        self.0.file_name()
    }

    /// The entry's metadata.
    #[expect(clippy::unused_async, reason = "the signature Tokio has")]
    pub async fn metadata(&self) -> io::Result<Metadata> {
        self.0.metadata()
    }
}

/// See [`tokio::fs::File`](https://docs.rs/tokio/latest/tokio/fs/struct.File.html).
#[derive(Debug)]
pub struct File(std::fs::File);

impl File {
    /// Wraps a file opened through `std`.
    #[must_use]
    pub fn from_std(file: std::fs::File) -> Self {
        Self(file)
    }

    /// See [`tokio::fs::File::open`](https://docs.rs/tokio/latest/tokio/fs/struct.File.html#method.open).
    ///
    /// # Errors
    ///
    /// Fails when the file can't be opened.
    pub async fn open(path: impl AsRef<Path>) -> io::Result<Self> {
        std::fs::File::open(path).map(Self)
    }

    /// The file as `std` has it.
    pub async fn into_std(self) -> std::fs::File {
        self.0
    }
}

impl AsyncRead for File {
    fn poll_read(mut self: Pin<&mut Self>, _cx: &mut Context<'_>, buf: &mut ReadBuf<'_>) -> Poll<io::Result<()>> {
        let read = io::Read::read(&mut self.0, buf.initialize_unfilled());
        Poll::Ready(read.map(|count| buf.advance(count)))
    }
}

/// See [`tokio::fs::OpenOptions`](https://docs.rs/tokio/latest/tokio/fs/struct.OpenOptions.html).
#[derive(Clone, Debug)]
pub struct OpenOptions(std::fs::OpenOptions);

impl Default for OpenOptions {
    fn default() -> Self {
        Self::new()
    }
}

impl OpenOptions {
    /// Options with every flag off.
    #[must_use]
    pub fn new() -> Self {
        Self(std::fs::OpenOptions::new())
    }

    /// Whether to create the file when it is missing.
    pub fn create(&mut self, create: bool) -> &mut Self {
        self.0.create(create);
        self
    }

    /// Whether to open for writing.
    pub fn write(&mut self, write: bool) -> &mut Self {
        self.0.write(write);
        self
    }

    /// Whether writes go to the end of the file.
    pub fn append(&mut self, append: bool) -> &mut Self {
        self.0.append(append);
        self
    }

    /// Whether to empty the file on opening it.
    pub fn truncate(&mut self, truncate: bool) -> &mut Self {
        self.0.truncate(truncate);
        self
    }

    /// Opens the file at `path`.
    ///
    /// # Errors
    ///
    /// Fails when the file can't be opened with these options.
    pub async fn open(&self, path: impl AsRef<Path>) -> io::Result<File> {
        self.0.open(path).map(File)
    }
}

impl AsyncWrite for File {
    fn poll_write(mut self: Pin<&mut Self>, _cx: &mut Context<'_>, buf: &[u8]) -> Poll<io::Result<usize>> {
        Poll::Ready(io::Write::write(&mut self.0, buf))
    }

    fn poll_flush(mut self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Poll::Ready(io::Write::flush(&mut self.0))
    }

    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        self.poll_flush(cx)
    }
}
