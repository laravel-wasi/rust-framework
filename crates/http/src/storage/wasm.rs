//! Stands in for [`storage`](https://docs.rs/laravel-rust/latest/laravel/storage) on WebAssembly, where there is no
//! local directory to keep files in. Disks there are backed by the host's blob stores, and arrive with the platform
//! adapters. Until then no disk and no file response can exist: looking a disk up fails, and the rest keeps the
//! code that looks for one compiling.

use std::path::Path;

use bytes::Bytes;

use crate::Result;
use crate::config::filesystems::Filesystems;

/// The application's disks. There are none on WebAssembly yet.
#[derive(Debug)]
pub struct StorageManager(());

impl StorageManager {
    /// Creates a manager with no disks.
    #[must_use]
    pub fn new(_config: &Filesystems, _base_path: &Path) -> Self {
        Self(())
    }
}

/// A disk. None can be made on WebAssembly yet.
#[derive(Clone, Copy, Debug)]
pub enum Disk {}

impl Disk {
    /// Reads a file of at most `limit` bytes.
    ///
    /// # Errors
    ///
    /// Never returns: no disk exists to call it on.
    #[expect(clippy::unused_async, reason = "the same shape as the disk it stands in for")]
    pub async fn get_with_limit(&self, _path: &str, _limit: u64) -> Result<Bytes> {
        match *self {}
    }
}

/// The error of a read past its limit. No read happens on WebAssembly yet, so none is ever raised.
#[derive(Debug)]
pub struct TooLarge(());

impl std::fmt::Display for TooLarge {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("the file is larger than the read's limit")
    }
}

impl std::error::Error for TooLarge {}

/// Looks up a disk by name.
///
/// # Errors
///
/// Always fails: disks are not available on WebAssembly yet.
pub fn disk(name: &str) -> Result<Disk> {
    Err(crate::error::fail(format!(
        "the `{name}` disk is not available: storage disks are not supported on WebAssembly yet"
    )))
}

/// Looks up the default disk.
///
/// # Errors
///
/// Always fails: disks are not available on WebAssembly yet.
pub fn default_disk() -> Result<Disk> {
    disk("default")
}

#[doc(hidden)]
pub mod web {
    use http::{HeaderMap, Method};

    use crate::config::filesystems::Filesystems;

    /// Checks the mounts of local disks. Nothing is mounted on WebAssembly.
    ///
    /// # Errors
    ///
    /// Never fails.
    pub const fn validate(_config: &Filesystems) -> Result<(), Vec<String>> {
        Ok(())
    }

    /// Serves a file under a local disk's mount. Nothing is mounted on WebAssembly, so every request is handed back.
    ///
    /// # Errors
    ///
    /// Always returns the request.
    #[expect(
        clippy::unused_async,
        clippy::result_large_err,
        reason = "the same shape as the handler it stands in for"
    )]
    pub async fn serve(request: axum::extract::Request) -> Result<crate::http::Response, axum::extract::Request> {
        Err(request)
    }

    /// A file response waiting to be served. None can be made on WebAssembly.
    #[derive(Clone)]
    pub(crate) struct PendingStorage(pub Unservable);

    #[derive(Clone, Copy)]
    pub(crate) enum Unservable {}

    impl Unservable {
        #[expect(
            clippy::unused_async,
            reason = "the same shape as the file response it stands in for"
        )]
        pub(crate) async fn serve(
            self,
            _method: &Method,
            _headers: &HeaderMap,
        ) -> crate::Result<crate::http::Response> {
            match self {}
        }
    }
}
