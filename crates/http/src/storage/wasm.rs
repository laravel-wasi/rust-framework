//! [`storage`](https://docs.rs/laravel-rust/latest/laravel/storage) on WebAssembly, where there is no local directory to
//! keep files in.
//!
//! With the `host-blob` feature on `wasm32-wasip2`, each disk is the laravel-wasi host's disk of the same name, which
//! its `laravel.toml` declares under `[storage.disks.<name>]` and serves through `laravel-wasi:blob/store`: a
//! directory or an S3 bucket the host reaches itself. A component built with it starts on the laravel-wasi host only,
//! not on Spin or `wasmtime serve`. Without the feature, and on Workers, no disk exists and looking one up fails.
//!
//! A disk keeps objects by key, so directories are the prefixes of keys: one exists while a file is in it, and
//! [`Disk::make_directory`] has nothing to make. Reads and writes are whole: a write is sent in one piece and a stream
//! reads one chunk. Disk URLs, file responses, and fakes are not available.

#[path = "error.rs"]
#[allow(dead_code, reason = "shared with the native disks, which raise every error")]
mod error;
#[path = "keys.rs"]
mod keys;

use std::collections::BTreeMap;
use std::ops::Deref;
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::SystemTime;

use bytes::Bytes;
use futures_util::future::BoxFuture;
use futures_util::{Stream, StreamExt as _};
use percent_encoding::{AsciiSet, CONTROLS, utf8_percent_encode};

pub use self::error::{DeleteFailed, InvalidPath, NotFound, TooLarge};
use self::keys::{entries, normalize};
use crate::Result;
use crate::config::filesystems::Filesystems;
use crate::container::Inject;

/// A stream of a file's contents, in chunks.
pub type ByteStream = Pin<Box<dyn Stream<Item = Result<Bytes>> + Send + 'static>>;
/// A stream of file or directory paths, relative to the disk's root.
pub type EntryStream = Pin<Box<dyn Stream<Item = Result<String>> + Send + 'static>>;

/// A file's size, MIME type, and modification time.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct Metadata {
    /// The file's size in bytes.
    pub size: u64,
    /// The file's MIME type, or `None` when the disk doesn't know it.
    pub content_type: Option<String>,
    /// When the file was last modified, or `None` when the disk doesn't report it.
    pub last_modified: Option<SystemTime>,
}

impl Metadata {
    /// Creates file metadata from its parts (for external [`BlobBackend`] implementations).
    #[must_use]
    pub const fn new(size: u64, content_type: Option<String>, last_modified: Option<SystemTime>) -> Self {
        Self {
            size,
            content_type,
            last_modified,
        }
    }
}

/// An open file, which [`Disk::read_stream`] returns.
#[non_exhaustive]
pub struct ReadFile {
    /// The file's size, MIME type, and modification time.
    pub metadata: Metadata,
    /// The file's contents.
    pub stream: ByteStream,
}

impl std::fmt::Debug for ReadFile {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ReadFile")
            .field("metadata", &self.metadata)
            .finish_non_exhaustive()
    }
}

/// What [`Disk::put`] writes. Owned bytes or text are taken without copying, and a borrowed `&str`, `&String`,
/// `&[u8]`, or `&Vec<u8>` is copied.
pub trait Contents {
    /// Converts the contents into the bytes to write.
    fn into_bytes(self) -> Bytes;
}

macro_rules! owned_contents {
    ($($type:ty),*) => {$(
        impl Contents for $type {
            fn into_bytes(self) -> Bytes {
                Bytes::from(self)
            }
        }
    )*};
}

owned_contents!(Bytes, Vec<u8>, String, Box<[u8]>);

macro_rules! borrowed_contents {
    ($($type:ty),*) => {$(
        impl Contents for &$type {
            fn into_bytes(self) -> Bytes {
                Bytes::copy_from_slice(AsRef::<[u8]>::as_ref(self))
            }
        }
    )*};
}

borrowed_contents!(str, String, [u8], Vec<u8>, Bytes);

impl<const N: usize> Contents for &[u8; N] {
    fn into_bytes(self) -> Bytes {
        Bytes::copy_from_slice(self)
    }
}

/// An object read from a [`BlobBackend`]: its metadata, optional ETag, and bytes.
pub type BlobEntry = (Metadata, Option<String>, Bytes);

/// An asynchronous object-storage backend for WebAssembly disks (such as Cloudflare R2 via
/// `laravel-wasi-platform`, or [`MemoryBlobBackend`] for tests).
pub trait BlobBackend: Send + Sync + std::fmt::Debug + 'static {
    /// Reads an object's metadata, optional ETag, and bytes, or `None` when absent.
    fn get<'a>(&'a self, key: &'a str) -> BoxFuture<'a, Result<Option<BlobEntry>>>;

    /// Reads an object's metadata, or `None` when absent.
    fn head<'a>(&'a self, key: &'a str) -> BoxFuture<'a, Result<Option<Metadata>>>;

    /// Writes `bytes` at `key`, replacing any existing object.
    fn put<'a>(&'a self, key: &'a str, bytes: Bytes, content_type: Option<String>) -> BoxFuture<'a, Result<()>>;

    /// Deletes the object at `key`. Deleting a missing key succeeds.
    fn delete<'a>(&'a self, key: &'a str) -> BoxFuture<'a, Result<()>>;

    /// Deletes `key` only when its current ETag matches `etag`, returning `true` when deleted.
    ///
    /// Backends that do not support conditional deletes may rely on the default implementation,
    /// which deletes unconditionally.
    fn delete_if<'a>(&'a self, key: &'a str, _etag: &'a str) -> BoxFuture<'a, Result<bool>> {
        Box::pin(async move {
            self.delete(key).await?;
            Ok(true)
        })
    }

    /// Lists all keys beginning with `prefix` (or every key when `prefix` is empty).
    fn list<'a>(&'a self, prefix: &'a str) -> BoxFuture<'a, Result<Vec<String>>>;
}

/// An in-memory [`BlobBackend`] for tests and ephemeral disks on WebAssembly.
#[derive(Debug, Default)]
pub struct MemoryBlobBackend {
    objects: Mutex<BTreeMap<String, MemoryObject>>,
    next_etag: AtomicU64,
}

#[derive(Debug, Clone)]
struct MemoryObject {
    bytes: Bytes,
    content_type: Option<String>,
    etag: String,
}

impl MemoryBlobBackend {
    /// Creates an empty in-memory blob backend.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }
}

impl BlobBackend for MemoryBlobBackend {
    fn get<'a>(&'a self, key: &'a str) -> BoxFuture<'a, Result<Option<BlobEntry>>> {
        let key = key.to_owned();
        Box::pin(async move {
            let objects = self.objects.lock().unwrap_or_else(PoisonError::into_inner);
            Ok(objects.get(&key).map(|obj| {
                let meta = Metadata {
                    size: obj.bytes.len() as u64,
                    content_type: obj.content_type.clone(),
                    last_modified: None,
                };
                (meta, Some(obj.etag.clone()), obj.bytes.clone())
            }))
        })
    }

    fn head<'a>(&'a self, key: &'a str) -> BoxFuture<'a, Result<Option<Metadata>>> {
        let key = key.to_owned();
        Box::pin(async move {
            let objects = self.objects.lock().unwrap_or_else(PoisonError::into_inner);
            Ok(objects.get(&key).map(|obj| Metadata {
                size: obj.bytes.len() as u64,
                content_type: obj.content_type.clone(),
                last_modified: None,
            }))
        })
    }

    fn put<'a>(&'a self, key: &'a str, bytes: Bytes, content_type: Option<String>) -> BoxFuture<'a, Result<()>> {
        let key = key.to_owned();
        Box::pin(async move {
            let etag = format!("mem-{}", self.next_etag.fetch_add(1, Ordering::Relaxed) + 1);
            let mut objects = self.objects.lock().unwrap_or_else(PoisonError::into_inner);
            objects.insert(
                key,
                MemoryObject {
                    bytes,
                    content_type,
                    etag,
                },
            );
            Ok(())
        })
    }

    fn delete<'a>(&'a self, key: &'a str) -> BoxFuture<'a, Result<()>> {
        let key = key.to_owned();
        Box::pin(async move {
            let mut objects = self.objects.lock().unwrap_or_else(PoisonError::into_inner);
            objects.remove(&key);
            Ok(())
        })
    }

    fn delete_if<'a>(&'a self, key: &'a str, etag: &'a str) -> BoxFuture<'a, Result<bool>> {
        let key = key.to_owned();
        let etag = etag.to_owned();
        Box::pin(async move {
            let mut objects = self.objects.lock().unwrap_or_else(PoisonError::into_inner);
            if objects.get(&key).is_some_and(|obj| obj.etag == etag) {
                objects.remove(&key);
                Ok(true)
            } else {
                Ok(false)
            }
        })
    }

    fn list<'a>(&'a self, prefix: &'a str) -> BoxFuture<'a, Result<Vec<String>>> {
        let prefix = prefix.to_owned();
        Box::pin(async move {
            let objects = self.objects.lock().unwrap_or_else(PoisonError::into_inner);
            Ok(objects.keys().filter(|k| k.starts_with(&prefix)).cloned().collect())
        })
    }
}

/// A fake disk for tests, which [`storage::fake`](fake) returns.
#[derive(Clone, Debug)]
pub struct FakeDisk(Disk);

impl Deref for FakeDisk {
    type Target = Disk;
    fn deref(&self) -> &Disk {
        &self.0
    }
}

impl FakeDisk {
    /// Asserts that a file exists.
    ///
    /// # Panics
    ///
    /// Panics when the file is absent or the existence check fails.
    pub async fn assert_exists(&self, path: &str) {
        assert!(
            self.exists(path)
                .await
                .unwrap_or_else(|error| panic!("storage existence check for `{path}` failed: {error}")),
            "expected storage file `{path}` to exist"
        );
    }

    /// Asserts that a file is missing.
    ///
    /// # Panics
    ///
    /// Panics when the file exists or the existence check fails.
    pub async fn assert_missing(&self, path: &str) {
        assert!(
            self.missing(path)
                .await
                .unwrap_or_else(|error| panic!("storage existence check for `{path}` failed: {error}")),
            "expected storage file `{path}` to be missing"
        );
    }

    /// Asserts that a file's contents are exactly `expected`. Reads up to 8 MiB.
    ///
    /// # Panics
    ///
    /// Panics when the file can't be read or its contents differ.
    pub async fn assert_contents(&self, path: &str, expected: impl AsRef<[u8]>) {
        assert_eq!(
            self.get(path)
                .await
                .unwrap_or_else(|error| panic!("storage read of `{path}` failed: {error}"))
                .as_ref(),
            expected.as_ref(),
            "unexpected storage file contents for `{path}`"
        );
    }
}

/// The application's disks, by name.
#[derive(Debug)]
pub struct StorageManager {
    default: String,
    disks: Mutex<BTreeMap<String, Disk>>,
}

impl StorageManager {
    /// Creates a manager whose default disk is the one `config` names. Every other setting of a disk is the host's.
    #[must_use]
    pub fn new(config: &Filesystems, _base_path: &Path) -> Self {
        Self {
            default: config.default.clone(),
            disks: Mutex::default(),
        }
    }

    /// Registers a pre-built [`Disk`] under `name`, replacing any existing disk with that name.
    pub fn register_disk(&self, name: impl Into<String>, disk: Disk) {
        let mut disks = self.disks.lock().unwrap_or_else(PoisonError::into_inner);
        disks.insert(name.into(), disk);
    }

    /// Registers an asynchronous [`BlobBackend`] (such as Cloudflare R2) under `name` and returns
    /// the resulting [`Disk`].
    pub fn register_backend(&self, name: impl Into<String>, backend: Arc<dyn BlobBackend>) -> Disk {
        let name = name.into();
        let disk = Disk::from_backend(name.clone(), backend);
        self.register_disk(name, disk.clone());
        disk
    }

    /// Replaces `name` with an in-memory [`FakeDisk`] for tests.
    ///
    /// # Errors
    ///
    /// Never fails on WebAssembly.
    #[track_caller]
    pub fn fake(&self, name: &str) -> Result<FakeDisk> {
        let disk = self.register_backend(name, Arc::new(MemoryBlobBackend::new()));
        Ok(FakeDisk(disk))
    }

    /// Returns the disk with this name. Registered backends (such as R2 or fakes) take precedence;
    /// otherwise, with the `host-blob` feature on WASI, the host's disk is opened on first lookup.
    ///
    /// # Errors
    ///
    /// Fails when no disk is registered under that name and the host serves no disk by that name
    /// (or `host-blob` is not enabled).
    #[track_caller]
    pub fn disk(&self, name: &str) -> Result<Disk> {
        let mut disks = self.disks.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some(disk) = disks.get(name) {
            return Ok(disk.clone());
        }
        let disk = Disk(Arc::new(Inner {
            name: name.to_owned(),
            store: Store::open_host(name)?,
            public_url: None,
        }));
        disks.insert(name.to_owned(), disk.clone());
        Ok(disk)
    }

    /// Returns the default disk, which `config.filesystems.default` names.
    ///
    /// # Errors
    ///
    /// Fails when [`disk`](Self::disk) fails for that name.
    #[track_caller]
    pub fn default_disk(&self) -> Result<Disk> {
        self.disk(&self.default)
    }
}

/// A disk that keeps objects on WebAssembly (host-blob, Cloudflare R2, or an in-memory backend).
/// Clones are cheap and share the same disk.
#[derive(Clone, Debug)]
pub struct Disk(Arc<Inner>);

#[derive(Debug)]
struct Inner {
    name: String,
    store: Store,
    public_url: Option<String>,
}

const URL_SEGMENT: &AsciiSet = &CONTROLS
    .add(b' ')
    .add(b'"')
    .add(b'#')
    .add(b'%')
    .add(b'<')
    .add(b'>')
    .add(b'?')
    .add(b'`')
    .add(b'{')
    .add(b'}');

impl Disk {
    /// Creates a [`Disk`] backed by an asynchronous [`BlobBackend`] (such as Cloudflare R2).
    #[must_use]
    pub fn from_backend(name: impl Into<String>, backend: Arc<dyn BlobBackend>) -> Self {
        Self(Arc::new(Inner {
            name: name.into(),
            store: Store::Backend(backend),
            public_url: None,
        }))
    }

    /// Returns a copy of this disk configured to build public URLs under `base_url`
    /// (for example `"https://cdn.example.com"`).
    #[must_use]
    pub fn with_public_url(&self, base_url: impl Into<String>) -> Self {
        let base = base_url.into().trim_end_matches('/').to_owned();
        Self(Arc::new(Inner {
            name: self.0.name.clone(),
            store: self.0.store.clone(),
            public_url: (!base.is_empty()).then_some(base),
        }))
    }

    /// The disk's name.
    #[must_use]
    pub fn name(&self) -> &str {
        &self.0.name
    }

    /// Returns the filesystem path of a file on a local disk, or `None` on WebAssembly where disks
    /// are object stores without a local filesystem root.
    ///
    /// # Errors
    ///
    /// Fails with [`InvalidPath`] for an invalid path.
    #[track_caller]
    pub fn path(&self, path: &str) -> Result<Option<PathBuf>> {
        let _ = normalize(path, true)?;
        Ok(None)
    }

    /// Builds the public URL for `path` when the disk was configured with
    /// [`with_public_url`](Self::with_public_url).
    ///
    /// # Errors
    ///
    /// Fails with [`InvalidPath`] for an invalid path, or when the disk has no public URL.
    #[track_caller]
    pub fn url(&self, path: &str) -> Result<String> {
        let path = normalize(path, false)?;
        let Some(base) = self.0.public_url.as_deref() else {
            return Err(crate::error::fail(format!(
                "disk `{}` has no public URL configured",
                self.0.name
            )));
        };
        let encoded = path
            .split('/')
            .map(|seg| utf8_percent_encode(seg, URL_SEGMENT).to_string())
            .collect::<Vec<_>>()
            .join("/");
        Ok(format!("{base}/{encoded}"))
    }

    /// Writes `contents` to a file, replacing any file there. Its MIME type is guessed from its extension.
    ///
    /// # Errors
    ///
    /// Fails with [`InvalidPath`] for an invalid path, or when the host can't write it.
    #[track_caller]
    pub fn put(&self, path: &str, contents: impl Contents) -> impl Future<Output = Result<()>> + Send {
        let bytes = contents.into_bytes();
        crate::error::returned_here(async move {
            let path = normalize(path, false)?;
            let content_type = mime_guess::from_path(&path).first_raw().map(str::to_owned);
            self.0.store.put(&path, bytes, content_type).await
        })
    }

    /// Writes a stream to a file, replacing any file there once the stream ends.
    ///
    /// # Errors
    ///
    /// Fails with [`InvalidPath`] for an invalid path, when the stream fails, or when the host can't write it.
    #[track_caller]
    pub fn write_stream<S, E>(&self, path: &str, stream: S) -> impl Future<Output = Result<()>> + Send
    where
        S: Stream<Item = std::result::Result<Bytes, E>> + Send + 'static,
        E: Into<crate::Error> + Send + 'static,
    {
        crate::error::returned_here(async move {
            let path = normalize(path, false)?;
            let mut stream = Box::pin(stream);
            let mut bytes = Vec::new();
            while let Some(chunk) = stream.next().await {
                bytes.extend_from_slice(&chunk.map_err(Into::into)?);
            }
            let content_type = mime_guess::from_path(&path).first_raw().map(str::to_owned);
            self.0.store.put(&path, Bytes::from(bytes), content_type).await
        })
    }

    /// Opens a file, read in one chunk.
    ///
    /// # Errors
    ///
    /// Fails with [`NotFound`] when the file doesn't exist, with [`InvalidPath`] for an invalid path, or when the host
    /// can't read it.
    #[track_caller]
    pub fn read_stream(&self, path: &str) -> impl Future<Output = Result<ReadFile>> + Send {
        crate::error::returned_here(async move {
            let path = normalize(path, false)?;
            let (metadata, _, bytes) = self.0.store.get(&path).await?.ok_or_else(|| error::not_found(&path))?;
            Ok(ReadFile {
                metadata,
                stream: Box::pin(futures_util::stream::once(async move { Ok(bytes) })),
            })
        })
    }

    /// Reads a file of up to 8 MiB into memory.
    ///
    /// # Errors
    ///
    /// Fails as [`get_with_limit`](Self::get_with_limit) does.
    #[track_caller]
    pub fn get(&self, path: &str) -> impl Future<Output = Result<Bytes>> + Send {
        crate::error::returned_here(async move { self.get_with_limit(path, 8 * 1024 * 1024).await })
    }

    /// Reads a file of up to `limit` bytes into memory.
    ///
    /// # Errors
    ///
    /// Fails with [`NotFound`] when the file doesn't exist, with [`TooLarge`] when it's over `limit`, with
    /// [`InvalidPath`] for an invalid path, or when the host can't read it.
    #[track_caller]
    pub fn get_with_limit(&self, path: &str, limit: u64) -> impl Future<Output = Result<Bytes>> + Send {
        crate::error::returned_here(async move {
            let path = normalize(path, false)?;
            let metadata = self.0.store.head(&path).await?.ok_or_else(|| error::not_found(&path))?;
            if metadata.size > limit {
                return Err(error::too_large(limit));
            }
            let (_, _, bytes) = self.0.store.get(&path).await?.ok_or_else(|| error::not_found(&path))?;
            if bytes.len() as u64 > limit {
                return Err(error::too_large(limit));
            }
            Ok(bytes)
        })
    }

    /// Reads a JSON file of up to 8 MiB as a `T`.
    ///
    /// # Errors
    ///
    /// Fails when [`get`](Self::get) fails, or when the file isn't JSON that matches `T`.
    #[track_caller]
    pub fn json<T: serde::de::DeserializeOwned>(&self, path: &str) -> impl Future<Output = Result<T>> + Send {
        crate::error::returned_here(async move {
            let bytes = self.get(path).await?;
            Ok(serde_json::from_slice(&bytes)?)
        })
    }

    /// Reads a file's size, MIME type, and modification time.
    ///
    /// # Errors
    ///
    /// Fails with [`NotFound`] when the file doesn't exist, with [`InvalidPath`] for an invalid path, or when the host
    /// can't read it.
    #[track_caller]
    pub fn metadata(&self, path: &str) -> impl Future<Output = Result<Metadata>> + Send {
        crate::error::returned_here(async move {
            let path = normalize(path, false)?;
            self.0.store.head(&path).await?.ok_or_else(|| error::not_found(&path))
        })
    }

    /// Whether a file exists.
    ///
    /// # Errors
    ///
    /// Fails with [`InvalidPath`] for an invalid path, or when the host can't read it.
    #[track_caller]
    pub fn exists(&self, path: &str) -> impl Future<Output = Result<bool>> + Send {
        crate::error::returned_here(async move {
            let path = normalize(path, false)?;
            Ok(self.0.store.head(&path).await?.is_some())
        })
    }

    /// Whether a file doesn't exist.
    ///
    /// # Errors
    ///
    /// Fails as [`exists`](Self::exists) does.
    #[track_caller]
    pub fn missing(&self, path: &str) -> impl Future<Output = Result<bool>> + Send {
        crate::error::returned_here(async move { Ok(!self.exists(path).await?) })
    }

    /// A file's size in bytes.
    ///
    /// # Errors
    ///
    /// Fails as [`metadata`](Self::metadata) does.
    #[track_caller]
    pub fn size(&self, path: &str) -> impl Future<Output = Result<u64>> + Send {
        crate::error::returned_here(async move { Ok(self.metadata(path).await?.size) })
    }

    /// When a file was last modified, or `None` when the host doesn't report it.
    ///
    /// # Errors
    ///
    /// Fails as [`metadata`](Self::metadata) does.
    #[track_caller]
    pub fn last_modified(&self, path: &str) -> impl Future<Output = Result<Option<SystemTime>>> + Send {
        crate::error::returned_here(async move { Ok(self.metadata(path).await?.last_modified) })
    }

    /// A file's MIME type, or `None` when the host doesn't know it.
    ///
    /// # Errors
    ///
    /// Fails as [`metadata`](Self::metadata) does.
    #[track_caller]
    pub fn mime_type(&self, path: &str) -> impl Future<Output = Result<Option<String>>> + Send {
        crate::error::returned_here(async move { Ok(self.metadata(path).await?.content_type) })
    }

    /// Deletes a file. Deleting a missing file succeeds.
    ///
    /// # Errors
    ///
    /// Fails with [`InvalidPath`] for an invalid path, or when the host can't delete it.
    #[track_caller]
    pub fn delete(&self, path: &str) -> impl Future<Output = Result<()>> + Send {
        crate::error::returned_here(async move {
            let path = normalize(path, false)?;
            self.0.store.delete(&path).await
        })
    }

    /// Deletes several files, one at a time. Deleting a missing file succeeds.
    ///
    /// # Errors
    ///
    /// Fails with [`InvalidPath`] for an invalid path, before deleting any file, or with [`DeleteFailed`] when some
    /// files can't be deleted. The others still are.
    #[track_caller]
    pub fn delete_many(&self, paths: impl IntoIterator<Item: AsRef<str>>) -> impl Future<Output = Result<()>> + Send {
        let paths = paths
            .into_iter()
            .map(|path| normalize(path.as_ref(), false))
            .collect::<Result<Vec<_>>>();

        crate::error::returned_here(async move {
            let mut failures = Vec::new();
            for path in paths? {
                if let Err(error) = self.0.store.delete(&path).await {
                    failures.push((path, error));
                }
            }
            if failures.is_empty() {
                return Ok(());
            }

            Err(error::delete_failed(failures))
        })
    }

    /// Copies a file to `destination` on this disk, replacing any file there.
    ///
    /// # Errors
    ///
    /// Fails with [`NotFound`] when the file doesn't exist, with [`InvalidPath`] for an invalid path or a copy onto
    /// itself, or when the host can't read or write it.
    #[track_caller]
    pub fn copy(&self, path: &str, destination: &str) -> impl Future<Output = Result<()>> + Send {
        crate::error::returned_here(async move { self.transfer(path, self, destination, false).await })
    }

    /// Moves a file to `destination` on this disk, replacing any file there.
    ///
    /// # Errors
    ///
    /// Fails as [`copy`](Self::copy) does, or when the host can't delete the original.
    #[track_caller]
    pub fn move_to(&self, path: &str, destination: &str) -> impl Future<Output = Result<()>> + Send {
        crate::error::returned_here(async move { self.transfer(path, self, destination, true).await })
    }

    /// Copies a file to the same path on another disk.
    ///
    /// # Errors
    ///
    /// Fails as [`copy`](Self::copy) does.
    #[track_caller]
    pub fn copy_to_disk(&self, destination: &Disk, path: &str) -> impl Future<Output = Result<()>> + Send {
        crate::error::returned_here(async move { self.transfer(path, destination, path, false).await })
    }

    /// Moves a file to the same path on another disk.
    ///
    /// # Errors
    ///
    /// Fails as [`move_to`](Self::move_to) does.
    #[track_caller]
    pub fn move_to_disk(&self, destination: &Disk, path: &str) -> impl Future<Output = Result<()>> + Send {
        crate::error::returned_here(async move { self.transfer(path, destination, path, true).await })
    }

    async fn transfer(&self, path: &str, destination: &Disk, to: &str, delete: bool) -> Result<()> {
        let path = normalize(path, false)?;
        let to = normalize(to, false)?;
        // The host knows when two keys are one file: through a link, or two disks on one directory or bucket.
        // For async backends, `same_object` compares the underlying `Arc<dyn BlobBackend>` pointer so two
        // independent backends that happen to share a disk name can still transfer files between each other.
        if (Arc::ptr_eq(&self.0, &destination.0) && path == to)
            || self.0.store.same_object(&path, &destination.0.store, &to)?
        {
            return Err(error::invalid_path(&path, "can't transfer a file onto itself"));
        }
        let (metadata, etag, bytes) = self.0.store.get(&path).await?.ok_or_else(|| error::not_found(&path))?;
        destination.0.store.put(&to, bytes, metadata.content_type).await?;
        if delete {
            // Deletes only what was copied: a write that replaced the source meanwhile is kept.
            let deleted = match etag {
                Some(etag) => self.0.store.delete_if(&path, &etag).await?,
                None => self.0.store.delete(&path).await.map(|()| true)?,
            };
            if !deleted {
                return Err(crate::error::fail(format!(
                    "`{path}` on disk `{}` changed while it was moved: the earlier version was copied to `{to}`, and \
                     the new one is kept",
                    self.0.name
                )));
            }
        }
        Ok(())
    }

    /// Lists the files directly in the directory at `path`. An empty `path` lists the root.
    #[track_caller]
    pub fn files(&self, path: &str) -> EntryStream {
        self.list(path, false, false)
    }

    /// Lists the files in the directory at `path` and its subdirectories. An empty `path` lists the root.
    #[track_caller]
    pub fn all_files(&self, path: &str) -> EntryStream {
        self.list(path, true, false)
    }

    /// Lists the directories directly in the directory at `path`. An empty `path` lists the root.
    #[track_caller]
    pub fn directories(&self, path: &str) -> EntryStream {
        self.list(path, false, true)
    }

    /// Lists the directories in the directory at `path` and its subdirectories. An empty `path` lists the root.
    #[track_caller]
    pub fn all_directories(&self, path: &str) -> EntryStream {
        self.list(path, true, true)
    }

    #[track_caller]
    fn list(&self, path: &str, recursive: bool, directories: bool) -> EntryStream {
        match normalize(path, true) {
            Ok(path) => {
                let prefix = if path.is_empty() { path } else { format!("{path}/") };
                let store = self.0.store.clone();
                Box::pin(
                    futures_util::stream::once(async move {
                        let keys = store.list(&prefix).await?;
                        Ok::<_, crate::Error>(entries(&prefix, &keys, recursive, directories))
                    })
                    .flat_map(|res| match res {
                        Ok(items) => futures_util::stream::iter(items.into_iter().map(Ok).collect::<Vec<_>>()),
                        Err(err) => futures_util::stream::iter(vec![Err(err)]),
                    }),
                )
            }
            Err(error) => Box::pin(futures_util::stream::once(async { Err(error) })),
        }
    }

    /// Succeeds without writing: a directory exists while a file is in it.
    ///
    /// # Errors
    ///
    /// Fails with [`InvalidPath`] for an invalid path.
    #[track_caller]
    pub fn make_directory(&self, path: &str) -> impl Future<Output = Result<()>> + Send {
        crate::error::returned_here(async move { normalize(path, false).map(drop) })
    }

    /// Whether any file is in the directory at `path`.
    ///
    /// # Errors
    ///
    /// Fails with [`InvalidPath`] for an invalid path, or when the host can't list it.
    #[track_caller]
    pub fn directory_exists(&self, path: &str) -> impl Future<Output = Result<bool>> + Send {
        crate::error::returned_here(async move {
            let path = normalize(path, false)?;
            Ok(!self.0.store.list(&format!("{path}/")).await?.is_empty())
        })
    }

    /// Deletes every file in the directory at `path` and its subdirectories.
    ///
    /// # Errors
    ///
    /// Fails with [`InvalidPath`] for an invalid path, including the disk's root, or when the host can't delete a
    /// file.
    #[track_caller]
    pub fn delete_directory(&self, path: &str) -> impl Future<Output = Result<()>> + Send {
        crate::error::returned_here(async move {
            let path = normalize(path, false)?;
            for key in self.0.store.list(&format!("{path}/")).await? {
                self.0.store.delete(&key).await?;
            }
            Ok(())
        })
    }
}

#[cfg(all(target_os = "wasi", feature = "host-blob"))]
#[allow(clippy::all, clippy::pedantic, clippy::nursery, missing_docs, unreachable_pub)]
mod bindings {
    wit_bindgen::generate!({
        inline: "
            package laravel-rust:storage;

            world host {
                import laravel-wasi:blob/store@0.1.0;
            }
        ",
        path: "wit/blob",
        generate_all,
    });
}

/// Backing store for a WebAssembly [`Disk`]: either the laravel-wasi host's `laravel-wasi:blob`
/// interface (when `host-blob` is enabled on WASI) or an asynchronous [`BlobBackend`] (such as
/// Cloudflare R2 or [`MemoryBlobBackend`]).
#[derive(Clone, Debug)]
enum Store {
    #[cfg(all(target_os = "wasi", feature = "host-blob"))]
    Host(Arc<host::HostStore>),
    Backend(Arc<dyn BlobBackend>),
}

impl Store {
    #[track_caller]
    fn open_host(name: &str) -> Result<Self> {
        #[cfg(all(target_os = "wasi", feature = "host-blob"))]
        {
            Ok(Self::Host(Arc::new(host::HostStore::open(name)?)))
        }
        #[cfg(not(all(target_os = "wasi", feature = "host-blob")))]
        {
            Err(crate::error::fail(format!(
                "the `{name}` disk is not available: on WebAssembly, register a backend (such as Cloudflare R2) with \
                 `storage::register_backend`, use `storage::fake`, or build with the `host-blob` feature for the \
                 laravel-wasi host"
            )))
        }
    }

    async fn get(&self, key: &str) -> Result<Option<BlobEntry>> {
        match self {
            #[cfg(all(target_os = "wasi", feature = "host-blob"))]
            Self::Host(host) => host.get(key),
            Self::Backend(backend) => backend.get(key).await,
        }
    }

    async fn delete_if(&self, key: &str, etag: &str) -> Result<bool> {
        match self {
            #[cfg(all(target_os = "wasi", feature = "host-blob"))]
            Self::Host(host) => host.delete_if(key, etag),
            Self::Backend(backend) => backend.delete_if(key, etag).await,
        }
    }

    async fn head(&self, key: &str) -> Result<Option<Metadata>> {
        match self {
            #[cfg(all(target_os = "wasi", feature = "host-blob"))]
            Self::Host(host) => host.head(key),
            Self::Backend(backend) => backend.head(key).await,
        }
    }

    async fn put(&self, key: &str, bytes: Bytes, content_type: Option<String>) -> Result<()> {
        match self {
            #[cfg(all(target_os = "wasi", feature = "host-blob"))]
            Self::Host(host) => host.put(key, &bytes, content_type.as_deref()),
            Self::Backend(backend) => backend.put(key, bytes, content_type).await,
        }
    }

    async fn delete(&self, key: &str) -> Result<()> {
        match self {
            #[cfg(all(target_os = "wasi", feature = "host-blob"))]
            Self::Host(host) => host.delete(key),
            Self::Backend(backend) => backend.delete(key).await,
        }
    }

    #[cfg_attr(
        not(all(target_os = "wasi", feature = "host-blob")),
        allow(clippy::unnecessary_wraps, reason = "host-blob's same_object is fallible")
    )]
    fn same_object(&self, key: &str, other: &Self, other_key: &str) -> Result<bool> {
        match (self, other) {
            #[cfg(all(target_os = "wasi", feature = "host-blob"))]
            (Self::Host(left), Self::Host(right)) => left.same_object(key, right, other_key),
            (Self::Backend(left), Self::Backend(right)) => Ok(Arc::ptr_eq(left, right) && key == other_key),
            #[cfg(all(target_os = "wasi", feature = "host-blob"))]
            _ => Ok(false),
        }
    }

    async fn list(&self, prefix: &str) -> Result<Vec<String>> {
        match self {
            #[cfg(all(target_os = "wasi", feature = "host-blob"))]
            Self::Host(host) => host.list(prefix),
            Self::Backend(backend) => backend.list(prefix).await,
        }
    }
}

#[cfg(all(target_os = "wasi", feature = "host-blob"))]
mod host {
    use std::time::{Duration, SystemTime};

    use bytes::Bytes;

    use super::bindings::laravel_wasi::blob::store;
    use super::{Metadata, error};
    use crate::Result;

    pub(super) struct HostStore {
        name: String,
        disk: store::Disk,
    }

    impl std::fmt::Debug for HostStore {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.debug_struct("HostStore")
                .field("name", &self.name)
                .finish_non_exhaustive()
        }
    }

    #[track_caller]
    fn fail(disk: &str, key: &str, problem: store::Error) -> crate::Error {
        match problem {
            store::Error::NoSuchDisk => error::unknown_disk(disk),
            store::Error::InvalidKey(reason) => error::invalid_path(key, reason),
            store::Error::AccessDenied => {
                crate::error::fail(format!("the host denied disk `{disk}` access to `{key}`"))
            }
            store::Error::Deadline => crate::error::fail(format!("the request's deadline passed using disk `{disk}`")),
            store::Error::Other(reason) => crate::error::fail(format!("disk `{disk}`: {reason}")),
        }
    }

    fn metadata(metadata: store::Metadata) -> Metadata {
        Metadata {
            size: metadata.size,
            content_type: metadata.content_type,
            last_modified: metadata
                .last_modified
                .map(|millis| SystemTime::UNIX_EPOCH + Duration::from_millis(millis)),
        }
    }

    impl HostStore {
        #[track_caller]
        pub(super) fn open(name: &str) -> Result<Self> {
            let disk = store::Disk::open(name).map_err(|problem| fail(name, "", problem))?;
            Ok(Self {
                name: name.to_owned(),
                disk,
            })
        }

        #[track_caller]
        /// The object's metadata, its etag and its bytes.
        pub(super) fn get(&self, key: &str) -> Result<Option<(Metadata, Option<String>, Bytes)>> {
            let object = self.disk.get(key).map_err(|problem| fail(&self.name, key, problem))?;
            Ok(object.map(|object| {
                let etag = object.metadata.etag.clone();
                (metadata(object.metadata), etag, Bytes::from(object.bytes))
            }))
        }

        #[track_caller]
        pub(super) fn delete_if(&self, key: &str, etag: &str) -> Result<bool> {
            self.disk
                .delete_if(key, etag)
                .map_err(|problem| fail(&self.name, key, problem))
        }

        #[track_caller]
        pub(super) fn head(&self, key: &str) -> Result<Option<Metadata>> {
            let head = self.disk.head(key).map_err(|problem| fail(&self.name, key, problem))?;
            Ok(head.map(metadata))
        }

        #[track_caller]
        pub(super) fn put(&self, key: &str, bytes: &[u8], content_type: Option<&str>) -> Result<()> {
            self.disk
                .put(key, bytes, content_type)
                .map(drop)
                .map_err(|problem| fail(&self.name, key, problem))
        }

        #[track_caller]
        pub(super) fn delete(&self, key: &str) -> Result<()> {
            self.disk.delete(key).map_err(|problem| fail(&self.name, key, problem))
        }

        #[track_caller]
        pub(super) fn same_object(&self, key: &str, other: &Self, other_key: &str) -> Result<bool> {
            self.disk
                .same_object(key, &other.disk, other_key)
                .map_err(|problem| fail(&self.name, key, problem))
        }

        #[track_caller]
        pub(super) fn list(&self, prefix: &str) -> Result<Vec<String>> {
            let prefix = (!prefix.is_empty()).then_some(prefix);
            let list = self
                .disk
                .list(prefix)
                .map_err(|problem| fail(&self.name, prefix.unwrap_or(""), problem))?;
            Ok(list.into_iter().map(|metadata| metadata.key).collect())
        }
    }
}

/// Resolves the application's storage manager from the application context.
///
/// # Panics
///
/// Panics outside an application context.
#[track_caller]
pub fn manager() -> Inject<StorageManager> {
    crate::container::built("laravel::storage::manager()")
}

/// Returns the host's disk with this name, as [`StorageManager::disk`] does.
///
/// # Errors
///
/// Fails when the host serves no disk by that name.
///
/// # Panics
///
/// Panics outside an application context.
#[track_caller]
pub fn disk(name: &str) -> Result<Disk> {
    manager().disk(name)
}

/// Returns the default disk, as [`StorageManager::default_disk`] does.
///
/// # Errors
///
/// Fails when the host serves no disk by the default's name.
///
/// # Panics
///
/// Panics outside an application context.
#[track_caller]
pub fn default_disk() -> Result<Disk> {
    manager().default_disk()
}

macro_rules! default_disk_operation {
    ($( $(#[$meta:meta])* fn $name:ident($($arg:ident: $ty:ty),*) -> $output:ty; )*) => { $(
        $(#[$meta])*
        ///
        /// # Errors
        ///
        /// Fails when the host serves no default disk, or when the [`Disk`] method of the same name
        /// fails.
        ///
        /// # Panics
        ///
        /// Panics outside an application context.
        #[track_caller]
        pub fn $name($($arg: $ty),*) -> impl Future<Output = $output> {
            let disk = default_disk();

            crate::error::returned_here(async move { disk?.$name($($arg),*).await })
        }
    )* };
}

default_disk_operation! {
    /// Writes `contents` to `path` on the default disk, replacing any file there. See [`Disk::put`].
    fn put(path: &str, contents: impl Contents) -> Result<()>;
    /// Reads a file of up to 8 MiB from the default disk. See [`Disk::get`].
    fn get(path: &str) -> Result<Bytes>;
    /// Reads a file of up to `limit` bytes from the default disk. See [`Disk::get_with_limit`].
    fn get_with_limit(path: &str, limit: u64) -> Result<Bytes>;
    /// Opens a file on the default disk, read in one chunk. See [`Disk::read_stream`].
    fn read_stream(path: &str) -> Result<ReadFile>;
    /// Whether a file exists on the default disk. See [`Disk::exists`].
    fn exists(path: &str) -> Result<bool>;
    /// Whether a file is missing from the default disk. See [`Disk::missing`].
    fn missing(path: &str) -> Result<bool>;
    /// Deletes a file from the default disk. See [`Disk::delete`].
    fn delete(path: &str) -> Result<()>;
    /// Deletes several files from the default disk. See [`Disk::delete_many`].
    fn delete_many(paths: impl IntoIterator<Item: AsRef<str>>) -> Result<()>;
    /// A file's size, MIME type, and modification time on the default disk. See [`Disk::metadata`].
    fn metadata(path: &str) -> Result<Metadata>;
    /// A file's size in bytes on the default disk. See [`Disk::size`].
    fn size(path: &str) -> Result<u64>;
    /// When a file on the default disk was last modified. See [`Disk::last_modified`].
    fn last_modified(path: &str) -> Result<Option<SystemTime>>;
    /// A file's MIME type on the default disk. See [`Disk::mime_type`].
    fn mime_type(path: &str) -> Result<Option<String>>;
    /// Copies a file to `destination` on the default disk. See [`Disk::copy`].
    fn copy(path: &str, destination: &str) -> Result<()>;
    /// Moves a file to `destination` on the default disk. See [`Disk::move_to`].
    fn move_to(path: &str, destination: &str) -> Result<()>;
    /// Does nothing but check the path, as [`Disk::make_directory`] does.
    fn make_directory(path: &str) -> Result<()>;
    /// Whether a directory exists on the default disk. See [`Disk::directory_exists`].
    fn directory_exists(path: &str) -> Result<bool>;
    /// Deletes a directory and everything in it from the default disk. See [`Disk::delete_directory`].
    fn delete_directory(path: &str) -> Result<()>;
}

/// Writes a stream to `path` on the default disk. See [`Disk::write_stream`].
///
/// # Errors
///
/// Fails when the host serves no default disk, or when [`Disk::write_stream`] fails.
///
/// # Panics
///
/// Panics outside an application context.
#[track_caller]
pub fn write_stream<S, E>(path: &str, stream: S) -> impl Future<Output = Result<()>> + Send
where
    S: Stream<Item = std::result::Result<Bytes, E>> + Send + 'static,
    E: Into<crate::Error> + Send + 'static,
{
    let disk = default_disk();

    crate::error::returned_here(async move { disk?.write_stream(path, stream).await })
}

macro_rules! default_disk_listing {
    ($( $(#[$meta:meta])* fn $name:ident; )*) => { $(
        $(#[$meta])*
        ///
        /// # Errors
        ///
        /// Fails when the host serves no default disk. The stream yields invalid-path and listing
        /// errors as items.
        ///
        /// # Panics
        ///
        /// Panics outside an application context.
        #[track_caller]
        pub fn $name(path: &str) -> Result<EntryStream> {
            Ok(default_disk()?.$name(path))
        }
    )* };
}

default_disk_listing! {
    /// The files directly in a directory on the default disk. See [`Disk::files`].
    fn files;
    /// The files in a directory and its subdirectories on the default disk. See [`Disk::all_files`].
    fn all_files;
    /// The directories directly in a directory on the default disk. See [`Disk::directories`].
    fn directories;
    /// The directories in a directory and its subdirectories on the default disk. See
    /// [`Disk::all_directories`].
    fn all_directories;
}

/// Reads a JSON file of up to 8 MiB on the default disk as a `T`. See [`Disk::json`].
///
/// # Errors
///
/// Fails when the host serves no default disk, when the file can't be read, or when the file isn't
/// JSON that matches `T`.
///
/// # Panics
///
/// Panics outside an application context.
#[track_caller]
pub fn json<T: serde::de::DeserializeOwned>(path: &str) -> impl Future<Output = Result<T>> + Send {
    let disk = default_disk();

    crate::error::returned_here(async move { disk?.json(path).await })
}

/// Replaces `name` with an in-memory [`FakeDisk`] for tests.
///
/// # Errors
///
/// Never fails on WebAssembly.
///
/// # Panics
///
/// Panics outside an application context.
#[track_caller]
pub fn fake(name: &str) -> Result<FakeDisk> {
    manager().fake(name)
}

/// Registers a pre-built [`Disk`] under `name`, replacing any existing disk with that name.
///
/// # Panics
///
/// Panics outside an application context.
pub fn register_disk(name: impl Into<String>, disk: Disk) {
    manager().register_disk(name, disk);
}

/// Registers an asynchronous [`BlobBackend`] (such as Cloudflare R2) under `name` and returns the
/// resulting [`Disk`].
///
/// # Panics
///
/// Panics outside an application context.
pub fn register_backend(name: impl Into<String>, backend: Arc<dyn BlobBackend>) -> Disk {
    manager().register_backend(name, backend)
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
