use std::sync::Arc;
use std::time::Duration;

use futures_util::future::BoxFuture;
use serde::{Deserialize, Serialize};

use super::store::{ErasedStore, Store};
use crate::error::Result;

/// A plain key-value backend (such as Spin KV, `laravel-wasi` host KV, or Cloudflare Workers KV).
///
/// Key-value stores on Wasm targets are not atomic, so [`KvStore`] stores plain cache values with
/// their expiry embedded inside the value. Counters and rate limits must use a SQL/database store;
/// distributed locks can either use a SQL/database store directly or be attached via
/// [`KvStore::with_lock_store`].
pub trait KvBackend: Send + Sync + 'static {
    /// Fetch the raw bytes stored at `key`, or `None` when absent.
    fn get<'a>(&'a self, key: &'a str) -> BoxFuture<'a, Result<Option<Vec<u8>>>>;

    /// Store raw bytes at `key`. `ttl` is an optional expiry hint for backends that support native
    /// TTLs; [`KvStore`] also enforces expiry from the value envelope itself.
    fn put<'a>(&'a self, key: &'a str, value: Vec<u8>, ttl: Option<Duration>) -> BoxFuture<'a, Result<()>>;

    /// Delete `key` if present. Deleting a missing key succeeds.
    fn delete<'a>(&'a self, key: &'a str) -> BoxFuture<'a, Result<()>>;

    /// List all keys starting with `prefix`.
    fn list<'a>(&'a self, prefix: &'a str) -> BoxFuture<'a, Result<Vec<String>>>;
}

/// JSON envelope stored inside KV so expiry is enforced consistently even on backends without
/// native TTL support (such as Spin KV).
#[derive(Debug, Serialize, Deserialize)]
struct KvEntry {
    v: String,
    #[serde(rename = "e")]
    expires_at_ns: i128,
}

/// A cache [`Store`] backed by a [`KvBackend`].
///
/// Plain cache reads and writes (`get`, `put`, `forget`, `flush`, `touch`, `many`, `put_many`) run
/// against the KV backend with the expiry embedded in each value.
///
/// Because `Kv` backends are not atomic:
/// - Atomic value operations (`add`, `increment`, `increment_or_add`, `compare_and_swap`) always
///   return a clear error; use a SQL/database store for counters and rate limits.
/// - Distributed lock operations (`acquire_lock`, `release_lock`, `force_release_lock`,
///   `refresh_lock`, `lock_owner`) delegate to an optional SQL/atomic lock store attached via
///   [`KvStore::with_lock_store`], or return a clear error when none is configured.
#[derive(Clone)]
pub struct KvStore {
    backend: Arc<dyn KvBackend>,
    locks: Option<Arc<dyn ErasedStore>>,
}

impl std::fmt::Debug for KvStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("KvStore")
            .field("has_lock_store", &self.locks.is_some())
            .finish_non_exhaustive()
    }
}

impl KvStore {
    /// Create a [`KvStore`] backed by `backend`.
    #[must_use]
    pub fn new(backend: Arc<dyn KvBackend>) -> Self {
        Self { backend, locks: None }
    }

    /// Attach an atomic [`Store`] (typically a SQL/database store) to handle distributed locks.
    /// Locks use their own table/namespace and never collide with plain KV cache keys.
    #[must_use]
    pub fn with_lock_store<S: Store>(mut self, store: S) -> Self {
        self.locks = Some(Arc::new(store));
        self
    }

    /// Attach a type-erased atomic [`ErasedStore`] to handle distributed locks.
    #[must_use]
    pub fn with_erased_lock_store(mut self, store: Arc<dyn ErasedStore>) -> Self {
        self.locks = Some(store);
        self
    }

    fn require_locks(&self, operation: &str) -> Result<&Arc<dyn ErasedStore>> {
        self.locks.as_ref().ok_or_else(|| {
            crate::error::fail(format!(
                "the KV cache store does not support atomic lock `{operation}`; attach a SQL/database \
                 lock store or use a database cache store"
            ))
        })
    }
}

fn non_atomic_value_error(operation: &str) -> crate::error::Error {
    crate::error::fail(format!(
        "the KV cache store does not support atomic `{operation}`; use a SQL/database cache store \
         for counters and rate limits"
    ))
}

fn now_ns() -> i128 {
    crate::clock::system_timestamp().as_nanosecond()
}

fn expires_at_ns(ttl: Duration) -> i128 {
    let now = crate::clock::system_timestamp();
    match now.checked_add(ttl) {
        Ok(ts) => ts.as_nanosecond(),
        Err(_) => i128::MAX,
    }
}

fn encode_entry(value: String, ttl: Duration) -> Result<Vec<u8>> {
    let entry = KvEntry {
        v: value,
        expires_at_ns: expires_at_ns(ttl),
    };
    serde_json::to_vec(&entry).map_err(|err| crate::error::fail(format!("failed to encode KV cache entry: {err}")))
}

fn decode_entry(bytes: &[u8]) -> Result<KvEntry> {
    serde_json::from_slice(bytes).map_err(|err| crate::error::fail(format!("corrupt KV cache entry: {err}")))
}

impl Store for KvStore {
    async fn get(&self, key: &str) -> Result<Option<String>> {
        let Some(bytes) = self.backend.get(key).await? else {
            return Ok(None);
        };
        let entry = decode_entry(&bytes)?;
        if entry.expires_at_ns <= now_ns() {
            // Do not delete on read: KV lacks conditional delete, so deleting here could
            // remove a fresher `put` written concurrently after our `get`.
            return Ok(None);
        }
        Ok(Some(entry.v))
    }

    async fn put(&self, key: &str, value: String, ttl: Duration) -> Result<()> {
        let bytes = encode_entry(value, ttl)?;
        self.backend.put(key, bytes, Some(ttl)).await
    }

    async fn add(&self, _key: &str, _value: String, _ttl: Duration) -> Result<bool> {
        Err(non_atomic_value_error("add"))
    }

    async fn increment(&self, _key: &str, _by: i64) -> Result<Option<i64>> {
        Err(non_atomic_value_error("increment"))
    }

    async fn increment_or_add(&self, _key: &str, _by: i64, _ttl: Duration) -> Result<i64> {
        Err(non_atomic_value_error("increment_or_add"))
    }

    async fn compare_and_swap(&self, _key: &str, _current: Option<&str>, _new: String, _ttl: Duration) -> Result<bool> {
        Err(non_atomic_value_error("compare_and_swap"))
    }

    async fn forget(&self, key: &str) -> Result<bool> {
        let existed = Store::get(self, key).await?.is_some();
        self.backend.delete(key).await?;
        Ok(existed)
    }

    async fn flush(&self) -> Result<()> {
        let keys = self.backend.list("").await?;
        for key in keys {
            self.backend.delete(&key).await?;
        }
        Ok(())
    }

    async fn touch(&self, key: &str, ttl: Duration) -> Result<bool> {
        let Some(value) = Store::get(self, key).await? else {
            return Ok(false);
        };
        Store::put(self, key, value, ttl).await?;
        Ok(true)
    }

    async fn acquire_lock(&self, name: &str, owner: &str, ttl: Duration) -> Result<bool> {
        self.require_locks("acquire_lock")?.acquire_lock(name, owner, ttl).await
    }

    async fn release_lock(&self, name: &str, owner: &str) -> Result<bool> {
        self.require_locks("release_lock")?.release_lock(name, owner).await
    }

    async fn force_release_lock(&self, name: &str) -> Result<()> {
        self.require_locks("force_release_lock")?.force_release_lock(name).await
    }

    async fn refresh_lock(&self, name: &str, owner: &str, ttl: Duration) -> Result<bool> {
        self.require_locks("refresh_lock")?.refresh_lock(name, owner, ttl).await
    }

    async fn lock_owner(&self, name: &str) -> Result<Option<String>> {
        self.require_locks("lock_owner")?.lock_owner(name).await
    }
}
