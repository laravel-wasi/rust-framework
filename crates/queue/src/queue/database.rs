use std::sync::Arc;
use std::time::Duration;

use jiff::Timestamp;

use super::{Driver, JobId, LEASE, QueueSizes, Reservation, ReservedJob};
use crate::clock::system_timestamp;
use crate::config::queue::{DatabaseFailedJobs, DatabaseQueue};
use crate::container::{Container, ContainerInternals as _};
use crate::db::{AnyConnection, Builder, Condition, DatabaseManager, Expr, Values, col, values};
use crate::error::Result;

/// How many jobs one `INSERT` adds at most, which keeps its bound values under every database's limit.
const BULK_ROWS: usize = 500;

/// Conservative `INSERT` chunk size for batch-only WASI transports (Cloudflare D1 caps statements
/// at 100 bound parameters, and each `jobs` row binds 5 columns: 20 * 5 = 100).
const BATCH_ONLY_BULK_ROWS: usize = 20;

const CANDIDATES: u64 = 5;

pub(crate) struct Jobs {
    database: Arc<DatabaseManager>,
    connection: Option<String>,
    table: String,
}

impl Jobs {
    pub(crate) fn new(database: Arc<DatabaseManager>, config: &DatabaseQueue) -> Self {
        Self {
            database,
            connection: config.connection.clone(),
            table: config.table.clone(),
        }
    }

    fn table(&self) -> Result<Builder> {
        Ok(connection(&self.database, self.connection.as_deref())?.table(self.table.as_str()))
    }
}

impl Driver for Jobs {
    type Job = Reserved;

    async fn push(&self, queue: &str, payload: String, delay: Duration) -> Result<()> {
        let now = system_timestamp();
        self.table()?
            .insert(job(queue, payload, later(now, delay), now))
            .await?;

        Ok(())
    }

    async fn reserve(&self, queues: &[String]) -> Result<Option<Reserved>> {
        let table = Table(self.table()?);
        for queue in queues {
            if let Some(job) = table.reserve(queue).await? {
                return Ok(Some(job));
            }
        }

        Ok(None)
    }

    async fn clear(&self, queue: &str) -> Result<u64> {
        self.table()?.filter(col("queue").eq(queue)).delete().await
    }

    async fn bulk(&self, queue: &str, payloads: Vec<String>) -> Result<()> {
        if payloads.is_empty() {
            return Ok(());
        }
        let conn = connection(&self.database, self.connection.as_deref())?;
        let now = system_timestamp();
        if crate::db::supports_interactive_transactions(&conn).await? {
            let table = conn.table(self.table.as_str());
            let mut payloads = payloads.into_iter().peekable();
            while payloads.peek().is_some() {
                let rows: Vec<Values> = payloads
                    .by_ref()
                    .take(BULK_ROWS)
                    .map(|payload| job(queue, payload, now, now))
                    .collect();
                table.insert(rows).await?;
            }
        } else {
            // Buffer every D1-sized chunk into a single batch transaction so a failure
            // in a later chunk rolls back earlier chunks atomically.
            let table = conn.table(self.table.as_str());
            conn.transaction(async |_| {
                let mut payloads = payloads.into_iter().peekable();
                while payloads.peek().is_some() {
                    let rows: Vec<Values> = payloads
                        .by_ref()
                        .take(BATCH_ONLY_BULK_ROWS)
                        .map(|payload| job(queue, payload, now, now))
                        .collect();
                    table.insert(rows).await?;
                }
                Ok(())
            })
            .await?;
        }

        Ok(())
    }

    async fn sizes(&self, queue: &str) -> Result<Option<QueueSizes>> {
        let now = system_timestamp();
        let jobs = self.table()?.filter(col("queue").eq(queue)).use_write_connection();
        let pending = jobs.clone().filter(available(now));
        let delayed = jobs
            .clone()
            .filter(col("reserved_at").is_null() & col("available_at").gt(now));
        let reserved = jobs.filter(col("reserved_at").gt(lease_start(now)));

        Ok(Some(QueueSizes {
            pending: pending.count().await?,
            delayed: delayed.count().await?,
            reserved: reserved.count().await?,
            oldest_pending: pending.order_by("id").value::<Timestamp>("created_at").await?,
            approximate: false,
        }))
    }
}

/// A new job's row, available to workers from `available_at`.
fn job(queue: &str, payload: String, available_at: Timestamp, created_at: Timestamp) -> Values {
    values! {
        queue: queue,
        payload: payload,
        attempts: 0,
        available_at: available_at,
        created_at: created_at,
    }
}

/// Whether a worker can take a job now: it's past its delay and unreserved, or its reservation lapsed.
fn available(now: Timestamp) -> Condition {
    (col("reserved_at").is_null() & col("available_at").le(now)) | col("reserved_at").le(lease_start(now))
}

/// When a reservation made now would have to have started to still hold.
fn lease_start(now: Timestamp) -> Timestamp {
    now.checked_sub(LEASE).unwrap_or(Timestamp::MIN)
}

/// When a job delayed by `delay` from `now` becomes available.
fn later(now: Timestamp, delay: Duration) -> Timestamp {
    now.checked_add(delay).unwrap_or(Timestamp::MAX)
}

#[derive(Clone)]
struct Table(Builder);

impl Table {
    /// The job with `id`, while it's on its `attempts`th attempt. A worker that claims it moves it to the next
    /// attempt, so a stale reservation matches nothing.
    fn attempt(&self, id: i64, attempts: i64) -> Builder {
        self.0.clone().filter(col("id").eq(id) & col("attempts").eq(attempts))
    }

    async fn reserve(&self, queue: &str) -> Result<Option<Reserved>> {
        loop {
            let now = system_timestamp();
            let candidates: Vec<(i64, i64)> = self
                .0
                .clone()
                .select(["id", "attempts"])
                .filter(col("queue").eq(queue) & available(now))
                .order_by("id")
                .limit(CANDIDATES)
                .use_write_connection()
                .get()
                .await?;
            if candidates.is_empty() {
                return Ok(None);
            }

            for (id, attempts) in candidates {
                if let Some(reserved) = self.claim(id, attempts, now).await? {
                    return Ok(Some(reserved));
                }
            }
        }
    }

    async fn claim(&self, id: i64, attempts: i64, now: Timestamp) -> Result<Option<Reserved>> {
        let claimed = self
            .attempt(id, attempts)
            .filter(available(now))
            .update(values! { attempts: col("attempts") + 1, reserved_at: now })
            .await?;
        if claimed == 0 {
            return Ok(None);
        }

        let row = self
            .attempt(id, attempts + 1)
            .select(["queue", "payload"])
            .use_write_connection()
            .first::<(String, String)>()
            .await?;
        let Some((queue, payload)) = row else {
            return Ok(None);
        };

        Ok(Some(Reserved {
            table: self.clone(),
            id,
            queue,
            payload,
            attempts: count(attempts + 1),
        }))
    }
}

pub(crate) struct Reserved {
    table: Table,
    id: i64,
    queue: String,
    payload: String,
    attempts: u32,
}

impl Reserved {
    fn reservation(&self) -> Builder {
        self.table.attempt(self.id, i64::from(self.attempts))
    }
}

impl ReservedJob for Reserved {
    fn queue(&self) -> &str {
        &self.queue
    }

    fn payload(&self) -> &str {
        &self.payload
    }

    fn attempts(&self) -> u32 {
        self.attempts
    }

    async fn renew(&self) -> Result<Reservation> {
        let renewed = self
            .reservation()
            .filter(!col("reserved_at").is_null())
            .update(values! { reserved_at: system_timestamp() })
            .await?;

        Ok(Reservation::held_if(renewed > 0))
    }

    async fn delete(&self) -> Result<Reservation> {
        let deleted = self.reservation().delete().await?;

        Ok(Reservation::held_if(deleted > 0))
    }

    async fn release(&self, delay: Duration) -> Result<Reservation> {
        let released = self
            .reservation()
            .update(values! {
                reserved_at: None::<Expr>,
                available_at: later(system_timestamp(), delay),
            })
            .await?;

        Ok(Reservation::held_if(released > 0))
    }

    async fn unreserve(&self) -> Result<Reservation> {
        let released = self
            .reservation()
            .update(values! {
                reserved_at: None::<Expr>,
                available_at: system_timestamp(),
                attempts: i64::from(self.attempts.saturating_sub(1)),
            })
            .await?;

        Ok(Reservation::held_if(released > 0))
    }
}

#[derive(Debug)]
pub(crate) struct FailedJob {
    pub(crate) id: JobId,
    pub(crate) connection: String,
    pub(crate) queue: String,
    pub(crate) payload: String,
    pub(crate) error: String,
    pub(crate) failed_at: Timestamp,
}

type FailedRow = (String, String, String, String, String, Timestamp);

pub(crate) struct Failed(Builder);

impl Failed {
    const COLUMNS: [&str; 6] = ["job_id", "connection", "queue", "payload", "error", "failed_at"];

    pub(crate) fn new(database: &DatabaseManager, config: &DatabaseFailedJobs) -> Result<Self> {
        let connection = connection(database, config.connection.as_deref())?;

        Ok(Self(connection.table(config.table.as_str())))
    }

    fn job(&self, id: JobId) -> Builder {
        self.0.clone().filter(col("job_id").eq(id.to_string()))
    }

    pub(crate) async fn record(&self, job: &FailedJob) -> Result<()> {
        self.forget(job.id).await?;
        self.0
            .insert(values! {
                job_id: job.id.to_string(),
                connection: job.connection.as_str(),
                queue: job.queue.as_str(),
                payload: job.payload.as_str(),
                error: job.error.as_str(),
                failed_at: job.failed_at,
            })
            .await?;

        Ok(())
    }

    pub(crate) async fn all(&self) -> Result<Vec<FailedJob>> {
        let rows: Vec<FailedRow> = self
            .0
            .clone()
            .select(Self::COLUMNS)
            .order_by(col("id").desc())
            .get()
            .await?;

        rows.into_iter().map(failed_job).collect()
    }

    pub(crate) async fn find(&self, id: JobId) -> Result<Option<FailedJob>> {
        let row: Option<FailedRow> = self
            .job(id)
            .select(Self::COLUMNS)
            .use_write_connection()
            .first()
            .await?;

        row.map(failed_job).transpose()
    }

    pub(crate) async fn forget(&self, id: JobId) -> Result<bool> {
        Ok(self.job(id).delete().await? > 0)
    }

    pub(crate) async fn flush(&self, before: Option<Timestamp>) -> Result<u64> {
        self.0
            .clone()
            .filter(before.map(|before| col("failed_at").lt(before)))
            .delete()
            .await
    }
}

fn failed_job((id, connection, queue, payload, error, failed_at): FailedRow) -> Result<FailedJob> {
    Ok(FailedJob {
        id: id
            .parse()
            .map_err(|error| crate::error::fail(format!("the failed job ID `{id}` isn't a job ID: {error}")))?,
        connection,
        queue,
        payload,
        error,
        failed_at,
    })
}

pub(crate) fn manager(services: &Container) -> Result<Arc<DatabaseManager>> {
    services
        .built::<DatabaseManager>()
        .ok_or_else(|| crate::error::fail("the database queue needs the database manager"))
}

pub(crate) fn connection(database: &DatabaseManager, name: Option<&str>) -> Result<AnyConnection> {
    name.map_or_else(|| database.default_connection(), |name| database.connection(name))
}

fn count(value: i64) -> u32 {
    u32::try_from(value.max(0)).unwrap_or(u32::MAX)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[cfg(feature = "database-sqlite")]
    #[tokio::test]
    async fn a_renewal_landing_after_a_release_leaves_the_job_released() {
        use crate::config::database::{ConnectionConfig, Database};

        let directory = std::env::temp_dir().join(format!("laravel-queue-renew-{}", JobId::generate()));
        std::fs::create_dir_all(&directory).unwrap();
        let mut config = Database {
            default: "sqlite".into(),
            ..Database::default()
        };
        let url = format!("sqlite://{}?mode=rwc", directory.join("queue.sqlite").display());
        config.add_connection("sqlite", ConnectionConfig::new(url));
        let database = Arc::new(DatabaseManager::new(&config, &directory));
        database
            .default_connection()
            .unwrap()
            .query(
                "CREATE TABLE jobs (id INTEGER PRIMARY KEY AUTOINCREMENT, queue VARCHAR(255) NOT NULL, \
                 payload TEXT NOT NULL, attempts INTEGER NOT NULL DEFAULT 0, reserved_at DATETIME, \
                 available_at DATETIME NOT NULL, created_at DATETIME NOT NULL)",
            )
            .statement()
            .await
            .unwrap();
        let jobs = Jobs::new(database, &DatabaseQueue::new());
        let queues = ["default".to_owned()];

        jobs.push("default", "{}".into(), Duration::ZERO).await.unwrap();
        let reserved = jobs.reserve(&queues).await.unwrap().unwrap();
        assert_eq!(
            reserved.release(Duration::from_secs(600)).await.unwrap(),
            Reservation::Held
        );

        assert_eq!(
            reserved.renew().await.unwrap(),
            Reservation::Lost,
            "a released job has no reservation to renew"
        );
        let sizes = jobs.sizes("default").await.unwrap().unwrap();
        assert_eq!((sizes.reserved, sizes.delayed), (0, 1), "{sizes:?}");

        std::fs::remove_dir_all(directory).unwrap();
    }
}
