use jiff::Timestamp;
use uuid::Uuid;

use super::{Batch, BatchId, BatchInternals as _, BatchSpec, Created, Ended, Options, Reached};
use crate::Result;
use crate::clock::system_timestamp;
use crate::db::{Builder, Connection, Values, col, values};
use crate::queue::{JobId, QueueManager, database};

/// How many jobs' rows one statement inserts or updates, within every database's limit on
/// placeholders.
const CHUNK: usize = 200;

/// Conservative chunk size for batch-only WASI transports (Cloudflare D1 caps statements at 100
/// bound parameters, and each `job_batch_jobs` row binds 3 columns: 30 * 3 = 90 <= 100).
const BATCH_ONLY_CHUNK: usize = 30;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Prune {
    Finished,
    Unfinished,
    Cancelled,
}

pub(crate) struct Store {
    connection: Connection,
    table: String,
    jobs_table: String,
}

type BatchRow = (
    Option<String>,
    i64,
    i64,
    i64,
    Timestamp,
    Option<Timestamp>,
    Option<Timestamp>,
);

type RecordRow = (i64, i64, Option<Timestamp>, Option<Timestamp>, String);

impl Store {
    pub(crate) fn open(manager: &QueueManager) -> Result<Self> {
        let database = database::manager(&manager.services)?;
        let config = &manager.config.batches;

        Ok(Self {
            connection: database::connection(&database, config.connection.as_deref())?,
            table: config.table.clone(),
            jobs_table: config.jobs_table.clone(),
        })
    }

    fn batches(&self) -> Builder {
        self.connection.table(self.table.as_str())
    }

    fn batch(&self, id: &str) -> Builder {
        self.batches().filter(col("id").eq(id))
    }

    fn jobs(&self, batch: &str) -> Builder {
        self.connection
            .table(self.jobs_table.as_str())
            .filter(col("batch_id").eq(batch))
    }

    pub(crate) async fn create(&self, batch: &BatchSpec) -> Result<Created> {
        let id = batch.id.to_string();
        if self.batch(&id).use_write_connection().exists().await? {
            return Ok(Created::Already);
        }

        let members = batch.member_ids();
        let options = serde_json::to_string(&batch.options)
            .map_err(|error| crate::error::fail(format!("the batch couldn't be encoded: {error}")))?;
        let now = system_timestamp();
        let total = count(members.len());
        let interactive = crate::db::supports_interactive_transactions(&self.connection).await?;
        let chunk_size = if interactive { CHUNK } else { BATCH_ONLY_CHUNK };
        self.connection
            .transaction(async |_| {
                self.batches()
                    .insert(values! {
                        id: id.as_str(),
                        name: batch.name.as_deref(),
                        total_jobs: total,
                        pending_jobs: total,
                        failed_jobs: 0,
                        options: options,
                        created_at: now,
                        finished_at: members.is_empty().then_some(now),
                    })
                    .await?;
                self.insert_members(&id, &members, chunk_size).await
            })
            .await?;

        Ok(if members.is_empty() {
            Created::Empty
        } else {
            Created::Pending
        })
    }

    fn quoted_table(&self) -> String {
        self.table
            .split('.')
            .map(|part| format!("`{}`", part.replace('`', "``")))
            .collect::<Vec<_>>()
            .join(".")
    }

    pub(crate) async fn add(&self, id: BatchId, members: &[Uuid]) -> Result<Options> {
        let id = id.to_string();
        if crate::db::supports_interactive_transactions(&self.connection).await? {
            self.connection
                .transaction(async |_| {
                    let added = count(members.len());
                    let updated = self
                        .batch(&id)
                        .update(values! {
                            total_jobs: col("total_jobs") + added,
                            pending_jobs: col("pending_jobs") + added,
                            finished_at: None::<Timestamp>,
                        })
                        .await?;
                    if updated == 0 {
                        return Err(crate::error::fail(format!("the batch `{id}` doesn't exist")));
                    }
                    self.insert_members(&id, members, CHUNK).await?;

                    let options: Option<String> = self.batch(&id).value("options").await?;
                    decode_options(options.as_deref().unwrap_or("{}"))
                })
                .await
        } else {
            // Read options from the primary first (batch-only transactions buffer writes and
            // report 0 affected rows until commit), then execute the counter update and member
            // inserts together in one atomic D1/SQLite batch.
            let Some(options) = self
                .batch(&id)
                .use_write_connection()
                .value::<String>("options")
                .await?
            else {
                return Err(crate::error::fail(format!("the batch `{id}` doesn't exist")));
            };
            let decoded = decode_options(&options)?;
            let added = count(members.len());
            self.connection
                .transaction(async |_| {
                    self.batch(&id)
                        .update(values! {
                            total_jobs: col("total_jobs") + added,
                            pending_jobs: col("pending_jobs") + added,
                            finished_at: None::<Timestamp>,
                        })
                        .await?;
                    self.insert_members(&id, members, BATCH_ONLY_CHUNK).await
                })
                .await?;
            Ok(decoded)
        }
    }

    async fn insert_members(&self, batch: &str, members: &[Uuid], chunk_size: usize) -> Result<()> {
        for chunk in members.chunks(chunk_size) {
            let rows: Vec<Values> = chunk
                .iter()
                .map(|member| values! { batch_id: batch, job_id: member.to_string(), status: "pending" })
                .collect();
            self.connection.table(self.jobs_table.as_str()).insert(rows).await?;
        }

        Ok(())
    }

    pub(crate) async fn record(
        &self,
        id: BatchId,
        member: Uuid,
        ended: Ended,
        rest: &[Uuid],
        joined: &[Uuid],
    ) -> Result<Option<Reached>> {
        if crate::db::supports_interactive_transactions(&self.connection).await? {
            self.connection
                .transaction(async |_| self.record_inner(id, member, ended, rest, joined, true).await)
                .await
        } else {
            self.record_inner(id, member, ended, rest, joined, false).await
        }
    }

    async fn record_inner(
        &self,
        id: BatchId,
        member: Uuid,
        ended: Ended,
        rest: &[Uuid],
        joined: &[Uuid],
        interactive: bool,
    ) -> Result<Option<Reached>> {
        let batch = id.to_string();
        let member = member.to_string();
        let mut changed = self.set_status(&batch, &member, "pending", ended).await?;
        let retried =
            ended == Ended::Succeeded && changed == 0 && self.set_status(&batch, &member, "failed", ended).await? > 0;
        let (skipped, revived) = match ended {
            Ended::Failed | Ended::Skipped => (self.move_all(&batch, rest, "pending", "skipped").await?, 0),
            Ended::Succeeded if retried => (0, self.move_all(&batch, rest, "skipped", "pending").await?),
            Ended::Succeeded => (0, 0),
        };
        if retried {
            changed = 1;
        }
        if changed == 0 && skipped == 0 {
            return Ok(None);
        }
        let joined = if ended == Ended::Succeeded { joined } else { &[] };
        let chunk_size = if interactive { CHUNK } else { BATCH_ONLY_CHUNK };
        self.insert_members(&batch, joined, chunk_size).await?;

        let failed_by = match (ended, retried) {
            (Ended::Failed, _) => count(changed),
            (Ended::Succeeded, true) => -1,
            _ => 0,
        };
        let pending_by = match ended {
            Ended::Failed => 0,
            Ended::Succeeded | Ended::Skipped => count(changed),
        } + count(skipped)
            - count(revived)
            - count(joined.len());

        let now = system_timestamp();
        let failed_now = ended == Ended::Failed && changed > 0;

        let row: Option<RecordRow> = if interactive {
            self.batch(&batch)
                .update(values! {
                    total_jobs: col("total_jobs") + count(joined.len()),
                    pending_jobs: col("pending_jobs") - pending_by,
                    failed_jobs: col("failed_jobs") + failed_by,
                })
                .await?;
            self.batch(&batch)
                .select(["pending_jobs", "failed_jobs", "cancelled_at", "finished_at", "options"])
                .first()
                .await?
        } else {
            // Batch-only WASI transports (SQLite/D1) cannot hold an interactive transaction across
            // statements, so on failure we cancel atomically in the same UPDATE ... RETURNING that
            // increments failed_jobs to prevent a concurrent success from observing a non-cancelled
            // batch and dispatching its continuation.
            let cancel_now = if failed_now {
                let raw: Option<String> = self.batch(&batch).use_write_connection().value("options").await?;
                match raw {
                    Some(raw) => i64::from(!decode_options(&raw)?.allow_failures),
                    None => return Ok(None),
                }
            } else {
                0
            };
            let table = self.quoted_table();
            self.connection
                .query(crate::db::AssertSqlSafe(format!(
                    "UPDATE {table} \
                     SET total_jobs = total_jobs + ?, \
                         pending_jobs = pending_jobs - ?, \
                         failed_jobs = failed_jobs + ?, \
                         cancelled_at = CASE WHEN ? = 1 AND cancelled_at IS NULL THEN ? ELSE cancelled_at END \
                     WHERE id = ? \
                     RETURNING pending_jobs, failed_jobs, cancelled_at, finished_at, options"
                )))
                .bind(count(joined.len()))
                .bind(pending_by)
                .bind(failed_by)
                .bind(cancel_now)
                .bind(now)
                .bind(&batch)
                .update_returning_as()
                .await?
        };
        let Some((pending, failed, cancelled_at, finished_at, options)) = row else {
            return Ok(None);
        };
        let (was_pending, was_failed) = (pending + pending_by, failed - failed_by);
        let mut cancelled = cancelled_at.is_some();
        let finished = finished_at.is_some();
        let options = decode_options(&options)?;

        if interactive && failed_now && !options.allow_failures && !cancelled {
            self.batch(&batch).update(values! { cancelled_at: now }).await?;
            cancelled = true;
        }
        let finished_now = pending - failed == 0;
        if finished_now != finished {
            let finished_at = finished_now.then_some(now);
            self.batch(&batch).update(values! { finished_at: finished_at }).await?;
        }

        Ok(Some(Reached {
            then: !cancelled && was_pending > 0 && pending == 0,
            catch: failed_now && was_failed == 0,
            finally: finished_now && !finished,
            cancelled,
            options,
        }))
    }

    async fn move_all(&self, batch: &str, members: &[Uuid], from: &str, to: &str) -> Result<u64> {
        let chunk_size = if crate::db::supports_interactive_transactions(&self.connection).await? {
            CHUNK
        } else {
            BATCH_ONLY_CHUNK
        };
        let mut moved = 0;
        for chunk in members.chunks(chunk_size) {
            let ids: Vec<String> = chunk.iter().map(Uuid::to_string).collect();
            moved += self
                .jobs(batch)
                .filter(col("status").eq(from) & col("job_id").is_in(&ids))
                .update(values! { status: to })
                .await?;
        }

        Ok(moved)
    }

    async fn set_status(&self, batch: &str, member: &str, from: &str, to: Ended) -> Result<u64> {
        let to = match to {
            Ended::Succeeded => "succeeded",
            Ended::Failed => "failed",
            Ended::Skipped => "skipped",
        };

        self.jobs(batch)
            .filter(col("job_id").eq(member) & col("status").eq(from))
            .update(values! { status: to })
            .await
    }

    pub(crate) async fn cancel(&self, id: BatchId) -> Result<()> {
        self.batch(&id.to_string())
            .filter(col("cancelled_at").is_null())
            .update(values! { cancelled_at: system_timestamp() })
            .await?;

        Ok(())
    }

    pub(crate) async fn failed_jobs(&self, id: BatchId) -> Result<Vec<JobId>> {
        let jobs: Vec<String> = self
            .jobs(&id.to_string())
            .filter(col("status").eq("failed"))
            .order_by("job_id")
            .use_write_connection()
            .pluck("job_id")
            .await?;

        jobs.iter()
            .map(|job| {
                job.parse().map_err(|error| {
                    crate::error::fail(format!("the batch `{id}` has an invalid job ID `{job}`: {error}"))
                })
            })
            .collect()
    }

    pub(crate) async fn prune(&self, prune: Prune, before: Timestamp) -> Result<u64> {
        let selected = match prune {
            Prune::Finished => !col("finished_at").is_null() & col("finished_at").lt(before),
            Prune::Unfinished => col("finished_at").is_null() & col("created_at").lt(before),
            Prune::Cancelled => !col("cancelled_at").is_null() & col("created_at").lt(before),
        };
        let mut deleted = 0;
        loop {
            let ids: Vec<String> = self
                .batches()
                .filter(selected.clone())
                .order_by("id")
                .limit(CHUNK as u64)
                .use_write_connection()
                .pluck("id")
                .await?;
            if ids.is_empty() {
                return Ok(deleted);
            }

            deleted += self
                .connection
                .transaction(async |_| {
                    self.connection
                        .table(self.jobs_table.as_str())
                        .filter(col("batch_id").is_in(&ids))
                        .delete()
                        .await?;
                    self.batches().filter(col("id").is_in(&ids)).delete().await
                })
                .await?;
        }
    }

    pub(crate) async fn find(&self, id: BatchId) -> Result<Option<Batch>> {
        let row: Option<BatchRow> = self
            .batch(&id.to_string())
            .select([
                "name",
                "total_jobs",
                "pending_jobs",
                "failed_jobs",
                "created_at",
                "cancelled_at",
                "finished_at",
            ])
            .use_write_connection()
            .first()
            .await?;

        let unsigned = |value: i64| u64::try_from(value).unwrap_or(0);

        Ok(row.map(
            |(name, total, pending, failed, created_at, cancelled_at, finished_at)| {
                Batch::new(
                    id,
                    name,
                    (unsigned(total), unsigned(pending), unsigned(failed)),
                    created_at,
                    cancelled_at,
                    finished_at,
                )
            },
        ))
    }
}

fn decode_options(options: &str) -> Result<Options> {
    serde_json::from_str(options)
        .map_err(|error| crate::error::fail(format!("a batch's options couldn't be read: {error}")))
}

fn count(rows: impl TryInto<i64>) -> i64 {
    rows.try_into().unwrap_or(i64::MAX)
}
