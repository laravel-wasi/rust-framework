#[cfg(feature = "database-wasi")]
mod at_once;
mod due;

use jiff::Timestamp;
use uuid::Uuid;

use self::due::Due;
use super::{Batch, BatchId, BatchInternals as _, BatchSpec, Created, Ended, Options, Recorded};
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

const BATCH_COLUMNS: [&str; 7] = [
    "name",
    "total_jobs",
    "pending_jobs",
    "failed_jobs",
    "created_at",
    "cancelled_at",
    "finished_at",
];

type BatchRow = (
    Option<String>,
    i64,
    i64,
    i64,
    Timestamp,
    Option<Timestamp>,
    Option<Timestamp>,
);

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
    ) -> Result<Recorded> {
        let held = due::held_from(system_timestamp());
        let recorded = self.record_holding(&held, id, member, ended, rest, joined).await;
        if recorded.is_err() {
            self.let_go(id, member, &held).await;
        }

        recorded
    }

    async fn record_holding(
        &self,
        held: &str,
        id: BatchId,
        member: Uuid,
        ended: Ended,
        rest: &[Uuid],
        joined: &[Uuid],
    ) -> Result<Recorded> {
        // Every other kind of connection can hold a transaction open...
        #[cfg(feature = "database-wasi")]
        if !crate::db::supports_interactive_transactions(&self.connection).await? {
            return self.record_at_once(held, id, member, ended, rest, joined).await;
        }
        self.connection
            .transaction(async |_| {
                let batch = id.to_string();
                let job = member;
                let member = job.to_string();
                let mut changed = self.set_status(&batch, &member, "pending", ended).await?;
                let retried = ended == Ended::Succeeded
                    && changed == 0
                    && self.set_status(&batch, &member, "failed", ended).await? > 0;
                let (skipped, revived) = match ended {
                    Ended::Failed | Ended::Skipped => (self.move_all(&batch, rest, "pending", "skipped").await?, 0),
                    Ended::Succeeded if retried => (0, self.move_all(&batch, rest, "skipped", "pending").await?),
                    Ended::Succeeded => (0, 0),
                };
                // Whoever recorded it before may have stopped before the callbacks, or still be at them...
                let mut recorded = Recorded {
                    reached: None,
                    before: changed == 0,
                };
                if retried {
                    changed = 1;
                }
                if changed == 0 && skipped == 0 {
                    return Ok(recorded);
                }
                let joined = if ended == Ended::Succeeded { joined } else { &[] };
                self.insert_members(&batch, joined, CHUNK).await?;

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
                self.batch(&batch)
                    .update(values! {
                        total_jobs: col("total_jobs") + count(joined.len()),
                        pending_jobs: col("pending_jobs") - pending_by,
                        failed_jobs: col("failed_jobs") + failed_by,
                    })
                    .await?;

                let Some((pending, failed, cancelled_at, finished_at, options)) = self
                    .batch(&batch)
                    .select(["pending_jobs", "failed_jobs", "cancelled_at", "finished_at", "options"])
                    .first::<(i64, i64, Option<Timestamp>, Option<Timestamp>, String)>()
                    .await?
                else {
                    return Ok(recorded);
                };
                let (was_pending, was_failed) = (pending + pending_by, failed - failed_by);
                let mut cancelled = cancelled_at.is_some();
                let finished = finished_at.is_some();
                let options = decode_options(&options)?;
                let now = system_timestamp();

                let failed_now = ended == Ended::Failed && changed > 0;
                if failed_now && !options.allow_failures && !cancelled {
                    self.batch(&batch).update(values! { cancelled_at: now }).await?;
                    cancelled = true;
                }
                let finished_now = pending - failed == 0;
                if finished_now != finished {
                    let finished_at = finished_now.then_some(now);
                    self.batch(&batch).update(values! { finished_at: finished_at }).await?;
                }

                let due = [
                    (Due::Then, !cancelled && was_pending > 0 && pending == 0),
                    (Due::Catch, failed_now && was_failed == 0),
                    (Due::Finally, finished_now && !finished),
                ];
                recorded.reached = self.note(id, job, ended, due, held).await?;

                Ok(recorded)
            })
            .await
    }

    async fn move_all(&self, batch: &str, members: &[Uuid], from: &str, to: &str) -> Result<u64> {
        let mut moved = 0;
        for chunk in members.chunks(CHUNK) {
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
        let interactive = crate::db::supports_interactive_transactions(&self.connection).await?;
        let chunk_size = if interactive { CHUNK } else { BATCH_ONLY_CHUNK };
        let mut deleted = 0;
        loop {
            let ids: Vec<String> = self
                .batches()
                .filter(selected.clone())
                .order_by("id")
                .limit(chunk_size as u64)
                .use_write_connection()
                .pluck("id")
                .await?;
            if ids.is_empty() {
                return Ok(deleted);
            }

            #[cfg(feature = "database-wasi")]
            if !interactive {
                deleted += self.delete_at_once(&ids, prune, before).await?;
                continue;
            }
            deleted += self
                .connection
                .transaction(async |_| {
                    // A batch that jobs were added to since stays, along with its jobs...
                    let listed = || self.batches().filter(col("id").is_in(&ids));
                    let deleted = listed().filter(selected.clone()).delete().await?;
                    let kept: Vec<String> = listed().pluck("id").await?;
                    self.connection
                        .table(self.jobs_table.as_str())
                        .filter(col("batch_id").is_in(&ids) & col("batch_id").is_not_in(&kept))
                        .delete()
                        .await?;
                    Ok(deleted)
                })
                .await?;
        }
    }

    pub(crate) async fn find(&self, id: BatchId) -> Result<Option<Batch>> {
        Ok(self.row(id).await?.map(|row| snapshot(id, row)))
    }

    async fn row(&self, id: BatchId) -> Result<Option<BatchRow>> {
        self.batch(&id.to_string())
            .select(BATCH_COLUMNS)
            .use_write_connection()
            .first()
            .await
    }
}

fn snapshot(id: BatchId, row: BatchRow) -> Batch {
    let (name, total, pending, failed, created_at, cancelled_at, finished_at) = row;
    let unsigned = |value: i64| u64::try_from(value).unwrap_or(0);

    Batch::new(
        id,
        name,
        (unsigned(total), unsigned(pending), unsigned(failed)),
        created_at,
        cancelled_at,
        finished_at,
    )
}

fn decode_options(options: &str) -> Result<Options> {
    serde_json::from_str(options)
        .map_err(|error| crate::error::fail(format!("a batch's options couldn't be read: {error}")))
}

fn count(rows: impl TryInto<i64>) -> i64 {
    rows.try_into().unwrap_or(i64::MAX)
}
