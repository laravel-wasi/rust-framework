//! The callbacks that a job made due when it was recorded, noted until they have run.
//!
//! A job that's recorded again changes nothing. So if a worker stopped after it recorded a batch's last job
//! and before it called the batch's callbacks, no other worker would know to call them. That's why
//! recording a job also notes what it made due, and the worker removes the notes after the callbacks. The
//! job is still on its queue until then, so it runs again, and whoever runs it finds the notes. A job that
//! failed for good has left its queue by then, and its notes are found when it's retried.
//!
//! Either can happen while the first worker is still calling the callbacks. So a worker holds the notes it
//! goes by, as it does a job: until a time that it keeps moving. Another worker waits for that before it runs
//! the job, and then goes by the notes that are left.
//!
//! A job with no tries left isn't run again only to call what it left, but its callbacks still get one more
//! try. That has a note of its own, since they could go on stopping workers.
//!
//! A note is a row of the table that holds the batch's jobs, so it needs no migration, and pruning the
//! batch deletes it.

use std::pin::pin;
use std::time::Duration;

use futures_util::future::{Either, select};
use jiff::Timestamp;
use uuid::Uuid;

use super::{BatchRow, Store, count, decode_options, snapshot};
use crate::Result;
use crate::clock::system_timestamp;
use crate::db::{Values, col, values};
use crate::queue::HEARTBEAT;
use crate::queue::batch::{BatchId, Ended, Left, Reached};

/// How long a worker holds a note without renewing that. It's shorter than a job's reservation lasts, so
/// the notes of a worker that stopped are free by the time most queues hand out its job again.
const HELD_FOR: Duration = Duration::from_secs(40);

/// What a note's status starts with. The time until which it's held follows, in milliseconds.
const DUE: &str = "due";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Due {
    /// Nothing. It says that the others have had the try they get when the job has none left.
    LastTry = 0xc,
    Then = 0xd,
    Catch = 0xe,
    Finally = 0xf,
}

impl Due {
    pub(super) const ALL: [Self; 4] = [Self::LastTry, Self::Then, Self::Catch, Self::Finally];

    /// The ID of the note that `job` made this due: the job's own, with a version that no UUID has.
    pub(super) fn note(self, job: Uuid) -> String {
        const VERSION: u32 = 76;

        Uuid::from_u128(job.as_u128() & !(0xf << VERSION) | (self as u128) << VERSION).to_string()
    }
}

/// The status of a note that's held until then.
fn until(time: Timestamp) -> String {
    format!("{DUE}{:013}", time.as_millisecond())
}

/// The status of a note that a worker holds from `now`.
pub(super) fn held_from(now: Timestamp) -> String {
    until(now + HELD_FOR)
}

/// What `notes` ask for, now that the batch is as given.
pub(super) fn reached(
    notes: Vec<String>,
    job: Uuid,
    ended: Ended,
    id: BatchId,
    batch: BatchRow,
    options: &str,
) -> Result<Option<Reached>> {
    let batch = snapshot(id, batch);
    let noted = |due: Due| notes.contains(&due.note(job));
    // Jobs added since then put `then` and `finally` off until the batch finishes again. After a retry that
    // succeeded, there's no failure left to tell of, unless another job failed too...
    let then = noted(Due::Then) && batch.pending_jobs() == 0 && !batch.is_cancelled();
    let catch = noted(Due::Catch) && (ended != Ended::Succeeded || batch.failed_jobs() > 0);
    let finally = noted(Due::Finally) && batch.is_finished();
    if !(then || catch || finally) {
        return Ok(None);
    }

    Ok(Some(Reached {
        then,
        catch,
        finally,
        cancelled: batch.is_cancelled(),
        options: decode_options(options)?,
        batch: Some(batch),
        notes,
    }))
}

impl Store {
    /// Note what `job` made `due`, in the transaction that records it.
    pub(super) async fn note(
        &self,
        id: BatchId,
        job: Uuid,
        ended: Ended,
        due: [(Due, bool); 3],
        held: &str,
    ) -> Result<Option<Reached>> {
        let batch = id.to_string();
        let notes: Vec<String> = due
            .into_iter()
            .filter(|(_, is_due)| *is_due)
            .map(|(due, _)| due.note(job))
            .collect();
        if notes.is_empty() {
            return Ok(None);
        }

        // One that's left from before a retry stays as it is, and is checked after these...
        let known: Vec<String> = self
            .jobs(&batch)
            .filter(col("job_id").is_in(&notes))
            .pluck("job_id")
            .await?;
        let notes: Vec<String> = notes.into_iter().filter(|note| !known.contains(note)).collect();
        if !notes.is_empty() {
            let rows: Vec<Values> = notes
                .iter()
                .map(|note| values! { batch_id: batch.as_str(), job_id: note, status: held })
                .collect();
            self.connection.table(self.jobs_table.as_str()).insert(rows).await?;
        }

        self.go_by(id, job, ended, notes).await
    }

    /// Free the notes of `job` that a query may have given the status `held`, though it returned an error: the
    /// database can have done it all the same, when only its answer got lost. This worker or the next one
    /// then doesn't wait for a hold that nobody has.
    pub(super) async fn let_go(&self, id: BatchId, job: Uuid, held: &str) {
        let freed = self
            .jobs(&id.to_string())
            .filter(col("job_id").is_in(Due::ALL.map(|due| due.note(job))) & col("status").eq(held))
            .update(values! { status: until(Timestamp::UNIX_EPOCH) })
            .await;
        // Without an answer to this either, the hold runs out by itself...
        drop(freed);
    }

    /// Whether another worker holds what `job` made due when it was recorded before.
    pub(crate) async fn is_held(&self, id: BatchId, job: Uuid) -> Result<bool> {
        let held = self
            .jobs(&id.to_string())
            .filter(col("job_id").is_in(Due::ALL.map(|due| due.note(job))))
            .filter(col("status").ge(until(system_timestamp())))
            .use_write_connection()
            .count()
            .await?;

        Ok(held > 0)
    }

    /// How `job` ended when it was recorded before, if it didn't fail and all that's left of it is what it made
    /// due. That's `None` too once they have had their last try.
    pub(crate) async fn left_by(&self, id: BatchId, job: Uuid) -> Result<Option<Ended>> {
        let own = job.to_string();
        let rows: Vec<(String, String)> = self
            .jobs(&id.to_string())
            .filter(col("job_id").is_in(Due::ALL.map(|due| due.note(job))) | col("job_id").eq(own.as_str()))
            .select(["job_id", "status"])
            .use_write_connection()
            .get()
            .await?;
        let status = rows
            .iter()
            .find(|(id, _)| *id == own)
            .map(|(_, status)| status.as_str());
        let ended = match status {
            Some("succeeded") => Ended::Succeeded,
            Some("skipped") => Ended::Skipped,
            _ => return Ok(None),
        };

        let had_last_try = rows.iter().any(|(id, _)| *id == Due::LastTry.note(job));
        if had_last_try || rows.len() == 1 {
            return Ok(None);
        }
        // In a batch that isn't finished, the worker may have stopped before it dispatched the rest of the job's
        // chain. Then the job has to fail, so that it can be retried and go on with that...
        let batch = self.row(id).await?.map(|row| snapshot(id, row));

        Ok(batch.filter(crate::queue::batch::Batch::is_finished).map(|_| ended))
    }

    /// Note that `job` has no tries left, so `notes` get no other try after this one, and add that note to them.
    pub(crate) async fn note_last_try(&self, id: BatchId, job: Uuid, notes: &mut Vec<String>) -> Result<()> {
        let note = Due::LastTry.note(job);
        notes.push(note.clone());
        let row = values! { batch_id: id.to_string(), job_id: note, status: until(Timestamp::UNIX_EPOCH) };

        self.connection
            .table(self.jobs_table.as_str())
            .insert(row)
            .await
            .map(drop)
    }

    /// Take over what `job` made due when it was recorded before, unless another worker holds it.
    pub(crate) async fn still_due(&self, id: BatchId, job: Uuid, ended: Ended) -> Result<Left> {
        let now = system_timestamp();
        let held = held_from(now);
        let left = self.take_over(&held, now, id, job, ended).await;
        if left.is_err() {
            self.let_go(id, job, &held).await;
        }

        left
    }

    async fn take_over(&self, held: &str, now: Timestamp, id: BatchId, job: Uuid, ended: Ended) -> Result<Left> {
        let batch = id.to_string();
        let rows: Vec<(String, String)> = self
            .jobs(&batch)
            .filter(col("job_id").is_in(Due::ALL.map(|due| due.note(job))))
            .select(["job_id", "status"])
            .use_write_connection()
            .get()
            .await?;
        if rows.is_empty() {
            return Ok(Left::Nothing);
        }
        if rows.iter().any(|(_, status)| *status >= until(now)) {
            return Ok(Left::Held);
        }
        // Another worker can be taking them too. This is one statement, so one of the two gets them...
        let notes: Vec<String> = rows.into_iter().map(|(note, _)| note).collect();
        let take = async || {
            self.jobs(&batch)
                .filter(col("job_id").is_in(&notes) & col("status").lt(until(now)))
                .update(values! { status: held })
                .await
        };
        // Outside a transaction, a query whose answer got lost with the connection runs again, and would find
        // the notes taken, by this worker itself...
        let taken = if crate::db::supports_interactive_transactions(&self.connection).await? {
            self.connection.transaction(async |_| take().await).await?
        } else {
            take().await?
        };
        if count(taken) < count(notes.len()) {
            return Ok(Left::Held);
        }
        if let Some(reached) = self.go_by(id, job, ended, notes.clone()).await? {
            return Ok(Left::Reached(Box::new(reached)));
        }
        self.remove(&batch, &notes).await?;

        Ok(Left::Nothing)
    }

    async fn go_by(&self, id: BatchId, job: Uuid, ended: Ended, notes: Vec<String>) -> Result<Option<Reached>> {
        if notes.is_empty() {
            return Ok(None);
        }
        let Some(row) = self.row(id).await? else {
            return Ok(None);
        };
        let options: Option<String> = self
            .batch(&id.to_string())
            .use_write_connection()
            .value("options")
            .await?;
        let Some(options) = options else {
            return Ok(None);
        };

        reached(notes, job, ended, id, row, &options)
    }

    async fn remove(&self, batch: &str, notes: &[String]) -> Result<()> {
        self.jobs(batch)
            .filter(col("job_id").is_in(notes))
            .delete()
            .await
            .map(drop)
    }

    /// Run `calling`, which calls what `notes` made due, then remove the notes. They're held until then.
    pub(crate) async fn call(&self, id: BatchId, notes: &[String], calling: impl Future<Output = ()>) -> Result<()> {
        let batch = id.to_string();
        let holding = pin!(async {
            loop {
                crate::rt::sleep(HEARTBEAT).await;
                let held = self
                    .jobs(&batch)
                    .filter(col("job_id").is_in(notes))
                    .update(values! { status: held_from(system_timestamp()) });
                if let Err(error) = held.await {
                    crate::foundation::telemetry::logging(&error, || {
                        tracing::warn!(
                            target: "laravel::queue",
                            %error,
                            "A batch's callbacks are still running, but that couldn't be noted, so they may run twice"
                        );
                    });
                }
            }
        });
        match select(pin!(calling), holding).await {
            Either::Left(((), _)) => self.remove(&batch, notes).await,
            Either::Right((never, _)) => never,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn notes_have_ids_that_no_job_has() {
        let job: Uuid = "0199f3c2-5b8d-7f3e-9a16-2d4b8e0c7f53".parse().unwrap();

        assert_eq!(
            Due::ALL.map(|due| due.note(job)),
            [
                "0199f3c2-5b8d-cf3e-9a16-2d4b8e0c7f53",
                "0199f3c2-5b8d-df3e-9a16-2d4b8e0c7f53",
                "0199f3c2-5b8d-ef3e-9a16-2d4b8e0c7f53",
                "0199f3c2-5b8d-ff3e-9a16-2d4b8e0c7f53",
            ]
        );
    }

    #[test]
    fn the_status_of_a_note_fits_its_column_and_sorts_by_time() {
        let now: Timestamp = "2026-12-25T10:00:00Z".parse().unwrap();

        assert_eq!(held_from(now), "due1798192840000");
        assert!(held_from(now) < until(now + Duration::from_secs(41)));
        assert!(held_from(now) > until(now + Duration::from_secs(39)));
    }
}
