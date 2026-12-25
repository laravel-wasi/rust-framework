//! The callbacks that a job made due when it was recorded, noted until they have run.
//!
//! A job that's recorded again changes nothing. So if a worker stopped after it recorded a batch's last job
//! and before it called the batch's callbacks, no other worker would know to call them. That's why
//! recording a job also notes what it made due, and the worker removes the notes after the callbacks. The
//! job is still on its queue until then, so it runs again, and whoever runs it finds the notes.
//!
//! A job that failed for good has left its queue by then. Its notes are found when it's retried.
//!
//! A note is a row of the table that holds the batch's jobs, so it needs no migration, and pruning the
//! batch deletes it.

use jiff::Timestamp;
use uuid::Uuid;

use super::{Store, decode_options};
use crate::Result;
use crate::db::{Builder, Values, col, values};
use crate::queue::batch::{BatchId, Ended, Reached};

/// The status of a note, which no job has.
pub(super) const NOTED: &str = "due";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Due {
    Then = 0xd,
    Catch = 0xe,
    Finally = 0xf,
}

impl Due {
    pub(super) const ALL: [Self; 3] = [Self::Then, Self::Catch, Self::Finally];

    /// The ID of the note that `job` made this due: the job's own, with a version that no UUID has.
    pub(super) fn note(self, job: Uuid) -> String {
        const VERSION: u32 = 76;

        Uuid::from_u128(job.as_u128() & !(0xf << VERSION) | (self as u128) << VERSION).to_string()
    }
}

/// What the notes about `job` still ask for, now that the batch is as given.
pub(super) fn reached(
    notes: &[String],
    job: Uuid,
    ended: Ended,
    pending: i64,
    cancelled_at: Option<Timestamp>,
    finished_at: Option<Timestamp>,
    options: &str,
) -> Result<Option<Reached>> {
    let noted = |due: Due| notes.contains(&due.note(job));
    let reached = Reached {
        // Jobs added since then put these off until the batch finishes again...
        then: noted(Due::Then) && pending == 0,
        finally: noted(Due::Finally) && finished_at.is_some(),
        // ...and after a retry that succeeded, there's no failure left to tell of.
        catch: noted(Due::Catch) && ended == Ended::Failed,
        cancelled: cancelled_at.is_some(),
        options: decode_options(options)?,
    };

    Ok((reached.then || reached.catch || reached.finally).then_some(reached))
}

impl Store {
    fn notes(&self, batch: &str, job: Uuid) -> Builder {
        self.jobs(batch)
            .filter(col("job_id").is_in(Due::ALL.map(|due| due.note(job))))
    }

    /// Note what `job` made due, in the transaction that records it. A job that was `retried` may have
    /// notes from when it failed, which are still due.
    pub(super) async fn note(
        &self,
        batch: &str,
        job: Uuid,
        mut reached: Reached,
        retried: bool,
    ) -> Result<Option<Reached>> {
        if retried && let Some(left) = self.still_due(batch, job, Ended::Succeeded).await? {
            reached.finally |= left.finally;
        }
        let due: Vec<String> = [
            (Due::Then, reached.then),
            (Due::Catch, reached.catch),
            (Due::Finally, reached.finally),
        ]
        .into_iter()
        .filter(|(_, is_due)| *is_due)
        .map(|(due, _)| due.note(job))
        .collect();
        if due.is_empty() {
            return Ok(None);
        }
        // Not deleted first: in MySQL, that would lock the gap that other batches insert their notes in...
        let noted: Vec<String> = self.notes(batch, job).pluck("job_id").await?;
        let rows: Vec<Values> = due
            .iter()
            .filter(|note| !noted.contains(note))
            .map(|note| values! { batch_id: batch, job_id: note, status: NOTED })
            .collect();
        if !rows.is_empty() {
            self.connection.table(self.jobs_table.as_str()).insert(rows).await?;
        }

        Ok(Some(reached))
    }

    /// What `job` made due when it was recorded before, if no worker has got through it yet.
    pub(super) async fn still_due(&self, batch: &str, job: Uuid, ended: Ended) -> Result<Option<Reached>> {
        let notes: Vec<String> = self.notes(batch, job).pluck("job_id").await?;
        if notes.is_empty() {
            return Ok(None);
        }
        let Some((pending, cancelled_at, finished_at, options)) = self
            .batch(batch)
            .select(["pending_jobs", "cancelled_at", "finished_at", "options"])
            .first::<(i64, Option<Timestamp>, Option<Timestamp>, String)>()
            .await?
        else {
            return Ok(None);
        };

        reached(&notes, job, ended, pending, cancelled_at, finished_at, &options)
    }

    /// Remove the notes about `job`, once the callbacks that it made due have run.
    pub(crate) async fn called(&self, id: BatchId, job: Uuid) -> Result<()> {
        self.notes(&id.to_string(), job).delete().await.map(drop)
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
                "0199f3c2-5b8d-df3e-9a16-2d4b8e0c7f53",
                "0199f3c2-5b8d-ef3e-9a16-2d4b8e0c7f53",
                "0199f3c2-5b8d-ff3e-9a16-2d4b8e0c7f53",
            ]
        );
    }
}
