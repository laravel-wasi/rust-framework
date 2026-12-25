//! The callbacks that a job made due when it was recorded, noted until they have run.
//!
//! A job that's recorded again changes nothing. So if a worker stopped after it recorded a batch's last job
//! and before it called the batch's callbacks, no other worker would know to call them. That's why
//! recording a job also notes what it made due, and the worker removes the notes after the callbacks. The
//! job is still on its queue until then, so it runs again, and whoever runs it finds the notes.
//!
//! A job that failed for good has left its queue by then. Its notes are found when it's retried. That can
//! be while its worker is still calling the callbacks, so a worker holds the notes it goes by, as it does
//! a job: until a time that it keeps moving.
//!
//! A note is a row of the table that holds the batch's jobs, so it needs no migration, and pruning the
//! batch deletes it.

use std::pin::pin;
use std::time::Duration;

use futures_util::future::{Either, select};
use jiff::Timestamp;
use uuid::Uuid;

use super::{BatchRow, Store, decode_options, snapshot};
use crate::Result;
use crate::clock::system_timestamp;
use crate::db::{Values, col, values};
use crate::queue::HEARTBEAT;
use crate::queue::batch::{BatchId, Ended, Reached};

/// How long a worker holds a note without renewing that. It's shorter than a job's reservation lasts, so
/// the notes of a worker that stopped are free by the time its job is.
const HELD_FOR: Duration = Duration::from_secs(40);

/// What a note's status starts with. The time until which it's held follows, in milliseconds.
const DUE: &str = "due";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Due {
    Then = 0xd,
    Catch = 0xe,
    Finally = 0xf,
}

impl Due {
    const ALL: [Self; 3] = [Self::Then, Self::Catch, Self::Finally];

    /// The ID of the note that `job` made this due: the job's own, with a version that no UUID has.
    pub(super) fn note(self, job: Uuid) -> String {
        const VERSION: u32 = 76;

        Uuid::from_u128(job.as_u128() & !(0xf << VERSION) | (self as u128) << VERSION).to_string()
    }
}

/// The ID and status of a job's own row, and of each note about it.
pub(super) type Row = (String, String);

/// The IDs of the rows that a job can have.
pub(super) fn ids(job: Uuid) -> [String; 4] {
    let [then, catch, finally] = Due::ALL.map(|due| due.note(job));

    [job.to_string(), then, catch, finally]
}

/// The status of a note that a worker holds from `now`.
pub(super) fn held_from(now: Timestamp) -> String {
    format!("{DUE}{:013}", (now + HELD_FOR).as_millisecond())
}

fn is_held(status: &str, now: Timestamp) -> bool {
    status
        .strip_prefix(DUE)
        .and_then(|until| until.parse().ok())
        .is_some_and(|until: i64| until > now.as_millisecond())
}

/// The notes in `rows` that whoever runs `job` can go by. A job that failed for good may be `retried` while
/// its worker still holds them. Any other job is one worker's at a time, and so are its notes.
fn free(rows: &[Row], job: Uuid, retried: bool, now: Timestamp) -> Vec<String> {
    let job = job.to_string();
    let failed = retried || rows.iter().any(|(id, status)| *id == job && status == "failed");

    rows.iter()
        .filter(|(id, status)| *id != job && !(failed && is_held(status, now)))
        .map(|(id, _)| id.clone())
        .collect()
}

/// The notes that recording `job` left this worker with, from the job's rows `before` and `after`.
#[cfg(feature = "database-wasi")]
pub(super) fn left(before: &[Row], after: &[Row], job: Uuid, now: Timestamp) -> Vec<String> {
    let mut notes = free(before, job, false, now);
    let new = after
        .iter()
        .filter(|(id, _)| *id != job.to_string() && !before.iter().any(|(known, _)| known == id));
    notes.extend(new.map(|(id, _)| id.clone()));

    notes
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
    // succeeded, there's no failure left to tell of...
    let then = noted(Due::Then) && batch.pending_jobs() == 0;
    let catch = noted(Due::Catch) && ended != Ended::Succeeded;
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
    async fn rows(&self, batch: &str, job: Uuid) -> Result<Vec<Row>> {
        self.jobs(batch)
            .filter(col("job_id").is_in(ids(job)))
            .select(["job_id", "status"])
            .get()
            .await
    }

    /// Note what `job` made `due`, in the transaction that records it. A job that was `retried` may have
    /// notes from when it failed.
    pub(super) async fn note(
        &self,
        id: BatchId,
        job: Uuid,
        ended: Ended,
        due: [(Due, bool); 3],
        retried: bool,
    ) -> Result<Option<Reached>> {
        let due: Vec<String> = due
            .into_iter()
            .filter(|(_, is_due)| *is_due)
            .map(|(due, _)| due.note(job))
            .collect();
        if due.is_empty() && !retried {
            return Ok(None);
        }

        let (batch, now) = (id.to_string(), system_timestamp());
        let rows = self.rows(&batch, job).await?;
        let mut notes = if retried {
            free(&rows, job, true, now)
        } else {
            Vec::new()
        };
        let new: Vec<String> = due
            .into_iter()
            .filter(|note| !rows.iter().any(|(id, _)| id == note))
            .collect();
        if !new.is_empty() {
            let status = held_from(now);
            let rows: Vec<Values> = new
                .iter()
                .map(|note| values! { batch_id: batch.as_str(), job_id: note, status: status.as_str() })
                .collect();
            self.connection.table(self.jobs_table.as_str()).insert(rows).await?;
        }
        notes.extend(new);

        self.go_by(id, job, ended, notes).await
    }

    /// What `job` made due when it was recorded before, if no worker has got through it yet.
    pub(super) async fn still_due(&self, id: BatchId, job: Uuid, ended: Ended) -> Result<Option<Reached>> {
        let rows = self.rows(&id.to_string(), job).await?;

        self.go_by(id, job, ended, free(&rows, job, false, system_timestamp()))
            .await
    }

    async fn go_by(&self, id: BatchId, job: Uuid, ended: Ended, notes: Vec<String>) -> Result<Option<Reached>> {
        if notes.is_empty() {
            return Ok(None);
        }
        let Some(row) = self.row(id).await? else {
            return Ok(None);
        };
        let options: Option<String> = self.batch(&id.to_string()).value("options").await?;

        reached(notes, job, ended, id, row, options.as_deref().unwrap_or("{}"))
    }

    /// Run `calling`, which calls what `notes` made due, then remove the notes. They're held until then.
    pub(crate) async fn call(&self, id: BatchId, notes: &[String], calling: impl Future<Output = ()>) -> Result<()> {
        let batch = id.to_string();
        let rows = || self.jobs(&batch).filter(col("job_id").is_in(notes));
        let holding = pin!(async {
            loop {
                crate::rt::sleep(HEARTBEAT).await;
                let held = rows().update(values! { status: held_from(system_timestamp()) });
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
            Either::Left(((), _)) => rows().delete().await.map(drop),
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
            ids(job),
            [
                "0199f3c2-5b8d-7f3e-9a16-2d4b8e0c7f53",
                "0199f3c2-5b8d-df3e-9a16-2d4b8e0c7f53",
                "0199f3c2-5b8d-ef3e-9a16-2d4b8e0c7f53",
                "0199f3c2-5b8d-ff3e-9a16-2d4b8e0c7f53",
            ]
        );
    }

    #[test]
    fn a_note_is_held_until_its_time_unless_the_job_is_still_on_its_queue() {
        let now: Timestamp = "2026-12-25T10:00:00Z".parse().unwrap();
        let job = Uuid::from_u128(7);
        let note = Due::Finally.note(job);
        let rows = |status: &str| [(job.to_string(), status.to_owned()), (note.clone(), held_from(now))];

        assert_eq!(held_from(now).len(), 16, "the column holds 16 characters");
        for (status, later, is_free) in [
            ("succeeded", 0, true),
            ("skipped", 0, true),
            ("failed", 39, false),
            ("failed", 40, true),
        ] {
            let free = free(&rows(status), job, false, now + Duration::from_secs(later));
            assert_eq!(!free.is_empty(), is_free, "{status}, {later} seconds later");
        }
        assert!(
            free(&rows("succeeded"), job, true, now).is_empty(),
            "it was just retried"
        );
    }
}
