//! [`Store::record`] and [`Store::prune`] for a transport that can't hold a transaction open, such as
//! Cloudflare D1.
//!
//! `record` looks at what each statement changed before it sends the next one, and `prune` at how many
//! batches it deleted, so they need a transaction that stays open in between. D1 has none, but it runs a list of statements as a whole:
//! all of them take effect, or none does. So here each statement works out for itself what to change,
//! and which callbacks to [note](super::due) as due.

use jiff::Timestamp;
use uuid::Uuid;

use super::due::{self, Due};
use super::{BATCH_COLUMNS, BATCH_ONLY_CHUNK, BatchRow, Prune, Store, count, decode_options};
use crate::Result;
use crate::clock::system_timestamp;
use crate::db::identifier::quote;
use crate::db::{AssertSqlSafe, FromRow as _, ResultSet, Value};
use crate::queue::batch::{BatchId, Ended, Recorded};

/// A step that jobs take from one status to another, and the counter that follows them.
///
/// A failed job still counts as pending, since a retry can finish it.
struct Step {
    from: &'static str,
    to: &'static str,
    counter: &'static str,
}

const FAIL: Step = Step {
    from: "pending",
    to: "failed",
    counter: "failed_jobs = failed_jobs +",
};
const RETRY: Step = Step {
    from: "failed",
    to: "pending",
    counter: "failed_jobs = failed_jobs -",
};
const SUCCEED: Step = Step {
    from: "pending",
    to: "succeeded",
    counter: "pending_jobs = pending_jobs -",
};
const SKIP: Step = Step {
    from: "pending",
    to: "skipped",
    counter: "pending_jobs = pending_jobs -",
};
const REVIVE: Step = Step {
    from: "skipped",
    to: "pending",
    counter: "pending_jobs = pending_jobs +",
};

/// That skipping jobs left none pending, in a batch that isn't cancelled.
const NONE_LEFT: &str = "finished_at IS NULL AND pending_jobs = 0 AND cancelled_at IS NULL";

impl Store {
    /// [`Store::record`] in one go. When D1's answer is lost, the job runs and is recorded again, which
    /// changes nothing but finds the callbacks that are still due.
    pub(super) async fn record_at_once(
        &self,
        held: &str,
        id: BatchId,
        member: Uuid,
        ended: Ended,
        rest: &[Uuid],
        joined: &[Uuid],
    ) -> Result<Recorded> {
        let now = system_timestamp();
        let mut statements = Statements::about(self, id, member, held);

        statements.read_notes();
        match ended {
            Ended::Succeeded => {
                // A job that failed before brings back the rest of its chain, which its failure skipped...
                statements.take(&REVIVE, rest, Some("failed"));
                statements.take(&RETRY, &[member], None);
                statements.join(joined);
                statements.note(Due::Then, "pending_jobs = 1 AND cancelled_at IS NULL", Some("pending"));
                statements.take(&SUCCEED, &[member], None);
            }
            Ended::Failed => {
                let options: Option<String> = self
                    .batch(&statements.batch)
                    .use_write_connection()
                    .value("options")
                    .await?;
                let Some(options) = options else {
                    return Ok(Recorded::default());
                };
                if !decode_options(&options)?.allow_failures {
                    statements.cancel(now);
                }
                statements.note(Due::Catch, "failed_jobs = 0", Some("pending"));
                statements.take(&FAIL, &[member], None);
                statements.take(&SKIP, rest, None);
                statements.note(Due::Then, NONE_LEFT, None);
            }
            Ended::Skipped => {
                statements.take(&SKIP, &[member], None);
                statements.take(&SKIP, rest, None);
                statements.note(Due::Then, NONE_LEFT, None);
            }
        }
        statements.finish(now);
        statements.read_notes();
        statements.read_batch(&BATCH_COLUMNS);
        statements.read_batch(&["options"]);

        let sets = statements.run().await?;
        let [before, .., after, batch, options] = sets.as_slice() else {
            return Ok(Recorded::default());
        };
        let (Some(batch), Some(options)) = (batch.rows.first(), options.rows.first()) else {
            return Ok(Recorded::default());
        };
        let notes = |set: &ResultSet| -> Result<Vec<String>> {
            let notes = set.rows.iter().map(<(String,)>::from_row);
            notes.map(|note| Ok(note?.0)).collect()
        };
        let before = notes(before)?;
        let new = notes(after)?
            .into_iter()
            .filter(|note| !before.contains(note))
            .collect();
        let (options,) = <(String,)>::from_row(options)?;

        Ok(Recorded {
            reached: due::reached(new, member, ended, id, BatchRow::from_row(batch)?, &options)?,
            before: !before.is_empty(),
        })
    }

    /// Delete those of the batches that are still to prune, along with their jobs, and return how many
    /// there were.
    pub(super) async fn delete_at_once(&self, ids: &[String], prune: Prune, before: Timestamp) -> Result<u64> {
        let driver = self.connection.driver();
        let (batches, jobs) = (quote(driver, &self.table), quote(driver, &self.jobs_table));
        let listed = vec!["?"; ids.len()].join(", ");
        let selected = match prune {
            Prune::Finished => "finished_at < ?",
            Prune::Unfinished => "finished_at IS NULL AND created_at < ?",
            Prune::Cancelled => "cancelled_at IS NOT NULL AND created_at < ?",
        };
        let query = self
            .connection
            .query(AssertSqlSafe(format!(
                "DELETE FROM {batches} WHERE id IN ({listed}) AND {selected}; \
                 DELETE FROM {jobs} WHERE batch_id IN ({listed}) \
                 AND batch_id NOT IN (SELECT id FROM {batches} WHERE id IN ({listed}))"
            )))
            .use_write_connection();
        let query = ids.iter().fold(query, |query, id| query.bind(id.clone())).bind(before);
        let sets = ids
            .iter()
            .chain(ids)
            .fold(query, |query, id| query.bind(id.clone()))
            .select_result_sets()
            .await?;

        Ok(sets.first().map_or(0, |set| set.result.rows_affected()))
    }
}

/// Statements that run as a whole, about how one job of a batch ended.
struct Statements<'a> {
    store: &'a Store,
    batches: String,
    jobs: String,
    batch: String,
    job: Uuid,
    member: String,
    /// The status of the notes that these statements write.
    held: String,
    sql: Vec<String>,
    values: Vec<Value<'static>>,
}

impl<'a> Statements<'a> {
    fn about(store: &'a Store, id: BatchId, member: Uuid, held: &str) -> Self {
        let driver = store.connection.driver();
        Self {
            store,
            batches: quote(driver, &store.table),
            jobs: quote(driver, &store.jobs_table),
            batch: id.to_string(),
            job: member,
            member: member.to_string(),
            held: held.to_owned(),
            sql: Vec::new(),
            values: Vec::new(),
        }
    }

    fn push(&mut self, sql: String, values: impl IntoIterator<Item = Value<'static>>) {
        self.sql.push(sql);
        self.values.extend(values);
    }

    fn read_batch(&mut self, columns: &[&str]) {
        self.push(
            format!("SELECT {} FROM {} WHERE id = ?", columns.join(", "), self.batches),
            [self.batch.clone().into()],
        );
    }

    fn read_notes(&mut self) {
        let mut values: Vec<Value<'static>> = vec![self.batch.clone().into()];
        values.extend(Due::ALL.map(|due| due.note(self.job).into()));
        self.push(
            format!(
                "SELECT job_id FROM {} WHERE batch_id = ? AND job_id IN ({})",
                self.jobs,
                ["?"; Due::ALL.len()].join(", ")
            ),
            values,
        );
    }

    /// Note that the job makes `due` due, if the batch meets `condition` and the job has the status `when`.
    /// This goes before the step that it depends on, while the batch still shows what that will change.
    fn note(&mut self, due: Due, condition: &str, when: Option<&str>) {
        let (batches, jobs) = (&self.batches, &self.jobs);
        let note = due.note(self.job);
        let mut sql = format!(
            "INSERT INTO {jobs} (batch_id, job_id, status) SELECT id, ?, ? FROM {batches} \
             WHERE id = ? AND {condition} \
             AND NOT EXISTS (SELECT 1 FROM {jobs} WHERE batch_id = ? AND job_id = ?)"
        );
        let mut values: Vec<Value<'static>> = vec![
            note.clone().into(),
            self.held.clone().into(),
            self.batch.clone().into(),
            self.batch.clone().into(),
            note.into(),
        ];
        if let Some(status) = when {
            sql = format!("{sql} AND {}", self.job_is(status));
            values.extend([self.batch.clone().into(), self.member.clone().into()]);
        }
        self.push(sql, values);
    }

    /// Whether the job has `status`, as a condition that binds the batch and the job.
    fn job_is(&self, status: &str) -> String {
        format!(
            "EXISTS (SELECT 1 FROM {} WHERE batch_id = ? AND job_id = ? AND status = '{status}')",
            self.jobs
        )
    }

    /// Take `step` with each of `members` that is where it starts, if the job has the status `when`.
    fn take(&mut self, step: &Step, members: &[Uuid], when: Option<&str>) {
        for chunk in members.chunks(BATCH_ONLY_CHUNK) {
            let mut taking = format!(
                "batch_id = ? AND status = '{}' AND job_id IN ({})",
                step.from,
                vec!["?"; chunk.len()].join(", ")
            );
            let mut values: Vec<Value<'static>> = vec![self.batch.clone().into()];
            values.extend(chunk.iter().map(|member| member.to_string().into()));
            if let Some(status) = when {
                taking = format!("{taking} AND {}", self.job_is(status));
                values.extend([self.batch.clone().into(), self.member.clone().into()]);
            }

            // The counter goes first, while the jobs it counts still are where the step starts...
            let (batches, jobs) = (&self.batches, &self.jobs);
            let count = format!(
                "UPDATE {batches} SET {} (SELECT COUNT(*) FROM {jobs} WHERE {taking}) WHERE id = ?",
                step.counter
            );
            let take = format!("UPDATE {jobs} SET status = '{}' WHERE {taking}", step.to);
            self.push(count, [values.clone(), vec![self.batch.clone().into()]].concat());
            self.push(take, values);
        }
    }

    /// Add the jobs that the job chained to itself, unless another run of it was recorded first.
    ///
    /// Each job takes a statement of its own, which checks that. D1 counts all of a batch's statements as
    /// one query, and takes thousands of them.
    fn join(&mut self, joined: &[Uuid]) {
        if joined.is_empty() {
            return;
        }
        let added = count(joined.len());
        self.push(
            format!(
                "UPDATE {} SET total_jobs = total_jobs + ?, pending_jobs = pending_jobs + ? WHERE id = ? AND {}",
                self.batches,
                self.job_is("pending")
            ),
            [
                added.into(),
                added.into(),
                self.batch.clone().into(),
                self.batch.clone().into(),
                self.member.clone().into(),
            ],
        );
        for job in joined {
            let jobs = &self.jobs;
            self.push(
                format!(
                    "INSERT INTO {jobs} (batch_id, job_id, status) SELECT batch_id, ?, 'pending' FROM {jobs} \
                     WHERE batch_id = ? AND job_id = ? AND status = 'pending'"
                ),
                [
                    job.to_string().into(),
                    self.batch.clone().into(),
                    self.member.clone().into(),
                ],
            );
        }
    }

    /// Cancel the batch, if this is the job's first failure.
    fn cancel(&mut self, now: Timestamp) {
        self.push(
            format!(
                "UPDATE {} SET cancelled_at = ? WHERE id = ? AND cancelled_at IS NULL AND {}",
                self.batches,
                self.job_is("pending")
            ),
            [
                now.into(),
                self.batch.clone().into(),
                self.batch.clone().into(),
                self.member.clone().into(),
            ],
        );
    }

    /// Mark the batch as finished when no jobs but failed ones are pending, or else as unfinished.
    fn finish(&mut self, now: Timestamp) {
        self.note(Due::Finally, "finished_at IS NULL AND pending_jobs = failed_jobs", None);
        self.push(
            format!(
                "UPDATE {} SET finished_at = CASE WHEN pending_jobs = failed_jobs THEN ? END \
                 WHERE id = ? AND (finished_at IS NULL) = (pending_jobs = failed_jobs)",
                self.batches
            ),
            [now.into(), self.batch.clone().into()],
        );
    }

    async fn run(self) -> Result<Vec<ResultSet>> {
        let query = self
            .store
            .connection
            .query(AssertSqlSafe(self.sql.join("; ")))
            .use_write_connection();

        self.values
            .into_iter()
            .fold(query, |query, value| query.bind(value))
            .select_result_sets()
            .await
    }
}
