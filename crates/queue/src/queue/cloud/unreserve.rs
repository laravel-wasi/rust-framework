//! How a job that the Laravel Cloud agent handed out goes back to its queue as it was before, for a tick with
//! no time left for it.
//!
//! The agent takes no job back without counting the attempt, so this goes the way of an
//! [SQS job](crate::queue::sqs): in a new message, or on a FIFO queue in its own.

use std::sync::Arc;

use super::AgentJob;
use crate::Result;
use crate::queue::Reservation;
use crate::queue::sqs::{copy, is_fifo, send_now};

pub(super) async fn unreserve(job: &AgentJob) -> Result<Reservation> {
    let (sqs, agent) = (Arc::clone(&job.sqs), Arc::clone(&job.agent));
    let (url, id, receipt) = (job.url.clone(), job.message_id.clone(), job.receipt.clone());
    if is_fifo(&url) {
        sqs.count_return(&id).await;
        agent.report(&id, receipt.as_deref(), "released", Some(0)).await?;
        return Ok(Reservation::Held);
    }

    // A spawned swap finishes if this future is dropped, so it can't send the copy and keep the message...
    let copy = copy(&job.reserved);
    crate::task::spawn(async move {
        if let Err(error) = send_now(&sqs, &url, copy).await {
            // With no copy to replace it, the message goes back itself...
            let _ = agent.report(&id, receipt.as_deref(), "released", Some(0)).await;
            return Err(error);
        }
        if let Err(error) = agent.report(&id, receipt.as_deref(), "processed", None).await {
            crate::foundation::telemetry::logging(&error, || {
                tracing::warn!(
                    target: "laravel::queue",
                    %error,
                    "A job went back to its queue in a new message, but the agent didn't take its old one off, so the job may run twice"
                );
            });
        }
        Ok(Reservation::Held)
    })
    .await?
}
