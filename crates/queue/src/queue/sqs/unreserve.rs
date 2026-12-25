//! How an SQS job goes back to its queue as it was before a reservation, for a tick with no time left for it.
//!
//! SQS counts every receive and can't take one back. So the job goes back in a new message, whose
//! envelope carries the attempts the job used up, and the message it came in is deleted.
//!
//! A new message would lose the job its place in a FIFO queue's group. There the job goes back in the
//! message it came in, and the cache counts the receives that weren't attempts.

use std::sync::Arc;
use std::time::Duration;

use super::{Envelope, OVERFLOW_TTL, Reserved, Sqs, SqsJob, VISIBILITY, is_fifo};
use crate::Result;
use crate::queue::{Reservation, ReservedJob as _};

const RETURNS_PREFIX: &str = "laravel:sqs-returns:";

pub(super) async fn unreserve(job: &SqsJob) -> Result<Reservation> {
    if is_fifo(&job.url) {
        // The job must still be this worker's, or else its reservation lapsed, which is an attempt...
        if !job.sqs.hide(&job.url, &job.receipt, VISIBILITY).await? {
            return Ok(Reservation::Lost);
        }
        job.sqs.count_return(&job.message_id).await;
        return job.release(Duration::ZERO).await;
    }

    // A spawned swap finishes if this future is dropped, so it can't send the copy and keep the message...
    let (sqs, url, receipt) = (Arc::clone(&job.sqs), job.url.clone(), job.receipt.clone());
    let copy = copy(&job.reserved);
    crate::task::spawn(async move { swap(&sqs, &url, &receipt, copy).await }).await?
}

impl Sqs {
    /// Count a receive of a FIFO queue's message that wasn't an attempt. This comes before the message is
    /// visible again, so the next worker to receive it knows.
    pub(crate) async fn count_return(&self, message_id: &str) {
        let key = format!("{RETURNS_PREFIX}{message_id}");
        let counted = async { self.cache()?.increment_or_add(&key, 1, OVERFLOW_TTL).await };
        if let Err(error) = counted.await {
            cache_failed(&error);
        }
    }

    /// How many of the times that a message was received were attempts at its job.
    pub(crate) async fn attempts(&self, url: &str, message_id: &str, received: u32) -> u32 {
        // Only a FIFO queue's message can come back, and not on its first receive...
        if received < 2 || !is_fifo(url) {
            return received;
        }
        let key = format!("{RETURNS_PREFIX}{message_id}");
        let returns = async { self.cache()?.get::<u32>(&key).await };
        match returns.await {
            Ok(returns) => received.saturating_sub(returns.unwrap_or_default()),
            Err(error) => {
                cache_failed(&error);
                received
            }
        }
    }
}

fn cache_failed(error: &crate::Error) {
    crate::foundation::telemetry::logging(error, || {
        tracing::warn!(
            target: "laravel::queue",
            %error,
            "The cache couldn't tell how often a job went back to its queue without an attempt, so those count as attempts"
        );
    });
}

/// The job as it was before this attempt.
pub(crate) fn copy(reserved: &Reserved) -> Envelope {
    let (mut envelope, _) = Envelope::grouped(reserved.payload.clone());
    if let Some(key) = &reserved.cache_key {
        envelope.payload.clone_from(key);
        envelope.cached = true;
    }
    envelope.attempts = reserved.attempts.saturating_sub(1);

    envelope
}

async fn swap(sqs: &Sqs, url: &str, receipt: &str, copy: Envelope) -> Result<Reservation> {
    // The job must still be this worker's, and its message must stay hidden while the copy goes out...
    if !sqs.hide(url, receipt, VISIBILITY).await? {
        return Ok(Reservation::Lost);
    }

    if let Err(error) = send_now(sqs, url, copy).await {
        // With no copy to replace it, the message goes back itself, at the latest when its reservation lapses...
        let _ = sqs.hide(url, receipt, 0).await;
        return Err(error);
    }

    match sqs.delete(url, receipt).await {
        Ok(true) => Ok(Reservation::Held),
        Ok(false) => {
            tracing::warn!(
                target: "laravel::queue",
                "A job's reservation lapsed as it went back to its queue in a new message, so the job may run twice"
            );
            Ok(Reservation::Lost)
        }
        Err(error) => {
            crate::foundation::telemetry::logging(&error, || {
                tracing::warn!(
                    target: "laravel::queue",
                    %error,
                    "A job went back to its queue in a new message, but its old message couldn't be deleted, so the job may run twice"
                );
            });
            Ok(Reservation::Held)
        }
    }
}

pub(crate) async fn send_now(sqs: &Sqs, url: &str, envelope: Envelope) -> Result<()> {
    let mut message = sqs.message(url, envelope, Duration::ZERO, None).await?;
    // The queue's own delay already applied when the job was dispatched...
    message.delay_seconds = Some(0);

    sqs.send_batches(url, vec![message]).await
}

#[cfg(test)]
mod tests {
    use std::sync::Mutex;
    use std::time::Instant;

    use axum::Json;
    use axum::http::{HeaderMap, StatusCode};
    use serde_json::{Value, json};

    use super::super::Opened;
    use super::*;
    use crate::config::queue::SqsQueue;

    type Calls = Arc<Mutex<Vec<(String, Value)>>>;

    /// An SQS that answers every call but `refused`, which fails with `code`, and the calls it gets.
    async fn sqs(refused: &'static str, code: &'static str) -> (Arc<Sqs>, String, Calls) {
        let calls = Calls::default();
        let seen = Arc::clone(&calls);
        let answer = async move |headers: HeaderMap, asked: String| {
            let target = headers["x-amz-target"].to_str().unwrap();
            let call = target.trim_start_matches("AmazonSQS.").to_owned();
            let refuse = call == refused;
            seen.lock().unwrap().push((call, serde_json::from_str(&asked).unwrap()));
            if refuse {
                (StatusCode::BAD_REQUEST, Json(json!({ "__type": code })))
            } else {
                (StatusCode::OK, Json(json!({})))
            }
        };
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!("http://{}", listener.local_addr().unwrap());
        let router = axum::Router::new().fallback(answer);
        tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });

        crate::tls::install_crypto_provider();
        let config = SqsQueue::new()
            .region("us-east-1")
            .credentials("k", "s")
            .endpoint(&endpoint);
        (
            Arc::new(Sqs::connect(&config).await),
            format!("{endpoint}/1/jobs"),
            calls,
        )
    }

    fn reserved(attempts: u32) -> Reserved {
        Reserved {
            payload: r#"{"job":"app::Job","group":"tenant"}"#.into(),
            cache_key: None,
            attempts,
            received: Instant::now(),
        }
    }

    #[tokio::test]
    async fn the_message_goes_away_only_once_its_copy_is_sent() {
        let hide = &*format!("ChangeMessageVisibility {VISIBILITY}");
        let (show, send, delete) = ("ChangeMessageVisibility 0", "SendMessageBatch", "DeleteMessage");
        for (refused, code, returned, expected) in [
            ("", "", Some(Reservation::Held), &[hide, send, delete][..]),
            (
                "ChangeMessageVisibility",
                "ReceiptHandleIsInvalid",
                Some(Reservation::Lost),
                &[hide],
            ),
            ("SendMessageBatch", "AccessDenied", None, &[hide, send, show]),
            // Another worker has the message, though the copy is out...
            (
                "DeleteMessage",
                "ReceiptHandleIsInvalid",
                Some(Reservation::Lost),
                &[hide, send, delete],
            ),
            // The copy is out, so the job did go back...
            (
                "DeleteMessage",
                "AccessDenied",
                Some(Reservation::Held),
                &[hide, send, delete],
            ),
        ] {
            let (sqs, url, calls) = sqs(refused, code).await;

            let swapped = swap(&sqs, &url, "receipt", copy(&reserved(3))).await;

            let made: Vec<String> = calls
                .lock()
                .unwrap()
                .iter()
                .map(|(call, asked)| match asked.get("VisibilityTimeout") {
                    Some(seconds) => format!("{call} {seconds}"),
                    None => call.clone(),
                })
                .collect();
            assert_eq!(made, expected, "when SQS refuses `{refused}`");
            assert_eq!(swapped.ok(), returned, "when SQS refuses `{refused}`");
        }
    }

    #[tokio::test]
    async fn a_job_that_went_back_is_due_at_once_on_the_attempt_it_was_on() {
        let (sqs, url, calls) = sqs("", "").await;

        swap(&sqs, &url, "receipt", copy(&reserved(3))).await.unwrap();

        let sent = calls.lock().unwrap()[1].1["Entries"][0].clone();
        assert_eq!(
            (&sent["DelaySeconds"], &sent["MessageGroupId"]),
            (&json!(0), &json!("tenant"))
        );
        let body = sent["MessageBody"].as_str().unwrap().to_owned();
        let Opened::Due(received) = sqs.open(body, 1).await.unwrap() else {
            panic!("the job is due");
        };
        assert_eq!((received.payload, received.attempts), (reserved(3).payload, 3));
    }

    #[test]
    fn a_large_payload_goes_back_under_the_cache_key_it_came_with() {
        let large = Reserved {
            cache_key: Some("laravel:sqs-payloads:1".into()),
            ..reserved(1)
        };

        assert_eq!(
            serde_json::to_string(&copy(&large)).unwrap(),
            r#"{"payload":"laravel:sqs-payloads:1","cached":true,"group":"tenant"}"#
        );
    }
}
