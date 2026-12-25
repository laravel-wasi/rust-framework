//! The slots of a worker, of which it has as many as it runs jobs at the same time.
//!
//! A job that has to wait for another worker gives its slot up meanwhile, so that it doesn't keep the worker
//! from other jobs. It goes back to its queue when the worker leaves before that's over.

use std::sync::Arc;

use tokio::sync::{OwnedSemaphorePermit, Semaphore, watch};

use crate::queue::driver::stopped;

pub(crate) struct Slots {
    free: Arc<Semaphore>,
    leaving: watch::Sender<bool>,
}

impl Slots {
    pub(crate) fn new(count: u16) -> Self {
        Self {
            free: Arc::new(Semaphore::new(usize::from(count))),
            leaving: watch::Sender::new(false),
        }
    }

    /// Wait for a free slot. Dropping the slot frees it.
    pub(crate) async fn next(&self) -> Slot {
        Slot {
            permit: Arc::clone(&self.free).acquire_owned().await.ok(),
            free: Arc::clone(&self.free),
            leaving: self.leaving.subscribe(),
        }
    }

    /// Have the jobs that wait go back to their queue.
    pub(crate) fn leave(&self) {
        self.leaving.send_replace(true);
    }
}

pub(crate) struct Slot {
    permit: Option<OwnedSemaphorePermit>,
    free: Arc<Semaphore>,
    leaving: watch::Receiver<bool>,
}

impl Slot {
    /// Give the slot up during `waiting`, and return whether there's one again after it. There isn't when the
    /// worker leaves first.
    pub(crate) async fn give_up_during(&mut self, waiting: impl Future) -> bool {
        self.permit = None;
        let again = async {
            waiting.await;
            Arc::clone(&self.free).acquire_owned().await.ok()
        };
        self.permit = tokio::select! {
            biased;
            permit = again => permit,
            () = stopped(&mut self.leaving) => None,
        };

        self.permit.is_some()
    }
}
