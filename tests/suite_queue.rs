//! Queue, events, mail, notifications, workflows, scheduling, tasks, and process integration tests.

mod support;

#[cfg(not(target_arch = "wasm32"))]
mod event_fakes;
#[cfg(feature = "database-sqlite")]
mod event_transactions;
mod events;
#[cfg(not(target_arch = "wasm32"))]
mod mail;
mod notifications;
mod processes;
mod queue;
#[cfg(feature = "database-sqlite")]
mod queue_batches;
mod queue_callbacks;
mod queue_chains;
mod queue_debounce;
mod queue_drivers;
mod queue_listeners;
mod queue_middleware;
#[cfg(feature = "database-sqlite")]
mod queue_models;
#[cfg(feature = "redis")]
mod queue_redis;
#[cfg(feature = "database")]
mod queue_worker;
mod schedule;
mod slack;
mod sms;
mod tasks;
mod workflows;
