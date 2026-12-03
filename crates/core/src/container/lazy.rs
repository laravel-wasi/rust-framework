//! Building a value once, for every caller that waits for it.

use std::future::Future;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError, Weak};

use futures_util::FutureExt;
use futures_util::future::{BoxFuture, Shared};
use tracing::Instrument;

use super::Container;
use super::services::wait_for_work;
use crate::context::Context;
use crate::error::Result;

/// A value built on first use, such as a singleton service or a driver created from config.
///
/// The build runs as a task of its own, which every caller awaits. A caller that stops waiting
/// doesn't cancel the build for the other callers. A build that no caller awaits still finishes
/// and releases what it holds, such as the application that its context keeps.
///
/// A build that fails leaves the value unbuilt, so the next caller builds again. If the runtime
/// cancels a build, the callers that await it fail, and the next caller after them builds again.
pub struct Lazy<T>(Arc<Mutex<State<T>>>);

impl<T> std::fmt::Debug for Lazy<T> {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.debug_struct("Lazy").finish_non_exhaustive()
    }
}

enum State<T> {
    Idle,
    Building(Shared<BoxFuture<'static, Result<T>>>),
    Built(T),
}

impl<T: Clone + Send + Sync + 'static> Lazy<T> {
    pub(crate) fn get(&self) -> Option<T> {
        match &*lock(&self.0) {
            State::Built(value) => Some(value.clone()),
            State::Idle | State::Building(_) => None,
        }
    }

    /// The value, built by the future `build` returns if no caller has started a build yet.
    /// `build` runs under a lock, so it only creates the future.
    pub(crate) async fn get_or_try_init<F>(&self, build: impl FnOnce() -> F) -> Result<T>
    where
        F: Future<Output = Result<T>> + Send + 'static,
    {
        let building = {
            let mut state = lock(&self.0);

            match &*state {
                State::Built(value) => return Ok(value.clone()),
                State::Building(building) => building.clone(),
                State::Idle => {
                    let task = crate::rt::spawn(publish(Arc::downgrade(&self.0), build()).in_current_span());
                    let lazy = Arc::downgrade(&self.0);
                    let building = async move {
                        task.await.unwrap_or_else(|cancelled| {
                            set(&lazy, State::Idle);
                            Err(cancelled.into())
                        })
                    }
                    .boxed()
                    .shared();
                    *state = State::Building(building.clone());

                    building
                }
            }
        };

        building.await
    }
}

impl<T> Clone for Lazy<T> {
    fn clone(&self) -> Self {
        Self(Arc::clone(&self.0))
    }
}

impl<T> Default for Lazy<T> {
    fn default() -> Self {
        Self(Arc::new(Mutex::new(State::Idle)))
    }
}

/// A driver that its factory creates on first use, such as a cache store, mailer, or queue
/// connection whose driver a package registered. A factory that fails runs again on the next use.
pub struct LazyDriver<D, T> {
    /// The driver in messages, such as ``cache store `redis` ``.
    what: String,
    definition: D,
    factory: Arc<dyn Fn(Container, D) -> BoxFuture<'static, Result<T>> + Send + Sync>,
    services: Container,
    driver: Lazy<T>,
}

impl<D, T> std::fmt::Debug for LazyDriver<D, T> {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.debug_struct("LazyDriver").finish_non_exhaustive()
    }
}

impl<D: Clone + Send + 'static, T: Clone + Send + Sync + 'static> LazyDriver<D, T> {
    pub fn new(
        what: String,
        definition: D,
        factory: Arc<dyn Fn(Container, D) -> BoxFuture<'static, Result<T>> + Send + Sync>,
        services: Container,
    ) -> Self {
        Self {
            what,
            definition,
            factory,
            services,
            driver: Lazy::default(),
        }
    }

    /// The driver, which the first call creates and later calls share.
    ///
    /// # Errors
    ///
    /// Fails when the factory fails, or when the caller is building a service the factory needs.
    /// The next call runs the factory again.
    pub async fn get(&self) -> Result<T> {
        if let Some(driver) = self.driver.get() {
            return Ok(driver);
        }

        // Only a caller that is itself building a service can be part of a cycle...
        // The build runs on the driver's own container, so a caller outside any context needn't wait for it...
        let work = format!("the {}", self.what);
        let _waiting = match Context::current() {
            Some(context) => wait_for_work(&context, &work)?,
            None => None,
        };
        self.driver
            .get_or_try_init(|| {
                let (factory, definition) = (Arc::clone(&self.factory), self.definition.clone());
                let create = self
                    .services
                    .build_work(&work, move |services| factory(services, definition));
                let failed = format!("failed to create {}", self.what);

                async move { create.await.map_err(|error| error.context(failed)) }
            })
            .await
    }
}

async fn publish<T: Clone>(lazy: Weak<Mutex<State<T>>>, build: impl Future<Output = Result<T>>) -> Result<T> {
    let built = build.await;
    set(
        &lazy,
        match &built {
            Ok(value) => State::Built(value.clone()),
            Err(_) => State::Idle,
        },
    );

    built
}

fn set<T>(lazy: &Weak<Mutex<State<T>>>, state: State<T>) {
    if let Some(lazy) = lazy.upgrade() {
        *lock(&lazy) = state;
    }
}

fn lock<T>(state: &Mutex<State<T>>) -> MutexGuard<'_, State<T>> {
    state.lock().unwrap_or_else(PoisonError::into_inner)
}
