#![cfg_attr(
    not(any(
        feature = "database-sqlite",
        feature = "database-postgres",
        feature = "database-mysql"
    )),
    allow(dead_code)
)]

//! A PostgreSQL host name resolved by the guest on WASI. SQLx resolves names through Tokio's blocking
//! pool, and WASI has no threads to start one on, so the name is resolved here: the pool connects to
//! its first address, and moves to the next when one refuses, within its acquire timeout. The name is
//! kept for TLS. Elsewhere SQLx resolves names itself and none of this does anything.

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use sqlx::Pool;

use super::backend::Backend;
use crate::error::Result;

type Options<DB> = <<DB as sqlx::Database>::Connection as sqlx::Connection>::Options;

/// A pool's options, and the same options at each of its host's addresses.
type Pooled<DB> = (Options<DB>, Arc<[Options<DB>]>);

/// PostgreSQL `options` at its host's first address.
#[cfg(feature = "database-postgres")]
#[cfg_attr(
    not(target_os = "wasi"),
    expect(clippy::unnecessary_wraps, reason = "only WASI resolves, and can fail")
)]
pub(super) fn resolved(options: sqlx::postgres::PgConnectOptions) -> Result<sqlx::postgres::PgConnectOptions> {
    #[cfg(target_os = "wasi")]
    return Ok(wasi::resolve(&options)?.map_or(options, |all| {
        let first = all[0].clone();
        wasi::RESOLVED.set(Some(all));
        first
    }));
    #[cfg(not(target_os = "wasi"))]
    Ok(options)
}

/// The options `options` builds, and, when they name a host with several addresses, the options at
/// each of them, all from the one lookup that picked the first. Options that already had a
/// `hostaddr`, or an address or socket, have no others.
pub(super) fn pooled<DB: Backend>(options: impl FnOnce() -> Result<Options<DB>>) -> Result<Pooled<DB>> {
    #[cfg(all(feature = "database-postgres", target_os = "wasi"))]
    {
        wasi::RESOLVED.set(None);
        let options = options()?;
        let all = wasi::RESOLVED.take().filter(|all| all.len() > 1).unwrap_or_default();
        let all = all
            .into_iter()
            .filter_map(|options| {
                let options: Box<dyn std::any::Any> = Box::new(options);
                options.downcast::<Options<DB>>().ok().map(|options| *options)
            })
            .collect();
        Ok((options, all))
    }
    #[cfg(not(all(feature = "database-postgres", target_os = "wasi")))]
    Ok((options()?, Arc::new([])))
}

/// How long a connecting pool waits before probing its address itself, to see a refusal that
/// `SQLx` would retry until the acquire timeout. A pool with other addresses, and no connection yet,
/// probes at once, so a short timeout still reaches the next address.
pub(super) fn probe_delay<DB: Backend>(addresses: &[Options<DB>], pool: &Pool<DB>, otherwise: Duration) -> Duration {
    if addresses.is_empty() || pool.size() > 0 {
        otherwise
    } else {
        Duration::ZERO
    }
}

/// One acquire's walk through a host's addresses.
pub(super) struct Attempt {
    /// The address the pool was connecting to.
    at: usize,
    tried: usize,
}

impl Attempt {
    pub(super) fn new(address: &AtomicUsize) -> Self {
        Self {
            at: address.load(Ordering::Acquire),
            tried: 0,
        }
    }
}

/// Points `pool` at the address after the one that refused `attempt`'s connection, unless `attempt`
/// has tried them all. Another acquire may have moved it already, and then this one tries that
/// address. Otherwise a pool with a connection has an address that works, and stays on it.
pub(super) fn next<DB: Backend>(
    pool: &Pool<DB>,
    addresses: &[Options<DB>],
    address: &AtomicUsize,
    attempt: &mut Attempt,
) -> bool {
    if attempt.tried + 1 >= addresses.len() {
        return false;
    }
    let current = address.load(Ordering::Acquire);
    if current == attempt.at {
        if pool.size() > 0 {
            return false;
        }
        let next = (current + 1) % addresses.len();
        if address
            .compare_exchange(current, next, Ordering::AcqRel, Ordering::Acquire)
            .is_ok()
        {
            pool.set_connect_options(addresses[next].clone());
        }
    }
    attempt.tried += 1;
    attempt.at = address.load(Ordering::Acquire);
    true
}

#[cfg(all(feature = "database-postgres", target_os = "wasi"))]
mod wasi {
    use std::net::{IpAddr, ToSocketAddrs};

    use sqlx::ConnectOptions;
    use sqlx::postgres::PgConnectOptions;

    use crate::error::Result;

    std::thread_local! {
        /// The options at each address of the name [`super::resolved`] last looked up, for
        /// [`super::pooled`] to take.
        pub(super) static RESOLVED: std::cell::Cell<Option<Vec<PgConnectOptions>>> = const { std::cell::Cell::new(None) };
    }

    fn hostaddr(options: &PgConnectOptions) -> Option<IpAddr> {
        options
            .to_url_lossy()
            .query_pairs()
            .find(|(key, _)| key == "hostaddr")
            .and_then(|(_, value)| value.parse().ok())
    }

    /// The addresses of `options`' host, or `None` for a socket or an address.
    fn ips(options: &PgConnectOptions) -> Result<Option<Vec<IpAddr>>> {
        let host = options.get_host();
        let literal = host
            .strip_prefix('[')
            .and_then(|host| host.strip_suffix(']'))
            .unwrap_or(host);
        if options.get_socket().is_some() || host.starts_with('/') || literal.parse::<IpAddr>().is_ok() {
            return Ok(None);
        }
        let mut ips: Vec<IpAddr> = Vec::new();
        for address in (host, options.get_port()).to_socket_addrs().into_iter().flatten() {
            if !ips.contains(&address.ip()) {
                ips.push(address.ip());
            }
        }
        if ips.is_empty() {
            return Err(crate::error::fail(format!(
                "the database host `{host}` couldn't be resolved"
            )));
        }
        Ok(Some(ips))
    }

    /// `options` at each address its host name resolves to, or `None` for a socket, an address or a
    /// `hostaddr` of its own.
    pub(super) fn resolve(options: &PgConnectOptions) -> Result<Option<Vec<PgConnectOptions>>> {
        if hostaddr(options).is_some() {
            return Ok(None);
        }
        Ok(ips(options)?.map(|ips| ips.into_iter().map(|ip| options.clone().hostaddr(ip)).collect()))
    }
}
