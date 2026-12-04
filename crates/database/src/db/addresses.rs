//! A PostgreSQL host name resolved by the guest on WASI. SQLx resolves names through Tokio's blocking
//! pool, and WASI has no threads to start one on, so the name is resolved here: the pool connects to
//! its first address, and moves to the next when one refuses, within its acquire timeout. The name is
//! kept for TLS. Elsewhere SQLx resolves names itself and none of this does anything.

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use sqlx::Pool;

use super::backend::Backend;
use crate::error::Result;

type Options<DB> = <<DB as sqlx::Database>::Connection as sqlx::Connection>::Options;

/// PostgreSQL `options` at its host's first address.
#[cfg(feature = "database-postgres")]
#[cfg_attr(
    not(target_os = "wasi"),
    expect(clippy::unnecessary_wraps, reason = "only WASI resolves, and can fail")
)]
pub(super) fn resolved(options: sqlx::postgres::PgConnectOptions) -> Result<sqlx::postgres::PgConnectOptions> {
    #[cfg(target_os = "wasi")]
    return Ok(wasi::resolve(&options)?.map_or(options, |mut all| all.swap_remove(0)));
    #[cfg(not(target_os = "wasi"))]
    Ok(options)
}

/// `options`, which [`resolved`] pointed at its host's first address, at each of the host's addresses,
/// when it has more than one. Empty otherwise.
#[cfg_attr(
    not(all(feature = "database-postgres", target_os = "wasi")),
    expect(clippy::unnecessary_wraps, reason = "only WASI resolves, and can fail")
)]
pub(super) fn alternatives<DB: Backend>(options: &Options<DB>) -> Result<Arc<[Options<DB>]>> {
    #[cfg(all(feature = "database-postgres", target_os = "wasi"))]
    if let Some(postgres) = (options as &dyn std::any::Any).downcast_ref::<sqlx::postgres::PgConnectOptions>()
        && let Some(all) = wasi::alternatives(postgres)?
    {
        return Ok(all
            .into_iter()
            .filter_map(|options| {
                let options: Box<dyn std::any::Any> = Box::new(options);
                options.downcast::<Options<DB>>().ok().map(|options| *options)
            })
            .collect());
    }
    let _ = options;
    Ok(Arc::new([]))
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

    /// `options`, which [`resolve`] pointed at its host's first address, at each of them when there are
    /// several. A `hostaddr` that isn't the name's first address was set by the application, and stays.
    pub(super) fn alternatives(options: &PgConnectOptions) -> Result<Option<Vec<PgConnectOptions>>> {
        let Some(current) = hostaddr(options) else {
            return Ok(None);
        };
        Ok(ips(options)?
            .filter(|ips| ips.len() > 1 && ips[0] == current)
            .map(|ips| ips.into_iter().map(|ip| options.clone().hostaddr(ip)).collect()))
    }
}
