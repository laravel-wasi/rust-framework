//! reqwest's resolver for WASI.

/// Resolves a name on the calling task. reqwest's default resolver blocks a thread from Tokio's
/// blocking pool, and WASI has no threads to start one on.
pub(super) struct InlineResolver;

impl reqwest::dns::Resolve for InlineResolver {
    fn resolve(&self, name: reqwest::dns::Name) -> reqwest::dns::Resolving {
        use std::net::ToSocketAddrs;

        let addresses = (name.as_str(), 0)
            .to_socket_addrs()
            .map(|addresses| Box::new(addresses) as reqwest::dns::Addrs)
            .map_err(Into::into);
        Box::pin(std::future::ready(addresses))
    }
}
