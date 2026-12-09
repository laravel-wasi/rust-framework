//! The process's TLS crypto provider.

pub fn install_crypto_provider() {
    // Cloudflare Workers has no TLS stack of its own: its outbound connections go through `fetch`.
    #[cfg(not(all(target_arch = "wasm32", not(target_os = "wasi"))))]
    // Reqwest is built without a provider of its own, which would compile aws-lc's C sources on every cold build...
    // Building any reqwest client without one panics, even for plain HTTP...
    if rustls::crypto::CryptoProvider::get_default().is_none() {
        let _ = rustls::crypto::ring::default_provider().install_default();
    }
}
