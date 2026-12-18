//! The process's TLS crypto provider.

pub fn install_crypto_provider() {
    // Cloudflare Workers has no TLS stack of its own: its outbound connections go through `fetch`.
    // Natively, aws-lc-rs prefers hybrid post-quantum key exchange (X25519MLKEM768) and falls back
    // to X25519. On WASI, aws-lc-sys traps with out-of-bounds memory access during classical ECDHE
    // (`EVP_parse_public_key` / `ERR_put_error`) in release builds, so WASI uses `ring`.
    #[cfg(not(target_arch = "wasm32"))]
    if rustls::crypto::CryptoProvider::get_default().is_none() {
        let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
    }
    #[cfg(all(target_arch = "wasm32", target_os = "wasi"))]
    #[expect(
        deprecated,
        reason = "aws-lc-sys traps with OOB memory access during classical ECDHE in wasm32-wasip2 release builds"
    )]
    if rustls::crypto::CryptoProvider::get_default().is_none() {
        let _ = rustls::crypto::ring::default_provider().install_default();
    }
}

#[cfg(all(test, not(target_arch = "wasm32")))]
mod tests {
    #[test]
    fn the_installed_provider_prefers_post_quantum_key_exchange() {
        super::install_crypto_provider();

        let provider = rustls::crypto::CryptoProvider::get_default().expect("a provider is installed");

        assert_eq!(provider.kx_groups[0].name(), rustls::NamedGroup::X25519MLKEM768);
    }
}
