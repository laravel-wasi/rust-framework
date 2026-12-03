//! Runs the shared suite under Tokio: natively, and on `wasm32-wasip2` under Wasmtime. The
//! Cloudflare Workers run is `tests/workerd`.

mod suite;

#[test]
fn the_runtime_shim_passes_the_shared_suite() {
    let (passed, report) = laravel_rt::block_on(suite::run());
    assert!(passed, "\n{report}");
}
