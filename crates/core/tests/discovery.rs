//! Registrations are discovered at run time, natively and on `wasm32-wasip2` under Wasmtime.

mod suite;

#[test]
fn registrations_are_discovered_at_run_time() {
    let (passed, report) = suite::run();
    assert!(passed, "\n{report}");
}
