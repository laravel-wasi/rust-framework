//! A Worker whose only route runs the shared suites and reports them as plain text: `200` when
//! every case passes, `500` otherwise. The suites are `laravel_rt`'s and core's discovery cases.

use worker::{Context, Env, Request, Response, Result, event};

#[path = "../../../../core/tests/suite/mod.rs"]
mod discovery;
#[path = "../../suite/mod.rs"]
mod suite;

#[event(fetch)]
async fn fetch(_request: Request, _env: Env, _context: Context) -> Result<Response> {
    console_error_panic_hook::set_once();
    let (runtime_passed, runtime_report) = suite::run().await;
    let (discovery_passed, discovery_report) = discovery::run();
    let passed = runtime_passed && discovery_passed;
    Ok(Response::ok(format!("{runtime_report}{discovery_report}"))?.with_status(if passed { 200 } else { 500 }))
}
