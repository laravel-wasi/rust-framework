//! The behaviour every target's `laravel_rt` must share. It runs under Tokio on native, under
//! Wasmtime on `wasm32-wasip2`, and inside workerd on `wasm32-unknown-unknown`.

use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

type Case = fn() -> Pin<Box<dyn Future<Output = Result<(), String>>>>;

/// JavaScript timers and clocks round to the millisecond, so a wait may measure slightly short.
const SLACK: Duration = Duration::from_millis(3);

fn ms(millis: u64) -> Duration {
    Duration::from_millis(millis)
}

fn check(condition: bool, message: impl FnOnce() -> String) -> Result<(), String> {
    if condition { Ok(()) } else { Err(message()) }
}

async fn sleeping_advances_the_clock() -> Result<(), String> {
    let start = laravel_rt::now();
    laravel_rt::sleep(ms(30)).await;
    let elapsed = start.elapsed();
    check(elapsed + SLACK >= ms(30), || format!("slept {elapsed:?}"))?;
    check(laravel_rt::now() >= start, || "the clock went backwards".into())
}

async fn instants_add_and_subtract() -> Result<(), String> {
    let start = laravel_rt::now();
    let later = start + ms(250);
    check(later - start == ms(250), || "addition".into())?;
    check(later - ms(250) == start, || "subtraction".into())?;
    check(start.duration_since(later) == Duration::ZERO, || "saturation".into())?;
    check(start.checked_duration_since(later).is_none(), || "checked".into())
}

async fn a_spawned_task_returns_its_output() -> Result<(), String> {
    let handle = laravel_rt::spawn(async {
        laravel_rt::sleep(ms(5)).await;
        21 * 2
    });
    check(handle.await.ok() == Some(42), || "wrong output".into())
}

async fn spawned_tasks_run_concurrently() -> Result<(), String> {
    let order = Arc::new(Mutex::new(Vec::new()));
    let task = |name: &'static str, wait: u64| {
        let order = Arc::clone(&order);
        laravel_rt::spawn(async move {
            laravel_rt::sleep(ms(wait)).await;
            order.lock().unwrap().push(name);
        })
    };
    let start = laravel_rt::now();
    let (slow, fast) = (task("slow", 40), task("fast", 5));
    slow.await.map_err(|error| error.to_string())?;
    fast.await.map_err(|error| error.to_string())?;
    let elapsed = start.elapsed();
    check(*order.lock().unwrap() == ["fast", "slow"], || {
        "ran in spawn order".into()
    })?;
    check(elapsed < ms(200), || format!("took {elapsed:?}"))
}

async fn a_detached_task_keeps_running() -> Result<(), String> {
    let ran = Arc::new(AtomicBool::new(false));
    let flag = Arc::clone(&ran);
    drop(laravel_rt::spawn(async move {
        laravel_rt::sleep(ms(5)).await;
        flag.store(true, Ordering::SeqCst);
    }));
    laravel_rt::sleep(ms(40)).await;
    check(ran.load(Ordering::SeqCst), || "the task never ran".into())
}

async fn an_aborted_task_is_cancelled() -> Result<(), String> {
    let ran = Arc::new(AtomicBool::new(false));
    let flag = Arc::clone(&ran);
    let handle = laravel_rt::spawn(async move {
        laravel_rt::sleep(ms(30)).await;
        flag.store(true, Ordering::SeqCst);
    });
    handle.abort();
    let error = handle.await.expect_err("an aborted task has no output");
    check(error.is_cancelled() && !error.is_panic(), || error.to_string())?;
    laravel_rt::sleep(ms(60)).await;
    check(!ran.load(Ordering::SeqCst), || "the task ran anyway".into())
}

async fn the_wall_clock_is_past_the_epoch() -> Result<(), String> {
    let since_epoch = laravel_rt::system_time()
        .duration_since(std::time::UNIX_EPOCH)
        .map_err(|error| error.to_string())?;
    // 2026-01-01, well before any run of this suite.
    check(since_epoch > Duration::from_secs(1_767_225_600), || {
        format!("only {since_epoch:?} since the epoch")
    })
}

async fn aborting_a_finished_task_keeps_its_output() -> Result<(), String> {
    let handle = laravel_rt::spawn(async { 7 });
    laravel_rt::sleep(ms(20)).await;
    handle.abort();
    check(handle.await.ok() == Some(7), || "the output was lost".into())
}

async fn an_endless_timeout_still_passes_a_future() -> Result<(), String> {
    let output = laravel_rt::timeout(Duration::MAX, laravel_rt::sleep(ms(10))).await;
    check(output.is_ok(), || "timed out".into())
}

async fn a_handle_knows_when_its_task_finished() -> Result<(), String> {
    let handle = laravel_rt::spawn(laravel_rt::sleep(ms(20)));
    check(!handle.is_finished(), || "finished before it could run".into())?;
    laravel_rt::sleep(ms(60)).await;
    check(handle.is_finished(), || "still running".into())?;
    handle.await.map_err(|error| error.to_string())
}

async fn blocking_work_returns_its_output() -> Result<(), String> {
    let handle = laravel_rt::spawn_blocking(|| (1..=10).sum::<u32>());
    check(handle.await.ok() == Some(55), || "wrong output".into())
}

async fn yielding_lets_other_tasks_run() -> Result<(), String> {
    let ran = Arc::new(AtomicBool::new(false));
    let flag = Arc::clone(&ran);
    let handle = laravel_rt::spawn(async move { flag.store(true, Ordering::SeqCst) });
    for _ in 0..1_000 {
        if ran.load(Ordering::SeqCst) {
            break;
        }
        laravel_rt::yield_now().await;
    }
    check(ran.load(Ordering::SeqCst), || "the task never ran".into())?;
    handle.await.map_err(|error| error.to_string())
}

async fn a_timeout_passes_a_fast_future_and_stops_a_slow_one() -> Result<(), String> {
    check(laravel_rt::timeout(ms(200), async { 7 }).await == Ok(7), || {
        "fast".into()
    })?;

    let start = laravel_rt::now();
    let slow = laravel_rt::timeout(ms(20), laravel_rt::sleep(ms(5_000))).await;
    let elapsed = start.elapsed();
    check(slow == Err(laravel_rt::Elapsed), || "slow".into())?;
    check(elapsed + SLACK >= ms(20) && elapsed < ms(1_000), || {
        format!("took {elapsed:?}")
    })
}

async fn a_deadline_passes_a_fast_future_and_stops_a_slow_one() -> Result<(), String> {
    let deadline = laravel_rt::now() + ms(20);
    check(laravel_rt::timeout_at(deadline, async { 7 }).await == Ok(7), || {
        "fast".into()
    })?;
    let slow = laravel_rt::timeout_at(deadline, laravel_rt::sleep(ms(5_000))).await;
    check(slow == Err(laravel_rt::Elapsed), || "slow".into())?;
    check(laravel_rt::now() + SLACK >= deadline, || "stopped early".into())
}

async fn sleeping_until_a_past_instant_returns_at_once() -> Result<(), String> {
    let start = laravel_rt::now();
    laravel_rt::sleep_until(start).await;
    laravel_rt::sleep_until(start + ms(20)).await;
    let elapsed = start.elapsed();
    check(elapsed + SLACK >= ms(20) && elapsed < ms(1_000), || {
        format!("took {elapsed:?}")
    })
}

async fn an_interval_ticks_at_once_and_then_every_period() -> Result<(), String> {
    let start = laravel_rt::now();
    let mut interval = laravel_rt::interval(ms(20));
    check(interval.period() == ms(20), || "period".into())?;

    let first = interval.tick().await;
    check(start.elapsed() < ms(15), || "the first tick waited".into())?;
    let second = interval.tick().await;
    let third = interval.tick().await;
    check(second - first == ms(20) && third - second == ms(20), || {
        format!("ticks {:?} and {:?} apart", second - first, third - second)
    })?;
    let elapsed = start.elapsed();
    check(elapsed + SLACK >= ms(40), || format!("three ticks took {elapsed:?}"))
}

async fn an_interval_can_start_later_and_be_reset() -> Result<(), String> {
    let start = laravel_rt::now() + ms(20);
    let mut interval = laravel_rt::interval_at(start, ms(1_000));
    let first = interval.tick().await;
    check(first == start, || "the first tick is not the start".into())?;
    check(laravel_rt::now() + SLACK >= start, || "ticked before the start".into())?;

    let mut interval = laravel_rt::interval(ms(30));
    interval.tick().await;
    laravel_rt::sleep(ms(20)).await;
    interval.reset();
    let reset_at = laravel_rt::now();
    interval.tick().await;
    let elapsed = reset_at.elapsed();
    check(elapsed + SLACK >= ms(30), || {
        format!("ticked {elapsed:?} after the reset")
    })
}

const CASES: &[(&str, Case)] = &[
    (
        "sleeping_advances_the_clock",
        || Box::pin(sleeping_advances_the_clock()),
    ),
    ("instants_add_and_subtract", || Box::pin(instants_add_and_subtract())),
    ("a_spawned_task_returns_its_output", || {
        Box::pin(a_spawned_task_returns_its_output())
    }),
    ("spawned_tasks_run_concurrently", || {
        Box::pin(spawned_tasks_run_concurrently())
    }),
    ("a_detached_task_keeps_running", || {
        Box::pin(a_detached_task_keeps_running())
    }),
    ("an_aborted_task_is_cancelled", || {
        Box::pin(an_aborted_task_is_cancelled())
    }),
    ("the_wall_clock_is_past_the_epoch", || {
        Box::pin(the_wall_clock_is_past_the_epoch())
    }),
    ("aborting_a_finished_task_keeps_its_output", || {
        Box::pin(aborting_a_finished_task_keeps_its_output())
    }),
    ("an_endless_timeout_still_passes_a_future", || {
        Box::pin(an_endless_timeout_still_passes_a_future())
    }),
    ("a_handle_knows_when_its_task_finished", || {
        Box::pin(a_handle_knows_when_its_task_finished())
    }),
    ("blocking_work_returns_its_output", || {
        Box::pin(blocking_work_returns_its_output())
    }),
    ("yielding_lets_other_tasks_run", || {
        Box::pin(yielding_lets_other_tasks_run())
    }),
    ("a_timeout_passes_a_fast_future_and_stops_a_slow_one", || {
        Box::pin(a_timeout_passes_a_fast_future_and_stops_a_slow_one())
    }),
    ("a_deadline_passes_a_fast_future_and_stops_a_slow_one", || {
        Box::pin(a_deadline_passes_a_fast_future_and_stops_a_slow_one())
    }),
    ("sleeping_until_a_past_instant_returns_at_once", || {
        Box::pin(sleeping_until_a_past_instant_returns_at_once())
    }),
    ("an_interval_ticks_at_once_and_then_every_period", || {
        Box::pin(an_interval_ticks_at_once_and_then_every_period())
    }),
    ("an_interval_can_start_later_and_be_reset", || {
        Box::pin(an_interval_can_start_later_and_be_reset())
    }),
];

/// Runs every case and returns one `ok <name>` or `FAILED <name>: <why>` line for each.
pub async fn run() -> (bool, String) {
    let mut passed = true;
    let mut report = Vec::new();
    for (name, case) in CASES {
        match case().await {
            Ok(()) => report.push(format!("ok {name}\n")),
            Err(why) => {
                passed = false;
                report.push(format!("FAILED {name}: {why}\n"));
            }
        }
    }
    (passed, report.concat())
}
