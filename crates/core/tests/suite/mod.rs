//! Discovery cases every target runs: the native and Wasmtime test binaries, the `wasi:http`
//! component under `wasmtime serve` and Spin, and the Worker in workerd.
//!
//! The framework finds commands, jobs, seeders, config sections and more with `inventory`: each is
//! a static that the module declaring it submits, and that the framework collects at run time. The
//! order in which `inventory` yields them differs per target, so every case compares sorted names.

use std::fmt::Write;

use laravel::config::{__Registration as Section, Config, Env};
use laravel::foundation::telemetry::Summarizer;

/// A registration shaped like the ones in the crates that don't build for WebAssembly yet
/// (`console`, `queue`): a static submitted from the module that declares it.
pub struct Registered {
    pub kind: &'static str,
    pub name: &'static str,
}

inventory::collect!(Registered);

const CRATE: &str = "discovery-suite";

fn configure(_: &mut Config, _: &Env) {}

mod commands {
    inventory::submit!(super::Registered {
        kind: "command",
        name: "inspire"
    });
    inventory::submit!(super::Section {
        crate_name: super::CRATE,
        name: || "Commands",
        configure: super::configure,
    });
}

mod migrations {
    inventory::submit!(super::Registered {
        kind: "migration",
        name: "create_users_table"
    });
}

mod jobs {
    inventory::submit!(super::Registered {
        kind: "job",
        name: "send_welcome_email"
    });
    inventory::submit!(super::Section {
        crate_name: super::CRATE,
        name: || "Jobs",
        configure: super::configure,
    });
}

fn registered() -> Vec<(&'static str, &'static str)> {
    let mut found: Vec<_> = inventory::iter::<Registered>
        .into_iter()
        .map(|registered| (registered.kind, registered.name))
        .collect();
    found.sort_unstable();
    found
}

fn sections(crate_name: &str) -> Vec<&'static str> {
    let mut found: Vec<_> = inventory::iter::<Section>
        .into_iter()
        .filter(|section| section.crate_name == crate_name)
        .map(|section| (section.name)())
        .collect();
    found.sort_unstable();
    found
}

fn a_command_a_migration_and_a_job_are_each_found_once() -> Result<(), String> {
    let expected = [
        ("command", "inspire"),
        ("job", "send_welcome_email"),
        ("migration", "create_users_table"),
    ];
    let found = registered();
    (found == expected)
        .then_some(())
        .ok_or_else(|| format!("found {found:?}"))
}

fn a_second_pass_finds_the_same_registrations() -> Result<(), String> {
    let (first, second) = (registered(), registered());
    (first == second)
        .then_some(())
        .ok_or_else(|| format!("{first:?} then {second:?}"))
}

fn the_frameworks_own_registry_collects_from_several_modules() -> Result<(), String> {
    let found = sections(CRATE);
    (found == ["Commands", "Jobs"])
        .then_some(())
        .ok_or_else(|| format!("found {found:?}"))
}

fn a_registry_keeps_each_crates_registrations_apart() -> Result<(), String> {
    let found = sections("another-crate");
    found.is_empty().then_some(()).ok_or_else(|| format!("found {found:?}"))
}

fn a_registration_inside_the_framework_is_found_from_outside_it() -> Result<(), String> {
    let error = serde_json::from_str::<u8>("not json").expect_err("`not json` parsed");
    let summary = inventory::iter::<Summarizer>
        .into_iter()
        .find_map(|summarizer| (summarizer.0)(&error))
        .ok_or("no summarizer knows a JSON error")?;
    (summary.error_type == "json")
        .then_some(())
        .ok_or_else(|| format!("summarized as `{}`", summary.error_type))
}

type Case = fn() -> Result<(), String>;

/// Runs every case and returns whether all passed, with one line per case.
pub fn run() -> (bool, String) {
    let cases: [(&str, Case); 5] = [
        (
            "a_command_a_migration_and_a_job_are_each_found_once",
            a_command_a_migration_and_a_job_are_each_found_once,
        ),
        (
            "a_second_pass_finds_the_same_registrations",
            a_second_pass_finds_the_same_registrations,
        ),
        (
            "the_frameworks_own_registry_collects_from_several_modules",
            the_frameworks_own_registry_collects_from_several_modules,
        ),
        (
            "a_registry_keeps_each_crates_registrations_apart",
            a_registry_keeps_each_crates_registrations_apart,
        ),
        (
            "a_registration_inside_the_framework_is_found_from_outside_it",
            a_registration_inside_the_framework_is_found_from_outside_it,
        ),
    ];

    let mut passed = true;
    let mut report = String::new();
    for (name, case) in cases {
        match case() {
            Ok(()) => _ = writeln!(report, "ok {name}"),
            Err(message) => {
                passed = false;
                _ = writeln!(report, "FAIL {name}: {message}");
            }
        }
    }
    (passed, report)
}
