// Compile the real frontend into the integration test so only this harness
// can opt into the slower process-fixture deadlines.
// cfg(test) also enables frontend unit-test helpers. Without libtest,
// their test functions are stripped, leaving some helpers and imports unused.
#![cfg_attr(unix, allow(dead_code, unused_imports))]

#[cfg(unix)]
#[path = "../tests/fixtures/autocomplete_process.rs"]
mod autocomplete_process;
#[cfg(unix)]
#[path = "../tests/terminal.rs"]
mod terminal;

#[cfg(unix)]
fn terminal_host() {
    use std::os::fd::{AsRawFd, FromRawFd, OwnedFd};

    if std::env::var_os("PI_RS_TEST_TERMINAL_WORKER").is_none() {
        return;
    }
    let args = std::env::args_os().skip_while(|arg| arg != "--").skip(1);
    // SAFETY: the PTY launcher passes the original stdout on fd 3.
    let output = unsafe { OwnedFd::from_raw_fd(3) };
    // The launcher redirects stdout and passes the protocol output separately.
    assert_eq!(
        unsafe { libc::dup2(output.as_raw_fd(), libc::STDOUT_FILENO) },
        libc::STDOUT_FILENO
    );
    drop(output);
    let argv = std::iter::once("pi".into()).chain(args).collect();
    let profile = agent_dir_arg::resolve_existing_profile(&pi_rs_coding_agent::agent_dir())
        .map(Some)
        .map_err(|error| error.kind());
    std::process::exit(run_cli(None, argv, profile));
}

#[cfg(unix)]
fn terminal_autocomplete_process() {
    use std::os::fd::FromRawFd;

    let Ok(scenario) = std::env::var("PI_RS_TEST_AUTOCOMPLETE_SCENARIO") else {
        return;
    };
    // SAFETY: the fixture launcher gives this process its protocol pipe on fd 3.
    let output = unsafe { std::fs::File::from_raw_fd(3) };
    autocomplete_process::run(&scenario, output);
}

#[cfg(unix)]
#[path = "../tests/fixtures/native_libtest.rs"]
mod native_libtest;

#[cfg(unix)]
mod terminal_exit_order;
#[cfg(unix)]
mod terminal_runner;

#[cfg(unix)]
fn main() {
    // Subprocesses use fd 3 for protocol output. Dispatch before parsing test
    // options, since the worker receives frontend arguments after `--`.
    let mut args = std::env::args_os().skip(1);
    if args.next().is_some_and(|arg| arg == "--exact") {
        match args.next().as_deref().and_then(std::ffi::OsStr::to_str) {
            Some("terminal_host") if std::env::var_os("PI_RS_TEST_TERMINAL_WORKER").is_some() => {
                terminal_host();
                return;
            }
            Some("terminal_autocomplete_process")
                if std::env::var_os("PI_RS_TEST_AUTOCOMPLETE_SCENARIO").is_some() =>
            {
                terminal_autocomplete_process();
                return;
            }
            Some("agent_start_fixture_process")
                if std::env::var_os("PI_RS_TEST_AGENT_START_GATE").is_some() =>
            {
                terminal::agent_start_fixture_process();
                return;
            }
            _ => {}
        }
    }

    if let Ok(scenario) = std::env::var("PI_RS_RUNNER_SCENARIO") {
        let cases = if scenario == "foreground" {
            vec![("foreground_reader", native_libtest::foreground_read as fn())]
        } else if scenario == "registration" {
            vec![
                (
                    "a_registration_failure",
                    native_libtest::registration_failure as fn(),
                ),
                (
                    "b_registration_success",
                    native_libtest::registration_success as fn(),
                ),
                ("c_queued", native_libtest::queued_case as fn()),
            ]
        } else if scenario == "order-reversed" {
            vec![
                ("a_failure", native_libtest::ordered_failure as fn()),
                ("b_success", native_libtest::ordered_success as fn()),
                ("c_queued", native_libtest::queued_case as fn()),
            ]
        } else if scenario == "order" {
            vec![
                ("a_success", native_libtest::ordered_success as fn()),
                ("b_failure", native_libtest::ordered_failure as fn()),
                ("c_queued", native_libtest::queued_case as fn()),
            ]
        } else {
            vec![
                ("signal_one", native_libtest::signal_worker as fn()),
                ("signal_two", native_libtest::signal_worker as fn()),
            ]
        };
        terminal_runner::run(cases);
        return;
    }
    if std::env::var_os(native_libtest::FIXTURE_DIR).is_some() {
        terminal_runner::run(vec![
            (
                "fail_fast_failure",
                native_libtest::fail_after_worker_starts,
            ),
            ("fail_fast_worker", native_libtest::record_completion),
        ]);
        return;
    }

    let mut cases = terminal::cases();
    cases.push(("terminal_host", terminal_host));
    cases.push((
        "terminal_autocomplete_process",
        terminal_autocomplete_process,
    ));
    terminal_runner::run(cases);
}

#[cfg(not(unix))]
fn main() {}

#[cfg(unix)]
include!("main.rs");
