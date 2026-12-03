// Compile the real frontend into the integration test so only this harness
// can opt into the slower process-fixture deadlines.
#![cfg(unix)]

include!("main.rs");

#[path = "../tests/fixtures/autocomplete_process.rs"]
mod autocomplete_process;
#[path = "../tests/terminal.rs"]
mod terminal;

#[test]
fn terminal_host() {
    use std::os::fd::{AsRawFd, FromRawFd, OwnedFd};

    if std::env::var_os("PI_RS_TEST_TERMINAL_WORKER").is_none() {
        return;
    }
    let args = std::env::args_os().skip_while(|arg| arg != "--").skip(1);
    // SAFETY: the PTY launcher passes the original stdout on fd 3.
    let output = unsafe { OwnedFd::from_raw_fd(3) };
    // Restore protocol stdout after libtest has printed its startup banner.
    assert_eq!(
        unsafe { libc::dup2(output.as_raw_fd(), libc::STDOUT_FILENO) },
        libc::STDOUT_FILENO
    );
    drop(output);
    let argv = std::iter::once("pi".into()).chain(args).collect();
    let profile = agent_dir_arg::resolve_existing_profile(&pi_rs_workbench::agent_dir())
        .map(Some)
        .map_err(|error| error.kind());
    std::process::exit(run_cli(None, argv, profile));
}

#[test]
fn terminal_autocomplete_process() {
    use std::os::fd::FromRawFd;

    let Ok(scenario) = std::env::var("PI_RS_TEST_AUTOCOMPLETE_SCENARIO") else {
        return;
    };
    // SAFETY: the fixture launcher gives this process its protocol pipe on fd 3.
    let output = unsafe { std::fs::File::from_raw_fd(3) };
    autocomplete_process::run(&scenario, output);
}
