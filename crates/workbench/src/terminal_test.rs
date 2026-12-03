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
    let profile = agent_dir_arg::resolve_existing_profile(&pi_rs_workbench::agent_dir())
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
fn trial(name: &'static str, run: fn()) -> libtest_mimic::Trial {
    libtest_mimic::Trial::test(name, move || {
        run();
        Ok(())
    })
}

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
            _ => {}
        }
    }

    use std::num::NonZeroUsize;

    use clap::{ArgAction, CommandFactory, FromArgMatches};

    let mut command = libtest_mimic::Arguments::command()
        .mut_arg("filter", |arg| arg.action(ArgAction::Append).num_args(1..));
    let mut matches = command.get_matches_mut();
    let filters: Vec<String> = matches
        .remove_many("filter")
        .into_iter()
        .flatten()
        .collect();
    let mut args = libtest_mimic::Arguments::from_arg_matches_mut(&mut matches)
        .unwrap_or_else(|error| error.exit());
    if args.test_threads == Some(0) {
        eprintln!("error: argument for --test-threads must not be 0");
        std::process::exit(101);
    }
    // Match libtest's serial-run setting used by the acceptance workflow.
    if args.test_threads.is_none()
        && let Some(threads) = std::env::var_os("RUST_TEST_THREADS")
    {
        args.test_threads = Some(
            threads
                .to_str()
                .and_then(|value| value.parse::<NonZeroUsize>().ok())
                .expect("RUST_TEST_THREADS must be a positive integer")
                .get(),
        );
    }
    let mut tests = terminal::trials();
    tests.push(trial("terminal_host", terminal_host));
    tests.push(trial(
        "terminal_autocomplete_process",
        terminal_autocomplete_process,
    ));
    if filters.len() <= 1 {
        args.filter = filters.into_iter().next();
    } else {
        // Libtest matches any positional filter. Encode the excluded trials
        // as exact skips so libtest-mimic still reports the filtered count.
        args.skip = tests
            .iter()
            .filter(|test| {
                args.is_filtered_out(test)
                    || !filters.iter().any(|filter| {
                        if args.exact {
                            test.name() == filter
                        } else {
                            test.name().contains(filter)
                        }
                    })
            })
            .map(|test| test.name().to_owned())
            .collect();
        args.exact = true;
    }
    libtest_mimic::run(&args, tests).exit();
}

#[cfg(not(unix))]
fn main() {}

#[cfg(unix)]
include!("main.rs");
