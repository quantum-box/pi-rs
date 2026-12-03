use std::fs::File;
use std::io::{Read, Seek, Write};
use std::num::NonZeroUsize;
use std::process::{Command, Stdio};
use std::sync::{Arc, Mutex};

use clap::{ArgAction, CommandFactory, FromArgMatches};
use libtest_mimic::{Arguments, Failed, FormatSetting, Trial};

pub(super) type Case = (&'static str, fn());

// The child runs just the case body. Keep this distinct from the public
// arguments and from the PTY fixture subprocess protocol.
const CASE_ENV: &str = "PI_RS_TERMINAL_RUN_CASE";

fn fail(message: impl std::fmt::Display) -> ! {
    eprintln!("error: {message}");
    std::process::exit(101);
}

fn argument_error(error: clap::Error) -> ! {
    if error.use_stderr() {
        let _ = error.print();
        std::process::exit(101);
    }
    error.exit();
}

fn run_case(name: &str, nocapture: bool) -> std::io::Result<(bool, String)> {
    let mut command = Command::new(std::env::current_exe()?);
    command.env(CASE_ENV, name);
    if nocapture {
        return Ok((command.status()?.success(), String::new()));
    }

    // Share one file offset to preserve stdout/stderr ordering, and avoid a
    // pipe filling while a test waits for one of its own subprocesses.
    let mut capture = tempfile::tempfile()?;
    command
        .stdout(Stdio::from(capture.try_clone()?))
        .stderr(Stdio::from(capture.try_clone()?));
    let status = command.status()?;
    capture.rewind()?;
    let mut bytes = Vec::new();
    capture.read_to_end(&mut bytes)?;
    let mut output = String::from_utf8_lossy(&bytes).into_owned();
    if !status.success() && status.code() != Some(101) {
        use std::fmt::Write;
        let _ = writeln!(output, "\ntest process {status}");
    }
    Ok((status.success(), output))
}

pub(super) fn run(mut cases: Vec<Case>) {
    if let Ok(name) = std::env::var(CASE_ENV) {
        // This is the single-threaded entry point, before any case starts.
        unsafe { std::env::remove_var(CASE_ENV) };
        let Some((name, test)) = cases.into_iter().find(|(case, _)| *case == name) else {
            fail("unknown terminal case");
        };
        // Use the case name in panic diagnostics as libtest does.
        if std::thread::Builder::new()
            .name(name.to_owned())
            .spawn(test)
            .expect("start terminal test case")
            .join()
            .is_err()
        {
            std::process::exit(101);
        }
        return;
    }
    cases.sort_unstable_by_key(|&(name, _)| name);
    let mut matches = Arguments::command()
        .mut_arg("filter", |arg| arg.action(ArgAction::Append).num_args(1..))
        .mut_arg("nocapture", |arg| {
            arg.visible_alias("no-capture")
                .help("Do not capture test output")
        })
        .mut_arg("show_output", |arg| {
            arg.help("Show captured output of successful tests")
        })
        .mut_arg("logfile", |arg| {
            arg.help("Write test results to PATH (deprecated)")
        })
        .mut_arg("quiet", |arg| {
            arg.conflicts_with(clap::builder::Resettable::Reset)
        })
        .mut_arg("test", |arg| {
            arg.conflicts_with(clap::builder::Resettable::Reset)
        })
        .try_get_matches()
        .unwrap_or_else(|error| argument_error(error));
    let filters: Vec<String> = matches
        .remove_many("filter")
        .into_iter()
        .flatten()
        .collect();
    let mut args =
        Arguments::from_arg_matches_mut(&mut matches).unwrap_or_else(|error| argument_error(error));
    if args.ignored && args.include_ignored {
        fail("the options --include-ignored and --ignored are mutually exclusive");
    }
    if args.test_threads == Some(0) {
        fail("argument for --test-threads must not be 0");
    }
    if !args.list
        && args.test_threads.is_none()
        && let Some(threads) = std::env::var_os("RUST_TEST_THREADS")
    {
        args.test_threads = Some(
            threads
                .to_str()
                .and_then(|value| value.parse::<NonZeroUsize>().ok())
                .unwrap_or_else(|| fail("RUST_TEST_THREADS must be a positive integer"))
                .get(),
        );
    }
    if args.test {
        args.bench = false;
    }
    if args.format.is_some() {
        args.quiet = false;
    }
    let nocapture =
        args.nocapture || std::env::var_os("RUST_TEST_NOCAPTURE").is_some_and(|value| value != "0");
    let show_output = args.show_output;
    let log = args.logfile.take().map(|path| {
        eprint!("warning: `--logfile` is deprecated");
        Arc::new(Mutex::new(
            File::create(path).unwrap_or_else(|error| fail(error)),
        ))
    });
    let successes = Arc::new(Mutex::new(Vec::new()));
    let tests: Vec<_> = cases
        .into_iter()
        .map(|(name, _)| {
            let log = log.clone();
            let successes = Arc::clone(&successes);
            Trial::test(name, move || {
                let output = run_case(name, nocapture);
                let passed = matches!(output, Ok((true, _)));
                record(log.as_deref(), if passed { "ok" } else { "failed" }, name);
                let (_, output) = output?;
                if passed {
                    if show_output {
                        successes.lock().unwrap().push((name, output));
                    }
                    Ok(())
                } else {
                    Err(Failed::from(output))
                }
            })
        })
        .collect();

    // Libtest ORs positional filters and applies skips to the result.
    let excluded: Vec<_> = tests
        .iter()
        .filter(|test| {
            args.is_filtered_out(test)
                || (!filters.is_empty()
                    && !filters.iter().any(|filter| {
                        if args.exact {
                            test.name() == filter
                        } else {
                            test.name().contains(filter)
                        }
                    }))
        })
        .map(|test| test.name().to_owned())
        .collect();
    args.skip = excluded;
    args.exact = true;

    let mut count = 0;
    for test in tests.iter().filter(|test| !args.is_filtered_out(test)) {
        if args.list {
            count += 1;
            record(log.as_deref(), "test", test.name());
        } else if args.is_ignored(test) {
            record(log.as_deref(), "ignored", test.name());
        }
    }
    let conclusion = libtest_mimic::run(&args, tests);
    if args.list && !args.quiet && args.format != Some(FormatSetting::Terse) {
        let plural = if count == 1 { "" } else { "s" };
        if count != 0 {
            println!();
        }
        println!("{count} test{plural}, 0 benchmarks");
    }
    let mut successes = successes.lock().unwrap();
    if !successes.is_empty() {
        successes.sort_unstable_by_key(|&(name, _)| name);
        println!("\nsuccesses:");
        for (name, output) in successes.iter() {
            if !output.is_empty() {
                println!("\n---- {name} stdout ----\n{output}");
            }
        }
        println!("\nsuccesses:");
        for (name, _) in successes.iter() {
            println!("    {name}");
        }
    }
    conclusion.exit_if_failed();
}

fn record(log: Option<&Mutex<File>>, status: &str, name: &str) {
    if let Some(log) = log {
        writeln!(log.lock().unwrap(), "{status} {name}").unwrap_or_else(|error| fail(error));
    }
}
