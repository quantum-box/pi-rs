use std::fs::File;
use std::io::{IsTerminal, Read, Seek, Write};
use std::num::NonZeroUsize;
use std::process::{Command, Stdio};
use std::sync::mpsc;
use std::time::Instant;

use clap::{ArgAction, CommandFactory, FromArgMatches};
use libtest_mimic::{Arguments, ColorSetting, FormatSetting, Trial};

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
        .arg(
            clap::Arg::new("fail-fast")
                .long("fail-fast")
                .help("Don't start new tests after the first failure")
                .hide(!cfg!(libtest_fail_fast))
                .action(ArgAction::SetTrue),
        )
        .try_get_matches()
        .unwrap_or_else(|error| argument_error(error));
    let fail_fast = matches.remove_one::<bool>("fail-fast").unwrap_or(false);
    let filters: Vec<String> = matches
        .remove_many("filter")
        .into_iter()
        .flatten()
        .collect();
    let mut args =
        Arguments::from_arg_matches_mut(&mut matches).unwrap_or_else(|error| argument_error(error));
    // Option availability depends on the libtest version. Permission to use
    // unstable options also depends on the runtime environment.
    if fail_fast && !cfg!(libtest_fail_fast) {
        fail("Unrecognized option: 'fail-fast'");
    }
    let allow_unstable = cfg!(libtest_unstable) || std::env::var_os("RUSTC_BOOTSTRAP").is_some();
    if args.unstable_flags.is_some() && !allow_unstable {
        fail("the option `Z` is only accepted on the nightly compiler");
    }
    let unstable = allow_unstable && args.unstable_flags.is_some();
    if fail_fast && !unstable {
        fail(
            "The \"fail-fast\" flag is only accepted on the nightly compiler with -Z unstable-options",
        );
    }
    if args.format == Some(FormatSetting::Json) && !unstable {
        fail(
            "The \"json\" format is only accepted on the nightly compiler with -Z unstable-options",
        );
    }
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
    let mut log = args.logfile.take().map(|path| {
        eprint!("warning: `--logfile` is deprecated");
        File::create(path).unwrap_or_else(|error| fail(error))
    });
    let total = cases.len();
    let selected: Vec<_> = cases
        .into_iter()
        .filter(|(name, _)| {
            let trial = Trial::test(*name, || Ok(()));
            !args.is_filtered_out(&trial)
                && (filters.is_empty()
                    || filters.iter().any(|filter| {
                        if args.exact {
                            *name == filter
                        } else {
                            name.contains(filter)
                        }
                    }))
        })
        .collect();
    let filtered = total - selected.len();
    let json = args.format == Some(FormatSetting::Json);
    let terse = args.quiet || args.format == Some(FormatSetting::Terse);
    let color = match args.color.unwrap_or_default() {
        ColorSetting::Always => true,
        ColorSetting::Never => false,
        ColorSetting::Auto => std::io::stdout().is_terminal(),
    };

    if args.list {
        if json {
            println!(
                "{}",
                serde_json::json!({"type":"suite", "event":"discovery"})
            );
        }
        for (name, _) in &selected {
            record(&mut log, "test", name);
            if json {
                let (source, line, col) = source_location(name);
                println!(
                    "{}",
                    serde_json::json!({
                        "type":"test", "event":"discovered", "name":name, "ignore":false,
                        "ignore_message":"", "source_path":source,
                        "start_line":line, "start_col":col, "end_line":line,
                        "end_col":col + name.len()
                    })
                );
            } else {
                println!("{name}: test");
            }
        }
        let count = selected.len();
        if json {
            println!(
                "{}",
                serde_json::json!({
                    "type":"suite", "event":"completed", "tests":count,
                    "benchmarks":0, "total":count, "ignored":0
                })
            );
        } else if !terse {
            if count != 0 {
                println!();
            }
            let plural = if count == 1 { "" } else { "s" };
            println!("{count} test{plural}, 0 benchmarks");
        }
        return;
    }

    let start = Instant::now();
    let count = selected.len();
    if json {
        println!(
            "{}",
            serde_json::json!({"type":"suite", "event":"started", "test_count":count})
        );
    } else {
        let plural = if count == 1 { "" } else { "s" };
        println!("\nrunning {count} test{plural}");
    }
    let threads = args
        .test_threads
        .unwrap_or_else(|| std::thread::available_parallelism().map_or(1, usize::from))
        .min(count.max(1));
    let mut pending = selected.into_iter();
    let (sender, receiver) = mpsc::channel();
    let mut running = 0;
    let mut stopped = false;
    let mut passed = 0;
    let mut failed = Vec::new();
    let mut successes = Vec::new();
    let mut ignored = 0;
    std::thread::scope(|scope| {
        loop {
            while running < threads && !stopped {
                let Some((name, _)) = pending.next() else {
                    break;
                };
                if args.bench {
                    ignored += 1;
                    record(&mut log, "ignored", name);
                    if json {
                        println!(
                            "{}",
                            serde_json::json!({"type":"test", "event":"started", "name":name})
                        );
                        println!(
                            "{}",
                            serde_json::json!({"type":"test", "event":"ignored", "name":name})
                        );
                    } else if terse {
                        print!("{}", styled("i", "33", color));
                        std::io::stdout().flush().unwrap();
                    } else {
                        println!("test {name} ... {}", styled("ignored", "33", color));
                    }
                    continue;
                }
                if json {
                    println!(
                        "{}",
                        serde_json::json!({"type":"test", "event":"started", "name":name})
                    );
                } else if !terse && threads == 1 {
                    print!("test {name} ... ");
                    std::io::stdout().flush().unwrap();
                }
                let sender = sender.clone();
                scope.spawn(move || {
                    let result = run_case(name, nocapture);
                    let _ = sender.send((name, result));
                });
                running += 1;
            }
            if running == 0 {
                break;
            }
            let (name, result) = receiver.recv().expect("terminal case result");
            running -= 1;
            let (ok, output) = result.unwrap_or_else(|error| (false, error.to_string()));
            record(&mut log, if ok { "ok" } else { "failed" }, name);
            if json {
                let mut event = serde_json::json!({"type":"test", "name":name, "event":if ok {"ok"} else {"failed"}});
                if !output.is_empty() && (!ok || args.show_output) {
                    event["stdout"] = output.clone().into();
                }
                println!("{event}");
            } else if terse {
                print!(
                    "{}",
                    styled(
                        if ok { "." } else { "F" },
                        if ok { "32" } else { "31" },
                        color
                    )
                );
                std::io::stdout().flush().unwrap();
            } else {
                if threads != 1 {
                    print!("test {name} ... ");
                }
                println!(
                    "{}",
                    styled(
                        if ok { "ok" } else { "FAILED" },
                        if ok { "32" } else { "31" },
                        color
                    )
                );
            }
            if ok {
                passed += 1;
                if args.show_output {
                    successes.push((name, output));
                }
            } else {
                stopped = fail_fast;
                failed.push((name, output));
            }
        }
    });

    if json {
        println!(
            "{}",
            serde_json::json!({
                "type":"suite", "event":if failed.is_empty() {"ok"} else {"failed"},
                "passed":passed, "failed":failed.len(), "ignored":ignored,
                "measured":0, "filtered_out":filtered, "exec_time":start.elapsed().as_secs_f64()
            })
        );
    } else {
        successes.sort_unstable_by_key(|(name, _)| *name);
        failed.sort_unstable_by_key(|(name, _)| *name);
        print_results("successes", &successes);
        print_results("failures", &failed);
        println!(
            "\ntest result: {}. {passed} passed; {} failed; {ignored} ignored; 0 measured; {filtered} filtered out; finished in {:.2}s\n",
            styled(
                if failed.is_empty() { "ok" } else { "FAILED" },
                if failed.is_empty() { "32" } else { "31" },
                color
            ),
            failed.len(),
            start.elapsed().as_secs_f64()
        );
    }
    if !failed.is_empty() {
        std::process::exit(101);
    }
}

fn styled(value: &str, color_code: &str, enabled: bool) -> String {
    if enabled {
        format!("\x1b[{color_code}m{value}\x1b[0m")
    } else {
        value.to_owned()
    }
}

fn print_results(label: &str, results: &[(&str, String)]) {
    if results.is_empty() {
        return;
    }
    println!("\n{label}:");
    for (name, output) in results {
        if !output.is_empty() {
            println!("\n---- {name} stdout ----\n{output}");
        }
    }
    println!("\n{label}:");
    for (name, _) in results {
        println!("    {name}");
    }
}

fn source_location(name: &str) -> (&'static str, usize, usize) {
    for (source, path) in [
        (
            include_str!("../tests/terminal.rs"),
            "crates/workbench/tests/terminal.rs",
        ),
        (
            include_str!("terminal_test.rs"),
            "crates/workbench/src/terminal_test.rs",
        ),
    ] {
        let needle = format!("fn {name}(");
        for (line, text) in source.lines().enumerate() {
            if let Some(index) = text.find(&needle) {
                return (path, line + 1, index + 4);
            }
        }
    }
    ("", 0, 0)
}

fn record(log: &mut Option<File>, status: &str, name: &str) {
    if let Some(log) = log {
        writeln!(log, "{status} {name}").unwrap_or_else(|error| fail(error));
    }
}
