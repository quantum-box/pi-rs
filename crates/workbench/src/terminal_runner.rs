use std::fs::File;
use std::io::{IsTerminal, Read, Seek, Write};
use std::num::NonZeroUsize;
use std::os::unix::process::CommandExt;
use std::process::{Child, Command, ExitStatus, Stdio};
use std::sync::atomic::{AtomicI32, Ordering};
use std::time::{Duration, Instant};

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

fn unrecognized_fail_fast() -> ! {
    fail("Unrecognized option: 'fail-fast'");
}

fn argument_error(error: clap::Error) -> ! {
    use clap::error::{ContextKind, ContextValue, ErrorKind};
    if error.kind() == ErrorKind::TooManyValues
        && matches!(error.get(ContextKind::InvalidArg), Some(ContextValue::String(arg)) if arg.trim_end_matches("...") == "--fail-fast")
    {
        if !cfg!(libtest_fail_fast) {
            unrecognized_fail_fast();
        }
        fail("Option 'fail-fast' does not take an argument");
    }
    if error.use_stderr() {
        let _ = error.print();
        std::process::exit(101);
    }
    error.exit();
}

struct RunningCase {
    child: Child,
    capture: Option<File>,
    status: Option<ExitStatus>,
}

impl RunningCase {
    fn spawn(name: &str, nocapture: bool) -> std::io::Result<Self> {
        let mut command = Command::new(std::env::current_exe()?);
        command.env(CASE_ENV, name);
        // A foreground terminal reader must remain in the terminal's
        // foreground process group, otherwise the kernel sends SIGTTIN.
        if std::io::stdin().is_terminal() {
            command.env("PI_RS_TERMINAL_FOREGROUND", "1");
        } else {
            command.env_remove("PI_RS_TERMINAL_FOREGROUND");
            command.process_group(0);
        }

        // Share an offset to preserve stdout/stderr ordering without pipe backpressure.
        let capture = if nocapture {
            None
        } else {
            let file = tempfile::tempfile()?;
            command
                .stdout(Stdio::from(file.try_clone()?))
                .stderr(Stdio::from(file.try_clone()?));
            Some(file)
        };
        Ok(Self {
            child: command.spawn()?,
            capture,
            status: None,
        })
    }

    fn output(self, status: ExitStatus) -> std::io::Result<(bool, String)> {
        let Some(mut capture) = self.capture else {
            return Ok((status.success(), String::new()));
        };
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
}

type FinishedCase = std::io::Result<(RunningCase, ExitStatus)>;
type ActiveCase = (&'static str, std::io::Result<RunningCase>);

static INTERRUPTED: AtomicI32 = AtomicI32::new(0);

fn next_finished(active: &mut Vec<ActiveCase>) -> Option<(&'static str, FinishedCase)> {
    loop {
        if INTERRUPTED.load(Ordering::Relaxed) != 0 {
            return None;
        }
        let mut first_finished = None;
        let mut first_failed = None;
        for (index, (_, case)) in active.iter_mut().enumerate() {
            let failed = match case {
                Ok(case) => {
                    if case.status.is_none() {
                        match case.child.try_wait() {
                            Ok(status) => case.status = status,
                            Err(_) => {
                                first_failed = Some(index);
                                break;
                            }
                        }
                    }
                    match case.status {
                        Some(status) => !status.success(),
                        None => continue,
                    }
                }
                Err(_) => true,
            };
            first_finished.get_or_insert(index);
            if failed {
                first_failed = Some(index);
                break;
            }
        }
        if let Some(index) = first_finished.or(first_failed) {
            let (name, case) = active.remove(index);
            let result = case.and_then(|case| {
                let status = case
                    .status
                    .ok_or_else(|| std::io::Error::other("failed to wait for test process"))?;
                Ok((case, status))
            });
            return Some((name, result));
        }
        std::thread::sleep(Duration::from_millis(2));
    }
}

fn cancel_cases(mut active: Vec<ActiveCase>) {
    // Stop case leaders before inspecting descendants so they cannot create
    // additional children while the process tree is being collected.
    let mut processes: Vec<libc::pid_t> = active
        .iter()
        .filter_map(|(_, case)| {
            case.as_ref()
                .ok()
                .filter(|case| case.status.is_none())
                .map(|case| case.child.id() as libc::pid_t)
        })
        .collect();
    for pid in &processes {
        unsafe { libc::kill(*pid, libc::SIGSTOP) };
    }
    loop {
        let output = Command::new("/bin/ps")
            .args(["-axo", "pid=,ppid="])
            .output();
        let Ok(output) = output else {
            break;
        };
        let mut added = false;
        for line in String::from_utf8_lossy(&output.stdout).lines() {
            let mut parts = line.split_whitespace();
            let Some((pid, parent)) = parts
                .next()
                .and_then(|pid| pid.parse::<libc::pid_t>().ok())
                .zip(
                    parts
                        .next()
                        .and_then(|parent| parent.parse::<libc::pid_t>().ok()),
                )
            else {
                continue;
            };
            if processes.contains(&parent) && !processes.contains(&pid) {
                unsafe { libc::kill(pid, libc::SIGSTOP) };
                processes.push(pid);
                added = true;
            }
        }
        if !added {
            break;
        }
    }
    for pid in processes.iter().rev() {
        unsafe { libc::kill(*pid, libc::SIGKILL) };
    }
    for (_, case) in &mut active {
        if let Ok(case) = case
            && case.status.is_none()
        {
            let _ = case.child.kill();
            let _ = case.child.wait();
        }
    }
}

fn install_signal_handlers() -> Vec<signal_hook_registry::SigId> {
    [libc::SIGINT, libc::SIGTERM, libc::SIGHUP]
        .into_iter()
        .map(|signal| {
            // Atomic stores are safe in signal handlers.
            unsafe {
                signal_hook_registry::register(signal, move || {
                    INTERRUPTED.store(signal, Ordering::Relaxed)
                })
            }
            .expect("register terminal runner signal handler")
        })
        .collect()
}

pub(super) fn run(mut cases: Vec<Case>) {
    if let Ok(name) = std::env::var(CASE_ENV) {
        // This is the single-threaded entry point, before any case starts.
        unsafe { std::env::remove_var(CASE_ENV) };
        if std::env::var_os("PI_RS_TERMINAL_FOREGROUND").is_some() {
            unsafe { std::env::remove_var("PI_RS_TERMINAL_FOREGROUND") };
            for signal in [libc::SIGINT, libc::SIGTERM, libc::SIGHUP] {
                // Forward terminal-group signals to the runner and stay alive
                // until it has collected this case's descendants.
                unsafe {
                    signal_hook_registry::register(signal, move || {
                        let parent = libc::getppid();
                        if parent > 1 {
                            libc::kill(parent, signal);
                        }
                    })
                }
                .expect("register foreground case signal handler");
            }
        }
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
    let signal_handlers = install_signal_handlers();
    cases.sort_unstable_by_key(|&(name, _)| name);
    let mut command = Arguments::command()
        .disable_help_flag(true)
        .arg(
            clap::Arg::new("help")
                .short('h')
                .long("help")
                .help("Print help")
                .action(ArgAction::SetTrue),
        )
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
                .action(ArgAction::Count),
        );
    let mut help_command = command
        .clone()
        .mut_arg("format", |arg| {
            arg.value_parser(clap::builder::ValueParser::string())
        })
        .mut_arg("unstable_flags", |arg| {
            arg.value_parser(clap::builder::ValueParser::string())
        })
        .mut_arg("color", |arg| {
            arg.value_parser(clap::builder::ValueParser::string())
        })
        .mut_arg("test_threads", |arg| {
            arg.value_parser(clap::builder::ValueParser::string())
        });
    let help = help_command
        .try_get_matches_from_mut(std::env::args_os())
        .unwrap_or_else(|error| argument_error(error))
        .get_flag("help");
    if help {
        let matches = help_command
            .try_get_matches_from_mut(std::env::args_os())
            .unwrap_or_else(|error| argument_error(error));
        let count = matches.get_count("fail-fast");
        if count > 0 && !cfg!(libtest_fail_fast) {
            unrecognized_fail_fast();
        }
        if count > 1 {
            fail("Option 'fail-fast' given more than once");
        }
        command.print_help().unwrap();
        return;
    }
    let mut matches = command
        .try_get_matches_from_mut(std::env::args_os())
        .unwrap_or_else(|error| argument_error(error));
    let fail_fast_count = matches.remove_one::<u8>("fail-fast").unwrap_or_default();
    let fail_fast = fail_fast_count != 0;
    if fail_fast && !cfg!(libtest_fail_fast) {
        unrecognized_fail_fast();
    }
    if fail_fast_count > 1 {
        fail("Option 'fail-fast' given more than once");
    }
    let filters: Vec<String> = matches
        .remove_many("filter")
        .into_iter()
        .flatten()
        .collect();
    let mut args =
        Arguments::from_arg_matches_mut(&mut matches).unwrap_or_else(|error| argument_error(error));
    // Option availability depends on the libtest version. Permission to use
    // unstable options also depends on the runtime environment.
    let allow_unstable = cfg!(libtest_unstable) || std::env::var("RUSTC_BOOTSTRAP").is_ok();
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
    let mut active: Vec<ActiveCase> = Vec::new();
    let mut passed = 0;
    let mut failed = Vec::new();
    let mut successes = Vec::new();
    let mut ignored = 0;
    loop {
        while active.len() < threads
            && INTERRUPTED.load(Ordering::Relaxed) == 0
            && !(fail_fast
                && active.iter().any(|(_, case)| match case {
                    Ok(case) => case.status.is_some_and(|status| !status.success()),
                    Err(_) => true,
                }))
        {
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
            active.push((name, RunningCase::spawn(name, nocapture)));
        }
        if INTERRUPTED.load(Ordering::Relaxed) != 0 {
            cancel_cases(std::mem::take(&mut active));
            let signal = INTERRUPTED.load(Ordering::Relaxed);
            for handler in signal_handlers {
                signal_hook_registry::unregister(handler);
            }
            unsafe {
                libc::signal(signal, libc::SIG_DFL);
                libc::raise(signal);
            }
            std::process::exit(128 + signal);
        }
        if active.is_empty() {
            break;
        }
        let Some((name, result)) = next_finished(&mut active) else {
            continue;
        };
        if fail_fast && !result.as_ref().is_ok_and(|(_, status)| status.success()) {
            cancel_cases(std::mem::take(&mut active));
        }
        let (ok, output) = result
            .and_then(|(case, status)| case.output(status))
            .unwrap_or_else(|error| (false, error.to_string()));
        if fail_fast && !ok && !active.is_empty() {
            cancel_cases(std::mem::take(&mut active));
        }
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
            failed.push((name, output));
            if fail_fast {
                break;
            }
        }
    }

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
