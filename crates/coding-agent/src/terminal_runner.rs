use std::fs::File;
use std::io::{IsTerminal, Read, Seek, Write};
use std::num::NonZeroUsize;
use std::os::fd::{AsRawFd, FromRawFd};
use std::os::unix::net::UnixStream;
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

const CASE_SIGNAL_HANDLED: i32 = -1;

struct SharedSignal {
    address: *mut AtomicI32,
}

impl SharedSignal {
    fn map(fd: libc::c_int) -> std::io::Result<Self> {
        let address = unsafe {
            libc::mmap(
                std::ptr::null_mut(),
                std::mem::size_of::<AtomicI32>(),
                libc::PROT_READ | libc::PROT_WRITE,
                libc::MAP_SHARED,
                fd,
                0,
            )
        };
        if address == libc::MAP_FAILED {
            return Err(std::io::Error::last_os_error());
        }
        Ok(Self {
            address: address.cast(),
        })
    }

    fn pending(&self) -> bool {
        unsafe { (*self.address).load(Ordering::SeqCst) > 0 }
    }

    fn acknowledge(&self) {
        unsafe { (*self.address).store(CASE_SIGNAL_HANDLED, Ordering::SeqCst) };
    }
}

impl Drop for SharedSignal {
    fn drop(&mut self) {
        unsafe {
            libc::munmap(self.address.cast(), std::mem::size_of::<AtomicI32>());
        }
    }
}

struct RunningCase {
    child: Child,
    capture: Option<File>,
    status: Option<ExitStatus>,
    case_signal: SharedSignal,
    pending_case_signal: Option<Instant>,
    startup_gate: Option<UnixStream>,
    completion: File,
    completed_at: Option<CompletionTime>,
    exit_token: Option<u64>,
}

impl RunningCase {
    fn spawn(name: &str, nocapture: bool) -> std::io::Result<Self> {
        let mut command = Command::new(std::env::current_exe()?);
        command.env(CASE_ENV, name);
        // Keep cases in the runner's process group so a group signal reaches
        // them even when the runner cannot clean up. The mapping lets the
        // runner distinguish an individual case signal from a group signal.
        let signal_file = tempfile::tempfile()?;
        signal_file.set_len(std::mem::size_of::<AtomicI32>() as u64)?;
        let case_signal = SharedSignal::map(signal_file.as_raw_fd())?;
        let fd = signal_file.as_raw_fd();
        command.env("PI_RS_TERMINAL_CASE_SIGNAL_FD", fd.to_string());
        unsafe {
            command.pre_exec(move || {
                if libc::fcntl(fd, libc::F_SETFD, 0) == -1 {
                    return Err(std::io::Error::last_os_error());
                }
                Ok(())
            });
        }

        // The case body must not start until its exit watcher is registered.
        let (gate_writer, gate_reader) = UnixStream::pair()?;
        let gate_fd = gate_reader.as_raw_fd();
        command.env("PI_RS_TERMINAL_STARTUP_FD", gate_fd.to_string());
        unsafe {
            command.pre_exec(move || {
                if libc::fcntl(gate_fd, libc::F_SETFD, 0) == -1 {
                    return Err(std::io::Error::last_os_error());
                }
                Ok(())
            });
        }

        let completion = tempfile::tempfile()?;
        let completion_fd = completion.as_raw_fd();
        command.env("PI_RS_TERMINAL_COMPLETION_FD", completion_fd.to_string());
        // SAFETY: fcntl is async-signal-safe in the forked child.
        unsafe {
            command.pre_exec(move || {
                if libc::fcntl(completion_fd, libc::F_SETFD, 0) == -1 {
                    return Err(std::io::Error::last_os_error());
                }
                Ok(())
            });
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
        let child = command.spawn()?;
        drop(signal_file);
        drop(gate_reader);
        Ok(Self {
            child,
            capture,
            status: None,
            case_signal,
            pending_case_signal: None,
            startup_gate: Some(gate_writer),
            completion,
            completed_at: None,
            exit_token: None,
        })
    }

    fn start(&mut self) -> std::io::Result<()> {
        let mut gate = self.startup_gate.take().expect("case startup gate");
        gate.write_all(&[1])
    }

    fn poll_exit(&mut self) -> std::io::Result<Option<ExitStatus>> {
        if self.status.is_none() {
            self.status = self.child.try_wait()?;
            if self.status.is_some() {
                let mut bytes = [0u8; 16];
                if self.completion.rewind().is_ok()
                    && self.completion.read_exact(&mut bytes).is_ok()
                {
                    let seconds = i64::from_ne_bytes(bytes[..8].try_into().unwrap());
                    let nanos = i64::from_ne_bytes(bytes[8..].try_into().unwrap());
                    self.completed_at = Some((seconds, nanos));
                }
            }
        }
        Ok(self.status)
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

type CompletionTime = (i64, i64);
type CompletionCandidate = (usize, bool, Option<CompletionTime>);
type FinishedCase = std::io::Result<(RunningCase, ExitStatus)>;
type ActiveCase = (&'static str, std::io::Result<RunningCase>);

struct ActiveCases(Vec<ActiveCase>);

impl Drop for ActiveCases {
    fn drop(&mut self) {
        if !self.0.is_empty() {
            // A write to a closed output pipe can unwind the runner.
            cancel_cases(std::mem::take(&mut self.0));
        }
    }
}

static INTERRUPTED: AtomicI32 = AtomicI32::new(0);

fn pause_order_poll(directory: &std::path::Path) {
    let release = directory.join("allow_poll");
    std::fs::write(directory.join("poll_paused"), b"").unwrap();
    let deadline = Instant::now() + Duration::from_secs(15);
    while !release.exists() {
        assert!(Instant::now() < deadline, "poll release timed out");
        std::thread::sleep(Duration::from_millis(2));
    }
}

fn next_finished(
    active: &mut Vec<ActiveCase>,
    exit_order: &mut super::terminal_exit_order::ExitOrder,
    pause_after_first_poll: &mut Option<&std::path::Path>,
) -> Option<(&'static str, FinishedCase)> {
    loop {
        if INTERRUPTED.load(Ordering::Relaxed) != 0 {
            return None;
        }
        exit_order.collect();
        let mut finished: Vec<CompletionCandidate> = Vec::new();
        for (index, (_, case)) in active.iter_mut().enumerate() {
            let failed = match case {
                Ok(case) => {
                    if case.pending_case_signal.is_none() && case.case_signal.pending() {
                        case.pending_case_signal = Some(Instant::now());
                    }
                    // Give a simultaneous process-group signal time to
                    // reach the runner before resuming a stopped case.
                    if case
                        .pending_case_signal
                        .is_some_and(|at| at.elapsed() >= Duration::from_millis(10))
                    {
                        let mut info: libc::siginfo_t = unsafe { std::mem::zeroed() };
                        // WSTOPPED consumes only the stop notification, so
                        // Child still owns and reaps the eventual exit status.
                        let result = unsafe {
                            libc::waitid(
                                libc::P_PID,
                                case.child.id() as libc::id_t,
                                &mut info,
                                libc::WNOHANG | libc::WSTOPPED,
                            )
                        };
                        if result == 0 && unsafe { info.si_pid() } != 0 {
                            if INTERRUPTED.load(Ordering::Relaxed) != 0 {
                                return None;
                            }
                            let root = case.child.id() as libc::pid_t;
                            let processes = stop_process_tree(vec![root]);
                            for pid in processes.into_iter().rev().filter(|pid| *pid != root) {
                                unsafe { libc::kill(pid, libc::SIGKILL) };
                            }
                            if INTERRUPTED.load(Ordering::Relaxed) != 0 {
                                return None;
                            }
                            case.case_signal.acknowledge();
                            unsafe { libc::kill(root, libc::SIGCONT) };
                            case.pending_case_signal = None;
                        }
                    }
                    let status = match case.poll_exit() {
                        Ok(status) => status,
                        Err(_) => {
                            finished.push((index, true, None));
                            continue;
                        }
                    };
                    match status {
                        Some(status) => !status.success(),
                        None => {
                            if index == 0
                                && let Some(directory) = pause_after_first_poll.take()
                            {
                                pause_order_poll(directory);
                            }
                            continue;
                        }
                    }
                }
                Err(_) => true,
            };
            let completed_at = case.as_ref().ok().and_then(|case| case.completed_at);
            finished.push((index, failed, completed_at));
        }
        exit_order.collect();
        let observed_order = |case: &ActiveCase| {
            case.1
                .as_ref()
                .ok()
                .and_then(|case| case.exit_token.and_then(|token| exit_order.order(token)))
        };
        // An exit can arrive after its status was polled. Include that case
        // before reporting a later completion or starting another case.
        if active.iter_mut().enumerate().any(|(index, (_, case))| {
            finished
                .binary_search_by_key(&index, |&(index, _, _)| index)
                .is_err()
                && case.as_mut().is_ok_and(|case| match case.exit_token {
                    Some(token) => exit_order.order(token).is_some(),
                    // A second nonblocking poll covers exits missed during
                    // the sweep on platforms without a watcher for this case.
                    None => !finished.is_empty() && !matches!(case.poll_exit(), Ok(None)),
                })
        }) {
            continue;
        }
        let watched = finished
            .iter()
            .all(|(index, _, _)| observed_order(&active[*index]).is_some());
        let all_timed = finished.iter().all(|(_, _, time)| time.is_some());
        let next = if all_timed {
            finished
                .into_iter()
                .min_by_key(|(index, _, time)| (*time, *index))
        } else if watched {
            finished
                .into_iter()
                .min_by_key(|(index, _, _)| observed_order(&active[*index]).unwrap())
        } else {
            // Preserve the previous fallback where OS exit notifications are
            // unavailable or a process could not be registered.
            finished
                .into_iter()
                .min_by_key(|(index, failed, time)| (time.is_some(), *time, !failed, *index))
        };
        if let Some((index, _, _)) = next {
            let (name, case) = active.remove(index);
            if let Ok(case) = &case
                && let Some(token) = case.exit_token
            {
                exit_order.forget(token);
            }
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

fn stop_process_tree(mut processes: Vec<libc::pid_t>) -> Vec<libc::pid_t> {
    // Freeze each generation before discovering its children.
    for pid in &processes {
        unsafe { libc::kill(*pid, libc::SIGSTOP) };
    }
    loop {
        let output = Command::new("/bin/ps")
            // A second terminal-group signal must not interrupt discovery.
            .process_group(0)
            .stdin(Stdio::null())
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
    processes
}

fn cancel_cases(mut active: Vec<ActiveCase>) {
    let roots = active
        .iter()
        .filter_map(|(_, case)| {
            case.as_ref()
                .ok()
                .filter(|case| case.status.is_none())
                .map(|case| case.child.id() as libc::pid_t)
        })
        .collect();
    let processes = stop_process_tree(roots);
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

fn handled_signals() -> impl Iterator<Item = libc::c_int> {
    [libc::SIGINT, libc::SIGTERM, libc::SIGHUP]
        .into_iter()
        .filter(|&signal| {
            // An ignored disposition survives exec. Preserve it in both
            // the runner and its cases, including SIGHUP under nohup.
            let mut action = std::mem::MaybeUninit::<libc::sigaction>::uninit();
            let result = unsafe { libc::sigaction(signal, std::ptr::null(), action.as_mut_ptr()) };
            assert_eq!(result, 0, "inspect signal disposition");
            unsafe { action.assume_init() }.sa_sigaction != libc::SIG_IGN
        })
}

fn install_signal_handlers() -> Vec<(libc::c_int, signal_hook_registry::SigId)> {
    handled_signals()
        .map(|signal| {
            // Atomic stores are safe in signal handlers.
            let handler = unsafe {
                signal_hook_registry::register(signal, move || {
                    let _ = INTERRUPTED.compare_exchange(
                        0,
                        signal,
                        Ordering::Relaxed,
                        Ordering::Relaxed,
                    );
                })
            }
            .expect("register terminal runner signal handler");
            (signal, handler)
        })
        .collect()
}

fn finish_signal_handlers(handlers: Vec<(libc::c_int, signal_hook_registry::SigId)>) {
    for (signal, handler) in handlers {
        unsafe { libc::signal(signal, libc::SIG_DFL) };
        signal_hook_registry::unregister(handler);
    }
    let signal = INTERRUPTED.load(Ordering::Relaxed);
    if signal != 0 {
        unsafe { libc::raise(signal) };
        std::process::exit(128 + signal);
    }
}

pub(super) fn run(mut cases: Vec<Case>) {
    if let Ok(name) = std::env::var(CASE_ENV) {
        // This is the single-threaded entry point, before any case starts.
        unsafe { std::env::remove_var(CASE_ENV) };
        let gate_fd = std::env::var("PI_RS_TERMINAL_STARTUP_FD")
            .ok()
            .and_then(|fd| fd.parse::<libc::c_int>().ok())
            .expect("case startup gate");
        unsafe { std::env::remove_var("PI_RS_TERMINAL_STARTUP_FD") };
        let mut gate = unsafe { File::from_raw_fd(gate_fd) };
        let mut token = [0];
        gate.read_exact(&mut token)
            .expect("release case startup gate");
        drop(gate);
        if let Some(fd) = std::env::var("PI_RS_TERMINAL_CASE_SIGNAL_FD")
            .ok()
            .and_then(|fd| fd.parse::<libc::c_int>().ok())
        {
            unsafe { std::env::remove_var("PI_RS_TERMINAL_CASE_SIGNAL_FD") };
            let signal = SharedSignal::map(fd).expect("map case signal");
            unsafe { libc::close(fd) };
            // The mapping stays alive until this case process exits.
            let address = signal.address as usize;
            std::mem::forget(signal);
            for signal in handled_signals() {
                // Atomic operations and the POSIX calls here are async-signal-safe.
                unsafe {
                    signal_hook_registry::register(signal, move || {
                        let notification = &*(address as *const AtomicI32);
                        if notification
                            .compare_exchange(0, signal, Ordering::SeqCst, Ordering::SeqCst)
                            .is_err()
                        {
                            return;
                        }
                        libc::kill(libc::getpid(), libc::SIGSTOP);
                        // SIGSTOP delivery can be deferred. Do not re-raise
                        // until the runner has stopped and cleaned up the tree.
                        let delay = libc::timespec {
                            tv_sec: 0,
                            tv_nsec: 1_000_000,
                        };
                        while notification.load(Ordering::SeqCst) != CASE_SIGNAL_HANDLED {
                            libc::nanosleep(&delay, std::ptr::null_mut());
                        }
                        libc::signal(signal, libc::SIG_DFL);
                        libc::kill(libc::getpid(), signal);
                    })
                }
                .expect("register case signal handler");
            }
        }
        let completion_fd = std::env::var("PI_RS_TERMINAL_COMPLETION_FD")
            .ok()
            .and_then(|fd| fd.parse::<libc::c_int>().ok());
        unsafe {
            std::env::remove_var("PI_RS_TERMINAL_COMPLETION_FD");
            if let Some(fd) = completion_fd {
                libc::fcntl(fd, libc::F_SETFD, libc::FD_CLOEXEC);
            }
        }
        let Some((name, test)) = cases.into_iter().find(|(case, _)| *case == name) else {
            fail("unknown terminal case");
        };
        // Use the case name in panic diagnostics as libtest does.
        let failed = std::thread::Builder::new()
            .name(name.to_owned())
            .spawn(test)
            .expect("start terminal test case")
            .join()
            .is_err();
        if let Some(fd) = completion_fd {
            let mut time: libc::timespec = unsafe { std::mem::zeroed() };
            if unsafe { libc::clock_gettime(libc::CLOCK_MONOTONIC, &mut time) } == 0 {
                let mut bytes = [0u8; 16];
                // POSIX timespec fields can be narrower on 32-bit platforms.
                #[allow(clippy::unnecessary_cast)]
                let seconds = time.tv_sec as i64;
                #[allow(clippy::unnecessary_cast)]
                let nanos = time.tv_nsec as i64;
                bytes[..8].copy_from_slice(&seconds.to_ne_bytes());
                bytes[8..].copy_from_slice(&nanos.to_ne_bytes());
                unsafe { libc::write(fd, bytes.as_ptr().cast(), bytes.len()) };
            }
        }
        if failed {
            std::process::exit(101);
        }
        return;
    }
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
    let mut active_cases = ActiveCases(Vec::new());
    let active = &mut active_cases.0;
    let mut exit_order = super::terminal_exit_order::ExitOrder::new();
    let order_fixture = matches!(
        std::env::var("PI_RS_RUNNER_SCENARIO").as_deref(),
        Ok("order" | "order-reversed")
    )
    .then(|| {
        std::path::PathBuf::from(
            std::env::var_os(super::native_libtest::FIXTURE_DIR).expect("fixture directory"),
        )
    });
    let disable_exit_watch =
        order_fixture.is_some() && std::env::var_os("PI_RS_TEST_DISABLE_EXIT_WATCH").is_some();
    let poll_pause = std::env::var("PI_RS_TEST_ORDER_POLL_PAUSE");
    let mut pause_before_poll = order_fixture
        .as_deref()
        .filter(|_| poll_pause.as_deref() == Ok("before"));
    let mut pause_after_first_poll = order_fixture
        .as_deref()
        .filter(|_| poll_pause.as_deref() == Ok("after-first"));
    let mut passed = 0;
    let mut failed = Vec::new();
    let mut successes = Vec::new();
    let mut ignored = 0;
    let signal_handlers = install_signal_handlers();
    let output = {
        let mut stdout = std::io::stdout().lock();
        (|| -> std::io::Result<()> {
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
                            writeln!(
                                stdout,
                                "{}",
                                serde_json::json!({"type":"test", "event":"started", "name":name})
                            )?;
                            writeln!(
                                stdout,
                                "{}",
                                serde_json::json!({"type":"test", "event":"ignored", "name":name})
                            )?;
                        } else if terse {
                            write!(stdout, "{}", styled("i", "33", color))?;
                            stdout.flush()?;
                        } else {
                            writeln!(stdout, "test {name} ... {}", styled("ignored", "33", color))?;
                        }
                        continue;
                    }
                    if json {
                        writeln!(
                            stdout,
                            "{}",
                            serde_json::json!({"type":"test", "event":"started", "name":name})
                        )?;
                    } else if !terse && threads == 1 {
                        write!(stdout, "test {name} ... ")?;
                        stdout.flush()?;
                    }
                    let mut case = RunningCase::spawn(name, nocapture);
                    if let Ok(running) = &mut case {
                        #[cfg(any(target_os = "macos", target_os = "linux"))]
                        if std::env::var_os("PI_RS_TEST_DELAY_EXIT_WATCH").is_some()
                            && name == "b_registration_success"
                        {
                            let first = active[0]
                                .1
                                .as_ref()
                                .expect("first registration case")
                                .child
                                .id();
                            let directory = std::path::PathBuf::from(
                                std::env::var_os("PI_RS_LIBTEST_FIXTURE_DIR")
                                    .expect("fixture directory"),
                            );
                            let deadline = Instant::now() + Duration::from_secs(10);
                            loop {
                                let mut info: libc::siginfo_t = unsafe { std::mem::zeroed() };
                                let result = unsafe {
                                    libc::waitid(
                                        libc::P_PID,
                                        first as libc::id_t,
                                        &mut info,
                                        libc::WEXITED | libc::WNOHANG | libc::WNOWAIT,
                                    )
                                };
                                assert_eq!(result, 0, "inspect first case");
                                if unsafe { info.si_pid() } != 0 {
                                    break;
                                }
                                assert!(Instant::now() < deadline, "first case did not finish");
                                std::thread::sleep(Duration::from_millis(2));
                            }
                            std::fs::write(directory.join("watch_delayed"), b"").unwrap();
                            while !directory.join("allow_watch").exists() {
                                assert!(Instant::now() < deadline, "watch release timed out");
                                std::thread::sleep(Duration::from_millis(2));
                            }
                        }
                        if !disable_exit_watch {
                            running.exit_token = exit_order.watch(running.child.id());
                            if let Some(directory) = &order_fixture
                                && running.exit_token.is_some()
                            {
                                std::fs::write(directory.join(format!("watched-{name}")), b"")
                                    .expect("record exit watcher registration");
                            }
                        }
                        if let Err(error) = running.start() {
                            let _ = running.child.kill();
                            let _ = running.child.wait();
                            case = Err(error);
                        }
                    }
                    active.push((name, case));
                    #[cfg(any(target_os = "macos", target_os = "linux"))]
                    if std::env::var_os("PI_RS_TEST_DELAY_EXIT_WATCH").is_some()
                        && name == "b_registration_success"
                    {
                        let directory = std::path::PathBuf::from(
                            std::env::var_os("PI_RS_LIBTEST_FIXTURE_DIR")
                                .expect("fixture directory"),
                        );
                        let watched_both = active.iter().all(|(_, case)| {
                            case.as_ref().is_ok_and(|case| case.exit_token.is_some())
                        });
                        let status = if watched_both { "watched" } else { "fallback" };
                        std::fs::write(directory.join("watch_registered"), status).unwrap();
                        unsafe { libc::raise(libc::SIGSTOP) };
                    }
                }
                if active.is_empty() || INTERRUPTED.load(Ordering::Relaxed) != 0 {
                    break;
                }
                if let Some(directory) = pause_before_poll.take() {
                    pause_order_poll(directory);
                }
                let Some((name, result)) =
                    next_finished(active, &mut exit_order, &mut pause_after_first_poll)
                else {
                    continue;
                };
                if fail_fast && !result.as_ref().is_ok_and(|(_, status)| status.success()) {
                    cancel_cases(std::mem::take(active));
                    if name == "fail_fast_failure"
                        && std::env::var_os("PI_RS_TEST_INTERRUPT_ON_FAIL_FAST").is_some()
                    {
                        unsafe { libc::raise(libc::SIGINT) };
                    }
                }
                let (ok, output) = result
                    .and_then(|(case, status)| case.output(status))
                    .unwrap_or_else(|error| (false, error.to_string()));
                if fail_fast && !ok && !active.is_empty() {
                    cancel_cases(std::mem::take(active));
                }
                if INTERRUPTED.load(Ordering::Relaxed) != 0 {
                    break;
                }
                record(&mut log, if ok { "ok" } else { "failed" }, name);
                if json {
                    let mut event = serde_json::json!({"type":"test", "name":name, "event":if ok {"ok"} else {"failed"}});
                    if !output.is_empty() && (!ok || args.show_output) {
                        event["stdout"] = output.clone().into();
                    }
                    writeln!(stdout, "{event}")?;
                } else if terse {
                    write!(
                        stdout,
                        "{}",
                        styled(
                            if ok { "." } else { "F" },
                            if ok { "32" } else { "31" },
                            color
                        )
                    )?;
                    stdout.flush()?;
                } else {
                    if threads != 1 {
                        write!(stdout, "test {name} ... ")?;
                    }
                    writeln!(
                        stdout,
                        "{}",
                        styled(
                            if ok { "ok" } else { "FAILED" },
                            if ok { "32" } else { "31" },
                            color
                        )
                    )?;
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
            Ok(())
        })()
    };

    if output.is_err() || INTERRUPTED.load(Ordering::Relaxed) != 0 {
        cancel_cases(std::mem::take(active));
    }
    // At this point no cases are running. Restore signal dispositions before
    // output can block again so a subsequent interrupt terminates the runner.
    finish_signal_handlers(signal_handlers);
    if let Err(error) = output.and_then(|()| {
        let mut stdout = std::io::stdout().lock();
        if json {
            writeln!(
                stdout,
                "{}",
                serde_json::json!({
                    "type":"suite", "event":if failed.is_empty() {"ok"} else {"failed"},
                    "passed":passed, "failed":failed.len(), "ignored":ignored,
                    "measured":0, "filtered_out":filtered, "exec_time":start.elapsed().as_secs_f64()
                })
            )
        } else {
            successes.sort_unstable_by_key(|(name, _)| *name);
            failed.sort_unstable_by_key(|(name, _)| *name);
            write_results(&mut stdout, "successes", &successes)?;
            write_results(&mut stdout, "failures", &failed)?;
            writeln!(
                stdout,
                "\ntest result: {}. {passed} passed; {} failed; {ignored} ignored; 0 measured; {filtered} filtered out; finished in {:.2}s\n",
                styled(
                    if failed.is_empty() { "ok" } else { "FAILED" },
                    if failed.is_empty() { "32" } else { "31" },
                    color
                ),
                failed.len(),
                start.elapsed().as_secs_f64()
            )
        }
    }) {
        let _ = writeln!(std::io::stderr().lock(), "error: {error}");
        std::process::exit(101);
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

fn write_results(
    out: &mut impl Write,
    label: &str,
    results: &[(&str, String)],
) -> std::io::Result<()> {
    if results.is_empty() {
        return Ok(());
    }
    writeln!(out, "\n{label}:")?;
    for (name, output) in results {
        if !output.is_empty() {
            writeln!(out, "\n---- {name} stdout ----\n{output}")?;
        }
    }
    writeln!(out, "\n{label}:")?;
    for (name, _) in results {
        writeln!(out, "    {name}")?;
    }
    Ok(())
}

fn source_location(name: &str) -> (&'static str, usize, usize) {
    for (source, path) in [
        (
            include_str!("../tests/terminal.rs"),
            "crates/coding-agent/tests/terminal.rs",
        ),
        (
            include_str!("terminal_test.rs"),
            "crates/coding-agent/src/terminal_test.rs",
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
