fn main() {
    let resume_token = std::env::var_os(program_resume::TOKEN_ENV);
    if resume_token.is_some() {
        // This is the binary entry point, before the runtime, other threads,
        // or any child process starts. The token must never reach a child.
        unsafe { std::env::remove_var(program_resume::TOKEN_ENV) };
    }
    if std::env::args_os().nth(1).as_deref()
        == Some(std::ffi::OsStr::new("--internal-edit-preview"))
    {
        let result = (|| -> std::result::Result<(), Box<dyn std::error::Error>> {
            use std::io::{BufRead, Read};
            let (sender, receiver) = std::sync::mpsc::sync_channel(1);
            std::thread::spawn(move || {
                let mut input = std::io::BufReader::new(std::io::stdin());
                let mut request = String::new();
                if input.read_line(&mut request).is_ok() && sender.send(request).is_ok() {
                    let mut buffer = [0; 1];
                    while matches!(input.read(&mut buffer), Ok(n) if n != 0) {}
                }
                #[cfg(unix)]
                unsafe {
                    libc::_exit(1)
                }
                #[cfg(not(unix))]
                std::process::exit(1);
            });
            #[cfg(target_os = "macos")]
            std::thread::spawn(|| {
                loop {
                    let mut usage = std::mem::MaybeUninit::<libc::rusage>::uninit();
                    if unsafe { libc::getrusage(libc::RUSAGE_SELF, usage.as_mut_ptr()) } != 0 {
                        unsafe { libc::_exit(1) }
                    }
                    let usage = unsafe { usage.assume_init() };
                    if usage.ru_maxrss > 256 * 1024 * 1024 {
                        unsafe { libc::_exit(1) }
                    }
                    std::thread::sleep(std::time::Duration::from_millis(10));
                }
            });
            let request = receiver.recv()?;
            let (workspace, args): (PathBuf, Value) = serde_json::from_str(&request)?;
            let result =
                pi_rs_coding_agent::coding::preview_local_edit_with_digest(&workspace, &args);
            serde_json::to_writer(std::io::stdout().lock(), &result)?;
            Ok(())
        })();
        if result.is_err() {
            std::process::exit(1);
        }
        return;
    }
    // Without an installed provider reqwest falls back to ring, which has no
    // post-quantum key exchange. Install it before any client is built.
    let _ = tls_provider().install_default();
    let resume_token = resume_token.and_then(|token| token.into_string().ok());
    let (argv, agent_dir) = match agent_dir_arg::take(std::env::args_os().collect()) {
        Ok(value) => value,
        Err(error) => {
            eprintln!("Error: {error}");
            std::process::exit(1);
        }
    };
    if let Some(path) = &agent_dir {
        // Before the runtime or any worker threads start, make the explicit
        // choice authoritative for native code and inherited child processes.
        unsafe {
            std::env::set_var("PI_RS_HOME", path);
            std::env::set_var("PI_CODING_AGENT_DIR", path);
        }
    }
    let resume_agent_dir = match agent_dir {
        Some(path) => Ok(Some(path)),
        None if std::env::var_os("PI_RS_HOME").is_some()
            || std::env::var_os("PI_CODING_AGENT_DIR").is_some() =>
        {
            agent_dir_arg::resolve_existing_profile(&pi_rs_coding_agent::agent_dir())
                .map(Some)
                .map_err(|error| error.kind())
        }
        None => Ok(None),
    };
    if let Some(code) = run_durable_cli(&argv) {
        std::process::exit(code);
    }
    #[cfg(windows)]
    let code = {
        // Windows executables start with a smaller stack than Unix binaries.
        std::thread::Builder::new()
            .name("pi".into())
            .stack_size(4 * 1024 * 1024)
            .spawn(move || run_cli(resume_token, argv, resume_agent_dir))
            .expect("start Pi runtime thread")
            .join()
            .unwrap_or_else(|panic| std::panic::resume_unwind(panic))
    };
    #[cfg(not(windows))]
    let code = run_cli(resume_token, argv, resume_agent_dir);
    // Detached discovery threads may still be finishing. Wait for any token
    // rotation and prevent another one from starting before process exit.
    let _refreshes = process::stop_new_refreshes();
    pi_rs_coding_agent::mcp_refresh::finish_refreshes();
    mcp_model_content::cleanup_output_files();
    let _ = std::io::stdout().flush();
    let _ = std::io::stderr().flush();
    std::process::exit(code);
}

/// The process-wide TLS provider. It offers the X25519MLKEM768 hybrid first
/// and keeps the classical groups for servers without it.
fn tls_provider() -> rustls::crypto::CryptoProvider {
    rustls::crypto::aws_lc_rs::default_provider()
}

#[cfg(test)]
mod tls_provider_tests {
    #[test]
    fn offers_the_post_quantum_hybrid_first() {
        assert_eq!(
            super::tls_provider().kx_groups[0].name(),
            rustls::NamedGroup::X25519MLKEM768
        );
    }
}

include!("main.rs");
