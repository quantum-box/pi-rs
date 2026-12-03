include!("main.rs");

fn main() {
    let resume_token = std::env::var_os(program_resume::TOKEN_ENV);
    if resume_token.is_some() {
        // This is the binary entry point, before the runtime, other threads,
        // or any child process starts. The token must never reach a child.
        unsafe { std::env::remove_var(program_resume::TOKEN_ENV) };
    }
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
            agent_dir_arg::resolve_existing_profile(&pi_rs_workbench::agent_dir())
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
    pi_rs_workbench::mcp_refresh::finish_refreshes();
    mcp_model_content::cleanup_output_files();
    let _ = std::io::stdout().flush();
    let _ = std::io::stderr().flush();
    std::process::exit(code);
}
