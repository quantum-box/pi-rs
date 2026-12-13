//! Offline physical space reclamation for a Durable SQLite database.

#[cfg(unix)]
fn main() -> std::process::ExitCode {
    use std::process::ExitCode;

    fn usage() {
        eprintln!("Usage: durable-store-reclaim DATABASE.sqlite");
        eprintln!("Stop the scheduler and all other writers before reclaiming free SQLite pages.");
    }

    let mut args = std::env::args_os().skip(1);
    let (Some(path), None) = (args.next(), args.next()) else {
        usage();
        return ExitCode::from(2);
    };
    if matches!(path.to_str(), Some("--help" | "-h")) {
        usage();
        return ExitCode::SUCCESS;
    }
    match durable_store::owner::reclaim_existing_sqlite_pages(path) {
        Ok(result) => {
            println!(
                "{}",
                serde_json::json!({
                    "pages_before": result.pages_before,
                    "pages_after": result.pages_after,
                    "wal_truncated": result.wal_truncated,
                })
            );
            ExitCode::SUCCESS
        }
        Err(error) => {
            eprintln!("{error}");
            ExitCode::FAILURE
        }
    }
}

#[cfg(not(unix))]
fn main() -> std::process::ExitCode {
    eprintln!("Durable SQLite ownership is supported only on Unix.");
    std::process::ExitCode::FAILURE
}
