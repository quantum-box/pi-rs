//! Claude Code `Monitor`-style background watcher.
//! Build with `cargo build -p pi-rs-extensions --example monitor`.
//! Load in the interactive terminal with `pi --extension target/debug/examples/monitor`.
use std::sync::Arc;

use pi_rs_core::Result;
use pi_rs_extensions::{Monitor, serve_extension};

fn main() -> Result<()> {
    serve_extension(Arc::new(Monitor))
}
