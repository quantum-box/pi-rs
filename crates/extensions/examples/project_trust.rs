//! Build with `cargo build -p pi-rs-extensions --example project_trust`.
//! On macOS, install and pin this executable as described in native-parity.md.
use pi_rs_core::{Extension, Result};
use pi_rs_extensions::project_trust::{self, Decision, Event, Vote};
use std::sync::Arc;

struct CompanyPolicy;

impl Extension for CompanyPolicy {
    fn id(&self) -> &str {
        "company-policy"
    }
}

// This example never grants access. Decline configuration in a directory
// named "incoming" and leave all other decisions to the next hook or user.
fn vote(event: &Event) -> Vote {
    let trusted = if event.cwd.ends_with("incoming") {
        Decision::No
    } else {
        Decision::Undecided
    };
    Vote {
        trusted,
        remember: false,
    }
}

fn main() -> Result<()> {
    project_trust::serve(Arc::new(CompanyPolicy), |event| Ok(vote(event)))
}
