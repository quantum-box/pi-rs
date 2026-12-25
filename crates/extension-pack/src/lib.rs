//! Rust ports of the example extensions in upstream Pi
//! (`packages/coding-agent/examples/extensions`).
//!
//! None of them is on by default. A host selects one by the same name as the
//! upstream file, for example `pi --extension permission-gate`.
mod ask;
mod notify;
mod permission_gate;
mod protected_paths;
mod question;
mod questionnaire;

#[cfg(test)]
mod testing;

use std::sync::Arc;

use pi_rs_core::Extension;

pub use notify::Notify;
pub use permission_gate::PermissionGate;
pub use protected_paths::ProtectedPaths;
pub use question::Question;
pub use questionnaire::Questionnaire;

type Constructor = fn() -> Arc<dyn Extension>;

const EXTENSIONS: &[(&str, Constructor)] = &[
    ("notify", || Arc::new(Notify)),
    ("permission-gate", || Arc::new(PermissionGate::default())),
    ("protected-paths", || Arc::new(ProtectedPaths)),
    ("question", || Arc::new(Question)),
    ("questionnaire", || Arc::new(Questionnaire)),
];

/// Whether `id` names an extension that vets tool calls. A host runs these
/// after every extension that can still rewrite the arguments.
pub fn is_gate(id: &str) -> bool {
    matches!(id, "permission-gate" | "protected-paths")
}

/// Whether `name` selects an extension of this pack.
pub fn contains(name: &str) -> bool {
    EXTENSIONS.iter().any(|(candidate, _)| *candidate == name)
}

/// Build the extension selected by `name`.
pub fn load(name: &str) -> Option<Arc<dyn Extension>> {
    EXTENSIONS
        .iter()
        .find(|(candidate, _)| *candidate == name)
        .map(|(_, constructor)| constructor())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn each_name_loads_the_extension_with_that_id() {
        for (name, _) in EXTENSIONS {
            assert_eq!(load(name).unwrap().id(), *name);
        }
        assert!(!contains("notes"));
        assert!(load("unknown").is_none());
    }
}
