//! Application metadata attached to the user entry created by an input.

use serde::{Deserialize, Deserializer, Serialize};
use serde_json::Value;

/// Optional application metadata for a single model-visible input entry.
///
/// `data: None` means the field was omitted; `Some(Value::Null)` preserves an
/// explicitly supplied JSON null. The input is still a single user entry.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct InputEntry {
    pub kind: String,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "present_data"
    )]
    pub data: Option<Value>,
}

/// Binds application metadata to one durable user-message occurrence.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct InputEntryBinding {
    pub message_id: uuid::Uuid,
    pub entry: InputEntry,
    /// True when this occurrence is staged for or committed to the transcript.
    #[serde(default)]
    pub placed: bool,
}

fn present_data<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Option<Value>, D::Error> {
    Value::deserialize(deserializer).map(Some)
}

impl InputEntry {
    /// Check the application kind using the upstream input admission rules.
    /// The `pi.` prefix is reserved by convention. The kind is stored as
    /// metadata on the user occurrence.
    pub fn validate(&self) -> Result<(), InvalidInputEntry> {
        if self.kind.is_empty() {
            return Err(InvalidInputEntry);
        }
        Ok(())
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
#[error("input entry kind must be nonempty")]
pub struct InvalidInputEntry;

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn input_entry_preserves_absent_null_and_json_data() {
        for value in [
            json!({"kind":"app"}),
            json!({"kind":"app","data":null}),
            json!({"kind":"app","data":{"n":1}}),
        ] {
            let entry: InputEntry = serde_json::from_value(value.clone()).unwrap();
            assert_eq!(serde_json::to_value(entry).unwrap(), value);
        }
    }

    #[test]
    fn input_entry_requires_a_nonempty_kind() {
        assert!(
            InputEntry {
                kind: String::new(),
                data: None,
            }
            .validate()
            .is_err()
        );
        // Upstream accepts the pi. prefix and does not trim the kind.
        for kind in [
            "pi.",
            "pi.user",
            "pi.harness.input",
            " ",
            "Pi.user",
            "pi",
            " app ",
        ] {
            assert!(
                InputEntry {
                    kind: kind.into(),
                    data: None,
                }
                .validate()
                .is_ok()
            );
        }
    }
}
