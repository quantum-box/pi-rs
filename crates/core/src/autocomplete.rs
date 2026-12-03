//! Native main-editor autocomplete requests and results.
use serde::{Deserialize, Serialize};

use crate::{ExtensionResult, Registry, UiAutocompleteItem};

/// The editor snapshot for an autocomplete call, including text after the cursor.
/// Offsets are UTF-8 bytes and must fall on a character boundary.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct AutocompleteDraft {
    pub text: String,
    pub cursor: usize,
}

impl AutocompleteDraft {
    pub fn valid(&self) -> bool {
        self.text.len() <= 128 * 1024 && self.text.is_char_boundary(self.cursor)
    }
}

/// Route a registered provider key to a loaded extension.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct AutocompleteCallback {
    pub key: String,
    pub extension: String,
    pub triggers: Vec<char>,
}

impl AutocompleteCallback {
    pub fn valid(&self) -> bool {
        [&self.key, &self.extension].into_iter().all(|field| {
            !field.trim().is_empty() && field.len() <= 128 && !field.chars().any(char::is_control)
        }) && self.triggers.len() <= 32
            && self
                .triggers
                .iter()
                .all(|ch| !ch.is_control() && !ch.is_whitespace())
    }
}

/// The two stages of completion. Returning `None` delegates to the next provider.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(tag = "method", rename_all = "camelCase")]
pub enum AutocompleteCall {
    GetSuggestions {
        draft: AutocompleteDraft,
        force: bool,
    },
    ApplyCompletion {
        draft: AutocompleteDraft,
        prefix: String,
        item: UiAutocompleteItem,
    },
    /// Continue a callback that returned `Next`, after the lower provider has run.
    AfterNext {
        call: Box<AutocompleteCall>,
        result: Option<Box<AutocompleteReply>>,
    },
}

impl AutocompleteCall {
    pub fn draft(&self) -> &AutocompleteDraft {
        match self {
            Self::GetSuggestions { draft, .. } | Self::ApplyCompletion { draft, .. } => draft,
            Self::AfterNext { call, .. } => call.draft(),
        }
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "camelCase")]
pub enum AutocompleteReply {
    /// Call the next provider and then resume this callback with its result.
    Next,
    /// The prefix must be a suffix of the text to the left of the cursor.
    Suggestions {
        prefix: String,
        items: Vec<UiAutocompleteItem>,
    },
    /// Replace one range in the original draft. The cursor refers to the resulting draft.
    Edit {
        start: usize,
        end: usize,
        text: String,
        cursor: usize,
    },
}

impl AutocompleteReply {
    pub fn valid_for(&self, call: &AutocompleteCall) -> bool {
        let draft = call.draft();
        if !draft.valid() {
            return false;
        }
        match (call, self) {
            (AutocompleteCall::AfterNext { .. }, Self::Next) => false,
            (AutocompleteCall::AfterNext { call, .. }, _) => self.valid_for(call),
            (_, Self::Next) => true,
            (AutocompleteCall::GetSuggestions { .. }, Self::Suggestions { prefix, items }) => {
                prefix.len() <= 4096
                    && !items.is_empty()
                    && items.len() <= 256
                    && draft.text[..draft.cursor].ends_with(prefix)
                    && items.iter().all(UiAutocompleteItem::valid)
                    && items
                        .iter()
                        .map(|item| {
                            item.value.len()
                                + item.label.as_deref().map_or(0, str::len)
                                + item.description.as_deref().map_or(0, str::len)
                        })
                        .sum::<usize>()
                        <= 128 * 1024
            }
            (
                AutocompleteCall::ApplyCompletion { .. },
                Self::Edit {
                    start,
                    end,
                    text,
                    cursor,
                },
            ) => {
                if start > end
                    || !draft.text.is_char_boundary(*start)
                    || !draft.text.is_char_boundary(*end)
                    || text.len() > 128 * 1024
                    || text
                        .chars()
                        .any(|ch| ch.is_control() && !matches!(ch, '\n' | '\t'))
                {
                    return false;
                }
                if *cursor < *start {
                    draft.text.is_char_boundary(*cursor)
                } else if *cursor <= start + text.len() {
                    text.is_char_boundary(cursor - start)
                } else {
                    draft
                        .text
                        .is_char_boundary(cursor - start - text.len() + end)
                }
            }
            _ => false,
        }
    }
}

impl Registry {
    pub fn autocomplete_extension_ids(&self) -> impl Iterator<Item = &str> {
        self.extensions
            .iter()
            .filter(|extension| extension.handles_autocomplete())
            .map(|extension| extension.id())
    }

    /// Invoke a single autocomplete callback. The frontend owns registration order,
    /// the built-in continuation, and the lifetime of the draft snapshot.
    pub async fn autocomplete_callback(
        &self,
        provider: &AutocompleteCallback,
        call: &AutocompleteCall,
    ) -> ExtensionResult<Option<AutocompleteReply>> {
        if !provider.valid() || !call.draft().valid() {
            return Err("invalid autocomplete request".into());
        }
        let Some(extension) = self.extensions.iter().find(|extension| {
            extension.id() == provider.extension && extension.handles_autocomplete()
        }) else {
            return Ok(None);
        };
        let reply = extension.autocomplete(&provider.key, call).await?;
        Ok(reply.filter(|reply| reply.valid_for(call)))
    }

    /// Run the chain in registration order, starting with the last registered wrapper.
    /// Return an override if a callback supplies one. The host retains its default on `None`.
    pub async fn autocomplete_chain(
        &self,
        providers: &[AutocompleteCallback],
        call: &AutocompleteCall,
        fallback: Option<AutocompleteReply>,
    ) -> Option<AutocompleteReply> {
        use futures_util::FutureExt;

        async fn invoke(
            registry: &Registry,
            provider: &AutocompleteCallback,
            call: &AutocompleteCall,
        ) -> Option<AutocompleteReply> {
            let future =
                std::panic::AssertUnwindSafe(registry.autocomplete_callback(provider, call))
                    .catch_unwind();
            crate::runtime::time::timeout(std::time::Duration::from_millis(300), future)
                .await
                .ok()?
                .ok()?
                .ok()?
        }

        if matches!(call, AutocompleteCall::AfterNext { .. }) {
            return None;
        }
        let fallback = fallback
            .filter(|reply| !matches!(reply, AutocompleteReply::Next) && reply.valid_for(call));
        let mut wrappers = Vec::new();
        let mut reply = None;
        for provider in providers.iter().rev() {
            match invoke(self, provider, call).await {
                Some(AutocompleteReply::Next) => wrappers.push(provider),
                Some(result) => {
                    reply = Some(result);
                    break;
                }
                None => {}
            }
        }
        for provider in wrappers.into_iter().rev() {
            let continuation = AutocompleteCall::AfterNext {
                call: Box::new(call.clone()),
                result: reply.as_ref().or(fallback.as_ref()).cloned().map(Box::new),
            };
            if let Some(result) = invoke(self, provider, &continuation).await {
                reply = Some(result);
            }
        }
        reply
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn native_autocomplete_edits_validate_utf8_cursor_and_right_side_offsets() {
        let call = AutocompleteCall::ApplyCompletion {
            draft: AutocompleteDraft {
                text: "猫#1 tail".into(),
                cursor: 5,
            },
            prefix: "#1".into(),
            item: UiAutocompleteItem {
                value: "#123".into(),
                label: None,
                description: None,
            },
        };
        let valid = |start, end, cursor| {
            AutocompleteReply::Edit {
                start,
                end,
                text: "犬".into(),
                cursor,
            }
            .valid_for(&call)
        };
        assert!(valid(3, 5, 6));
        assert!(valid(3, 5, 11));
        assert!(!valid(3, 5, 4));
        assert!(!valid(2, 5, 6));
        assert!(!valid(3, 5, usize::MAX));
    }
}
