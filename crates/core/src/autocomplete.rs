//! Native main-editor autocomplete requests and results.
use std::collections::BTreeSet;

use serde::{Deserialize, Serialize};
use serde_json::Value;

const MAX_DRAFT: usize = 128 * 1024;
const MAX_STEPS: usize = 128;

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
        self.text.len() <= MAX_DRAFT && self.text.is_char_boundary(self.cursor)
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
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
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
    /// Continue a serialized delegation. The result is relative to `delegatedCall`.
    #[serde(rename_all = "camelCase")]
    AfterDelegate {
        call: Box<AutocompleteCall>,
        delegated_call: Box<AutocompleteCall>,
        result: Option<Box<AutocompleteReply>>,
        state: Value,
    },
}

impl AutocompleteCall {
    pub fn draft(&self) -> &AutocompleteDraft {
        match self {
            Self::GetSuggestions { draft, .. } | Self::ApplyCompletion { draft, .. } => draft,
            Self::AfterNext { call, .. } | Self::AfterDelegate { call, .. } => call.draft(),
        }
    }

    fn original(&self) -> &Self {
        match self {
            Self::AfterNext { call, .. } | Self::AfterDelegate { call, .. } => call.original(),
            _ => self,
        }
    }

    pub fn valid_input(&self) -> bool {
        self.draft().valid()
            && match self {
                Self::GetSuggestions { .. } => true,
                Self::ApplyCompletion { prefix, item, .. } => prefix.len() <= 4096 && item.valid(),
                _ => false,
            }
    }

    fn accepts_delegated(&self, call: &Self) -> bool {
        call.valid_input()
            && matches!(
                (self.original(), call),
                (Self::GetSuggestions { .. }, Self::GetSuggestions { .. })
                    | (Self::ApplyCompletion { .. }, Self::ApplyCompletion { .. })
            )
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "camelCase")]
pub enum AutocompleteReply {
    /// Call the next provider and then resume this callback with its result.
    Next,
    /// Continue with a different input, then resume with the forwarded result and state.
    Delegate {
        call: Box<AutocompleteCall>,
        #[serde(default)]
        state: Value,
    },
    /// The wrapper returned no suggestions after delegating.
    Empty,
    /// The prefix describes the token being completed, including a virtual token
    /// supplied to a lower provider.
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
            (
                AutocompleteCall::AfterNext { call, .. }
                | AutocompleteCall::AfterDelegate { call, .. },
                _,
            ) => self.valid_for(call),
            (_, Self::Next) => true,
            (
                _,
                Self::Delegate {
                    call: delegated,
                    state,
                },
            ) => {
                call.accepts_delegated(delegated)
                    && serde_json::to_vec(state).is_ok_and(|value| value.len() <= 16 * 1024)
            }
            (AutocompleteCall::GetSuggestions { .. }, Self::Empty) => true,
            (AutocompleteCall::GetSuggestions { .. }, Self::Suggestions { prefix, items }) => {
                prefix.len() <= 4096
                    && !items.is_empty()
                    && items.len() <= 256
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
                    || draft.text.len() - (end - start) + text.len() > MAX_DRAFT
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
                    (cursor - start - text.len())
                        .checked_add(*end)
                        .is_some_and(|offset| draft.text.is_char_boundary(offset))
                }
            }
            _ => false,
        }
    }
}

fn final_reply(reply: &AutocompleteReply, call: &AutocompleteCall) -> bool {
    !matches!(
        reply,
        AutocompleteReply::Next | AutocompleteReply::Delegate { .. }
    ) && reply.valid_for(call)
}

fn project_reply(
    reply: Option<AutocompleteReply>,
    source: &AutocompleteCall,
    target: &AutocompleteCall,
) -> Option<AutocompleteReply> {
    match (reply, target) {
        (
            Some(AutocompleteReply::Edit {
                start,
                end,
                text,
                cursor,
            }),
            _,
        ) => {
            let mut result = source.draft().text.clone();
            result.replace_range(start..end, &text);
            let original = &target.draft().text;
            // Keep unchanged text outside the edit so the editor retains paste markers.
            let left = original
                .chars()
                .zip(result.chars())
                .take_while(|(old, new)| old == new)
                .map(|(ch, _)| ch.len_utf8())
                .sum::<usize>();
            let right = original[left..]
                .chars()
                .rev()
                .zip(result[left..].chars().rev())
                .take_while(|(old, new)| old == new)
                .map(|(ch, _)| ch.len_utf8())
                .sum::<usize>();
            Some(AutocompleteReply::Edit {
                start: left,
                end: original.len() - right,
                text: result[left..result.len() - right].to_owned(),
                cursor,
            })
        }
        (None, AutocompleteCall::GetSuggestions { .. }) => Some(AutocompleteReply::Empty),
        (reply, _) => reply,
    }
}

/// A resolved callback response and whether it is the frontend's unmodified fallback.
pub struct AutocompleteResolution {
    pub reply: AutocompleteReply,
    pub used_original_fallback: bool,
}

/// A frontend fallback with its host-only metadata.
#[doc(hidden)]
pub struct AutocompleteFallback<P> {
    pub reply: AutocompleteReply,
    pub metadata: P,
    pub path_suggestions: bool,
}

/// Host metadata for a fallback reached while resolving a callback chain.
#[doc(hidden)]
pub struct AutocompleteSource<P> {
    pub metadata: P,
    pub from_original_draft: bool,
}

/// Host metadata for suggestion rows and native fallbacks.
#[doc(hidden)]
pub struct AutocompleteProvenance<P> {
    pub sources: Vec<AutocompleteSource<P>>,
    pub path_rows: BTreeSet<usize>,
}

struct SuggestionLookup {
    items: Vec<UiAutocompleteItem>,
    path_rows: BTreeSet<usize>,
    slash_commands: bool,
}

fn path_rows(
    call: &AutocompleteCall,
    reply: &AutocompleteReply,
    lookups: &[SuggestionLookup],
    path_suggestions: bool,
) -> BTreeSet<usize> {
    let AutocompleteReply::Suggestions { items, .. } = reply else {
        return BTreeSet::new();
    };
    let forced = matches!(call, AutocompleteCall::GetSuggestions { force: true, .. });
    let mut retained_paths = BTreeSet::new();
    let mut ordinary_rows = vec![false; items.len()];
    for lookup in lookups {
        let mut claimed = vec![false; items.len()];
        for (index, source) in lookup.items.iter().enumerate() {
            if lookup.path_rows.contains(&index) {
                retained_paths.insert(source.value.as_str());
                continue;
            }
            if !forced {
                continue;
            }
            // A forced request can pass through rows from an ordinary lookup.
            // Match each source row once, including commands with a restored slash.
            let restores_slash = lookup.slash_commands
                && !source.value.starts_with('/')
                && !items.iter().any(|item| item.value == source.value);
            let matched = items.iter().enumerate().rfind(|&(index, item)| {
                !claimed[index]
                    && (item == source
                        || (restores_slash
                            && item.value.strip_prefix('/') == Some(source.value.as_str())
                            && item.label == source.label
                            && item.description == source.description))
            });
            if let Some((index, _)) = matched {
                claimed[index] = true;
                ordinary_rows[index] = true;
            }
        }
    }

    // Callbacks can relabel and reorder rows, and the protocol has no row ID.
    // A retained path makes every row with its value editable. In a forced
    // callback result, only a leading slash can identify an unmatched path.
    items
        .iter()
        .zip(ordinary_rows)
        .enumerate()
        .filter_map(|(index, (item, ordinary))| {
            (path_suggestions
                || retained_paths.contains(item.value.as_str())
                || forced && item.value.starts_with('/') && !ordinary)
                .then_some(index)
        })
        .collect()
}

struct Chain<'a, F> {
    registry: &'a Registry,
    original: &'a AutocompleteCall,
    fallback: F,
    remaining: usize,
    callback_timeout: std::time::Duration,
}

impl<F, Fut, P> Chain<'_, F>
where
    F: Fn(AutocompleteCall) -> Fut + Send + Sync,
    Fut: std::future::Future<Output = Option<AutocompleteFallback<P>>> + Send,
    P: Send,
{
    async fn invoke(
        &mut self,
        provider: &AutocompleteCallback,
        call: &AutocompleteCall,
    ) -> Option<AutocompleteReply> {
        use futures_util::FutureExt;
        self.remaining = self.remaining.checked_sub(1)?;
        let future =
            std::panic::AssertUnwindSafe(self.registry.autocomplete_callback(provider, call))
                .catch_unwind();
        crate::runtime::time::timeout(self.callback_timeout, future)
            .await
            .ok()?
            .ok()?
            .ok()?
    }

    fn run<'a>(
        &'a mut self,
        mut providers: &'a [AutocompleteCallback],
        call: &'a AutocompleteCall,
        use_fallback: bool,
    ) -> futures_util::future::BoxFuture<
        'a,
        Option<(AutocompleteResolution, AutocompleteProvenance<P>)>,
    >
    where
        P: 'a,
    {
        Box::pin(async move {
            while let Some((provider, lower)) = providers.split_last() {
                let Some(mut reply) = self.invoke(provider, call).await else {
                    providers = lower;
                    continue;
                };
                let mut provenance = AutocompleteProvenance {
                    sources: Vec::new(),
                    path_rows: BTreeSet::new(),
                };
                let mut lookups = Vec::new();
                loop {
                    let (forwarded, state) = match reply {
                        AutocompleteReply::Next => {
                            // Discard this callback's earlier lookups before
                            // collecting origins from the next provider.
                            lookups.clear();
                            provenance.sources.clear();
                            (call.clone(), None)
                        }
                        AutocompleteReply::Delegate { call, state } => (*call, Some(state)),
                        reply => {
                            provenance.path_rows = path_rows(call, &reply, &lookups, false);
                            return Some((
                                AutocompleteResolution {
                                    reply,
                                    used_original_fallback: false,
                                },
                                provenance,
                            ));
                        }
                    };
                    let (downstream, mut source) = match self.run(lower, &forwarded, true).await {
                        Some((resolution, source)) => (Some(resolution), source),
                        None => (
                            None,
                            AutocompleteProvenance {
                                sources: Vec::new(),
                                path_rows: BTreeSet::new(),
                            },
                        ),
                    };
                    let forwarded_result = downstream
                        .as_ref()
                        .map(|resolution| &resolution.reply)
                        .filter(|result| !matches!(result, AutocompleteReply::Empty))
                        .cloned()
                        .map(Box::new);
                    let continuation = if let Some(state) = state {
                        AutocompleteCall::AfterDelegate {
                            call: Box::new(call.clone()),
                            delegated_call: Box::new(forwarded.clone()),
                            result: forwarded_result,
                            state,
                        }
                    } else {
                        AutocompleteCall::AfterNext {
                            call: Box::new(call.clone()),
                            result: forwarded_result,
                        }
                    };
                    match self.invoke(provider, &continuation).await {
                        Some(next) => {
                            if let Some(AutocompleteResolution {
                                reply: AutocompleteReply::Suggestions { items, prefix },
                                ..
                            }) = downstream
                            {
                                lookups.push(SuggestionLookup {
                                    items,
                                    path_rows: source.path_rows,
                                    slash_commands: prefix.starts_with('/')
                                        && matches!(
                                            forwarded,
                                            AutocompleteCall::GetSuggestions { force: false, .. }
                                        ),
                                });
                            }
                            provenance.sources.append(&mut source.sources);
                            reply = next;
                        }
                        None => {
                            return if matches!(continuation, AutocompleteCall::AfterDelegate { .. })
                            {
                                let used_original_fallback = forwarded == *call
                                    && downstream
                                        .as_ref()
                                        .is_some_and(|result| result.used_original_fallback);
                                project_reply(
                                    downstream.map(|resolution| resolution.reply),
                                    &forwarded,
                                    call,
                                )
                                .filter(|reply| final_reply(reply, call))
                                .map(|reply| {
                                    (
                                        AutocompleteResolution {
                                            reply,
                                            used_original_fallback,
                                        },
                                        source,
                                    )
                                })
                            } else {
                                downstream.map(|resolution| (resolution, source))
                            };
                        }
                    }
                }
            }
            if use_fallback {
                // An intermediate wrapper can restore the original draft and caret.
                // Compare the fallback input directly with the outermost request.
                let matches_original = match (self.original, call) {
                    (
                        AutocompleteCall::GetSuggestions {
                            draft: original, ..
                        },
                        AutocompleteCall::GetSuggestions { draft, .. },
                    ) => draft == original,
                    (original, call) => call == original,
                };
                (self.fallback)(call.clone())
                    .await
                    .filter(|fallback| final_reply(&fallback.reply, call))
                    .map(|fallback| {
                        let path_rows =
                            path_rows(call, &fallback.reply, &[], fallback.path_suggestions);
                        (
                            AutocompleteResolution {
                                reply: fallback.reply,
                                used_original_fallback: true,
                            },
                            AutocompleteProvenance {
                                sources: vec![AutocompleteSource {
                                    metadata: fallback.metadata,
                                    from_original_draft: matches_original,
                                }],
                                path_rows,
                            },
                        )
                    })
            } else {
                None
            }
        })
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
        self.autocomplete_chain_with(providers, call, |delegated| {
            let fallback = (call == &delegated).then(|| fallback.clone()).flatten();
            std::future::ready(fallback)
        })
        .await
    }

    /// Drive the chain with a frontend that can recompute built-in completions
    /// for each forwarded input. A delegated no-result is distinct from
    /// falling through the outer chain.
    pub async fn autocomplete_chain_with<F, Fut>(
        &self,
        providers: &[AutocompleteCallback],
        call: &AutocompleteCall,
        fallback: F,
    ) -> Option<AutocompleteReply>
    where
        F: Fn(AutocompleteCall) -> Fut + Send + Sync,
        Fut: std::future::Future<Output = Option<AutocompleteReply>> + Send,
    {
        self.autocomplete_resolution_with(providers, call, fallback)
            .await
            .map(|resolution| resolution.reply)
    }

    /// Like `autocomplete_chain_with`, with provenance for legacy presentation behavior.
    pub async fn autocomplete_resolution_with<F, Fut>(
        &self,
        providers: &[AutocompleteCallback],
        call: &AutocompleteCall,
        fallback: F,
    ) -> Option<AutocompleteResolution>
    where
        F: Fn(AutocompleteCall) -> Fut + Send + Sync,
        Fut: std::future::Future<Output = Option<AutocompleteReply>> + Send,
    {
        self.autocomplete_resolution_with_timeout(
            providers,
            call,
            fallback,
            std::time::Duration::from_millis(300),
        )
        .await
    }

    /// Resolve autocomplete with a caller-supplied deadline for each callback.
    pub async fn autocomplete_resolution_with_timeout<F, Fut>(
        &self,
        providers: &[AutocompleteCallback],
        call: &AutocompleteCall,
        fallback: F,
        callback_timeout: std::time::Duration,
    ) -> Option<AutocompleteResolution>
    where
        F: Fn(AutocompleteCall) -> Fut + Send + Sync,
        Fut: std::future::Future<Output = Option<AutocompleteReply>> + Send,
    {
        self.autocomplete_resolution_with_provenance(
            providers,
            call,
            |call| {
                let reply = fallback(call);
                async move {
                    reply.await.map(|reply| AutocompleteFallback {
                        reply,
                        metadata: (),
                        path_suggestions: false,
                    })
                }
            },
            callback_timeout,
        )
        .await
        .map(|(resolution, _)| resolution)
    }

    /// Preserve host metadata from fallbacks the wrapper can return or decorate.
    /// Record which fallbacks match the original draft and caret and which
    /// returned slash rows came from path searches or forced lookups.
    #[doc(hidden)]
    pub async fn autocomplete_resolution_with_provenance<F, Fut, P>(
        &self,
        providers: &[AutocompleteCallback],
        call: &AutocompleteCall,
        fallback: F,
        callback_timeout: std::time::Duration,
    ) -> Option<(AutocompleteResolution, AutocompleteProvenance<P>)>
    where
        F: Fn(AutocompleteCall) -> Fut + Send + Sync,
        Fut: std::future::Future<Output = Option<AutocompleteFallback<P>>> + Send,
        P: Send,
    {
        if !call.valid_input() || providers.len() > 32 {
            return None;
        }
        Chain {
            registry: self,
            original: call,
            fallback,
            remaining: MAX_STEPS,
            callback_timeout,
        }
        .run(providers, call, false)
        .await
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn relative_file_paths_keep_their_origin_through_callback_results() {
        let call = AutocompleteCall::GetSuggestions {
            draft: AutocompleteDraft {
                text: "rep".into(),
                cursor: 3,
            },
            force: true,
        };
        let file = UiAutocompleteItem {
            value: "report.txt".into(),
            label: None,
            description: None,
        };
        let fallback = AutocompleteReply::Suggestions {
            prefix: "rep".into(),
            items: vec![file.clone()],
        };
        let lookup = SuggestionLookup {
            path_rows: path_rows(&call, &fallback, &[], true),
            items: vec![file.clone()],
            slash_commands: false,
        };
        let returned = AutocompleteReply::Suggestions {
            prefix: "rep".into(),
            items: vec![
                UiAutocompleteItem {
                    value: "replace".into(),
                    ..file.clone()
                },
                UiAutocompleteItem {
                    label: Some("Report".into()),
                    ..file
                },
            ],
        };
        assert!(path_rows(&call, &returned, &[], false).is_empty());
        assert_eq!(
            path_rows(&call, &returned, &[lookup], false),
            BTreeSet::from([1])
        );
    }

    #[tokio::test(start_paused = true)]
    async fn stalled_autocomplete_yields_to_the_next_provider_at_the_deadline() {
        struct Providers {
            fallback_at: std::sync::OnceLock<tokio::time::Instant>,
        }

        #[async_trait::async_trait]
        impl crate::Extension for Providers {
            fn id(&self) -> &str {
                "deadline-fixture"
            }

            fn handles_autocomplete(&self) -> bool {
                true
            }

            async fn autocomplete(
                &self,
                key: &str,
                call: &AutocompleteCall,
            ) -> ExtensionResult<Option<AutocompleteReply>> {
                if key == "stalled" {
                    std::future::pending().await
                } else {
                    assert_eq!(key, "next");
                    self.fallback_at.set(tokio::time::Instant::now()).unwrap();
                    Ok(Some(match call {
                        AutocompleteCall::GetSuggestions { .. } => AutocompleteReply::Empty,
                        AutocompleteCall::ApplyCompletion { .. } => AutocompleteReply::Edit {
                            start: 0,
                            end: 1,
                            text: "#right".into(),
                            cursor: 6,
                        },
                        _ => panic!("unexpected callback"),
                    }))
                }
            }
        }

        for call in [
            AutocompleteCall::GetSuggestions {
                draft: AutocompleteDraft {
                    text: "#".into(),
                    cursor: 1,
                },
                force: false,
            },
            AutocompleteCall::ApplyCompletion {
                draft: AutocompleteDraft {
                    text: "#".into(),
                    cursor: 1,
                },
                prefix: "#".into(),
                item: UiAutocompleteItem {
                    value: "#right".into(),
                    label: None,
                    description: None,
                },
            },
        ] {
            let fixture = std::sync::Arc::new(Providers {
                fallback_at: std::sync::OnceLock::new(),
            });
            let mut registry = Registry::default();
            registry.register(fixture.clone()).unwrap();
            let providers = ["next", "stalled"].map(|key| AutocompleteCallback {
                key: key.into(),
                extension: "deadline-fixture".into(),
                triggers: vec![],
            });
            let suggestion_call = matches!(call, AutocompleteCall::GetSuggestions { .. });
            let expected = if suggestion_call {
                AutocompleteReply::Empty
            } else {
                AutocompleteReply::Edit {
                    start: 0,
                    end: 1,
                    text: "#right".into(),
                    cursor: 6,
                }
            };
            // Let Tokio advance to the pending deadlines so the next provider
            // observes when the previous provider actually timed out.
            let started = tokio::time::Instant::now();
            let reply = tokio::time::timeout(
                std::time::Duration::from_millis(301),
                registry.autocomplete_chain(&providers, &call, None),
            )
            .await
            .expect("the stalled callback kept the chain open");
            assert_eq!(reply, Some(expected));
            assert_eq!(
                *fixture.fallback_at.get().expect("next provider was called") - started,
                std::time::Duration::from_millis(300),
                "fallback must run at the callback deadline"
            );
        }
    }

    #[test]
    fn projected_quoted_edits_keep_unchanged_text_outside_the_range() {
        let prefix = r#"@"report.txt"#;
        let value = r#"@"report.txt""#;
        let start = "see ".len();
        let draft = AutocompleteDraft {
            text: r#"see @"report.txt" END"#.into(),
            cursor: start + prefix.len(),
        };
        let item = UiAutocompleteItem {
            value: value.into(),
            label: Some("report.txt".into()),
            description: Some("report.txt".into()),
        };
        let apply = |draft, prefix: &str, item| AutocompleteCall::ApplyCompletion {
            draft,
            prefix: prefix.into(),
            item,
        };
        let original = apply(draft.clone(), prefix, item.clone());
        let decorated = apply(
            draft.clone(),
            prefix,
            UiAutocompleteItem {
                label: Some("Report".into()),
                description: Some("Decorated".into()),
                ..item.clone()
            },
        );
        let cursor = start + value.len() + 1;
        let edit = AutocompleteReply::Edit {
            start,
            end: draft.cursor + 1,
            text: format!("{value} "),
            cursor,
        };
        assert_eq!(
            project_reply(Some(edit), &decorated, &original),
            Some(AutocompleteReply::Edit {
                start: cursor,
                end: cursor,
                text: " ".into(),
                cursor,
            })
        );
    }

    #[test]
    fn projected_full_draft_edits_leave_unchanged_pastes_outside_the_range() {
        // A repeated byte immediately after a paste makes its position
        // ambiguous if a wrapper replaces the entire editor contents.
        let repeated = "x".repeat(1002);
        for (leading, prefix) in [
            (format!("{repeated} "), "#q".into()),
            (format!("{repeated} "), "@q".into()),
            (String::new(), format!("@{repeated}q")),
        ] {
            let text = format!("{leading}{prefix}");
            let value = format!("{}done", prefix.strip_suffix('q').unwrap());
            let draft = AutocompleteDraft {
                cursor: text.len(),
                text,
            };
            let apply = |label: &str| AutocompleteCall::ApplyCompletion {
                draft: draft.clone(),
                prefix: prefix.clone(),
                item: UiAutocompleteItem {
                    value: value.clone(),
                    label: Some(label.into()),
                    description: None,
                },
            };
            let replacement = format!("{leading}{value}");
            let edit = AutocompleteReply::Edit {
                start: 0,
                end: draft.cursor,
                cursor: replacement.len(),
                text: replacement.clone(),
            };
            assert_eq!(
                project_reply(Some(edit), &apply("Decorated"), &apply("Original")),
                Some(AutocompleteReply::Edit {
                    start: draft.cursor - 1,
                    end: draft.cursor,
                    text: "done".into(),
                    cursor: replacement.len(),
                })
            );
        }
    }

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

    #[tokio::test]
    async fn native_autocomplete_continuation_keeps_null_from_rewritten_input() {
        struct Rewriter;

        #[async_trait::async_trait]
        impl crate::Extension for Rewriter {
            fn id(&self) -> &str {
                "rewrite"
            }
            fn handles_autocomplete(&self) -> bool {
                true
            }

            async fn autocomplete(
                &self,
                _: &str,
                call: &AutocompleteCall,
            ) -> ExtensionResult<Option<AutocompleteReply>> {
                match call {
                    AutocompleteCall::GetSuggestions { draft, .. } => {
                        assert_eq!(draft.text, "#original");
                        Ok(Some(AutocompleteReply::Delegate {
                            call: Box::new(AutocompleteCall::GetSuggestions {
                                draft: AutocompleteDraft {
                                    text: "先\n#rewritten RIGHT".into(),
                                    cursor: 14,
                                },
                                force: true,
                            }),
                            state: serde_json::json!({"step":1}),
                        }))
                    }
                    AutocompleteCall::AfterDelegate {
                        call,
                        delegated_call,
                        result,
                        state,
                    } => {
                        assert_eq!(call.draft().text, "#original");
                        assert_eq!(delegated_call.draft().text, "先\n#rewritten RIGHT");
                        assert!(result.is_none());
                        assert_eq!(state, &serde_json::json!({"step":1}));
                        Ok(None)
                    }
                    _ => panic!("unexpected stage"),
                }
            }
        }

        let mut registry = Registry::default();
        registry.register(std::sync::Arc::new(Rewriter)).unwrap();
        let reply = registry
            .autocomplete_chain_with(
                &[AutocompleteCallback {
                    key: "example".into(),
                    extension: "rewrite".into(),
                    triggers: vec![],
                }],
                &AutocompleteCall::GetSuggestions {
                    draft: AutocompleteDraft {
                        text: "#original".into(),
                        cursor: 9,
                    },
                    force: false,
                },
                |call| {
                    assert_eq!(&call.draft().text[..call.draft().cursor], "先\n#rewritten");
                    assert!(matches!(
                        call,
                        AutocompleteCall::GetSuggestions { force: true, .. }
                    ));
                    std::future::ready(None)
                },
            )
            .await;
        assert_eq!(reply, Some(AutocompleteReply::Empty));
    }

    #[tokio::test]
    async fn native_autocomplete_distinguishes_a_provider_reply_from_legacy_fallback() {
        fn suggestions() -> AutocompleteReply {
            AutocompleteReply::Suggestions {
                prefix: "@le".into(),
                items: vec![UiAutocompleteItem {
                    value: "@legacy".into(),
                    label: None,
                    description: None,
                }],
            }
        }

        struct Wrapper;

        #[async_trait::async_trait]
        impl crate::Extension for Wrapper {
            fn id(&self) -> &str {
                "wrapper"
            }
            fn handles_autocomplete(&self) -> bool {
                true
            }

            async fn autocomplete(
                &self,
                key: &str,
                call: &AutocompleteCall,
            ) -> ExtensionResult<Option<AutocompleteReply>> {
                match call {
                    AutocompleteCall::GetSuggestions { .. } if key == "direct" => {
                        Ok(Some(suggestions()))
                    }
                    AutocompleteCall::GetSuggestions { draft, .. }
                        if matches!(key, "force" | "move" | "rewrite") =>
                    {
                        let mut draft = draft.clone();
                        if key == "move" {
                            draft.cursor -= 1;
                        }
                        if key == "rewrite" {
                            draft.text = "@re".into();
                        }
                        Ok(Some(AutocompleteReply::Delegate {
                            call: Box::new(AutocompleteCall::GetSuggestions { draft, force: true }),
                            state: Value::Null,
                        }))
                    }
                    AutocompleteCall::GetSuggestions { .. } if key == "delegate" => {
                        Ok(Some(AutocompleteReply::Delegate {
                            call: Box::new(call.clone()),
                            state: Value::Null,
                        }))
                    }
                    AutocompleteCall::GetSuggestions { .. } => Ok(Some(AutocompleteReply::Next)),
                    AutocompleteCall::AfterNext { result, .. } if key == "return" => {
                        Ok(result.clone().map(|reply| *reply))
                    }
                    _ => Ok(None),
                }
            }
        }

        let mut registry = Registry::default();
        registry.register(std::sync::Arc::new(Wrapper)).unwrap();
        let call = AutocompleteCall::GetSuggestions {
            draft: AutocompleteDraft {
                text: "@le".into(),
                cursor: 3,
            },
            force: false,
        };
        for (keys, legacy, reached_original) in [
            (&["pass"][..], true, true),
            (&["delegate"][..], true, true),
            (&["return"][..], false, true),
            (&["direct"][..], false, false),
            (&["direct", "return"][..], false, false),
            (&["force"][..], false, true),
            (&["force", "return"][..], false, true),
            (&["move", "return"][..], false, false),
            (&["rewrite", "return"][..], false, false),
        ] {
            let providers: Vec<_> = keys
                .iter()
                .map(|key| AutocompleteCallback {
                    key: (*key).into(),
                    extension: "wrapper".into(),
                    triggers: vec![],
                })
                .collect();
            let (result, provenance) = registry
                .autocomplete_resolution_with_provenance(
                    &providers,
                    &call,
                    |call| {
                        std::future::ready(Some(AutocompleteFallback {
                            reply: suggestions(),
                            metadata: call,
                            path_suggestions: false,
                        }))
                    },
                    std::time::Duration::from_millis(300),
                )
                .await
                .unwrap();
            assert_eq!(result.reply, suggestions(), "{keys:?}");
            assert_eq!(result.used_original_fallback, legacy, "{keys:?}");
            let mut expected_source = call.clone();
            if keys.contains(&"force")
                && let AutocompleteCall::GetSuggestions { force, .. } = &mut expected_source
            {
                *force = true;
            }
            assert_eq!(
                provenance
                    .sources
                    .iter()
                    .filter(|entry| entry.from_original_draft)
                    .map(|entry| entry.metadata.clone())
                    .collect::<Vec<_>>(),
                reached_original
                    .then_some(expected_source)
                    .into_iter()
                    .collect::<Vec<_>>(),
                "{keys:?}"
            );
        }
    }
}
