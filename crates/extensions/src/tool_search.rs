//! Deferred tool discovery, with ranking adapted from Pi v1.5.0 under MIT.
//! Copyright (c) 2025 Mario Zechner. See ../PI-LICENSE.
#[cfg(test)]
use pi_rs_core::ModelRequest;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, LazyLock};

use pi_rs_core::{
    Extension, ExtensionResult, ExtensionState, Outcome, RequestPurpose, Tool, ToolContext,
    ToolExecution, ToolSpec,
};
use regex::Regex;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use unicode_normalization::UnicodeNormalization;
use unicode_segmentation::UnicodeSegmentation;

const ID: &str = "tool-search";

#[derive(Clone)]
pub struct SearchDocument {
    pub tool: ToolSpec,
    pub namespace: String,
}

/// Hidden tools remain executable, but enter model requests only after discovery.
pub struct ToolSearch {
    catalog: Arc<SearchCatalog>,
}

struct SearchCatalog {
    documents: Vec<SearchDocument>,
    original_names: BTreeMap<String, String>,
    mcp_names: bool,
}

impl ToolSearch {
    pub fn new(documents: Vec<SearchDocument>) -> Self {
        Self::with_original_names(documents, BTreeMap::new())
    }

    /// Index original names keyed by the published tool name. Results and
    /// activation always use the published name.
    pub fn with_original_names(
        documents: Vec<SearchDocument>,
        original_names: BTreeMap<String, String>,
    ) -> Self {
        Self::with_names(documents, original_names, false)
    }

    /// Index registered MCP names. Map each unshortened MCP tool to its published name.
    #[doc(hidden)]
    pub fn with_mcp_names(documents: Vec<SearchDocument>, names: BTreeMap<String, String>) -> Self {
        Self::with_names(documents, names, true)
    }

    fn with_names(
        documents: Vec<SearchDocument>,
        original_names: BTreeMap<String, String>,
        mcp_names: bool,
    ) -> Self {
        Self {
            catalog: Arc::new(SearchCatalog {
                documents,
                original_names,
                mcp_names,
            }),
        }
    }
}
#[derive(Default, Deserialize, Serialize, PartialEq)]
struct SearchState {
    loaded: BTreeSet<String>,
}
fn state(previous: Option<&ExtensionState>) -> ExtensionResult<SearchState> {
    match previous {
        Some(previous) if previous.version == 1 => {
            serde_json::from_value(previous.data.clone()).map_err(|error| error.to_string())
        }
        Some(_) => Err("unsupported tool-search state version".into()),
        None => Ok(SearchState::default()),
    }
}
#[async_trait::async_trait]
impl Extension for ToolSearch {
    fn id(&self) -> &str {
        ID
    }
    fn tools(&self) -> Vec<Arc<dyn Tool>> {
        vec![Arc::new(SearchTool(self.catalog.clone()))]
    }
    fn migrate(
        &self,
        previous: Option<&ExtensionState>,
    ) -> ExtensionResult<Option<ExtensionState>> {
        let current = state(previous)?;
        Ok(previous.is_none().then(|| ExtensionState {
            version: 1,
            data: json!(current),
        }))
    }
    async fn before_request(
        &self,
        request: &mut pi_rs_core::ContextRequest<'_>,
        _: RequestPurpose,
        previous: Option<&ExtensionState>,
    ) -> ExtensionResult<pi_rs_core::ContextChange> {
        let original_tools = request.tools.clone();
        let loaded = state(previous)?.loaded;
        request.tools_mut().retain(|tool| {
            loaded.contains(&tool.name)
                || !self
                    .catalog
                    .documents
                    .iter()
                    .any(|document| document.tool.name == tool.name)
        });
        for document in self
            .catalog
            .documents
            .iter()
            .filter(|document| loaded.contains(&document.tool.name))
        {
            if !request
                .tools
                .iter()
                .any(|tool| tool.name == document.tool.name)
            {
                request.tools_mut().push(document.tool.clone());
            }
        }
        Ok(if request.tools == original_tools {
            pi_rs_core::ContextChange::Unchanged
        } else {
            pi_rs_core::ContextChange::Changed
        })
    }
    fn after_tool(
        &self,
        name: &str,
        outcome: &Outcome,
        previous: Option<&ExtensionState>,
    ) -> ExtensionResult<Option<ExtensionState>> {
        if name != "tool_search" {
            return Ok(None);
        }
        let Outcome::Structured { data, .. } = outcome else {
            return Ok(None);
        };
        let mut current = state(previous)?;
        let before = current.loaded.clone();
        let names: Vec<String> =
            serde_json::from_value(data["loaded"].clone()).map_err(|error| error.to_string())?;
        current.loaded.extend(names.into_iter().filter(|name| {
            self.catalog
                .documents
                .iter()
                .any(|document| document.tool.name == *name)
        }));
        Ok((current.loaded != before).then(|| ExtensionState {
            version: 1,
            data: json!(current),
        }))
    }
}
struct SearchTool(Arc<SearchCatalog>);
#[async_trait::async_trait]
impl Tool for SearchTool {
    fn spec(&self) -> ToolSpec {
        ToolSpec { name: "tool_search".into(), description: "Search deferred tool metadata with BM25 and load matching tools for the next model call. Use this to discover tools that were not provided upfront.".into(), parameters: json!({"type":"object","properties":{"query":{"type":"string","minLength":1},"limit":{"type":"integer","minimum":1}},"required":["query"],"additionalProperties":false}) }
    }
    fn execution(&self) -> ToolExecution {
        ToolExecution::ParallelRead
    }
    async fn invoke(&self, arguments: Value, context: ToolContext) -> Outcome {
        self.invoke_with_state(arguments, context, None).await
    }
    async fn invoke_with_state(
        &self,
        arguments: Value,
        _: ToolContext,
        previous: Option<&ExtensionState>,
    ) -> Outcome {
        let query = arguments["query"].as_str().unwrap_or_default().trim();
        if query.is_empty() {
            return Outcome::Failed("query must not be empty".into());
        }
        let limit = arguments.get("limit").map_or(Some(8), Value::as_u64);
        let Some(limit) = limit.filter(|limit| *limit > 0) else {
            return Outcome::Failed("limit must be a positive integer".into());
        };
        let previous = match state(previous) {
            Ok(state) => state,
            Err(error) => return Outcome::Failed(error),
        };
        let documents: Vec<_> = self
            .0
            .documents
            .iter()
            .filter(|document| !previous.loaded.contains(&document.tool.name))
            .cloned()
            .collect();
        let matches = rank_with_name_normalization(
            query,
            &documents,
            usize::try_from(limit).unwrap_or(usize::MAX),
            |published| self.0.original_names.get(published).map(String::as_str),
            |published| self.0.mcp_names && self.0.original_names.contains_key(published),
        );
        let loaded: Vec<_> = matches
            .iter()
            .map(|(index, _)| documents[*index].tool.name.clone())
            .collect();
        let tools: Vec<_> = matches
            .iter()
            .map(|(index, score)| {
                json!({
                    "name": documents[*index].tool.name,
                    "description": documents[*index].tool.description,
                    "score": score,
                })
            })
            .collect();
        Outcome::Structured {
            data: json!({"tools":tools,"loaded":loaded}),
            attachments: vec![],
        }
    }
}

struct Indexed<'a> {
    name: BTreeSet<String>,
    local: BTreeSet<String>,
    original_name: Option<&'a str>,
    original_local: Option<BTreeSet<String>>,
    counts: BTreeMap<String, usize>,
    length: usize,
    namespace: BTreeSet<String>,
}
/// Return document indices in relevance order, preserving input order for ties.
pub fn rank(query: &str, documents: &[SearchDocument], limit: usize) -> Vec<(usize, f64)> {
    rank_with_original_names(query, documents, limit, |_| None)
}

/// Also index the unshortened name provided for each published name.
pub fn rank_with_original_names<'a>(
    query: &str,
    documents: &[SearchDocument],
    limit: usize,
    original_name: impl Fn(&str) -> Option<&'a str>,
) -> Vec<(usize, f64)> {
    rank_with_name_normalization(query, documents, limit, original_name, |_| false)
}

pub(crate) fn rank_with_name_normalization<'a>(
    query: &str,
    documents: &[SearchDocument],
    limit: usize,
    original_name: impl Fn(&str) -> Option<&'a str>,
    is_mcp: impl Fn(&str) -> bool,
) -> Vec<(usize, f64)> {
    let query_terms: BTreeSet<_> = tokenize(query).into_iter().collect();
    if query_terms.is_empty() || documents.is_empty() || limit == 0 {
        return vec![];
    }
    let local_terms = |name: &str| {
        tokenize(name.rsplit("__").next().unwrap_or_default())
            .into_iter()
            .collect::<BTreeSet<_>>()
    };
    let indexed: Vec<_> = documents
        .iter()
        .map(|document| {
            let mut text = document.tool.description.clone();
            schema_text(&document.tool.parameters, &mut text);
            let tokens = tokenize(&text);
            let mut counts = BTreeMap::new();
            for token in &tokens {
                *counts.entry(token.clone()).or_default() += 1;
            }
            let original_name = original_name(&document.tool.name);
            let mut name: BTreeSet<_> = tokenize(&document.tool.name).into_iter().collect();
            if let Some(original) =
                original_name.filter(|&name| name != document.tool.name.as_str())
            {
                name.extend(tokenize(original));
            }
            Indexed {
                name,
                local: local_terms(&document.tool.name),
                original_name,
                original_local: original_name.map(local_terms),
                counts,
                length: tokens.len(),
                namespace: tokenize(&document.namespace).into_iter().collect(),
            }
        })
        .collect();
    let average = indexed
        .iter()
        .map(|document| document.length)
        .sum::<usize>() as f64
        / indexed.len() as f64;
    let average = if average == 0.0 { 1.0 } else { average };
    let weights: BTreeMap<_, _> = query_terms
        .iter()
        .map(|term| {
            let frequency = indexed
                .iter()
                .filter(|document| {
                    document.name.contains(term)
                        || document.counts.contains_key(term)
                        || document.namespace.contains(term)
                })
                .count() as f64;
            (
                term,
                (1.0 + (indexed.len() as f64 - frequency + 0.5) / (frequency + 0.5)).ln(),
            )
        })
        .collect();
    let full_name_bonus: f64 = weights.values().sum();
    let exact_query = normalize_name(query, false);
    let exact_mcp_query = normalize_name(query, true);
    let exact_suffix = format!("__{exact_query}");
    let exact_mcp_suffix = format!("__{exact_mcp_query}");
    let full_local_name =
        |terms: &BTreeSet<String>| !terms.is_empty() && terms.is_subset(&query_terms);
    let mut matches = Vec::new();
    for (index, document) in indexed.iter().enumerate() {
        let norm = 1.2 * (1.0 - 0.75 + 0.75 * document.length as f64 / average);
        let mut score = 0.0;
        let mut covered = 0usize;
        for term in &query_terms {
            let count = *document.counts.get(term).unwrap_or(&0) as f64;
            let weight = if document.name.contains(term) {
                3.0
            } else {
                0.0
            } + if document.namespace.contains(term) {
                0.5
            } else {
                0.0
            } + count * 2.2 / (count + norm);
            if weight > 0.0 {
                covered += 1;
            }
            score += weights[term] * weight;
        }
        if score == 0.0 {
            continue;
        }
        if full_local_name(&document.local)
            || document
                .original_local
                .as_ref()
                .is_some_and(full_local_name)
        {
            score += full_name_bonus;
        }
        let published = documents[index].tool.name.as_str();
        let mcp = is_mcp(published);
        let (query, suffix) = if mcp {
            (&exact_mcp_query, &exact_mcp_suffix)
        } else {
            (&exact_query, &exact_suffix)
        };
        let exact_name = |name: &str| {
            let name = normalize_name(name, mcp);
            name == *query || name.ends_with(suffix.as_str())
        };
        let exact = exact_name(published)
            || document
                .original_name
                .filter(|&name| name != published)
                .is_some_and(exact_name);
        matches.push((index, score, covered, exact));
    }
    matches.sort_by(|a, b| b.3.cmp(&a.3).then(b.2.cmp(&a.2)).then(b.1.total_cmp(&a.1)));
    matches
        .into_iter()
        .take(limit)
        .map(|(index, score, _, _)| (index, score))
        .collect()
}
fn schema_text(root: &Value, text: &mut String) {
    let mut pending = vec![root];
    let mut referenced = BTreeSet::from([std::ptr::from_ref(root)]);
    while let Some(value) = pending.pop() {
        if let Some(target) = value["$ref"]
            .as_str()
            .and_then(|reference| crate::schema_ref::resolve(root, reference))
            && target.is_object()
            && referenced.insert(std::ptr::from_ref(target))
        {
            pending.push(target);
        }
        if let Some(description) = value["description"].as_str() {
            text.push(' ');
            text.push_str(description);
        }
        if let Some(properties) = value["properties"].as_object() {
            for (name, property) in properties {
                text.push(' ');
                text.push_str(name);
                pending.push(property);
            }
        }
        if let Some(items) = value.get("items") {
            pending.push(items);
        }
        for key in ["anyOf", "oneOf", "allOf"] {
            if let Some(variants) = value[key].as_array() {
                pending.extend(variants);
            }
        }
    }
}
fn normalize_name(name: &str, mcp: bool) -> String {
    // Pi trims with JavaScript's whitespace rules and replaces each invalid
    // UTF-16 code unit. Keep the existing normalization for other tools.
    let name = if mcp {
        name.trim_matches(|ch: char| ch == '\u{feff}' || (ch.is_whitespace() && ch != '\u{85}'))
    } else {
        name.trim()
    };
    let mut normalized = String::with_capacity(name.len());
    for ch in name.to_lowercase().chars() {
        if ch.is_ascii_alphanumeric() || "_$".contains(ch) {
            normalized.push(ch);
        } else {
            let count = if mcp { ch.len_utf16() } else { 1 };
            normalized.extend(std::iter::repeat_n('_', count));
        }
    }
    normalized
}
fn tokenize(text: &str) -> Vec<String> {
    static CAMEL: LazyLock<Regex> = LazyLock::new(|| Regex::new("([a-z0-9])([A-Z])").unwrap());
    static ACRONYM: LazyLock<Regex> = LazyLock::new(|| Regex::new("([A-Z]+)([A-Z][a-z])").unwrap());
    static NON_WORD: LazyLock<Regex> =
        LazyLock::new(|| Regex::new(r"[^\p{L}\p{M}\p{N}]+").unwrap());
    let text: String = text.nfc().collect();
    let text = CAMEL.replace_all(&text, "$1 $2");
    let text = ACRONYM.replace_all(&text, "$1 $2");
    let text = NON_WORD.replace_all(&text.to_lowercase(), " ").into_owned();
    text.unicode_words()
        .filter(|word| {
            ![
                "a", "an", "and", "are", "as", "at", "be", "by", "for", "from", "in", "is", "it",
                "of", "on", "or", "that", "the", "this", "to", "with",
            ]
            .contains(word)
        })
        .map(|word| {
            if !word.is_ascii() {
                return word.into();
            }
            if word.len() > 4 && word.ends_with("ies") {
                return format!("{}y", &word[..word.len() - 3]);
            }
            if word.len() > 4
                && ["ches", "shes", "sses", "xes", "zes"]
                    .iter()
                    .any(|ending| word.ends_with(ending))
            {
                return word[..word.len() - 2].into();
            }
            if word.len() > 3 && word.ends_with('s') && !word.ends_with("ss") {
                return word[..word.len() - 1].into();
            }
            word.into()
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    fn document(name: &str, description: &str) -> SearchDocument {
        SearchDocument {
            tool: ToolSpec {
                name: name.into(),
                description: description.into(),
                parameters: json!({"type":"object"}),
            },
            namespace: "Desktop operations".into(),
        }
    }
    #[test]
    fn indexes_referenced_schema_fields_once_and_skips_unreachable_definitions() {
        let mut tool = document("mcp__ledger__read", "Read ledger");
        tool.tool.parameters = json!({
            "type": "object",
            "properties": {
                "option": {"$ref": "#/$defs/ledger~1entry"},
                "alias": {"$ref": "#/$defs/%6Cedger~1entry"},
                "elsewhere": {"$ref": "https://example.com/#/$defs/unused"}
            },
            "$defs": {
                "ledger/entry": {
                    "description": "Reconciliation",
                    "properties": {"parent": {"$ref": "#"}}
                },
                "unused": {"description": "Inaccessible"}
            }
        });
        let mut indexed = String::new();
        schema_text(&tool.tool.parameters, &mut indexed);
        assert_eq!(indexed.matches("Reconciliation").count(), 1);
        assert!(!indexed.contains("Inaccessible"));
        assert_eq!(rank("reconciliation", &[tool.clone()], 1)[0].0, 0);
        assert!(rank("inaccessible", &[tool], 1).is_empty());
    }

    #[test]
    fn ranking_prefers_coverage_then_exact_names_and_normalizes_identifiers() {
        let documents = [
            document("mcp__desktop__window", "window window window"),
            document(
                "mcp__desktop__screenshot",
                "Capture a screenshot of a window",
            ),
        ];
        assert_eq!(rank("screenshot window", &documents, 8)[0].0, 1);
        assert_eq!(rank("window", &documents, 8)[0].0, 0);
        assert_eq!(
            tokenize("searchIssues HTTPServer"),
            ["search", "issue", "http", "server"]
        );
        assert_eq!(tokenize("cafe\u{301}"), ["café"]);
    }
    #[test]
    fn ranking_matches_and_prefers_original_names_without_changing_result_indices() {
        let server = "s".repeat(54);
        let published = format!("mcp__{}_0123abcd", "s".repeat(50));
        let original = format!("mcp__{server}__get_widget");
        let documents = [
            document("fixture", "Get widget information"),
            document(&published, "Fixture"),
        ];
        let names = BTreeMap::from([(published.clone(), original.clone())]);
        for query in ["get_widget", &original, &published] {
            let matches = rank_with_original_names(query, &documents, 1, |name| {
                names.get(name).map(String::as_str)
            });
            assert_eq!(matches[0].0, 1, "{query}");
        }
        assert_eq!(rank("get_widget", &documents, 1)[0].0, 0);
        assert_eq!(documents[1].tool.name, published);
    }

    #[test]
    fn mcp_exact_names_use_utf16_and_unregistered_names_keep_their_ranking() {
        let short = "mcp__other__get_widget";
        let published = format!("mcp__{}_0123abcd", "s".repeat(50));
        let original = format!("mcp__{}__get__widget", "s".repeat(54));
        let mcp_docs = [document(short, "fixture"), document(&published, "fixture")];
        let names = BTreeMap::from([(short, short), (published.as_str(), original.as_str())]);

        for query in ["get😀widget", "get__widget", "\u{feff}get😀widget\u{feff}"] {
            let matches = rank_with_name_normalization(
                query,
                &mcp_docs,
                1,
                |name| names.get(name).copied(),
                |name| names.contains_key(name),
            );
            assert_eq!(matches[0].0, 1, "{query:?}");
        }

        let local_docs = [
            document("mcp__local__get_widget", "fixture"),
            document("mcp__local__get__widget", "fixture"),
        ];
        assert_eq!(rank("get😀widget", &local_docs, 1)[0].0, 0);
        assert_eq!(rank("get__widget", &local_docs, 1)[0].0, 1);
    }

    struct HiddenTool;
    #[async_trait::async_trait]
    impl Tool for HiddenTool {
        fn spec(&self) -> ToolSpec {
            document("mcp__tickets__read", "Read support tickets").tool
        }
        async fn invoke(&self, _: Value, _: ToolContext) -> Outcome {
            Outcome::Succeeded("ticket".into())
        }
    }
    struct HiddenExtension;
    impl Extension for HiddenExtension {
        fn id(&self) -> &str {
            "tickets"
        }
        fn tools(&self) -> Vec<Arc<dyn Tool>> {
            vec![Arc::new(HiddenTool)]
        }
    }
    struct DiscoveryModel(std::sync::atomic::AtomicUsize);
    #[async_trait::async_trait]
    impl pi_rs_core::Model for DiscoveryModel {
        async fn stream(
            &self,
            request: ModelRequest,
        ) -> pi_rs_core::Result<pi_rs_core::ModelStream> {
            use pi_rs_core::{Message, ModelEvent, ToolCall};
            use std::sync::atomic::Ordering;
            let step = self.0.fetch_add(1, Ordering::SeqCst) % 3;
            assert_eq!(
                request
                    .tools
                    .iter()
                    .any(|tool| tool.name == "mcp__tickets__read"),
                step > 0
            );
            if step == 2 {
                let result = request
                    .messages
                    .iter()
                    .rev()
                    .find_map(|message| match message {
                        Message::Tool { content, .. } => Some(content),
                        _ => None,
                    })
                    .unwrap();
                let result: Value = serde_json::from_str(result).unwrap();
                assert_eq!(result["data"]["loaded"], json!([]));
                return Ok(Box::pin(futures_util::stream::iter([
                    Ok(ModelEvent::Text("done".into())),
                    Ok(ModelEvent::Complete {
                        calls: vec![],
                        usage: None,
                    }),
                ])));
            }
            Ok(Box::pin(futures_util::stream::iter([Ok(
                ModelEvent::Complete {
                    calls: vec![ToolCall {
                        id: format!("search-{step}"),
                        name: "tool_search".into(),
                        arguments: json!({"query":"tickets"}).to_string(),
                    }],
                    usage: None,
                },
            )])))
        }
    }
    #[test]
    fn loaded_tools_follow_the_branch_and_queries_skip_already_loaded_tools() {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        runtime.block_on(async {
            let model = Arc::new(DiscoveryModel(std::sync::atomic::AtomicUsize::new(0)));
            let mut session = pi_rs_core::SessionBuilder::new(model, "discovery")
                .extension(Arc::new(HiddenExtension))
                .unwrap()
                .extension(Arc::new(ToolSearch::new(vec![document(
                    "mcp__tickets__read",
                    "Read support tickets",
                )])))
                .unwrap()
                .in_memory()
                .unwrap();
            let initial = session.journal().unwrap().head();
            assert_eq!(session.prompt("first").await.unwrap(), "done");
            let mut fork = session.fork_at(initial).unwrap();
            assert_eq!(fork.prompt("fork").await.unwrap(), "done");
            fork.close().await.unwrap();
            session.close().await.unwrap();
        });
    }
}
