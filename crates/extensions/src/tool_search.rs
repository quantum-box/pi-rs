//! Deferred tool discovery, with ranking adapted from Pi v1.5.0 under MIT.
//! Copyright (c) 2025 Mario Zechner. See ../PI-LICENSE.
#[cfg(test)]
use pi_rs_core::ModelRequest;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, LazyLock};

use pi_rs_core::{
    Extension, ExtensionResult, ExtensionState, Outcome, PublishedScriptLoadout, RequestPurpose,
    Tool, ToolContext, ToolExecution, ToolSpec,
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
        self.update_tool_declarations(request.tools_mut(), previous)?;
        Ok(if request.tools == original_tools {
            pi_rs_core::ContextChange::Unchanged
        } else {
            pi_rs_core::ContextChange::Changed
        })
    }

    fn update_tool_declarations(
        &self,
        tools: &mut Vec<ToolSpec>,
        previous: Option<&ExtensionState>,
    ) -> ExtensionResult<()> {
        project_declarations(
            tools,
            previous,
            self.catalog.documents.iter().map(|doc| &doc.tool),
        )
    }

    fn update_tool_declarations_with_publications(
        &self,
        tools: &mut Vec<ToolSpec>,
        previous: Option<&ExtensionState>,
        _: Option<&BTreeSet<String>>,
        published: &PublishedScriptLoadout,
    ) -> ExtensionResult<()> {
        let existing = self
            .catalog
            .documents
            .iter()
            .map(|doc| &doc.tool)
            .filter(|spec| !published.tools.contains_key(&spec.name));
        let arrivals = published
            .searchable
            .iter()
            .filter_map(|name| published.tools.get(name).map(|tool| &tool.spec));
        project_declarations(tools, previous, existing.chain(arrivals))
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

fn project_declarations<'a>(
    tools: &mut Vec<ToolSpec>,
    previous: Option<&ExtensionState>,
    documents: impl Iterator<Item = &'a ToolSpec> + Clone,
) -> ExtensionResult<()> {
    let loaded = state(previous)?.loaded;
    tools.retain(|tool| {
        loaded.contains(&tool.name) || !documents.clone().any(|spec| spec.name == tool.name)
    });
    for spec in documents.filter(|spec| loaded.contains(&spec.name)) {
        if !tools.iter().any(|tool| tool.name == spec.name) {
            tools.push(spec.clone());
        }
    }
    Ok(())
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
    fn published_candidate_replaces_stale_search_document_in_projection() {
        let name = "mcp__ledger__read";
        let search = ToolSearch::new(vec![document(name, "Old tool")]);
        let latest = document(name, "Current tool").tool;
        let published = PublishedScriptLoadout {
            tools: BTreeMap::from([(
                name.to_owned(),
                pi_rs_core::PublishedScriptTool {
                    spec: latest.clone(),
                    model_declarable: true,
                    model_selected: true,
                },
            )]),
            searchable: vec![name.to_owned()],
        };
        let restored = ExtensionState {
            version: 1,
            data: json!({"loaded": [name]}),
        };
        // An earlier projection can hide the base declaration before search runs.
        let mut tools = Vec::new();
        search
            .update_tool_declarations_with_publications(
                &mut tools,
                Some(&restored),
                None,
                &published,
            )
            .unwrap();
        assert_eq!(tools, [latest]);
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

    struct HiddenTool(&'static str, &'static str);
    #[async_trait::async_trait]
    impl Tool for HiddenTool {
        fn spec(&self) -> ToolSpec {
            document(self.0, self.1).tool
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
            vec![Arc::new(HiddenTool(
                "mcp__tickets__read",
                "Read support tickets",
            ))]
        }
    }
    struct UnrelatedCodemode;

    impl Extension for UnrelatedCodemode {
        fn id(&self) -> &str {
            "custom-codemode"
        }

        fn tools(&self) -> Vec<Arc<dyn Tool>> {
            vec![Arc::new(Self)]
        }
    }

    #[async_trait::async_trait]
    impl Tool for UnrelatedCodemode {
        fn spec(&self) -> ToolSpec {
            document("codemode", "Unrelated nested-tool runner").tool
        }

        fn reaches_tools(&self) -> bool {
            true
        }

        async fn invoke(&self, _: Value, _: ToolContext) -> Outcome {
            Outcome::Succeeded("unrelated".into())
        }
    }

    struct SameReplyDiscoveryModel {
        real_codemode: bool,
        script_only_after_search: bool,
        existing_tool_script_only: Option<bool>,
    }

    #[async_trait::async_trait]
    impl pi_rs_core::Model for SameReplyDiscoveryModel {
        async fn stream(
            &self,
            request: ModelRequest,
        ) -> pi_rs_core::Result<pi_rs_core::ModelStream> {
            use pi_rs_core::{Message, ModelEvent, ToolCall};

            let name = "mcp__tickets__read";
            let declared = request.tools.iter().any(|tool| tool.name == name);
            let result = |id: &str| {
                request.messages.iter().find_map(|message| match message {
                    Message::Tool {
                        call_id,
                        content,
                        is_error,
                        ..
                    } if call_id == id => Some((content.as_str(), *is_error)),
                    _ => None,
                })
            };
            let read = |id: &str| ToolCall {
                id: id.into(),
                name: name.into(),
                arguments: "{}".into(),
            };

            let hint = (
                "Tool did not start: Tool mcp__tickets__read is not available as a direct tool call: call it from a codemode script, as `await tools.mcp__tickets__read(args)`",
                true,
            );
            let unavailable = (
                "Tool did not start: tool is not registered or advertised",
                true,
            );
            let after_search = if self.script_only_after_search {
                hint
            } else {
                unavailable
            };

            if let Some(script_only) = self.existing_tool_script_only {
                assert!(request.tools.iter().any(|tool| tool.name == "codemode"));
                assert_eq!(
                    request.tools.iter().any(|tool| tool.name == "read"),
                    !script_only,
                );
                if let Some(result) = result("existing") {
                    let expected = if script_only {
                        (
                            "Tool did not start: Tool read is not available as a direct tool call: call it from a codemode script, as `await tools.read(args)`",
                            true,
                        )
                    } else {
                        ("ticket", false)
                    };
                    assert_eq!(result, expected);
                } else {
                    assert!(result("before-search").is_none());
                }
            }

            let events = if let Some(retried) = result("next-request") {
                if self.script_only_after_search {
                    assert!(!declared);
                    assert_eq!(retried, hint);
                    let (output, is_error) = result("script").unwrap();
                    assert!(!is_error && output.contains("ticket"), "{output}");
                } else {
                    assert!(declared);
                    assert_eq!(retried, ("ticket", false));
                }
                vec![
                    Ok(ModelEvent::Text("done".into())),
                    Ok(ModelEvent::Complete {
                        calls: vec![],
                        usage: None,
                    }),
                ]
            } else if let Some(before_search) = result("before-search") {
                assert_eq!(declared, !self.script_only_after_search);
                assert_eq!(
                    before_search,
                    if self.real_codemode {
                        hint
                    } else {
                        unavailable
                    },
                );
                assert_eq!(result("after-search"), Some(after_search));
                let mut calls = vec![read("next-request")];
                if self.script_only_after_search {
                    calls.push(ToolCall {
                        id: "script".into(),
                        name: "codemode".into(),
                        arguments: json!({
                            "code": "return await tools.mcp__tickets__read({})"
                        })
                        .to_string(),
                    });
                }
                vec![Ok(ModelEvent::Complete { calls, usage: None })]
            } else {
                assert!(!declared);
                let mut calls = vec![
                    read("before-search"),
                    ToolCall {
                        id: "search".into(),
                        name: "tool_search".into(),
                        arguments: json!({"query":"tickets"}).to_string(),
                    },
                    read("after-search"),
                ];
                if self.existing_tool_script_only.is_some() {
                    calls.insert(
                        0,
                        ToolCall {
                            id: "existing".into(),
                            name: "read".into(),
                            arguments: "{}".into(),
                        },
                    );
                }
                vec![Ok(ModelEvent::Complete { calls, usage: None })]
            };
            Ok(Box::pin(futures_util::stream::iter(events)))
        }
    }

    #[tokio::test]
    async fn discovery_updates_codemode_advice_according_to_request_hook_order() {
        for (only, search_first) in [(false, true), (true, true), (true, false)] {
            let codemode = Arc::new(crate::codemode::Codemode {
                only,
                ..crate::codemode::Codemode::default()
            });
            check_discovery_advice(codemode, search_first, true, only && search_first).await;
        }
    }

    #[tokio::test]
    async fn discovery_does_not_advise_using_an_unrelated_codemode() {
        check_discovery_advice(Arc::new(UnrelatedCodemode), true, false, false).await;
    }

    async fn check_discovery_advice(
        codemode: Arc<dyn Extension>,
        search_first: bool,
        real_codemode: bool,
        script_only_after_search: bool,
    ) {
        let search: Arc<dyn Extension> = Arc::new(ToolSearch::new(vec![document(
            "mcp__tickets__read",
            "Read support tickets",
        )]));
        let [first, second] = if search_first {
            [search, codemode]
        } else {
            [codemode, search]
        };
        let model = SameReplyDiscoveryModel {
            real_codemode,
            script_only_after_search,
            existing_tool_script_only: None,
        };
        let mut session = pi_rs_core::SessionBuilder::new(Arc::new(model), "fixture")
            .extension(Arc::new(HiddenExtension))
            .unwrap()
            .extension(first)
            .unwrap()
            .extension(second)
            .unwrap()
            .in_memory()
            .unwrap();
        assert_eq!(
            session.prompt("Find and read tickets").await.unwrap(),
            "done"
        );
        session.close().await.unwrap();
    }

    struct AddCodemodeToRequest {
        spec: ToolSpec,
        requests: Arc<std::sync::atomic::AtomicUsize>,
    }

    #[async_trait::async_trait]
    impl Extension for AddCodemodeToRequest {
        fn id(&self) -> &str {
            "add-codemode-to-request"
        }

        fn tools(&self) -> Vec<Arc<dyn Tool>> {
            vec![Arc::new(HiddenTool("read", "Read a ticket"))]
        }

        async fn before_request(
            &self,
            request: &mut pi_rs_core::ContextRequest<'_>,
            _: RequestPurpose,
            _: Option<&ExtensionState>,
        ) -> ExtensionResult<pi_rs_core::ContextChange> {
            self.requests
                .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            assert!(!request.tools.iter().any(|tool| tool.name == "codemode"));
            request.tools_mut().push(self.spec.clone());
            Ok(pi_rs_core::ContextChange::Changed)
        }
    }

    #[tokio::test]
    async fn sdk_added_codemode_applies_only_mode_at_its_request_hook() {
        use std::sync::atomic::{AtomicUsize, Ordering};

        // Search before Codemode can load tools that only mode will hide.
        // Search after Codemode can still load a tool for the next request.
        for (add_first, search_first) in
            [(true, true), (false, true), (true, false), (false, false)]
        {
            let codemode: Arc<dyn Extension> = Arc::new(crate::codemode::Codemode {
                only: true,
                ..crate::codemode::Codemode::default()
            });
            let requests = Arc::new(AtomicUsize::new(0));
            let sdk: Arc<dyn Extension> = Arc::new(AddCodemodeToRequest {
                spec: codemode.tools().pop().unwrap().spec(),
                requests: requests.clone(),
            });
            let search: Arc<dyn Extension> = Arc::new(ToolSearch::new(vec![document(
                "mcp__tickets__read",
                "Read support tickets",
            )]));
            let codemode_extension_id = codemode.id().to_owned();
            let extensions = match (add_first, search_first) {
                (true, true) => [sdk, search, codemode],
                (false, true) => [search, codemode, sdk],
                (true, false) => [sdk, codemode, search],
                (false, false) => [codemode, sdk, search],
            };
            let model = SameReplyDiscoveryModel {
                real_codemode: true,
                script_only_after_search: add_first && search_first,
                existing_tool_script_only: Some(add_first),
            };
            let mut registry = pi_rs_core::Registry::default();
            registry.register(Arc::new(HiddenExtension)).unwrap();
            for extension in extensions {
                registry.register(extension).unwrap();
            }
            registry
                .set_active_tools(["read".into(), "tool_search".into()])
                .unwrap();
            let mut session = pi_rs_core::SessionBuilder::new(Arc::new(model), "fixture")
                .registry(registry)
                .in_memory()
                .unwrap();
            assert_eq!(
                session.prompt("Find and read tickets").await.unwrap(),
                "done"
            );
            assert_eq!(requests.load(Ordering::SeqCst), 3);
            {
                let journal = session.journal().unwrap();
                let reply = journal
                    .records()
                    .iter()
                    .find_map(|record| match &record.event {
                        pi_rs_core::Event::ModelFinished {
                            reply: Some(reply), ..
                        } => Some(reply),
                        _ => None,
                    })
                    .unwrap();
                let encoded = serde_json::to_value(reply).unwrap();
                let reply: pi_rs_core::RecordedReply = serde_json::from_value(encoded).unwrap();
                assert_eq!(
                    reply
                        .request_tool_inputs
                        .get(&codemode_extension_id)
                        .is_some_and(|inputs| inputs.contains("codemode")),
                    add_first,
                );
            }
            session.close().await.unwrap();
        }
    }

    struct RemoveCodemodeFromRequest;

    #[async_trait::async_trait]
    impl Extension for RemoveCodemodeFromRequest {
        fn id(&self) -> &str {
            "remove-codemode-from-request"
        }

        async fn before_request(
            &self,
            request: &mut pi_rs_core::ContextRequest<'_>,
            _: RequestPurpose,
            _: Option<&ExtensionState>,
        ) -> ExtensionResult<pi_rs_core::ContextChange> {
            let tools = request.tools_mut();
            let before = tools.len();
            tools.retain(|tool| tool.name != "codemode");
            assert_eq!(tools.len() + 1, before);
            Ok(pi_rs_core::ContextChange::Changed)
        }
    }

    #[tokio::test]
    async fn sdk_can_remove_codemode_before_its_hook_and_restore_it_afterward() {
        use std::sync::atomic::{AtomicUsize, Ordering};

        let codemode = Arc::new(crate::codemode::Codemode {
            only: true,
            ..crate::codemode::Codemode::default()
        });
        let requests = Arc::new(AtomicUsize::new(0));
        let restore = AddCodemodeToRequest {
            spec: codemode.tools().pop().unwrap().spec(),
            requests: requests.clone(),
        };
        let search = ToolSearch::new(vec![document("mcp__tickets__read", "Read support tickets")]);
        let model = SameReplyDiscoveryModel {
            real_codemode: true,
            script_only_after_search: false,
            existing_tool_script_only: Some(false),
        };
        let mut session = pi_rs_core::SessionBuilder::new(Arc::new(model), "fixture")
            .extension(Arc::new(HiddenExtension))
            .unwrap()
            .extension(Arc::new(search))
            .unwrap()
            .extension(Arc::new(RemoveCodemodeFromRequest))
            .unwrap()
            .extension(codemode)
            .unwrap()
            .extension(Arc::new(restore))
            .unwrap()
            .in_memory()
            .unwrap();

        assert_eq!(
            session.prompt("Find and read tickets").await.unwrap(),
            "done"
        );
        assert_eq!(requests.load(Ordering::SeqCst), 3);
        {
            let journal = session.journal().unwrap();
            let reply = journal
                .records()
                .iter()
                .find_map(|record| match &record.event {
                    pi_rs_core::Event::ModelFinished {
                        reply: Some(reply), ..
                    } => Some(reply),
                    _ => None,
                })
                .unwrap();
            let json = serde_json::to_value(reply).unwrap();
            assert_eq!(json["request_tool_inputs"]["codemode"], json!([]));
            let decoded: pi_rs_core::RecordedReply = serde_json::from_value(json).unwrap();
            assert_eq!(
                decoded.request_tool_inputs.get("codemode"),
                Some(&BTreeSet::new())
            );
        }
        session.close().await.unwrap();
    }

    #[test]
    fn legacy_reply_without_hook_inputs_uses_projected_declarations() {
        let reply: pi_rs_core::RecordedReply = serde_json::from_value(json!({
            "content": "",
            "invocations": [],
            "advertised_tools": ["codemode", "tool_search"],
            "max_output_tokens": 16
        }))
        .unwrap();
        assert!(reply.request_tool_inputs.is_empty());

        let codemode = crate::codemode::Codemode {
            only: true,
            ..crate::codemode::Codemode::default()
        };
        let mut tools = vec![
            codemode.tools().pop().unwrap().spec(),
            document("mcp__tickets__read", "Read support tickets").tool,
        ];
        codemode
            .update_tool_declarations_with_request_inputs(
                &mut tools,
                None,
                reply.request_tool_inputs.get(codemode.id()),
            )
            .unwrap();
        assert_eq!(tools.len(), 1);
        assert_eq!(tools[0].name, "codemode");
    }

    const SDK_HINT_TARGET: &str = "mcp__tickets__read";
    const SECOND_SEARCH_TARGET: &str = "mcp__tickets__list";
    const SDK_HINT: &str = "Retry the ticket lookup on the next request";
    const SDK_ADVISOR: &str = "sdk_advisor";
    const ADVISOR_NAMES: [&str; 2] = ["a_sdk_advisor", SDK_ADVISOR];
    const BEFORE_PROBE: &str = "before_probe";
    const AFTER_PROBE: &str = "after_probe";
    const SCRIPT_HINT: &str = "Tool did not start: Tool mcp__tickets__read is not available as a direct tool call: call it from a codemode script, as `await tools.mcp__tickets__read(args)`";

    #[derive(Default)]
    struct AdviceObservations {
        requests: std::sync::atomic::AtomicUsize,
        loadouts: std::sync::Mutex<Vec<(String, BTreeSet<String>)>>,
    }

    #[derive(Clone, Copy, Debug, PartialEq, Eq)]
    enum RequestAdjustment {
        None,
        FilterTarget,
        FilterAdvisor,
        DiscoverAdvisor,
    }

    struct SdkAdvisors {
        observed: Arc<AdviceObservations>,
        adjustment: RequestAdjustment,
    }

    #[async_trait::async_trait]
    impl Extension for SdkAdvisors {
        fn id(&self) -> &str {
            "sdk-advisors"
        }

        fn tools(&self) -> Vec<Arc<dyn Tool>> {
            let mut tools: Vec<Arc<dyn Tool>> = vec![Arc::new(HiddenTool(
                SECOND_SEARCH_TARGET,
                "List support tickets",
            ))];
            tools
                .extend(ADVISOR_NAMES.map(|name| {
                    Arc::new(SdkAdvisor(name, self.observed.clone())) as Arc<dyn Tool>
                }));
            tools
        }

        async fn before_request(
            &self,
            request: &mut pi_rs_core::ContextRequest<'_>,
            _: RequestPurpose,
            _: Option<&ExtensionState>,
        ) -> ExtensionResult<pi_rs_core::ContextChange> {
            use std::sync::atomic::Ordering;

            self.observed.requests.fetch_add(1, Ordering::SeqCst);
            let original_tools = request.tools.clone();
            let tools = request.tools_mut();
            match self.adjustment {
                RequestAdjustment::FilterTarget => {
                    tools.retain(|tool| tool.name != SDK_HINT_TARGET);
                }
                RequestAdjustment::FilterAdvisor => {
                    assert!(tools.iter().any(|tool| tool.name == SDK_ADVISOR));
                    tools.retain(|tool| tool.name != SDK_ADVISOR);
                }
                _ => {}
            }
            // Restore SDK declarations hidden by native only mode.
            for name in ADVISOR_NAMES {
                if name == SDK_ADVISOR
                    && matches!(
                        self.adjustment,
                        RequestAdjustment::FilterAdvisor | RequestAdjustment::DiscoverAdvisor
                    )
                {
                    continue;
                }
                if !tools.iter().any(|tool| tool.name == name) {
                    tools.push(document(name, "Advise on ticket lookup").tool);
                }
            }
            Ok(if request.tools == original_tools {
                pi_rs_core::ContextChange::Unchanged
            } else {
                pi_rs_core::ContextChange::Changed
            })
        }
    }

    struct SdkAdvisor(&'static str, Arc<AdviceObservations>);

    #[async_trait::async_trait]
    impl Tool for SdkAdvisor {
        fn spec(&self) -> ToolSpec {
            document(self.0, "Advise on ticket lookup").tool
        }

        fn direct_call_error(
            &self,
            name: &str,
            loadout: &pi_rs_core::ToolLoadout<'_>,
        ) -> Option<String> {
            if matches!(name, BEFORE_PROBE | AFTER_PROBE) {
                self.1
                    .loadouts
                    .lock()
                    .unwrap()
                    .push((name.into(), loadout.declared.iter().cloned().collect()));
            }
            (self.0 == SDK_ADVISOR && name == SDK_HINT_TARGET && loadout.declared.contains(name))
                .then(|| SDK_HINT.into())
        }

        async fn invoke(&self, _: Value, _: ToolContext) -> Outcome {
            Outcome::Succeeded(SDK_HINT.into())
        }
    }

    struct SdkAdviceAfterSearch {
        target_in_loadout: bool,
        target_in_request: bool,
        adjustment: RequestAdjustment,
    }

    #[async_trait::async_trait]
    impl pi_rs_core::Model for SdkAdviceAfterSearch {
        async fn stream(
            &self,
            request: ModelRequest,
        ) -> pi_rs_core::Result<pi_rs_core::ModelStream> {
            use pi_rs_core::{Message, ModelEvent, ToolCall};

            assert!(
                request
                    .tools
                    .iter()
                    .any(|tool| tool.name == ADVISOR_NAMES[0])
            );
            let advisor_declared = request.tools.iter().any(|tool| tool.name == SDK_ADVISOR);
            let declared = request
                .tools
                .iter()
                .any(|tool| tool.name == SDK_HINT_TARGET);
            let result = |id: &str| {
                request.messages.iter().find_map(|message| match message {
                    Message::Tool {
                        call_id,
                        content,
                        is_error,
                        ..
                    } if call_id == id => Some((content.as_str(), *is_error)),
                    _ => None,
                })
            };
            let lookup = result("lookup");
            let advisor_in_request = match self.adjustment {
                RequestAdjustment::FilterAdvisor => false,
                RequestAdjustment::DiscoverAdvisor => lookup.is_some(),
                _ => true,
            };
            assert_eq!(advisor_declared, advisor_in_request);
            let events = if let Some((content, is_error)) = lookup {
                assert!(is_error);
                assert_eq!(declared, self.target_in_request);
                assert_eq!(result("initial-lookup"), Some((SCRIPT_HINT, true)));
                if matches!(
                    self.adjustment,
                    RequestAdjustment::FilterAdvisor | RequestAdjustment::DiscoverAdvisor
                ) {
                    assert_eq!(
                        result("direct-advisor"),
                        Some((
                            "Tool did not start: tool is not registered or advertised",
                            true
                        ))
                    );
                }
                assert!(request.messages.iter().any(|message| matches!(
                    message,
                    Message::Tool { call_id, content, is_error: false, .. }
                        if call_id == "search" && content.contains(SDK_HINT_TARGET)
                            && content.contains(SECOND_SEARCH_TARGET)
                )));
                if self.target_in_loadout {
                    assert_eq!(content, format!("Tool did not start: {SDK_HINT}"));
                } else {
                    assert_eq!(content, SCRIPT_HINT);
                }
                vec![
                    Ok(ModelEvent::Text("done".into())),
                    Ok(ModelEvent::Complete {
                        calls: vec![],
                        usage: None,
                    }),
                ]
            } else {
                assert!(!declared);
                assert!(
                    !request
                        .tools
                        .iter()
                        .any(|tool| tool.name == SECOND_SEARCH_TARGET)
                );
                let call = |id: &str, name: &str| ToolCall {
                    id: id.into(),
                    name: name.into(),
                    arguments: "{}".into(),
                };
                let mut calls = vec![
                    call(BEFORE_PROBE, BEFORE_PROBE),
                    call("initial-lookup", SDK_HINT_TARGET),
                    ToolCall {
                        id: "search".into(),
                        name: "tool_search".into(),
                        arguments: json!({"query":"tickets"}).to_string(),
                    },
                    call("lookup", SDK_HINT_TARGET),
                    call(AFTER_PROBE, AFTER_PROBE),
                ];
                if !advisor_in_request {
                    calls.push(call("direct-advisor", SDK_ADVISOR));
                }
                vec![Ok(ModelEvent::Complete { calls, usage: None })]
            };
            Ok(Box::pin(futures_util::stream::iter(events)))
        }
    }

    #[tokio::test]
    async fn advisors_share_the_live_loadout_without_rerunning_request_hooks() {
        use std::sync::atomic::Ordering;

        for (only, search_first, adjustment) in [
            (false, true, RequestAdjustment::None),
            (false, false, RequestAdjustment::None),
            (true, true, RequestAdjustment::None),
            (true, false, RequestAdjustment::None),
            (false, true, RequestAdjustment::FilterTarget),
            (false, true, RequestAdjustment::FilterAdvisor),
            (false, true, RequestAdjustment::DiscoverAdvisor),
        ] {
            let mut documents = vec![
                document(SDK_HINT_TARGET, "Read support tickets"),
                document(SECOND_SEARCH_TARGET, "List support tickets"),
            ];
            if adjustment == RequestAdjustment::DiscoverAdvisor {
                documents.push(document(SDK_ADVISOR, "Advise on ticket lookup"));
            }
            let search: Arc<dyn Extension> = Arc::new(ToolSearch::new(documents));
            let codemode: Arc<dyn Extension> = Arc::new(crate::codemode::Codemode {
                only,
                ..crate::codemode::Codemode::default()
            });
            let [first, second] = if search_first {
                [search, codemode]
            } else {
                [codemode, search]
            };
            let target_in_loadout = !(only && search_first);
            let model = SdkAdviceAfterSearch {
                target_in_loadout,
                target_in_request: target_in_loadout
                    && adjustment != RequestAdjustment::FilterTarget,
                adjustment,
            };
            let observed = Arc::new(AdviceObservations::default());
            let mut session = pi_rs_core::SessionBuilder::new(Arc::new(model), "fixture")
                .extension(Arc::new(HiddenExtension))
                .unwrap()
                .extension(first)
                .unwrap()
                .extension(second)
                .unwrap()
                .extension(Arc::new(SdkAdvisors {
                    observed: observed.clone(),
                    adjustment,
                }))
                .unwrap()
                .in_memory()
                .unwrap();
            assert_eq!(
                session.prompt("Find and read tickets").await.unwrap(),
                "done"
            );
            session.close().await.unwrap();

            assert_eq!(observed.requests.load(Ordering::SeqCst), 2);
            let loadouts = observed.loadouts.lock().unwrap();
            for (probe, targets_declared) in
                [(BEFORE_PROBE, false), (AFTER_PROBE, target_in_loadout)]
            {
                let declarations: Vec<_> = loadouts
                    .iter()
                    .filter(|(name, _)| name == probe)
                    .map(|(_, names)| names)
                    .collect();
                let advisor_in_loadout =
                    probe != BEFORE_PROBE || adjustment != RequestAdjustment::DiscoverAdvisor;
                let expected_count = if advisor_in_loadout { 2 } else { 1 };
                assert_eq!(declarations.len(), expected_count, "{adjustment:?} {probe}");
                assert!(declarations.iter().all(|names| *names == declarations[0]));
                assert!(declarations[0].contains(ADVISOR_NAMES[0]));
                assert_eq!(declarations[0].contains(SDK_ADVISOR), advisor_in_loadout);
                for name in [SDK_HINT_TARGET, SECOND_SEARCH_TARGET] {
                    assert_eq!(
                        declarations[0].contains(name),
                        targets_declared,
                        "{probe} {name}"
                    );
                }
            }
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
