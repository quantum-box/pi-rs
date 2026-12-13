//! Script-local discovery. Pending handles are immutable for the lifetime of
//! one invocation. Never consult a newer registration with the same name.
use super::{
    BTreeMap, BTreeSet, SearchDocument, Value, api_name, describe_tool, json, rank, render_api,
    script_tool_by_name,
};
use futures_util::future::join_all;
use pi_rs_core::{CancellationToken, ExtensionResult, PendingToolNamespace, ToolHost};
use std::sync::Arc;

type Schemas = BTreeMap<String, Arc<Value>>;

pub(super) struct Discovery {
    pub(super) documents: Arc<Vec<SearchDocument>>,
    pub(super) schemas: Arc<Schemas>,
    pub(super) pending: Vec<PendingToolNamespace>,
    pub(super) host: Arc<dyn ToolHost>,
    pub(super) cancellation: CancellationToken,
}

fn target_name(input: &str) -> String {
    let name = api_name(input);
    match name.as_str() {
        "builtin" | "pi" => "builtin".into(),
        _ if name.starts_with("mcp__") => name,
        _ => format!("mcp__{name}"),
    }
}

fn selected(namespace: &PendingToolNamespace, selector: &str, allow_tool: bool) -> bool {
    let wanted = target_name(selector);
    std::iter::once(&namespace.name)
        .chain(&namespace.aliases)
        .any(|alias| {
            let alias = target_name(alias);
            wanted == alias
                || (allow_tool
                    && wanted
                        .strip_prefix(&alias)
                        .is_some_and(|suffix| suffix.starts_with("__")))
        })
}

impl Discovery {
    pub(super) async fn call_pending(
        &self,
        name: &str,
        owner: &str,
        args: Value,
        cancellation: CancellationToken,
    ) -> pi_rs_core::Outcome {
        let Some((handle, member)) =
            self.pending
                .iter()
                .find(|ns| ns.name == owner)
                .and_then(|ns| {
                    let member = name.strip_prefix(owner)?.strip_prefix("__")?;
                    (!member.is_empty()).then_some((ns, member))
                })
        else {
            return pi_rs_core::Outcome::Skipped("unknown pending tool namespace".into());
        };
        self.host
            .call_pending_tool(handle, member, args, cancellation)
            .await
    }

    fn named(&self, op: &str, args: &[Value]) -> BTreeSet<usize> {
        let mut indices = BTreeSet::new();
        let mut select = |selector: &Value, allow_tool: bool| {
            let Some(name) = selector.as_str().filter(|name| !name.trim().is_empty()) else {
                return;
            };
            // An exact, already visible tool must not start any additional waits.
            if allow_tool && self.documents.iter().any(|d| d.tool.name == name) {
                return;
            }
            // A server can have a separator inside its registered name. A
            // more specific server wins over a shared prefix.
            let targets = self
                .pending
                .iter()
                .enumerate()
                .filter(|(_, ns)| selected(ns, name, allow_tool));
            if let Some(longest) = targets.clone().map(|(_, ns)| ns.name.len()).max() {
                indices.extend(
                    targets
                        .filter(|(_, ns)| ns.name.len() == longest)
                        .map(|(i, _)| i),
                );
            }
        };
        match op {
            "api" => {
                for arg in args {
                    if arg.is_object() {
                        select(&arg["namespace"], false);
                    } else {
                        select(arg, true);
                    }
                }
            }
            "search" => {
                if let Some(namespace) = args.get(2) {
                    select(namespace, false);
                }
            }
            "tool" | "namespace" => {
                if let Some(name) = args.first() {
                    select(name, op == "tool");
                }
            }
            _ => {}
        }
        indices
    }

    pub(super) async fn lookup(&self, op: &str, args: &[Value]) -> ExtensionResult<Value> {
        let named = self.named(op, args);
        // Poll the named attempts together. A search across all servers uses
        // only what has arrived, even if another script call is still waiting.
        let waits = named.iter().map(|&index| async move {
            self.host
                .wait_for_tool_namespace(&self.pending[index], self.cancellation.clone())
                .await
        });
        let mut arrivals = named
            .iter()
            .copied()
            .zip(join_all(waits).await)
            .collect::<BTreeMap<_, _>>();
        let mut documents = self.documents.clone();
        let mut schemas = self.schemas.clone();
        let mut connecting = Vec::new();
        let mut known = BTreeSet::new();
        if !self.pending.is_empty() {
            known.extend(self.documents.iter().map(|doc| doc.tool.name.clone()));
        }
        for (i, ns) in self.pending.iter().enumerate() {
            let catalog = if let Some(ready) = arrivals.remove(&i) {
                ready?
            } else {
                match self.host.ready_tool_namespace(ns) {
                    Ok(Some(catalog)) => catalog,
                    Ok(None) => {
                        connecting.push(ns.name.as_str());
                        continue;
                    }
                    Err(_) => continue,
                }
            };
            let prefix = format!("{}__", ns.name);
            for tool in catalog.tools {
                if !tool.name.starts_with(&prefix) || !known.insert(tool.name.clone()) {
                    continue;
                }
                if let Some(schema) = catalog.output_schemas.get(&tool.name) {
                    Arc::make_mut(&mut schemas).insert(tool.name.clone(), schema.clone());
                }
                Arc::make_mut(&mut documents).push(SearchDocument {
                    tool,
                    namespace: ns.name.clone(),
                });
            }
        }
        let namespace = |name: &str| {
            if let Some(ns) = self.pending.iter().find(|ns| selected(ns, name, false)) {
                return ns.name.clone();
            }
            let wanted = target_name(name);
            documents
                .iter()
                .find(|d| api_name(&d.namespace) == wanted)
                .map_or(wanted, |d| d.namespace.clone())
        };
        let text = |i: usize| args.get(i).and_then(Value::as_str).unwrap_or_default();
        let answer = match op {
            "api" => {
                let mut selectors = args.to_vec();
                for selector in &mut selectors {
                    if let Some(value) = selector.get_mut("namespace")
                        && let Some(name) = value.as_str()
                    {
                        *value = Value::String(namespace(name));
                    } else if let Some(name) = selector.as_str()
                        && !documents.iter().any(|d| d.tool.name == name)
                        && self.pending.iter().any(|ns| selected(ns, name, false))
                    {
                        *selector = Value::String(namespace(name));
                    }
                }
                Value::String(render_api_with_pending(
                    &documents,
                    &schemas,
                    &selectors,
                    &connecting,
                ))
            }
            "search" => {
                let limit = args.get(1).and_then(Value::as_f64).unwrap_or(8.0) as usize;
                let within = args
                    .get(2)
                    .and_then(Value::as_str)
                    .filter(|s| !s.is_empty())
                    .map(namespace);
                let found = search(&documents, text(0), within.as_deref(), limit);
                Value::Array(
                    found
                        .into_iter()
                        .map(|d| describe_tool(&d.tool, &schemas))
                        .collect(),
                )
            }
            "tool" => script_tool_by_name(&documents, text(0))
                .map(|tool| describe_tool(tool, &schemas))
                .unwrap_or(Value::Null),
            "namespace" => {
                let name = namespace(text(0));
                let tools: Vec<_> = documents
                    .iter()
                    .filter(|d| d.namespace == name)
                    .map(|d| describe_tool(&d.tool, &schemas))
                    .collect();
                if tools.is_empty() {
                    Value::Null
                } else {
                    json!({"name":name,"tools":tools})
                }
            }
            _ => return Err("unknown discovery operation".into()),
        };
        Ok(answer)
    }
}

fn search(
    documents: &[SearchDocument],
    query: &str,
    namespace: Option<&str>,
    limit: usize,
) -> Vec<SearchDocument> {
    let candidates: Vec<_> = documents
        .iter()
        .filter(|d| namespace.is_none_or(|name| d.namespace == name))
        .cloned()
        .collect();
    rank(query, &candidates, limit)
        .into_iter()
        .map(|(index, _)| candidates[index].clone())
        .collect()
}

fn render_api_with_pending(
    documents: &[SearchDocument],
    schemas: &Schemas,
    selectors: &[Value],
    connecting: &[&str],
) -> String {
    if !selectors
        .iter()
        .any(|selector| selector["query"].is_string())
    {
        return render_api(documents, schemas, selectors);
    }
    let mut blocks = Vec::new();
    let mut previous = 0;
    for (i, selector) in selectors.iter().enumerate() {
        let Some(query) = selector["query"]
            .as_str()
            .map(str::trim)
            .filter(|s| !s.is_empty())
        else {
            continue;
        };
        if previous < i {
            blocks.push(render_api(documents, schemas, &selectors[previous..i]));
        }
        previous = i + 1;
        let within = selector["namespace"].as_str();
        let limit = selector["limit"]
            .as_f64()
            .filter(|n| *n > 0.0)
            .map_or(6, |n| n.ceil() as usize);
        let pending: Vec<_> = connecting
            .iter()
            .copied()
            .filter(|n| within.is_none_or(|w| w == *n))
            .collect();
        let found = search(documents, query, within, limit);
        let suffix = within.map(|name| format!(" in {name}")).unwrap_or_default();
        if found.is_empty() {
            blocks.push(format!("// nothing matches {}{suffix}", json!(query)));
        } else {
            let hits = found
                .iter()
                .map(|d| Value::String(d.tool.name.clone()))
                .collect::<Vec<_>>();
            blocks.push(format!(
                "// best matches for {}{suffix}\n{}",
                json!(query),
                render_api(documents, schemas, &hits)
            ));
        }
        if !pending.is_empty() {
            blocks.push(format!("// not searched, still connecting: {}; look again in a later script, or call a tool by name",pending.join(", ")));
        }
    }
    if previous < selectors.len() {
        blocks.push(render_api(documents, schemas, &selectors[previous..]));
    }
    blocks.join("\n\n")
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::codemode::ScriptTool;
    use pi_rs_core::{Outcome, ScriptToolCatalog, Tool, ToolContext, ToolSpec};
    use std::{sync::Mutex, time::Duration};

    fn spec(name: &str) -> ToolSpec {
        ToolSpec {
            name: name.into(),
            description: "Look up a manual page".into(),
            parameters: json!({"type":"object"}),
        }
    }

    struct Late {
        servers: Vec<PendingToolNamespace>,
        waits: Mutex<Vec<String>>,
        calls: Mutex<Vec<(String, String, Value)>>,
    }

    impl Late {
        fn new() -> Arc<Self> {
            Arc::new(Self {
                servers: ["slow_docs", "other", "failed"]
                    .map(|name| {
                        PendingToolNamespace::new(
                            format!("mcp__{name}"),
                            vec![name.replace('_', "-")],
                        )
                    })
                    .to_vec(),
                waits: Mutex::default(),
                calls: Mutex::default(),
            })
        }

        fn catalog(ns: &PendingToolNamespace) -> ScriptToolCatalog {
            let name = format!("{}__lookup", ns.name);
            ScriptToolCatalog {
                tools: vec![spec(&name), spec(&name), spec("mcp__elsewhere__wrong")],
                output_schemas: BTreeMap::from([(
                    name,
                    Arc::new(json!({"type":"object","properties":{"chapter":{"type":"number"}}})),
                )]),
            }
        }

        async fn run(self: &Arc<Self>, code: &str) {
            let reply = ScriptTool {
                timeout: Some(Duration::from_secs(4)),
            }
            .invoke_transaction(
                json!({"code":code}),
                ToolContext {
                    operation_id: Default::default(),
                    cancellation: Default::default(),
                },
                None,
                self.clone(),
            )
            .await;
            let Outcome::Structured { data, .. } = reply.outcome else {
                panic!("script failed: {:?}", reply.outcome)
            };
            assert_eq!(data["isError"], false, "{data}");
        }
    }

    #[async_trait::async_trait]
    impl ToolHost for Late {
        fn cancellation_safe_calls(&self) -> bool {
            true
        }
        fn tools(&self) -> Vec<ToolSpec> {
            vec![spec("read")]
        }
        fn pending_tool_namespaces(&self) -> Vec<PendingToolNamespace> {
            self.servers.clone()
        }
        fn ready_tool_namespace(
            &self,
            ns: &PendingToolNamespace,
        ) -> ExtensionResult<Option<ScriptToolCatalog>> {
            assert!(self.servers.contains(ns));
            Ok(
                (ns.name != "mcp__failed" && self.waits.lock().unwrap().contains(&ns.name))
                    .then(|| Self::catalog(ns)),
            )
        }
        async fn wait_for_tool_namespace(
            &self,
            ns: &PendingToolNamespace,
            cancel: CancellationToken,
        ) -> ExtensionResult<ScriptToolCatalog> {
            assert!(self.servers.contains(ns));
            self.waits.lock().unwrap().push(ns.name.clone());
            if cancel.is_cancelled() {
                return Err("cancelled".into());
            }
            if ns.name == "mcp__failed" {
                return Err("server unavailable".into());
            }
            Ok(Self::catalog(ns))
        }
        async fn call_pending_tool(
            &self,
            ns: &PendingToolNamespace,
            member: &str,
            args: Value,
            cancel: CancellationToken,
        ) -> Outcome {
            if let Err(e) = self.wait_for_tool_namespace(ns, cancel).await {
                return Outcome::Skipped(e.to_string());
            }
            if member != "lookup" {
                return Outcome::Skipped("member unavailable".into());
            }
            self.calls
                .lock()
                .unwrap()
                .push((ns.name.clone(), member.into(), args));
            Outcome::TextResult {
                output: "arrived".into(),
                details: None,
                is_error: false,
            }
        }
        async fn call(&self, name: &str, _: Value) -> Outcome {
            assert_eq!(name, "read");
            Outcome::TextResult {
                output: "static".into(),
                details: None,
                is_error: false,
            }
        }
    }

    #[tokio::test]
    async fn unscoped_discovery_and_member_access_never_block_on_pending_servers() {
        let host = Late::new();
        host.run(r#"
            const member = tools.mcp.slow_docs.lookup;
            if (typeof member !== "function" || (await member) !== member) throw Error("thenable");
            if (ALL_TOOLS.length !== 1 || ALL_TOOLS[0].name !== "read") throw Error("enumerated");
            if (await tools.read() !== "static") throw Error("builtin");
            if ((await searchTools("manual")).length !== 1) throw Error("search");
            if (!(await api({query:"manual"})).includes("still connecting: mcp__slow_docs")) throw Error("status");
            if ((await describeTool("unknown")) !== undefined) throw Error("unknown");
        "#).await;
        assert!(host.waits.lock().unwrap().is_empty());
        assert!(host.calls.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn named_discovery_returns_only_the_requested_catalog_and_preserves_schemas() {
        let host = Late::new();
        host.run(r#"
            const ns = await describeNamespace("slow-docs");
            if (ns.name !== "mcp__slow_docs" || ns.tools.length !== 1) throw Error("scope");
            if (!ns.tools[0].declaration.includes("chapter")) throw Error("schema");
            if (!(await describeTool("mcp__slow_docs__lookup"))) throw Error("description");
            if ((await searchTools("lookup", {namespace:"slow-docs"})).length !== 1) throw Error("search");
            if ((await searchTools("lookup")).every(x => x.name !== "mcp__slow_docs__lookup")) throw Error("late");
            const all = await api("mcp.slow_docs", {namespace:"slow-docs",query:"lookup"});
            if (!all.includes("lookup") || all.includes("mcp__other")) throw Error(all);
            if (ALL_TOOLS.length !== 1) throw Error("mutated snapshot");
        "#).await;
        let waits = host.waits.lock().unwrap();
        assert!(!waits.is_empty());
        assert!(
            waits.iter().all(|name| name == "mcp__slow_docs"),
            "{waits:?}"
        );
        assert!(host.calls.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn explicit_selectors_share_a_wait_and_nested_calls_retain_their_handle() {
        let host = Late::new();
        host.run(r#"
            const apiText = await api("slow-docs", "mcp__other", "mcp__slow_docs__lookup");
            if (!apiText.includes("mcp__other") || !apiText.includes("mcp__slow_docs")) throw Error(apiText);
            if (await tools.mcp.slow_docs.lookup({n:1}) !== "arrived") throw Error("dotted");
            if (await tools.mcp__other__lookup({n:2}) !== "arrived") throw Error("flat");
        "#).await;
        assert_eq!(
            *host.waits.lock().unwrap(),
            [
                "mcp__slow_docs",
                "mcp__other",
                "mcp__slow_docs",
                "mcp__other"
            ]
        );
        assert_eq!(
            *host.calls.lock().unwrap(),
            [
                ("mcp__slow_docs".into(), "lookup".into(), json!({"n":1})),
                ("mcp__other".into(), "lookup".into(), json!({"n":2})),
            ]
        );
    }

    #[tokio::test]
    async fn failed_discovery_can_be_caught_without_dispatching_or_losing_builtins() {
        let host = Late::new();
        host.run(
            r#"
            let rejected=0;
            for (const task of [
                () => api({namespace:"failed"}),
                () => tools.mcp.failed.lookup(),
                () => tools.mcp.slow_docs.missing()
            ]) {
                try { await task(); } catch (e) {
                    if (!/server unavailable|member unavailable/.test(e.message)) throw e;
                    rejected++;
                }
            }
            if (rejected !== 3 || await tools.read() !== "static") throw Error("recovery");
        "#,
        )
        .await;
        assert!(host.calls.lock().unwrap().is_empty());
        assert!(!host.waits.lock().unwrap().iter().any(|n| n == "mcp__other"));
    }
}
