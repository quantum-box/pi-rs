//! Script-local discovery. Pending handles are immutable for the lifetime of
//! one invocation. Never consult a newer registration with the same name.
use super::{
    BTreeMap, BTreeSet, McpToolPath, SearchDocument, Value, api_name, describe_tool,
    has_mcp_server_prefix, json, mcp_api_owner, mcp_tool_path, rank_with_name_normalization,
    render_api, script_tool_by_name,
};
use futures_util::future::join_all;
use pi_rs_core::{
    CancellationToken, ExtensionResult, PendingToolNamespace, ToolHost, resolve_script_tool_member,
};
use std::sync::{Arc, Mutex};

type Schemas = BTreeMap<String, Arc<Value>>;
pub(super) type ApiToolTargets<'a> = BTreeMap<&'a str, ApiToolTarget<'a>>;

pub(super) enum ApiToolTarget<'a> {
    Scoped {
        owner: Option<&'a str>,
        member: &'a str,
    },
    Owners {
        candidates: BTreeSet<&'a str>,
        pending: BTreeSet<&'a str>,
    },
}

#[derive(Default)]
struct NamedDiscovery<'a> {
    namespaces: BTreeSet<&'a str>,
    api_tool_targets: ApiToolTargets<'a>,
    api_selectors: Vec<Value>,
    scope: Option<String>,
}

#[derive(Clone, Default)]
pub(super) struct Catalog {
    pub(super) documents: Arc<Vec<SearchDocument>>,
    pub(super) schemas: Arc<Schemas>,
    pub(super) original_names: Arc<BTreeMap<String, String>>,
    pub(super) search_names: Arc<BTreeMap<String, String>>,
    pub(super) mcp_names: Arc<BTreeSet<String>>,
    // An attempt that settled cannot later become connecting in this script.
    pub(super) settled_namespaces: Arc<BTreeSet<String>>,
}

impl Catalog {
    fn push(
        &mut self,
        document: SearchDocument,
        schema: Option<&Arc<Value>>,
        original_name: Option<&String>,
        search_name: Option<&String>,
    ) {
        if document.namespace.starts_with("mcp__") {
            Arc::make_mut(&mut self.mcp_names).insert(document.tool.name.clone());
        }
        if let Some(name) = search_name {
            Arc::make_mut(&mut self.search_names).insert(document.tool.name.clone(), name.clone());
        }
        if let Some(original_name) = original_name {
            Arc::make_mut(&mut self.original_names)
                .insert(document.tool.name.clone(), original_name.clone());
        }
        if let Some(schema) = schema {
            Arc::make_mut(&mut self.schemas).insert(document.tool.name.clone(), schema.clone());
        }
        Arc::make_mut(&mut self.documents).push(document);
    }
}

pub(super) struct Lookup {
    pub(super) answer: Value,
    pub(super) published_owners: BTreeMap<String, String>,
    pub(super) published_original_names: BTreeMap<String, String>,
    pub(super) withdrawn_registered: BTreeSet<String>,
}

pub(super) struct Discovery {
    pub(super) registered_names: BTreeSet<String>,
    // The startup catalog plus declarations actually returned to this script.
    pub(super) visible: Mutex<Catalog>,
    pub(super) pending: Vec<PendingToolNamespace>,
    pub(super) host: Arc<dyn ToolHost>,
    pub(super) cancellation: CancellationToken,
}

fn target_name(input: &str) -> String {
    let name = api_name(input);
    if name.starts_with("mcp__") {
        name
    } else {
        format!("mcp__{name}")
    }
}

pub(super) fn tool_member<'a>(name: &'a str, owner: &str) -> Option<&'a str> {
    name.strip_prefix(owner)?
        .strip_prefix("__")
        .filter(|member| !member.is_empty())
}

fn is_builtin_namespace(input: &str) -> bool {
    let name = input.trim();
    name.eq_ignore_ascii_case("builtin") || name.eq_ignore_ascii_case("pi")
}

enum Namespace<'a> {
    One(&'a str),
    Ambiguous,
    Unknown,
}

impl Discovery {
    // A folded match cannot shadow an exact spelling, even when it
    // connected earlier.
    fn namespace<'a>(&'a self, selector: &str, documents: &'a [SearchDocument]) -> Namespace<'a> {
        if is_builtin_namespace(selector) {
            return Namespace::One("builtin");
        }
        let path = selector.trim().replace(['.', '/'], "__");
        let bare = path.strip_prefix("mcp__").unwrap_or(&path);
        let wanted = target_name(selector);
        let mut best = 0;
        let mut names = BTreeSet::new();
        let visible = documents
            .iter()
            .map(|d| d.namespace.as_str())
            .filter(|name| *name != "builtin")
            .collect::<BTreeSet<_>>();
        for (name, aliases) in self
            .pending
            .iter()
            .map(|ns| (ns.name.as_str(), ns.aliases.as_slice()))
            .chain(visible.into_iter().map(|name| (name, &[][..])))
        {
            let rank = if name.strip_prefix("mcp__").unwrap_or(name) == bare {
                3
            } else if aliases
                .iter()
                .any(|a| a == selector.trim() || a.strip_prefix("mcp__").unwrap_or(a) == bare)
            {
                2
            } else if target_name(name) == wanted
                || aliases.iter().any(|a| target_name(a) == wanted)
            {
                1
            } else {
                continue;
            };
            if rank > best {
                names.clear();
                best = rank;
            }
            if rank == best {
                names.insert(name);
            }
        }
        match names.len() {
            0 => Namespace::Unknown,
            1 => Namespace::One(names.pop_first().unwrap()),
            _ => Namespace::Ambiguous,
        }
    }

    // A flat name can belong to either side of an embedded "__". Compare
    // declarations from the captured attempts before invoking any tool.
    async fn flat_owner<'a>(
        &self,
        name: &str,
        owners: &[&'a PendingToolNamespace],
        cancellation: &CancellationToken,
    ) -> ExtensionResult<&'a PendingToolNamespace> {
        let waits = owners.iter().map(|owner| {
            self.host
                .wait_for_tool_namespace(owner, cancellation.clone())
        });
        let catalogs = tokio::select! {
            biased;
            _ = self.cancellation.cancelled() => return Err("cancelled while resolving a tool".into()),
            _ = cancellation.cancelled() => return Err("cancelled while resolving a tool".into()),
            catalogs = join_all(waits) => catalogs,
        };
        let mut registered_owner = None;
        let mut matching_owners = 0;
        let mut folded_owners = 0;
        for (&owner, catalog) in owners.iter().zip(catalogs) {
            let catalog = catalog?;
            let exact = catalog.tools.iter().any(|tool| tool.name == name);
            let declared = catalog.tools.iter().any(|tool| {
                catalog
                    .pre_registration_names
                    .get(&tool.name)
                    .is_some_and(|original| original == name)
            });
            // A published alias can itself collide with another owner's
            // original declaration. An unresolved caller has no binding yet.
            matching_owners += usize::from(exact || declared);
            if matching_owners > 1 {
                return Err(format!("ambiguous tool {name}"));
            }
            if exact {
                registered_owner = Some(owner);
            }
            if matching_owners == 0
                && folded_owners < 2
                && let Some(member) = tool_member(name, &owner.name)
            {
                // Only competing live owners make a folded spelling ambiguous.
                // A single case variant cannot replace a withdrawn flat key.
                let tools = catalog.tools.iter().filter_map(|tool| {
                    tool_member(&tool.name, &owner.name)?;
                    Some((tool.name.as_str(), None, tool))
                });
                folded_owners += usize::from(!matches!(
                    resolve_script_tool_member(&owner.name, member, tools),
                    Ok(None)
                ));
            }
        }
        registered_owner.ok_or_else(|| {
            if matching_owners > 0 || folded_owners > 1 {
                format!("ambiguous namespace for {name}: use an exact flat tool name")
            } else {
                format!("no callable tool named {name}")
            }
        })
    }

    pub(super) async fn call_pending(
        &self,
        name: &str,
        owner: &str,
        flat: bool,
        exact: bool,
        args: Value,
        cancellation: CancellationToken,
    ) -> pi_rs_core::Outcome {
        if cancellation.is_cancelled() || self.cancellation.is_cancelled() {
            return pi_rs_core::Outcome::Skipped("cancelled before nested dispatch".into());
        }
        let Some(handle) = self.pending.iter().find(|ns| ns.name == owner) else {
            return pi_rs_core::Outcome::Skipped("unknown pending tool namespace".into());
        };
        if exact {
            return self
                .host
                .call_pending_tool_exact(handle, name, args, cancellation)
                .await;
        }
        let Some(member) = tool_member(name, &handle.name) else {
            return pi_rs_core::Outcome::Skipped("unknown pending tool alias".into());
        };
        // Compare candidate catalogs only for unresolved flat paths.
        let owners: Vec<_> = self
            .pending
            .iter()
            .filter(|ns| tool_member(name, &ns.name).is_some())
            .collect();
        if flat && owners.len() > 1 {
            let resolve = async {
                let handle = self.flat_owner(name, &owners, &cancellation).await?;
                if cancellation.is_cancelled() || self.cancellation.is_cancelled() {
                    return Err("cancelled before nested dispatch".into());
                }
                Ok((handle, name))
            };
            return self
                .host
                .call_pending_tool_with_resolution(args, cancellation.clone(), Box::pin(resolve))
                .await;
        }
        if cancellation.is_cancelled() || self.cancellation.is_cancelled() {
            return pi_rs_core::Outcome::Skipped("cancelled before nested dispatch".into());
        }
        self.host
            .call_pending_tool(handle, member, args, cancellation)
            .await
    }

    fn tool_owners<'a>(
        &'a self,
        selector: &str,
        documents: &'a [SearchDocument],
    ) -> BTreeSet<&'a str> {
        let path = selector.trim().replace(['.', '/'], "__");
        let bare = match path.split_at_checked("mcp__".len()) {
            Some((prefix, rest)) if prefix.eq_ignore_ascii_case("mcp__") => rest,
            _ => &path,
        };
        let wanted = target_name(selector);
        let mut matches = BTreeMap::<_, (u8, BTreeSet<&str>)>::new();
        let mut consider = |spelling: &str, owner: &'a str, exact_rank| {
            let normalized = target_name(spelling);
            let spelling = spelling.strip_prefix("mcp__").unwrap_or(spelling);
            if tool_member(&wanted, &normalized).is_none() {
                return;
            }
            let exact = tool_member(bare, spelling).is_some();
            let rank = if exact { exact_rank } else { 1 };
            // Rank matches at each possible server/member boundary. A name
            // can have several owners when either side includes "__".
            let (best, owners) = matches.entry(normalized).or_default();
            if rank > *best {
                *best = rank;
                owners.clear();
            }
            if rank == *best {
                owners.insert(owner);
            }
        };
        for ns in &self.pending {
            consider(&ns.name, &ns.name, 3);
            for alias in &ns.aliases {
                consider(alias, &ns.name, 2);
            }
        }
        for doc in documents {
            if doc.namespace != "builtin" {
                consider(&doc.namespace, &doc.namespace, 3);
            }
        }
        matches
            .into_values()
            .flat_map(|(_, owners)| owners)
            .collect()
    }

    fn scoped_api_owner<'a>(
        &'a self,
        documents: &'a [SearchDocument],
        server: &str,
        member: &str,
        grouped: bool,
    ) -> Option<&'a str> {
        let owners = self
            .pending
            .iter()
            .map(|ns| ns.name.as_str())
            .chain(documents.iter().map(|doc| doc.namespace.as_str()))
            .filter(|owner| owner.starts_with("mcp__"));
        if grouped {
            let joined = format!("{server}__{}", member.replace(['.', '/'], "__"));
            if server.starts_with('_')
                || server.ends_with('_')
                || owners.clone().any(|owner| {
                    let owner = owner.strip_prefix("mcp__").unwrap_or(owner);
                    owner.contains("__") && has_mcp_server_prefix(&joined, owner)
                })
            {
                return None;
            }
        }
        mcp_api_owner(owners, server)
    }

    fn named<'a>(
        &'a self,
        op: &str,
        args: &'a [Value],
        documents: &'a [SearchDocument],
    ) -> NamedDiscovery<'a> {
        let mut named = NamedDiscovery::default();
        let mut select = |name: &'a str, allow_tool: bool| {
            // An exact, already visible tool must not start any additional waits.
            if allow_tool && documents.iter().any(|d| d.tool.name == name) {
                return None;
            }
            if op == "api"
                && allow_tool
                && let Some(McpToolPath::Scoped {
                    server,
                    member,
                    grouped,
                }) = mcp_tool_path(documents, name)
            {
                let owner = self.scoped_api_owner(documents, server, member, grouped);
                named.namespaces.extend(owner);
                named
                    .api_tool_targets
                    .insert(name, ApiToolTarget::Scoped { owner, member });
                return None;
            }
            // describeTool asks for a tool even if a server has exactly
            // the same name. Only namespace selectors can consume that name.
            let target = if op == "tool" {
                Namespace::Unknown
            } else {
                self.namespace(name, documents)
            };
            match target {
                Namespace::One(target) => {
                    named.namespaces.insert(target);
                    Some(target.to_owned())
                }
                Namespace::Unknown if allow_tool => {
                    let owners = self.tool_owners(name, documents);
                    named.namespaces.extend(owners.iter().copied());
                    if op == "api" && !owners.is_empty() {
                        let pending = self
                            .pending
                            .iter()
                            .map(|ns| ns.name.as_str())
                            .filter(|owner| owners.contains(owner))
                            .collect();
                        named.api_tool_targets.insert(
                            name,
                            ApiToolTarget::Owners {
                                candidates: owners,
                                pending,
                            },
                        );
                    }
                    None
                }
                Namespace::Ambiguous => Some(name.trim().to_owned()),
                Namespace::Unknown => Some(target_name(name)),
            }
        };
        match op {
            "api" => {
                for arg in args {
                    // Decide whether a string names a namespace or a tool
                    // before another lookup can publish an exact tool name.
                    let mut selector = arg.clone();
                    if let Some(name) = arg.get("namespace").and_then(Value::as_str) {
                        selector["namespace"] = json!(select(name, false));
                    } else if let Some(namespace) = arg.as_str().and_then(|name| select(name, true))
                    {
                        selector = json!({"namespace":namespace});
                    }
                    named.api_selectors.push(selector);
                }
            }
            "search" => {
                named.scope = args
                    .get(2)
                    .and_then(Value::as_str)
                    .filter(|name| !name.is_empty())
                    .and_then(|name| select(name, false));
            }
            "namespace" => {
                let name = args.first().and_then(Value::as_str).unwrap_or_default();
                named.scope = select(name, false);
            }
            "tool" => {
                if let Some(name) = args.first().and_then(Value::as_str) {
                    select(name, true);
                }
            }
            _ => {}
        }
        named
    }

    pub(super) async fn lookup(&self, op: &str, args: &[Value]) -> ExtensionResult<Lookup> {
        let before_wait = self
            .visible
            .lock()
            .expect("visible script tools")
            .documents
            .clone();
        let NamedDiscovery {
            namespaces,
            api_tool_targets,
            api_selectors,
            scope,
        } = self.named(op, args, &before_wait);
        let named: Vec<_> = self
            .pending
            .iter()
            .enumerate()
            .filter(|(_, ns)| namespaces.contains(ns.name.as_str()))
            .map(|(i, _)| i)
            .collect();
        // Poll the named attempts together. A search across all servers uses
        // only what has arrived, even if another script call is still waiting.
        let waits = named.iter().map(|&index| async move {
            self.host
                .wait_for_tool_namespace(&self.pending[index], self.cancellation.clone())
                .await
        });
        let waited = tokio::select! {
            biased;
            _ = self.cancellation.cancelled() => None,
            results = join_all(waits) => Some(results),
        };
        let Some(waited) = waited.filter(|_| !self.cancellation.is_cancelled()) else {
            return Err("cancelled while waiting for tools".into());
        };
        // A concurrent discovery may have exposed another name while we waited.
        let mut visible = self.visible.lock().expect("visible script tools");
        // A successful wait may already be superseded. Remember that it
        // settled and use the current catalog to decide what is callable.
        let settled = Arc::make_mut(&mut visible.settled_namespaces);
        for (index, result) in named.into_iter().zip(waited) {
            if result.is_ok() {
                settled.insert(self.pending[index].name.clone());
            }
        }
        let (catalog, connecting, withdrawn_registered) = self.with_arrivals(&mut visible);
        let Catalog {
            documents,
            schemas,
            original_names,
            search_names,
            ..
        } = &catalog;
        let known: BTreeSet<_> = visible
            .documents
            .iter()
            .map(|doc| doc.tool.name.as_str())
            .collect();
        let arrived: Vec<_> = documents
            .iter()
            .filter(|doc| !known.contains(doc.tool.name.as_str()))
            .collect();

        // Only names in the answer become visible to this script.
        let mut shown = BTreeSet::new();
        let mut record_name = |name: &str| {
            shown.insert(name.to_owned());
        };
        let text = |i: usize| args.get(i).and_then(Value::as_str).unwrap_or_default();
        let answer = match op {
            "api" => Value::String(render_api_with_pending(
                &catalog,
                &api_selectors,
                &api_tool_targets,
                &connecting,
                &mut record_name,
            )),
            "search" => {
                let limit = args.get(1).and_then(Value::as_f64).unwrap_or(8.0) as usize;
                let found = search(&catalog, text(0), scope.as_deref(), limit);
                Value::Array(
                    found
                        .into_iter()
                        .map(|d| {
                            record_name(&d.tool.name);
                            json!({"name":d.tool.name,"description":d.tool.description})
                        })
                        .collect(),
                )
            }
            "tool" => script_tool_by_name(documents, text(0))
                .map(|tool| {
                    record_name(&tool.name);
                    describe_tool(tool, schemas)
                })
                .unwrap_or(Value::Null),
            "namespace" => {
                let tools: Vec<_> = documents
                    .iter()
                    .filter(|d| scope.as_deref() == Some(d.namespace.as_str()))
                    .map(|d| {
                        record_name(&d.tool.name);
                        describe_tool(&d.tool, schemas)
                    })
                    .collect();
                if tools.is_empty() {
                    Value::Null
                } else {
                    json!({"name":scope,"tools":tools})
                }
            }
            _ => return Err("unknown discovery operation".into()),
        };
        for doc in arrived {
            if shown.contains(&doc.tool.name) {
                visible.push(
                    doc.clone(),
                    schemas.get(&doc.tool.name),
                    original_names.get(&doc.tool.name),
                    search_names.get(&doc.tool.name),
                );
            }
        }
        // Include the full visible set so JavaScript can drop withdrawn
        // names from alias matching without changing its startup exports.
        let published_owners: BTreeMap<_, _> = visible
            .documents
            .iter()
            .filter(|doc| !self.registered_names.contains(&doc.tool.name))
            .map(|doc| (doc.tool.name.clone(), doc.namespace.clone()))
            .collect();
        let published_original_names = published_owners
            .keys()
            .filter_map(|name| {
                let original = visible.original_names.get(name)?;
                Some((name.clone(), original.clone()))
            })
            .collect();
        Ok(Lookup {
            answer,
            published_owners,
            published_original_names,
            withdrawn_registered: withdrawn_registered
                .intersection(&self.registered_names)
                .cloned()
                .collect(),
        })
    }

    pub(super) fn withdrawn_visible_tools(&self) -> BTreeSet<String> {
        let withdrawn = self.host.withdrawn_script_mcp_tools();
        if withdrawn.is_empty() {
            return withdrawn;
        }
        self.visible
            .lock()
            .expect("visible script tools")
            .documents
            .iter()
            .map(|doc| &doc.tool.name)
            .filter(|name| withdrawn.contains(*name))
            .cloned()
            .collect()
    }

    pub(super) fn snapshot_startup(
        &mut self,
    ) -> (Arc<Vec<SearchDocument>>, Arc<BTreeMap<String, String>>) {
        let mut initial = self
            .visible
            .get_mut()
            .expect("visible script tools")
            .clone();
        let (startup, _, _) = self.with_arrivals(&mut initial);
        let result = (startup.documents.clone(), startup.original_names.clone());
        *self.visible.get_mut().expect("visible script tools") = startup;
        result
    }

    fn with_arrivals(&self, visible: &mut Catalog) -> (Catalog, Vec<&str>, BTreeSet<String>) {
        let mut connecting = Vec::new();
        let settled = Arc::make_mut(&mut visible.settled_namespaces);
        let mut catalogs = Vec::new();
        for ns in &self.pending {
            match self.host.ready_tool_namespace(ns) {
                Ok(Some(_)) => {
                    settled.insert(ns.name.clone());
                    catalogs.push(ns);
                }
                Ok(None) if !settled.contains(&ns.name) => connecting.push(ns.name.as_str()),
                Ok(None) => {}
                Err(_) => {
                    settled.insert(ns.name.clone());
                }
            }
        }

        // A readiness read can publish another server. Recheck the resulting
        // catalogs before exposing tools, including ones discovered earlier.
        let catalogs: Vec<_> = catalogs
            .into_iter()
            .filter_map(|ns| {
                let mut catalog = self.host.ready_tool_namespace(ns).ok().flatten()?;
                catalog.tools.retain(|tool| {
                    catalog.detached_names.contains(&tool.name)
                        || tool_member(&tool.name, &ns.name).is_some()
                });
                Some((ns, catalog))
            })
            .collect();
        let available: BTreeMap<_, BTreeSet<_>> = catalogs
            .iter()
            .map(|(ns, catalog)| {
                (
                    ns.name.as_str(),
                    catalog
                        .tools
                        .iter()
                        .map(|tool| tool.name.as_str())
                        .collect(),
                )
            })
            .collect();
        // The host applies the same live selection to MCP declarations that
        // were already registered when the script started.
        let withdrawn = self.host.withdrawn_script_mcp_tools();
        let stale: BTreeSet<_> = visible
            .documents
            .iter()
            .filter(|doc| {
                !self.registered_names.contains(&doc.tool.name)
                    && (withdrawn.contains(&doc.tool.name)
                        || available
                            .get(doc.namespace.as_str())
                            .is_none_or(|names| !names.contains(doc.tool.name.as_str())))
            })
            .map(|doc| doc.tool.name.clone())
            .collect();
        if !stale.is_empty() {
            Arc::make_mut(&mut visible.documents).retain(|doc| !stale.contains(&doc.tool.name));
            let schemas = Arc::make_mut(&mut visible.schemas);
            let original_names = Arc::make_mut(&mut visible.original_names);
            let search_names = Arc::make_mut(&mut visible.search_names);
            let mcp_names = Arc::make_mut(&mut visible.mcp_names);
            for name in stale {
                mcp_names.remove(&name);
                schemas.remove(&name);
                original_names.remove(&name);
                search_names.remove(&name);
            }
        }

        let mut visible = visible.clone();
        // Filter the answer without losing startup declarations that can
        // become callable again if the competing server is removed.
        if !withdrawn.is_empty() {
            Arc::make_mut(&mut visible.documents).retain(|doc| !withdrawn.contains(&doc.tool.name));
        }
        let mut known: BTreeSet<_> = visible
            .documents
            .iter()
            .map(|doc| doc.tool.name.clone())
            .collect();
        for (ns, catalog) in catalogs {
            for tool in catalog.tools {
                if withdrawn.contains(&tool.name) || !known.insert(tool.name.clone()) {
                    continue;
                }
                let schema = catalog.output_schemas.get(&tool.name);
                let original = catalog.pre_registration_names.get(&tool.name);
                let search_name = catalog.search_names.get(&tool.name);
                visible.push(
                    SearchDocument {
                        tool,
                        namespace: ns.name.clone(),
                    },
                    schema,
                    original,
                    search_name,
                );
            }
        }
        (visible, connecting, withdrawn)
    }
}

fn search(
    catalog: &Catalog,
    query: &str,
    namespace: Option<&str>,
    limit: usize,
) -> Vec<SearchDocument> {
    let candidates: Vec<_> = catalog
        .documents
        .iter()
        .filter(|d| namespace.is_none_or(|name| d.namespace == name))
        .cloned()
        .collect();
    rank_with_name_normalization(
        query,
        &candidates,
        limit,
        |name| catalog.search_names.get(name).map(String::as_str),
        |name| catalog.mcp_names.contains(name),
    )
    .into_iter()
    .map(|(index, _)| candidates[index].clone())
    .collect()
}

fn render_api_with_pending(
    catalog: &Catalog,
    selectors: &[Value],
    tool_targets: &ApiToolTargets<'_>,
    connecting: &[&str],
    record_name: &mut impl FnMut(&str),
) -> String {
    let Catalog {
        documents,
        schemas,
        original_names,
        ..
    } = catalog;
    if !selectors
        .iter()
        .any(|selector| selector["query"].is_string())
    {
        return render_api(
            documents,
            schemas,
            selectors,
            original_names,
            tool_targets,
            record_name,
        );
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
            blocks.push(render_api(
                documents,
                schemas,
                &selectors[previous..i],
                original_names,
                tool_targets,
                record_name,
            ));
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
        let found = search(catalog, query, within, limit);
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
                render_api(
                    documents,
                    schemas,
                    &hits,
                    original_names,
                    &BTreeMap::new(),
                    record_name,
                )
            ));
        }
        if !pending.is_empty() {
            blocks.push(format!("// not searched, still connecting: {}; look again in a later script, or call a tool by name",pending.join(", ")));
        }
    }
    if previous < selectors.len() {
        blocks.push(render_api(
            documents,
            schemas,
            &selectors[previous..],
            original_names,
            tool_targets,
            record_name,
        ));
    }
    blocks.join("\n\n")
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::codemode::ScriptTool;
    use pi_rs_core::{Outcome, ScriptToolCatalog, Tool, ToolContext, ToolSpec};
    use std::time::Duration;

    const LONG_SERVER: &str = "abcdefghijklmnopqrstuvwxyzabcdefghijklmnopqrstuvwxyzabcdef";
    const SHORTENED_TOOL: &str = "mcp__abcdefghijklmnopqrstuvwxyzabcdefghijklmnopqrstuvwx_abcdef01";

    fn spec(name: &str) -> ToolSpec {
        ToolSpec {
            name: name.into(),
            description: "Look up a manual page".into(),
            parameters: json!({"type":"object"}),
        }
    }

    struct Late {
        servers: Vec<PendingToolNamespace>,
        ready_tool: Option<(&'static str, &'static str)>,
        renames: BTreeMap<&'static str, (&'static str, &'static str)>,
        extra_tool: Option<(&'static str, &'static str)>,
        arrived_on_read: Mutex<Option<String>>,
        withdrawn_on_read: Option<&'static str>,
        retired_on_read: Option<&'static str>,
        gate: Option<(&'static str, tokio::sync::Semaphore)>,
        waits: Mutex<Vec<String>>,
        calls: Mutex<Vec<(String, String, Value)>>,
    }

    impl Late {
        fn new() -> Arc<Self> {
            Self::with_servers(&["slow_docs", "other", "failed"])
        }

        fn with_servers(names: &[&str]) -> Arc<Self> {
            Self::with_ready_tool(names, None)
        }

        fn with_ready_tool(
            names: &[&str],
            ready_tool: Option<(&'static str, &'static str)>,
        ) -> Arc<Self> {
            Arc::new(Self {
                servers: names
                    .iter()
                    .map(|&name| {
                        PendingToolNamespace::new(
                            format!("mcp__{name}"),
                            vec![name.replace('_', "-")],
                        )
                    })
                    .collect(),
                ready_tool,
                renames: BTreeMap::new(),
                extra_tool: None,
                arrived_on_read: Mutex::default(),
                withdrawn_on_read: None,
                retired_on_read: None,
                gate: None,
                waits: Mutex::default(),
                calls: Mutex::default(),
            })
        }

        fn member(&self, ns: &PendingToolNamespace) -> &'static str {
            if let Some(&(member, _)) = self.renames.get(ns.name.as_str()) {
                return member;
            }
            match ns.name.as_str() {
                "mcp__ready" => "v2",
                "mcp__docs" if !self.renames.is_empty() => "v2__update",
                "mcp__docs" => "v2__up_date",
                "mcp__docs__v2" => "update",
                "mcp__guides" => "v2__items__up_date",
                "mcp__guides__v2__items" => "update",
                "mcp__notes" => "_update__item__status",
                "mcp__notes_" => "update__Item__Status",
                _ => "lookup",
            }
        }

        fn retired(&self, ns: &PendingToolNamespace) -> bool {
            self.retired_on_read == Some(ns.name.as_str())
                && self.arrived_on_read.lock().unwrap().as_deref() == Some(ns.name.as_str())
        }

        fn catalog(&self, ns: &PendingToolNamespace) -> ScriptToolCatalog {
            let detached = ns.name.strip_prefix("mcp__") == Some(LONG_SERVER);
            let name = if detached {
                SHORTENED_TOOL.to_owned()
            } else {
                format!("{}__{}", ns.name, self.member(ns))
            };
            let mut catalog = ScriptToolCatalog {
                tools: vec![spec(&name), spec(&name), spec("mcp__elsewhere__wrong")],
                output_schemas: BTreeMap::from([(
                    name.clone(),
                    Arc::new(json!({"type":"object","properties":{"chapter":{"type":"number"}}})),
                )]),
                ..ScriptToolCatalog::default()
            };
            if let Some((owner, extra)) = self.extra_tool
                && ns.name == owner
            {
                catalog.tools.push(spec(extra));
            }
            if detached {
                catalog
                    .search_names
                    .insert(name.clone(), format!("{}__get_widget", ns.name));
                catalog.detached_names.insert(name);
            } else if let Some(&(_, original)) = self.renames.get(ns.name.as_str()) {
                catalog.pre_registration_names.insert(name, original.into());
            }
            if let Some(withdrawn) = self.withdrawn_on_read
                && self.arrived_on_read.lock().unwrap().is_some()
            {
                catalog.tools.retain(|tool| tool.name != withdrawn);
            }
            catalog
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
            std::iter::once(spec("read"))
                .chain(self.ready_tool.map(|(name, _)| spec(name)))
                .collect()
        }
        fn script_tool_namespaces(&self) -> BTreeMap<String, String> {
            self.ready_tool
                .into_iter()
                .map(|(name, owner)| (name.into(), owner.into()))
                .collect()
        }
        fn pending_tool_namespaces(&self) -> Vec<PendingToolNamespace> {
            self.servers.clone()
        }
        fn ready_tool_namespace(
            &self,
            ns: &PendingToolNamespace,
        ) -> ExtensionResult<Option<ScriptToolCatalog>> {
            assert!(self.servers.contains(ns));
            if self.retired(ns) {
                return Ok(None);
            }
            if let Some((server, ready)) = &self.gate
                && *server == ns.name
                && ready.available_permits() == 0
            {
                return Ok(None);
            }
            let arrived = self.arrived_on_read.lock().unwrap().as_ref() == Some(&ns.name);
            if !arrived
                && (ns.name == "mcp__capped" || !self.waits.lock().unwrap().contains(&ns.name))
            {
                return Ok(None);
            }
            if ns.name == "mcp__failed" {
                return Err("server unavailable".into());
            }
            Ok(Some(self.catalog(ns)))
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
            if self.retired(ns) {
                return Err("server is no longer available for this attempt".into());
            }
            if ns.name == "mcp__failed" {
                return Err("server unavailable".into());
            }
            if ns.name == "mcp__stalled" {
                return std::future::pending().await;
            }
            if let Some((server, ready)) = &self.gate
                && *server == ns.name
            {
                drop(ready.acquire().await.unwrap());
            }
            if ns.name == "mcp__capped" && self.ready_tool_namespace(ns)?.is_none() {
                return Err(format!("{} is still connecting after a minute", ns.name));
            }
            Ok(self.catalog(ns))
        }
        async fn call_pending_tool(
            &self,
            ns: &PendingToolNamespace,
            member: &str,
            args: Value,
            cancel: CancellationToken,
        ) -> Outcome {
            self.call_pending(ns, member, false, args, cancel).await
        }
        async fn call_pending_tool_exact(
            &self,
            ns: &PendingToolNamespace,
            name: &str,
            args: Value,
            cancel: CancellationToken,
        ) -> Outcome {
            self.call_pending(ns, name, true, args, cancel).await
        }
        async fn call(&self, name: &str, args: Value) -> Outcome {
            assert!(name == "read" || self.ready_tool.is_some_and(|(tool, _)| tool == name));
            if name == "read"
                && let Some(owner) = args["arrive"].as_str()
            {
                *self.arrived_on_read.lock().unwrap() = Some(owner.to_owned());
            }
            Outcome::TextResult {
                output: "static".into(),
                details: None,
                is_error: false,
            }
        }
    }

    impl Late {
        async fn call_pending(
            &self,
            ns: &PendingToolNamespace,
            member: &str,
            exact: bool,
            args: Value,
            cancel: CancellationToken,
        ) -> Outcome {
            let catalog = match self.wait_for_tool_namespace(ns, cancel).await {
                Ok(catalog) => catalog,
                Err(error) => return Outcome::Skipped(error),
            };
            let resolved = if exact {
                Ok(catalog.tools.iter().find(|tool| {
                    tool.name == member
                        && (tool_member(member, &ns.name).is_some()
                            || catalog.detached_names.contains(member))
                }))
            } else {
                pi_rs_core::resolve_script_tool_member(
                    &ns.name,
                    member,
                    catalog.tools.iter().map(|tool| {
                        (
                            tool.name.as_str(),
                            catalog
                                .pre_registration_names
                                .get(&tool.name)
                                .map(String::as_str),
                            tool,
                        )
                    }),
                )
            };
            let tool = match resolved {
                Ok(Some(tool)) => tool,
                Ok(None) => return Outcome::Skipped("member unavailable".into()),
                Err(error) => return Outcome::Skipped(error),
            };
            let output = if args["returnName"] == true {
                tool.name.clone()
            } else {
                "arrived".into()
            };
            let fails = args["fail"] == true;
            let member = if exact {
                tool_member(member, &ns.name).unwrap_or(member)
            } else {
                member
            };
            self.calls
                .lock()
                .unwrap()
                .push((ns.name.clone(), member.into(), args));
            if fails {
                return Outcome::Failed("remote tool failed".into());
            }
            Outcome::TextResult {
                output,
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
    async fn an_exact_flat_namespace_works_for_a_registered_embedded_server() {
        let host = Late::with_ready_tool(&[], Some(("mcp__docs__v2__update", "mcp__docs__v2")));
        host.run(
            r#"
            const docs = tools.mcp__docs__v2;
            if (!(await describeTool("mcp__docs__v2__update"))) throw Error("missing tool");
            if (await docs.update() !== "static") throw Error("wrong registered owner");
            "#,
        )
        .await;
        assert!(host.waits.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn an_exact_flat_namespace_works_for_a_pending_embedded_server() {
        let host = Late::with_servers(&["docs__v2"]);
        host.run(
            r#"
            const docs = tools.mcp__docs__v2;
            const update = docs.update;
            if (!(await api({query: "manual"})).includes("still connecting: mcp__docs__v2")) {
                throw Error("reading the namespace started the connection wait");
            }
            if (await update() !== "arrived") throw Error("wrong pending owner");
            if ((await describeNamespace("mcp__docs__v2"))?.tools[0]?.name !== "mcp__docs__v2__update" ||
                await docs.update() !== "arrived") throw Error("wrong published owner");
            "#,
        )
        .await;
        assert_eq!(
            *host.calls.lock().unwrap(),
            vec![("mcp__docs__v2".into(), "update".into(), json!({})); 2]
        );
    }

    #[tokio::test]
    async fn a_retired_namespace_loses_late_discovery_entries() {
        let mut host = Late::with_ready_tool(
            &["docs__v2", "stalled"],
            Some(("mcp__ready__lookup", "mcp__ready")),
        );
        Arc::get_mut(&mut host).unwrap().retired_on_read = Some("mcp__docs__v2");
        host.run(
            r#"
            const owner = "mcp__docs__v2";
            const key = owner + "__update";
            const update = tools[key];
            const pending = await api({query: "manual"});
            if (!pending.includes("still connecting: " + owner + ", mcp__stalled") ||
                pending.includes(key)) throw Error(pending);
            if (await update() !== "arrived") throw Error("wrong pending owner");
            if ((await describeNamespace(owner))?.tools[0]?.name !== key) throw Error("missing tool");
            const published = tools[key];
            if (await published() !== "arrived") throw Error("wrong published owner");

            await tools.read({arrive: owner});
            for (let i = 0; i < 2; i++) {
                const answer = await api({query: "manual"});
                if (!answer.includes("still connecting: mcp__stalled") || answer.includes(owner) ||
                    !answer.includes("mcp__ready__lookup")) throw Error(answer);
            }
            if ((await describeTool(key)) !== undefined ||
                (await describeNamespace(owner)) !== undefined ||
                (await searchTools("manual", {namespace: owner})).length !== 0) {
                throw Error("retired catalog is still discoverable");
            }
            for (const call of [update, published, () => tools[key]()]) {
                let error;
                try { await call(); } catch (caught) { error = caught; }
                if (!error?.message.includes("no longer available")) throw Error(String(error));
            }
            if (await tools.mcp__ready__lookup() !== "static") throw Error("lost registered tool");
            "#,
        )
        .await;
        assert_eq!(
            *host.calls.lock().unwrap(),
            vec![("mcp__docs__v2".into(), "update".into(), json!({})); 2]
        );
        assert!(
            host.waits
                .lock()
                .unwrap()
                .iter()
                .all(|owner| owner == "mcp__docs__v2")
        );
    }

    #[tokio::test]
    async fn overlapping_pending_servers_require_the_exact_flat_target() {
        let host = Late::with_servers(&["docs", "docs__v2"]);
        host.run(r#"
            const member = tools.mcp.docs.v2;
            if (typeof member !== "function" || (await member) !== member) throw Error("member access");
            for (const call of [
                () => member.Update(),
                () => tools.MCP.Docs.V2__Update(),
                () => tools.mcp__docs__V2__Update(),
            ]) {
                let error;
                try { await call(); } catch (caught) { error = caught; }
                if (!(error instanceof TypeError) || !error.message.includes("Ambiguous namespace")) {
                    throw Error("ambiguous route reached the host: " + error);
                }
            }
            if (await tools.mcp__docs__v2__update() !== "arrived") throw Error("flat target");
        "#).await;
        assert_eq!(
            *host.calls.lock().unwrap(),
            [("mcp__docs__v2".into(), "update".into(), json!({}))]
        );
    }

    #[tokio::test]
    async fn oversized_flat_pending_call_skips_catalog_resolution() {
        let host = Late::with_servers(&["docs", "docs__v2"]);
        host.run(
            r#"
            let error;
            try {
                await tools.mcp__docs__v2__update({value: "x".repeat(1048576)});
            } catch (caught) {
                error = caught;
            }
            if (error?.message !== "Tool did not start: nested tool arguments exceed size limit") {
                throw Error("expected size rejection, got " + error);
            }
            "#,
        )
        .await;
        assert!(host.waits.lock().unwrap().is_empty());
        assert!(host.calls.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn a_flat_pending_collision_survives_registration_renaming_in_either_order() {
        for renamed in [
            ("mcp__docs", "v2__update_01234567"),
            ("mcp__docs__v2", "update_01234567"),
        ] {
            let mut host = Late::with_servers(&["docs", "docs__v2", "stalled"]);
            Arc::get_mut(&mut host)
                .unwrap()
                .renames
                .insert(renamed.0, (renamed.1, "mcp__docs__v2__update"));
            host.run(
                r#"
                for (const call of [
                    () => tools.mcp__docs__v2__update(),
                    () => tools.mcp__docs__v2.update(),
                ]) {
                    let error;
                    try { await call(); } catch (caught) { error = caught; }
                    if (!error?.message.includes("ambiguous tool mcp__docs__v2__update")) {
                        throw Error("expected an ambiguous tool, got " + error);
                    }
                }
                "#,
            )
            .await;
            assert!(host.calls.lock().unwrap().is_empty());

            host.run(
                r#"
                for (const namespace of ["docs", "docs__v2"]) {
                    const declared = (await describeNamespace(namespace)).tools[0].name;
                    if (await tools[declared]() !== "arrived") throw Error(declared);
                }
                "#,
            )
            .await;
            let docs = if renamed.0 == "mcp__docs" {
                renamed.1
            } else {
                "v2__update"
            };
            let v2 = if renamed.0 == "mcp__docs__v2" {
                renamed.1
            } else {
                "update"
            };
            assert_eq!(
                *host.calls.lock().unwrap(),
                [
                    ("mcp__docs".into(), docs.into(), json!({})),
                    ("mcp__docs__v2".into(), v2.into(), json!({})),
                ]
            );
            assert!(
                host.waits
                    .lock()
                    .unwrap()
                    .iter()
                    .all(|name| name != "mcp__stalled")
            );
        }
    }

    #[tokio::test]
    async fn an_unresolved_alias_cannot_shadow_another_owners_original_name() {
        let mut host = Late::with_servers(&["docs", "docs__v2", "stalled"]);
        Arc::get_mut(&mut host).unwrap().renames = BTreeMap::from([
            (
                "mcp__docs",
                ("v2__update_01234567", "mcp__docs__v2__update"),
            ),
            (
                "mcp__docs__v2",
                ("update_01234567_89abcdef", "mcp__docs__v2__update_01234567"),
            ),
        ]);
        host.run(
            r#"
            const key = "mcp__docs__v2__update_01234567";
            let error;
            try { await tools[key](); } catch (caught) { error = caught; }
            if (!error?.message.includes("ambiguous tool " + key)) throw Error(String(error));
            if ((await describeNamespace("docs"))?.tools[0]?.name !== key) {
                throw Error("wrong published name");
            }
            if (await tools[key]() !== "arrived") throw Error("wrong published owner");
            "#,
        )
        .await;
        assert_eq!(
            *host.waits.lock().unwrap(),
            ["mcp__docs", "mcp__docs__v2", "mcp__docs", "mcp__docs"]
        );
        assert_eq!(
            *host.calls.lock().unwrap(),
            [("mcp__docs".into(), "v2__update_01234567".into(), json!({}))]
        );
    }

    #[tokio::test]
    async fn unrelated_discovery_keeps_a_partly_arrived_flat_collision_unresolved() {
        for (first, renamed) in [
            ("mcp__docs", ("mcp__docs__v2", "update_01234567")),
            ("mcp__docs__v2", ("mcp__docs", "v2__update_01234567")),
        ] {
            let mut host = Late::with_servers(&["docs", "docs__v2"]);
            Arc::get_mut(&mut host)
                .unwrap()
                .renames
                .insert(renamed.0, (renamed.1, "mcp__docs__v2__update"));
            host.run(&format!(
                r#"
                const key = "mcp__docs__v2__update";
                const checkEnumeration = () => {{
                    if (ALL_TOOLS.some(tool => tool.name === key) || key in tools ||
                        Object.keys(tools).includes(key)) throw Error("enumerated " + key);
                }};
                checkEnumeration();
                await tools.read({{arrive: {first}}});
                if ((await describeTool("read"))?.name !== "read") throw Error("read description");
                if ((await describeNamespace("builtin"))?.tools[0]?.name !== "read")
                    throw Error("builtin namespace");
                const hits = await searchTools("read", {{limit: 1}});
                if (hits[0]?.name !== "read") throw Error("search result");
                if (!(await api("read", {{query: "read", limit: 1}})).includes("tools.read("))
                    throw Error("API result");
                checkEnumeration();
                for (const call of [() => tools[key](), () => tools.mcp__docs__v2.update()]) {{
                    let error;
                    try {{ await call(); }} catch (caught) {{ error = caught; }}
                    if (!error?.message.includes("ambiguous tool " + key)) {{
                        throw Error("expected an ambiguous tool after " + {first} + ", got " + error);
                    }}
                }}
                "#,
                first = json!(first),
            ))
            .await;
            assert_eq!(
                *host.waits.lock().unwrap(),
                ["mcp__docs", "mcp__docs__v2", "mcp__docs", "mcp__docs__v2"]
            );
            assert!(host.calls.lock().unwrap().is_empty());
        }
    }

    #[tokio::test]
    async fn listed_and_discovered_names_bind_to_the_exact_arrived_owner() {
        let cases: [(&str, &[&str]); 5] = [
            (
                r#"if ((await describeNamespace("docs__v2"))?.tools[0]?.name !== key)
                    throw Error("namespace did not list " + key);"#,
                &["mcp__docs__v2"],
            ),
            (
                r#"if (!(await api("docs__v2")).includes("tools." + key + "("))
                    throw Error("API did not list " + key);"#,
                &["mcp__docs__v2"],
            ),
            (
                r#"if (!(await api({query: "update"})).includes("tools." + key + "("))
                    throw Error("API query did not list " + key);"#,
                &[],
            ),
            (
                r#"if (!(await searchTools("update")).some(tool => tool.name === key))
                    throw Error("search did not list " + key);"#,
                &[],
            ),
            (
                r#"if ((await describeTool(key))?.name !== key)
                    throw Error("description did not name " + key);"#,
                &["mcp__docs", "mcp__docs__v2"],
            ),
        ];
        for (lookup, discovery_waits) in cases {
            let mut host = Late::with_servers(&["docs", "docs__v2"]);
            Arc::get_mut(&mut host).unwrap().renames.insert(
                "mcp__docs",
                ("v2__update_01234567", "mcp__docs__v2__update"),
            );
            host.run(&format!(
                r#"
                const key = "mcp__docs__v2__update";
                await tools.read({{arrive: "mcp__docs__v2"}});
                {lookup}
                if (ALL_TOOLS.some(tool => tool.name === key) || key in tools ||
                    Object.keys(tools).includes(key)) throw Error("changed snapshot");
                await describeTool("read");
                const entry = await describeTool(key);
                if (entry?.name !== key || !entry.declaration.includes("chapter"))
                    throw Error("wrong declaration");
                if (!(await api(key)).includes("// mcp__docs__v2\n"))
                    throw Error("wrong API owner");
                if (await tools[key]() !== "arrived") throw Error("wrong discovered owner");
                "#,
            ))
            .await;
            let expected_waits: Vec<_> = discovery_waits
                .iter()
                .copied()
                .chain(["mcp__docs__v2"])
                .collect();
            assert_eq!(*host.waits.lock().unwrap(), expected_waits);
            assert_eq!(
                *host.calls.lock().unwrap(),
                [("mcp__docs__v2".into(), "update".into(), json!({}))]
            );
        }
    }

    #[tokio::test]
    async fn a_startup_listing_binds_an_arrived_tool_with_a_pending_competitor() {
        let mut host = Late::with_servers(&["docs", "docs__v2"]);
        Arc::get_mut(&mut host).unwrap().renames.insert(
            "mcp__docs",
            ("v2__update_01234567", "mcp__docs__v2__update"),
        );
        host.run(r#"await tools.read({arrive: "mcp__docs__v2"});"#)
            .await;
        host.run(
            r#"
            const key = "mcp__docs__v2__update";
            if (!ALL_TOOLS.some(tool => tool.name === key)) throw Error("missing startup listing");
            if (!(key in tools) || !Object.keys(tools).includes(key)) throw Error("missing exported tool");
            await describeTool("read");
            if ((await describeTool(key))?.name !== key) throw Error("wrong declaration");
            if (!(await api(key)).includes("// mcp__docs__v2\n")) throw Error("wrong API owner");
            if (await tools[key]() !== "arrived") throw Error("wrong listed owner");
            "#,
        )
        .await;
        assert_eq!(*host.waits.lock().unwrap(), ["mcp__docs__v2"]);
        assert_eq!(
            *host.calls.lock().unwrap(),
            [("mcp__docs__v2".into(), "update".into(), json!({}))]
        );
    }

    #[tokio::test]
    async fn a_shorter_pending_owner_keeps_its_exact_flat_tool_over_a_longer_alias() {
        let mut host = Late::with_servers(&["docs", "docs__v2", "stalled"]);
        Arc::get_mut(&mut host).unwrap().extra_tool =
            Some(("mcp__docs", "mcp__docs__v2__Only_here"));
        host.run(
            r#"
            const key = "mcp__docs__v2__up_date";
            const longer = "mcp__docs__v2__update";
            const folded = "mcp__docs__v2__upDate";
            const rejects = async (name, expected) => {
                let error;
                try { await tools[name](); } catch (caught) { error = caught; }
                if (!error?.message.includes(expected)) {
                    throw Error(name + ": expected " + expected + ", got " + error);
                }
            };

            await rejects(folded, "ambiguous namespace for " + folded);
            if (await tools[key]({source:0}) !== "arrived") throw Error("undiscovered shorter owner");
            const entry = await describeTool(key);
            if (entry?.name !== key) throw Error("wrong declaration");
            if (await tools[key]({source:1}) !== "arrived") throw Error("shorter owner");
            await rejects(folded, "ambiguous namespace for " + folded);
            if (await tools[longer]({source:2}) !== "arrived") throw Error("longer owner");

            for (const missing of ["mcp__docs__v2__missing", "mcp__docs__v2__only_here"]) {
                await rejects(missing, "no callable tool named " + missing);
            }
        "#,
        )
        .await;
        assert_eq!(
            *host.calls.lock().unwrap(),
            [
                (
                    "mcp__docs".into(),
                    "v2__up_date".into(),
                    json!({"source":0})
                ),
                (
                    "mcp__docs".into(),
                    "v2__up_date".into(),
                    json!({"source":1})
                ),
                ("mcp__docs__v2".into(), "update".into(), json!({"source":2})),
            ]
        );
        assert!(
            !host
                .waits
                .lock()
                .unwrap()
                .iter()
                .any(|n| n == "mcp__stalled")
        );
    }

    #[tokio::test]
    async fn a_dotted_member_keeps_its_selected_pending_owner() {
        let host = Late::with_servers(&["search", "search_", "stalled"]);
        host.run(
            r#"
            if (await tools.mcp.search._lookup({id:1}) !== "arrived") throw Error("dotted");
            if (await tools.mcp__search___lookup({id:2}) !== "arrived") throw Error("flat");
        "#,
        )
        .await;
        assert_eq!(
            *host.calls.lock().unwrap(),
            [
                ("mcp__search".into(), "_lookup".into(), json!({"id":1})),
                ("mcp__search_".into(), "lookup".into(), json!({"id":2})),
            ]
        );
        assert_eq!(host.waits.lock().unwrap()[0], "mcp__search");
    }

    #[tokio::test]
    async fn qualified_api_and_dotted_calls_select_the_renamed_member() {
        let mut host = Late::with_servers(&["search", "search_"]);
        let fixture = Arc::get_mut(&mut host).unwrap();
        fixture
            .renames
            .insert("mcp__search", ("_lookup_01234567", "mcp__search___lookup"));
        fixture.extra_tool = Some(("mcp__search", "mcp__search__look_up"));
        fixture.gate = Some(("mcp__search_", tokio::sync::Semaphore::new(0)));

        host.run(
            r#"
            const key = "mcp__search___lookup_01234567";
            const other = "mcp__search__look_up";
            const search = tools.mcp.search;
            const cached = search._lookup;
            const args = {returnName: true};
            if (await cached(args) !== key) throw Error("wrong pending member");
            for (const selector of [
                "search._lookup", "mcp__search/_lookup", "mcp.search._lookup", "MCP/search/_lookup",
            ]) {
                const answer = await api(selector);
                if (!answer.includes("// mcp__search\n") ||
                    !answer.includes("tools." + key + "(") || answer.includes(other)) {
                    throw Error(answer);
                }
            }
            if (!(await api("search")).includes(other)) throw Error("missing loose candidate");
            if (await search._lookup(args) !== key || await cached(args) !== key) {
                throw Error("discovery changed the selected member");
            }
            if (await search.look_up(args) !== other || await tools[key](args) !== key) {
                throw Error("lost an exact published name");
            }
        "#,
        )
        .await;

        assert_eq!(*host.waits.lock().unwrap(), ["mcp__search"; 10]);
    }

    #[tokio::test]
    async fn discovery_keeps_dotted_mcp_members_bound_to_the_selected_server() {
        for (sibling, member, flat) in [
            ("search_", "_lookup", "mcp__search___lookup"),
            ("_search", "lookup", "mcp___search__lookup"),
        ] {
            let sibling_owner = format!("mcp__{sibling}");
            for first in ["search", sibling] {
                let host = Late::with_servers(&["search", sibling, "stalled"]);
                host.run(&format!(
                    r#"
                    const server = tools.mcp.search;
                    const dotted = server[{member}];
                    const exact = tools[{flat}];
                    const rejectNamespaceAliases = () => {{
                        for (const getMember of [
                            () => tools.mcp[{sibling}].lookup,
                            () => tools.mcp.Search.lookup,
                        ]) {{
                            let error;
                            try {{ getMember(); }} catch (caught) {{ error = caught; }}
                            if (!(error instanceof TypeError) || !error.message.includes("Ambiguous namespace")) {{
                                throw Error("expected a namespace error, got " + error);
                            }}
                        }}
                    }};
                    rejectNamespaceAliases();
                    if (!(await api({first})).includes("tools." + {published} + "(")) {{
                        throw Error("missing published tool");
                    }}
                    rejectNamespaceAliases();
                    await dotted({{id: 1}});
                    await server[{member}]({{id: 2}});
                    await tools.mcp.search[{member}]({{id: 3}});
                    await exact({{id: 4}});
                    await tools[{flat}]({{id: 5}});
                    "#,
                    published = json!(if first == "search" {
                        "mcp__search__lookup"
                    } else {
                        flat
                    }),
                    first = json!(first),
                    sibling = json!(sibling),
                    member = json!(member),
                    flat = json!(flat),
                ))
                .await;
                assert_eq!(
                    *host.calls.lock().unwrap(),
                    [
                        ("mcp__search".into(), member.into(), json!({"id":1})),
                        ("mcp__search".into(), member.into(), json!({"id":2})),
                        ("mcp__search".into(), member.into(), json!({"id":3})),
                        (sibling_owner.clone(), "lookup".into(), json!({"id":4})),
                        (sibling_owner.clone(), "lookup".into(), json!({"id":5})),
                    ]
                );
                let waits = host.waits.lock().unwrap();
                assert_eq!(waits[0], format!("mcp__{first}"));
                assert!(waits.iter().all(|owner| owner != "mcp__stalled"));
            }
        }
    }

    #[tokio::test]
    async fn a_mixed_pending_path_keeps_exact_flat_resolution() {
        let host = Late::with_servers(&["notes", "notes_", "stalled"]);
        host.run(
            r#"
            await tools.mcp__notes___update__item__status();
            await tools.mcp__notes___update__item.status();
            await tools.mcp__notes___update.item.status();
            await tools.mcp__notes___update__Item__Status();
            await tools.mcp.notes._update.Item.Status();
        "#,
        )
        .await;
        assert_eq!(
            *host.calls.lock().unwrap(),
            [
                (
                    "mcp__notes".into(),
                    "_update__item__status".into(),
                    json!({})
                ),
                (
                    "mcp__notes".into(),
                    "_update__item__status".into(),
                    json!({})
                ),
                (
                    "mcp__notes".into(),
                    "_update__item__status".into(),
                    json!({})
                ),
                (
                    "mcp__notes_".into(),
                    "update__Item__Status".into(),
                    json!({})
                ),
                (
                    "mcp__notes".into(),
                    "_update__Item__Status".into(),
                    json!({})
                ),
            ]
        );
    }

    #[tokio::test]
    async fn ready_tool_prefix_stays_callable_without_hiding_a_pending_descendant() {
        let host = Late::with_ready_tool(
            &["notes", "stalled"],
            Some(("mcp__notes___update__item", "mcp__notes_")),
        );
        host.run(
            r#"
            const prefix = tools.mcp__notes___update.item;
            if (await prefix() !== "static") throw Error("not the ready tool");
            if (await prefix.status() !== "arrived") throw Error("missing descendant");
            await tools.mcp__notes___update__item.status();
            await tools.mcp__notes___update__item__status();
        "#,
        )
        .await;
        let expected = (
            "mcp__notes".to_owned(),
            "_update__item__status".to_owned(),
            json!({}),
        );
        assert_eq!(*host.calls.lock().unwrap(), vec![expected; 3]);
    }

    #[tokio::test]
    async fn mixed_flat_paths_resolve_exact_names_before_case_aliases() {
        for servers in [
            ["guides", "guides__v2__items", "guides__V2__items"],
            ["guides__V2__items", "guides__v2__items", "guides"],
        ] {
            let host = Late::with_servers(&servers);
            host.run(
                r#"
                await tools.mcp__guides__v2.items.update();
                await tools.mcp__guides__v2__items__update();
                await tools.mcp__guides__V2.items.lookup();
                await tools.mcp__guides__V2__items__lookup();
            "#,
            )
            .await;
            let lower = (
                "mcp__guides__v2__items".to_owned(),
                "update".to_owned(),
                json!({}),
            );
            let upper = (
                "mcp__guides__V2__items".to_owned(),
                "lookup".to_owned(),
                json!({}),
            );
            assert_eq!(
                *host.calls.lock().unwrap(),
                [lower.clone(), lower, upper.clone(), upper]
            );
        }
    }

    #[tokio::test]
    async fn a_mixed_flat_path_compares_exact_embedded_pending_owners() {
        let host = Late::with_servers(&["guides", "guides__v2__items", "stalled"]);
        host.run(
            r#"
            for (const read of [
                () => tools.mcp__guides__V2.items.up_date,
                () => tools.mcp.guides.v2.items.up_date,
            ]) {
                let error;
                try { read(); } catch (caught) { error = caught; }
                if (!(error instanceof TypeError) || !error.message.includes("Ambiguous namespace")) {
                    throw Error("ambiguous path was allowed: " + read);
                }
            }

            await tools.mcp__guides__v2.items.up_date({path: "mixed"});
            await tools.mcp__guides__v2__items__up_date({path: "flat"});
            await tools.mcp__guides__v2.items.update({path: "mixed"});
        "#,
        )
        .await;
        assert_eq!(
            *host.calls.lock().unwrap(),
            [
                (
                    "mcp__guides".into(),
                    "v2__items__up_date".into(),
                    json!({"path":"mixed"})
                ),
                (
                    "mcp__guides".into(),
                    "v2__items__up_date".into(),
                    json!({"path":"flat"})
                ),
                (
                    "mcp__guides__v2__items".into(),
                    "update".into(),
                    json!({"path":"mixed"})
                ),
            ]
        );

        let host = Late::with_ready_tool(
            &["guides"],
            Some(("mcp__guides__v2__items__update", "mcp__guides__v2__items")),
        );
        host.run(
            r#"
            let error;
            try { await tools.mcp__guides__v2.items.up_date(); } catch (caught) { error = caught; }
            if (!(error instanceof TypeError) || !error.message.includes("Ambiguous namespace")) {
                throw Error("crossed a ready server boundary: " + error);
            }
        "#,
        )
        .await;
        assert!(host.waits.lock().unwrap().is_empty());
        assert!(host.calls.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn describe_tool_resolves_a_pending_member_named_like_a_namespace() {
        let host = Late::with_servers(&["ready", "ready__v2", "stalled"]);
        host.run(
            r#"
            const key = "mcp__ready__v2";
            if ((await describeNamespace(key))?.name !== key) throw Error("namespace");
            if ((await describeTool(key))?.name !== key) throw Error("tool");
        "#,
        )
        .await;
        assert_eq!(
            *host.waits.lock().unwrap(),
            ["mcp__ready__v2", "mcp__ready"]
        );
    }

    #[tokio::test]
    async fn a_failed_competing_owner_prevents_speculative_flat_dispatch() {
        let host = Late::with_servers(&["failed", "failed__v2", "stalled"]);
        host.run(
            r#"
            let error;
            try {await tools.mcp__failed__v2__lookup();} catch (caught) {error = caught}
            if (!error?.message.includes("server unavailable")) throw Error("incomplete catalog");
        "#,
        )
        .await;
        assert!(host.calls.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn exact_namespace_selectors_do_not_wait_for_folded_neighbors() {
        let host = Late::with_servers(&["Docs", "docs", "stalled"]);
        host.run(r#"
            for (const name of ["mcp__docs", "docs", "mcp.docs"]) {
                const answer = await api(name, {namespace:name});
                if (!answer.includes("tools.mcp__docs__v2__up_date") || answer.includes("mcp__Docs")) {
                    throw Error(answer);
                }
                if ((await describeNamespace(name))?.name !== "mcp__docs") throw Error("namespace");
            }
            const answer = await api("mcp__DOCS", "read");
            if (answer.includes("tools.mcp__") || !answer.includes("tools.read")) throw Error(answer);
            if (await describeNamespace("DOCS")) throw Error("ambiguous namespace");
            if ((await searchTools("manual", {namespace:"DOCS"})).length) throw Error("ambiguous search");
        "#).await;
        let waits = host.waits.lock().unwrap();
        assert!(
            !waits.is_empty() && waits.iter().all(|n| n == "mcp__docs"),
            "{waits:?}"
        );
    }

    #[tokio::test]
    async fn exact_tool_selectors_do_not_wait_for_folded_neighbors() {
        let host = Late::with_servers(&["Docs", "docs", "docs__v2", "stalled"]);
        host.run(
            r#"
            // Let docs arrive without exposing its tools to the script.
            // The flat name could also belong to docs__v2, but not Docs.
            await tools.read({arrive: "mcp__docs"});
            const key = "mcp__docs__v2__up_date";
            if ((await describeTool(key))?.name !== key) throw Error("wrong description");
            const declarations = await api(key);
            if (!declarations.includes("tools." + key) || declarations.includes("mcp__Docs")) {
                throw Error(declarations);
            }
        "#,
        )
        .await;
        let waits = host.waits.lock().unwrap();
        assert!(
            waits.iter().any(|name| name == "mcp__docs__v2"),
            "{waits:?}"
        );
        assert!(
            waits
                .iter()
                .all(|name| name == "mcp__docs" || name == "mcp__docs__v2"),
            "{waits:?}"
        );
    }

    #[tokio::test]
    async fn tool_selectors_keep_folded_matches_at_other_boundaries() {
        let host = Late::with_servers(&["Docs", "docs", "docs__V2"]);
        host.run(
            r#"
            const answer = await api("mcp__docs__v2__lookup");
            if (!answer.includes("tools.mcp__docs__V2__lookup")) throw Error(answer);
        "#,
        )
        .await;
        assert_eq!(*host.waits.lock().unwrap(), ["mcp__docs", "mcp__docs__V2"]);
    }

    #[tokio::test]
    async fn a_ready_tool_at_a_pending_namespace_keeps_exact_flat_access() {
        let host = Late::with_ready_tool(
            &["docs__v2", "docs__V2", "stalled"],
            Some(("mcp__docs__v2", "mcp__docs")),
        );
        host.run(
            r#"
            const prefix = tools.mcp__docs__v2;
            if (await prefix() !== "static") throw Error("not the ready tool");
            if ((await prefix) !== prefix || prefix.then !== undefined ||
                prefix.toJSON !== undefined || prefix.constructor !== Function ||
                prefix[Symbol.iterator] !== undefined || !Object.isFrozen(prefix)) {
                throw Error("reserved properties");
            }
            if (typeof tools.mcp.docs.v2.update === "function" ||
                typeof tools.MCP__Docs__V2?.update === "function") {
                throw Error("invented nested owner");
            }
            if (await prefix.update({path:"mixed"}) !== "arrived") throw Error("mixed");
            if (await tools.mcp__docs__v2__update({path:"flat"}) !== "arrived") throw Error("flat");
            if (await tools.mcp__docs__V2__lookup({path:"uppercase"}) !== "arrived") {
                throw Error("uppercase");
            }
        "#,
        )
        .await;
        assert_eq!(
            *host.calls.lock().unwrap(),
            [
                (
                    "mcp__docs__v2".into(),
                    "update".into(),
                    json!({"path":"mixed"})
                ),
                (
                    "mcp__docs__v2".into(),
                    "update".into(),
                    json!({"path":"flat"})
                ),
                (
                    "mcp__docs__V2".into(),
                    "lookup".into(),
                    json!({"path":"uppercase"})
                ),
            ]
        );
    }

    #[tokio::test]
    async fn a_failed_exact_namespace_does_not_render_its_ready_case_variant() {
        let host = Late::with_servers(&["Failed", "failed"]);
        host.run(r#"
            if (!(await api("Failed")).includes("tools.mcp__Failed__lookup")) throw Error("missing catalog");
            const answer = await api("failed", {namespace:"failed"}, "read");
            if (answer.includes("tools.mcp__Failed") || !answer.includes("tools.read")) throw Error(answer);
        "#).await;
    }

    #[tokio::test]
    async fn failed_qualified_api_selectors_do_not_render_a_ready_case_variant() {
        let host = Late::with_servers(&["Failed", "failed"]);
        host.run(
            r#"
            if (!(await api("Failed")).includes("tools.mcp__Failed__lookup(")) {
                throw Error("missing catalog");
            }
            const selectors = ["mcp__failed__lookup", "failed.lookup", "MCP/failed/LOOKUP"];
            const answer = await api(...selectors, "read");
            for (const selector of selectors) {
                if (!answer.includes("no namespace or tool named " + JSON.stringify(selector))) {
                    throw Error(answer);
                }
            }
            if (answer.includes("tools.mcp__") || !answer.includes("tools.read(")) throw Error(answer);
            "#,
        )
        .await;
        assert_eq!(*host.waits.lock().unwrap(), ["mcp__Failed", "mcp__failed"]);
        assert!(host.calls.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn qualified_api_selectors_keep_their_owner_across_a_wait_cap_and_arrival() {
        let host = Late::with_ready_tool(&["capped"], Some(("mcp__Capped__lookup", "mcp__Capped")));
        host.run(
            r#"
            const key = "mcp__capped__lookup";
            const foldedMember = "capped.LOOKUP";
            const connecting = await api({query: "lookup"});
            if (!connecting.includes("still connecting: mcp__capped") ||
                !connecting.includes("tools.mcp__Capped__lookup(")) throw Error(connecting);

            const capped = await api(key, {query: "lookup", namespace: "capped"}, foldedMember);
            if (!capped.includes("still connecting: mcp__capped") ||
                !capped.includes("no namespace or tool named " + JSON.stringify(key)) ||
                !capped.includes("no namespace or tool named " + JSON.stringify(foldedMember)) ||
                capped.includes("tools.mcp__")) throw Error(capped);

            await tools.read({arrive: "mcp__capped"});
            for (const selector of [foldedMember, key, foldedMember]) {
                const answer = await api(selector);
                if (!answer.includes("tools." + key + "(") ||
                    !answer.includes("chapter") || answer.includes("tools.mcp__Capped")) {
                    throw Error(answer);
                }
            }
            "#,
        )
        .await;
        assert_eq!(
            *host.waits.lock().unwrap(),
            ["mcp__capped", "mcp__capped", "mcp__capped"]
        );
        assert!(host.calls.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn failed_discovery_preserves_other_selectors_and_tool_calls_still_reject() {
        let host = Late::new();
        host.run(
            r#"
            const answer = await api("mcp__failed", "read", {query:"lookup", namespace:"slow-docs"});
            for (const expected of [
                'no namespace or tool named "mcp__failed"',
                "tools.read",
                "tools.mcp__slow_docs__lookup",
            ]) {
                if (!answer.includes(expected)) throw Error(answer);
            }
            if ((await searchTools("lookup", {namespace:"failed"})).length ||
                (await describeNamespace("failed")) !== undefined ||
                (await describeTool("mcp__failed__lookup")) !== undefined) {
                throw Error("failed namespace appeared in discovery");
            }
            for (const [call, expected] of [
                [() => tools.mcp.failed.lookup(), "server unavailable"],
                [() => tools.mcp.slow_docs.missing(), "member unavailable"],
                [() => tools.mcp.slow_docs.lookup({fail:true}), "remote tool failed"],
            ]) {
                let error;
                try { await call(); } catch (caught) { error = caught; }
                if (!error?.message.includes(expected)) throw Error("expected " + expected + ": " + error);
            }
            if (await tools.read() !== "static") throw Error("recovery");
        "#,
        )
        .await;
        assert_eq!(
            *host.calls.lock().unwrap(),
            [(
                "mcp__slow_docs".into(),
                "lookup".into(),
                json!({"fail":true})
            )]
        );
        assert!(!host.waits.lock().unwrap().iter().any(|n| n == "mcp__other"));
    }

    #[tokio::test]
    async fn builtin_namespace_aliases_do_not_wait_for_mcp_servers_of_the_same_name() {
        let host = Late::with_servers(&["pi", "builtin"]);
        host.run(r#"
            for (const alias of ["pi", "builtin"]) {
                const checkBuiltin = async () => {
                    const hits = await searchTools("manual", {namespace:alias});
                    const description = await describeNamespace(alias);
                    if (hits.length !== 1 || hits[0].name !== "read" || description?.name !== "builtin") {
                        throw Error("lost builtins for " + alias);
                    }
                    for (const selector of [alias, {namespace:alias}, {namespace:alias, query:"manual"}]) {
                        const answer = await api(selector);
                        if (!answer.includes("tools.read") || answer.includes("tools.mcp__")) throw Error(answer);
                    }
                };
                await checkBuiltin();
                const explicit = "mcp__" + alias;
                const remote = await searchTools("lookup", {namespace:explicit});
                if (remote.length !== 1 || remote[0].name !== explicit + "__lookup") throw Error(explicit);
                await checkBuiltin();
            }
        "#).await;
        assert_eq!(*host.waits.lock().unwrap(), ["mcp__pi", "mcp__builtin"]);
        assert!(host.calls.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn published_exact_tool_name_takes_precedence_over_a_generated_alias() {
        let host = Late::with_ready_tool(&["docs"], Some(("mcp--docs--v2--up_date", "builtin")));
        host.run(
            r#"
            const key = "mcp__docs__v2__up_date";
            const docs = tools.mcp.docs;
            if (await tools[key]() !== "static" || await docs.v2.up_date() !== "static") {
                throw Error("missing alias before discovery");
            }
            const answer = await api("docs");
            if (!answer.includes("tools." + key)) throw Error(answer);
            if (await tools[key]() !== "arrived") throw Error("alias shadowed discovery");
            if (await docs.v2.up_date() !== "arrived") throw Error("cached namespace shadowed discovery");
            if (await tools.mcp.docs.v2__up_date() !== "arrived") throw Error("nested alias shadowed discovery");
            if (await tools["mcp--docs--v2--up_date"]() !== "static") throw Error("lost exact extension key");
            if (!Object.isFrozen(tools)) throw Error("unfrozen tools");
        "#,
        )
        .await;
        host.run(
            r#"
            const key = "mcp__docs__v2__up_date";
            if (!ALL_TOOLS.some(tool => tool.name === key)) throw Error("missing arrival");
            if (await tools[key]() !== "arrived") throw Error("alias shadowed startup catalog");
            if (await tools.mcp.docs.v2.up_date() !== "arrived") throw Error("alias shadowed startup namespace");
        "#,
        )
        .await;
        assert_eq!(
            *host.calls.lock().unwrap(),
            vec![("mcp__docs".into(), "v2__up_date".into(), json!({})); 5]
        );
    }

    #[tokio::test]
    async fn a_published_member_beats_a_loose_extension_alias_in_a_cached_namespace() {
        let host =
            Late::with_ready_tool(&["slow_docs"], Some(("mcp--slow_docs--LOOK_UP", "builtin")));
        host.run(
            r#"
            const docs = tools.mcp.slow_docs;
            const key = "mcp__slow_docs__lookup";
            if (await docs.LookUp() !== "static") throw Error("missing startup alias");
            const answer = await api("mcp.slow_docs.LookUp");
            if (!answer.includes("tools." + key + "(")) throw Error(answer);
            if (await docs.LookUp() !== "arrived") throw Error("loose alias shadowed discovery");
            if (await docs.LOOK_UP() !== "static" ||
                await tools["mcp--slow_docs--LOOK_UP"]() !== "static") {
                throw Error("lost an exact extension spelling");
            }
            if ("lookup" in docs || Object.keys(docs).includes("lookup")) {
                throw Error("changed startup members");
            }
        "#,
        )
        .await;
        assert_eq!(
            *host.calls.lock().unwrap(),
            [("mcp__slow_docs".into(), "LookUp".into(), json!({}))]
        );
    }

    #[tokio::test]
    async fn loose_aliases_at_each_scope_reject_a_published_tool_from_another_owner() {
        let host = Late::with_ready_tool(&["Docs"], Some(("mcp__docs__lookup", "mcp__docs")));
        let reject_aliases = r#"
            for (const [target, alias] of [
                [tools, "McpDocsLookup"],
                [tools, "McpDocs__Lookup"],
                [mcp, "DocsLookup"],
            ]) {
                let error;
                try { target[alias]; } catch (caught) { error = caught; }
                if (!(error instanceof TypeError) || !error.message.includes("Ambiguous tool")) {
                    throw Error("accepted an ambiguous alias " + alias);
                }
            }
        "#;
        host.run(
            &[
                r#"
                const mcp = tools.mcp;
                if (ALL_TOOLS.some(tool => tool.name === "mcp__Docs__lookup") ||
                    await tools.McpDocsLookup() !== "static" ||
                    await mcp.DocsLookup() !== "static") {
                    throw Error("missing the only visible alias before publication");
                }
                if (!(await api("mcp__Docs")).includes("tools.mcp__Docs__lookup(")) {
                    throw Error("missing publication");
                }
                "#,
                reject_aliases,
            ]
            .join("\n"),
        )
        .await;
        assert!(host.calls.lock().unwrap().is_empty());

        host.run(
            &[
                r#"
                const mcp = tools.mcp;
                for (const name of ["mcp__docs__lookup", "mcp__Docs__lookup"]) {
                    if (!ALL_TOOLS.some(tool => tool.name === name)) throw Error("missing " + name);
                }
                "#,
                reject_aliases,
                r#"
                if (await tools.mcp__docs__lookup() !== "static" ||
                    await mcp.docs__Lookup() !== "static" ||
                    await tools.MCP.docs.Lookup() !== "static" ||
                    await tools.mcp__Docs__lookup({path: "flat"}) !== "arrived" ||
                    await tools.MCP.Docs.Lookup({path: "dotted"}) !== "arrived") {
                    throw Error("lost the exact server route");
                }
                "#,
            ]
            .join("\n"),
        )
        .await;
        assert_eq!(
            *host.calls.lock().unwrap(),
            [
                ("mcp__Docs".into(), "lookup".into(), json!({"path":"flat"})),
                (
                    "mcp__Docs".into(),
                    "Lookup".into(),
                    json!({"path":"dotted"})
                ),
            ]
        );
    }

    #[tokio::test]
    async fn loose_aliases_follow_tools_published_by_two_pending_servers() {
        let host = Late::with_servers(&["other", "Other"]);
        host.run(
            r#"
            const mcp = tools.mcp;
            const lower = "mcp__other__lookup";
            const upper = "mcp__Other__lookup";
            const args = {returnName: true};
            if (!(await api("mcp__other")).includes("tools." + lower + "(")) {
                throw Error("missing publication");
            }
            const saved = tools.McpOtherLookup;
            if (await saved(args) !== lower || await mcp.OtherLookup(args) !== lower) {
                throw Error("missing the only published alias");
            }
            if (!(await api("mcp__Other")).includes("tools." + upper + "(")) {
                throw Error("missing second publication");
            }
            if (lower in tools || upper in tools || ALL_TOOLS.some(tool => tool.name.startsWith("mcp__"))) {
                throw Error("changed startup snapshot");
            }
            for (const [target, key] of [[tools, "McpOtherLookup"], [mcp, "OtherLookup"]]) {
                let error;
                try { target[key]; } catch (caught) { error = caught; }
                if (!(error instanceof TypeError) || !error.message.includes("Ambiguous tool")) {
                    throw Error("wrong error for " + key + ": " + error);
                }
            }
            if (await tools[lower](args) !== lower || await tools[upper](args) !== upper ||
                await mcp.other.Lookup(args) !== lower || await mcp.Other.Lookup(args) !== upper ||
                await saved.call(undefined, args) !== lower) {
                throw Error("lost the exact owner");
            }
            "#,
        )
        .await;

        let host = Late::with_servers(&["other", "Other"]);
        host.run(r#"await api("mcp__other");"#).await;
        host.run(
            r#"
            const key = "mcp__other__lookup";
            const mcp = ALL_TOOLS.filter(tool => tool.name.startsWith("mcp__"));
            if (mcp.length !== 1 || mcp[0].name !== key) throw Error("wrong startup catalog");
            if (await tools.McpOtherLookup({returnName: true}) !== key ||
                await tools.mcp.OtherLookup({returnName: true}) !== key) {
                throw Error("missing startup alias");
            }
            "#,
        )
        .await;
    }

    #[tokio::test]
    async fn withdrawn_publication_stops_shadowing_a_loose_startup_alias() {
        let mut host = Late::with_ready_tool(
            &["docs", "docs__v2"],
            Some(("mcp__docs__V2__up_date", "mcp__docs")),
        );
        Arc::get_mut(&mut host).unwrap().withdrawn_on_read = Some("mcp__docs__v2__up_date");
        host.run(r#"await api("mcp__docs");"#).await;
        host.run(
            r#"
            const mcp = tools.mcp;
            const key = "mcp__docs__v2__up_date";
            const variant = "mcp__docs__V2__up_date";
            const saved = tools[key];
            const bound = saved.bind(undefined, {});
            if (!ALL_TOOLS.some(tool => tool.name === key)) throw Error("missing startup listing");
            const aliases = [[tools, "McpDocsV2Update"], [mcp, "DocsV2Update"]];
            for (const [target, alias] of aliases) {
                let error;
                try { target[alias]; } catch (caught) { error = caught; }
                if (!(error instanceof TypeError) || !error.message.includes("Ambiguous tool")) {
                    throw Error("missing collision for " + alias + ": " + error);
                }
            }

            await tools.read({arrive: "mcp__docs__v2"});
            const hits = await searchTools("manual", {namespace: "mcp__docs"});
            if (hits.length !== 1 || hits[0].name !== variant) {
                throw Error("wrong discovery result: " + JSON.stringify(hits));
            }
            for (const [target, alias] of aliases) {
                if (await target[alias]() !== "static") throw Error("wrong alias " + alias);
            }
            if (!(key in tools) || !ALL_TOOLS.some(tool => tool.name === key) ||
                await tools[variant]() !== "static") {
                throw Error("changed startup exports");
            }
            for (const call of [
                () => saved.call(undefined, {}),
                () => saved.apply(undefined, [{}]),
                bound,
                () => tools[key](),
            ]) {
                let error;
                try { await call(); } catch (caught) { error = caught; }
                if (!error?.message.includes("member unavailable")) {
                    throw Error("withdrawn exact route was callable: " + error);
                }
            }
            "#,
        )
        .await;
        assert!(host.calls.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn published_member_shadows_inherited_method_on_a_namespace() {
        let mut host = Late::with_servers(&["docs"]);
        Arc::get_mut(&mut host).unwrap().extra_tool = Some(("mcp__docs", "mcp__docs__toString"));
        host.run(
            r#"
            const docs = tools.mcp.docs;
            const key = "mcp__docs__toString";
            if (Object.hasOwn(docs, "toString")) throw Error("unexpected startup member");
            const pending = docs.toString;
            if (await docs.toString({via: "before discovery"}) !== "arrived")
                throw Error("pending namespace used an inherited method");
            if (!(await api("mcp__docs")).includes("tools." + key + "("))
                throw Error("missing published tool");
            const tool = docs.toString;
            if (Object.hasOwn(docs, "toString") || !Object.isFrozen(docs))
                throw Error("changed the startup namespace");
            if ((await docs) !== docs || docs.then !== undefined ||
                docs.toJSON !== undefined || JSON.stringify({docs}) !== "{}")
                throw Error("namespace probes");
            if (tool.toString !== Function.prototype.toString ||
                tool.apply !== Function.prototype.apply ||
                tool.call !== Function.prototype.call ||
                tool.bind !== Function.prototype.bind ||
                (await tool) !== tool || JSON.stringify({tool}) !== "{}")
                throw Error("tool function properties");
            await pending({via: "saved pending member"});
            await docs.toString({via: "cached namespace"});
            await tools[key]({via: "flat"});
            "#,
        )
        .await;
        host.run(
            r#"
            const docs = tools.mcp.docs;
            const tool = docs.toString;
            const member = Object.getOwnPropertyDescriptor(docs, "toString");
            if (member?.value !== tool || !Object.isFrozen(docs) ||
                tool.toString !== Function.prototype.toString)
                throw Error("startup tool did not keep its own binding");
            await tool.apply(undefined, [{via: "startup"}]);
            "#,
        )
        .await;
        assert_eq!(
            *host.calls.lock().unwrap(),
            [
                "before discovery",
                "saved pending member",
                "cached namespace",
                "flat",
                "startup",
            ]
            .map(|via| ("mcp__docs".into(), "toString".into(), json!({ "via": via })))
        );
    }

    #[tokio::test]
    async fn published_child_member_shadows_inherited_method_in_the_same_script() {
        let mut host = Late::with_servers(&["docs"]);
        Arc::get_mut(&mut host).unwrap().extra_tool =
            Some(("mcp__docs", "mcp__docs__lookup__toString"));
        host.run(
            r#"
            const docs = tools.mcp.docs;
            const cached = docs.lookup;
            const cachedFlat = tools.mcp__docs__lookup;
            const key = "mcp__docs__lookup__toString";
            if (cached.toString !== Function.prototype.toString ||
                cachedFlat.toString !== Function.prototype.toString)
                throw Error("missing inherited method before publication");
            if (!(await api("mcp__docs")).includes("tools." + key + "("))
                throw Error("missing child declaration");
            if (Object.hasOwn(cached, "toString") || Object.hasOwn(docs, "lookup") ||
                key in tools || ALL_TOOLS.some(tool => tool.name === key))
                throw Error("changed startup membership");
            if ((await cached) !== cached || cached.toJSON !== undefined)
                throw Error("pending path probes");
            const member = cached.toString;
            if (member.toString !== Function.prototype.toString ||
                member.apply !== Function.prototype.apply)
                throw Error("child tool lost its function properties");
            await member.apply(undefined, [{via: "saved child namespace"}]);
            await cachedFlat.toString({via: "saved flat prefix"});
            await tools.mcp.docs.lookup.toString({via: "fresh dotted path"});
            await tools[key]({via: "exact name"});
            "#,
        )
        .await;
        host.run(
            r#"
            const docs = tools.mcp.docs;
            const lookup = docs.lookup;
            if (!Object.hasOwn(lookup, "toString"))
                throw Error("missing startup child member");
            if (docs.toString !== Function.prototype.toString)
                throw Error("namespace with startup members lost its inherited method");
            await lookup.toString({via: "next script"});
            "#,
        )
        .await;
        assert_eq!(
            *host.calls.lock().unwrap(),
            [
                "saved child namespace",
                "saved flat prefix",
                "fresh dotted path",
                "exact name",
                "next script",
            ]
            .map(|via| (
                "mcp__docs".into(),
                "lookup__toString".into(),
                json!({ "via": via })
            ))
        );
    }

    #[tokio::test]
    async fn cached_and_published_tool_functions_keep_inherited_methods() {
        let mut host = Late::with_servers(&["slow_docs"]);
        Arc::get_mut(&mut host).unwrap().extra_tool =
            Some(("mcp__slow_docs", "mcp__slow_docs__lookup__apply"));
        host.run(
            r#"
            const cached = tools.mcp__slow_docs__lookup;
            const cachedDotted = tools.mcp.slow_docs.lookup;
            const applyKey = "mcp__slow_docs__lookup__apply";
            if (cached.apply !== Function.prototype.apply ||
                cachedDotted.apply !== Function.prototype.apply)
                throw Error("missing inherited apply before publication");
            if (!(await api("mcp__slow_docs")).includes("tools." + applyKey + "("))
                throw Error("missing tool named lookup__apply");
            const published = tools.mcp__slow_docs__lookup;
            if (cachedDotted.apply !== Function.prototype.apply ||
                tools.mcp.slow_docs.lookup.apply !== Function.prototype.apply)
                throw Error("published child shadowed a tool's inherited apply");
            await published.apply(undefined, [{via:"apply"}]);
            await cached.call(undefined, {via:"call"});
            await published.bind(undefined, {via:"bind"})();
            await tools[applyKey]({via:"exact"});
            "#,
        )
        .await;
        assert_eq!(
            *host.calls.lock().unwrap(),
            [
                (
                    "mcp__slow_docs".into(),
                    "lookup".into(),
                    json!({"via":"apply"})
                ),
                (
                    "mcp__slow_docs".into(),
                    "lookup".into(),
                    json!({"via":"call"})
                ),
                (
                    "mcp__slow_docs".into(),
                    "lookup".into(),
                    json!({"via":"bind"})
                ),
                (
                    "mcp__slow_docs".into(),
                    "lookup__apply".into(),
                    json!({"via":"exact"})
                ),
            ]
        );
    }

    #[tokio::test]
    async fn implicit_probes_do_not_traverse_an_embedded_server_boundary() {
        let host = Late::with_servers(&["docs", "docs__then", "docs__toJSON", "docs__constructor"]);
        host.run(
            r#"
            const docs = tools.mcp.docs;
            if ((await docs) !== docs || docs.then !== undefined ||
                docs.toJSON !== undefined || JSON.stringify({docs}) !== "{}") {
                throw Error("namespace probes did not behave like ordinary property reads");
            }
            let error;
            try { docs.constructor; } catch (caught) { error = caught; }
            if (!(error instanceof TypeError) || !error.message.includes("Ambiguous namespace")) {
                throw Error("constructor bypassed the server boundary");
            }
        "#,
        )
        .await;
        assert!(host.waits.lock().unwrap().is_empty());
        assert!(host.calls.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn a_published_exact_member_beats_a_static_case_alias_in_a_cached_namespace() {
        let host =
            Late::with_ready_tool(&["slow_docs"], Some(("mcp__slow_docs__LOOKUP", "builtin")));
        host.run(
            r#"
            const docs = tools.mcp.slow_docs;
            const key = "mcp__slow_docs__lookup";
            if (await docs.lookup() !== "static") throw Error("missing case alias");
            if (!(await api("slow_docs")).includes("tools." + key)) throw Error("missing publication");
            if (await tools[key]() !== "arrived") throw Error("wrong flat tool");
            if (await docs.lookup() !== "arrived") throw Error("wrong exact member");
            if (await docs.LOOKUP() !== "static") throw Error("lost exact static member");
            if ("lookup" in docs || Object.keys(docs).includes("lookup") || key in tools ||
                ALL_TOOLS.some(tool => tool.name === key)) throw Error("changed startup snapshot");
            "#,
        )
        .await;
        assert_eq!(
            *host.calls.lock().unwrap(),
            vec![("mcp__slow_docs".into(), "lookup".into(), json!({})); 2]
        );
    }

    #[tokio::test]
    async fn cached_flat_calls_use_the_published_owner_without_waiting_for_a_competitor() {
        let host = Late::with_servers(&["stalled", "stalled__v2"]);
        host.run(
            r#"
            const key = "mcp__stalled__v2__lookup";
            const call = tools[key];
            const mixed = tools.mcp__stalled__v2.lookup;
            if (!(await api("stalled__v2")).includes("tools." + key)) throw Error("missing publication");
            if (await call({path: "flat"}) !== "arrived") throw Error("wrong cached flat call");
            if (await mixed({path: "mixed"}) !== "arrived") throw Error("wrong cached mixed call");
            let error;
            try { await tools.mcp.stalled.v2.lookup(); } catch (caught) { error = caught; }
            if (!(error instanceof TypeError) || !error.message.includes("Ambiguous namespace")) {
                throw Error("accepted an ambiguous hierarchy: " + error);
            }
            "#,
        )
        .await;
        assert_eq!(
            *host.waits.lock().unwrap(),
            ["mcp__stalled__v2", "mcp__stalled__v2", "mcp__stalled__v2"]
        );
        assert_eq!(
            *host.calls.lock().unwrap(),
            [
                (
                    "mcp__stalled__v2".into(),
                    "lookup".into(),
                    json!({"path": "flat"})
                ),
                (
                    "mcp__stalled__v2".into(),
                    "lookup".into(),
                    json!({"path": "mixed"})
                ),
            ]
        );
    }

    #[tokio::test]
    async fn a_tool_published_by_an_earlier_script_is_an_exported_namespace_member() {
        let host = Late::with_servers(&["slow_docs", "stalled"]);
        host.run(r#"await api("slow_docs");"#).await;
        host.run(
            r#"
            const docs = tools.mcp.slow_docs;
            const key = "mcp__slow_docs__lookup";
            if (!(key in tools) || !ALL_TOOLS.some(tool => tool.name === key))
                throw Error("missing startup listing");
            if (!("lookup" in docs) || Object.keys(docs).join(",") !== "lookup")
                throw Error("missing exported namespace member");
            if ("lookup" in tools.mcp.stalled || Object.keys(tools.mcp.stalled).length)
                throw Error("exported a connecting tool");
            if (await docs.lookup() !== "arrived") throw Error("wrong namespace route");
            "#,
        )
        .await;
        assert_eq!(
            *host.waits.lock().unwrap(),
            ["mcp__slow_docs", "mcp__slow_docs"]
        );
        assert_eq!(
            *host.calls.lock().unwrap(),
            [("mcp__slow_docs".into(), "lookup".into(), json!({}))]
        );
    }

    #[tokio::test]
    async fn an_exact_tool_from_a_previous_script_skips_other_possible_owners() {
        let host = Late::with_servers(&["failed", "failed__v2"]);
        host.run(
            r#"
            const answer = await api("failed__v2");
            if (!answer.includes("tools.mcp__failed__v2__lookup")) throw Error(answer);
        "#,
        )
        .await;
        host.run(
            r#"
            const key = "mcp__failed__v2__lookup";
            if (!ALL_TOOLS.some(tool => tool.name === key)) throw Error("missing arrival");
            if (await tools[key]() !== "arrived") throw Error("published tool failed");
        "#,
        )
        .await;
        assert_eq!(
            *host.waits.lock().unwrap(),
            ["mcp__failed__v2", "mcp__failed__v2"]
        );
        assert_eq!(
            *host.calls.lock().unwrap(),
            [("mcp__failed__v2".into(), "lookup".into(), json!({}))]
        );
    }

    #[tokio::test]
    async fn shortened_pending_names_stay_callable_after_discovery_and_in_the_next_script() {
        let host = Late::with_servers(&[LONG_SERVER, "stalled"]);
        let server = json!(LONG_SERVER);
        let key = json!(SHORTENED_TOOL);
        host.run(&format!(
            r#"
            const ns = await describeNamespace({server});
            if (ns.tools.length !== 1 || ns.tools[0].name !== {key}) throw Error("wrong owner");
            const hits = await searchTools("manual", {{namespace:{server}}});
            if (hits.length !== 1 || hits[0].name !== {key} || Object.hasOwn(hits[0], "declaration"))
                throw Error("wrong search result");
            const matches = await searchTools("get_widget", {{namespace:{server}}});
            if (matches.length !== 1 || matches[0].name !== {key}) throw Error("lost unshortened search terms");
            const declaration = await api({{query:"get_widget", namespace:{server}}});
            if (!declaration.includes("tools." + {key} + "(")) throw Error("missing search declaration");
            if ({key} in tools || Object.keys(tools).includes({key})) throw Error("changed snapshot");
            if ((await describeTool({key}))?.name !== {key}) throw Error("wrong description");
            if (await tools[{key}]() !== "arrived") throw Error("wrong route");
            "#
        ))
        .await;
        host.run(&format!(
            r#"
            if (!ALL_TOOLS.some(tool => tool.name === {key})) throw Error("missing arrival");
            if (!({key} in tools) || !Object.keys(tools).includes({key}))
                throw Error("missing shortened key");
            if (!(await api({key})).includes("tools." + {key} + "("))
                throw Error("wrong declaration");
            if (await tools[{key}]() !== "arrived") throw Error("wrong captured route");
            "#
        ))
        .await;
        assert_eq!(host.calls.lock().unwrap().len(), 2);
        assert!(
            host.waits
                .lock()
                .unwrap()
                .iter()
                .all(|ns| ns != "mcp__stalled")
        );
    }

    #[tokio::test]
    async fn api_keeps_its_namespace_when_a_parallel_search_publishes_an_exact_tool() {
        let key = "mcp__ready__v2";
        let mut host = Late::with_servers(&["ready", "ready__v2"]);
        Arc::get_mut(&mut host).unwrap().gate = Some((key, tokio::sync::Semaphore::new(0)));
        let discovery = Discovery {
            registered_names: BTreeSet::new(),
            visible: Mutex::default(),
            pending: host.servers.clone(),
            host: host.clone(),
            cancellation: CancellationToken::new(),
        };

        let selectors = [json!(key)];
        let lookup = discovery.lookup("api", &selectors);
        tokio::pin!(lookup);
        assert!(futures_util::poll!(lookup.as_mut()).is_pending());
        assert_eq!(*host.waits.lock().unwrap(), [key]);

        let Lookup {
            answer: hits,
            published_owners: owners,
            ..
        } = discovery
            .lookup("search", &[json!("manual"), json!(8), json!("ready")])
            .await
            .unwrap();
        assert_eq!(hits[0]["name"], key);
        assert_eq!(owners.get(key).map(String::as_str), Some("mcp__ready"));

        host.gate.as_ref().unwrap().1.add_permits(1);
        let Lookup {
            answer,
            published_owners: owners,
            ..
        } = lookup.await.unwrap();
        let answer = answer.as_str().unwrap();
        assert!(answer.contains("tools.mcp__ready__v2__lookup("), "{answer}");
        assert!(!answer.contains("tools.mcp__ready__v2("), "{answer}");
        assert_eq!(
            owners.get("mcp__ready__v2__lookup").map(String::as_str),
            Some(key)
        );

        // A fresh selection sees the exact tool published by the search.
        let lookup = discovery.lookup("api", &selectors).await.unwrap();
        let answer = lookup.answer.as_str().unwrap();
        assert!(answer.contains("tools.mcp__ready__v2("), "{answer}");
        assert!(
            !answer.contains("tools.mcp__ready__v2__lookup("),
            "{answer}"
        );
        assert_eq!(*host.waits.lock().unwrap(), [key, "mcp__ready"]);
    }

    #[tokio::test]
    async fn cancelled_discovery_rejects_while_waiting_for_a_named_server() {
        let host = Late::with_servers(&["stalled"]);
        let cancellation = CancellationToken::new();
        let discovery = Discovery {
            registered_names: BTreeSet::new(),
            visible: Mutex::default(),
            pending: host.servers.clone(),
            host: host.clone(),
            cancellation: cancellation.clone(),
        };
        let selectors = [json!("mcp__stalled")];
        let lookup = discovery.lookup("api", &selectors);
        tokio::pin!(lookup);
        assert!(futures_util::poll!(lookup.as_mut()).is_pending());
        assert_eq!(*host.waits.lock().unwrap(), ["mcp__stalled"]);

        cancellation.cancel();
        let std::task::Poll::Ready(result) = futures_util::poll!(lookup.as_mut()) else {
            panic!("discovery kept waiting after cancellation");
        };
        let Err(error) = result else {
            panic!("discovery succeeded after cancellation");
        };
        assert_eq!(error, "cancelled while waiting for tools");
    }
}
